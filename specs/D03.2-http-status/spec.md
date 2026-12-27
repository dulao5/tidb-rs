# D03.2：HTTP 状态端口 API 与状态端口 gRPC 调度 —— 规格说明

> **状态**：**待复审**（2026-12-22，评审人 **Lydia**；已按评审意见与 Maya 裁决 D1–D4 修订；`D06.5` 已随 `#1453` + `tracker#386` 正式关块，满足 Rule 15 WIP <= 15）。
> **基线**：Go TiDB v8.5.8（`8b857efa2036`、`go-tipb@v0.0.0-20260605083900-f9f651ef5fbc`、`kvproto`、`fn@v1.0.0`）、`dulao5/tidb-rs` `main`（`cf442b5f`，锁定 `client-rust@210e6c38`）、`dulao5/tidb-rs-tracker` `main`（`b1b6831`）。
> **评审人**：**Lydia**。
> **决策依据**：协调人 Maya 确认的 A / B / C 范围决策及最终裁决 D1–D4（2026-12-22）、owner ruling `R11`（`zhigang-du`）与 owner 2026-12-18 非致命 Go bug 策略。
> **上游协同**：承接 `D12.15` 转入的 `pkg/executor/inspection_profile.go`（**25 个函数**），并与 `D12.15` Slice `P0` / `P3`（内部 session 受限 SQL 桥接、`METRICS_SCHEMA.*`、`DiagStorage` PD 扩展）协同。

---

## 1. 范围总览与前期调研勘误

### 1.1 Maya 确认决策（A / B / C，2026-12-22）

| 编号 | 议题 | 已确认结论 |
|---|---|---|
| **Tier 1 / 2** | 只读状态端口路由 | 按优先级实现全部只读 cluster / info / schema / table / region / MVCC / DDL history / upgrade show / settings / metrics-profile 路由，以及 `rpc_server.go` 与 `helper.go` 遗留对齐。 |
| **决策 A** | Stats / Plan Replayer / Extract | `/stats/dump/{db}/{table}` 与 `/stats/dump/{db}/{table}/{snapshot}` **实现（只读）**，输出 JSON 字段逐项对齐 Go 并可被 Go TiDB `LOAD STATS` 回读；`/stats/priority-queue`、`/plan_replayer/dump/{filename}`、`/extract_task/dump` 保持 **`X`**。 |
| **决策 B** | 写操作 / DDL owner / PD 调度 / Ingest / TiFlash / 测试 / 集群级写 `POST /settings` | 全部保持 **`X`** 并施以**统一只读围栏**（对齐 Go `handler.WriteError`：HTTP `400 Bad Request`、`text/plain; charset=utf-8`、无 JSON 包装、无尾部换行，正文 `"this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node"`，见 §5.1、§8 D1），包括 `POST /settings` 中写 `mysql.global_variables` 的 3 个参数（`tidb_enable_async_commit`、`tidb_enable_1pc`、`tidb_enable_mutation_checker`）。所有围栏路由写入 `docs/compatibility.md`（与 `docs/testing/rulings.toml`）。 |
| **决策 C** | Go 运行时路由 | `/debug/pprof/profile`（CPU）**实现**（`pprof` crate，`prost-codec` + gzip，`?seconds=N` 默认 30s、无上限，对齐 Go `parallelCPUProfiler` 共享采样器并发 fan-out，不返回 `500`）；`/debug/pprof/heap`（Heap）**实现**（`tikv-jemallocator` `profiling` + `jemalloc_pprof` `symbolize` feature，release 构建默认开启 `heap-prof`；运行时关闭/未激活或 `?debug>0` 返回 `501`）；`/debug/pprof/` 返回 `200 OK` 极简 HTML 索引页；Go 专属子路径（`goroutine`、`block`、`mutex`、`threadcreate`、`allocs`、`trace`、`cmdline`、`symbol`）按 owner ruling `R11` 保持 **`404 Not Found`**（`X-Go-Pprof: 1` + 明文原因，见 §8 D3）；`/debug/ballast-object-sz`、`/debug/gogc`、`/debug/zip`、`/web/trace*`、`/static/*` 保持 **`X`**。 |

### 1.2 源码核验关键发现

1. **`HistogramToProto` / `CMSketchToProto` / `FMSketchToProto` 均尚未移植**：`crates/statistics/src/{histogram,cmsketch,fmsketch}.rs` 目前仅存在 `histogram_from_proto`（`histogram.rs:992`）、`cm_sketch_and_top_n_from_proto`（`cmsketch.rs:392`）、`top_n_from_proto`（`cmsketch.rs:417`）与 `fm_sketch_from_proto`（`fmsketch.rs:80`）；三个 `*_to_proto` 在 `func_blocks.tsv` 中均已归属 **`[D11.1]`**（而非 `X`），S3 须作为前置补齐（不改归属）。`table_stats_from_storage` / `table_stats_from_storage_with_snap` / `stats_meta_by_table_id_from_storage` 则**确已存在**（`crates/statistics/src/handle/storage_read.rs:917,1505,1602`）。
2. **`X -> D03.2` 只读 stats dump 精确数量为 14 个**：核验 `func_blocks.tsv` 发现 `LoadColumnStatsUsageForTable`（`predicate_column.go:77`）直接调用私有辅助 `loadColumnStatsUsage`（`predicate_column.go:37`，亦标 `X`），必须一并转入 `D03.2`。
3. **`client-rust@210e6c38` 尚未封装 `mvcc_get_by_start_ts`**：`src/generated/tikvpb.rs:1562` 与 `src/generated/kvrpcpb.rs:1196,1204` 已生成底层 tonic RPC 与消息类型，但 `src/transaction/client.rs` 仅封装了 `mvcc_get_by_key`（`:501`），未封装 `mvcc_get_by_start_ts`；S2a 须向 `dulao5/client-rust` 提最小 PR。
4. **`NewCorsHandler` / `CorsHandler.ServeHTTP` 归属 `D03.1`**：在 `func_blocks.tsv`（`:19485,19488`）中属于 `D03.1` 而非 `D03.2`，但当前 `crates/server-bin/src/status.rs` 与 `crates/server/src/http_status.rs` 均未注入 CORS 响应头；S1a 须按 `cfg.cors` 补齐（不改其 `D03.1` 归属）。
5. **`crates/model` 已生成 Go 精确 `marshal_json`**：`DBInfo`、`TableInfo`、`Job` 在 `crates/model/src/types_gen.rs`（`:234,1438` 等）已自带 Go 精确 `marshal_json()`；`TableNameInfo` 位于 `crates/model/src/table.rs:950`（仅 `id`、`name` 两字段）。无需手写全量 `DBInfo`/`TableInfo`/`Job` serde 镜像。
6. **`POST /settings` 的 8 个节点本地参数底层状态均已存在**：`DDLSlowOprThreshold`（`crates/sessionctx/src/variable/session_hooks_global.rs:22,387`）、`GlobalDeadlockHistory`（`crates/server-bin/src/main.rs:1944`）、`trx_summary::Recorder`（`crates/server-bin/src/main.rs:1948-1950`）、`tidb_check_mb4_value_in_utf8`（`sysvar_data.rs:183`）均已就绪。
7. **`#![forbid(unsafe_code)]` 与 `#![deny(unsafe_code)]` 约束**：`crates/server/src/lib.rs:19` 为 `#![deny(unsafe_code)]`，`crates/server-bin/src/main.rs:6` 为 `#![forbid(unsafe_code)]`；S4a 引入 `#[unsafe(export_name = "_rjem_malloc_conf")]`（Rust 2024 edition）须隔离到独立极小 crate 或独立模块（见 §5.3）。
8. **Go `handler.WriteError` 是纯文本而非 JSON**：`pkg/server/handler/util.go:77-81` 返回 HTTP `400` + `err.Error()` 纯文本字节，无 JSON 错误体；决策 B 已最终拍板直接复用 `handler.WriteError`（详见 §5.1、§8 D1）。

---

## 2. 全量路由矩阵（Go `pkg/server/http_status.go` + 扩展路由 + 状态端口 gRPC）

### 2.1 通用协议、TLS、CORS 与序列化基线

- **监听与多路复用**：`pkg/server/http_status.go:96-127, 488-547` —— 单端口同时承载 HTTP/1.1（及 HTTP/2 prior knowledge）与 gRPC（`content-type: application/grpc*`），现状已在 `crates/server-bin/src/status.rs:634-809` 实现（`serve_on`）。
- **Cluster TLS / mTLS / CN 校验**：`http_status.go:103-115, 550-570` —— `security.cluster-ssl-{ca,cert,key}` + `security.cluster-verify-cn` + 热重载证书解析器 + `ALPN: ["http/1.1", "h2"]`，现状已在 `status.rs:157-602` 实现；与 `tidb-rs` 扩展 `status.plaintext-health-check`（默认 `false`，`#594` / `R43`）兼容：启用时仅对首字节非 `0x16` 的连接走严格单次明文 `GET /health`（其余返回 `400 Bad Request` 并立即关闭）。
- **CORS 中间件（`NewCorsHandler`，`pkg/server/internal/util/util.go:209-220`）**：
  - 当 `cfg.cors != ""` 时，对**所有** HTTP 响应（非 gRPC）无条件注入：
    - `Access-Control-Allow-Origin: <cfg.cors>`
    - `Access-Control-Allow-Methods: GET`（对齐 Go 硬编码 `"GET"`，不主动放宽为 `*`）
  - 当 `cfg.cors == ""` 时不添加 CORS 头。S1a 在 `crates/server/src/http_status/mod.rs` 统一包裹。
- **Go 通用响应辅助（`pkg/server/handler/util.go:77-95`）**：
  - `WriteData(w, data)`：HTTP `200 OK`，`Content-Type: application/json`，Body = `json.MarshalIndent(data, "", " ")`（**1 空格缩进**，HTML 转义 `<`→`\u003c`、`>`→`\u003e`、`&`→`\u0026`、`U+2028`→`\u2028`、`U+2029`→`\u2029`；可复用 `crates/base/src/gostd/json.rs:168` `marshal_indent`）。
  - `WriteError(w, err)`：HTTP `400 Bad Request`，未显式设置 `Content-Type`（Go `net/http` 嗅探为 `text/plain; charset=utf-8`），Body = `[]byte(err.Error())`（**无尾部换行**）。
  - `serveError(w, status, txt)`（`http_status.go:80-87`，用于 pprof 错误）：`Content-Type: text/plain; charset=utf-8`、`X-Go-Pprof: 1`、删除 `Content-Disposition`，Body = `txt + "\n"`。

### 2.2 HTTP 路由全表

> 注：表中 `方法 = *` 表示 Go `mux.Router.Handle` 未调 `.Methods(...)`，接受任意 HTTP 方法，除非 handler 内部显式校验。`store == tikv` 条件路由在 `tidb-rs`（默认 TiKV 存储）下常驻注册。

| 分类 | 路由路径 | 方法 | 查询参数 / Body | Go 成功状态与 `Content-Type` | Go 响应 Schema / 关键字段与 `omitempty` / Nullability | Go 错码与 quirk | `tidb-rs` 处置 / 切片 |
|---|---|---|---|---|---|---|---|
| **核心** | `/` | `*` | 无 | `200`，嗅探 `text/html; charset=utf-8` | HTML 路由索引页（含所有命名路由 + `/debug/pprof/`） | **go-bug-kept**：`http_status.go:467,474` 闭合标签写为 `<td></tr>` | **实现（S1a）** |
| **核心** | `/status` | `*` | 无 | `200` `application/json` | `{"connections":int,"version":string,"git_hash":string,"status":{"init_stats_percentage":float64}}`（`min(100, init_stats_percentage)`） | 不健康/关停中返回 `500` 空体；当前 `status.rs:1663` 缺 `status.init_stats_percentage` | **补齐（S1a）**（无后台 init stats 时按实际已加载比例或 `100` 上报，见 §5.1 备注） |
| **扩展** | `/health` | `GET` | 无 | `200` / `500` 空体 | `Content-Length: 0`，语义同 `/status`（`R43` / `#594`） | 仅 `tidb-rs` 扩展 | **已有（保留）** |
| **核心** | `/metrics` | `*` | 无 | `200` Prometheus text | `tidb_metrics::gather_text()` | — | **已有（保留）** |
| **核心** | `/config` | `*` | 无 | `200` `application/json`（`fn.Wrap`，紧凑 JSON） | `config.Config` 全量 JSON | `tidb-rs` **安全脱敏**：清空 `security.{ssl-key,cluster-ssl-key,session-token-signing-key}`（`docs/compatibility.md:36`） | **已有（保留）** |
| **扩展** | `/debug/route` | `*` | `conn=<id>` | `200` `text/plain` | `<seq>\t<engine>\t<reason>\n` | `--route-trace` 关闭时 `404` | **已有（保留）** |
| **扩展** | `/shadow/mismatches` | `GET` | `limit=<n>`（默认 100，钳制 `1..=10000`） | `200` `application/json` | `{"count","capacity","records":[...]}` | 未启用 buffer 时不注册 | **已有（保留）** |
| **集群** | `/info` | `*` | 无 | `200` `application/json`（`WriteData`） | `{"is_owner":bool,"max_procs":int,"gogc":int,...infosync.ServerInfo}`（含 `version,git_hash,ddl_id,ip,listening_port,status_port,lease,start_timestamp,server_id,labels`） | `tidb-rs` 无 Go GC，`gogc` 固定 `0` 或 `-1`（标注偏差，建议 `0`）；`ServerInfo.disable_rpc` 见 §5.1；`is_owner` 恒为 `false`（只读节点） | **实现（S1a）** |
| **集群** | `/info/all` | `*` | 无 | `200` `application/json`（`WriteData`） | `{"servers_num"?:int,"owner_id":string,"is_all_server_version_consistent"?:bool,"all_servers_diff_versions"?:[ServerVersionInfo],"all_servers_info"?:map[ddl_id]ServerInfo}` | `servers_num`/`is_all_server_version_consistent`/`all_servers_diff_versions`/`all_servers_info` 均有 `omitempty` | **实现（S1a）** |
| **集群** | `/labels` | `POST` | JSON `map[string]string` | `200` `application/json`（`WriteData`） | 合并后的 `labels` JSON map | 非 `POST` 返回 `400` `"This api only support POST method"`；`tidb-rs` 强制 `"role":"read-only"` | **迁移至 `tidb-server`（S1a）** |
| **设置** | `/settings` | `GET` | 无 | `200` `application/json`（`WriteData`，1 空格缩进） | `config.Config` 全量 JSON | **安全脱敏**：复用 `sanitize_config_for_http`（禁止绕过 `/config` 泄露私钥路径！） | **实现（S1a）** |
| **设置** | `/settings` | `POST` | `application/x-www-form-urlencoded`（Go `req.ParseForm()`，兼读 query） | `200`（Go 空体；现状 `status.rs` 返回 `"success\n"`，对齐 Go 空体或保真说明） | 8 个本地安全参数：`log_level`, `tidb_general_log` (`"0"\|"1"`), `ddl_slow_threshold` (`>0`), `check_mb4_value_in_utf8` (`"0"\|"1"`), `deadlock_history_capacity` (`0..=10000`), `deadlock_history_collect_retryable` (`ParseBool`), `transaction_summary_capacity` (`0..=5000`), `transaction_id_digest_min_duration` (`0..=2147483647`) | 3 个写全局系统表参数**围栏拒绝**（`400` `WriteError` 纯文本）：`tidb_enable_async_commit`, `tidb_enable_1pc`, `tidb_enable_mutation_checker`（混合提交时**仅围栏预扫原子拒绝**；通过围栏后 8 个本地参数按 Go 顺序逐项校验生效，见 §5.1） | **补齐 + 围栏（S1a）** |
| **升级** | `/upgrade/show` | `POST` | 无 | `200` `application/json`（`WriteData`） | 正常态：JSON 字符串 `"The cluster state is normal."`；升级态：`{"servers_num"?:int,"owner_id":string,"upgraded_percent":int,"is_all_server_version_consistent"?:bool,"all_servers_diff_info"?:[SimpleServerInfo]}`（`SimpleServerInfo` 含 `version,git_hash,ddl_id,ip,listening_port,server_id`） | 非 `POST` 返回 `400` `"This API only support POST method"`；**go-bug-kept（D2）**（`upgrade_handler.go:59,79`）：Go 在 `showUpgrade` 写入 JSON 后又追加 `"success!"`（实测 `200`，`Content-Length: 40`，`"The cluster state is normal.""success!"`，见 §5.1、§8 D2） | **实现（S1a）** |
| **升级** | `/upgrade/start`, `/upgrade/finish` | `POST`（全方法围栏） | 无 | — | — | **围栏 `X`**（决策 B）；未知 `{op}` 在 `POST` 下返回 `400` `"wrong operation:<op>"` | **围栏 `X`（S1a）** |
| **Trace** | `/optimize_trace/dump/{filename}` | `*` | `forward=<non-empty>` | `200` `application/zip` | 本地zip 文件或广播 peer 节点（`InfoSyncer::get_all_tidb_topology`） | **go-bug-kept**：Go 先 `w.Write` 后设 `Header`（嗅探 `application/zip`，无 `Content-Disposition`）；不存在返回 `404`；S1a 须防路径穿越（已有 `is_safe_dump_filename`） | **迁移至 `tidb-server`（S1a）** |
| **Schema** | `/schema` | `*` | `table_id=<int>` 或 `table_ids=<id1,id2,...>` | `200` `application/json`（`WriteData`） | 无参：`[]*model.DBInfo`；`table_id`：单个 `*model.TableInfo`（含 partition ID 回退）；`table_ids`：`map[int64]*model.TableInfo` | `table_id < 0` 报 `ErrTableNotExists`；`table_ids` 忽略不存在的 ID，全部不存在才报 `400` `"All tables are not found"` | **实现（S1b）** |
| **Schema** | `/schema/{db}` | `*` | `id_name_only=true` | `200` `application/json`（`manualWriteJSONArray`） | 默认：`[]*model.TableInfo`；`id_name_only=true`：`[{"id":int64,"name":{"O":string,"L":string}}]` | DB 不存在报 `400` `ErrDatabaseNotExists`；空数组走 `WriteData` | **实现（S1b）** |
| **Schema** | `/schema/{db}/{table}` | `*` | 无 | `200` `application/json`（`WriteData`） | 单个 `*model.TableInfo`（`TableInfo::marshal_json`） | DB/表不存在报 `400` | **实现（S1b）** |
| **Schema** | `/db-table/{tableID}` | `*` | 无 | `200` `application/json`（`WriteData`） | `{"db_info":*model.DBInfo,"table_info":*model.TableInfo,"schema_version":int64}`（支持 partition ID 反查） | 非法整数报 `400` `"Wrong tableID: <v>"`；不存在报 `ErrTableNotExists` | **实现（S1b）** |
| **Schema** | `/schema_storage` | `*` | 无 | `200` `application/json`（`WriteData`） | `[{"table_schema","table_name","table_rows","avg_row_length","data_length","max_data_length","index_length","data_free"},...]`（查 `INFORMATION_SCHEMA.TABLES`） | 内部 SQL 执行失败报 `400` | **实现（S1b）** |
| **Schema** | `/schema_storage/{db}` | `*` | 无 | `200` `application/json`（`WriteData`） | 同上，过滤 `TABLE_SCHEMA = db.O`（数组） | DB 不存在报 `400` `ErrDatabaseNotExists` | **实现（S1b）** |
| **Schema** | `/schema_storage/{db}/{table}` | `*` | 无 | `200` `application/json`（`WriteData`） | **单个对象** `results[0]`（非数组！） | DB/表不存在报 `400`；若 `results` 意外为空则返回 `400 Bad Request`（`WriteError`：`"table storage info not found"`），避免 Go `results[0]` panic 断连（记入 `docs/compatibility.md`） | **实现（S1b）** |
| **DDL** | `/ddl/history` | `*` | `start_job_id=<int>=1`, `limit=<1..=2048>` | `200` `application/json`（`WriteData`） | `[]*model.Job`（按 `job.ID` 降序；`Job::marshal_json`） | `start_job_id < 1` 报 `400`；`limit < 1 \|\| limit > 2048` 报 `400`；传 `start_job_id` 不传 `limit` 报 `400`；无参默认 `limit = 2048` | **实现（S1b）** |
| **DDL** | `/ddl/owner/resign` | `*` | 无 | — | — | **围栏 `X`**（决策 B；原 Go 为 `POST`） | **围栏 `X`（S1a）** |
| **编解码** | `/tables/{colID}/{colTp}/{colFlag}/{colLen}` | `*` | `rowBin=<base64>`（**不** unescape `+`） | `200` `application/json`（`WriteData`） | JSON 字符串（`datum.ToString()`） | `defaultDecimal = 6`，时区 `UTC`；`len(rowBin) != 1` 或解码失败报 `400` | **实现（S2a）** |
| **表诊断** | `/tables/{db}/{table}/regions` | `*` | 无 | `200` `application/json`（`WriteData`） | 非分区表：`TableRegions`（`name,id,record_regions,indices:[{name,id,regions}]`）；分区表：`[]TableRegions`；`RegionMeta` = `{"region_id":uint64,"leader":Peer\|null,"peers":[]Peer,"region_epoch":RegionEpoch\|null}` | 支持分区名？注意 `TableHandler` 先剥离 `(part)` 后仍调 `handleRegionRequest(tableVal)` 返回全表/全分区 | **实现（S2b）** |
| **表诊断** | `/tables/{db}/{table}/ranges` | `*` | 无 | `200` `application/json`（`WriteData`） | 非分区表：`TableRanges`；分区表：`[]TableRanges`；`{"name","id","table":RangeDetail,"record":RangeDetail,"index":RangeDetail,"indices"?:map[string]RangeDetail}`（`indices` 无索引时省略）；`RangeDetail` = `{"start_key":base64,"end_key":base64,"start_key_hex":lower_hex,"end_key_hex":lower_hex}` | — | **实现（S2b）** |
| **表诊断** | `/tables/{db}/{table}/disk-usage` | `*` | 无 | `200` `application/json`（`WriteData`） | 单个 JSON 数字（`stats.StorageSize`） | 调用 `GetPDRegionStats(tableID, false)` | **实现（S2b）** |
| **表调度** | `/tables/{db}/{table}/scatter`, `/tables/{db}/{table}/stop-scatter` | `*` | 无 | — | — | **围栏 `X`**（决策 B，写 PD scheduler） | **围栏 `X`（S1a）** |
| **Region** | `/regions/meta` | `*` | 无 | `200` `application/json`（`WriteData`） | `[]RegionMeta`（扫描 key range `['m', 'n')`） | — | **实现（S2b）** |
| **Region** | `/regions/hot` | `*` | 无 | `200` `application/json`（`WriteData`） | `{"read":[]HotTableIndex,"write":[]HotTableIndex}` | 复用 `Helper.scrape_hot_info` | **实现（S2b）** |
| **Region** | `/regions/{regionID}` | `*` | 无 | `200` `application/json`（`WriteData`） | `RegionDetail`：`RangeDetail`（`inline` 平铺 `start_key,end_key,start_key_hex,end_key_hex`）+ `"region_id":uint64` + `"frames":[]FrameItem\|null` | `regionID` 忽略内存库（`util.IsMemDB`）；`FrameItem` 的 `record_id,index_name,index_id,index_values` 带 `omitempty` | **实现（S2b）** |
| **MVCC** | `/mvcc/key/{db}/{table}` 与 `/{handle}` | `*` | Common handle 主键列值（区分 `?a=` vs `?a`），可选 `decode=<non-empty>` | `200` `application/json`（`WriteData`） | 默认：`MvccKV` = `{"key":UPPER_HEX,"region_id":uint64,"value":MvccGetByKeyResponse}`；若 `?decode=` 非空且存在值：`{"key":UPPER_HEX,"info":MvccInfo,"data":map[startTsStr]map[colName]str,"decode_error"?:str}`（**无 `region_id`**！） | `parseQuery(..., true)`；`NULL` 值字符串化为 `"nil"`；时间列 `UTC`；分区表无 `(part)` 报错 | **实现（S2b）** |
| **MVCC** | `/mvcc/txn/{startTS}/{db}/{table}` | `*` | 无 | `200` `application/json`（`WriteData`） | `MvccKV\|null` | 范围 `[EncodeTablePrefix(tid), EncodeRowKeyWithHandle(tid, MaxInt64)]`；调用 `Helper.GetMvccByStartTs` | **实现（S2b）** |
| **MVCC** | `/mvcc/hex/{hexKey}` | `*` | 无 | `200` `application/json`（`WriteData`） | `MvccKV`（`key` 为 `strings.ToUpper(hexKey)`） | 非法 hex 报 `400` | **实现（S2b）** |
| **MVCC** | `/mvcc/index/{db}/{table}/{index}` 与 `/{handle}` | `*` | 索引列值 + common handle 主键列值 | `200` `application/json`（`WriteData`） | 2 元素数组 `[idxData, tempIdxData]`（均为 `MvccKV`：正式索引键 + `IndexKey2TempIndexKey` 临时索引键） | 索引名大小写不敏感匹配；缺失索引列报 `400` | **实现（S2b）** |
| **Stats** | `/stats/dump/{db}/{table}` | `*` | `dumpPartitionStats=<bool>`（默认 `true`） | `200` `application/json`（`WriteData`） | `JSONTable`（完整 schema 见 §5.2） | 严格兼容 Go `LOAD STATS`；`static` 分区模式忽略 `dumpPartitionStats=false` | **实现（S3，决策 A）** |
| **Stats** | `/stats/dump/{db}/{table}/{snapshot}` | `*` | 无 | `200` `application/json`（`WriteData`） | `JSONTable`（`is_historical_stats=true` 或回退最新 stats 时 `false`） | `tidb_enable_historical_stats=OFF` 报 `400` `"tidb_enable_historical_stats should be enabled"`；`snapshot` 按进程 `time.Local` 解析 `TIMESTAMP(6)` | **实现（S3，决策 A）** |
| **Stats** | `/stats/priority-queue` | `*` | 无 | — | — | **围栏 `X`**（决策 A） | **围栏 `X`（S1a）** |
| **优化器** | `/plan_replayer/dump/{filename}` | `*` | — | — | — | **围栏 `X`**（决策 A） | **围栏 `X`（S1a）** |
| **优化器** | `/extract_task/dump` | `*` | — | — | — | **围栏 `X`**（决策 A） | **围栏 `X`（S1a）** |
| **TiFlash** | `/tiflash/replica-deprecated` | `*` | — | — | — | **围栏 `X`**（决策 B，GET 依赖 DDL jobs/TiFlash 弃用接口，POST 写 DDL 进度） | **围栏 `X`（S1a）** |
| **Ingest** | `/ingest/max-batch-split-ranges`, `/ingest/max-split-ranges-per-sec`, `/ingest/max-ingest-inflight`, `/ingest/max-ingest-per-sec` | `*` | — | — | — | **围栏 `X`**（决策 B，写 meta；读写均按只读节点不支持处理） | **围栏 `X`（S1a）** |
| **Metrics** | `/metrics/profile` | `*` | `start=<RFC3339>`, `end=<RFC3339>`（默认近 10m）, `type=<sum\|avg\|count\|"">`（默认 `sum`） | `200`，嗅探 `text/plain; charset=utf-8` | Graphviz `.dot` 文本（`digraph "tidb_profile" { ... }`） | 经内部 session 查 `METRICS_SCHEMA.*`（协同 `D12.15` P3）；3 处 Go quirk 按 **`go-bug-kept`（D4）** 保留，详见 §5.4 | **实现（S4b）** |
| **Profiling** | `/debug/pprof/` | `*` | 无 | `200` `text/html; charset=utf-8` | 极简 HTML 索引页（`X-Content-Type-Options: nosniff`），列出支持的 `profile`、`heap` 并注明 Go 运行时专属 profile 在 `tidb-rs` 不可用（匹配 `/` 链接） | 详见 §5.3 | **实现（S4a，决策 C）** |
| **Profiling** | `/debug/pprof/profile` | `*` | `seconds=<int>`（默认 `30`，非正/非法回退 `30`，无上限） | `200` `application/octet-stream` | gzip 压缩的 protobuf pprof（`Content-Disposition: attachment; filename="profile"`, `X-Content-Type-Options: nosniff`） | 对齐 Go `parallelCPUProfiler` 共享采样器并发 fan-out（并发请求均 `200 OK`，绝不返回 `500`）；`go tool pprof -top` 可解析；详见 §5.3 | **实现（S4a，决策 C）** |
| **Profiling** | `/debug/pprof/heap` | `*` | `gc=<int>`（Rust 中忽略）；`debug=<int>`（`0`/省略返回二进制，`>0` 返回 `501`） | `200` `application/octet-stream` | `jemalloc_pprof`（`symbolize`）输出的 gzip 压缩 protobuf pprof（`X-Content-Type-Options: nosniff`） | release 构建默认开启 `heap-prof`；未编译开启 / 运行时 `prof:false` / `prof_active:false` / `debug>0` 均返回 `501` + `X-Go-Pprof: 1`；详见 §5.3 | **实现（S4a，决策 C）** |
| **Profiling** | `/debug/pprof/{goroutine,block,mutex,threadcreate,allocs,trace,cmdline,symbol}` | `*` | — | — | — | **`404 Not Found`**（owner ruling **`R11`** 保持不变），`Content-Type: text/plain; charset=utf-8`, `X-Go-Pprof: 1`，明文说明 `<name>` 为 Go 运行时专属 profile | **保持 `404`（S4a，D3 / `R11`）** |
| **Go 调试** | `/debug/ballast-object-sz`, `/debug/gogc`, `/debug/zip` | `*` | — | — | — | **围栏 `X`**（决策 C） | **围栏 `X`（S1a）** |
| **Web UI** | `/web/trace`, `/web/trace/*`, `/static/*` | `*` | — | — | — | **围栏 `X`**（决策 C） | **围栏 `X`（S1a）** |
| **测试** | `/fail/*`, `/test/{mod}/{op}`, `/test/ddl/hook`, `/test/ttl/trigger/{db}/{table}` | `*` | — | — | — | **围栏 `X`**（决策 B，测试写触发器 / failpoint） | **围栏 `X`（S1a）** |

> 附注：Go `http_status.go:437-444` 仅在 failpoint `enableTestAPI` 启用时注册 `/fail/*` 与 `/test/{mod}/{op}`；`tidb-rs` 按决策 B 对全部 4 个测试路由统一施加只读围栏，避免未注册时被误读为 404 未知路径。

### 2.3 状态端口 gRPC 服务全表（`pkg/server/rpc_server.go` + `http_status.go:496-528`）

| gRPC 方法 | Go 归属 | 现状（`crates/server-bin/src/rpc.rs` / `crates/server/src/coprocessor.rs`） | `D03.2` 处置 |
|---|---|---|---|
| `/tikvpb.Tikv/Coprocessor` | `D03.2`（3 函数已移植） | **已实现**（`CoprocessorServer`：`coprocessor`, `handle_cop_request`, `create_session` + `TypeKill`/`TypeBroadcastQuery`） | 已有（维持） |
| `/tikvpb.Tikv/CoprocessorStream` | `D03.2` | 返回 `Unimplemented`（Go TiDB 仅在 tiKV 路径或流式场景使用，peer `CLUSTER_*` 不调用） | 永久 `X`（S4b 收口） |
| `/tikvpb.Tikv/BatchCommands` | `D03.2` | 返回 `Unimplemented`（client-go 仅对 TiKV 启用 BatchCommands） | 永久 `X`（S4b 收口） |
| `/tikvpb.Tikv/ReportMPPTaskStatus` | `D03.2` | 返回 `Unimplemented`（MPP 协调器回调） | **`DEF.MPP`**（S4b 重标） |
| `/diagnosticspb.Diagnostics/server_info` | `sysutil`（非 `D03.2`） | **已实现**（`crates/server/src/diagnostics.rs`） | 已有 |
| `/diagnosticspb.Diagnostics/search_log` | `sysutil`（非 `D03.2`） | **已实现**（`crates/server/src/diagnostics.rs`） | 已有 |
| `/tipb.TopSQLPubSub/Subscribe` | `D14.3` | **已实现**（`tidb_observe::topsql`） | 已有 |
| `grpc.channelz.v1.Channelz/*` | 外部 grpc-go | 不提供（返回 `Unimplemented`） | 非 `D03.2` |
| `autoid.AutoIDAlloc/*` | `D06.*` / DDL | 不提供（只读节点不分配 AutoID） | 非 `D03.2` |

---

## 3. 全量函数清单与重分类表（138 + 25 + 14 = 177，100% 闭合）

### 3.1 总览汇总（经脚本交叉核验 `func_blocks.tsv`，零遗漏、零重复）

| 处置类别 | 原 `D03.2`（138） | `D12.15 → D03.2`（25） | `X → D03.2`（14） | 合计（**177**） |
|---|---:|---:|---:|---:|
| **已移植（开工前已有 `// go:`）** | **7** | 0 | 0 | **7** |
| **S1a**（底座、围栏、`/info*`、`/settings`、`/labels`、`/upgrade/show`、`/optimize_trace/dump`） | **25** | 0 | 0 | **25** |
| **S1b**（`/schema*`、`/db-table/*`、`/schema_storage*`、`/ddl/history`） | **14** | 0 | 0 | **14** |
| **S2a**（`Helper.GetMvccByStartTs`、`TikvHandlerTool`、`ValueHandler`） | **13** | 0 | 0 | **13** |
| **S2b**（`/tables/*`、`/regions/*`、`/mvcc/*`） | **18** | 0 | 0 | **18** |
| **S3**（`/stats/dump/*` + 只读 JSON dump） | **8** | 0 | **14** | **22** |
| **S4a**（`serveError`、`NewRPCServer` 收口 + `/debug/pprof/{profile,heap}`） | **2** | 0 | 0 | **2** |
| **S4b**（`/metrics/profile` + `inspection_profile.go`） | **2** | **25** | 0 | **27** |
| **`DEF.MPP`** | **1** | 0 | 0 | **1** |
| **永久 `X`** | **48** | 0 | 0 | **48** |
| **总计** | **138** | **25** | **14** | **177** |

> **附注（不在 177 内但本规格涉及）**：
> - `pkg/statistics/{histogram,cmsketch,fmsketch}.go` 的 `HistogramToProto`、`CMSketchToProto`、`FMSketchToProto`（共 **3 个**）：在 `func_blocks.tsv` 中已是 **`[D11.1]`**，S3 补齐实现但不转挂 `D03.2`。
> - `pkg/server/internal/util/util.go` 的 `NewCorsHandler`、`CorsHandler.ServeHTTP`（共 **2 个**）：在 `func_blocks.tsv` 中是 **`[D03.1]`**，S1a 补齐实现但不转挂 `D03.2`。
> - `pkg/util/cpuprofile/{cpuprofile,pprof_api}.go`（共 **23 个**）：在 `func_blocks.tsv` 中是 **`[D00.3]`**，S4a 采用 `pprof` crate 替代，保持 `D00.3` / 备注替代策略，不计入 177。
> - `pkg/statistics/handle/storage/json.go` 中 `JSONTableToBlocks`、`TableStatsFromJSON`、`extendedStatsFromJSON` 属写/`LOAD STATS` 路径，**保持 `X`**；`pkg/statistics/handle/storage/stats_read_writer.go` 中 `PersistStatsBySnapshot`、`LoadStatsFromJSON*`、`Save*`、`Update*`、`Insert*`、`Mark*`、`Change*` 等均属写/BR 路径，**保持 `X`**。
> - 当前已在 `crates/server-bin/src/status.rs` 实现但未在 `tidb-server` 打 `// go:` 的函数（`OptimizeTraceHandler`、`handleDownloadFile`、`isExists`、`LabelHandler.ServeHTTP`、`listenStatusHTTPServer`、`SetCNChecker`、`handleStatus`、`startStatusServerAndRPCServer`）均计入 **S1a**（随迁移至 `crates/server` 补标 `// go:`）。

### 3.2 按文件逐符号明细

| Go 文件 | 数量 | 符号清单与归属 |
|---|---:|---|
| `pkg/server/rpc_server.go` | 7 | **已移植 (3)**：`rpcServer.Coprocessor`、`rpcServer.handleCopRequest`、`rpcServer.createSession`（`crates/server/src/coprocessor.rs:94,118,145`）<br>**S4a (1)**：`NewRPCServer`（端口 gRPC 服务注册对齐 `crates/server`）<br>**`DEF.MPP` (1)**：`rpcServer.ReportMPPTaskStatus`<br>**永久 `X` (2)**：`rpcServer.CoprocessorStream`、`rpcServer.BatchCommands` |
| `pkg/store/helper/helper.go` | 5 | **已移植 (4)**：`NewRegionFrameRange`、`NewFrameItemFromRegionKey`、`RegionFrameRange.GetRecordFrame`、`RegionFrameRange.GetIndexFrame`（`crates/store/src/driver/helper.rs:872,898,972,1009`）<br>**S2a (1)**：`Helper.GetMvccByStartTs` |
| `pkg/server/handler/util.go` | 3 | **S1a (3)**：`WriteError`、`WriteData`、`ExtractTableAndPartitionName` |
| `pkg/server/http_handler.go` | 3 | **S1a (1)**：`Server.newOptimizeTraceHandler`<br>**S2a (1)**：`Server.NewTikvHandlerTool`<br>**永久 `X` (1)**：`Server.newPlanReplayerHandler` |
| `pkg/server/http_status.go` | 15 | **S1a (6)**：`Server.startStatusHTTP`、`Server.listenStatusHTTPServer`、`Server.startHTTPServer`、`Server.startStatusServerAndRPCServer`、`Server.SetCNChecker`、`Server.handleStatus`<br>**S3 (2)**：`Server.newStatsHandler`、`Server.newStatsHistoryHandler`<br>**S4a (1)**：`serveError`<br>**永久 `X` (6)**：`sleepWithCtx`、`newBallast`、`Ballast.GetSize`、`Ballast.SetSize`、`Ballast.GenHTTPHandler`、`Server.newStatsPriorityQueueHandler` |
| `pkg/server/handler/upgrade_handler.go` | 5 | **S1a (3)**：`NewClusterUpgradeHandler`、`ClusterUpgradeHandler.ServeHTTP`、`ClusterUpgradeHandler.showUpgrade`<br>**永久 `X` (2)**：`ClusterUpgradeHandler.StartUpgrade`、`ClusterUpgradeHandler.FinishUpgrade` |
| `pkg/server/handler/optimizor/optimize_trace.go` | 2 | **S1a (2)**：`NewOptimizeTraceHandler`、`OptimizeTraceHandler.ServeHTTP` |
| `pkg/server/handler/optimizor/plan_replayer.go` | 8 | **S1a (2)**：`handleDownloadFile`、`isExists`（`optimize_trace` 复用）<br>**永久 `X` (6)**：`NewPlanReplayerHandler`、`PlanReplayerHandler.ServeHTTP`、`handlePlanReplayerCaptureFile`、`loadSQLMetaFile`、`loadSchemaMeta`、`dumpJSONStatsIntoZip` |
| `pkg/server/handler/optimizor/statistics_handler.go` | 8 | **S3 (6)**：`NewStatsHandler`、`StatsHandler.Domain`、`StatsHandler.ServeHTTP`、`NewStatsHistoryHandler`、`StatsHistoryHandler.ServeHTTP`、`getSnapshotTableInfo`<br>**永久 `X` (2)**：`NewStatsPriorityQueueHandler`、`StatsPriorityQueueHandler.ServeHTTP` |
| `pkg/server/handler/extractorhandler/extractor.go` | 6 | **永久 `X` (6)**：`NewExtractTaskServeHandler`、`ExtractTaskServeHandler.ServeHTTP`、`loadExtractResponse`、`buildExtractTask`、`buildExtractPlanTask`、`extractBoolParam` |
| `pkg/server/handler/ttlhandler/ttl.go` | 2 | **永久 `X` (2)**：`NewTTLJobTriggerHandler`、`TTLJobTriggerHandler.ServeHTTP` |
| `pkg/server/handler/tikv_handler.go` | 11 | **S2a (11)**：`NewTikvHandlerTool`、`TikvHandlerTool.{GetRegionIDByKey,GetHandle,GetMvccByIdxValue,formValue2DatumRow,GetTableID,GetTable,GetPartition,Schema,HandleMvccGetByHex,GetRegionsMeta}` |
| `pkg/server/handler/tikvhandler/tikv_handler.go` | 63 | **S1a (7)**：`NewSettingsHandler`、`SettingsHandler.ServeHTTP`、`NewServerInfoHandler`、`ServerInfoHandler.ServeHTTP`、`NewAllServerInfoHandler`、`AllServerInfoHandler.ServeHTTP`、`LabelHandler.ServeHTTP`<br>**S1b (14)**：`NewSchemaHandler`、`SchemaHandler.ServeHTTP`、`WriteDBTablesData`、`manualWriteJSONArray`、`writeDBSimpleTablesData`、`getTableByIDStr`、`NewSchemaStorageHandler`、`SchemaStorageHandler.ServeHTTP`、`getSchemaTablesStorageInfo`、`NewDDLHistoryJobHandler`、`DDLHistoryJobHandler.ServeHTTP`、`DDLHistoryJobHandler.getHistoryDDL`、`NewDBTableHandler`、`DBTableHandler.ServeHTTP`<br>**S2a (2)**：`ValueHandler.ServeHTTP`、`parseQuery`<br>**S2b (17)**：`createRangeDetail`、`RegionDetail.addTableInRange`、`NewTableHandler`、`TableHandler.{ServeHTTP,handleRegionRequest,handleRangeRequest,getRegionsByID,handleDiskUsageRequest}`、`createTableRanges`、`NewRegionHandler`、`RegionHandler.ServeHTTP`、`NewMvccTxnHandler`、`MvccTxnHandler.{ServeHTTP,handleMvccGetByIdx,handleMvccGetByKey,decodeMvccData,handleMvccGetByTxn}`<br>**S4b (2)**：`NewProfileHandler`、`ProfileHandler.ServeHTTP`<br>**永久 `X` (21)**：`NewDDLResignOwnerHandler`、`DDLResignOwnerHandler.{ServeHTTP,resignDDLOwner}`（3）；`NewFlashReplicaHandler`、`FlashReplicaHandler.{ServeHTTP,getDropOrTruncateTableTiflash,handleStatusReport}`、`appendTiFlashReplicaInfo`、`tableFlashReplicaStatus.checkTableFlashReplicaAvailable`（6）；`TableHandler.{getPDAddr,addScatterSchedule,deleteScatterSchedule,handleScatterTableRequest,handleStopScatterTableRequest}`（5）；`NewTestHandler`、`TestHandler.{ServeHTTP,handleGC,handleGCResolveLocks}`（4）；`DDLHookHandler.ServeHTTP`（1）；`NewIngestConcurrencyHandler`、`IngestConcurrencyHandler.ServeHTTP`（2） |
| `pkg/executor/inspection_profile.go`（**`D12.15 → D03.2`**） | 25 | **S4b (25)**：`NewProfileBuilder`、`metricValueType.String`、`metricValue.{getValue,getComment}`、`metricNode.{getName,getValue,getLabelValue,queryRowsByLabel,initializeMetricValue}`、`profileBuilder.{Collect,Build,getNameID,init,GetTotalValue,GetMaxNodeValue,traversal,addNodeEdge,addNode,addNodeDef,addEdge,ignoreFraction,formatValueByTp,dotColor,genTiDBGCTree,genTiDBQueryTree}` |
| `pkg/statistics/handle/storage/stats_read_writer.go`（**`X → D03.2`**） | 6 | **S3 (6)**：`statsReadWriter.{DumpStatsToJSON,DumpStatsToJSONBySnapshot,DumpHistoricalStatsBySnapshot,getTableHistoricalStatsToJSONWithFallback,tableHistoricalStatsToJSON,TableStatsToJSON}` |
| `pkg/statistics/handle/storage/json.go`（**`X → D03.2`**） | 5 | **S3 (5)**：`dumpJSONExtendedStats`、`dumpJSONCol`、`GenJSONTableFromStats`、`BlocksToJSONTable`、`TableHistoricalStatsToJSON` |
| `pkg/statistics/handle/history/history_stats.go`（**`X → D03.2`**） | 1 | **S3 (1)**：`statsHistoryImpl.CheckHistoricalStatsEnable` |
| `pkg/statistics/handle/usage/predicatecolumn/predicate_column.go`（**`X → D03.2`**） | 2 | **S3 (2)**：`LoadColumnStatsUsageForTable`、`loadColumnStatsUsage` |

**校验恒等式**：`7 (已有) + 24 (S1a) + 14 (S1b) + 15 (S2a) + 17 (S2b) + 22 (S3) + 2 (S4a) + 27 (S4b) + 1 (DEF.MPP) + 48 (X) = 177`。

---

## 4. 架构与分层设计（严格遵守 `layers.toml` DAG）

全部新增 HTTP 业务逻辑落在 **`tidb-server`（rank 16）**，`crates/server-bin/src/status.rs` 仅保留 TCP/TLS/cmux 监听与薄路由转发。跨 crate 落点严格单向向下依赖，**零分层违例**：

```text
rank 16  tidb-server        crates/server/src/http_status/{mod,fence,util,cors,cluster,settings,
                            upgrade,optimize_trace,schema,ddl_history,tikv_tool,value,
                            regions,mvcc,stats,metrics_profile,pprof_http}.rs
                            crates/server/src/coprocessor.rs (已有)
                            (crates/server-bin/src/status.rs 收敛为薄适配器；
                             crates/server-bin 保留全局 allocator + 显式链接 prof-conf crate)
   │
   ├──▶ rank 15  tidb-session       (已有依赖：受限/内部会话执行 /schema_storage 与 /metrics/profile)
   ├──▶ rank 14  tidb-executor      crates/executor/src/inspection_profile.rs (25 funcs, 复用 D12.15 P0 内部 SQL 桥接)
   ├──▶ rank 12  tidb-domain        crates/domain/src/column_stats_usage.rs (+ load_column_stats_usage_for_table)
   │                                crates/domain/src/stats_history.rs (新增：直读 mysql.stats_{meta_history,history} KV)
   │                                crates/domain/src/infosync.rs (+ get_global_server_state)
   ├──▶ rank 11  tidb-store         crates/store/src/driver/helper.rs (+ Helper.get_mvcc_by_start_ts, Region 诊断桥接)
   ├──▶ rank 10  tidb-statistics    crates/statistics/src/{histogram,cmsketch,fmsketch}.rs (+ *_to_proto [D11.1])
   │                                crates/statistics/src/json_dump.rs (新增：JSONTable/JSONColumn DTO + GenJSONTableFromStats + BlocksToJSONTable)
   ├──▶ rank  9  tidb-infoschema    (已有依赖：schema_simple_table_infos, all_schemas, table_by_id, find_table_by_partition_id, DDL history iterator)
   ├──▶ rank  6  tidb-tablecodec    (新增依赖到 tidb-server/Cargo.toml：MVCC/Value/Ranges 编解码)
   ├──▶ rank  5  tidb-kv            crates/kv/src/diag.rs (扩展只读 DiagStorage 方法：与 D12.15 P0 协调)
   ├──▶ rank  4  tidb-codec         (新增依赖到 tidb-server/Cargo.toml：key memcomparable 编解码)
   └──▶ rank  3  tidb-model         (已有依赖：DBInfo/TableInfo/Job::marshal_json)
```

- **为何 `JSONTable` / `GenJSONTableFromStats` / `BlocksToJSONTable` 放 `tidb-statistics`（rank 10）而非 `tidb-domain` / `tidb-server`**：它们是纯内存统计对象到 JSON / gzip block 的转换，不依赖 etcd / InfoCache / Storage，放在 `tidb-statistics` 可同时被单测、`tidb-domain` 与 `tidb-server` 复用；`TableStatsToJSON`、`DumpStatsToJSON*`、`DumpHistoricalStatsBySnapshot` 则位于 `tidb-server`（或 `tidb-domain` 的读协调层，推荐放 `crates/server/src/http_status/stats.rs` 直接编排 `tidb-domain` 的 KV 快照与 `tidb-statistics` 的纯序列化，避免把 `D03.2` 标进 `tidb-domain`）。
- **为何 `inspection_profile.go` 放 `tidb-executor`（rank 14）**：它依赖 `RestrictedSQLExecutor`（`crates/sessionctx/src/expropt/sqlexec.rs`，由 Nora 的 `D12.15` Slice `P0` 落地）以及 `infoschema::MetricTableMap`（`D12.15` P3）；放 `tidb-executor` 避免在 `tidb-server` 复制内部 SQL 桥接。`layers.toml` 中 `tidb-server`（rank 16）已合法依赖 `tidb-executor`（rank 14），无需修改 `layers.toml`！（`inspection_profile.rs` 顶部注明 `D03.2` 归属，`// go:` 标签指向 `pkg/executor/inspection_profile.go`。）
- **依赖增补（`crates/server/Cargo.toml`）**：新增 `tidb-domain`、`tidb-statistics`、`tidb-store`、`tidb-tablecodec`、`tidb-codec`（rank 均严格 `< 16`）、`base64`、`hex`、`protobuf`、`tipb`（移出 dev-deps 为正式依赖）、`pprof`（`prost-codec` + 仅 Unix）；`flate2` 已存在。`jemalloc_pprof`（开启 **`symbolize`** feature）与独立 `prof-conf` crate 仅在 `tidb-server-bin` 的默认 Cargo feature `heap-prof`（Linux `x86_64`/`aarch64` release 默认开启）下启用，见 §5.3。

---

## 5. 关键难点详细设计

### 5.1 统一只读围栏（决策 B）、`/settings`、`/info` 与 `/upgrade/show` 细节

1. **已拍板统一只读围栏契约（D1，决策 B）**：
   - Go v8.5.8 的 `handler.WriteError`（`pkg/server/handler/util.go:77-81`）实际返回 **HTTP `400 Bad Request` + 纯文本 `err.Error()`**（**非 JSON**），Go `http_status` 包内不存在统一错误 JSON 结构体。
   - **最终决议（D1，见 §8）**：统一复用 Go `handler.WriteError` 格式，**不引入 JSON 错误包装** ——
     - HTTP 状态码：**`400 Bad Request`**
     - `Content-Type`：`text/plain; charset=utf-8`（对齐 Go `WriteError` / `net/http` 嗅探结果）
     - Body（**无 JSON 包装、无尾部换行**）：
       ```text
       this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node
       ```
   - **全部围栏路径（16 类）**：
     - `/upgrade/start`, `/upgrade/finish`
     - `/ddl/owner/resign`
     - `/tables/{db}/{table}/scatter`, `/tables/{db}/{table}/stop-scatter`
     - `/tiflash/replica-deprecated`
     - `/ingest/max-batch-split-ranges`, `/ingest/max-split-ranges-per-sec`, `/ingest/max-ingest-inflight`, `/ingest/max-ingest-per-sec`
     - `/stats/priority-queue`
     - `/plan_replayer/dump/{filename}`
     - `/extract_task/dump`
     - `/debug/ballast-object-sz`, `/debug/gogc`, `/debug/zip`
     - `/web/trace`, `/web/trace/*`, `/static/*`
     - `/fail/*`, `/test/{mod}/{op}`, `/test/ddl/hook`, `/test/ttl/trigger/{db}/{table}`
   - **`POST /settings` 围栏预扫与顺序生效规则**：解析表单与 query 参数后，**先扫描全部键**：若包含 `tidb_enable_async_commit`、`tidb_enable_1pc`、`tidb_enable_mutation_checker` 中任意非空参数，在修改**任何**节点本地参数之前直接返回上述 `400 Bad Request` `WriteError` 只读围栏错误（**仅该围栏预扫为原子拒绝**）。一旦通过围栏预扫，其余 8 个节点本地安全参数按 Go 精确顺序（`tikv_handler.go:418-576`）逐项校验并依次应用：若后续参数校验失败，**保留此前已生效的本地修改**（与 Go 行为一致）；全部成功返回 `200 OK` 空体（对齐 Go，修正当前 `status.rs:1451` 返回 `"success\n"` 的差异；另注 Go 允许多次提交无参数时 200 空体，需核对现有单测）。
   - **`GET /settings` 私钥脱敏**：必须调用与 `GET /config` 相同的 `sanitize_config_for_http`（清空 `security.{ssl-key,cluster-ssl-key,session-token-signing-key}`），防止经 `/settings` 旁路泄露私钥路径；输出 1 空格缩进（`WriteData`）。
   - **`/status` 的 `status.init_stats_percentage`**：当前 `status.rs:1663` 缺少嵌套 `"status"` 对象。S1a 补齐 `{"connections":N,"version":"...","git_hash":"...","status":{"init_stats_percentage":P}}`，`P` 读取 `tidb-statistics` 的初始化进度（`min(100.0, p)`；若未启用/已完成则为 `100.0`）。
   - **`/info` 与 `/info/all` 的 `disable_rpc` 字段**：`crates/domain/src/infosync.rs:278-297` 的 `ServerInfo` 含有 ADR 0005 扩展字段 `disable_rpc: bool`（Go v8.5.8 无此字段）。`GET /info` 与 `/info/all` 直接复用 `infosync::ServerInfo`（与 etcd `/tidb/server/info` 保持一致），并在 `docs/compatibility.md` 注记此只读扩展字段（Go JSON 反序列化器忽略未知字段）；`/info` 的 `gogc` 固定输出 `0`（无 Go GC）、`max_procs` 输出当前工作线程池并发度（`std::thread::available_parallelism` 或配置值）、`is_owner` 固定 `false`。
   - **`POST /upgrade/show` 读路径与 Go 双写 Bug（D2：`go-bug-kept`）**：
     - Go 读取 etcd `/tidb/server/global_state`（`pkg/ddl/util/util.go:65`，JSON `{"state":"upgrading" | ""}`）；在 `crates/domain/src/infosync.rs` 新增 `get_global_server_state()`（3s 超时，key 不存在返回 `StateNormalRunning = ""`）。
     - **已拍板 `go-bug-kept`（D2，依据 owner 2026-12-18 非致命 Go bug 策略）**：`pkg/server/handler/upgrade_handler.go:59,79` 在 `case "show": err = h.showUpgrade(w)` 已调用 `WriteData(w, ...)` 写完 JSON 后未 `return`，继续落到行 79 再次调用 `WriteData(w, "success!")`。`tidb-rs` 完整保留该双写拼接行为（Go v8.5.8 实测：`200`、`Content-Length: 40`、`"The cluster state is normal.""success!"`），同步记入 `docs/compatibility.md` + `rulings.toml`。
     - 升级态 `all_servers_diff_info`（注意字段名无尾 `s`！）仅在 `upgraded_percent != 100` 时输出；若 `all_servers_info` 为空则保护不除零（返回 `400`）。

### 5.2 统计信息 JSON Dump 与历史统计（决策 A）

#### 5.2.1 Exact Go `encoding/json` 契约（核验自 `pkg/statistics/handle/util/util.go:303-365` 与 `go-tipb@v0.0.0-20260605083900-f9f651ef5fbc/go-tipb/analyze.pb.go:540-821`）

Go `handler.WriteData` 使用标准库 `encoding/json.MarshalIndent(data, "", " ")`（**非 `jsonpb`**！），因此字段名、`omitempty`、base64 与枚举编码完全遵循 Go struct tags：

**`JSONTable`**（所有字段均**无** `omitempty`；nil map/slice 输出 `null`，但 dump 路径中 `columns`/`indices` 始终经 `make` 初始化而恒输出 `{}`）：

| JSON 字段 | Go 类型 | Rust 序列化规则 |
|---|---|---|
| `columns` | `map[string]*JSONColumn` | key = `col.info.name.l`（小写）；`GenJSONTableFromStats` 始终 `make` 初始化，故 dump 路径使用 `BTreeMap<String, JSONColumn>`（保序，恒输出 `{}` 而非 `null`）；仅在 `BlocksToJSONTable` 反序列化外部历史块时使用 `Option` / `#[serde(default)]` |
| `indices` | `map[string]*JSONColumn` | key = `idx.info.name.l`（小写）；同 `columns`，dump 路径使用 `BTreeMap<String, JSONColumn>`（恒输出 `{}` 而非 `null`）；仅在 `BlocksToJSONTable` 反序列化外部历史块时使用 `Option` / `#[serde(default)]` |
| `partitions` | `map[string]*JSONTable` | 非分区表为 `null`；分区表 key = `def.name.l` 及 `"global"`（若存在） |
| `database_name` | `string` | 保留路径参数原始大小写（对齐 Go `params[handler.DBName]`） |
| `table_name` | `string` | `table_info.name.l`（小写！） |
| `ext_stats` | `[]*JSONExtendedStats` | 无扩展统计时为 `null`（**不是 `[]`**！） |
| `predicate_columns` | `[]*JSONPredicateColumn` | `col_stats_usage == nil` 时为 `null`；空 map 时为 `[]`（按 `id` 排序保证确定性） |
| `count` | `int64` | `tbl.realtime_count` |
| `modify_count` | `int64` | `tbl.modify_count` |
| `version` | `uint64` | `tbl.version` |
| `is_historical_stats` | `bool` | 历史快照为 `true`，否则 `false` |

**`JSONColumn`**（均无 `omitempty`）：`histogram` (`*tipb.Histogram`, 可 `null`), `cm_sketch` (`*tipb.CMSketch`, `cmsketch != nil || topn != nil` 时输出，否则 `null`), `fm_sketch` (`*tipb.FMSketch`, 索引恒为 `null`), `stats_ver` (`*int64`, 可 `null`), `null_count` (`int64`), `tot_col_size` (`int64`), `last_update_version` (`uint64`), `correlation` (`float64`)。

**`JSONExtendedStats`**：`stats_name` (`string`), `string_vals` (`string`), `cols` (`[]int64`), `scalar_vals` (`float64`), `type` (`uint8`)。

**`JSONPredicateColumn`**：`last_used_at` (`*string`, UTC `YYYY-MM-DD HH:MM:SS` 或 `null`), `last_analyzed_at` (`*string` 或 `null`), `id` (`int64`)。

**嵌套 `tipb` protobuf JSON tags（务必逐字段对齐！）**：

| Struct | 字段 | JSON 名 | `omitempty` | 编码规则 |
|---|---|---|---|---|
| `tipb.Histogram` | `Ndv` | `ndv` | **否** | `i64`（0 也要输出） |
| | `Buckets` | `buckets` | **是** | 空/nil 省略 |
| `tipb.Bucket` | `Count` | `count` | **否** | `i64` |
| | `LowerBound` | `lower_bound` | **是** | 标准 base64（空字节省略！） |
| | `UpperBound` | `upper_bound` | **是** | 标准 base64（空字节省略！） |
| | `Repeats` | `repeats` | **否** | `i64` |
| | `Ndv` | `ndv` | **是** | `*i64`（`HistogramToProto` 始终传 `&b.NDV`，故指向 0 也**输出** `"ndv":0`！） |
| `tipb.CMSketch` | `Rows` | `rows` | **是** | 空/nil 省略 |
| | `TopN` | `top_n` | **是** | 空/nil 省略 |
| | `DefaultValue` | `default_value` | **否** | `u64` |
| `tipb.CMSketchRow` | `Counters` | `counters` | **是** | `[]u32`（空省略） |
| `tipb.CMSketchTopN` | `Data` | `data` | **是** | 标准 base64（空省略） |
| | `Count` | `count` | **否** | `u64` |
| `tipb.FMSketch` | `Mask` | `mask` | **否** | `u64` |
| | `Hashset` | `hashset` | **是** | `[]u64`（排序后输出，保证确定性；空省略） |

> **关键细节**：`GenJSONTableFromStats`（`json.go:112`）在调用 `dumpJSONCol` 前必须对列直方图执行 `col.convert_to(UTC_WITH_ALLOW_INVALID_DATE_CTX, TypeBlob)`（`crates/statistics/src/histogram.rs:579` 已存在），确保 `lower_bound`/`upper_bound` 为 `BytesDatum`；注意 `rust-protobuf 2.8` 生成的 `tipb::*` 不派生 `serde::Serialize`，因此在 `crates/statistics/src/json_dump.rs` 定义带精确 `#[serde(rename = ..., skip_serializing_if = ...)]` 的轻量 DTO，再经 `tidb_base::gostd::json::marshal_indent` 输出 1 空格缩进 + Go HTML 转义的 JSON。

#### 5.2.2 历史统计读取与回退语义

1. **`CheckHistoricalStatsEnable`**：读取全局系统变量 `tidb_enable_historical_stats`（经 live `GlobalVarAccessor` / `SysVarCache`）；关闭时立即返回 `400` `"tidb_enable_historical_stats should be enabled"`（`statistics_handler.go:102-105`）。
2. **`snapshot` 解析**：按进程本地时区 `time.Local` 调用 `types::parse_time(..., mysql::TypeTimestamp, 6)` -> `go_time(local)` -> `oracle::go_time_to_ts`。
3. **快照 InfoSchema 回退**：调用 `Domain::get_snapshot_info_schema(snapshot)`（`crates/domain/src/domain.rs:1128` 已有）；失败时记录 INFO 日志并回退最新 `InfoSchemaV2`（`statistics_handler.go:120-129`）。
4. **直读 KV `mysql.stats_meta_history` 与 `mysql.stats_history`**（`crates/domain/src/stats_history.rs`，沿用 `stats_kv.rs` 与 `column_stats_usage.rs` 双布局兼容模式，避免为只读 HTTP 构造完整 SQL 执行器）：
   - 对 `physical_id` 与 `snapshot`：
     1. 查 `mysql.stats_meta_history` 中 `table_id = physical_id AND version <= snapshot` 的最大 `version` -> 取 `modify_count, count`；若无记录返回 `exist = false`。
     2. 查 `mysql.stats_history` 中 `table_id = physical_id AND version <= snapshot` 的最大 `version` -> 按 `seq_no` 升序收集 `stats_data` 字节块。
     3. 拼接字节块并用 `flate2::read::GzDecoder` 解压反序列化为 `JSONTable`（不复制 Go `json.go:311` 在 `ReadAll` 前调 `Close()` 的写法），覆写 `count`、`modify_count`、`is_historical_stats = true`。
   - 若 `exist == false`，按 Go `getTableHistoricalStatsToJSONWithFallback`（`stats_read_writer.go:560-566`）回退至 `TableStatsToJSON(db, tbl, physical_id, 0)`（注意 `snapshot == 0` 时 `fallback = false`）；`StatsHistoryHandler` 丢弃 `fallbackTbls` 直接 `WriteData(w, js)`。
5. **`LoadColumnStatsUsageForTable`**：在 `crates/domain/src/column_stats_usage.rs` 新增按 `table_id` 前缀/索引定位的 `load_column_stats_usage_for_table(store, info_cache, policy, table_id)`（复用现有 `decode_record_datums` / `datum_opt_utc_time`，以 UTC 字符串格式化）。
6. **`dumpPartitionStats`**：默认 `true`；通过 `strconv::parse_bool` 解析；从 live 全局系统变量读取 `tidb_partition_prune_mode`（`static` / `static-only` 强制转储全部分区，`dynamic` 下由 `dumpPartitionStats` 控制）。
7. **E2E 回环验收**：在真实 Go TiDB v8.5.8 集群上 `ANALYZE TABLE` 后，从 `tidb-rs` 拉取 `/stats/dump/{db}/{table}` 与 `/stats/dump/{db}/{table}/{snapshot}`，逐字段比对 Go `/stats/dump/...` 输出，并执行 **`LOAD STATS '<dump.json>'` 于 Go TiDB v8.5.8** 后比对 `SHOW STATS_META`、`SHOW STATS_HISTOGRAMS`、`SHOW STATS_BUCKETS`、`SHOW STATS_TOPN`！

### 5.3 Profiling：`/debug/pprof/`、`/debug/pprof/profile` 与 `/debug/pprof/heap`（决策 C）

1. **CPU Profile（`/debug/pprof/profile`）**：
   - 依赖：`pprof = { version = "0.15", features = ["prost-codec"] }` + 现有 `flate2` gzip 编码（仅 Unix 目标 `cfg(unix)` 编译；非 Unix 返回 `501`）。
   - 参数：`?seconds=N`，解析为 `i64`；缺失、非法或 `<= 0` 回退 `30`。**不设 `seconds > 300 -> 400` 非 Go 上限**（Go `pprof_api.go:42-45` 仅校验 `http.Server.WriteTimeout`，而 `http_status.go:495` 未设置 `WriteTimeout`，故 Go 从不截断/拒绝大 `seconds`）。
   - **并发共享采样器（对齐 Go `parallelCPUProfiler`，`pkg/util/cpuprofile/cpuprofile.go:89-220`）**：
     - 维护单个后台采样器；只要活跃消费者数 `>= 1`，即循环执行 **1 秒一轮**的采样：
       ```rust
       pprof::ProfilerGuardBuilder::default()
           .frequency(100)
           .blocklist(&["libc", "libgcc", "pthread", "vdso", "_rjem_"])
           .build()
       ```
       每轮结束生成一份 `pprof::protos::Profile`，并向当前全部已注册消费者广播 fan-out。
     - 每个消费者按其请求的 `seconds` 收集对应轮次的 `Profile`，合并为单个合法 `Profile` 后 gzip 压缩并输出 `200 OK`。
     - 连续 profiling（每分钟抓取 `/debug/pprof/profile`）与手工 Dashboard profiling 并发请求**必须全部返回 `200 OK`**，**绝不对第二个并发请求返回 `500`**。
     - 当最后一个消费者注销时（包括客户端断开连接触发 `Drop`），后台采样器自动停止，避免空转采样与 `SIGPROF` 泄漏。
   - 响应头：`X-Content-Type-Options: nosniff`、`Content-Type: application/octet-stream`、`Content-Disposition: attachment; filename="profile"`；Body 为 gzip 压缩的 pprof `Profile` protobuf。
   - 符号化：依赖仓库既有 `[profile.release] debug = "limited"`（`Cargo.toml:285`），`go tool pprof -top` 直接展示完整 Rust 函数名与行号。
2. **Heap Profile（`/debug/pprof/heap`）**：
   - 依赖与默认开关：`tikv-jemallocator = { version = "0.6", features = ["profiling"] }` + `jemalloc_pprof`（**必须启用 `symbolize` feature**，确保 `go tool pprof -top` 解析出 Rust 函数名而非裸十六进制地址）。在二进制 crate `tidb-server-bin` 上作为 **default Cargo feature `heap-prof`**，在受支持的 Unix 目标（`Linux x86_64`/`aarch64`）的 **release 构建中默认启用**；可通过构建参数（`--no-default-features` / 关闭 `heap-prof`）或运行时环境变量（`_RJEM_MALLOC_CONF=prof:false`）关闭。
   - `_rjem_malloc_conf` 与链接防裁剪：通过独立极小 `prof-conf` crate（避免触碰 `crates/server/src/lib.rs:19` `#![deny(unsafe_code)]` 与 `crates/server-bin/src/main.rs:6` `#![forbid(unsafe_code)]`）导出：
     ```rust
     #[cfg(all(feature = "heap-prof", unix))]
     #[unsafe(export_name = "_rjem_malloc_conf")]
     pub static MALLOC_CONF: &[u8] = b"prof:true,prof_active:true,lg_prof_sample:21,background_thread:true\0";
     ```
     必须在 `crates/server-bin/src/main.rs` 中显式引用 `prof-conf`（如 `use prof_conf as _;` 并配合 `#[used]` 活跃符号引用或调用 `prof_conf::ensure_linked()`），防止 `rustc`/`lld` 丢弃该 crate 或裁剪 `_rjem_malloc_conf`。
     **关键链接与符号验证**：`tikv-jemallocator` 默认使用 `_rjem_` 符号前缀，不会覆盖 libc `malloc`。S4a 实施时必须执行 `nm` 确认 `_rjem_malloc_conf` 确实出现在最终二进制中，并执行 `nm -D target/release/tidb-server | grep -E 'malloc$|_rjem_malloc'` 确认与 `grpcio-sys` / `openssl` / `tikv_util` 零符号冲突。
   - **性能开销门禁与运行时 kill switch**：由于内置 `_rjem_malloc_conf` 默认为 `prof:true,prof_active:true,lg_prof_sample:21`（平均每 2 MiB 采样一次；最初为 512 KiB，与 Go 相同，但实测占短查询约 2% 的 CPU，2 MiB 不到 1%），S4a **必须实测 sysbench 吞吐/延迟差异**（`prof_active:true,lg_prof_sample:21` 对比 `_RJEM_MALLOC_CONF=prof:false`），并在 `docs/compatibility.md` 记录运行时 kill switch（`_RJEM_MALLOC_CONF=prof:false` 或 `_RJEM_MALLOC_CONF=prof_active:false`）。
   - **完整回退与 `501` 边界（绝不 panic、绝不返回 `500` 或空 `200`）**：
     - **(a) 构建期未启用**（`--no-default-features` / 未开启 `heap-prof`，或目标平台构建 `jemalloc_pprof` 受限）：返回 `501 Not Implemented` + `X-Go-Pprof: 1` + `"heap profiling is not enabled in this build"`（经 `serveError` 输出，附尾换行）。
     - **(b) 运行期关闭（`_RJEM_MALLOC_CONF=prof:false`）**：即便编译期开启了 `heap-prof`，若运行时通过 `_RJEM_MALLOC_CONF=prof:false` 覆盖内置 `_rjem_malloc_conf`，`jemalloc_pprof::PROF_CTL` 为 `None`；必须返回 `501 Not Implemented` + `X-Go-Pprof: 1` + `"heap profiling is disabled at runtime (prof:false)"`。
     - **(c) 运行期未激活（`prof_active=false`）**：显式检查 `prof_ctl.activated()`（或 `tikv_jemalloc_ctl::profiling::prof_active`）；为 `false` 时返回 `501 Not Implemented` + `X-Go-Pprof: 1` + `"heap profiling is inactive (prof_active:false)"`。**禁止按需自动激活**，以尊重运维的运行时 kill switch。
     - **(d) `?debug=1`（或任意 `debug > 0`）文本格式**：Go 对 `debug > 0` 返回可读文本 dump；`tidb-rs` 仅支持二进制 pprof protobuf（`debug=0` 或省略），`debug > 0` 返回 `501 Not Implemented` + `X-Go-Pprof: 1` + `"text-format heap debug dump (debug>0) is not supported on tidb-rs"`（记入 `docs/compatibility.md`）。
   - 响应头：`X-Content-Type-Options: nosniff`、`Content-Type: application/octet-stream`（`gc=1` 查询参数在 Rust 中静默忽略，无 Go GC）。
   - 验收：对运行中的 `tidb-server` 并发抓取多路 `/debug/pprof/profile?seconds=5`（全部 `200 OK`）与 `/debug/pprof/heap`，均经 **`go tool pprof -top`** 校验返回非空**符号化 Rust 函数名**采样栈且退出码为 `0`；另逐项验证 `prof:false`、`prof_active:false`、`?debug=1` 均返回 `501` + `X-Go-Pprof: 1`。
3. **索引页 `/debug/pprof/` 与 Go 专属子路径（D3 / `R11`）**：
   - **`/debug/pprof/`（精确索引路径）**：Go `net/http/pprof.Index` 返回 HTML 索引页；`tidb-rs` 返回 **`200 OK`**（`Content-Type: text/html; charset=utf-8`、`X-Content-Type-Options: nosniff`），输出极简 HTML 索引页列出受支持的 profile（`profile`、`heap`），并注明 Go 运行时专属 profile 在 `tidb-rs` 上不可用（与 `/` 页面中的 `/debug/pprof/` 链接保持一致）。
   - **8 个 Go 专属子路径**（`/debug/pprof/{goroutine,block,mutex,threadcreate,allocs,trace,cmdline,symbol}`）：严格遵循 owner ruling **`R11`**（`pprof-goroutine-mutex-unsupported`，`approver = "zhigang-du"`），**保持 HTTP `404 Not Found`**，调用 `serveError(404, "<name> profile is not supported on tidb-rs (Go runtime only)")`（`Content-Type: text/plain; charset=utf-8`、`X-Go-Pprof: 1`）。`rulings.toml` 中 `R11` **维持 `404` 不改**；`docs/compatibility.md:48` 仅补充完整子路径清单与响应正文说明（见 §7、§8 D3）。

### 5.4 `/metrics/profile`（`inspection_profile.go` 25 函数）

- **依赖协同**：依赖 Nora 的 `D12.15` Slice `P0`（`crates/sessionctx/src/expropt/sqlexec.rs` 内部无权限限制 session 的异步受限 SQL 桥接）与 Slice `P3`（`METRICS_SCHEMA.*` + `UserPrivileges.is_metric_table` 接线）。
- **实现位置**：`crates/executor/src/inspection_profile.rs`（25 函数完整移植 `ProfileBuilder` 与 `genTiDBQueryTree`/`genTiDBGCTree`），`crates/server/src/http_status/metrics_profile.rs`（`ProfileHandler` 解析 RFC3339 `start`/`end` 与 `type`）。
- **Go 已知 Quirks（已拍板 `go-bug-kept`，D4，依据 owner 2026-12-18 非致命 Go bug 策略）**：
  1. `inspection_profile.go:181-183, 240-242, 275-277`：`n.unit` 除数在 `total_time` 与 `duration` quantile 的回调中被应用了**两次**（而 `total_count` 仅一次）。
  2. `inspection_profile.go:581`：微秒分支格式串写为 `"%.2f ms"`（实际是微秒量级）。
  3. `inspection_profile.go:285`：`cnt == 0` 时 `totalValue / float64(cnt)` 产生 `NaN`，Go 打印 `-2562047h47m16.854775808s`。
  - 以上 3 处均原样保留（`go-bug-kept`），确保与 Go TiDB v8.5.8 `.dot` 输出逐字节一致，并同步登记至 `docs/compatibility.md`。
- **无 Prometheus 行为**：与 `D12.15` P3 一致，内部 SQL 返回 `[domain:9009]Prometheus address is not set in PD and etcd`，`ProfileHandler` 经 `WriteError` 返回 `400`。

### 5.5 MVCC 与 Region/Table 诊断 API

1. **`client-rust` 最小增量（S2a）**：
   - 新增 `TransactionClient::mvcc_get_by_start_ts(&self, start_ts: u64, retry_backoff: Backoff) -> Result<...>`（复用既有 `src/generated/tikvpb.rs:1562` `mvcc_get_by_start_ts` RPC，设置 `CommandPri::Low` 与单 region 定位）及 `list_region_ids_in_key_range` / `batch_scan_regions`（复用 `src/pd/cluster.rs:137`）与 `get_region_id_by_key` 暴露给 `tidb-store`。
   - **与 `D12.15` P0 协同**：`D12.15` P0 已计划在 `DiagStorage` 新增 `load_regions_with_leader`（底层调用 `pd_client.load_regions_in_key_range`）；S2a 优先复用该方法承载 `/tables/{db}/{table}/regions`，仅补齐缺口方法（`mvcc_get_by_start_ts`、`get_region_id_by_key`、`locate_region_by_id`）。
2. **`Helper.GetMvccByStartTs`（`crates/store/src/driver/helper.rs`）**：按 Go `helper.go:228-290` 循环定位 `[startKey, endKey)` 覆盖的 region，逐 region 发 `MvccGetByStartTsRequest { start_ts }`（`CommandPri_Low`），遇 `region_error` 重试（带 5000ms backoff budget，修复 Go 无限循环无 backoff 风险或注明差异），找到非空 `data.key` 即返回 `MvccKV { key: UPPER_HEX, region_id, value }`，越过 `endKey` 或遇到空 `region.EndKey` 返回 `Ok(None)`。
3. **`TikvHandlerTool`（11 函数）**：
   - `parseQuery(raw, shouldUnescape)` 精确区分 `?a=`（`Some([""])`）与 `?a`（`None`，即 SQL `NULL`）。
   - `ValueHandler` 调 `parseQuery(raw, false)`（保留 base64 `+` 号不被改为空格！），`defaultDecimal = 6`，时区 `UTC`。
   - `GetHandle`：int handle 拒绝 clustered common handle 表；common handle 经 `formValue2DatumRow` + `TruncateIndexValues` + `codec::encode_key(UTC)` 构造。
   - `GetMvccByIdxValue`：返回 2 元素数组 `[idxData, tempIdxData]`（应用 `IndexKey2TempIndexKey`）。
   - `GetPartition`：保留 Go 报错拼写（`go-bug-kept`：`"is not a partitionted table"`）。
4. **`MvccKV` / `RegionMeta` JSON 精确编码**（核验自 `kvproto` `kvrpcpb.pb.go:5919,9127,9235,9287,9419`、`metapb.pb.go:447,833`）：
   - `encoding/json` 将 `[]byte` 编为标准 base64，枚举 `Op`/`PeerRole` 编为 `int32` 数值，**全部字段均带 `omitempty`**（零值 / `0` / `false` / `""` / 空切片省略）。

---

## 6. 独立可合入切片规划与统一 E2E 比对契约（每 PR 严控 `<= ~2,000` 行）

### 6.1 切片规划表

| 切片 | 目标范围与主要文件 | 涉及函数数（`D03.2` 口径） | 预估增量（LoC） | 依赖 | E2E 验收（按 §6.2 比对器对比 Go v8.5.8） |
|---|---|---:|---:|---|---|
| **S1a** | `http_status/{mod,fence,util,cors,cluster,settings,upgrade,optimize_trace}.rs` + `tidb-server-bin/src/status.rs` 瘦身 + `domain/infosync.rs`（`get_global_server_state`）+ `docs/compatibility.md`（围栏） | **24**（含迁入/补标既有 `status.rs` 路由；另含既有已移植 `rpc_server`/`helper` 7 函数，tracker 合计 31） | ~1,400–1,800 | `D06.5` 关块 | 按 §6.2 对比 `/`, `/status`, `/info`, `/info/all`, `/settings` (GET+8安全POST+3围栏POST原子拒+顺序生效), `/labels`, `/upgrade/show`（含 `go-bug-kept` 双写）, `/optimize_trace/dump`, CORS 头、全部 16 类围栏路由（`400` `WriteError` 纯文本）、Cluster TLS + 明文 `/health`。 |
| **S1b** | `http_status/{schema,ddl_history}.rs`（`/schema*`, `/db-table/{tableID}`, `/schema_storage*`, `/ddl/history`） | **14** | ~1,100–1,450 | S1a | 按 §6.2 对比 `/schema`, `/schema/{db}`, `?id_name_only=true`, `/schema/{db}/{table}`, `?table_id=`, `?table_ids=`, `/db-table/{tableID}`（含分区 ID）, `/schema_storage*`（单对象 vs 数组，含空 `results` `400` 保护）, `/ddl/history`（分页与边界报错）。 |
| **S2a** | `dulao5/client-rust` 最小 PR（`mvcc_get_by_start_ts` + region helpers）+ `tidb-kv/diag.rs` + `tidb-store/driver/helper.rs`（`GetMvccByStartTs`）+ `http_status/{tikv_tool,value}.rs` | **15**（含 `Server.NewTikvHandlerTool`、`Helper.GetMvccByStartTs`、`parseQuery`） | ~900–1,300（跨 2 仓） | S1a（与 `D12.15` P0 协调 `DiagStorage`） | 单测 + mock TiKV 验证 `GetMvccByStartTs`（region 分裂/重试/空结果）；按 §6.2 对比 `/tables/{colID}/{colTp}/{colFlag}/{colLen}?rowBin=...`（含 `+` base64、NULL、多数据类型与错误路径）。 |
| **S2b** | `http_status/{regions,mvcc}.rs`（`/tables/*/{regions,ranges,disk-usage}`, `/regions/{meta,hot,{regionID}}`, `/mvcc/{key,txn,hex,index}/*`） | **17**（`parseQuery` 已随 S2a 落地） | ~1,400–1,850 | S2a | 按 §6.2 对比非分区表与分区表的 `regions`/`ranges`/`disk-usage`、`/regions/meta`、`/regions/hot`、`/regions/{id}`；`/mvcc/key`（含 `?decode=1` 与 clustered PK）、`/mvcc/txn`、`/mvcc/hex`、`/mvcc/index`（双元素数组 + `?a=` vs `?a`）及错误路径。 |
| **S3** | `tidb-statistics/{histogram,cmsketch,fmsketch}.rs`（3 个 `*_to_proto` `[D11.1]`）+ `tidb-statistics/json_dump.rs` + `tidb-domain/{column_stats_usage,stats_history}.rs` + `http_status/stats.rs`（`/stats/dump/*`） | **22**（原 8 + `X→D03.2` 14；另 3 个 `[D11.1]`） | ~1,400–1,800 | S1a（可与 S2 并行） | 按 §6.2 对比 Go `/stats/dump/{db}/{table}`（含 `dumpPartitionStats=true/false`、static/dynamic 模式、TopN/CM/FM/ExtStats/PredicateCols、`columns`/`indices` `{}`）与 `/stats/dump/{db}/{table}/{snapshot}`（命中 + 回退 + OFF 报错）；**Go TiDB v8.5.8 实机 `LOAD STATS` 回环验证！** |
| **S4a** | 隔离 `prof-conf` crate（`_rjem_malloc_conf`，`main.rs` 显式引用防裁剪）+ `tidb-server-bin` 默认 feature `heap-prof` + `http_status/pprof_http.rs`（`/debug/pprof/` HTML 索引、CPU `parallelCPUProfiler` 共享采样器、Heap `jemalloc_pprof` `symbolize`、`404` Go 专属子路径 + `serveError`）+ `NewRPCServer` 收口 + `docs/compatibility.md`（`rulings.toml` `R11` 保持 `404`） | **2**（另替代 `D00.3` `cpuprofile`） | ~800–1,100 | S1a（可与 S2/S3 并行） | `nm` 确认 `_rjem_malloc_conf` 保留且与 libc `malloc` 零冲突；sysbench 对比 `prof_active:true,lg_prof_sample:19` vs `_RJEM_MALLOC_CONF=prof:false` 开销；并发双请求 CPU profile（模拟连续 profiling + Dashboard）均 `200 OK`、无 `seconds > 300` 上限、末消费者 `Drop` 停采；`go tool pprof -top` 验证 CPU & Heap 非空符号化 Rust 函数名（退出码 `0`）；验证 `prof:false` / `prof_active:false` / `?debug=1` 均返回 `501` + `X-Go-Pprof: 1`；`/debug/pprof/` 返回 `200 text/html`；8 个 Go 专属子路径保持 `404` + `X-Go-Pprof: 1`（`R11`）。 |
| **S4b** | `crates/executor/src/inspection_profile.rs`（25 函数）+ `http_status/metrics_profile.rs`（`/metrics/profile`）+ `tidb-rs-tracker` 关块 PR（`D12.15→D03.2` 25 + `X→D03.2` 14 + `DEF.MPP` 1 + `X` 48 收口） | **27**（原 2 + `D12.15→D03.2` 25） | ~1,100–1,400 | S1a + `D12.15` P0/P3 | 无 Prometheus 精确报 `9009`（`400` `WriteError`）；有 Prometheus（mock 或实机）按 §6.2 对比 Go `/metrics/profile?type=sum\|avg\|count` `.dot` 节点/边/权重（含 3 处 `go-bug-kept`）；tracker `blocks_done` 校验通过。 |

> **并行度与启动优先级**：切片编号顺序保持不变。S1a 合入后，**S1b、S2a、S3、S4a** 四条线彼此无文件冲突，可并行推进（遵守每 PR <= ~2k 行与 WIP 上限）；其中**优先最先启动 S4a（profiling）**，因为持续 profiling 每分钟会查询 `/debug/pprof/profile`。

### 6.2 统一 E2E 差分比对器契约（全切片 S1a–S4b 共用）

所有切片（S1a、S1b、S2a、S2b、S3、S4a、S4b）针对真实 Go TiDB v8.5.8 的 E2E 验收统一复用同一套差分比对器。比对器向 Go v8.5.8 与 `tidb-rs` 发送**完全相同的 HTTP 请求**，并逐项断言：

1. **HTTP 状态码精确一致**（已记录的显式差异除外，如只读围栏路由、`heap` 的 `501` 降级边界、`R11` 的 8 个 Go 专属 pprof `404` 路由）。
2. **关键响应头精确一致**：始终断言 `Content-Type`；若任一侧设置了以下头部，则精确比对：`Access-Control-Allow-Origin`、`Access-Control-Allow-Methods`、`X-Go-Pprof`、`Content-Disposition`、`X-Content-Type-Options`。
3. **响应体逐字节一致（仅允许以下显式归一化）**：
   - **易变运行时 / 集群字段**：`connections`、`start_timestamp`、`ddl_id`、`server_id`、`ip` / `listening_port` / `status_port`、`owner_id`、`version` / `git_hash`（含 SemVer `+tidb-rs.<hash>`）、`init_stats_percentage`、`region_id` / `region_epoch` / `leader` / `peers`（独立集群对比时归一化；共享同一集群时精确比对）、DDL job 时间戳、`last_used_at` / `last_analyzed_at` / `stats.version`、以及二进制 pprof 采样载荷（改由 `go tool pprof -top` 退出码 `0` 且输出非空符号化函数名验收）。
   - **Go 非确定性 map 迭代顺序**：`FMSketch.hashset`（`tidb-rs` 排序输出）、`predicate_columns`（`tidb-rs` 按 `id` 排序输出）、`all_servers_diff_versions` / `all_servers_diff_info`（Go 遍历 `allServersInfo` map；比对前按 `(version, git_hash)` 或 `ddl_id` 排序）。
   - 注：`/info` 与 `/info/all` 的 `disable_rpc` 字段为已登记的 ADR 0005 只读扩展差异（见 §5.1、§7.1），不作未声明的静默忽略。
4. **错误路径逐字节一致**：除 `200 OK` 路径外，比对器**必须覆盖全部有文档记录的错误路径**（`WriteError` 的 HTTP `400` 状态码及精确错误文本字节，含边界参数、不存在的库/表/ID、非法 hex/base64、`tidb_enable_historical_stats=OFF`、无 Prometheus `9009` 等）。

---

## 7. `docs/compatibility.md` / `docs/testing/rulings.toml` 更新清单与 Rule 16 合规

### 7.1 文档与差异台账更新项

1. **S1a**：新增 **D03.2 只读围栏路由表**（全部 16 类围栏路径 + `POST /settings` 的 3 个集群写参数，写明 HTTP `400 Bad Request`、`text/plain; charset=utf-8`、`WriteError` 纯文本错误体（无 JSON 包装、无尾部换行）与指引 `"this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node"`）；补充 `GET /settings` 私钥路径脱敏（扩展现有 `:36` `/config` 行）；记录 `/info` 的 `gogc=0`、`is_owner=false`、`disable_rpc` 扩展字段；记录 `POST /upgrade/show` 保留 Go 双写拼接行为（`go-bug-kept`，D2，Go v8.5.8 实测 `200`、`Content-Length: 40`）；记录 `POST /settings` 响应体对齐 Go 空体及"仅围栏预扫原子，通过后 8 参数按 Go 顺序逐项生效"；记录 `/` HTML `<td></tr>` `go-bug-kept`。
2. **S1b**：记录 `/schema_storage/{db}/{table}` 在 `results` 意外为空时返回 `400 Bad Request`（`WriteError`：`"table storage info not found"`），避免 Go `results[0]` panic 导致断连。
3. **S2b**：记录 `GetPartition` `"partitionted"` 拼写 `go-bug-kept`（或只记在代码注释，若不影响用户契约）。
4. **S3**：记录历史统计 `BlocksToJSONTable` 按正确顺序先解压再释放（与 Go 外部表现一致，无需单列偏差）；若存在 `stats_ver` 边界差异则补录。
5. **S4a**：**保持** `docs/testing/rulings.toml:182`（`R11`，`pprof-goroutine-mutex-unsupported`，`approver = "zhigang-du"`）为 **`404`** 不改状态码；仅在 `docs/compatibility.md:48` 补充完整 8 个 Go 专属子路径清单与明文响应正文说明（保留 `404` + `X-Go-Pprof: 1`）。同时登记：`/debug/pprof/` `200 OK` 极简 HTML 索引页；`heap-prof` 为 Linux `x86_64`/`aarch64` release 默认开启 feature、编译期关闭方式（`--no-default-features`）与运行时 kill switch（`_RJEM_MALLOC_CONF=prof:false` 或 `_RJEM_MALLOC_CONF=prof_active:false`，均返回 `501` + `X-Go-Pprof: 1`）；忽略 `?gc=1`；`?debug=1`（`debug > 0`）返回 `501`（不支持文本格式 heap debug dump）。
6. **S4b**：登记 `/metrics/profile` 对 Go `inspection_profile.go` 3 处数值/格式 quirk 的处置结论（全部 **`go-bug-kept`**，D4）。

### 7.2 Rule 16 合规自检

- **无客户信息**：全篇零客户名称、零业务库名/表名/列名/IP/域名。
- **无上游 GitHub URL**：全篇不含任何上游源码仓库 URL 链接（仅引用仓内相对路径、Go 模块名/版本串及 `dulao5/tidb-rs` PR/issue 号）。

---

## 8. 已确认决策（2026-12-22，全部闭环）

| 编号 | 议题 | 最终决议 | 依据 / 影响范围 |
|---|---|---|---|
| **D1** | 只读围栏 HTTP 状态码与格式（§5.1） | **HTTP `400 Bad Request`**、`text/plain; charset=utf-8`，复用 Go `handler.WriteError` 纯文本（**无 JSON 包装、无尾部换行**）：`"this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node"` | 全部 16 类围栏路由及 `POST /settings` 3 个集群写参数围栏预扫（S1a、§1.1、§2.2、§5.1、§6、§7） |
| **D2** | `POST /upgrade/show` 双写 Bug（§5.1） | **`go-bug-kept`**：保留 Go `WriteData(w, ...)` + `WriteData(w, "success!")` 拼接输出（Go v8.5.8 实测 `200`、`Content-Length: 40`、`"The cluster state is normal.""success!"`） | owner 2026-12-18 非致命 Go bug 策略（S1a、§2.2、§5.1、§7） |
| **D3** | `/debug/pprof/{goroutine,block,mutex,threadcreate,allocs,trace,cmdline,symbol}` 状态码（§5.3） | **保持 HTTP `404 Not Found`** + `Content-Type: text/plain; charset=utf-8` + `X-Go-Pprof: 1` + 明文说明（Go 运行时专属）；另补齐 `/debug/pprof/` `200 OK` 极简 HTML 索引页 | owner ruling **`R11`**（`pprof-goroutine-mutex-unsupported`，`approver = "zhigang-du"`），`rulings.toml` 维持 `404`，`docs/compatibility.md:48` 仅补子路径与正文细节（S4a、§1.1、§2.2、§5.3、§6、§7） |
| **D4** | `/metrics/profile` 3 处 Go Quirk（§5.4） | **`go-bug-kept`**：保留 `n.unit` 双除、微秒分支 `"%.2f ms"`、`cnt == 0` `NaN` → `-2562047h47m16.854775808s` | owner 2026-12-18 非致命 Go bug 策略（S4b、§2.2、§5.4、§6、§7） |
| **并行优先级** | S1a 后四条并行切片启动顺序（§6.1） | 保持既有切片编号顺序不变；在 `S1b`、`S2a`、`S3`、`S4a` 中**最先启动 `S4a`（profiling）** | 持续 profiling 每分钟查询 `/debug/pprof/profile`（§6.1） |
