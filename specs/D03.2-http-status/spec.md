# D03.2：HTTP 状态端口 API 与状态端口 gRPC 调度 —— 规格说明

> **状态**：**待评审**（2026-12-22，评审人 **Lydia**；`D06.5` 已随 `#1453` + `tracker#386` 正式关块，满足 Rule 15 WIP <= 15）。
> **基线**：Go TiDB v8.5.8（`8b857efa2036`、`go-tipb@v0.0.0-20260605083900-f9f651ef5fbc`、`kvproto`、`fn@v1.0.0`）、`dulao5/tidb-rs` `main`（`cf442b5f`，锁定 `client-rust@210e6c38`）、`dulao5/tidb-rs-tracker` `main`（`b1b6831`）。
> **评审人**：**Lydia**。
> **决策依据**：协调人 Maya 确认的 A / B / C 范围决策（2026-12-22）。
> **上游协同**：承接 `D12.15` 转入的 `pkg/executor/inspection_profile.go`（**25 个函数**），并与 `D12.15` Slice `P0` / `P3`（内部 session 受限 SQL 桥接、`METRICS_SCHEMA.*`、`DiagStorage` PD 扩展）协同。

---

## 1. 范围总览与前期调研勘误

### 1.1 Maya 确认决策（A / B / C，2026-12-22）

| 编号 | 议题 | 已确认结论 |
|---|---|---|
| **Tier 1 / 2** | 只读状态端口路由 | 按优先级实现全部只读 cluster / info / schema / table / region / MVCC / DDL history / upgrade show / settings / metrics-profile 路由，以及 `rpc_server.go` 与 `helper.go` 遗留对齐。 |
| **决策 A** | Stats / Plan Replayer / Extract | `/stats/dump/{db}/{table}` 与 `/stats/dump/{db}/{table}/{snapshot}` **实现（只读）**，输出 JSON 字段逐项对齐 Go 并可被 Go TiDB `LOAD STATS` 回读；`/stats/priority-queue`、`/plan_replayer/dump/{filename}`、`/extract_task/dump` 保持 **`X`**。 |
| **决策 B** | 写操作 / DDL owner / PD 调度 / Ingest / TiFlash / 测试 / 集群级写 `POST /settings` | 全部保持 **`X`** 并施以**统一只读围栏**（返回明确 HTTP 错误码与提示"请在 Go TiDB 节点上执行"），包括 `POST /settings` 中写 `mysql.global_variables` 的 3 个参数（`tidb_enable_async_commit`、`tidb_enable_1pc`、`tidb_enable_mutation_checker`）。所有围栏路由写入 `docs/compatibility.md`（与 `docs/testing/rulings.toml`）。 |
| **决策 C** | Go 运行时路由 | `/debug/pprof/profile`（CPU）**实现**（`pprof` crate，`prost-codec` + gzip，`?seconds=N` 默认 30s，互斥串行守卫）；`/debug/pprof/heap`（Heap）**实现**（`tikv-jemallocator` `profiling` feature + `jemalloc_pprof`）；Go 专属子路径（`goroutine`、`block`、`mutex`、`threadcreate`、`allocs`、`trace`、`cmdline`、`symbol`）返回明确不支持错误；`/debug/ballast-object-sz`、`/debug/gogc`、`/debug/zip`、`/web/trace*`、`/static/*` 保持 **`X`**。 |

### 1.2 源码核验关键发现

1. **`HistogramToProto` / `CMSketchToProto` / `FMSketchToProto` 均尚未移植**：`crates/statistics/src/{histogram,cmsketch,fmsketch}.rs` 目前仅存在 `histogram_from_proto`（`histogram.rs:992`）、`cm_sketch_and_top_n_from_proto`（`cmsketch.rs:392`）、`top_n_from_proto`（`cmsketch.rs:417`）与 `fm_sketch_from_proto`（`fmsketch.rs:80`）；三个 `*_to_proto` 在 `func_blocks.tsv` 中均已归属 **`[D11.1]`**（而非 `X`），S3 须作为前置补齐（不改归属）。`table_stats_from_storage` / `table_stats_from_storage_with_snap` / `stats_meta_by_table_id_from_storage` 则**确已存在**（`crates/statistics/src/handle/storage_read.rs:917,1505,1602`）。
2. **`X -> D03.2` 只读 stats dump 精确数量为 14 个**：核验 `func_blocks.tsv` 发现 `LoadColumnStatsUsageForTable`（`predicate_column.go:77`）直接调用私有辅助 `loadColumnStatsUsage`（`predicate_column.go:37`，亦标 `X`），必须一并转入 `D03.2`。
3. **`client-rust@210e6c38` 尚未封装 `mvcc_get_by_start_ts`**：`src/generated/tikvpb.rs:1562` 与 `src/generated/kvrpcpb.rs:1196,1204` 已生成底层 tonic RPC 与消息类型，但 `src/transaction/client.rs` 仅封装了 `mvcc_get_by_key`（`:501`），未封装 `mvcc_get_by_start_ts`；S2a 须向 `dulao5/client-rust` 提最小 PR。
4. **`NewCorsHandler` / `CorsHandler.ServeHTTP` 归属 `D03.1`**：在 `func_blocks.tsv`（`:19485,19488`）中属于 `D03.1` 而非 `D03.2`，但当前 `crates/poc/server/src/status.rs` 与 `crates/server/src/http_status.rs` 均未注入 CORS 响应头；S1a 须按 `cfg.cors` 补齐（不改其 `D03.1` 归属）。
5. **`crates/model` 已生成 Go 精确 `marshal_json`**：`DBInfo`、`TableInfo`、`Job` 在 `crates/model/src/types_gen.rs`（`:234,1438` 等）已自带 Go 精确 `marshal_json()`；`TableNameInfo` 位于 `crates/model/src/table.rs:950`（仅 `id`、`name` 两字段）。无需手写全量 `DBInfo`/`TableInfo`/`Job` serde 镜像。
6. **`POST /settings` 的 8 个节点本地参数底层状态均已存在**：`DDLSlowOprThreshold`（`crates/sessionctx/src/variable/session_hooks_global.rs:22,387`）、`GlobalDeadlockHistory`（`crates/poc/server/src/main.rs:1944`）、`trx_summary::Recorder`（`crates/poc/server/src/main.rs:1948-1950`）、`tidb_check_mb4_value_in_utf8`（`sysvar_data.rs:183`）均已就绪。
7. **`#![forbid(unsafe_code)]` 与 `#![deny(unsafe_code)]` 约束**：`crates/server/src/lib.rs:19` 为 `#![deny(unsafe_code)]`，`crates/poc/server/src/main.rs:6` 为 `#![forbid(unsafe_code)]`；S4a 引入 `#[unsafe(export_name = "_rjem_malloc_conf")]`（Rust 2024 edition）须隔离到独立极小 crate 或独立模块（见 §5.3）。
8. **Go `handler.WriteError` 是纯文本而非 JSON**：`pkg/server/handler/util.go:77-81` 返回 HTTP `400` + `err.Error()` 纯文本字节，无 JSON 错误体；决策 B 关于围栏错误格式的对齐细则见 §5.1。

---

## 2. 全量路由矩阵（Go `pkg/server/http_status.go` + 扩展路由 + 状态端口 gRPC）

### 2.1 通用协议、TLS、CORS 与序列化基线

- **监听与多路复用**：`pkg/server/http_status.go:96-127, 488-547` —— 单端口同时承载 HTTP/1.1（及 HTTP/2 prior knowledge）与 gRPC（`content-type: application/grpc*`），现状已在 `crates/poc/server/src/status.rs:634-809` 实现（`serve_on`）。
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
| **设置** | `/settings` | `POST` | `application/x-www-form-urlencoded`（Go `req.ParseForm()`，兼读 query） | `200`（Go 空体；现状 `status.rs` 返回 `"success\n"`，对齐 Go 空体或保真说明） | 8 个本地安全参数：`log_level`, `tidb_general_log` (`"0"\|"1"`), `ddl_slow_threshold` (`>0`), `check_mb4_value_in_utf8` (`"0"\|"1"`), `deadlock_history_capacity` (`0..=10000`), `deadlock_history_collect_retryable` (`ParseBool`), `transaction_summary_capacity` (`0..=5000`), `transaction_id_digest_min_duration` (`0..=2147483647`) | 3 个写全局系统表参数**围栏拒绝**：`tidb_enable_async_commit`, `tidb_enable_1pc`, `tidb_enable_mutation_checker`（混合提交时**原子拒绝**，见 §5.1） | **补齐 + 围栏（S1a）** |
| **升级** | `/upgrade/show` | `POST` | 无 | `200` `application/json`（`WriteData`） | 正常态：JSON 字符串 `"The cluster state is normal."`；升级态：`{"servers_num"?:int,"owner_id":string,"upgraded_percent":int,"is_all_server_version_consistent"?:bool,"all_servers_diff_info"?:[SimpleServerInfo]}`（`SimpleServerInfo` 含 `version,git_hash,ddl_id,ip,listening_port,server_id`） | 非 `POST` 返回 `400` `"This API only support POST method"`；**Go bug 发现**（`upgrade_handler.go:59,79`）：Go 在 `showUpgrade` 写入 JSON 后又追加 `"success!"`（见 §5.1 建议修复 `go-bug-fixed`） | **实现（S1a）** |
| **升级** | `/upgrade/start`, `/upgrade/finish` | `POST`（全方法围栏） | 无 | — | — | **围栏 `X`**（决策 B）；未知 `{op}` 在 `POST` 下返回 `400` `"wrong operation:<op>"` | **围栏 `X`（S1a）** |
| **Trace** | `/optimize_trace/dump/{filename}` | `*` | `forward=<non-empty>` | `200` `application/zip` | 本地zip 文件或广播 peer 节点（`InfoSyncer::get_all_tidb_topology`） | **go-bug-kept**：Go 先 `w.Write` 后设 `Header`（嗅探 `application/zip`，无 `Content-Disposition`）；不存在返回 `404`；S1a 须防路径穿越（已有 `is_safe_dump_filename`） | **迁移至 `tidb-server`（S1a）** |
| **Schema** | `/schema` | `*` | `table_id=<int>` 或 `table_ids=<id1,id2,...>` | `200` `application/json`（`WriteData`） | 无参：`[]*model.DBInfo`；`table_id`：单个 `*model.TableInfo`（含 partition ID 回退）；`table_ids`：`map[int64]*model.TableInfo` | `table_id < 0` 报 `ErrTableNotExists`；`table_ids` 忽略不存在的 ID，全部不存在才报 `400` `"All tables are not found"` | **实现（S1b）** |
| **Schema** | `/schema/{db}` | `*` | `id_name_only=true` | `200` `application/json`（`manualWriteJSONArray`） | 默认：`[]*model.TableInfo`；`id_name_only=true`：`[{"id":int64,"name":{"O":string,"L":string}}]` | DB 不存在报 `400` `ErrDatabaseNotExists`；空数组走 `WriteData` | **实现（S1b）** |
| **Schema** | `/schema/{db}/{table}` | `*` | 无 | `200` `application/json`（`WriteData`） | 单个 `*model.TableInfo`（`TableInfo::marshal_json`） | DB/表不存在报 `400` | **实现（S1b）** |
| **Schema** | `/db-table/{tableID}` | `*` | 无 | `200` `application/json`（`WriteData`） | `{"db_info":*model.DBInfo,"table_info":*model.TableInfo,"schema_version":int64}`（支持 partition ID 反查） | 非法整数报 `400` `"Wrong tableID: <v>"`；不存在报 `ErrTableNotExists` | **实现（S1b）** |
| **Schema** | `/schema_storage` | `*` | 无 | `200` `application/json`（`WriteData`） | `[{"table_schema","table_name","table_rows","avg_row_length","data_length","max_data_length","index_length","data_free"},...]`（查 `INFORMATION_SCHEMA.TABLES`） | 内部 SQL 执行失败报 `400` | **实现（S1b）** |
| **Schema** | `/schema_storage/{db}` | `*` | 无 | `200` `application/json`（`WriteData`） | 同上，过滤 `TABLE_SCHEMA = db.O`（数组） | DB 不存在报 `400` `ErrDatabaseNotExists` | **实现（S1b）** |
| **Schema** | `/schema_storage/{db}/{table}` | `*` | 无 | `200` `application/json`（`WriteData`） | **单个对象** `results[0]`（非数组！） | DB/表不存在报 `400`；若 `results` 为空须保护不 panic（Go `results[0]` 会 panic） | **实现（S1b）** |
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
| **Metrics** | `/metrics/profile` | `*` | `start=<RFC3339>`, `end=<RFC3339>`（默认近 10m）, `type=<sum\|avg\|count\|"">`（默认 `sum`） | `200`，嗅探 `text/plain; charset=utf-8` | Graphviz `.dot` 文本（`digraph "tidb_profile" { ... }`） | 经内部 session 查 `METRICS_SCHEMA.*`（协同 `D12.15` P3）；详见 §5.4 | **实现（S4b）** |
| **Profiling** | `/debug/pprof/profile` | `*` | `seconds=<int>`（默认 `30`，非正/非法回退 `30`） | `200` `application/octet-stream` | gzip 压缩的 protobuf pprof（`Content-Disposition: attachment; filename="profile"`, `X-Content-Type-Options: nosniff`） | 并发互斥保护；`go tool pprof -top` 可解析；详见 §5.3 | **实现（S4a，决策 C）** |
| **Profiling** | `/debug/pprof/heap` | `*` | `gc=<int>`（Rust 中忽略） | `200` `application/octet-stream` | `jemalloc_pprof` 输出的 gzip 压缩 protobuf pprof（`X-Content-Type-Options: nosniff`） | 平台/feature 不可用时返回 `501`；详见 §5.3 | **实现（S4a，决策 C）** |
| **Profiling** | `/debug/pprof/{goroutine,block,mutex,threadcreate,allocs,trace,cmdline,symbol}` 与 `/debug/pprof/` | `*` | — | — | — | **`501 Not Implemented`**，`Content-Type: text/plain; charset=utf-8`, `X-Go-Pprof: 1`（**替代旧 `docs/compatibility.md:48` 与 `rulings.toml:182` 的 `404` 记述**） | **明确不支持（S4a，决策 C）** |
| **Go 调试** | `/debug/ballast-object-sz`, `/debug/gogc`, `/debug/zip` | `*` | — | — | — | **围栏 `X`**（决策 C） | **围栏 `X`（S1a）** |
| **Web UI** | `/web/trace`, `/web/trace/*`, `/static/*` | `*` | — | — | — | **围栏 `X`**（决策 C） | **围栏 `X`（S1a）** |
| **测试** | `/fail/*`, `/test/{mod}/{op}`, `/test/ddl/hook`, `/test/ttl/trigger/{db}/{table}` | `*` | — | — | — | **围栏 `X`**（决策 B，测试写触发器 / failpoint） | **围栏 `X`（S1a）** |

> 附注：Go `http_status.go:437-444` 仅在 failpoint `enableTestAPI` 启用时注册 `/fail/*` 与 `/test/{mod}/{op}`；`tidb-rs` 按决策 B 对全部 4 个测试路由统一施加只读围栏，避免未注册时被误读为 404 未知路径。

### 2.3 状态端口 gRPC 服务全表（`pkg/server/rpc_server.go` + `http_status.go:496-528`）

| gRPC 方法 | Go 归属 | 现状（`crates/poc/server/src/rpc.rs` / `crates/server/src/coprocessor.rs`） | `D03.2` 处置 |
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
> - 当前已在 `crates/poc/server/src/status.rs` 实现但未在 `tidb-server` 打 `// go:` 的函数（`OptimizeTraceHandler`、`handleDownloadFile`、`isExists`、`LabelHandler.ServeHTTP`、`listenStatusHTTPServer`、`SetCNChecker`、`handleStatus`、`startStatusServerAndRPCServer`）均计入 **S1a**（随迁移至 `crates/server` 补标 `// go:`）。

### 3.2 按文件逐符号明细

| Go 文件 | 数量 | 符号清单与归属 |
|---|---:|---|
| `pkg/server/rpc_server.go` | 7 | **已移植 (3)**：`rpcServer.Coprocessor`、`rpcServer.handleCopRequest`、`rpcServer.createSession`（`crates/server/src/coprocessor.rs:94,118,145`）<br>**S4a (1)**：`NewRPCServer`（端口 gRPC 服务注册对齐 `crates/server`）<br>**`DEF.MPP` (1)**：`rpcServer.ReportMPPTaskStatus`<br>**永久 `X` (2)**：`rpcServer.CoprocessorStream`、`rpcServer.BatchCommands` |
| `pkg/store/helper/helper.go` | 5 | **已移植 (4)**：`NewRegionFrameRange`、`NewFrameItemFromRegionKey`、`RegionFrameRange.GetRecordFrame`、`RegionFrameRange.GetIndexFrame`（`crates/store/src/driver/helper.rs:872,898,972,1009`）<br>**S2a (1)**：`Helper.GetMvccByStartTs` |
| `pkg/server/handler/util.go` | 3 | **S1a (3)**：`WriteError`、`WriteData`、`ExtractTableAndPartitionName` |
| `pkg/server/http_handler.go` | 3 | **S1a (2)**：`Server.NewTikvHandlerTool`、`Server.newOptimizeTraceHandler`<br>**永久 `X` (1)**：`Server.newPlanReplayerHandler` |
| `pkg/server/http_status.go` | 15 | **S1a (6)**：`Server.startStatusHTTP`、`Server.listenStatusHTTPServer`、`Server.startHTTPServer`、`Server.startStatusServerAndRPCServer`、`Server.SetCNChecker`、`Server.handleStatus`<br>**S3 (2)**：`Server.newStatsHandler`、`Server.newStatsHistoryHandler`<br>**S4a (1)**：`serveError`<br>**永久 `X` (6)**：`sleepWithCtx`、`newBallast`、`Ballast.GetSize`、`Ballast.SetSize`、`Ballast.GenHTTPHandler`、`Server.newStatsPriorityQueueHandler` |
| `pkg/server/handler/upgrade_handler.go` | 5 | **S1a (3)**：`NewClusterUpgradeHandler`、`ClusterUpgradeHandler.ServeHTTP`、`ClusterUpgradeHandler.showUpgrade`<br>**永久 `X` (2)**：`ClusterUpgradeHandler.StartUpgrade`、`ClusterUpgradeHandler.FinishUpgrade` |
| `pkg/server/handler/optimizor/optimize_trace.go` | 2 | **S1a (2)**：`NewOptimizeTraceHandler`、`OptimizeTraceHandler.ServeHTTP` |
| `pkg/server/handler/optimizor/plan_replayer.go` | 8 | **S1a (2)**：`handleDownloadFile`、`isExists`（`optimize_trace` 复用）<br>**永久 `X` (6)**：`NewPlanReplayerHandler`、`PlanReplayerHandler.ServeHTTP`、`handlePlanReplayerCaptureFile`、`loadSQLMetaFile`、`loadSchemaMeta`、`dumpJSONStatsIntoZip` |
| `pkg/server/handler/optimizor/statistics_handler.go` | 8 | **S3 (6)**：`NewStatsHandler`、`StatsHandler.Domain`、`StatsHandler.ServeHTTP`、`NewStatsHistoryHandler`、`StatsHistoryHandler.ServeHTTP`、`getSnapshotTableInfo`<br>**永久 `X` (2)**：`NewStatsPriorityQueueHandler`、`StatsPriorityQueueHandler.ServeHTTP` |
| `pkg/server/handler/extractorhandler/extractor.go` | 6 | **永久 `X` (6)**：`NewExtractTaskServeHandler`、`ExtractTaskServeHandler.ServeHTTP`、`loadExtractResponse`、`buildExtractTask`、`buildExtractPlanTask`、`extractBoolParam` |
| `pkg/server/handler/ttlhandler/ttl.go` | 2 | **永久 `X` (2)**：`NewTTLJobTriggerHandler`、`TTLJobTriggerHandler.ServeHTTP` |
| `pkg/server/handler/tikv_handler.go` | 11 | **S2a (11)**：`NewTikvHandlerTool`、`TikvHandlerTool.{GetRegionIDByKey,GetHandle,GetMvccByIdxValue,formValue2DatumRow,GetTableID,GetTable,GetPartition,Schema,HandleMvccGetByHex,GetRegionsMeta}` |
| `pkg/server/handler/tikvhandler/tikv_handler.go` | 63 | **S1a (7)**：`NewSettingsHandler`、`SettingsHandler.ServeHTTP`、`NewServerInfoHandler`、`ServerInfoHandler.ServeHTTP`、`NewAllServerInfoHandler`、`AllServerInfoHandler.ServeHTTP`、`LabelHandler.ServeHTTP`<br>**S1b (14)**：`NewSchemaHandler`、`SchemaHandler.ServeHTTP`、`WriteDBTablesData`、`manualWriteJSONArray`、`writeDBSimpleTablesData`、`getTableByIDStr`、`NewSchemaStorageHandler`、`SchemaStorageHandler.ServeHTTP`、`getSchemaTablesStorageInfo`、`NewDDLHistoryJobHandler`、`DDLHistoryJobHandler.ServeHTTP`、`DDLHistoryJobHandler.getHistoryDDL`、`NewDBTableHandler`、`DBTableHandler.ServeHTTP`<br>**S2a (1)**：`ValueHandler.ServeHTTP`<br>**S2b (18)**：`createRangeDetail`、`RegionDetail.addTableInRange`、`NewTableHandler`、`TableHandler.{ServeHTTP,handleRegionRequest,handleRangeRequest,getRegionsByID,handleDiskUsageRequest}`、`createTableRanges`、`NewRegionHandler`、`RegionHandler.ServeHTTP`、`parseQuery`、`NewMvccTxnHandler`、`MvccTxnHandler.{ServeHTTP,handleMvccGetByIdx,handleMvccGetByKey,decodeMvccData,handleMvccGetByTxn}`<br>**S4b (2)**：`NewProfileHandler`、`ProfileHandler.ServeHTTP`<br>**永久 `X` (21)**：`NewDDLResignOwnerHandler`、`DDLResignOwnerHandler.{ServeHTTP,resignDDLOwner}`（3）；`NewFlashReplicaHandler`、`FlashReplicaHandler.{ServeHTTP,getDropOrTruncateTableTiflash,handleStatusReport}`、`appendTiFlashReplicaInfo`、`tableFlashReplicaStatus.checkTableFlashReplicaAvailable`（6）；`TableHandler.{getPDAddr,addScatterSchedule,deleteScatterSchedule,handleScatterTableRequest,handleStopScatterTableRequest}`（5）；`NewTestHandler`、`TestHandler.{ServeHTTP,handleGC,handleGCResolveLocks}`（4）；`DDLHookHandler.ServeHTTP`（1）；`NewIngestConcurrencyHandler`、`IngestConcurrencyHandler.ServeHTTP`（2） |
| `pkg/executor/inspection_profile.go`（**`D12.15 → D03.2`**） | 25 | **S4b (25)**：`NewProfileBuilder`、`metricValueType.String`、`metricValue.{getValue,getComment}`、`metricNode.{getName,getValue,getLabelValue,queryRowsByLabel,initializeMetricValue}`、`profileBuilder.{Collect,Build,getNameID,init,GetTotalValue,GetMaxNodeValue,traversal,addNodeEdge,addNode,addNodeDef,addEdge,ignoreFraction,formatValueByTp,dotColor,genTiDBGCTree,genTiDBQueryTree}` |
| `pkg/statistics/handle/storage/stats_read_writer.go`（**`X → D03.2`**） | 6 | **S3 (6)**：`statsReadWriter.{DumpStatsToJSON,DumpStatsToJSONBySnapshot,DumpHistoricalStatsBySnapshot,getTableHistoricalStatsToJSONWithFallback,tableHistoricalStatsToJSON,TableStatsToJSON}` |
| `pkg/statistics/handle/storage/json.go`（**`X → D03.2`**） | 5 | **S3 (5)**：`dumpJSONExtendedStats`、`dumpJSONCol`、`GenJSONTableFromStats`、`BlocksToJSONTable`、`TableHistoricalStatsToJSON` |
| `pkg/statistics/handle/history/history_stats.go`（**`X → D03.2`**） | 1 | **S3 (1)**：`statsHistoryImpl.CheckHistoricalStatsEnable` |
| `pkg/statistics/handle/usage/predicatecolumn/predicate_column.go`（**`X → D03.2`**） | 2 | **S3 (2)**：`LoadColumnStatsUsageForTable`、`loadColumnStatsUsage` |

**校验恒等式**：`7 (已有) + 25 (S1a) + 14 (S1b) + 13 (S2a) + 18 (S2b) + 22 (S3) + 2 (S4a) + 27 (S4b) + 1 (DEF.MPP) + 48 (X) = 177`。

---

## 4. 架构与分层设计（严格遵守 `layers.toml` DAG）

全部新增 HTTP 业务逻辑落在 **`tidb-server`（rank 16）**，`crates/poc/server/src/status.rs` 仅保留 TCP/TLS/cmux 监听与薄路由转发。跨 crate 落点严格单向向下依赖，**零分层违例**：

```text
rank 16  tidb-server        crates/server/src/http_status/{mod,fence,util,cors,cluster,settings,
                            upgrade,optimize_trace,schema,ddl_history,tikv_tool,value,
                            regions,mvcc,stats,metrics_profile,pprof_http}.rs
                            crates/server/src/coprocessor.rs (已有)
                            (crates/poc/server/src/status.rs 收敛为薄适配器；
                             crates/poc/server 仅保留全局 allocator + profiling 启动钩子)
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
- **依赖增补（`crates/server/Cargo.toml`）**：新增 `tidb-domain`、`tidb-statistics`、`tidb-store`、`tidb-tablecodec`、`tidb-codec`（rank 均严格 `< 16`）、`base64`、`hex`、`protobuf`、`tipb`（移出 dev-deps 为正式依赖）、`pprof`（`prost-codec` + 仅 Unix）；`flate2` 已存在。`jemalloc_pprof` 仅在二进制/独立 prof 模块启用，见 §5.3。

---

## 5. 关键难点详细设计

### 5.1 统一只读围栏（决策 B）、`/settings`、`/info` 与 `/upgrade/show` 细节

1. **围栏错误格式矛盾核验与推荐契约**：
   - Go v8.5.8 的 `handler.WriteError`（`pkg/server/handler/util.go:77-81`）实际返回 **HTTP `400 Bad Request` + 纯文本 `err.Error()`**（**非 JSON**），Go `http_status` 包内不存在统一错误 JSON 结构体。
   - 依据 Maya 决策 B（"返回明确的错误（HTTP 状态码 + 说明'请在 Go TiDB 节点上执行'），格式对齐 Go 的错误 JSON"），推荐统一采用以下**单一围栏契约**（待 Lydia / Maya 在评审本规格时最终拍板二选一）：
     - **方案 1（推荐）**：HTTP **`403 Forbidden`**，`Content-Type: application/json`，Body（1 空格缩进对齐 `WriteData`）：
       ```json
       {
        "code": "read_only_node",
        "error": "this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node"
       }
       ```
       优点：语义上清晰区分于客户端参数错误（`400`）和未知路由（`404`），同时携带机器可读 `code` 与明确中文/英文操作指引（建议英文消息对齐 TiDB 其余 HTTP 错误文本，文档中给出说明）。
     - **方案 2（备选）**：HTTP `400 Bad Request`，`text/plain; charset=utf-8`，Body = `"this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node"`（严格对齐 `handler.WriteError`）。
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
   - **`POST /settings` 原子围栏规则**：解析表单与 query 参数后，**先扫描全部键**：若包含 `tidb_enable_async_commit`、`tidb_enable_1pc`、`tidb_enable_mutation_checker` 中任意非空参数，在修改**任何**节点本地参数之前直接返回只读围栏错误（绝不产生部分生效）。所有其余 8 个本地安全参数按 Go `tikv_handler.go:418-576` 顺序校验并更新，全成功返回 `200 OK` 空体（对齐 Go，修正当前 `status.rs:1451` 返回 `"success\n"` 的差异；另注 Go 允许多次提交无参数时 200 空体，需核对现有单测）。
   - **`GET /settings` 私钥脱敏**：必须调用与 `GET /config` 相同的 `sanitize_config_for_http`（清空 `security.{ssl-key,cluster-ssl-key,session-token-signing-key}`），防止经 `/settings` 旁路泄露私钥路径；输出 1 空格缩进（`WriteData`）。
   - **`/status` 的 `status.init_stats_percentage`**：当前 `status.rs:1663` 缺少嵌套 `"status"` 对象。S1a 补齐 `{"connections":N,"version":"...","git_hash":"...","status":{"init_stats_percentage":P}}`，`P` 读取 `tidb-statistics` 的初始化进度（`min(100.0, p)`；若未启用/已完成则为 `100.0`）。
   - **`/info` 与 `/info/all` 的 `disable_rpc` 字段**：`crates/domain/src/infosync.rs:278-297` 的 `ServerInfo` 含有 ADR 0005 扩展字段 `disable_rpc: bool`（Go v8.5.8 无此字段）。`GET /info` 与 `/info/all` 直接复用 `infosync::ServerInfo`（与 etcd `/tidb/server/info` 保持一致），并在 `docs/compatibility.md` 注记此只读扩展字段（Go JSON 反序列化器忽略未知字段）；`/info` 的 `gogc` 固定输出 `0`（无 Go GC）、`max_procs` 输出当前工作线程池并发度（`std::thread::available_parallelism` 或配置值）、`is_owner` 固定 `false`。
   - **`POST /upgrade/show` 读路径与 Go 双写 Bug**：
     - Go 读取 etcd `/tidb/server/global_state`（`pkg/ddl/util/util.go:65`，JSON `{"state":"upgrading" | ""}`）；在 `crates/domain/src/infosync.rs` 新增 `get_global_server_state()`（3s 超时，key 不存在返回 `StateNormalRunning = ""`）。
     - **Go Bug 发现**：`pkg/server/handler/upgrade_handler.go:59,79` 在 `case "show": err = h.showUpgrade(w)` 已调用 `WriteData(w, ...)` 写完 JSON 后未 `return`，继续落到行 79 再次调用 `WriteData(w, "success!")`，导致 Go 实际响应拼接为 `"The cluster state is normal.""success!"`（非法 JSON！）。**建议 `go-bug-fixed`**：`showUpgrade` 完成后直接返回单个合法 JSON（待 Lydia / Maya 在评审中确认；同步记入 `docs/compatibility.md` + `rulings.toml`）。
     - 升级态 `all_servers_diff_info`（注意字段名无尾 `s`！）仅在 `upgraded_percent != 100` 时输出；若 `all_servers_info` 为空则保护不除零（返回 `400`）。

### 5.2 统计信息 JSON Dump 与历史统计（决策 A）

#### 5.2.1 Exact Go `encoding/json` 契约（核验自 `pkg/statistics/handle/util/util.go:303-365` 与 `go-tipb@v0.0.0-20260605083900-f9f651ef5fbc/go-tipb/analyze.pb.go:540-821`）

Go `handler.WriteData` 使用标准库 `encoding/json.MarshalIndent(data, "", " ")`（**非 `jsonpb`**！），因此字段名、`omitempty`、base64 与枚举编码完全遵循 Go struct tags：

**`JSONTable`**（所有字段均**无** `omitempty`；nil map/slice 输出 `null`）：

| JSON 字段 | Go 类型 | Rust 序列化规则 |
|---|---|---|
| `columns` | `map[string]*JSONColumn` | key = `col.info.name.l`（小写）；`Option<BTreeMap<...>>`（`BTreeMap` 保序） |
| `indices` | `map[string]*JSONColumn` | key = `idx.info.name.l`（小写）；`Option<BTreeMap<...>>` |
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

### 5.3 Profiling：`/debug/pprof/profile` 与 `/debug/pprof/heap`（决策 C）

1. **CPU Profile（`/debug/pprof/profile`）**：
   - 依赖：`pprof = { version = "0.15", features = ["prost-codec"] }` + 现有 `flate2` gzip 编码（仅 Unix 目标 `cfg(unix)` 编译；非 Unix 返回 `501`）。
   - 参数：`?seconds=N`，解析为 `i64`；缺失、非法或 `<= 0` 回退 `30`；增加安全上限校验（如 `seconds > 300` 返回 `400` 或按 HTTP write timeout 检查，对齐 `cpuprofile/pprof_api.go:42-45`）。
   - 并发互斥：全局 `tokio::sync::Semaphore::new(1)`（`try_acquire()` 失败立即返回 `500` + `X-Go-Pprof: 1` + `"Could not enable CPU profiling: another profile is already in progress\n"`），防止双并发 `SIGPROF` 冲突；采样期间使用 `blocklist(&["libc", "libgcc", "pthread", "vdso", "_rjem_"])` 避免信号处理器死锁。
   - 响应头：`X-Content-Type-Options: nosniff`、`Content-Type: application/octet-stream`、`Content-Disposition: attachment; filename="profile"`；Body 为 gzip 压缩的 pprof `Profile` protobuf；在 `tokio::time::sleep` 完成或客户端断开时 Drop guard 自动停止采样（防泄漏）。
   - 符号化：依赖仓库既有 `[profile.release] debug = "limited"`（`Cargo.toml:285`），`go tool pprof -top` 直接展示完整 Rust 函数名与行号。
2. **Heap Profile（`/debug/pprof/heap`）**：
   - 依赖：`tikv-jemallocator = { version = "0.6", features = ["profiling"] }` + `jemalloc_pprof`（`PROF_CTL`），仅在二进制 crate `poc-server`（可选 Cargo feature `heap-prof`，默认于 Linux `x86_64`/`aarch64` 开启验证）启用。
   - `_rjem_malloc_conf` 配置：通过独立极小 `prof-conf` 模块/crate（避免触碰 `crates/server/src/lib.rs:19` `#![deny(unsafe_code)]` 与 `crates/poc/server/src/main.rs:6` `#![forbid(unsafe_code)]`）导出：
     ```rust
     #[cfg(all(feature = "heap-prof", unix))]
     #[unsafe(export_name = "_rjem_malloc_conf")]
     pub static MALLOC_CONF: &[u8] = b"prof:true,prof_active:true,lg_prof_sample:19\0";
     ```
     **关键链接验证**：`tikv-jemallocator` 默认使用 `_rjem_` 符号前缀，不会覆盖 libc `malloc`。S4a 实施时必须执行 `nm -D target/release/tidb-server | grep -E 'malloc$|_rjem_malloc'` 确认与 `grpcio-sys` / `openssl` / `tikv_util` 零符号冲突，并用 `cargo test` + 实机运行验证 RSS 与 `lg_prof_sample:19`（512 KiB 采样）开销。
   - **回退方案（显式降级边界）**：若某目标平台构建 `jemalloc_pprof` 失败（如缺少 libunwind/交叉编译限制）或以 `--no-default-features` 关闭 `heap-prof` 编译，`/debug/pprof/heap` 返回 `501 Not Implemented` + `X-Go-Pprof: 1` + `"heap profiling is not enabled in this build\n"`，绝不静默返回空 200。
   - 响应头：`X-Content-Type-Options: nosniff`、`Content-Type: application/octet-stream`（`gc=1` 查询参数在 Rust 中静默忽略，无 Go GC）。
   - 验收：对运行中的 `tidb-server` 抓取 `/debug/pprof/profile?seconds=5` 与 `/debug/pprof/heap`，两侧均经 **`go tool pprof -top`** 校验返回非空符号化采样栈且退出码为 `0`。
3. **Go 专属子路径**：`/debug/pprof/goroutine`、`block`、`mutex`、`threadcreate`、`allocs`、`trace`、`cmdline`、`symbol` 及索引页 `/debug/pprof/` 统一通过 `serveError(501, "<name> profile is not supported on tidb-rs (Go runtime only)")` 响应（`Content-Type: text/plain; charset=utf-8`、`X-Go-Pprof: 1`）。**同步更新** `docs/compatibility.md:48` 与 `docs/testing/rulings.toml:182` 中既有的 `404` 描述（见 §7）。

### 5.4 `/metrics/profile`（`inspection_profile.go` 25 函数）

- **依赖协同**：依赖 Nora 的 `D12.15` Slice `P0`（`crates/sessionctx/src/expropt/sqlexec.rs` 内部无权限限制 session 的异步受限 SQL 桥接）与 Slice `P3`（`METRICS_SCHEMA.*` + `UserPrivileges.is_metric_table` 接线）。
- **实现位置**：`crates/executor/src/inspection_profile.rs`（25 函数完整移植 `ProfileBuilder` 与 `genTiDBQueryTree`/`genTiDBGCTree`），`crates/server/src/http_status/metrics_profile.rs`（`ProfileHandler` 解析 RFC3339 `start`/`end` 与 `type`）。
- **Go 已知 Quirks 标注（实现前与 Lydia 核对是否 `go-bug-kept`）**：
  1. `inspection_profile.go:181-183, 240-242, 275-277`：`n.unit` 除数在 `total_time` 与 `duration` quantile 的回调中被应用了**两次**（而 `total_count` 仅一次）。
  2. `inspection_profile.go:581`：微秒分支格式串写为 `"%.2f ms"`（实际是微秒量级）。
  3. `inspection_profile.go:285`：`cnt == 0` 时 `totalValue / float64(cnt)` 产生 `NaN`，Go 打印 `-2562047h47m16.854775808s`。
  - 默认原则：若无数据正确性/安全风险且不影响 `.dot` 消费，可逐条标 `go-bug-kept` 或在评审中确认修复（`cnt == 0` 除零 / `unit` 双除为明显数值缺陷）。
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

## 6. 独立可合入切片规划（每 PR 严控 `<= ~2,000` 行）

| 切片 | 目标范围与主要文件 | 涉及函数数（`D03.2` 口径） | 预估增量（LoC） | 依赖 | E2E 验收（对比 Go v8.5.8） |
|---|---|---:|---:|---|---|
| **S1a** | `http_status/{mod,fence,util,cors,cluster,settings,upgrade,optimize_trace}.rs` + `poc-server/src/status.rs` 瘦身 + `domain/infosync.rs`（`get_global_server_state`）+ `docs/compatibility.md`（围栏） | **25**（含迁入/补标既有 `status.rs` 路由） | ~1,400–1,800 | `D06.5` 关块 | 逐字段对比 `/`, `/status`, `/info`, `/info/all`, `/settings` (GET+8安全POST+3围栏POST原子拒), `/labels`, `/upgrade/show`, `/optimize_trace/dump`, CORS 头、全部 16 类围栏路由、Cluster TLS + 明文 `/health`。 |
| **S1b** | `http_status/{schema,ddl_history}.rs`（`/schema*`, `/db-table/{tableID}`, `/schema_storage*`, `/ddl/history`） | **14** | ~1,100–1,450 | S1a | 逐字段对比 `/schema`, `/schema/{db}`, `?id_name_only=true`, `/schema/{db}/{table}`, `?table_id=`, `?table_ids=`, `/db-table/{tableID}`（含分区 ID）, `/schema_storage*`（单对象 vs 数组）, `/ddl/history`（分页与边界报错）。 |
| **S2a** | `dulao5/client-rust` 最小 PR（`mvcc_get_by_start_ts` + region helpers）+ `tidb-kv/diag.rs` + `tidb-store/driver/helper.rs`（`GetMvccByStartTs`）+ `http_status/{tikv_tool,value}.rs` | **13** | ~900–1,300（跨 2 仓） | S1a（与 `D12.15` P0 协调 `DiagStorage`） | 单测 + mock TiKV 验证 `GetMvccByStartTs`（region 分裂/重试/空结果）；E2E 对比 `/tables/{colID}/{colTp}/{colFlag}/{colLen}?rowBin=...`（含 `+` base64、NULL、多数据类型）。 |
| **S2b** | `http_status/{regions,mvcc}.rs`（`/tables/*/{regions,ranges,disk-usage}`, `/regions/{meta,hot,{regionID}}`, `/mvcc/{key,txn,hex,index}/*`） | **18** | ~1,400–1,850 | S2a | 逐字段对比非分区表与分区表的 `regions`/`ranges`/`disk-usage`、`/regions/meta`、`/regions/hot`、`/regions/{id}`；`/mvcc/key`（含 `?decode=1` 与 clustered PK）、`/mvcc/txn`、`/mvcc/hex`、`/mvcc/index`（双元素数组 + `?a=` vs `?a`）。 |
| **S3** | `tidb-statistics/{histogram,cmsketch,fmsketch}.rs`（3 个 `*_to_proto` `[D11.1]`）+ `tidb-statistics/json_dump.rs` + `tidb-domain/{column_stats_usage,stats_history}.rs` + `http_status/stats.rs`（`/stats/dump/*`） | **22**（原 8 + `X→D03.2` 14；另 3 个 `[D11.1]`） | ~1,400–1,800 | S1a（可与 S2 并行） | 逐字段对比 Go `/stats/dump/{db}/{table}`（含 `dumpPartitionStats=true/false`、static/dynamic 模式、TopN/CM/FM/ExtStats/PredicateCols）与 `/stats/dump/{db}/{table}/{snapshot}`（命中 + 回退 + OFF 报错）；**Go TiDB v8.5.8 实机 `LOAD STATS` 回环验证！** |
| **S4a** | 隔离 `prof-conf` 模块（`_rjem_malloc_conf`）+ `http_status/pprof_http.rs`（CPU `pprof` + Heap `jemalloc_pprof` + `501` Go 专属子路径 + `serveError`）+ `NewRPCServer` 收口 + `docs/compatibility.md` & `rulings.toml` | **2**（另替代 `D00.3` `cpuprofile`） | ~700–950 | S1a（可与 S2/S3 并行） | `nm -D` 符号冲突检查；`go tool pprof -top` 验证真实 CPU & Heap 输出；并发双请求互斥 `500`；8 个 Go 专属子路径返回 `501` + `X-Go-Pprof: 1`。 |
| **S4b** | `crates/executor/src/inspection_profile.rs`（25 函数）+ `http_status/metrics_profile.rs`（`/metrics/profile`）+ `tidb-rs-tracker` 关块 PR（`D12.15→D03.2` 25 + `X→D03.2` 14 + `DEF.MPP` 1 + `X` 48 收口） | **27**（原 2 + `D12.15→D03.2` 25） | ~1,100–1,400 | S1a + `D12.15` P0/P3 | 无 Prometheus 精确报 `9009`；有 Prometheus（mock 或实机）对比 Go `/metrics/profile?type=sum\|avg\|count` `.dot` 节点/边/权重；tracker `blocks_done` 校验通过。 |

> **并行度提示**：S1a 合入后，**S1b、S2a、S3、S4a** 四条线彼此无文件冲突，可并行推进（遵守每 PR <= ~2k 行与 WIP 上限）。

---

## 7. `docs/compatibility.md` / `docs/testing/rulings.toml` 更新清单与 Rule 16 合规

### 7.1 文档与差异台账更新项

1. **S1a**：新增 **D03.2 只读围栏路由表**（全部 16 类围栏路径 + `POST /settings` 的 3 个集群写参数，写明状态码、错误 JSON 与指引"请在 Go TiDB 节点上执行"）；补充 `GET /settings` 私钥路径脱敏（扩展现有 `:36` `/config` 行）；记录 `/info` 的 `gogc=0`、`is_owner=false`、`disable_rpc` 扩展字段；记录 `POST /upgrade/show` 修复 Go 双写非法 JSON 的结论（若获批 `go-bug-fixed`）；记录 `POST /settings` 响应体对齐 Go 空体；记录 `/` HTML `<td></tr>` `go-bug-kept`。
2. **S2b**：记录 `GetPartition` `"partitionted"` 拼写 `go-bug-kept`（或只记在代码注释，若不影响用户契约）。
3. **S3**：记录历史统计 `BlocksToJSONTable` 按正确顺序先解压再释放（与 Go 外部表现一致，无需单列偏差）；若存在 `stats_ver` 边界差异则补录。
4. **S4a**：**更新** `docs/compatibility.md:48` 与 `docs/testing/rulings.toml:182`（`pprof-goroutine-mutex-unsupported`），将原 `404` 记述更新为决策 C 最终契约（`501 Not Implemented` + `X-Go-Pprof: 1`），并登记 `heap-prof` feature 开关与无 Go GC 时忽略 `?gc=1`。
5. **S4b**：登记 `/metrics/profile` 对 Go `inspection_profile.go` 3 处数值/格式 quirk 的处置结论（`go-bug-kept` 或 `go-bug-fixed`）。

### 7.2 Rule 16 合规自检

- **无客户信息**：全篇零客户名称、零业务库名/表名/列名/IP/域名。
- **无上游 GitHub URL**：全篇不含任何上游源码仓库 URL 链接（仅引用仓内相对路径、Go 模块名/版本串及 `dulao5/tidb-rs` PR/issue 号）。

---

## 8. 待 Lydia / Maya 评审拍板的 4 个小决策点

1. **只读围栏 HTTP 状态码与格式**（§5.1）：确认采用方案 1（`403 Forbidden` + `{"code":"read_only_node","error":"..."}`）还是严格跟随 Go `handler.WriteError` 的方案 2（`400 Bad Request` + 纯文本）。
2. **`POST /upgrade/show` 双写 Bug**（§5.1）：确认修复为单份合法 JSON（`go-bug-fixed`）还是保留 Go 拼接 `"success!"`。
3. **`/debug/pprof/{goroutine,block,mutex,...}` 状态码**（§5.3）：确认从旧 `docs/compatibility.md:48` 的 `404` 改为 `501 Not Implemented`（并同步更新 `rulings.toml:182`）。
4. **`/metrics/profile` 3 处 Go Quirk**（§5.4）：`n.unit` 双除、`%.2f ms` 微秒标签、`cnt == 0` `NaN` 持续时间是保真 `go-bug-kept` 还是修复 `go-bug-fixed`。
