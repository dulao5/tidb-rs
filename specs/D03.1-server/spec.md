# D03.1 连接与协议（pkg/server）：完整技术规格

- **状态**：第 1 部分（`VS1-16` 结果编码与二进制参数）已落地 `crates/server`；第 2 部分（Parts 2a–2g：完整 MySQL 连接循环、协议传输、认证/TLS、命令分派、预处理语句与游标、压缩、`Server` 生命周期与 PoC 协议层退役）完整规格待评审（`#573`，2026-11-28）。
- **工作项与基准**：Go TiDB `v8.5.8`（commit `8b857efa2`）`pkg/server` 下属块 **D03.1**（`func_blocks.tsv` 共 **301** 个 Go 函数，分布于 **20** 个 Go 文件，另加 3 个无函数声明的接口/类型/错误定义文件）；对应 Rust crate `tidb-server`（`crates/server`，N0 第 16 层）。

---

## 0. 关联规范与已确认前提

### 0.1 上下游基础设计、块规格与 ADR

- 移植宪章：[CONSTITUTION.md](../../CONSTITUTION.md)（重点：第一条 2 安全/正确性例外、第四条 2 整块或逐项列出、第五条不支持就报错、第九条 1–5 决策划分）
- 分层契约：[layers.toml](../../layers.toml)（`tidb-server` 为最高 layered 层 `rank = 16`）
- 偏差台账：[docs/testing/rulings.toml](../../docs/testing/rulings.toml)
- 运行时日志与版本横幅：[specs/D00.3-logging/spec.md](../D00.3-logging/spec.md)
- 权限检查与认证契约：[specs/D04.1-privilege/spec.md](../D04.1-privilege/spec.md)
- 会话事务与连接超时缺口：[specs/D05.4-sessiontxn/spec.md](../D05.4-sessiontxn/spec.md)（§6.5 第 14 项 `wait_timeout` / `tidb_idle_transaction_timeout`）
- 运行时控制与控制面隔离：[specs/exceptions/N3-A1-concurrency-memory/runtime-control.md](../exceptions/N3-A1-concurrency-memory/runtime-control.md)
- 集群成员、Schema 同步、Lease 与只读事务：[specs/exceptions/N11-cluster-readts/spec.md](../exceptions/N11-cluster-readts/spec.md)
- 流量接入四种模式：[docs/adr/0009-traffic-entry.md](../../docs/adr/0009-traffic-entry.md)
- TiProxy 影子读实施简报（2026-12-01 `#609 Q2 / #612` 前移 `tidb_session_token` 与 `SET SESSION_STATES`）：[specs/tiproxy-shadow-reads/brief.md](../tiproxy-shadow-reads/brief.md)
- 协议与方言分层：[docs/adr/0010-protocol-dialect-layering.md](../../docs/adr/0010-protocol-dialect-layering.md)
- 线协议错误与告警对齐增补规格（`#628` / `#631` / `R47`：`1243` 不包装为 `1105`、空/多语句 `COM_STMT_PREPARE` `8115`、`USE` / `COM_INIT_DB` 失败后 `SHOW WARNINGS`）：[protocol-error-parity-spec.md](protocol-error-parity-spec.md)

### 0.2 已确认前提（不再重复请示）

1. **`R4`（`SqlKiller::reset` 原子交换）**：沿用 `crates/memory/src/sqlkiller.rs` 已合入的原子 CAS/swap 复位修复（对应上游 `#70776`），不回退到 Go v8.5.8 的先读后清竞态窗口。
2. **`R19` / `R20`（禁用预处理语句首轮 `EXECUTE` 列缓存，`#367`）**：项目负责人已于 2026-11-25 裁定**不移植** Go `pkg/server/internal/resultset/resultset.go:108-131` 中基于首轮 `EXECUTE` 缓存在 `PlanCacheStmt` 上的列定义缓存；每次 `EXECUTE` 必须按当次绑定的参数类型重新生成列定义。
3. **`R35`（统一版本串，D00.3 / `#447`）**：所有面向客户端与可观测性的服务端版本统一采用 `ServerVersion = "8.0.11-TiDB-v8.5.8+tidb-rs.<7位hash>"` 与 `TiDBReleaseVersion = "v8.5.8+tidb-rs.<7位hash>"`（由 `tidb-log` 提供并受 `tidb-release-version` 配置项覆写）。
4. **`D04.1` §6（认证与沙盒模式边界，`#480` / `#534` / `#538`）**：
   - `caching_sha2_password` 与 `tidb_sm3_password` 非空密码验证的通道边界（是否统一允许 **TLS 或 Unix socket**，还是严格 **TLS-only** 拒收 Unix socket）由 **D03.1-D2(a)** 统一拍板，严禁两插件口径分裂；空密码账号可在 TLS 与明文 TCP 下登录；非法 `$A$` 哈希一律 fail-closed。
   - 密码过期返回 Go 原生 `1862 (HY000)`，排序位于密码校验（`1045`）与 `Account_locked`（`3118`）之后、`use_db`（`1044`）之前；不可解析的 `password_lifetime` / `default_password_lifetime`（`InvalidConfig`）按 `specs/D04.1-privilege/spec.md` §6.2 第 8 项已获负责人批准（2026-11-28）的从严拒绝口径返回 **`1045`**；**只读节点不实现沙盒模式**（`disconnect_on_expired_password = OFF` 超出只读节点范围，始终等价于 `ON`）。
5. **`D00.3`（日志逐字节对齐与审计插件挂点，`#448`）**：
   - 全部 `pkg/server` 日志必须严格对齐 Go v8.5.8 字面量、级别与字段顺序，通过 `scripts/check_log_parity.py --go-tree`（`Rule A = 0, Rule B = 0, Rule C = 0`）；所有异步恢复边界必须使用 `tidb_base::panic_guard::catch_unwind_future`，严禁直接调用 `std::panic::catch_unwind` 或 `futures::FutureExt::catch_unwind`。
   - Go 审计插件暂不排期；在移植 `server.go`、`conn.go`、`conn_stmt.go` 与 `main.rs` 的全部 Go `plugin.Audit` 调用点时，必须保留精确行号格式 `// TODO(audit-plugin #448): ...` 注释（详见 §4.3）。
6. **`#562` / `#569` / `#571`（`KILL`、`server_id`、`PacketIo` 拆分与停机序）**：
   - 全局连接 ID（32/64 位 `ConnIdAllocator`）、`/tidb/server_id/<id>` 租约与 PD 失联拒连逻辑、跨节点 `TypeKill` RPC、双通道取消原语（`KillCancel` + `conn_shutdown`）、`KILL QUERY` 仅在数据包边界终止结果集且不撕裂字节流、`KILL CONNECTION` 中断读写、`PacketReader`/`PacketWriter` 读写拆分与 1 秒节流断连探测语义保持不变并迁入 `tidb-server`。
   - 优雅停机必须严格遵守 Go 5 步顺序（`#571`）：置 `health = false`（`/status` 500 & `COM_PING` 1053）并等待 `graceful-wait-before-shutdown` → 停 `/status` 与 gRPC → 关闭 MySQL 监听 (`drop(listener)`) → `DrainClients(15s)` + `KillAllConnections(1s)` → 停看门狗 → 关闭域同步 (`Domain::Close()` / 释放 etcd 租约) → 关闭 `ControlRuntime` 与刷新日志。**本顺序（及 `#571`）正式取代 `specs/D00.3-logging/spec.md:365` 中旧版的过渡顺序说明**。
7. **`#572`（`#542 Part 4` 控制面隔离）**：专用 2 线程 `ControlRuntime`（`tidb-rs-ctrl`）与控制面 `ctrl_kv` 方案**已合并**（`68a2d92`）；Part 2b/2f 新增的后台控制任务（JWKS 定期刷新、auto-TLS 30 天轮转等）必须显式运行在 `ControlRuntime` 句柄上，严禁占用数据面 `ExecPool`。
8. **`ADR 0010`（协议与方言分层）**：`tidb-server`（rank 16）**本身就是** MySQL 协议适配器，按 Go `pkg/server` 边界直接移植，不额外引入抽象桥；`tidb-session`（rank 15）及以下禁止出现线协议概念。

---

## 1. 现状与 Go v8.5.8 `D03.1` 301 函数全量盘点

### 1.1 PoC 协议路径（`crates/mysql-protocol`、`crates/server-bin`）现状与近期对齐能力

当前生产连接入口仍由 legacy crate `tidb-mysql-protocol`（`crates/mysql-protocol/src/` 共 **5,912 LOC**，14 个文件：`conn.rs` 1,863、`value.rs` 824、`packet.rs` 560、`auth.rs` 519、`params.rs` 349、`handshake.rs` 322、`tls.rs` 291、`error.rs` 255、`handler.rs` 255、`server.rs` 221、`codec.rs` 212、`constants.rs` 165、`lib.rs` 43、`admission.rs` 33）与 `tidb-server-bin` 承担。近期已完成多项 Go v8.5.8 对齐工作，**Part 2 迁移时必须完整继承并清理残留缺口**：

| 近期对齐条目 / PR | 在 PoC 路径已实现的能力 | 迁入 `tidb-server` 时的继承与收口动作 |
|---|---|---|
| **`#480`**（D04.1 Part 5/5） | 8 张 `mysql.*` 权限表 + `default_password_lifetime` 单快照加载、`etcd /tidb/privilege` 5ms/128 事件批监听 + 10m/5m 周期刷新、`AccountAuth` 绑定 `(auth_user, auth_host)`、IPv4 映射 IPv6 (`::ffff:`) 归一、`use_db` `1044`、`1045 -> 3118` 校验顺序 | 将认证与会话绑定的核心结构迁至 `tidb-server`；**补齐 `#480` 遗留的 `REQUIRE SSL / X509 / SUBJECT / ISSUER / CIPHER / SAN`**（Part 2b） |
| **`#532` / `#538`**（`#487` / `#535`） | `caching_sha2_password` 与精确密码过期历日计算（`AddDate`/`Before`、本地时区、DST 跳变、`1862` 错误、etcd `/tidb/sysvars` 监听与 30s 兜底） | **处理 Lucky 在 `#538` 指出的 2 项遗留 follow-ups（Part 2b）**：<br>1) 锁定账户拒绝 `3118` 前补齐 Go `privileges.go:729` `INFO "Access denied for authUser '<auth_user>'@'<auth_host>'. Account is locked."`（先绑定 `let msg = format!(...);` 再调 `tidb_base::log_info!(&msg);` 以合规通过 Rule B，并将当前 `crates/mysql-protocol/src/conn.rs:784` 的 `(&resp.user, &host)` 修正为匹配到的 `(auth_user, auth_host)`）；<br>2) `PasswordExpireStatus::InvalidConfig` 保持 `D04.1 §6.2 #8` 已核准（2026-11-28）的 fail-closed **`1045`**（注：Go `cache.go:1081` 对 `mysql.user.password_lifetime` 读 `GetInt64` 而仅 `privileges.go:510` 对 `default_password_lifetime` 调 `strconv.ParseInt`；`tidb-server` 将其移至密码与锁定校验之后再拒为 `1045`，避免提前拦截正确密码/`3118` 错误码） |
| **`#534`** | `caching_sha2_password` TLS-only 全认证（`AuthMoreData [0x01, 0x04]`、`[]` / `[0x00]` 空口令、前导/尾随 `\0` 裁剪、`0x02` 拒为 `1045`） | 直接移植为 `conn.rs` `auth_sha`（Part 2b） |
| **`#543`**（`#505`） | 常见驱动（Connector/J、Connector/Python、go-sql-driver、`mysql`）建连期间 `SET`/`SELECT @@...`/`SET NAMES`/`SET CHARACTER SET` 与 Go 对齐 | 第 2 部分切换到 `TiDBContext` / `tidb-session` 后，需对齐所有剩余建连期系统变量（Part 2c/2g） |
| **`#550` / `#565`**（`#547` / `#564`） | 只读事务（`BEGIN`、`autocommit=0`、`START TRANSACTION READ ONLY` 与 `tidb_enable_noop_functions`、`tx_isolation_one_shot`、事务状态位、事务内写拒 `1792`、`COM_RESET_CONNECTION` 恢复建连库 `conn_db`） | Part 2c 在 `tidb-server` 忠实实现 `COM_RESET_CONNECTION` / `COM_CHANGE_USER` 与 `conn_db` 持久化 |
| **`#562` / `#569`**（`#542` Parts 1–3） | `ConnIdAllocator`、`ServerSessionManager`、`PacketReader`/`PacketWriter` 拆分、1s 断连探针、`KILL QUERY/CONNECTION` 边界与 `conn_shutdown`、OOM `8175`/`8176`、3 `panic` 日志、100ms 看门狗与 `3024` | 消除 PoC 中的临时连接/流式包装，在 `tidb-server` 原生提供 `PacketIO` 拆分和流式 `writeResultSet`（Part 2a） |
| **`#571` / `#572`**（`#570` / `#542 Part 4`） | Go 5 步优雅停机顺序、`DrainClients(15s)` 仅等在途或事务中连接、`KillAllConnections(1s)`、`ControlRuntime` 与 `ctrl_kv` 隔离 | Part 2b/2f 所有新后台循环均直接注入 `ControlRuntime` 句柄，Part 2f 接管完整 `Server::Run` 与停机流程 |
| **`D00.3`** | `tidb_base::structured_log` 与 `tidb-log` 单行格式、`R35` 版本常量 | 清理 `crates/mysql-protocol/src/constants.rs:165` 仍残留的硬编码 `"8.0.11-TiDB-v8.5.8+tidb-rs"`（缺 `.<7位hash>`），在 `tidb-server` 统一由 `tidb-log` 注入完整版本串 |

### 1.2 Go v8.5.8 `D03.1` 全量 301 函数闭集划分（20 个文件）

经脚本核验 `/home/admin/work/tidb-rs-tracker/data/func_blocks.tsv` 与当前仓库 `crates/server/src/*.rs` 全部来源标注，`pkg/server/**` 下的全部函数划分如下：

- **兄弟块与非函数文件（不计入 301）**：
  - `D03.2`（HTTP status 服务、handler 与 gRPC 服务）：**133** 个函数，分布于 12 个 Go 文件（`handler/extractorhandler/extractor.go` 6、`handler/optimizor/{optimize_trace.go(2), plan_replayer.go(8), statistics_handler.go(8)}`、`handler/{tikv_handler.go(11), util.go(3)}`、`handler/tikvhandler/tikv_handler.go` 63、`handler/ttlhandler/ttl.go` 2、`handler/upgrade_handler.go` 5、`http_handler.go` 3、`http_status.go` 15、`rpc_server.go` 7），属 D03.2 范围。
  - `X`（测试基础设施）：**96** 个函数，分布于 4 个 Go 文件（`internal/testserverclient/server_client.go` 69、`internal/testutil/testutil.go` 9、`mock_conn.go` 10、`tests/servertestkit/testkit.go` 8）。
  - 3 个零函数声明的纯类型/接口/错误文件：`pkg/server/driver.go`（83 行，接口定义在 Part 2a 移植为 Rust traits）、`pkg/server/err/error.go`（51 行，错误定义已在 `tidb-base` 或随 Part 2a 补齐常量包装）、`pkg/server/internal/handshake/handshake.go`（27 行，`Response41` 结构体随 Part 2b `parse.rs` 移植）。
- **第 1 部分 `VS1-16` 盘点**：`specs/VS1-vertical-slice/functions.tsv` 中 `D03.1` 共 **96** 项，其中 **45** 项已移植（无桩），其余 **51** 项标记 `not_ported`：**45** 项将在 Part 2a–2d 移植（其中 32 项常规 Part 2 连接/语句函数 + 13 项 `D12.12` 游标函数），**2** 项受 **D03.1-D4** 支配（2026-11-29 曾按 `D03.1-D4(a)` 推迟；**2026-12-01 经 `#609 Q2 / #612` 修订明确单一归属**：`TiDBContext.DecodeSessionStates` 前移至 **[TiProxy 影子读切片](../tiproxy-shadow-reads/brief.md)** 唯一认领交付，`TiDBContext.EncodeSessionStates` 继续唯一归属 **`D12.12`** 随 `SHOW SESSION_STATES` 交付；D03.1 Part 2a–2g 独立收敛口径仍维持 `254/301`），**3** 项永久不移植（`CorsHandler.ServeHTTP`、`NewCorsHandler`、`NewTestConfig`），另 **1** 项 `SetPreparedStmt` 为 `R19/R20` 永久豁免（`45 + 1 [影子读切片] + 1 [D12.12] + 3 + 1 == 51`）。
- **现存 `crates/server` `converge.py` 清理项**（当前 `converge.py --block D03.1 crates/server/src/*.rs` 报告 `matched 53/301, missing 127, extra 5`）：
  1. `crates/server/src/session_mgr.rs:253` 错写为 `// go: server.killQuery L2`（Go `server.go:963` 为包级函数 `killQuery`），Part 2a 修正后已匹配基数由 **53 → 54**；
  2. `crates/server/src/session_mgr.rs:343` 在 `//! go-file: pkg/server/server.go` 下标注 `// go: SimpleExec.killRemoteConn L2`（属于胶水接口而非 `server.go` 函数），改标 `// glue:`；
  3. `crates/server/src/session_mgr.rs` 中 14 个胶水方法（`install_finish_cancel` 至 `client_count`）缺失 `// glue:` 标注，Part 2a 补齐；
  4. `crates/server/src/conn_id.rs` 属于 **`D00.3`**（`pkg/util/globalconn/{globalconn,pool}.go`），存在 3 处类型名注释与 7 个 `LocalPool32`/`AutoIncPool64` 方法未标注，应随 `D00.3` 或 Part 2a 一并规范（并在运行 `converge.py --block D03.1` 时与 `pkg/server` 文件区分）。

下表给出 **`D03.1` 全部 301 个函数的严格闭集划分**（满足 **`A + C + D == 301`**，零遗漏、零重复；维持 2026-11-29 **D03.1-D4(a)** Phase 3 `converge.py` 基准目标 **`254 / 301`**，其余 **47** 个逐类逐项登记豁免/归属；其中 `TiDBContext.DecodeSessionStates` 作为 [TiProxy 影子读切片](../tiproxy-shadow-reads/brief.md) 独立增量合入，`TiDBContext.EncodeSessionStates` 归属 `D12.12`，见表后注释）：

| Go 文件（`pkg/server/...`） | 总计 | `A`（已匹配） | `C`（Part 2a–2f 待移植） | `D`（不移植/他块/延期） | `C` 分阶段分配与 `D` 精确处置明细 |
|---|--:|--:|--:|--:|---|
| `conn.go` | 79 | 5 | 62 | 12 | `C`: **2a**(18)、**2b**(17)、**2c**(23)、**2d**(1: `writeChunksWithFetchSize`)、**2e**(3: `compressionStats.*`, `init`)<br>`D`: **10 写路径(`X`)**（`writeReq`, `getDataFromPath`, `handleLoadStats`, `handlePlanReplayerLoad`, `handlePlanReplayerDump`, `preprocessLoadDataLocal`, `postprocessLoadDataLocal`, `handleFileTransInConn`, `prefetchPointPlanKeys`, `setResourceGroupTaggerForMultiStmtPrefetch`）；**1 `#448`**（`clientConn.audit`）；**1 `N9`**（`getLastStmtInConn.PProfLabel`） |
| `conn_stmt.go` | 15 | 0 | 15 | 0 | `C`: **2c**(1: `handleSetOption`)、**2d**(14: 其余全部预处理/游标方法) |
| `conn_stmt_params.go` | 1 | 1 | 0 | 0 | Part 1 已移植（`parseBinaryParams`） |
| `driver_tidb.go` | 30 | 0 | 27 | 3 | `C`: **2a**(7: `NewTiDBDriver`, `OpenCtx`, `GetWarnings`, `WarningCount`, `ExecuteStmt`, `Close`, `GetStmtStats`)、**2c**(1: `FieldList`)、**2d**(19: `TiDBStatement.*` 全部 17 项 + `GetStatement`, `Prepare`)<br>`D`: **1 只读(`D04.1 §6`)**（`checkSandBoxMode`）；**1 唯一前移至 [TiProxy 影子读切片](../tiproxy-shadow-reads/brief.md)**（`DecodeSessionStates`）；**1 唯一归属 `D12.12`**（`EncodeSessionStates`，配套 `SHOW SESSION_STATES`） |
| `extension.go` | 21 | 0 | 0 | 21 | `D`: **21 延期(`X` / `#448`)**（Go `pkg/extension` 在 tracker 中整包为 `X`，仅在调用点留 `TODO(audit-plugin #448)`） |
| `extract.go` | 1 | 0 | 0 | 1 | `D`: **1 误归属(`D03.2`)**（`Server.newExtractServeHandler` 属 HTTP 状态服务） |
| `internal/column/column.go` | 9 | 9 | 0 | 0 | Part 1 已全量移植 |
| `internal/column/convert.go` | 1 | 1 | 0 | 0 | Part 1 已全量移植（Part 2c 补齐 `DefaultValue` 字段） |
| `internal/column/result_encoder.go` | 8 | 8 | 0 | 0 | Part 1 已全量移植 |
| `internal/dump/dump.go` | 7 | 7 | 0 | 0 | Part 1 已全量移植 |
| `internal/packetio.go` | 22 | 0 | 22 | 0 | `C`: **2a**(13: 基础包读写与缓冲控制)、**2e**(9: zlib/zstd `compressedReader`/`Writer` 与设置) |
| `internal/parse/parse.go` | 8 | 0 | 8 | 0 | `C`: **2b**(7: 握手解析与 `ConnectAttrs`)、**2d**(1: `StmtFetchCmd`) |
| `internal/resultset/cursor.go` | 11 | 0 | 11 | 0 | `C`: **2d**(11: `RowContainerCursor` 与 `LazyCursor` 全部方法) |
| `internal/resultset/resultset.go` | 11 | 9 | 1 | 1 | `C`: **2d**(1: `OnFetchReturned`)<br>`D`: **1 裁定拒绝(`R19/R20`)**（`SetPreparedStmt`，`#367`） |
| `internal/util/buffered_read_conn.go` | 4 | 0 | 4 | 0 | `C`: **2a**(4: `NewBufferedReadConn`, `Read`, `Peek`, `IsAlive`) |
| `internal/util/util.go` | 10 | 7 | 0 | 3 | `D`: **2 误归属(`D03.2`)**（`NewCorsHandler`, `CorsHandler.ServeHTTP`）；**1 测试专用(`X`)**（`NewTestConfig`） |
| `metrics/metrics.go` | 3 | 0 | 3 | 0 | `C`: **2c**(3: `init`, `CmdToString`, `InitMetricsVars` 接入 `tidb-metrics`) |
| `server.go` | 54 | 6 | 42 | 6 | `C`: **2a**(1: `killQuery` tag 修复)、**2b**(3: `setSSLVariable`, `UpdateTLSConfig`, `GetTLSConfig`)、**2f**(38: `NewServer`, `Run`, 监听/PROXY/Unix/连接管理/停机/`SessionManager` 钩子等)<br>`D`: **3 误归属(`D03.2`)**（`initHTTPListener`[其中 JWKS 刷新归 2b 控制面], `GetStatusServerAddr`, `StatusListenerAddr`）；**2 测试专用(`X`)**（`NewTestServer`, `InternalSessionExists`）；**1 `#448`**（`Server.checkAuditPlugin`） |
| `stat.go` | 2 | 0 | 2 | 0 | `C`: **2c**(2: `Server.GetScope`, `Server.Stats` 输出 `Ssl_server_not_*`、`Uptime`) |
| `user_connections.go` | 4 | 0 | 4 | 0 | `C`: **2f**(4: 用户连接数配额计算与增减) |
| **合计（20 个文件）** | **301** | **53** | **201** | **47** | **Part 2a=43, 2b=27, 2c=30, 2d=47, 2e=12, 2f=42；`53 + 201 + 47 = 301`** |

> 注：**2026-12-01 修订（`#609 Q2 / #612`）与闭集归属收口**：负责人已拍板将 `tidb_session_token` 与 `SET SESSION_STATES`（`TiDBContext.DecodeSessionStates`）从原 **D03.1-D4(a)** 无限期推迟改为**前移至 [TiProxy 影子读实施简报](../tiproxy-shadow-reads/brief.md) 独立切片提前交付**；**两函数的唯一所有权明确封闭如下**：`TiDBContext.DecodeSessionStates` 唯一归属 TiProxy 影子读切片，`TiDBContext.EncodeSessionStates` 继续唯一归属 **`D12.12`**（随 `SHOW SESSION_STATES` 与 `ADR 0009` 模式 4 迁出需求交付）。为避免打断 `D03.1` Parts 2a–2g 现有跟踪台账，`D03.1` 自身 `converge.py` 基线目标仍维持 **`254 / 301`**（`D = 47` 归零后为 `254 / 254`），`DecodeSessionStates` 与 `EncodeSessionStates` 各自在所属切片/块中单独核销。
>
> **2026-12-24 关块最终核销口径（`259/259` 移植收敛 + `1 DEF.MPP` + `41 X` = `301`，0 桩，0 allowlist）**：
> - **在 `D03.1` 闭集内完成移植收敛（`259` 项）**：除原 Parts 1 & 2a–2f 的 `254` 项外，另就地收敛已移植的 `driver_tidb.go::{TiDBContext.DecodeSessionStates, TiDBContext.EncodeSessionStates}`（2，含 `SHOW SESSION_STATES` 二进制 `param_types` 编码与 `bound_params` / `cursor_active` `8146` 拒收，均经实集群 Go v8.5.8 ↔ `tidb-rs` 双向迁移验证）、`internal/util/util.go::{NewCorsHandler, CorsHandler.ServeHTTP}`（2，位于 `crates/server/src/http_status/cors.rs`）与 `server.go::Server.initHTTPListener`（1，状态监听绑定与服务位于 `crates/server-bin/src/status.rs`，JWKS 周期刷新位于 `crates/server/src/tls.rs::init_jwks_reload`），不改动已关块的 `D03.2`；
> - **重划至 `DEF.MPP`（`1` 项）**：`server.go::Server.GetStatusServerAddr`（Go 仅 `mppcoordmanager.InitServerAddr` 一处调用，属 MPP 协调器路径）；
> - **重划至 `X`（`41` 项）**：
>   - `conn.go` **10** 项写路径（`writeReq`、`getDataFromPath`、`handleLoadStats`、`handlePlanReplayer{Load,Dump}`、`{pre,post}processLoadDataLocal`、`handleFileTransInConn`、`prefetchPointPlanKeys` [仅 UPDATE/DELETE]、`setResourceGroupTaggerForMultiStmtPrefetch`）；
>   - `#448` 审计/扩展插件 **23** 项（`extension.go` 全 21 项 + `conn.go::clientConn.audit` + `server.go::Server.checkAuditPlugin`，所有调用点保留 `TODO(audit-plugin #448)`）；
>   - 测试专用 **4** 项（`internal/util/util.go::NewTestConfig`、`server.go::{NewTestServer, Server.InternalSessionExists, Server.StatusListenerAddr}` [仅 `testkit.go:115` 调用]）；
>   - `extract.go::Server.newExtractServeHandler` **1** 项（写侧 `/extract_task/dump`，已在 `D03.2` 排除）；
>   - 既定豁免 **3** 项（`conn.go::getLastStmtInConn.PProfLabel` [`N9`]、`driver_tidb.go::TiDBContext.checkSandBoxMode` [`D04.1 §6`]、`internal/resultset/resultset.go::tidbResultSet.SetPreparedStmt` [`R19/R20` `#367`]）。
> - `crates/mysql-protocol` 与 `--protocol-engine=poc` 启动分支不随本关块删除，留待后续与 `crates/poc/*` 一并退役。

---

### 1.3 分层约束（`layers.toml`）、Crate 依赖与 `IDriver` / `QueryCtx` 架构

1. **N0 分层边界**：`tidb-server` 位于 `layers.toml` `rank = 16`（所有 layered crate 的最高层）。它可以合法依赖全部 `rank 0..=15` 的 layered crate，**严禁依赖任何 `[legacy]` crate**（如 `poc-session`、`poc-domain`、`tidb-mysql-protocol`），也不应新增 `third_party/` 依赖。
2. **`crates/server/Cargo.toml` 依赖清单与跨层结构安置**：
   - **包描述更新**：Part 2a 启动时同步更新 `crates/server/Cargo.toml:4` 的 `description`，准确反映完整 `D03.1` 线协议与连接循环职责。
   - **已有 workspace layered crates（按 `TiDBDriver`/`QueryCtx`/认证/指标需要补齐）**：`tidb-log`（rank 1）、`tidb-model`（rank 3）、`tidb-execdetails`（rank 4）、`tidb-kv`（rank 5）、`tidb-privilege`（rank 8，认证插件/X509/SAN/JWKS/`max_user_connections`）、`tidb-infoschema`（rank 9，非测试依赖用于 `FieldList`/状态查询）、`tidb-sessiontxn`（rank 11）、`tidb-domain`（rank 12，`ServerID`/domain 接入与内部会话接口）、`tidb-planner`（rank 13，按 `TiDBDriver`/`PlanCacheStmt` 需要接入）。
   - **跨层 `TlsConnectionState`（置于 rank 0 `tidb-base`）**：`tidb-sessionctx`（rank 7，现有 `crates/sessionctx/src/variable/session.rs:94` `tls_connection_state: Option<()>` 与 `crates/sessionctx/src/variable/statusvar.rs:193-207` `Ssl_cipher`/`Ssl_version`）和 `tidb-privilege`（rank 8，`check_ssl`）均位于 `tidb-server`（rank 16）之下，无法引用 `tidb-server` 类型。因此必须将纯数据结构体 `TlsConnectionState`（`handshake_complete: bool`、`version: u16`、`cipher_suite: u16`、`verified_chains_der: Vec<Vec<Vec<u8>>>`）及 OpenSSL 套件名映射表 `tls_cipher_to_string(u16)`（对应 Go `pkg/util/misc.go:362-402`）放入 **`tidb-base`（rank 0，零新增外部依赖）**；由 `tidb-sessionctx` 升格为 `Option<Arc<TlsConnectionState>>` 并输出真实 `Ssl_cipher`/`Ssl_version`，`tidb-privilege`（引入 `Cargo.lock` 已有的 `x509-parser`）实现 `check_ssl`/`x509_name_online`/`check_cert_san`，`tidb-server` 从 `rustls::ServerConnection` 提取并填充该状态。
   - **`Cargo.lock` 已存在的外部 crates（零新增锁文件依赖）**：`tokio`（`net`, `io-util`, `sync`, `time`, `rt`, `signal`）、`async-trait`（`0.1.92`，用于异步 trait object 动态派发）、`tokio-rustls`（0.26，`ring`, `tls12`）、`rustls`、`rustls-webpki`、`x509-parser`（客户证书 Issuer/Subject/SAN 解析，置于 `tidb-privilege` 或共享辅助）、`rcgen`（0.14，`auto-tls` 自签发）、`flate2`（1.0，zlib 压缩协议，移入 `[dependencies]`）、`sha1`（0.10）、`sha2`（0.10）、`ring`（`0.17.14`）+ `base64` + `serde_json`（用于 Part 2b `tidb_auth_token` 本地 JWKS 解析与 JWT 签名校验，**不引入 `hyper` 也不新增外部 JWT crate**）、`getrandom`（0.3）、`time`（0.3）、`socket2`（TCP `SO_KEEPALIVE` / Unix `SO_PEERCRED`）、`tracing`（必要桥接；所有任务恢复边界使用 `tidb_base::panic_guard::catch_unwind_future`，生产依赖不引入 `futures`）。
   - **需按 `CONSTITUTION.md` §9.1(d) / `#![deny(unsafe_code)]` 裁定与内部自研清单**：
     - **Zstd 压缩库（Part 2e，见 §7.1 `D03.1-D5`）**：经核查当前 `Cargo.lock` **不存在任何 zstd crate**（`zstd`/`zstd-safe`/`zstd-sys`/`ruzstd` 均未在锁文件中）。因此 Part 2e 是否新增外部 zstd 依赖及 C 绑定/纯 Rust 方案必须在 **D03.1-D5** 由负责人裁定。
     - **SM3 摘要（Part 2b `tidb_sm3_password`）**：标准 GB/T 32905 SM3 算法（可内联约 120 行纯 Rust 无 `unsafe` 实现，无需新增外部 crate，以 Go `pkg/parser/auth` 测试向量钉死）。
     - **PROXY protocol v1/v2（Part 2f）**：约 250 行纯 Rust 解析器覆盖 HAProxy PROXY protocol v1（文本）与 v2（二进制），不引入额外重型依赖。
3. **`IDriver` / `QueryCtx` / `PreparedStatement` / `ResultSet` 异步反转架构（共存期零循环依赖 & Rule 11 无死代码）**：
   `tidb-server`（rank 16）定义 Go `driver.go` 与 `internal/resultset` 对应的异步协议执行边界 traits（放在 `crates/server/src/driver.rs`）：
   - **异步 Trait Object 选型与热路径分配开销**：由于 Rust 原生 `async fn` 不满足 dyn-compatibility，对 `IDriver`、`QueryCtx`、`PreparedStatement` 及流式 `ResultSet`（`next_chunk`、`finish`、`close`）统一标注 **`#[async_trait::async_trait]`**（使用 `Cargo.lock` 已有的 `async-trait 0.1.92`）。在热路径上每次 `execute_stmt` 与每次 `next_chunk`（每批至多 1024 行 Chunk）产生 `1` 次 boxed future 堆分配，相对 TiKV RPC 与 16 KiB socket I/O 可忽略不计；逐行与逐包 `PacketIO` / `column` / `dump` 编码保持零分配静态分发。
   - **统一 `QueryStmt` 语句抽象与 `QueryCtx::parse`**：定义跨层语句载荷 `pub struct QueryStmt { pub node: Box<tidb_parser::ast::Stmt>, pub raw_sql: String }`。`QueryCtx::parse(sql, charset, collation) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error>` 单次调用 `tidb_parser` 解析整段输入，同步捕获 `parserWarns` 并为每条语句保留精确 `Stmt` AST 与对应原始 SQL 切片。
   - **`IDriver` trait**：`async fn open_ctx(&self, conn_id: u64, capability: u32, collation: u8, dbname: &str, tls_state: Option<Arc<TlsConnectionState>>) -> Result<Box<dyn QueryCtx>, Error>`；
   - **`QueryCtx` trait**：认证钩子（`match_identity`, `auth_plugin_for_user`, `auth`, `auth_without_verification`）、执行与预处理（`parse`, `execute_stmt(&mut self, stmt: &QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error>`, `field_list`, `prepare`, `get_statement`, `close`）、会话状态查询/注入（`status`, `last_message`, `affected_rows`, `last_insert_id`, `warnings`, `warning_count`, `set_client_capability`, `set_port`, `set_compression_level`, `set_compression_algorithm`, `set_session_manager`, `show_process`, `txn_info`, `conn_control`, `session_vars_snapshot` / 编码器所需的只读系统变量与日志状态访问）；
   - **`PreparedStatement` trait**：对应 `pkg/server/driver.go:34-83` 的 **16 个 trait 方法**（`id`, `execute`, `append_param`, `check_long_data_size`, `num_params`, `bound_params`, `set_params_type`, `get_params_type`, `store_result_set`, `get_result_set`, `reset`, `close`, `get_cursor_active`, `set_cursor_active`, `store_row_container`, `get_row_container`）外加 `sql(&self) -> &str`（供 `conn_stmt.go:548` `handle_stmt_fetch` 填 `SetProcessInfo`；`driver_tidb.go` 共 17 个 `TiDBStatement` 函数，另 1 个为私有辅助 `release_bound_long_data`）。
   - **`SessionCore::set_collation` 缺口闭环**：当前 `crates/session/src/session.rs:1115` 仍标为 `blocked-by:D02.2` 返回 `1235`，但 `tidb_parser::gocharset::get_charset_info_by_id`（`crates/parser/src/gocharset/mod.rs:351`，rank 1）已落地且已被 `tidb-session` 依赖。Part 2a/2c 必须在 `tidb-session` 按 Go `pkg/session/session.go:397-409` 解桩实现 `set_collation`（映射 `SetNamesVariables` 与 `CollationConnection`；`poc-session` 共存期由适配器同步路由器 collation），防止每次建连握手被 `1235` 截断。
   - **双实现与共存期委托设计（严格遵守 Rule 11，无死代码）**：
     1. **`TiDBDriver` / `TiDBContext` / `TiDBStatement`（`crates/server/src/driver_tidb.rs`）**：直接封装分层 `tidb-session::Session`（通过 `SessionVars::get_next_prepared_stmt_id()` 分配语句 ID，替代当前 PoC 的独立计数器）并实现 `Box<dyn ResultSet>`（直接流式驱动 `tidbResultSet::next(chunk)`）。
     2. **Coexistence Adapter `PocSessionCtx`（位于 `[legacy] poc-session`）**：在 `poc-session` 仍为双栈路由器过渡层期间（Part 2a–2f），`poc-session` 合法向下依赖 `tidb-server`，为路由器会话实现 `IDriver` / `QueryCtx` / `PreparedStatement`。**`PocSessionCtx` 内部直接持有 `TiDBContext`（`driver_tidb.rs`）**，在 `--protocol-engine=server` 下将所有走新栈（`--new-stack` / 已解桩查询与预处理语句）的分支直接委托给内嵌 `TiDBContext` / `TiDBStatement` / `TiDBResultSet` 执行，仅对尚未迁出 PoC 的旧栈语句包装为 `MaterializedResultSet` 回退旧处理器。由此保证 `driver_tidb.rs` 全部 **27** 个 Go 函数自 Part 2a/2d 合入起即具备真实生产调用链（`--protocol-engine=server` 下直接生效），零死代码并守住 `96 / 200 / 254` 推进节奏；同时精确处理以下 5 条 `PocSessionCtx` 路径：
        - **多语句循环与 `SERVER_MORE_RESULTS_EXISTS`**：`handle_query` 迭代 `Vec<QueryStmt>`，以 `is_last = idx + 1 == stmts.len()` 传给 `handle_stmt` / `execute_stmt`，对 `!is_last` 结果设置 `SERVER_MORE_RESULTS_EXISTS`（对齐 Go `conn.go:1807-1820`）；
        - **`parserWarns`**：在语句执行前将 `parse` 返回的警告追加至当前会话 `StmtCtx` 警告列表；
        - **`init_connect`**：调用 `ctx.parse` 逐条执行 `QueryStmt` 并排空每条返回 `ResultSet`；
        - **`use_db`**：先经 `D04.1` `DBIsVisible`（`1044`）校验，再构造 `use `<db>`` 经 `parse` + `execute_stmt` 执行切换；
        - **`FLUSH PRIVILEGES` / `SHUTDOWN`**：`COM_REFRESH 0x01` 构造 `"FLUSH PRIVILEGES"` 触发本地权限快照重载；`COM_SHUTDOWN` 构造 `"SHUTDOWN"` 按 **D03.1-D6** 裁定执行。
   - **冷冻期只加不改 PoC**：Parts 2a–2f 所有新增协议特性（`REQUIRE SSL/X509`、`auth_socket`、`tidb_sm3_password`、`tidb_auth_token`、游标、压缩、PROXY protocol 等）**仅写入 `crates/server/`（`tidb-server`）**，**绝不向 `crates/mysql-protocol/` 同步追加新功能**（`crates/mysql-protocol` 保持冻结作为 `--protocol-engine=poc` 对照基线，直至 Part 2g 整包删除）。
4. **当前边界桩与相关遗留胶水 / Open Issues**：
   - **`blocked-by:D03.1` 边界桩与 tracker 清理**：全仓库代码中当前为 **`0`**（`rg "blocked-by:D03\.1" crates/` 零命中），`scripts/stub_ratchet.tsv` 无需为 D03.1 新增棘轮豁免；另需在 tracker 中清理 `/home/admin/work/tidb-rs-tracker/data/stubs.tsv:311,319` 残留的 2 条过期 `D03.1` 条目（`get_session_manager`/`set_session_manager` 已在 `crates/session/src/session.rs:1103-1112` 实装）。
   - **随 `tidb-mysql-protocol` 退役一并消失的 `poc-session` 4 处 `// glue:`**：
     1. `crates/poc/session/src/lib.rs:2296`（`handleResetConnection` 临时模拟）
     2. `crates/poc/session/src/router/newstack.rs:425`（`handleStmt` 的 `ResultPackets` 中间态适配器）
     3. `crates/poc/session/src/router/newstack.rs:465`（`column::Info -> poc ColumnDef` 转换）
     4. `crates/poc/session/src/router/mod.rs:421`（`sql_error` 路由器错误格式化；连同 `crates/mysql-protocol/src/error.rs:209` `sql_state` 与 `conn.rs:272` `format_sql_for_conn_log` 均统一收归 `tidb-server`）。
   - **关联跟踪中的 Open Issues**：
     - `#473`（`auto-tls` 默认值与 `socket` 启动日志缺失，Part 2b/2f + **D03.1-D3** 解决）；
     - `#215`（`@@session.max_allowed_packet`：经核查 `crates/sessionctx/src/variable/session_hooks.rs:2613` 已返回 `s.max_allowed_packet.to_string()`，但旧 `crates/mysql-protocol/src/packet.rs` 仍硬编码建连时的静态 `64 MiB`，Part 2a 在 `read_packet()` 每轮同步 `SessionVars.MaxAllowedPacket` 彻底解决）；
     - `#187`（`SET character_set_connection/results` 对 `gbk`/`NULL`/`binary` 无效：Part 2c 将 `InputDecoder` 与 `ResultEncoder` 接通全部连接读写路径，配合 `tidb-session` 修复 6 条 weekly integrationtest 项）；
     - `#448`（审计插件钩子：全部挂点留 `// TODO(audit-plugin #448)`）；
     - `#515`（`GENERAL_LOG` 脱敏需 `D02.1` `NormalizeDigest`，不在 D03.1 修改范围但由 `err_str_for_log` / `getLastStmtInConn` 引用，Part 2c 保留一致契约）。

---

## 2. 分阶段实施方案（完整保留第 1 部分 + Part 2a–2g）

### 2.0 第 1 部分（`VS1-16`，已落地 `crates/server`）——完整保留

本节完整保留原 `D03.1` 第 1 部分（状态：2026-11-15 已合并）的设计与验收结论，并标明第 2 部分对其已知差异的演进路径：

1. **为什么重要（`#235`）**：新栈（`VS1-14`）此前在语句执行**之后**才因无法编码返回 `blocked-by:D03.1`，违反 `VS1 plan §4.3`。第 1 部分在 `tidb-server` 落地了全部结果集线编码与二进制参数解码，确保"同样的输入，Go 与 Rust 写出的包逐字节相同，解出的参数相同，出错和 panic 的情况也相同"。
2. **第 1 部分已移植范围（45/96 `VS1-16` 函数，无桩）**：
   - `dump.rs`（7）：`internal/dump/dump.go` 长度编码整数/字符串、二进制 `TIME`/`DATETIME`；
   - `column.rs`（9）：`internal/column/column.go` `Info.Dump`、`DumpWithDefault`、`DumpTextRow`、`DumpBinaryRow` 等；
   - `convert.rs`（1）：`internal/column/convert.go` `ConvertColumnInfo`；
   - `result_encoder.rs`（8）：`internal/column/result_encoder.go` 按 `@@character_set_results` 转码；
   - `util.rs`（7，另 3 个 HTTP/Test 不移植）：`internal/util/util.go` `AppendFormatFloat`、长度编码解析、`InputDecoder`；
   - `resultset.rs`（9，另 2 个 `OnFetchReturned`/`SetPreparedStmt`）：`internal/resultset/resultset.go`；
   - `conn.rs`（3+2）：`writeResultSet`、`writeChunks`、`writeColumnInfo`（另有清单外 `initResultEncoder`、`initInputEncoder`）；
   - `params.rs`（1）：`conn_stmt_params.go` `parseBinaryParams`（配合从 `D08.12` 移交的 **P1-1**：`tidb-expression` `util.rs` `ExecBinaryParam` 与 `binary*` 6 辅助函数及 `pkg/param::BinaryParam` in `param.rs`）；
   - `server.rs`（1）：`#505` 提前移植的 `setSystemTimeZoneVariable`（由 `poc_session::TidbTable::load_system_tz` 与 `new_collation_enabled` 共用一次 `mysql.tidb` 读取并调用 `tidb_base::timeutil::{SetSystemTZ, GetSystemTZ}`）。
3. **当前（Part 2a–2g 前）与 PoC 的 3 处连接胶水**：
   - `writeChunks` 输出包负载 `ResultPackets`，由 `tidb-mysql-protocol` 补加 EOF/OK 与能力位帧；
   - `Response::Encoded`、`PreparedInfo::column_packets` 与 `SessionHandler::execute_raw_params`；
   - `router/mod.rs` `sql_error` 按 `writeError` / `MySQLState` 格式化错误码与 SQLSTATE（TiDB 错走 `terror.ToSQLError`，其余 1105，未知 SQLSTATE 用 `HY000`，边界桩 `blocked` 保持 `1235`）。
4. **第 1 部分遗留 4 项已知差异及第 2 部分收口计划**：
   - **差异 1（结果集先在内存中编完再发）**：**将在 Part 2a 彻底消除**——`tidb-server::conn::write_result_set` 改为直接向 `PacketIO` 流式写包；出错时若已发出列定义或部分行，行为与 Go 完全对齐。
   - **差异 2（`writeChunks` 省略 `firstNext` 重试标志）**：**将在 Part 2a 还原 Go 返回签名 `(first_next, err)`**，供 `handle_stmt` 在支持 TiFlash fallback 或重试路径时与 Go 同构。
   - **差异 3（`ConvertColumnInfo` 暂不填 `DefaultValue`）**：**将在 Part 2c 随 `COM_FIELD_LIST` 与 `tidb_executor::glue::ResultField`（`crates/executor/src/glue.rs`）补齐 `ColumnInfo` 默认值收口**，消除差异。
   - **差异 4（畸形输入 Go panic 处 Rust 同位置 panic 并在 `clientConn.Run` 恢复）**：**第 2 部分永久保留**（包括 DECIMAL 用 `0xfb` 编码触发解引用、截断或溢出 `> MaxInt64` 长度编码整数、`NotFixedDec=31` 的 TIME 文本格式化），由 `clientConn.Run` 统一 recover 为 `1105` 并自增 `tidb_server_panic_total{type="session"}`。
5. **第 1 部分验证资产、路由器与连接循环 3 项既有不变式（Part 2 必须 100% 保留）**：
   - **既有验证资产与工具链**：`govec` `protocol` 领域（3,830 条，Rust 重放 `crates/server/tests/govec_protocol.rs`）、导出垫片 `govec/fixes/pkg/server/govec_export.go.fixed`（由 `scripts/govec-fixes.sh` 注入）、P1-1 7 个函数的 tracker 豁免已删、`util.rs` 辅助单测；第 1 部分合并时 `tools/protocol-smoke` 因本地无 PD/TiKV 未跑，将在 Part 2f/2g 联同集群端到端补齐。
   - 执行器打开后若仍遭遇 `Blocked`，绝不回退 PoC（返回 `1235` 并计 `tidbrs_route_total{engine="new",reason="bug_blocked_after_open"}`，测试 `blocked_after_open_is_an_error_not_a_fallback`）；
   - `executed_stmts` 仅在 `executor_opened` 置位后递增（`executed_stmts_counts_only_opened_executors`）；
   - 命令循环 `crates/mysql-protocol/tests/panic_recover.rs`（含 `_tidb_row_checksum` v1 旧行解码触发 `decodeOldRowValToChunk` panic 的行为：记录日志、向客户端发 `1105`、自增 `tidb_server_panic_total{type="session"}`、关闭连接且服务继续接新连接；Part 2g 迁入 `crates/server/tests/`）。
6. **N11（MDL、Schema Lease、读时间戳准入）**：Part 1 与本规格不越权更改 N11 未定规则，新栈元数据锁仍遵循 `N11` / `D05.4` 已有桩及 `D06.5` 接口规范。

---

### 2.1 Part 2a — 核心线协议传输、`PacketIO`、`BufferedReadConn`、流式 `writeResultSet` 与 `IDriver` 骨架

- **目标函数集**：新增 **42** 个 Go 函数 + 修复 `session_mgr.rs:253` `killQuery` 标注 typo（计 +1）→ `converge.py` 累计 **96/301**。
- **核心模块设计**：
  1. **`crates/server/src/util/buffered_read_conn.rs`（4 个函数）**：对应 Go `internal/util/buffered_read_conn.go`。在 Tokio 异步 `MaybeTls<TcpStream/UnixStream>` 上提供带预读缓冲的统一流封装，实现非阻塞 `is_alive()` 探测（利用 `AsyncBufRead::poll_fill_buf` 对齐 Go `30µs` deadline + `Peek(1)`：遇到 `WouldBlock` 返回存活 `1`，遇到 `EOF`/连接复位错误返回断连 `0`，不误杀仅因 `Idle` 未发包的客户端）。
  2. **`crates/server/src/packetio.rs`（13 个基础函数）**：对应 Go `internal/packetio.go`（未压缩路径）：
     - 独立拆分 `PacketReader` 与 `PacketWriter`（继承 `#562` 设计），共享 `Arc<AtomicU8>` `sequence` 与 `conn_shutdown: ChildToken`（确保 `KILL CONNECTION` 仅唤醒阻塞网络 I/O，**绝不撕裂 `KILL QUERY` 正在写的 MySQL 包**）；
     - 16 KiB 写缓冲（`defaultWriterSize = 16 * 1024`）、`>= MaxPayloadLen`（`0xffffff` = 16 MiB - 1）多包切分及刚好整除时的 `0`-length 尾包；
     - **动态 `max_allowed_packet`（收口 `#215`）**：在 `clientConn::read_packet()` 每次读取命令前刷新 `PacketIO::set_max_allowed_packet(ctx.max_allowed_packet())`，累积包体超出时记录日志并返回 `1153`（`ErrNetPacketTooLarge`），握手后继续同步 `MaxAllowedPacket` 与 `tidb_server_packet_io_bytes{type="In"|"Out"}`（`In` 仅计 payload 字节，`Out` 计 4 字节头+payload，精确对齐 `packetio.go:221,239,246`）；
     - 支持 `read_timeout`（为空洞空闲读取提供 `wait_timeout` / `tidb_idle_transaction_timeout` 超时返回）；每个连接只用一个定时器（`ReadTimer`）：Go 每个包都移动连接的截止时间，而 Tokio 运行时的全部定时器共用一把锁，所以这里读到数据后不动定时器，它提前触发时才移到当前这次读的截止时间，超时的时刻不变。
  3. **流式 `writeResultSet` / `writeChunks` 与底层写包辅助（`conn.rs` 18 个函数）**：
     - 实现 `new_client_conn`、`get_ctx`/`set_ctx`、`set_status`/`get_status`/`compare_and_swap_status`（`Dispatching=0`, `Reading=1`, `Shutdown=2`, `WaitShutdown=3`）、`write_packet`/`flush`（含 `StmtExecDetails.WriteSQLRespDuration` 记账与 `errno::IncrementWarning` 统计）、`write_ok`/`write_ok_with`（支持 `ClientProtocol41` 及 length-encoded `info` 串）、`write_error`（带 `ClientProtocol41` `#` + 5 字节 SQLSTATE 与 `errno::IncrementError`）、`write_eof`（尊重 `ClientDeprecateEOF` 输出 `0xfe` OK-with-EOF 或传统 EOF 包）；
     - **流式重构 `write_result_set` / `write_chunks`**：取消 `ResultPackets` 中间大数组，首轮先调用 `rs.next_chunk()` 再在拿到第一批时写出 `write_column_info`（与老客户端 EOF 包），返回 `(first_next, err)`（保留第 1 部分关于 `first_next` 的契约说明并在调用处清晰接线），在每个数据包边界检查 `finish_cancel` / `SqlKiller::handle_signal()`，并在结果集期间挂载 `set_sql_killer_connection_alive` 与 `FinishFunc`；
     - 使用 **`tidb_base::panic_guard::catch_unwind_future`** 包裹 `write_result_set`（对应 Go `conn.go:2349-2365`），仅捕获 4 种运行时中止错（`1317`/`3024`/`8175`/`8176`）并输出 `ERROR "write query result panic"`（严禁直接使用裸 `catch_unwind` 或 `FutureExt::catch_unwind`）。
     - **Part 2a `> 16 MiB` 流式验收边界**：真正的逐 Chunk（1024 行）恒定内存流式透传验证运行在 **新栈 `TiDBContext` → `TiDBResultSet`（`RecordSet::next(chunk)`）** 路径；`PocSessionCtx` 对尚未迁出旧栈的 PoC 语句仅通过 `MaterializedResultSet` 包装 `poc_session::Response` 返回，待各语句从 PoC 迁移后自动进入零物化流式路径。
  4. **`driver.rs`（`IDriver` / `QueryCtx` / `PreparedStatement` / `ResultSet`）与 `driver_tidb.rs` 骨架（7 个函数）**：
     - 定义上述 `#[async_trait::async_trait]` traits 并在 `driver_tidb.rs` 实现 `NewTiDBDriver`、`TiDBDriver::open_ctx`（同步解桩 `SessionCore::set_collation`）、`TiDBContext::{get_warnings, warning_count, execute_stmt, close, get_stmt_stats}`；
     - 在 `[legacy] poc-session` 实现内嵌 `TiDBContext` 的 `PocSessionCtx` 适配器，支撑后续 Part 2b–2f 双引擎测试与增量迁移。
  5. **清理既有 `converge.py` 问题与 Cargo 描述**：更新 `crates/server/Cargo.toml:4` 包描述；修正 `session_mgr.rs:253` 的 `server.killQuery` → `killQuery`、将 `:343` 改标 `// glue:`、补全 `session_mgr.rs` 14 个胶水方法标注；规范 `conn_id.rs` 的 `D00.3` 注解并清除 tracker `stubs.tsv:311,319` 过期条目。

---

### 2.2 Part 2b — 握手、`CLIENT_CONNECT_ATTRS`、认证插件、TLS / `REQUIRE SSL` / X509 与安全策略

- **目标函数集**：新增 **27** 个 Go 函数 → 累计 **123/301**。
- **核心模块设计**：
  1. **`crates/server/src/parse.rs`（7 个函数）**：对应 Go `internal/parse/parse.go`（`HandshakeResponseHeader`, `HandshakeResponseBody`, `parseAttrs`, `decodeConnAttrs`, `applyConnAttrsPolicyAndMetrics`, `normalizeConnectAttrsLimit`, `updateConnectAttrsLongestSeen`）。
     - `readOptionalSSLRequestAndHandshakeResponse` 先检查包长 `< 2`（`conn.go:574-577`），再在 `HandshakeResponseHeader` 检查最小 `32` 字节头长度（`parse.go:57-60`）：两者均记 **`WARN "got malformed handshake response"` `[packetData]`** 并返回 `mysql.ErrMalformPacket`（普通错误，经 `writeError` 发送 **`1105` `"malform packet error"`**，非 `1043`）；未置位 `ClientProtocol41` 时记 **`WARN "ClientProtocol41 flag is not set, please upgrade client"`** 并返回 **`1251`**（`ErrNotSupportedAuthMode`，`conn.go:580-583`）；
     - 解析用户、`AuthResponse`（兼容 `ClientPluginAuthLenencClientData`、`0x01` 空响应、`ClientSecureConnection`、NUL 终结）、`DBName`、`AuthPlugin`、可选 `ClientConnectAtts`（`performance_schema_session_connect_attrs_size == 0` 时直接跳过解码与指标更新，`parse.go:199`；否则 1 MiB 硬限制拒接、受 `-1 -> 64 KiB` 规则约束、超限注入 `_truncated` 键、更新 `ConnectAttrsLost` 与 `< 64 KiB` 的 `ConnectAttrsLongestSeen` 统计、忽略异常格式但记 WARN 日志），以及尾字节 `ClientZstdCompressionAlgorithm` `ZstdLevel`。
     - 用边界切片防 panic 机制包裹解析过程（对应 Go `recover()` → 记 ERROR `"handshake panic"` 并返回 `ErrMalformPacket`）。
  2. **握手主流程与两次 `1040` 检查次序（`conn.rs` 17 个函数）**：
     - **`write_initial_handshake`（第一次 `1040` 检查）**：在 `conn.go:487` 先调用 `open_session()` → `check_connection_count()`：**达到 `instance.max-connections` 时退出 `handshake()` 并由 `server.onConn`（`server.go:703-708`）写出单条 `1040` ERR 包后断开**（不增加 `tidb_server_handshake_error_total`）；未超限则读全局 `default_authentication_plugin` 并按 `conn.go:500-503` **关闭并清空该临时 session（`cc.SetCtx(nil)`）**，随后写出协议版本 10、完整 `R35` `ServerVersion`、32 位低截断 `connectionID`、20 字节随机 salt、server capability、默认 collation、状态 `SERVER_STATUS_AUTOCOMMIT`；
     - `read_optional_ssl_request_and_handshake_response`：校验 `ClientProtocol41` → 更新 `PeerHost("", true)`（适配 PROXY protocol；若为 Unix socket 则 `PeerHost` 固定写入 `localhost` 即 `variable.DefHostname`，`conn.go:974-979`，供账户匹配与 `auth_socket` 使用）→ `// TODO(audit-plugin #448): PreAuth` → 客户端置位 `ClientSSL` 时：仅当服务端 `tlsConfig != nil` 方执行 `upgrade_to_tls` 并用 `Rewind` 重放缓冲内可能紧跟 `SSLRequest` 到达的 `ClientHello`（若服务端未配 TLS 即 `tlsConfig == nil`，按 `conn.go:605-629` **继续以明文解析该帧并跳过 `RequireSecureTransport` 检查**）；客户端未置位 `ClientSSL` 且非 Unix socket 时检查 **`@@global.require_secure_transport`**（`conn.go:624`）拒绝返回 `3159` → 解析握手响应体并取 `resp.capability & server.capability`；
     - **`handle_auth_plugin` 与 `check_auth_plugin`（第二次 `1040` 检查与双写契约）**：`check_auth_plugin`（`conn.go:865-869`）或随后的 `open_session_and_do_auth`（`conn.go:822-826`）会在收到客户端响应后**第二次**调用 `open_session()` → `check_connection_count()`。严格按 Go 语义移植：若此路径命中 `ErrConCount`，`handshake()` 内部先写第一个 `1040` ERR 包（`conn.go:323-328`），随后 `onConn` `case ErrConCount`（`server.go:703-708`）按 Go 现行代码再次尝试 `writeError`（若客户端已断连则记 `WARN "error in writing errConCount"`）并退出。正常路径先 `MatchIdentity` 再 `AuthSwitchRequest`：非 `auth_socket` 且密码串为空即 `userplugin == ""` 时切回 `mysql_native_password`（`conn.go:920-935`）；`CLIENT_PLUGIN_AUTH` 未知插件记 `WARN "Unknown Auth Plugin"` `[plugin]`；无 `ClientPluginAuth` 老客户端记 `WARN "Client without Auth Plugin support; Please upgrade client"` 且仅允许 `mysql_native_password`（否则 `1251`）。
  3. **TLS 栈、`ClientAuth`、`REQUIRE SSL / X509 / SUBJECT / ISSUER / CIPHER / SAN` 与 `ALTER INSTANCE RELOAD TLS`（`server.rs` 3 个函数 + `tls.rs`）**：
     - 基于 `tokio-rustls` + `ring` 构建 `TLS 1.2 / 1.3` 服务器配置（**仅落在 `crates/server/`，不动 `crates/mysql-protocol`**）：
       - 支持 `security.tls-version`（`MinTLSVersion`；非法值记 `WARN "Invalid TLS version, using default instead"` `[tls-version]` 并回退 TLS 1.2）；
       - **客户证书校验策略 `ClientAuth`（Go `pkg/util/misc.go:497-539`）**：在加载 TLS 配置时快照读取 `@@global.require_secure_transport`（仅在 `ALTER INSTANCE RELOAD TLS` 或 auto-TLS 轮转时重算）：未配置 `--ssl-ca` 时，RST `OFF` 用 `NoClientCert`、RST `ON` 用 **`RequestClientCert`**；配置有效 `--ssl-ca` 时，RST `OFF` 用 `VerifyClientCertIfGiven`、RST `ON` 用 **`RequireAndVerifyClientCert`**；
       - **TLS 1.2 密码套件差异（见 §6 与 **D03.1-D3(b)**）**：Go `misc.go:542-551` 保留除 3DES 外的 AES-CBC/static-RSA 套件并记录 `INFO "Disabling weak cipherSuite"` / `INFO "Enabled ciphersuites"` `[cipherNames]`；`rustls` 原生仅支持 AEAD + ECDHE，不提供 AES-CBC/static-RSA（会影响 `Ssl_cipher`/`Ssl_cipher_list` 与老旧客户端协商，由 **D03.1-D3(b)** 裁定接受此安全差异）；
     - 实现 `UpdateTLSConfig` / `GetTLSConfig`（`arc-swap::ArcSwapOption<rustls::ServerConfig>` 无锁原子替换，服务 `ALTER INSTANCE RELOAD TLS`）与 `setSSLVariable`（`have_ssl`/`have_openssl`、`ssl_cert`/`ssl_key`/`ssl_ca`）；
     - `auto-tls` 行为：未配置 cert/key 且 `--auto-tls=false` 时每次启动按 `misc.go:475` 记 **`WARN "Automatic TLS Certificate creation is disabled"`**；启用时按 Go `misc.go:479-481` 在 **`<tmp-storage-path>/cert.pem` 与 `<tmp-storage-path>/key.pem`** 落盘生成 90 天证书（CN `TiDB_Server_Auto_Generated_Server_Certificate`；按 **D03.1-D3(a)** 沿用 `rcgen` ECDSA P-256 并**忽略 `security.rsa-key-size`**），在 `ControlRuntime` 上每 30 天轮转并记 `INFO "Rotating automatically created TLS Certificates"`（失败记 `WARN "TLS Certificate rotation failed"`）；
     - **`#480` 遗留 follow-up：`REQUIRE SSL / X509 / SUBJECT / ISSUER / CIPHER / SAN`**：
       - 在 `crates/server/src/tls.rs` 从 `rustls::ServerConnection` 提取 `peer_certificates()`（VerifiedChains DER）、协议版本与套件编号，填充 rank-0 **`tidb_base::TlsConnectionState`**，同步供 `tidb-sessionctx::statusvar` 经 Go `util::TLSCipher2String`（`pkg/util/misc.go:362-402`）输出真实的 `Ssl_cipher` 与 `Ssl_version`；
       - 扩展 `crates/privilege/src/cache.rs` `GlobalPrivRecord`（当前只有 `require_ssl` 和 `broken`）与 `poc-domain/src/privilege_loader.rs`，完整解析存储 `ssl_type`（`ANY`/`X509`/`SPECIFIED`）、`ssl_cipher`、`x509_issuer`、`x509_subject`、`san` 及解析后的 `SANs` map（`URI`/`DNS`/`IP`）；
       - 在 `tidb-privilege`（引入 `Cargo.lock` 已有的 `x509-parser`）实现 Go `privileges.go:759-899` 的 `check_ssl` + `x509_name_online`（提取证书 Issuer/Subject RDNs 并格式化为 `/C=.../O=.../CN=...`）+ `check_cert_san`，逐条输出精确 `INFO "ssl check failure..."` 诊断日志，失败返回 `1045`。
  4. **完整认证插件家族与 Lucky 的 2 项 `#538` follow-up 修复**：
     - **`mysql_native_password`**、**`caching_sha2_password`**（`#534`）与 **`tidb_sm3_password`**：`auth_sm3`（`conn.go:759-782`，`AuthMoreData [0x01, 0x04]`、`bytes.Trim("\x00")`、失败记 `ERROR "authSM3 packet {write,flush,read} failed"` `[conn] [error]`）与 Go `check_hashing_password`（`$A$...` SM3 crypt 校验）。**`caching_sha2_password` 与 `tidb_sm3_password` 非空密码通道由 **D03.1-D2(a)** 统一裁定**（推荐统一允许 TLS 或 Unix socket，拒绝明文 TCP `1045`）；
     - **`tidb_auth_token`（严格对齐 `jwx v2.0.21` 与本地文件加载）**：**仅从本地文件路径 `security.auth-token-jwks` 读取 JWKS**（`tidb_auth_token.go:43-49,60-80`；启动失败记 `server.go:380` `ERROR "Fail to load JWKS from the path"` `[jwks]`，刷新间隔解析失败记 `server.go:374` `ERROR "Fail to parse security.auth-token-refresh-interval. Use default value"`，周期重载失败记 `ERROR "Fail to load JWKS"` `[path] [interval]`；**无 HTTP/HTTPS 拉取**），由 **`ControlRuntime`** 定时刷新并在验签失败时触发 `checkSigWithRetry(tokenString, 1)` 本地重读重试；JWS 验签按 `jwx v2.0.21` `WithKeySet` 语义依 JWT header `kid` 与 `alg` 匹配密钥并采用 `Cargo.lock` 已有的 **`ring`（`0.17.14`）+ `base64` + `serde_json`** 完整支持 **`RS256/384/512`、`PS256/384/512`、`ES256/384`、`EdDSA`（`OKP`/Ed25519）与 `HS256/384/512`（`oct` 对称密钥）**，并校验 `sub`/`email`/`iat`/`exp`/`iss` claims；**`ring` 不支持 `ES512`（P-521）**，对此 fail-closed 拒签，该取舍由 **D03.1-D2(c)** 确认；`check_auth_plugin` 按 Go `conn.go:943-945` 将客户端侧插件切为 `mysql_clear_password`；
     - **`auth_socket`**：Unix domain socket 上基于 `SO_PEERCRED` 读取 `socket_cred_uid` 解析 OS 用户名比对（非 Unix socket 时 `check_auth_plugin` `conn.go:901-903` 优先拒绝为 `1045`，同时在 `open_session_and_do_auth` 保留 `conn.go:839-841` 的 **`1698` `ErrAccessDeniedNoPassword`** 防御分支以逐行对齐 Go）；
     - **`tidb_session_token` & LDAP**：`tidb_session_token` 按 **D03.1-D4** 处置（2026-12-01 经 `#609 Q2 / #612` 修订前移至 [TiProxy 影子读实施简报](../tiproxy-shadow-reads/brief.md)，并经 2026-12-03 负责人批示对齐上游 `release-8.5` PR `73253` / `72996`，详见 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md) 与 `R46` / `#678`：当配置 `session-token-signing-cert` 时在 `tidb-privilege` 开放仅公钥验签，支持 RSA / Ed25519 / 全曲线固定 `SHA-256` ECDSA [`P-256`/`P-384`/`P-521`] 与 `hostname` 账号绑定，无条件拒绝旧版未哈希原始 JSON ECDSA 令牌；未配置签名证书时维持 fail-closed `1045`）；`authentication_ldap_simple` / `authentication_ldap_sasl` 按 **D03.1-D2(b)** 处置；
     - **处理 Lucky 的 `#538` 2 项 follow-up**：
       1. `Account_locked = 'Y'` 返回 `3118` 前，先绑定 `let msg = format!("Access denied for authUser '{auth_user}'@'{auth_host}'. Account is locked.");` 再调用 `tidb_base::log_info!(&msg);`（符合 Rule B，且修正旧版 `mysql-protocol` 使用 `resp.user/host` 的问题，严格使用匹配到的 `auth_user`/`auth_host`）；
       2. `PasswordExpireStatus::InvalidConfig` 保持 `D04.1 §6.2 #8` 已核准（2026-11-28）的 fail-closed **`1045`**（不再修改该已决错误码），仅将检查时机从 `authenticate_user_record_at` 提前过滤调至密码校验与 `Account_locked`（`3118`）之后。
     - **失败登录锁定政策（`User_attributes` `Password_locking`）**：按 **D03.1-D1** 处置。
  5. **`use_db`、`init_connect` 与握手 OK 收尾（`conn.rs`）**：`open_session_and_do_auth` 按序执行鉴权、`set_port`、`set_compression_level`、`use_db`（`conn.go:850`，未授权报 `1044`）、`set_session_manager`；`handshake()` 在其返回后立即执行 `init_connect`（`conn.go:333`，拥有 `CONNECTION_ADMIN` 跳过；否则调用 `ctx.parse` 逐条执行并排空每条结果集；出错记 `WARN "init_connect failed"`，写 **`1184`** `ErrNewAbortingConnection` 并断开）；全部通过后方发送并刷新握手 OK 包并清零 `sequence = 0`（注意：`max_user_connections` 检查与 `registerConn` 均在此 OK 包发出之后执行，见 §2.6 第 3 项）。

---

### 2.3 Part 2c — 连接循环、`COM_*` 全命令分派、多语句、`COM_CHANGE_USER`、`COM_FIELD_LIST` 与字符集解码

- **目标函数集**：新增 **30** 个 Go 函数 → 累计 **153/301**。
- **核心模块设计**：
  1. **`clientConn::Run` 与 `clientConn::dispatch`（`conn.rs` 23 个函数）**：
     - 完整连接主循环与 status CAS 机（`Dispatching <=> Reading`，检查 `in_shutdown_mode && !in_txn` 在空闲排空和关停切换窗口安全退出）；
     - **Idle 超时闭环（修复 `D05.4` §6.5 第 14 项差距）**：每轮读取命令前调用 `get_wait_timeout()`——处于事务中且 `tidb_idle_transaction_timeout > 0` 时取之，否则取 `wait_timeout`（默认 `28800s`；当 `wait_timeout == 0` 时清除读超时 deadline 为无限等待，对齐 `packetio.go:210`），超时时区分 `WaitShutdown` 与正常空闲，输出 Go 精确 INFO 日志后关闭连接；
     - 接入 `tidb_runtime::Admission`（`token-limit`，阻塞等待并在 `metrics` 记录微秒级 `get_token_duration_seconds` 与 `tidb_server_tokens`）；
     - 命令执行全程使用 **`tidb_base::panic_guard::catch_unwind_future`** 包裹（对应 Go `Run` `defer recover()`，严禁使用裸 `catch_unwind` 或 `futures::FutureExt::catch_unwind`），panic 时记 ERROR `"connection running loop panic"`（`lastSQL`、`err`、`stack`）、发 `1105`、`panicked("session")`、关闭连接；
     - 严格对齐 `dispatch` 退出处理：`Err(EOF)` 计 `DisconnectNormal`、`ErrResultUndetermined` 记 WARN 并计 `DisconnectErrorUndetermined` 退出、`ErrCritical` 计 `CriticalErrorCounter` 并 `FATAL` 停机、`3572` 仅打 `DEBUG "Expected error for FOR UPDATE NOWAIT"` 跳过错误日志、其余错误输出 9 字段 `INFO "command dispatched failed"`（遵循 `err_str_for_log`：仅对 `1062`/`1064`/`1146` 省略堆栈且 `redact != OFF` 时脱敏 `1064`；注意 `add_metrics` 在 `Query == LastExecuteDDL` 时按 Go 跳过统计）；每次派发后清空 chunk alloc、重设 `sequence = 0`、`compressed_sequence = 0` 与 `SqlKiller::reset()`（`R4`）。
  2. **非 UTF-8 输入解码与结果转码（`#187` 收口）**：
     - 派发命令前/执行后刷新 `InputDecoder`（按 `@@character_set_client` 将 `COM_QUERY`/`COM_STMT_PREPARE` 等传入字节流转码为 UTF-8，支持 `gbk`/`latin1`/`binary` 等，直接解开 `#187` 依赖连接层解码的障碍）；
     - 发送每条命令结果与 `COM_FIELD_LIST` 元数据时刷新 `ResultEncoder`（按 `@@character_set_results` 编码，含 `NULL` 和 `binary` 语义）。
  3. **只读节点适用 `COM_*` 命令全覆盖**：
     - `COM_QUIT (0x01)`：返回 `EOF`，静默正常关闭；
     - `COM_INIT_DB (0x02)`：`use_db` 执行 `use `<db>``（包反引号、经过 `D04.1` `DBIsVisible` `1044` 校验与 `// TODO(audit-plugin #448)` 审计钩子），成功后更新 `cc.dbname`（`conn_db`）并发 OK；
     - `COM_QUERY (0x03)`：按 Go 剥离末尾单字节 `\0`（上游 `#1989`），调用 `parse`：
       - `len(stmts) == 0`（如纯注释/空串）直接返回 `write_ok`；
       - `len(stmts) > 1` 时实现 **多语句控制**：若客户端未协商 `CLIENT_MULTI_STATEMENTS`，依 `tidb_multi_statement_mode` 决定：`OFF` 报错 **`8130` (`ErrMultiStatementDisabled`)**（`"client has multi-statement capability disabled. Run SET GLOBAL tidb_multi_statement_mode='ON' after you understand the security risk"`，`conn.go:1774-1784`），`WARN` 追加同条 `8130` warning 至 `parserWarns` 后执行，`ON` 静默执行；开启 `InMultiStmts`、记录 `tidb_server_multi_query_num` 直方图、迭代 `Vec<QueryStmt>` 且除末尾一条（`idx + 1 == stmts.len()`）外全部结果包设置 `SERVER_MORE_RESULTS_EXISTS` 标志，任意一条失败立即中止后续语句；
       - 写路径查询（`INSERT`/`UPDATE`/`DELETE`/`REPLACE`/`LOAD DATA`/`CREATE`/`DROP`/`ALTER`/`LOAD STATS`/`PLAN REPLAYER`）仍经由接入的 `Session`（PoC 或 `tidb-session`）按既定只读错误码（非事务 `1290`/`1836`/`1235`，事务内 `1792`）拒绝，**绝不进入写路径分支 `handleFileTransInConn` / `prefetchPointPlanKeys`**。
     - `COM_FIELD_LIST (0x04)`：解析 `"table\x00..."`，调用 `QueryCtx::field_list(table)`（底层 `Session::field_list` 检查 `AllPrivMask` 缺失报 `1142`），用 `Info::dump_with_default` 输出每个列定义加 EOF 包。**Part 2c 含跨 crate 接线**：同步扩展 `tidb_executor::glue::ResultField`（`crates/executor/src/glue.rs`）携带可选 `default_value_bytes`，并在 `tidb-session`（`crates/session/src/session.rs`）与共存期 `poc-session` 适配器中实现 `Session::field_list`（Go `pkg/session/session.go:440-469`），彻底消除 Part 1 §4.3 已知差异；
     - `COM_REFRESH (0x07)`：`conn.go:1423` 不做长度检查直接索引 `data[0]`（空 payload 经 `Run` panic 守卫恢复为 `1105` 并断开）；`sub_command == 0x01` 执行 `handle_query("FLUSH PRIVILEGES")`，在只读节点上触发**本地只读权限快照重载**（不向集群写入任何系统表），全部子命令在 `handle_query` 未报错时末尾调 `write_ok`（`conn.go:2726-2734`）；
     - `COM_SHUTDOWN (0x08)`：直接调用 `handle_query("SHUTDOWN")`，未报错再调 `write_ok`（在只读节点上的具体行为受 **D03.1-D6** 裁定：推荐校验 `ShutdownPriv` 后触发当前只读节点的本地优雅停机，匹配 Go `executeShutdown`；或拒为 `1290`/不支持）；
     - `COM_STATISTICS (0x09)`：`write_stats` 输出 Go 精确字符串 `"Uptime: %d  Threads: 0  Questions: ..."`；
     - `COM_PING (0x0e)`：`server.health` 为 `true` 返回 `OK`，处于停机摘除期返回 `1053`（`ErrServerShutdown`）；
     - `COM_CHANGE_USER (0x11)`：严格按 Go `conn.go:2592-2670` 解析 `newUser`、`1` 字节 `passLen`、`pass`、`newDBName`，**跳过 `2` 字节 `charset`（不改写 `cc.collation`）**，取可选 `pluginName`；在关闭 `oldCtx` 前先调用 `open_session()`（注意：**当前连接仍在线计数内，照 Go `conn.go:2624` 会再触发 `check_connection_count()` `1040` 检查**），仅当 `pluginName != ""` 时调用 `check_auth_plugin`，传入 `ZstdLevel = 0`（`SetCompressionLevel(0)`）执行 `open_session_and_do_auth`；**任何步骤失败完整回滚并关闭新 context、还原旧用户/`dbname`/`auth_plugin`/旧 context**；成功则关旧会话、迁移资源组连接计数、`conn_db` 更新为新库、调用 `handle_common_connection_reset`（含 `// TODO(audit-plugin #448)`）并发 OK（**不重复计入 `max_user_connections`**）；
     - `COM_RESET_CONNECTION (0x1f)`：关闭旧会话、开新会话并执行 `auth_without_verification` 继承原 `UserIdentity`、若 `cc.dbname`（握手或最近 `COM_INIT_DB` 确定的库）非空则恢复之、`handle_common_connection_reset` 并发 OK（完整继承 `#550` `conn_db` 语义）；
     - `COM_SET_OPTION (0x1b)`：按 Go `conn_stmt.go:637-658` 动态置位/清除 `ClientMultiStatements` 并返回 EOF 包（无效参数报 `ErrMalformPacket`）；
  4. **服务器状态变量与指标接线（`stat.rs` 2 个 + `metrics.rs` 3 个，对应 Go `metrics/metrics.go`）**：
     - `stat.rs` 移植 `Server::get_scope`（直接返回 `DefaultStatusVarScopeFlag`，即 **`ScopeGlobal | ScopeSession`**，`stat.go:41-43`）与 `Server::stats`：因为 Go `statusvar.go:85` (`GetStatusVars`) 读自 `statistics.GetScope(name)` 而忽略 `defaultStatus` 表的声明，所以 **`Ssl_server_not_before`、`Ssl_server_not_after`（`"Jan _2 15:04:05 2006 MST"`）与 `Uptime`（`ServerInfo.start_timestamp`）三者在 Go 中均具 `Global | Session` 作用域**（`SHOW SESSION STATUS LIKE 'Uptime'` 正常返回一行）；
     - `metrics.rs` 补齐命令转字符串与启动预注册，接线 `tidb-metrics`。

---

### 2.4 Part 2d — 预处理语句 `COM_STMT_*`、Long Data 与游标 `COM_STMT_FETCH`

- **目标函数集**：新增 **47** 个 Go 函数（`conn_stmt.go` 14、`conn.go` 1、`parse.go` 1、`resultset.go` 1、`cursor.go` 11、`driver_tidb.go` 19）→ 累计 **200/301**。
- **核心模块设计**：
  1. **预处理生命周期（`COM_STMT_PREPARE 0x16`、`EXECUTE 0x17`、`CLOSE 0x19`、`RESET 0x1a`）**：
     - `COM_STMT_PREPARE`：剥离末尾 `\0`、`QueryCtx::prepare` 分配 `stmt_id`（新栈用 `SessionVars::get_next_prepared_stmt_id()`）、写 OK 头包（`stmt_id`, `num_columns`, `num_params`, `0`, `warning_count=0`）、参数元数据包（`TypeBlob` 占位）+ 老客户端 EOF、结果列定义包（复用连接上次的 `cc.rs_encoder`，首条之前用默认编码器）+ 老客户端 EOF；
     - `COM_STMT_EXECUTE`：解析 `stmt_id`、`flag`（`CursorTypeReadOnly = 1`，**拒绝 `CursorTypeForUpdate = 2` 与 `CursorTypeScrollable = 4`**，返回 Go 原生文本错误）、`iteration_count`、`null_bitmap`、`new-params-bound-flag`（为 1 时保存 `param_types` 供后续复用）、`parse_binary_params`（已移植）+ `ExecBinaryParam`、执行并在末尾始终调用 `stmt.reset()` 清理本次 long data 绑定；
     - **严守 `R19` / `R20`**：绝不将第一次 `EXECUTE` 的 `ColumnInfos` 缓存回 `PlanCacheStmt`，`TiDBStatement::execute` 每次按本次执行结果生成真实 `columns`；
     - `COM_STMT_CLOSE`：安全忽略长度 `< 4` 包、关闭语句并清理关联 `RowContainer`/游标 tracker、调用 `// TODO(audit-plugin #448): PrepareStmtIDCtxKey Completed`；
     - `COM_STMT_RESET`：清理所有已绑定的 long data 及打开的游标/row container，返回 OK（清理出错按 Go 记 ERROR 日志并仍返 OK）。
  2. **`COM_STMT_SEND_LONG_DATA (0x18)`**：
     - 参数边界检查（`param_id >= bound_params.len()` → `ErrWrongArguments("stmt_send_longdata")`）；
     - 空 chunk（`data.is_empty()`）释放该参数先前的缓存并扣减 `MemTracker`，置为 `Some(Vec::new())` 以区别未传参；
     - 单参数总字节超过 `vars.MaxAllowedPacket` 时置 `bound_params_too_large = true` 并停止追加；若启用 `tidb_mem_quota_query` 且 `consumed + chunk_size >= quota` 则置 `bound_params_mem_quota_exceeded = true` 并静默拒收（**不在 `SEND_LONG_DATA` 报错**，遵循 MySQL 协议而在后续 `EXECUTE` `check_long_data_size()` 时返回 `1153` 或 `8175 [conn=<id>]`）；正常追加均精确记入 `SessionVars.MemTracker`。
  3. **服务端游标与 `COM_STMT_FETCH (0x1c)`**：
     - 实现 `internal/resultset/cursor.go` 全部 11 个方法与 `conn.go::write_chunks_with_fetch_size`、`conn_stmt.go::{execute_with_cursor, execute_with_lazy_cursor, write_execute_result_with_cursor, handle_stmt_fetch}`、`parse::stmt_fetch_cmd`（`fetchSize` 上限钳制到 `maxFetchSize = 1024`）；
     - **Eager 游标**：若 `EnableLazyCursorFetch` 关闭或 `rs.try_detach()` 返回 `false`，将全量行读入跨命令存活的 `RowContainer`（`MemTracker` / `DiskTracker` 挂在 `vars.MemTracker` / `vars.DiskTracker` 下，标签 `memory::LabelForCursorFetch`；开 `tidb_enable_tmp_storage_on_oom` 时挂载 `DefCursorFetchSpillPriority`），封装为 `RowContainerCursor` 并在 `EXECUTE` 结束时关闭 `rs`（Go v8.5.8 中 `executeWithCursor` 返回 `lazy = false` 触发 `defer rs.Close()`，且 `tidbCursorResultSet` 内嵌 `ResultSet` 接口、不实现 `FetchNotifier`，因此 `OnFetchReturned` 在游标路径上为空操作）；
     - **Lazy 游标**：当 `EnableLazyCursorFetch` 开启且执行器支持 `TryDetach()`（后续随 `D12.12` 游标算子逐步解锁，`ResultSet::try_detach` 接口保持就绪）时零物化切换为 `LazyCursorResultSet`；
     - **流控标志**：打开游标后，`EXECUTE` 仅返回列定义与带 `SERVER_STATUS_CURSOR_EXISTS`（`0x40`）的 EOF；每次 `COM_STMT_FETCH` 发送至多 `fetch_size` 行，未耗尽保持 `CURSOR_EXISTS`，耗尽时清除 `CURSOR_EXISTS` 并置 `SERVER_STATUS_LAST_ROW_SEND`（`0x80`），同时自动调用 `stmt.reset()` 释放游标与内存/磁盘 tracker。

---

### 2.5 Part 2e — 协议压缩（zlib 与 zstd）

- **目标函数集**：新增 **12** 个 Go 函数（`internal/packetio.go` 9 个、`conn.go` `compressionStats.*` + `init` 3 个）→ 累计 **212/301**。
- **核心设计**：
  1. **能力协商与依赖决策（已决 `D03.1-D5 = (a)`，`zhigang-du` 2026-11-29）**：批准在 Part 2e 引入官方 `zstd` 依赖（并将 `flate2` / `zlib-ng` 与 `zstd` 配合 CPU 加速后端，C FFI 隔离在独立小适配器模块内），同时开启 `ClientCompress`（zlib 级别 6）与 `ClientZstdCompressionAlgorithm`（zstd 级别取自客户端 `HandshakeResponse` 尾字节，默认 3），且同时带双位时按 `conn.go:365-372` 优先 zlib。握手最终 OK 包仍以**非压缩**发出，从下一条命令起切换压缩流。
  2. **7 字节压缩包头协议**：
     - `[0..3]` `compressedLength`（小端 24 位）、`[3]` `compressedSequence`、`[4..7]` `uncompressedLength`（小端 24 位）；
     - 写入缓冲按 `maxCompressedSize = 1 MiB` 分片并在超出时触发内部 `Flush()`；载荷 `<= minCompressLength (50)` 时不压缩，`uncompressedLength = 0` 且直接发送原文；`> 50` 字节时使用 zlib-6 或 zstd-N 压缩并写实际 `uncompressedLength`。
  3. **双序号同步与兼容规则**：
     - 每次 `PacketIO::flush()` 同步 `sequence = compressed_sequence`；每次 `dispatch()` 结束清零 `sequence = 0` 和 `compressed_sequence = 0`；
     - **MariaDB Connector/J 2.x 兼容**：压缩开启时，若内层 4 字节 MySQL 包头 `sequence` 不匹配，记日志后继续（不返回 `ErrInvalidSequence`），而外层 7 字节 `compressedSequence` 严格校验报错（`packetio.go:162-171, 466-469`）。
  4. **状态变量（`ScopeSession`）**：实现 `compressionStats` 并在 `SHOW [SESSION] STATUS` 中注册 `Compression`（`ON`/`OFF`）、`Compression_algorithm`（`""`/`"zlib"`/`"zstd"`）与 `Compression_level`（`0`/`6`/zstd 级别），**作用域严格为 `ScopeSession`（`conn.go:2847`，不暴露全局作用域）**。

---

### 2.6 Part 2f — `Server` 生命周期、监听策略、连接限流、PROXY 协议、停机与 `SessionManager` 钩子

- **目标函数集**：新增 **42** 个 Go 函数（`server.go` 38 个 + `user_connections.go` 4 个）→ 累计 **`254/301`**（基线 `A(53) + 2a(43，含 1 个 killQuery 标注修复) + 2b..2f(158) = 254`，即 `A(53) + C(201) == 254`）。
- **核心模块设计**：
  1. **网络与 Unix Socket 监听（`init_tidb_listener`, `start_network_listener`, `cleanup_stale_socket`）**：
     - 支持 `--host`/`--port` TCP（默认 dual-stack，仅当启用 `enable-tcp4-only` 时使用 `tcp4` 监听）及 `--socket` Unix Domain Socket；
     - `cleanup_stale_socket`：存在非 socket 文件或可 `dial` 通的活跃 socket 一律拒绝启动；仅清理无法连接的残留 `.sock` 文件；
     - 在 Unix socket 上获取 `SO_PEERCRED` `uid` 供 `auth_socket` 插件使用；TCP socket 应用 `performance.tcp-keep-alive`（经 `socket2` 设置内核 keepalive）与 `performance.tcp-no-delay`；
     - 成功监听时精确打印 `#473` 对应的启动日志：无代理时记 `INFO "server is running MySQL protocol"` `[addr=...]` / `[socket=...]`；开启 PROXY protocol 时 TCP 记 `[host=<s.cfg.Host>]`（`server.go:350`），Unix socket 记 `[socket=...]`（`server.go:353`）。
  2. **PROXY Protocol v1/v2 支持**：当 `proxy-protocol.networks` 非空（支持 CIDR/逗号分隔列表或 `*`），包装监听器按 `proxy-protocol.header-timeout`（默认 5s）读取 HAProxy v1/v2 头并验证来源 IP 是否在授权网段；头解析出错时按 Go `server.go:508-511` 记 `ERROR "PROXY protocol failed"` 并继续 accept（不崩主循环）；更新连接真实 `peer_host` / `peer_port`；支持 `proxy-protocol.fallbackable` 开关与直连回退。
  3. **实例级与用户级连接数限制（严格对齐 Go 位置与线协议表现）**：
     - `check_connection_count`（`1040` `ErrConCount`）：在 `open_session`（`conn.go:813`）内检查 `instance.max_connections > 0`，覆盖 **3 个触发点**：① `write_initial_handshake`（`conn.go:487`；由 `server.onConn` `server.go:703-708` 写单条 `1040` ERR）、② `check_auth_plugin` / `open_session_and_do_auth` 握手二次建连（`conn.go:822,866`；照 Go 原样在 `handshake()` `conn.go:323-328` 写首条并在 `onConn` `server.go:703-708` 再试写，失败记 `WARN "error in writing errConCount"`）、③ `COM_CHANGE_USER` 切换期（`conn.go:2624`，此时原连接仍在计数内）。触发 `1040` 时输出 Go `ERROR "too many connections" ["max connections"] [error]` 且不增加 `tidb_server_handshake_error_total`。
     - `user_connections.go`（`max_user_connections` 超限）：**严格位于 `conn.handshake()` 已刷出握手 OK 包之后、`s.registerConn(conn)` 之前**（`server.go:726-736`）。**同步扩展 `tidb-privilege`（`UserRecord::max_user_connections` 与 `GetUserResources`、`poc-domain/src/privilege_loader.rs` 读取 `mysql.user.max_user_connections`）并更新 `specs/D04.1-privilege/spec.md:408`**；严格对齐 Go 语义（`user_connections.go:39-86`）：计数 map 键为 **`user.String()`（`<login_user>@<client_host>`，而非匹配后的 `auth_user@auth_host`）**，**某个键的首条连接永远放行**（`!ok` 时先写入 `connections = 1`），后续超限时照 Go `server.go:727-731` 记 `WARN "failed to increase the count of connections"` `[conn] [error] ["remote addr"]` 并直接返回由 `defer conn.Close()` 断开连接（**不在 OK 之后向线协议写 `1203` ERR 包**）；`countedUser` 在连接退出时幂等扣减；`COM_CHANGE_USER` 按 Go 注释不触发重复增减。
  4. **服务器启动、指标上报、停机序与 PD 失联防线**：
     - `NewServer` 初始化能力位、调用 `set_system_time_zone_variable` / `set_txn_scope` / TLS 加载与 30 天轮转；`Server::Run` 上报 `tidb_server_event_total{type="server-start"}`、`report_config`（`tidb_config_status{type="token-limit"|"max_connections"}`），随后在调用 `init_tidb_listener()` 绑定 MySQL 监听端口前，若 `performance.force-init-stats = true` 且已注入 `DomainHooks`，等待 `DomainHooks::wait_init_stats_done()` 完成（对齐 Go `pkg/server/server.go:449-455` `<-dom.StatsHandle().InitStatsDone`，同时响应 `listener_cancel` 避免停机卡死），再监听端口、启动 accept 循环并设置 `health = true`；
     - 检查 `ServerSessionManager::is_lost_connection_to_pd()` 拒接新连接并打 Go WARN `"reject connection due to lost connection to PD"`；
     - **优雅停机严格继承 `#571`/`#572` 顺序（正式取代 `D00.3` §4.2 旧版过渡顺序说明）**：收到退出信号 → `start_shutdown()`（置 `health = false`，`/status` 立即返 500，打 `INFO "setting tidb-server to report unhealthy (shutting-down)"`，若配置 `graceful-wait-before-shutdown > 0` 则输出 `"waiting for stray connections before starting shutdown process"` `[waitTime=...]` 并等待）→ 停 `/status` 与 gRPC → `close_listener()` 立即关闭 TCP/Unix listener 并停 JWKS 等后台任务、发 `tidb_server_event_total{type="server-stop"}` → `DrainClients(15s)`（只等活跃命令或处于事务中的连接，精确对比 `in_txn`）→ 无条件 `KillAllConnections()` 等待 `1s` → 停看门狗 → `Domain/SchemaSync/PrivilegeSync/SysVarSync` 退出释放 etcd 租约 → 关 `ControlRuntime` → 刷日志；
     - **Part 2f `tidb-server-bin` 过渡同步**：同步在 `crates/server-bin/src/status.rs` 接入共享 `health: Arc<AtomicBool>`（`health == false` 时 `GET /status` 立即返回 `500`），并在 `crates/server-bin/src/main.rs` 接入 `graceful-wait-before-shutdown` 等待及精确 INFO 日志，以及在预绑定 TCP/Unix MySQL 监听端口前按 `performance.force-init-stats` 等待 `ported_domain().stats_handle().wait_init_stats_done()`（同时在 `PocDomainHooks::wait_init_stats_done()` 委托同一句柄），确保监听就绪前初始统计信息已加载完成且信号处理、看门狗、`/status` 与 `ControlRuntime` 与此序列 100% 一致。
  5. **完整 `SessionManager` 钩子与内部会话管理**：
     - 补齐 `crates/sessionctx/src/session_mgr.rs` 与 `crates/server/src/session_mgr.rs`：`get_user_process_list`（联合系统后台进程）、`show_txn_list`（`INFORMATION_SCHEMA.TIDB_TRX` 数据源）、`update_process_cpu_time`、`get_con_attrs`（`INFORMATION_SCHEMA.SESSION_CONNECT_ATTRS`）、`store/contains/delete_internal_session` 与 `get_internal_session_start_ts_list`（维护 `tidb_server_internal_sessions` 指标并支撑 GC safepoint）、`check_old_running_txn`（为 `D06.5` `mdlCheckLoop` 迭代所有新会话调用 `tidb_session::remove_lock_ddl_jobs`）、`kill_non_flashback_cluster_conn`（兼容保留接口，只读节点遇到非 DDL 会话逐一 `Kill`）、`kill_sys_processes`。

---

### 2.7 Part 2g — PoC 协议路径灰度切换与 `crates/mysql-protocol` 退役

为保持全阶段不回退、且不违反 `CLAUDE.md` 规则 11（禁止引入无生产调用者的死代码），切换按以下严格 4 步执行：

1. **步骤 1（Part 2a–2c 阶段：`PocSessionCtx` 接入 + 双引擎运行开关就绪，PoC 冻结）**：
   - 在 `crates/server-bin` 引入配置/CLI 标志 `--protocol-engine=poc|server`（测试和灰度阶段使用，**默认先 `poc`，直至 2a–2f 全覆盖后切默认 `server`**）。
   - `poc-session` 实现内嵌 `TiDBContext`（`driver_tidb.rs`）的 `PocSessionCtx`（`IDriver`/`QueryCtx`/`PreparedStatement`），将新栈可执行查询与预处理直接委托给 `TiDBContext`；**Parts 2a–2f 全部新增协议特性仅实现于 `crates/server/`（`tidb-server`），`crates/mysql-protocol` 保持冻结**。
   - **CI 在 `--protocol-engine=poc` 与 `--protocol-engine=server` 双模式下同步执行协议集成测试**，确保增量过程零回归、零死代码（Rule 11）。
2. **步骤 2（Part 2d–2f 完成：全部集成测试与混合集群基线移至 `tidb-server`）**：
   - 将 `crates/mysql-protocol/tests/*`（包括 `panic_recover.rs`、`handshake_log_parity.rs`、`kill_protocol.rs`、`kill_log_golden.rs`、`tls.rs`、`integration.rs`）与 `crates/poc/session/tests/{privilege_auth,cluster,schema_sync}.rs` 迁为针对 `tidb-server` 公共 API 的测试；
   - 确认 weekly integrationtest / playground / sysbench / tpch 与 Go v8.5.8 对拍在 `--protocol-engine=server` 下全面通过（与 `poc` 零退化且解开 `#473`/`#215`/`#187`/流式结果集/空闲超时）。
3. **步骤 3（单次独立 PR 切换默认并下线 `--protocol-engine=poc`）**：
   - `crates/server-bin/src/main.rs`、`crates/server-bin/tests/` 直接切换为 `tidb_server::{Server, ServerConfig}` 与 `poc_session` 的 `IDriver` 实现，移除 `tidb-mysql-protocol` 在 `tidb-server-bin` 与 `poc-session` 中的一切 `use`（同步删掉 §1.3 所列 4 处 `// glue:`）。
4. **步骤 4（同 PR 或紧随 PR 整体删除 `crates/mysql-protocol` 并收口 tracker）**：
   - 清理全部 **5 个 legacy crates** 中对 `tidb-mysql-protocol` 的依赖与类型/常量引用（迁至 `tidb_base` / `tidb_types` / `tidb_server` 或内部最小类型）：
     - `tidb-server-bin`（`crates/server-bin/Cargo.toml`）；
     - `poc-session`（4 处 `// glue:` 及 `{AccountAuth, ColumnDef, ColumnType, ConnectionInfo, Credential, OkInfo, Param, PreparedInfo, RawParams, Response, ResultSet, SessionFactory, SessionHandler, SqlError, Value, constants::*}`）；
     - `poc-domain`（`crates/poc/domain/{Cargo.toml,src/lib.rs,src/sync.rs}` 的 `SqlError`、`Value`）；
     - `poc-executor`（`crates/poc/executor/{Cargo.toml,src/{agg,compare,convert,lib}.rs}` 主动使用的 `{SqlError, Value, DateTime, Duration}`）；
     - `tidb-sql`（`crates/sql/{Cargo.toml,src/{ir,plan,ranges,types}.rs,tests/plan.rs}` 主动使用的 `{ColumnDef, ColumnType, SqlError, Value}`）。
   - 删除整个 `crates/mysql-protocol/` 目录；
   - 从根 `Cargo.toml` `members` / `[workspace.dependencies]` 与 `layers.toml` `[legacy]` 表中删除 `tidb-mysql-protocol`；
   - 同步向 `tidb-rs-tracker` 提交 §1.2 所列 **47 项闭集外函数**的 `func_blocks.tsv` 重划与豁免登记（6 `D03.2` + 34 `X` + 5 豁免 + 1 `D12.12` [`EncodeSessionStates`] + 1 `tiproxy-shadow-reads` [`DecodeSessionStates`]），确认 `scripts/check_layers.py`、全套 CI 脚本与 `converge.py --block D03.1` 达到 **100%（`254/254`）通过**。

---

## 3. 外部契约

### 3.1 能力位掩码（Capability Flags）

`defaultCapability`（`pkg/server/server.go:110-115`）按位组合如下，未经能力协商的特性保持关闭：

| 常量（`tidb_base::mysql`） | 数值 | 状态与说明 |
|---|--:|---|
| `ClientLongPassword \| ClientFoundRows \| ClientLongFlag \| ClientConnectWithDB \| ClientProtocol41 \| ClientInteractive \| ClientTransactions \| ClientSecureConnection \| ClientMultiStatements \| ClientMultiResults \| ClientPluginAuth \| ClientConnectAtts \| ClientDeprecateEOF` | — | **默认开启**（基础握手、认证插件、多语句、连接属性、DeprecateEOF） |
| `ClientLocalFiles` (`0x0080`) | 128 | 保留在 `defaultCapability` 中以对齐握手位图，但只读节点将在 SQL 执行层拒绝 `LOAD DATA LOCAL`（见 §3.4） |
| `ClientSSL` (`0x0800`) | 2048 | 仅当配置了证书或 `--auto-tls` 启用时动态置位 |
| `ClientCompress` (`0x0020`) / `ClientZstdCompressionAlgorithm` (`0x04000000`) | 32 / 67108864 | `ClientCompress` 从 **Part 2e** 起置位；`ClientZstdCompressionAlgorithm` 依 **D03.1-D5**（选 (a) 则 Part 2e 同步置位，选 (b) 则延后不置位） |
| **明确未置位**：`ClientHandleExpiredPasswords`、`ClientSessionTrack`、`ClientOptionalResultsetMetadata`、`ClientPSMultiResults` | — | 与 Go v8.5.8 完全一致（不宣告）；客户端即使强行附带 `ClientHandleExpiredPasswords` 仍因无沙盒模式收到 `1862` |

### 3.2 监听、健康检查、认证与连接生命周期规则

1. **监听、TLS 与代理**：支持 TCP（默认 dual-stack，仅启用 `enable-tcp4-only` 时走 `tcp4`）、Unix Socket（`socket`，默认清理死 `.sock`、拒绝存活 `.sock` 或普通文件，`PeerHost` 固定写入 `localhost` 即 `DefHostname`）、PROXY protocol v1/v2（`proxy-protocol.networks` / `header-timeout` / `fallbackable`）。默认 `tcp-keep-alive = true`、`tcp-no-delay = true`。TLS 栈在加载配置时按 `@@global.require_secure_transport` 决定 `ClientAuth`（无 CA：`NoClientCert` / `RequestClientCert`；有 CA：`VerifyClientCertIfGiven` / `RequireAndVerifyClientCert`，仅 `ALTER INSTANCE RELOAD TLS` 或 auto-TLS 轮转时刷新），`auto-tls` 证书持久化于 `<tmp-storage-path>/{cert,key}.pem`，且忽略 `security.rsa-key-size`（按 `D03.1-D3(a)` 用 ECDSA P-256）；`rustls` TLS 1.2 仅支持 AEAD + ECDHE 套件（见 §6 与 `D03.1-D3(b)`）。
2. **认证与建连严格次序（匹配 Go v8.5.8 `onConn -> handshake -> openSession`）**：
   - `writeInitialHandshake` 内调用 `openSession()` → `checkConnectionCount()`（**第一次 `1040`**）：超出 `instance.max-connections` 时由 `onConn`（`server.go:703-708`）写单条 **`1040`** ERR 包并断开（不计握手错误）；未超限则读默认插件后按 `conn.go:500-503` 关闭临时 session；
   - 握手包 `< 2` 字节或 `< 32` 字节 → 记 `WARN "got malformed handshake response"` `[packetData]` 并返 **`1105` `"malform packet error"`**（`ErrMalformPacket`，非 `1043`）；未设 `ClientProtocol41` → 记 `WARN "ClientProtocol41 flag is not set, please upgrade client"` 并返 **`1251`**；
   - 置位 `ClientSSL` 时仅在服务端 `tlsConfig != nil` 方升级 TLS；否则按 `conn.go:605-629` 明文继续并跳过 `RequireSecureTransport` 检查；未置位 `ClientSSL` 且非 Unix socket 且开启 **`@@global.require_secure_transport`** → **`3159`**；
   - `checkAuthPlugin` / `openSessionAndDoAuth` 内再次调用 `openSession()` → `checkConnectionCount()`（**第二次 `1040`**）：若超限，`handshake()`（`conn.go:323-328`）写首条 `1040` ERR 包且 `onConn`（`server.go:703-708`）再写第二条 `1040` ERR 包后断开；
   - `CLIENT_PLUGIN_AUTH` 下先查 `MatchIdentity`：找不到用户 → 记 `WARN "failed to check the user authplugin"` 并返 `1045`；找到则先按需发 `AuthSwitchRequest`（空密码且非 `auth_socket` 切回 `mysql_native_password`）；TCP 上遇 `auth_socket` 时 `checkAuthPlugin` 先返 `1045`（同时保留 `openSessionAndDoAuth` 的 `1698` 防御分支）；
   - 验证密码/凭证（含 `mysql.global_priv` TLS/X509/Issuer/Subject/Cipher/SAN 校验、**D03.1-D2(a)** 统一的 `caching_sha2_password`/`tidb_sm3_password` 非空口令通道边界，以及 `tidb_auth_token` 本地 JWKS / `ring` 验签）→ 失败返 `1045`；
   - 校验 `Account_locked = 'Y'` → 记 Rule-B 合规 `INFO "Access denied for authUser '<auth_user>'@'<auth_host>'. Account is locked."` 并返 **`3118 (HY000)`**；
   - 校验密码过期（`CheckPasswordExpired`）→ 过期返 **`1862 (HY000)`**，不可解析配置（`InvalidConfig`）按 `D04.1 §6.2 #8` 已核准口径返 **`1045`**；
   - `openSessionAndDoAuth` 执行握手默认 `use_db` → 未授权返 **`1044 (42000)`**，库不存在返 `1049`；
   - `handshake()` 执行 `init_connect`（`CONNECTION_ADMIN` 豁免；失败记 WARN 并写 **`1184 (08S01)`** 断连），通过后发送并刷新**握手 OK 包**；
   - 握手 OK 发出后：`server.onConn` 执行 `increaseUserConnectionsCount()`（以 `user.String()` 为键，首条放行；后续超限仅记 `WARN "failed to increase the count of connections"` 并直接关闭连接，**不另发 `1203` ERR 包**），通过后 `s.registerConn(conn)` 进入 `Run` 命令循环。
3. **健康检查与停机契约**：
   - 正常运行期 `/status` 返回 HTTP `200`，`COM_PING` 返回 `OK`；
   - 收到停机信号立即置 `health = false`（`/status` 立即返回 `500`，`COM_PING` 返回 `1053` `Server shutdown in progress`），等待 `graceful-wait-before-shutdown` 后关闭 HTTP/RPC 与 MySQL 监听端口，并按 `#571`/`#572` 5 步有序排空、强杀、释放租约与退出。

### 3.3 压缩包格式与错误码/状态变量/配置清单

- **压缩协议**：7 字节头（3B `compressedLen` + 1B `compressedSeq` + 3B `uncompressedLen`），`minCompressLength = 50`，`maxCompressedSize = 1 MiB`；`zlib` 级别 6 优先于 `zstd`（zstd 受 `D03.1-D5` 支配）。
- **关键错误码**：`1040`（`Too many connections`，两次建连及 `COM_CHANGE_USER` 检查）、`1044`（库拒止）、`1045`（认证失败 / `InvalidConfig` fail-closed / 非 `auth_socket` 通道拒止）、`1049`（未知库；`USE`/`COM_INIT_DB` 失败后写入 `SHOW WARNINGS`/`SHOW ERRORS` 详见 [protocol-error-parity-spec.md](protocol-error-parity-spec.md)）、`1053`（停机）、`1105`（`"malform packet error"` 握手短包 / panic / 未知错误）、`1142`/`1143`（`COM_FIELD_LIST` 表/列权限）、`1153`（`Got a packet bigger than 'max_allowed_packet' bytes`）、`1184`（`Aborted connection ... init_connect`）、`1203`（`ErrTooManyUserConnections` 内部配额错误：仅在握手 OK 后记 WARN 并关连接，不另发线协议包）、`1235`（当前新栈不支持能力/桩错）、`1243`（未知或已关闭预处理 stmt handler，保留干净 `1243 (HY000)` 不包装为 `1105`，裁定 **`R47`** 见 [protocol-error-parity-spec.md](protocol-error-parity-spec.md)）、`1251`（缺 `ClientProtocol41` / 认证协议不支持）、`1290`/`1836`/`1792`（只读拒写）、`1317`（`KILL` 中断）、`1326`（`COM_STMT_FETCH` 游标未打开）、`1698`（`openSessionAndDoAuth` 保留的 TCP `auth_socket` 分支，实践中先被 `1045` 拦截）、`1862`（密码过期）、`3024`（`max_execution_time`）、`3118`（账户锁定）、`3159`（`require_secure_transport`）、`8052`（包序号不匹配）、`8115`（`ErrPrepareMulti`：`COM_STMT_PREPARE` 空/纯空白/纯注释/多语句报错且保留既有 warnings，详见 [protocol-error-parity-spec.md](protocol-error-parity-spec.md)）、`8130`（`ErrMultiStatementDisabled` 多语句模式 `OFF` 报错 / `WARN` 追加 warning）、`8175`/`8176`（语句/实例内存超限）。
- **状态变量（`SHOW STATUS`）**：`Compression`、`Compression_algorithm`、`Compression_level`（以上 3 项为 **`ScopeSession`**，`conn.go:2847`）；`Ssl_server_not_before`、`Ssl_server_not_after`、`Uptime`（以上 **3 项**在 Go `Server.GetScope` 均返回 `DefaultStatusVarScopeFlag` 即 **`ScopeGlobal | ScopeSession`**，且 `statusvar.go:85` 按 `GetScope` 读取，故 `SHOW SESSION STATUS LIKE 'Uptime'` 可查询）；连接级别 `Ssl_cipher`、`Ssl_version`、`Ssl_cipher_list`（由 rank-0 `tidb_base::TlsConnectionState` 经 `tidb-sessionctx::statusvar` 暴露）。
- **核心 CLI / 配置与全局变量**：`--host`、`--port`、`--socket`、`--auto-tls`（**D03.1-D3(a) 推荐默认 `false`**，启用时落盘至 `<tmp-storage-path>/{cert,key}.pem` 并忽略 `security.rsa-key-size`）、`--ssl-cert`、`--ssl-key`、`--ssl-ca`、`--token-limit`、`security.tls-version`（`MinTLSVersion`）、`security.auth-token-jwks`、`security.auth-token-refresh-interval`、`@@global.require_secure_transport`（系统变量）、`instance.max-connections`、`performance.force-init-stats`、`performance.max-user-connections`、`performance.tcp-keep-alive`、`performance.tcp-no-delay`、`graceful-wait-before-shutdown`、`enable-tcp4-only`、`proxy-protocol.*`、`enable-global-kill`、`enable-32bits-connection-id`。

---

## 4. 可观测性（Prometheus 指标、结构化日志与 `#448` 挂点）

### 4.1 Prometheus 指标对照（`pkg/metrics/server.go`）

| 指标名 | 类型与标签 | `tidb-metrics` 现状与 D03.1 补齐 |
|---|---|---|
| `tidb_server_packet_io_bytes` | Counter `{type="In"\|"Out"}` | 已有；Part 2a 迁至 `tidb-server::packetio`（`In` 仅payload，`Out` 含4B头） |
| `tidb_server_connections` | Gauge `{resource_group}` | 已有；Part 2f 接入 `new_conn` / `close_conn`（及 `COM_CHANGE_USER`） |
| `tidb_server_disconnection_total` | Counter `{result="ok"\|"error"\|"undetermined"}` | 已有；Part 2c 接入 `Run` 全部退出分支 |
| `tidb_server_query_total` | Counter `{type, result="OK"\|"Error", resource_group}` | 已有（启动预注册 13 种命名命令）；Part 2c 接入 `add_metrics`（含 `DDL` 跳过逻辑） |
| `tidb_server_handle_query_duration_seconds` | Histogram `{sql_type, db, resource_group}` | 已有；Part 2c 接入（`record_db_label` 扩展支持） |
| `tidb_server_execute_error_total` | Counter `{type, db, resource_group}` | 已有；Part 2c 补齐常用 `terror.Class:Code` 标签映射 |
| `tidb_server_panic_total` | Counter `{type="session"}` | 已有；Part 2c 在 `Run` recover 时自增 |
| `tidb_server_conn_idle_duration_seconds` | Histogram `{in_txn="0"\|"1"}` | 已有；Part 2c 在 `dispatch` 入口记录 |
| `tidb_server_get_token_duration_seconds` / `tidb_server_tokens` | Histogram / Gauge | 已有（**保留 Go 源码以微秒 `us` 填入 `_seconds` 直方图的已知命名习惯**）；Part 2c 接入 |
| `tidb_server_info` / `tidb_server_maxprocs` | Gauge | 已有；Part 2f 统一初始化 |
| `tidb_server_event_total` | Counter `{type="kill"\|"server-start"\|"server-stop"}` | `kill` 已有；**Part 2f 新增 `server-start` 与 `server-stop` 预注册** |
| `tidb_server_multi_query_num` | Histogram | 已定义但未接入；**Part 2c 在多语句 `COM_QUERY` 时 observe 语句条数** |
| `tidb_server_handshake_error_total` | Counter | **Part 2b/2f 在 `tidb-metrics` 新增并接入 `onConn` 握手失败分支** |
| `tidb_server_critical_error_total` | Counter | **Part 2c 新增并接入 `ErrCritical` 分支** |
| `tidb_server_prepared_stmts` | Gauge | **Part 2d 新增/接线（与 `PreparedStmtCount` 同步）** |
| `tidb_config_status` | Gauge `{type="token-limit"\|"max_connections"}` | **Part 2f 新增并在 `Server::report_config` 上报** |
| `tidb_server_internal_sessions` | Gauge | **Part 2f 新增并在 `Store`/`DeleteInternalSession` 维护** |
| `tidb_server_query_statement_rpc_count` / `_processed_keys` | Histogram `{sql_type, db}` | **Part 2c 在 `add_metrics` 按 `ExecDetails` 补齐** |
| **不移植（仅写/TiFlash/pprof 专用）** | `tidb_server_read_from_tablecache_total`、`tidb_server_tiflash_*`、`tidb_server_rc_check_ts_conflict_total`、`tidb_server_cpu_profile_total` | 与 `X` / N9 不一致或当前不支持 |

### 4.2 结构化日志逐字节对齐清单（`D00.3` 关键事件非穷举汇总）

> 下表仅汇总高频关键路径事件，**非穷举清单**；**权威门禁**为逐函数调用点运行的 `scripts/check_log_parity.py --go-tree`（`Rule A = 0, Rule B = 0, Rule C = 0`）。

| Go 位置 | 级别 | 消息字面量 | 精确字段（严格按顺序） | 所属 Part |
|---|---|---|---|---|
| `misc.go:475` | `WARN` | `"Automatic TLS Certificate creation is disabled"` | `[error]`（每次默认 `--auto-tls=false` 启动输出） | 2b |
| `misc.go:547` / `:553` | `INFO` | `"Disabling weak cipherSuite"` / `"Enabled ciphersuites"` | `[cipherSuite]` / `[cipherNames]`（对齐 `rustls` 可用套件） | 2b |
| `server.go:280` / `:285` | `INFO` / `WARN` | `"Rotating automatically created TLS Certificates"` / `"TLS Certificate rotation failed"` | — / `[error]` | 2b |
| `server.go:374` / `:380` | `ERROR` | `"Fail to parse security.auth-token-refresh-interval. Use default value"` / `"Fail to load JWKS from the path"` | `[security.auth-token-refresh-interval]` / `[jwks]` | 2b |
| `tidb_auth_token.go:74` | `ERROR` | `"Fail to load JWKS"` | `[path] [interval]` | 2b |
| `server.go:513` | `ERROR` | `"accept failed"` | `[error]` | 2f |
| `server.go:518` | `DEBUG` | `"accept new connection success"` | — | 2f |
| `server.go:559` | `WARN` | `"reject connection due to lost connection to PD"` | — | 2f（已有） |
| `server.go:647` | `INFO` | `"close connection directly when shutting down"` | —（`registerConn` 检查到停机） | 2f |
| `server.go:661` | `ERROR` | `"get peer host failed"` | `[conn] [error]` | 2f |
| `server.go:702` | `DEBUG` | `"EOF"` | `[conn] ["remote addr"]` | 2b/2f |
| `server.go:706` | `WARN` | `"error in writing errConCount"` | `[conn] [error] ["remote addr"]` | 2b/2f |
| `server.go:712` | `WARN` | `"Server.onConn handshake"` | `[conn] [error] ["remote addr"]` | 2b/2f |
| `server.go:719` | `DEBUG` | `"new connection"` | `[conn] [remoteAddr]` | 2f |
| `server.go:723` | `DEBUG` | `"connection closed"` | `[conn]` | 2f |
| `server.go:727` | `WARN` | `"failed to increase the count of connections"` | `[conn] [error] ["remote addr"]` | 2f |
| `server.go:819` | `ERROR` | `"too many connections"` | `["max connections"] [error]` | 2f |
| `server.go:295` / `:315` / `:329` / `:350` / `:353` | `INFO` | `"mysql protocol server secure connection is enabled"` / `"server is running MySQL protocol"` / `"server is running MySQL protocol (through PROXY protocol)"` | `["client verification enabled"]` / `[addr]`（无 PROXY TCP）/ `[socket]` / `[host]`（PROXY TCP `:350`） | 2b / 2f（补齐 `#473`） |
| `server.go:591, 597, 990, 1014, 1060, 1062, 1070` | `INFO` / `WARN` | 优雅停机全序列（`"setting tidb-server to report unhealthy (shutting-down)"` 等 7 条） | `[waitTime]` / `[category=server]` | 2f（继承 `#571`） |
| `conn.go:317, 319` | `DEBUG` | `"Could not send handshake due to connection has be closed by client-side"` / `"Write init handshake to client fail"` | `[conn]` / `[conn] [error]` | 2b |
| `conn.go:334` | `WARN` | `"init_connect failed"` | `[conn] [error]` | 2b |
| `conn.go:564, 566, 615` | `DEBUG` / `WARN` | `"wait handshake response fail due to connection has be closed by client-side"` / `"wait handshake response fail"` / `"read handshake response failure after upgrade to TLS"` | `[conn]`（`:564`）/ `[conn] [error]`（`:566, :615`） | 2b |
| `conn.go:575`（`parse.go:58`） | `WARN` | `"got malformed handshake response"` | `[conn] [packetData]` | 2b |
| `conn.go:581` | `WARN` | `"ClientProtocol41 flag is not set, please upgrade client"` | `[conn]` | 2b |
| `conn.go:686, 677` | `WARN` | `"failed to check the user authplugin"` / `"open new session or authentication failure"` | `[conn] [error]` | 2b |
| `conn.go:707, 711` | `WARN` | `"Unknown Auth Plugin"` / `"Client without Auth Plugin support; Please upgrade client"` | `[conn] [plugin]` / `[conn]` | 2b |
| `conn.go:768, 773, 778` | `ERROR` | `"authSM3 packet {write,flush,read} failed"` | `[conn] [error]` | 2b |
| `conn.go:894` | `WARN` | `"Failed to get authentication method for user"` | `[conn] [user] [host]` | 2b |
| `privileges.go:729` | `INFO` | `"Access denied for authUser '<auth_user>'@'<auth_host>'. Account is locked."` | 无附加结构化字段（先绑定 `let msg = format!(...); tidb_base::log_info!(&msg);` 通过 Rule B，**`#538` follow-up #1**） | 2b |
| `privileges.go:761-893` | `INFO` / `WARN` | `"ssl check failure..."` / `"skip unsupported SAN type"` | `[user] [host]`（`require`/`given`/`type` 按场景附带）；`:878` 为 `[type] [user] [host]` | 2b |
| `conn.go:1076` | `ERROR` | `"connection running loop panic"` | `[conn] [session_alias] [lastSQL] [err] [stack]` | 2c |
| `conn.go:1142, 1145, 1159` | `INFO` / `WARN` | `"read packet timeout because of killed connection"` / `"read packet timeout, close this connection"` / `"read packet failed, close this connection"` | `[conn]`（`:1142`）/ `[conn] [idle] [waitTimeout] [error]`（`:1145`）/ `[conn] [error]`（`:1159`） | 2c |
| `conn.go:1195, 1200` | `WARN` / `FATAL` | `"result undetermined, close this connection"` / `"critical error, stop the server"` | `[conn] [error]` | 2c |
| `conn.go:1212, 1222` | `DEBUG` / `INFO` | `"Expected error for FOR UPDATE NOWAIT"` / `"command dispatched failed"` | 9 字段顺序见 `D00.3` §4.3 | 2c |
| `conn.go:2364` | `ERROR` | `"write query result panic"` | `[conn] [session_alias] [lastSQL] [stack] [recover]` | 2a（已有） |

### 4.3 审计插件预留挂点清单（`#448` 强制要求）

在移植涉及以下位置的 Rust 代码时，必须保留对应格式的 `// TODO(audit-plugin #448): Go calls ...` 注释，确保未来实现企业审计插件时可通过 `rg 'TODO\(audit-plugin'` 一次性定位全部挂载点：

| Go 挂点位置 | 触发时机与审计事件 | 目标 Rust 位置 |
|---|---|---|
| `pkg/server/server.go:552`（及 `conn.go:599`） | 连接进入/PROXY 后鉴权前（`plugin.PreAuth`） | Part 2f `server.rs` / Part 2b `conn.rs` |
| `pkg/server/server.go:688-695` | 握手拒绝时（`plugin.Reject`，附 `RejectReasonCtxValue`） | Part 2f `server.rs` |
| `pkg/server/server.go:741-747` | 握手完成会话打开后（`plugin.Connected`） | Part 2f `server.rs` |
| `pkg/server/server.go:755-765` | 客户端断开循环退出时（`plugin.Disconnect`，附毫秒级 `Duration`） | Part 2f `server.rs` |
| `pkg/server/conn.go:1189` | `dispatch` 返回错误时（`plugin.Error`） | Part 2c `conn.rs` |
| `pkg/server/conn.go:2116` | `handleStmt` 开始执行前（`plugin.Starting`） | Part 2c `conn.rs` |
| `pkg/server/conn.go:2709-2719` | `COM_CHANGE_USER` / `COM_RESET_CONNECTION` 重置后（`plugin.ChangeUser`） | Part 2c `conn.rs` |
| `pkg/server/conn_stmt.go:584` | `COM_STMT_CLOSE` 成功关闭预处理语句后（`plugin.Completed` + `PrepareStmtIDCtxKey`） | Part 2d `conn_stmt.rs` |
| `cmd/tidb-server/main.go:926` | 进程优雅停机阶段调用 `plugin.Shutdown` | 已位于 `crates/server-bin/src/main.rs:775` |

---

## 5. 测试与端到端验收矩阵（分 Part 2a–2g）

每个阶段均须运行基线校验（`cargo fmt --check $(tools/first-party.sh)`、`cargo clippy ... -D warnings`、7 项 Python CI 脚本 `check_layers` / `check_log_parity --go-tree` / `check_model_mutability` / `check_one_translation` / `check_rulings` / `check_stub_ratchet` / `check_test_only_deps`、`converge.py` 覆盖率推进）；在 **Parts 2a–2f 共存期，CI 须在 `--protocol-engine=poc` 与 `--protocol-engine=server` 双模式下同步执行线协议集成测试**（`crates/mysql-protocol` 保持冻结），并满足下表专项门禁：

| 阶段 | 单测 / `govec` / 工具基线 | 线协议与驱动级 / 集群端到端验收场景 |
|---|---|---|
| **Part 1**（已完成） | `govec_protocol`（**3,830** 条）全一致、`util` 辅助单测、`converge` **45/96** `VS1-16` | `panic_recover.rs`（`_tidb_row_checksum` v1 panic 恢复）、`blocked_after_open_is_an_error_not_a_fallback`、`executed_stmts_counts_only_opened_executors` |
| **Part 2a** | `PacketIO` 分包/`0xffffff`/空尾包/动态 `max_allowed_packet`（`1153`）/`8052` 序列号/断连 `IsAlive` 异步单测、`catch_unwind_future` 恢复边界、`converge` **96/301**（含 `killQuery` tag 修复） | **新栈 `TiDBContext->TiDBResultSet` 路径**大结果集（> 16 MiB 单行与多包）恒定内存流式传输字节校验（PoC 回退走 `MaterializedResultSet`）；`KILL QUERY` 在流式包边界断开不撕裂包帧；`SET max_allowed_packet` 动态在下一个 `read_packet()` 立即生效（`#215`）；`KILL CONNECTION` 瞬间中断读/写等待；握手 `set_collation` 无 `1235` 回退 |
| **Part 2b** | `HandshakeResponse` `<2`/`<32` 字节报 `1105`、缺 `ClientProtocol41` 报 `1251`、`ConnectAttrs`（1 MiB/`_truncated`/`LongestSeen`/`size==0`）、SM3 crypt 与 Go 向量对拍、`X509NameOnline`/`TLSCipher2String`/`checkCertSAN` 单测、`tidb_auth_token` `RS*/PS*/ES256/ES384/EdDSA(OKP)/HS*(oct)` & `ES512` 拒签、`converge` **123/301** | 驱动连接与握手矩阵（`mysql` CLI 8.0/8.4、`go-sql-driver`、`PyMySQL`、`mysqlclient`、`mysql-connector-python`、`Connector/J` 5.1/8.x、`mysql_async`）；两次 `1040` 检查与 `onConn` 双写契约；TLS 1.2/1.3 与 `--auto-tls`（`<tmp-storage-path>/{cert,key}.pem` 30d 轮转 & 默认 `false` `#473`）与 `ClientAuth`（含 `RequireAndVerifyClientCert` & 无 TLS 配置时跳过 RST）及 `ALTER INSTANCE RELOAD TLS`；`REQUIRE SSL/X509/ISSUER/SUBJECT/CIPHER/SAN`（仅在 `tidb-server`）；**D03.1-D2(a)** 统一 `caching_sha2_password` & `tidb_sm3_password` 通道、Unix `localhost` + `auth_socket`、`tidb_auth_token` 本地 JWKS；`#538` follow-up（`3118` Rule-B INFO 日志 + `InvalidConfig` 调至密码与锁之后仍守 `D04.1` `1045`）；`init_connect` 成功/失败(`1184`)/`CONNECTION_ADMIN` 豁免 |
| **Part 2c** | `dispatch`/`errStrForLog`/`Command2Str`（9 字段日志全字面量黄金匹配）、`InputDecoder` 非 UTF-8 测试、`converge` **153/301** | 全命令线测试：`COM_INIT_DB`（反引号名/`1044`）、`COM_QUERY` 尾 `\0` + 多语句 `OFF`(**`8130`**)/`WARN`(带 `8130` 警告)/`ON` + `SERVER_MORE_RESULTS_EXISTS` + 只读拒写（`1290`/`1836`/`1792`）、`COM_FIELD_LIST` 含 `DefaultValue` + `1142`、`COM_CHANGE_USER` 复检 `1040`/跳 `charset`/回滚与成功、`COM_RESET_CONNECTION` 恢复 `conn_db`、`COM_SET_OPTION` 切多语句、`COM_REFRESH`（`0x01` 本地权限重载 / 空 payload panic）/`COM_SHUTDOWN`（per `D03.1-D6`）/`COM_STATISTICS`/`COM_PING`（正常 OK vs 停机 `1053`）；`SHOW SESSION STATUS LIKE 'Uptime'`；`wait_timeout` & `tidb_idle_transaction_timeout`（`2s` 实测断开 + `0` 无限等）；`#187` 6 条 `gbk`/`binary`/`NULL` 集成用例转绿 |
| **Part 2d** | `StmtFetchCmd`、`RowContainerCursor`、`LongData` `MemTracker` 记账与释放、`R19`/`R20` 变更参数类型测试、`converge` **200/301** | 预处理全矩阵：多参数复用 `param_types`、超 `max_allowed_packet`(`1153`) 与超 `tidb_mem_quota_query`(`8175 [conn=<id>]`) 的 `SEND_LONG_DATA` 在 `EXECUTE` 时上报、`CLOSE` 释放与 `RESET` 重用；`CURSOR_TYPE_READ_ONLY` `COM_STMT_FETCH`（多批拉取 + `CURSOR_EXISTS` → `LAST_ROW_SEND` + OOM 落盘/中断重设）、`FOR_UPDATE`/`SCROLLABLE` 拒绝 |
| **Part 2e** | `compressedReader`/`Writer` 50B 阈值、`1 MiB` 切块、zlib-6 / zstd-N 往返及序号错容忍测试、`converge` **212/301** | `mysql --compress`、`--compression-algorithms=zlib,zstd`、`zstd`（level 1/3/7）与 `go-sql-driver`/`PyMySQL`/`Connector/J` 大结果集/大包真实压缩互通，校验 `SHOW STATUS LIKE 'Compression%'`（`ScopeSession`） |
| **Part 2f** | `proxy-protocol` v1/v2 CIDR 白名单与 fallback 单测、`user_connections` 限流并发单测（含 `user.String()` 与首连必放行）、Stale Unix socket 清理单测、`converge` **`254/301`** | TCP（dual-stack + `enable-tcp4-only`）、Unix socket + `auth_socket`、HAProxy v1/v2 透传 IP 鉴权、`max_connections`(`1040` 三处触发)/`max_user_connections`（`user.String()` 首连放行，后续超限握手 OK 后记 WARN 断开，不写 `1203` ERR 包）、停机全序（`graceful-wait-before-shutdown` → `/status` 500 & `COM_PING 1053` → 停监听 → `DrainClients` 等待在途事务而秒放空闲连接 → `KillAllConnections` → etcd 租约释放 → `ControlRuntime` 退出）；混部 Playground 下 DDL MDL 校验、Global `KILL`、SysBench / TPC-H 只读压测 |
| **Part 2g** | 全量 workspace 编译与依赖层检查、清理全部 5 个 legacy crates 引用后删除 `crates/mysql-protocol` 零孤儿引用、提交 tracker 47 项清理达到 **`converge` 100% (`254/254`)** | `tools/weekly` integrationtest 与 `tools/ab` 全量读查询对照（与 Go TiDB v8.5.8 无新增未裁定差异）；`ab`/`smoke` 在默认 `tidb-server` 引擎全绿 |

---

## 6. 与 Go TiDB v8.5.8 的已知差异清单

| # | 差异项 | Go v8.5.8 行为 | `tidb-rs`（D03.1）行为 | 裁定 / 原因与出处 |
|---|---|---|---|---|
| 1 | 预处理首轮 `EXECUTE` 结果列缓存 | `tidbResultSet.SetPreparedStmt` 缓存首轮 `EXECUTE` 的列定义，参数改绑不同类型时输出错位或错值 | 禁用该缓存，每次 `EXECUTE` 按当次参数重新计算列元数据 | **`R19` / `R20`**（`#367`，宪法第一条 2 裁定） |
| 2 | `SQLKiller.Reset` 并发竞态 | `LoadUint32` + `StoreUint32` 非原子清除，高并发下可能丢失新到 `KILL` | 单次原子 `swap`（来自上游 `#70776`） | **`R4`**（宪法第一条 2 例外） |
| 3 | 版本号与 `Welcome to TiDB.` | `v8.5.8` / `8.0.11-TiDB-v8.5.8`、含 `GoVersion` | `v8.5.8+tidb-rs.<7位hash>` / `8.0.11-TiDB-v8.5.8+tidb-rs.<7位hash>`、`GoVersion=""` 且新增 `Rust Version` | **`R35`**（`D00.3` 裁定） |
| 4 | `caching_sha2_password` 与 `tidb_sm3_password` 非空密码通道 | 允许未加密普通 TCP 传明文密码校验 | **两插件统一允许 TLS 或 Unix socket，严格拒绝普通明文 TCP（报 `1045`）**（同步更新 `D04.1 §6.2 #8` 仅放开 Unix socket） | **`R39`**（**D03.1-D2(a)** 已决，`zhigang-du` 2026-11-29） |
| 5 | 密码过期沙盒模式与 `InvalidConfig` | `disconnect_on_expired_password = OFF` 时进入沙盒；`default_password_lifetime` 不可解析返 `1105` | 只读节点**不支持沙盒模式**（固定 `1862`）；`InvalidConfig` 保持 `D04.1 §6.2 #8` 已核准 fail-closed `1045`（调至密码与锁之后） | `D04.1 §6.2 #8`、`#538` |
| 6 | 失败登录锁定 `FAILED_LOGIN_ATTEMPTS` | 写事务持久化更新 `mysql.user.User_attributes` | 只读节点不可写 `mysql.user`，保持 `D04.1` fail-closed `1045` | **D03.1-D1(a)** 已决（`zhigang-du` 2026-11-29） |
| 7 | LDAP、`LOAD DATA LOCAL`、`PLAN REPLAYER`、`LOAD STATS` | 全功能支持（注：`COM_SHUTDOWN` 已决 `D03.1-D6(a)` 照 Go 校验 `ShutdownPriv` 后触发本节点优雅停机，无差异） | LDAP 延后保持 fail-closed `1045`；写类语句拒为 `1290`/`1836`/`1792`/`1235` | **D03.1-D2(b)** / **D03.1-D6(a)** 已决（`zhigang-du` 2026-11-29） |
| 8 | `tidb_session_token` 与会话状态迁移（`Encode/DecodeSessionStates`） | 随时开放（Go `v8.5.8` 未哈希原始 JSON ECDSA、无 `hostname` 绑定、忽略用户名大小写） | 未配置 `session-token-signing-cert` 时保持 fail-closed `1045`；**2026-12-01 `#609 Q2 / #612` 修订 & 2026-12-03 增补**：配置签名证书后在 [TiProxy 影子读切片](../tiproxy-shadow-reads/brief.md) 与 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md) 唯一交付 `tidb_session_token` 公钥验签（支持 RSA / Ed25519 / 全曲线固定 `SHA-256` ECDSA [`P-256`/`P-384`/`P-521`] 与 `hostname` 精确账号绑定，无条件拒绝旧版原始 JSON ECDSA 令牌）与 `SET SESSION_STATES`（`TiDBContext.DecodeSessionStates`）；`TiDBContext.EncodeSessionStates` 唯一归属 **`D12.12`**，随 `SHOW SESSION_STATES` 与模式 4 迁出需求交付 | **D03.1-D4(a)**（`zhigang-du` 2026-11-29），**2026-12-01 `#609 Q2 / #612`** & **2026-12-03 `R46` / `#678`** |
| 9 | `auto-tls` 自签私钥算法与 `security.rsa-key-size` | 使用 RSA-4096（受 `security.rsa-key-size` 控制） | `--auto-tls` 默认改为与 Go 一致的 `false`（`#473`）；开启时使用 ECDSA P-256（沿用 `rcgen` + `ring`，不新引入 `rsa` 依赖），**`security.rsa-key-size`（默认 4096）被忽略** | **`R41`**（**D03.1-D3(a)** 已决，`zhigang-du` 2026-11-29） |
| 10 | `pprof` SQL 标签、审计插件、扩展框架、`--new-stack` `blocked` 错误 | Go `runtime/pprof` 标签、审计插件即时生效 | `pprof` 归 `N9`（`R11`）；审计与 `extension.go` 暂以 `TODO(audit-plugin #448)` 保留；`blocked` 桩错保留 `1235` | `R11` / `#448` / 宪章第五条 |
| 11 | 畸形二进制包 / `NotFixedDec` panic 表现 | Go 运行时越界或空指针解引用触发 `Run()` 恢复并报 `1105` | 维持 Part 1 §4.4 约定，在相同输入点主动 panic 并被 `clientConn.Run` 统一恢复为 `1105` 关连接 | Part 1 §4.4 / `panic_recover.rs` |
| 12 | `servermemorylimit` `Succ:` 顺序与实例内存统计 | Go `servermemorylimit.go:128-130` CAS 序缺陷与 `HeapInuse` | 维持 `#568` / `#569` 既定对齐（`jemalloc stats.allocated`） | `runtime-control.md` §6 |
| 13 | TLS 1.2 密码套件集合（影响 `Ssl_cipher` / `Ssl_cipher_list`） | `tls.CipherSuites()` 排除 3DES 后仍包含 AES-CBC 与 static-RSA 套件 | `rustls` **仅支持 AEAD + ECDHE 套件**，不支持 AES-CBC 与 static-RSA（相应在 `Ssl_cipher_list` 与握手协商中不可用） | **`R38`**（**D03.1-D3(b)** 已决，`zhigang-du` 2026-11-29） |
| 14 | `tidb_auth_token` JWT `ES512`（P-521）算法 | `lestrrat-go/jwx v2.0.21` 全支持 `RS*`/`PS*`/`ES256/384/512`/`EdDSA`/`HS*` | 复用 `ring 0.17.14` 覆盖 `RS*`/`PS*`/`ES256`/`ES384`/`EdDSA`/`HS*`；**`ES512`（P-521）暂不支持并 fail-closed 拒签** | **`R40`**（**D03.1-D2(c)** 已决，`zhigang-du` 2026-11-29） |
| 15 | 压缩能力位 `ClientCompress \| ClientZstdCompressionAlgorithm` | 默认握手即在服务端宣告压缩能力位 | **Part 2a–2d 过渡期间暂不置位**，Part 2e 起同时开放 `ClientCompress`（zlib/`zlib-ng`）与 `ClientZstdCompressionAlgorithm`（`zstd`） | §3.1 / **D03.1-D5(a)** 已决 |
| 16 | 未知或已关闭预处理语句句柄（`COM_STMT_{EXECUTE,RESET,FETCH,SEND_LONG_DATA}`） | `pkg/server/conn_stmt.go:148-149, 509-514, 523-524, 600-601, 620-621` 返回 `*mysql.SQLError(1243)`，`conn.go:1580-1597` `writeError` 仅识别 `*terror.Error`，错包为 `1105 (HY000)` `"ERROR 1243 (HY000): Unknown prepared statement handler ..."`（`FETCH` 先清空 warnings/计数，其余三条保留） | 返回干净的 **`1243 (HY000)`** `"Unknown prepared statement handler <id> given to stmt_..."`（`EXECUTE`/`RESET`/`SEND_LONG_DATA` 保留 `SHOW WARNINGS`，`FETCH` 先清空为 `[]` / `(0, 0)`），见 [protocol-error-parity-spec.md](protocol-error-parity-spec.md) | **`R47`**（`#628` 方案 A，引 `#631`，`zhigang-du` 2026-12-01 已决） |
| 17 | `COM_CHANGE_USER` 未带插件名时的认证插件检查 | `pkg/server/conn.go:2645-2658` 只在客户端带插件名时调用 `checkAuthPlugin`；不带插件名时客户端认证数据直接交给 `connectionVerification`（`pkg/privilege/privileges/privileges.go:681`），`auth_socket` 账号接受等于用户名或映射 OS 用户名的数据，已登录的 TCP 用户可切换到任意 `auth_socket` 账号 | 按上游修复（`72990` / release-8.5 `73015`，提交 `f688aad6db`）：总是检查账号插件（TCP 上 `auth_socket` 报 `1045`，插件不一致时发 `AuthSwitchRequest`，非 nil 的切换应答即使为空也替换认证数据），之后 `caching_sha2_password` / `tidb_sm3_password` 走完整认证（`R39`） | **`R99`**（宪章第一条 2 安全例外，待负责人批准） |
| 18 | `caching_sha2_password` / `tidb_sm3_password` 校验的内存占用 | `pkg/parser/auth/caching_sha2.go:108-114` 为摘要 DP 分配密码长度平方的缓冲区，`tidb_sm3.go:171-179` 每次写入复制全部已缓冲数据；未认证客户端发送约 200 KB 密码即可让服务端分配约 40 GB | 按上游修复（`73240`，master 提交 `54f06aa594`）：流式哈希重复的密码，SM3 只缓冲末尾不足一块的数据，内存随密码长度线性增长；摘要结果不变 | **`R100`**（宪章第一条 2 安全例外，待负责人批准） |

---

## 7. 决策点（严格按宪章第九条划分）

### 7.1 负责人已决事项（宪章第九条 1，2026-11-29 基础决定 + 2026-12-01/12-03 增补）

以下 **6 项**均已由项目负责人 **`zhigang-du`** 于 **2026-11-29** 按维护者推荐方案全部批准，相关长期差异已同步登记至 [rulings.toml](../../docs/testing/rulings.toml)（`R38`–`R41`）；另 **2026-12-01** 于 `#628`（引 `#631`）确认 **`R47`**（见下表后增补）：

| # | 议题 | 结论（`approver: zhigang-du`, 2026-11-29） | 裁定与落地要求 |
|---|---|---|---|
| **D03.1-D1** | **只读节点上配置了 `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME` 的账号处理**（§9.1(a)/(c)） | **已决：选 (a)** — 保持 `D04.1 §6.2 #8` fail-closed 策略，配置了失败锁定策略的账号在只读节点一律拒为 `1045`。 | 无写权限下避免防爆破失效；保持 fail-closed `1045`。 |
| **D03.1-D2** | **认证插件统一通道边界、LDAP 归属与 `tidb_auth_token` 算法边界**（§9.1(a)/(c)/(d)） | **已决：2a 选 (a)、2b 选 (a)、2c 选 (a)**。<br>• `2a`：`caching_sha2_password` 与 `tidb_sm3_password` 非空密码通道统一允许 **TLS 或 Unix socket**，拒绝明文 TCP（`1045`）；<br>• `2b`：`authentication_ldap_simple` / `sasl` 延后，保持 fail-closed `1045` 且不引 LDAP 依赖；<br>• `2c`：`tidb_auth_token` 使用 `ring` 覆盖 `RS*`/`PS*`/`ES256`/`ES384`/`EdDSA`/`HS*`，`ES512`（P-521）fail-closed 拒绝。 | 已登记 **`R39`**（`2a`，Part 2b 同步更新 `D04.1 §6.2 #8` 对 Unix socket 的例外）与 **`R40`**（`2c`）。 |
| **D03.1-D3** | **`--auto-tls` 默认开关、自签证书算法与 TLS 1.2 密码套件集合**（`#473`，§9.1(a)/(d)） | **已决：3a 选 (a)、3b 选 (a)**。<br>• `3a`：`--auto-tls` 默认值改为与 Go 一致的 **`false`**（解决 `#473`），自签证书沿用 `rcgen` ECDSA P-256（忽略 `security.rsa-key-size`，不引 `rsa` 依赖）；<br>• `3b`：永久接受 `rustls` TLS 1.2 仅支持 AEAD + ECDHE 套件（不含 AES-CBC / static-RSA）。 | 已登记 **`R41`**（`3a`）与 **`R38`**（`3b`），落地时同步更新 `docs/compatibility.md`。 |
| **D03.1-D4** | **`tidb_session_token` 与 `EncodeSessionStates` / `DecodeSessionStates` 时机**（§9.1(c)） | **2026-11-29 原决选 (a)**（曾推迟至 `ADR 0009 Mode 1/4` + `D12.12`）；<br>**2026-12-01 修订（`#609 Q2 / #612`）与 2026-12-03 增补**：`tidb_session_token` 验签（按 2026-12-03 负责人批示对齐上游 PR `72996` 固定 `SHA-256` ECDSA 全曲线与 `hostname` 绑定，详见 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md)）与 `SET SESSION_STATES`（`TiDBContext.DecodeSessionStates`）**前移并唯一归属 [TiProxy 影子读实施简报](../tiproxy-shadow-reads/brief.md) 独立切片交付**（配置 `session-token-signing-cert` 时启用，未配置仍 fail-closed `1045`）；`TiDBContext.EncodeSessionStates`（`SHOW SESSION_STATES`）继续**唯一归属 `D12.12`** 随模式 4 迁出交付。 | D03.1 Part 2a–2g 原 `converge` 基线目标仍维持 `254/301`（收口 `254/254`）；`DecodeSessionStates` 在影子读切片核销，`EncodeSessionStates` 在 `D12.12` 核销。 |
| **D03.1-D5** | **Part 2e 协议压缩 Zstd / Zlib 外部依赖选型**（§9.1(d)） | **已决：选 (a)** — 批准 Part 2e 引入 `zstd` 依赖，完整交付 `zlib` + `zstd` 压缩对齐 Go v8.5.8；并采用带 CPU 加速后端的 `zstd` 与 `zlib-ng`（如 `flate2` 的 `zlib-ng` feature，C FFI 隔离在独立小适配器模块内）。 | Part 2e 同时开启 `ClientCompress` 与 `ClientZstdCompressionAlgorithm`。 |
| **D03.1-D6** | **`COM_SHUTDOWN` / `SHUTDOWN` 在只读节点上的行为**（§9.1(a)/(c)） | **已决：选 (a)** — 按 Go v8.5.8 校验 `ShutdownPriv` 权限后触发当前只读节点的本地优雅停机流程（仅停止本节点）。 | 与 Go 行为 100% 一致，无额外差异。 |

- **2026-12-01 增补已决（`#628` 方案 A，引 `#631`，`approver: zhigang-du`）**：未知或已关闭预处理语句句柄（`COM_STMT_{EXECUTE,RESET,FETCH,SEND_LONG_DATA}`）保持 `tidb-rs` 干净 `1243 (HY000)`（不复制 Go `writeError` 误包进 `1105 (HY000)` 的缺陷），登记 **`R47`** 并于 [protocol-error-parity-spec.md](protocol-error-parity-spec.md) 定义其余两项对齐工作（空/多语句 `COM_STMT_PREPARE` `8115` 回归与 `USE`/`COM_INIT_DB` 失败后 `SHOW WARNINGS`/`SHOW ERRORS` 补齐）。

### 7.2 维护者已定（宪章第九条 2）

以下事项属工程分解、内部接口、测试组织与不改 SQL 对外语义的决策，已由维护者确认：

1. **分阶段实施顺序（Parts 2a–2g）**：按"核心包层 → 认证/TLS/X509 → 命令循环与多语句/字符集 → 预处理/游标 → 压缩 → Server 生命周期/PROXY/极限/停机 → 灰度切流与删库" 7 步增量合入，保持每个 PR 体量可控且全库随时可测；Parts 2a–2f 全部新协议特性仅落 `crates/server/`（`crates/mysql-protocol` 冻结），CI 在 `--protocol-engine=poc|server` 双模式下同步验证。
2. **301 函数严格闭集划分与 tracker 47 项清理**：明确固定 `A(53) + C(201) + D(47) == 301` 及 `D03.2`(133)/`X` 测试(96)/3 零函数文件划分；随 Part 2a 修复 `session_mgr.rs:253` `killQuery` 笔误、规范 `session_mgr.rs`/`conn_id.rs` 注释并清理 `stubs.tsv:311,319`；Part 2f/2g 提交 `tidb-rs-tracker` 对 47 项闭集外函数的重划/豁免使 `converge.py --block D03.1` 达 `254/254`。
3. **异步边界（`async-trait` + `QueryStmt` + 内嵌 `TiDBContext`）与 `#538`/`#215`/`#187` 收口**：在 `tidb-server` 以 `#[async_trait]` 定义 `IDriver`/`QueryCtx`/`PreparedStatement`/`ResultSet` 及 `QueryStmt` 载体，令 `PocSessionCtx` 内嵌 `TiDBContext` 委托新栈分支（遵守 Rule 11 且支持恒定内存流式验收）；在 rank-0 `tidb-base` 安置 `TlsConnectionState`；在 Part 2a/2b/2c/2f 内部解桩 `SessionCore::set_collation`、对齐 `Server.GetScope`（`Uptime` 等 3 项为 `Global|Session`）、同步扩展 `tidb-privilege` `GetUserResources` 与 `specs/D04.1-privilege/spec.md:408`、收口 `MaxAllowedPacket` 每包同步（`#215`）、处理 Lucky `#538` 2 项 follow-ups（保留 `D04.1` `1045` 并补 Rule-B `3118` INFO 日志）及 `InputDecoder`/`ResultField.default_value`/`Session::field_list` Wiring（`#187`）。
4. **零新增 `Cargo.lock` 依赖的 TLS/X509/JWKS/SM3/PROXY 方案**：TLS 与 X509/SAN 校验使用 `Cargo.lock` 已有的 `tokio-rustls` + `rustls-webpki` + `x509-parser` + `rcgen`（通过 `TLSCipher2String` 与 `X509NameOnline` 对齐 Go 展示名称）；`tidb_auth_token` 本地 JWKS 与 JWT 验签使用 `Cargo.lock` 已有的 `ring`（`0.17.14`）+ `base64` + `serde_json`；异步 trait object 使用已有 `async-trait`（`0.1.92`）；SM3 与 PROXY protocol v1/v2 用紧凑纯 Rust 模块实现，零新增三方服务/LDAP/HTTP 客户端依赖。
5. **增量开关 `--protocol-engine=poc|server` 与全量 5 包退役**：Parts 2a–2f 覆盖完成后单 PR 切走并删除 `crates/mysql-protocol` 及全部 5 个 legacy crates（`tidb-server-bin`、`poc-session`、`poc-domain`、`poc-executor`、`tidb-sql`）中的协议依赖。
