# D03.1 连接与协议（tasks）

状态截至 2026-11-28（完整规格见 [spec.md](spec.md)）。第 1 部分（`VS1-16`，结果编码与二进制参数）已落地；第 2 部分（Parts 2a–2g）经 `#573` 排定接管全部 MySQL 线协议连接、认证、命令、游标、压缩、生命周期与 `crates/mysql-protocol` 退役工作。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D08.12）二进制协议参数（COM_STMT_EXECUTE，`conn_stmt.go` 的 `parseBinaryParams`）：`ExecBinaryParam`、`binaryDate`、`binaryDateTime`、`binaryDuration`、`binaryDurationWithMS`、`binaryTimestamp`、`binaryTimestampWithTZ`（第 1 部分完成：`tidb-expression` 的 `util.rs`，govec `protocol` 领域覆盖，tracker 豁免已删除）

---

## 第 1 部分与第 2 部分里程碑

| 阶段 | 任务 | 完成条件与关键交付 | 目标 `converge` | 状态 |
|---|---|---|---|---|
| **Part 1** | `VS1-16`：结果集行/列编码、`ConvertColumnInfo`、`ResultEncoder`、`InputDecoder`、`parseBinaryParams`、`setSystemTimeZoneVariable` 及 3 处路由/恢复规则 | `govec_protocol` 3,830 条全一致、`panic_recover.rs` 绿、路由器不回退、无 `blocked-by:D03.1` 桩 | 45/96 `VS1-16`（合计 53/301） | 完成 |
| **Part 2a** | 核心线传输与驱动抽象：`PacketIO`（拆分读/写、16 KiB 缓冲、`0xffffff` 拆包、每包动态 `MaxAllowedPacket` 收口 `#215`）、`BufferedReadConn`（非阻塞 `is_alive`）、流式 `writeResultSet`/`writeChunks`（用 `tidb_base::panic_guard::catch_unwind_future` 消去内存物化并保留 `first_next` 与包边界中断）、`IDriver`/`QueryCtx`/`PreparedStatement`（16+1 方法）与 `TiDBDriver` 骨架、解桩 `SessionCore::set_collation`、修复 `session_mgr.rs:253` `killQuery` tag 及 14 个胶水标注 + `conn_id.rs` `D00.3` 注解 + 清理 tracker `stubs.tsv:311,319` 过期条目 + 更新 `crates/server/Cargo.toml:4` 描述 | 大结果集 > 16 MiB 流式透传；`KILL QUERY` 包边界退出不撕裂帧；`SET max_allowed_packet` 即时生效；`poc-session` 实现 `QueryCtx` 可跑通 | **96/301**（+42 新函数 + 1 `killQuery` 修复） | 未开始 |
| **Part 2b** | 握手与安全认证：`parse.rs`（`HandshakeResponse` + `ClientConnectAtts` 1 MiB/`_truncated`/`size==0`）、`writeInitialHandshake`（先 `1040`）、`@@global.require_secure_transport`（`3159`）、`authSwitchRequest`（含空密码切换）、TLS 1.2/1.3（`security.tls-version`）、`auto-tls`（30 天 `ControlRuntime` 轮转，按 `D03.1-D3` 默认 `false` `#473` + ECDSA P-256）、`Update/GetTLSConfig`（`ALTER INSTANCE RELOAD TLS`）、**`REQUIRE SSL/X509/ISSUER/SUBJECT/CIPHER/SAN`**（`#480` follow-up：rank-0 `tidb_base::TlsConnectionState` + `tidb-privilege` `GlobalPrivRecord`/`x509-parser` + `TLSCipher2String`）、处理 **`#538` 2 项 follow-ups**（`privileges.go:729` `3118` Rule-B INFO 日志、`InvalidConfig` 调至密码与锁之后仍守 `D04.1` `1045`）、`tidb_sm3_password`（TLS-only）、`tidb_auth_token`（本地 JWKS on `ControlRuntime` + `ring::signature`/`base64`/`serde_json`）、`auth_socket`（`SO_PEERCRED`）、`init_connect`（`1184`，OK 前执行） | 7 类主流 MySQL 驱动握手与 TLS 互通；X509/SAN 校验与 Go 错误日志一致；`3118`/`1862`/`1045`/`1184` 黄金日志过 `check_log_parity.py --go-tree` | **123/301**（+27 函数） | 未开始 |
| **Part 2c** | 命令循环与常用 `COM_*`：`clientConn::Run`/`dispatch`（状态 CAS、`wait_timeout` [含 `0` 无限等] 与 `tidb_idle_transaction_timeout` 修复 `D05.4` #14、Q1 `Admission`、`tidb_base::panic_guard::catch_unwind_future` 恢复、`errStrForLog`、9 字段 `command dispatched failed`）、接入 `InputDecoder`（解锁 `#187` 6 条非 UTF-8 用例）、`COM_QUIT`/`INIT_DB`/`QUERY`（`\0` 尾裁剪、多语句 `OFF`/`WARN`/`ON`、`SERVER_MORE_RESULTS_EXISTS`）/`FIELD_LIST`（跨 crate 扩展 `ResultField.default_value` + `Session::field_list`）/`REFRESH`（`0x01` 与空 payload panic）/`SHUTDOWN`/`STATISTICS`/`PING`/`CHANGE_USER`（跳 `charset`、`ZstdLevel=0`、回滚保护）/`RESET_CONNECTION`（保留 `conn_db`）/`SET_OPTION`、`stat.rs` 与 `metrics.rs`（`metrics/metrics.go`）、`// TODO(audit-plugin #448)` 全挂点 | 全命令线协议集成测试；多语句状态位、回滚 `COM_CHANGE_USER`、非 UTF-8 连接、`wait_timeout` 超时断连实测通过；`check_log_parity.py` Rule A/B/C=0 | **153/301**（+30 函数） | 未开始 |
| **Part 2d** | 预处理语句与游标：`COM_STMT_{PREPARE,EXECUTE,SEND_LONG_DATA,CLOSE,RESET}`、`COM_STMT_FETCH`（`maxFetchSize=1024`）、`TiDBStatement`（16 trait + `sql` + `release_bound_long_data`：`SendLongData` 对齐 `MaxAllowedPacket` + `MemTracker` 延迟至 `EXECUTE` 报 `1153`/`8175`、**严守 `R19`/`R20` 禁止列缓存**）、Eager `RowContainerCursor`（含 OOM 落盘 action）与 Lazy 游标接口 `cursor.rs`（11 函数） | 预处理重绑参数类型、`LongData` 超限/内存超限、`CURSOR_TYPE_READ_ONLY` 多批 `FETCH`、`CURSOR_EXISTS -> LAST_ROW_SEND` 与 Go 结果及状态位逐字节一致 | **200/301**（+47 函数） | 未开始 |
| **Part 2e** | 协议压缩：`compressedReader`/`Writer`（7B 压缩头、`minCompressLength = 50`、`1 MiB` 切块、zlib-6 优先于 zstd-N [按 **D03.1-D5** 决策]、双序号同步/归零、MariaDB Connector/J 2.x 非严格内序号日志兼容）、`compressionStats` 状态变量（`ScopeSession`）、`CLIENT_COMPRESS` / `CLIENT_ZSTD_COMPRESSION_ALGORITHM` 能力开启 | `mysql --compress`、`--compression-algorithms=zlib,zstd`、多种 zstd level 下大包及多包读写、`SHOW STATUS LIKE 'Compression%'` 实测通过 | **212/301**（+12 函数） | 未开始 |
| **Part 2f** | `Server` 生命周期与系统接口：`NewServer`/`Run`、TCP（默认 dual-stack，支持 `enable-tcp4-only`）/`tcp-keep-alive`/`tcp-no-delay`、Unix socket（`cleanupStaleSocket` + `SO_PEERCRED`）与 `#473` listen 日志、PROXY protocol v1/v2、`max_connections`(`1040` 在握手前)/`user_connections.go`（`increaseUserConnectionsCount` 在握手 OK 后仅记 WARN 并断开）、停机全序（`poc-server/src/status.rs` 共享 `health` → `/status` 500 & `COM_PING 1053` → `graceful-wait-before-shutdown` → 停 HTTP/RPC & 监听 → `DrainClients` → `KillAllConnections` → 释放 etcd/`ControlRuntime`，取代 `D00.3:365` 旧注）、`SessionManager` 全部钩子（`ShowTxnList`/`GetConAttrs`/`CheckOldRunningTxn`/`KillNonFlashbackClusterConn`/内部会话指标）与缺失 Server Prometheus 指标 | 静态 + 集群测试：Unix socket+`auth_socket`、PROXY v1/v2、高并发连接上限、混部 `SIGTERM` 优雅停机无断请求、Global `KILL`、DDL MDL 检查 | **254/301**（+42 函数，另 47 项闭集外登记） | 未开始 |
| **Part 2g** | 灰度切流与彻底退役 PoC 协议层：`--protocol-engine=poc|server` 切换验证并迁全量测试至 `tidb-server`、删 `poc-session` 4 处 `// glue:` 并清理 **全部 5 个 legacy crates**（`poc-server`、`poc-session`、`poc-domain`、`poc-executor`、`tidb-sql`）中全部 `tidb-mysql-protocol` 类型/常量引用后单 PR 删除整包及 `layers.toml`/`Cargo.toml` 登记 | `tools/weekly` + `tools/ab` 全绿；`crates/mysql-protocol` 删除且 `check_layers.py`、全套 CI 脚本与 `converge.py --block D03.1` 通过 | **`254/301`**（0 缺失 / 47 合法闭集排除） | 未开始 |

---

## 待决策跟踪（实施阻塞前确认）

- [ ] **D03.1-D1**：只读节点处理 `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME` 策略（建议 `(a)` 保持 fail-closed `1045`；若选 `(b)` 则只读跳过写计次并登记兼容文档）
- [ ] **D03.1-D2**：`tidb_sm3_password` 非空密码 TLS-only 策略（建议 `(a)` 与 `#534` 一致）与 LDAP 插件延后不引入外部依赖（建议 `(a)`）
- [ ] **D03.1-D3**：将 `--auto-tls` 默认对齐 Go v8.5.8 改为 `false`（建议 `(a)`，解决 `#473`），并确认 `auto-tls` 自签证书沿用 `rcgen` ECDSA P-256（不新引入 `rsa` 依赖）
- [ ] **D03.1-D4**：`tidb_session_token` 与 `EncodeSessionStates`/`DecodeSessionStates` 推迟至 `ADR 0009 Mode 1/4` + `D12.12` 一并启用（建议 `(a)`，若选 `(b)` 则 Part 2b/2d 目标调整为 `256/301`）
- [ ] **D03.1-D5**：Part 2e Zstd 外部依赖选型（§9.1(d)，`Cargo.lock` 尚无 zstd 库）：`(a)`（推荐）批准 Part 2e 引入 `zstd` 依赖交付完整 `zlib` + `zstd`；或 `(b)` 先仅交付零新依赖的 `zlib` 压缩并延后 `zstd`
