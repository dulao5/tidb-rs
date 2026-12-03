# TiProxy 影子读实施简报与技术规格

- **状态**：Round 2 修订稿（2026-12-02，纳入 S2 负责人裁定与 Round 1 架构评审意见，待复审；本文件为规格简报，不含实现代码）。
- **受众**：新接入的两名 TiProxy 代理端工程师（实现人与评审人）、`tidb-rs` 实现人、架构评审人 Lucky，以及 QA 测试套件改造工程师。
- **验证源码基线**（本文全部文件路径与行号均对照下列锁定源码基线核验）：
  - `tidb-rs`：`d8f20c10`
  - Go TiDB：`v8.5.8`（`8b857efa2`）
  - TiProxy：`dulao5/tiproxy`（`8940281`，文中简记 `TP`）
- **关联文档**：[项目宪章](../../CONSTITUTION.md)、[协作规范](../../CLAUDE.md)、[流量接入 ADR（ADR 0009）](../../docs/adr/0009-traffic-entry.md)、[连接与协议规格（D03.1）](../D03.1-server/spec.md)、[权限检查与认证规格（D04.1）](../D04.1-privilege/spec.md)、[Domain 同步规格（D06.5）](../D06.5-domain/spec.md)、[集群成员与读时间戳规格（N11）](../exceptions/N11-cluster-readts/spec.md)、[可观测性规格（N9）](../exceptions/N9-observability/spec.md)、[sysbench 只读纵向切片计划（VS2）](../VS2-sysbench-readonly/plan.md)、[结果比较规格](../../docs/testing/result-comparison.md)。

---

## 0. 本文所用项目 ID 术语表

> 规范要求（按 `CLAUDE.md` 规则 5）：每次引入项目编号均以平白中文说明含义；下列编号仅用于任务定位与规格交叉引用，**严禁出现在任何拟定的 Rust/Go 标识符、配置键、环境变量或文件名中**。

| ID | 含义 |
|---|---|
| `D00.3` | 运行时日志结构化与版本横幅规格块 |
| `D03.1` | MySQL 连接与线协议块（`crates/server`，对应 Go `pkg/server`） |
| `D03.1-D4` | `D03.1` 规格第 4 号负责人决策项（`tidb_session_token` 与 `SessionStates` 编解码启用时机） |
| `D03.2` | HTTP 状态端口与 gRPC 管理服务块 |
| `D04.1` | 权限检查与认证插件块（`crates/privilege`） |
| `D05.2` | 会话变量与 `SessionStates` 数据结构块（`crates/sessionctx`） |
| `D05.3` | 会话主流程与生命周期块（`crates/session`） |
| `D05.4` | 会话事务管理器与隔离级别读 TS 提供者块（`crates/sessiontxn`） |
| `D06.3` | `InfoSchemaV2` 与按时间戳版本缓存块（`crates/infoschema`） |
| `D06.4` | 表抽象与临时表接口块 |
| `D06.5` | Domain 同步与拓扑注册块（`crates/domain`） |
| `D06.6` | `INFORMATION_SCHEMA` 系统表查询块 |
| `D10.1` / `D10.2` | 物理计划算子表示与最优路径搜索块（`crates/planner`） |
| `D12.12` | 管理与简单语句执行器块（`SET` / `SHOW` / `EXPLAIN` / `BEGIN` 等） |
| `D13.1` | 实例级计划缓存与预处理执行计划块 |
| `D13.2` | 会话级 SQL Binding 管理模块 |
| `N0` | crate 依赖分层契约与秩次边界（禁止循环与跨层泄漏） |
| `N1` | 物理计划不可变与 `Arc` 树共享架构例外 |
| `N2` | 会话上下文载体与并发拆分架构例外 |
| `N8` | 系统变量注册表例外 |
| `N9` | 统一语句执行记录（`StmtExecRecord`）与可观测性例外 |
| `N11` | 集群成员、Schema 同步、读时间戳与显式只读事务例外 |
| `N11 D11` | `N11` 第 11 号暂定边界：`tidb_rc_read_check_ts = ON` 明确返回 `1235`（非 `blocked-by:` 桩错） |
| `N13` | 共享元数据不可变规则例外 |
| `VS2` | 第二条纵向切片（`sysbench oltp_read_only` 全量严格模式端到端） |
| `VS2-01` | `VS2` 第 1 项：将主库物理建表与主键/唯一键元数据（`Schema::Keys`）接入规划层 |
| `VS2-07` | `VS2` 第 7 项：新栈只读 `EXPLAIN` 计划渲染与执行 |
| `VS2-08` | `VS2` 第 8 项：移除 `PocStorage` 并将 Schema 同步默认切流至 `domain` |
| `VS2-09` | `VS2` 第 9 项：新栈只读显式事务（文本及预处理 `BEGIN`/`COMMIT`/`ROLLBACK`） |
| `ADR 0009` | 流量接入与灰度路由器架构决策记录（[0009-traffic-entry.md](../../docs/adr/0009-traffic-entry.md)） |
| `ADR 0010` | 分层编译不变量与依赖秩次架构决策记录 |
| `R19` / `R20` | 偏差台账裁定：禁用预处理首轮列缓存，每次 `EXECUTE` 重算结果行与列元数据 |
| `R29`–`R32` | 偏差台账裁定：`SELECT` 表/列/`_tidb_rowid`/缺表探测权限修复与 Go 行为差异 |
| `R40` | 偏差台账裁定：`tidb_auth_token` 基于 `ring` 支持主流算法，P-521 / `ES512` 按 fail-closed 处理 |
| `R44` | 偏差台账裁定：`tidb_replica_read = 'learner'` 显式拒绝返回 `1235` |
| `T1` | 结果比较容差：1235 带 `blocked-by:` 边界桩或原型固定不支持文案计为 `unsupported`（不计为不一致） |
| `X` | 永久不移植集合（DDL 写入、DML 写路径等） |

---

## 1. 范围、背景、非目标、前置条件与三仓分工

### 1.1 目标与负责人已决前提（`#609 Q2 / Q6`，2026-12-01）

1. **首个真实落点为 QA CI 影子读**：拓扑为 `app → TiProxy → {tidb-go v8.5.8, tidb-rs}`。应用只感知 `tidb-go v8.5.8` 的结果；TiProxy 将只读语句的语义上下文、读时间戳与结果摘要异步旁路给 `tidb-rs`，由 `tidb-rs` 在同一快照时间戳复跑、计算摘要并沉淀不一致诊断，**绝不把 `tidb-rs` 的任何结果或故障返回给应用**。
2. **两阶段获取读时间戳（零改应用、Phase 1 零改 Go）**：
   - **Phase 1（临时方案，`SELECT @@tidb_last_query_info` 事后取 TS）**：在**零改动 Go TiDB v8.5.8**、**零改动应用代码**的前提下，TiProxy 在可比对查询完成后按需读取主 Go 连接的 `@@tidb_last_query_info`，抽取该语句实际使用的快照时间戳并喂给 `tidb-rs` 重放比对；专门针对其副作用与 `MaxTS` 限制提供严格保护与分类（见 §2.4）。
   - **Phase 2（目标方案，对齐 `ADR 0009` D1/D2）**：TiProxy 接入合批 PD TSO 客户端，在语句到达后立即取 TSO 并通过一次性隐藏会话变量注入 `tidb-go`（强制接管并压制 `MaxTS` 与低精度 TSO），同时传同一 TS 给 `tidb-rs`，消除额外往返、避免污染“上一条语句”会话状态，并闭合高并发写下的 `MaxTS` 假不一致窗口。
3. **提前解冻 `SET SESSION_STATES` 与 `tidb_session_token`（修订连接与协议块第 4 号决策 `D03.1-D4`）**：`#609 Q2` 明确将该能力从无限期延后前移至本切片，供 TiProxy 建立影子连接及事务边界重同步会话状态使用（对连接与协议规格 `D03.1` 与权限和认证规格 `D04.1` 的同步修订见配套变更）。

### 1.2 非目标

- **不改变线上写路径**：TiProxy 主池严格保持只向 Go TiDB 转发写操作、DDL、锁读与管理修改语句；`tidb-rs` 不引入任何写路径。
- **不向应用暴露或切换 `tidb-rs` 结果（非 `ADR 0009` 模式 4）**：即使 Go TiDB 返回错误或超时，也不由 `tidb-rs` 顶替应答。
- **不要求在 Phase 1 同时支持 `tidb-rs` 对外迁出（`SHOW SESSION_STATES`）**：Phase 1 影子读只需 `tidb-rs` 接收会话迁入（验证 `tidb_session_token` + 执行 `SET SESSION_STATES`）；`SHOW SESSION_STATES` 与令牌签发（`CreateSessionToken`）在面向模式 4 分流的后续阶段或配置了私钥时补齐。
- **不修改 TiDB/MySQL 客户侧事务语意**：Shadow 链路严格异步非阻塞，队列满直接丢弃影子任务并计数，绝不因 `tidb-rs` 变慢或宕机而反压客户端。

### 1.3 硬性前置条件

| 前置项 | 适用范围 | 现状与约束说明 |
|---|---|---|
| **`#582` 字节级 SQL 解析**（`#609 Q6` 硬门禁） | QA 影子读上线前必须完成 | 当前 `crates/server/src/conn.rs:1932` 调用 `InputDecoder::decode_input_strict_cow`（`crates/server/src/util.rs:105-116`），先将整条 SQL 负载严格解码为 UTF-8 `&str` 再入 `tidb-parser`。含非 UTF-8 字节串字面量（`gbk`/`latin1`/`binary` 混合字面量）的 QA 测试会提前拒错；必须完成 `#582` 方可将 QA 全套影子读切为阻塞门禁。 |
| **新栈协议服务器切流**（连接与协议块 `D03.1` 第 2g 部分 / `#596`） | Phase 1 全量 | `crates/poc/server` 默认 `--protocol-engine=server` 已就绪，流式 `write_result_set` 与二进制预处理参数已归 `crates/server`（`DEFAULT_CAPABILITY` 在 `crates/server/src/server.rs:78-93` 已宣告 `ClientDeprecateEOF` / `ClientPluginAuth` / 压缩位，满足 TiProxy `TP pkg/proxy/backend/authenticator.go:24,83-90` 后端能力校验）。 |
| **`VS2-08`（Domain Schema 同步切换，过 70 万表门控）** | 显式只读事务影子读与生产规模前置 | 切换 `--schema-sync-engine=domain` 并移除 `PocStorage`，启用双栈 MDL 上报与控制面隔离（`specs/VS2-sysbench-readonly/plan.md:25,36`）。`autocommit=1` 影子读可先于 `VS2-09`（只读显式事务任务）并行联调，但必须等待 `VS2-08` 达成大规模元数据稳定性要求。 |
| **`VS2-09`（只读显式事务）** | 显式 `BEGIN`/`COMMIT` 事务内影子读 | 当前未接通前，`BEGIN`/`START TRANSACTION` 与 `autocommit=0` 事务内执行会落在 PoC 或受限；`VS2-09` 落地后，TiProxy 方可将非脏（纯读）显式事务内的 `SELECT` 同步至 `tidb-rs` 重放（`specs/VS2-sysbench-readonly/tasks.md:37`）。 |

### 1.4 跨三仓工作流切分

| 工作流 | 负责仓库与受众 | 核心交付边界 |
|---|---|---|
| **Workstream A（TiProxy）** | `dulao5/tiproxy`（TiProxy 实现人 + 评审人） | 拓扑发现写安全强制过滤与影子池管理（当主 Go 节点仍为未合入上游 PR `72996` 的旧版 `< v8.5.9` 且配置 ECDSA 证书时，不将其视作可向 `tidb-rs` 影子迁移目标；主 Go 节点合入 PR `72996` 后 ECDSA 与 RSA/Ed25519 全部互通）；基于 `tidb/pkg/parser` 复用的逐语句/逐命令分类、`psIDMapping` 与 `lastBoundParamTypes` 缓存改写（`new_params_bound_flag = 1`）；影子会话 `SHOW SESSION_STATES` + `tidb_session_token` + `COM_RESET_CONNECTION` + `SET SESSION_STATES` 重同步与漂移钉死；`ShadowReadTsProvider`（Phase 1 `last_query_info` + 可选 PK/UK 跳过 / Phase 1' `unpinned_fresh` + Phase 2 `pd_injected`）；流式 `SHA-256` 双摘要（含条件列结束 `EOF` 跳过、全分片解码、中途 `ERR`、错误消息摘要）；有界非阻塞异步旁路队列与包体长度上限保护。 |
| **Workstream B（`tidb-rs`）** | `dulao5/tidb-rs`（`tidb-rs` 实现人 + 评审人 Lucky） | **B1**：`tidb_session_token` 认证（仅证书验签，按公钥类型/曲线与 RSA 签名算法派发，覆盖 RSA / Ed25519 / 固定 `SHA-256` ECDSA 全曲线 `P-256`/`P-384`/`P-521` 与 `hostname` 账号绑定，详见 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md)）+ `ControlRuntime` 证书重载、落在新栈 `crates/server` 的 `GET /config`（PoC 仅保留 2 行转发）、`SET SESSION_STATES` 解析/执行/状态恢复（含预处理 DML 墓碑占位与非空 `bindings` 边界桩）。**B2**：`ReadTsSource::External(u64)` 只读路径（`N11 §4.4`）、区分 `u64::MAX` / `0`、DDL 漂移与 Schema 同步滞后（`skipped_schema_lag`）及 `9006` 分类。**B3**：165 字节 `COM_SHADOW_EXEC` 线协议信封、流式旁路 `DigestPacketSink`（含全行排序单调性流式校验）、`PhysicalPlanRef` 计划感知分类（严格 `both_error` 三元组与 `rulings.toml` 对齐）、与 `N9` 统一的 `StmtExecRecord` / JSONL / Prometheus / 新栈 `GET /shadow/mismatches` 诊断输出。 |
| **Workstream C（QA 测试套件）** | QA 测试仓库分支（QA 测试工程师） | **Phase 1 影子读零应用改造**：QA 现有 `autocommit=1` 读与普通显式事务无需加任何 SQL 标记即可被 TiProxy 影子化。QA 工作流职责包括：(1) 部署 `app → TiProxy → {tidb-go, tidb-rs}` CI 拓扑并分发共享 `session-token-signing-cert`（针对未合入上游 PR `72996` 的 Go `v8.5.8` 主节点，混合集群与 QA 使用 RSA 或 Ed25519 证书——因为 `tidb-rs` 按负责人 2026-12-03 批示无条件拒绝旧版未哈希原始 JSON ECDSA 令牌；主 Go 节点升级至含 PR `72996` 的修复版本后，ECDSA `P-256`/`P-384`/`P-521` 同样完全互通）；(2) 在 Phase 1 `last_query_info` 模式下，对紧跟普通 `SELECT` 后显式断言 `FOUND_ROWS()`、`@@last_plan_from_cache`、`@@last_plan_from_binding` 或 `@@tidb_last_query_info` 的用例配置排除、改用 Phase 1'（`ts-mode = "unpinned_fresh"`）或升至 Phase 2；(3) 若 QA 覆盖显式只读标记或模式 4 验证，按 `ADR 0009 D6` 使用 `BEGIN /*T![tidb_rs_read_only] READ ONLY */`（注意 `mysql` CLI 需传 `--comments` / `-c` 防剥离）；(4) 在用例尾部读取 `tidb-rs` `/metrics` 与 `/shadow/mismatches` 作为 CI 门禁断言。 |

---

### 1.5 关键源码冲突与对账：拓扑发现与 `/config` 端点

> **实测高危发现（开工前必须消除的线上写路由风险）**：按现行默认代码直接拉起 `dulao5/tiproxy` 连接 `tidb-rs` 集群，**TiProxy 会把只读节点 `tidb-rs` 放进主路由池并分发写事务连接！**

#### 1.5.1 拓扑前缀与角色标签冲突对账

1. **`tidb-rs` 现行实现（已遵循 `D06.5` 决策 `D1`）**：
   - 默认配置 `crates/base/src/config/defaults_gen.rs:282` 中 `skip_register_to_dashboard = false`（通过 `crates/poc/server/src/main.rs:910` 传入 `SyncConfig`，`crates/poc/domain/src/sync.rs:102-104,163` 及 `crates/domain/src/domain.rs:112,269,394,1766-1772`、`crates/domain/src/infosync.rs:1617-1628`）；
   - 启动时默认向 etcd `/topology/tidb/<ip>:<listening_port>/{info,ttl}` 写入拓扑，并在 `crates/domain/src/infosync.rs:1589-1592` 强制注入 **`labels: {"role": "read-only"}`**（不可被普通 label 覆盖）。
2. **`dulao5/tiproxy`（`8940281`）现行实现（无只读隔离）**：
   - `TP pkg/manager/infosync/info.go:33-37,257-318` 中的 `GetTiDBTopology` 直接前缀扫描 `/topology/tidb/` 与 `/keyspaces/tidb/.../topology/tidb/` 的**全部条目**；
   - `TP pkg/balance/observer/backend_fetcher.go:49-62` 原样把全部节点交给 `ScoreBasedRouter`；
   - `TP pkg/balance/router/router_score.go:74-85,296-378` 的路由规则仅支持 `MatchAll`、`MatchClientCIDR`、`MatchProxyCIDR`、`MatchPort`，**不存在按 `role=read-only` 剔除只读节点的硬规则**；而 `TP pkg/balance/factor/factor_label.go:37-75` 的 `FactorLabel` 仅在用户显式配置了 `balance.label-name` 且 TiProxy 自身也有对应 `labels` 值时才会给出权重隔离（未配即混流）。
3. **与 `ADR 0009 D3` 的矛盾及统一对账方案**：
   - `specs/D06.5-domain/spec.md:237-241` 已将 `D1`（写 `/topology/tidb` + `"role": "read-only"`）定为默认行为（便于 TiDB Dashboard 与 `information_schema.cluster_info` 直接可见）；而更早的 `docs/adr/0009-traffic-entry.md:227`（D3 建议）曾建议写入独立前缀 `/topology/tidb-rs/<ip>:<port>/{info,ttl}`。
   - **强制代码防呆不变量（无论负责人最终选哪种发现协议，TiProxy 侧都必须无条件落地）**：
     - TiProxy 的主路由抓取器（`TP PDFetcher.GetBackendList` 及其路由分组前置过滤）**必须无条件排除所有满足 `labels["role"] == "read-only"` 的节点，绝不依赖运维手工配置 `balance.label-name`**；若主路由池只剩只读节点，应返回 `ErrNoBackend`，严禁将普通写连接回退到 `tidb-rs`。
   - **两条可兼容发现方案（待 §4.3 由负责人拍板确认）**：
     - **方案 1（推荐 — 保留 `D06.5 D1`，TiProxy 按标签分流双池）**：`tidb-rs` 继续默认写入 `/topology/tidb/<ip>:<port>/{info,ttl}` 并携带 `labels["role"] == "read-only"`；TiProxy 新增 `TopologyPoolClassifier`，将 `/topology/tidb/` 下 `labels["role"] != "read-only"`（且非仅影子后缀）的实例加入主路由池，将 `labels["role"] == "read-only"` **以及**可能存在的 `/topology/tidb-rs/` 实例仅加入独立的 `ShadowBackendPool`。该方案不破坏 Dashboard 展示、无需改 `tidb-rs` 默认配置，且同时向后兼容 `/topology/tidb-rs/`。
     - **方案 2（回归 `ADR 0009 D3` 独立前缀）**：`tidb-rs` 改为写 `/topology/tidb-rs/<ip>:<port>/{info,ttl}`（或仅对 TiProxy 关闭 `/topology/tidb/` 写入），同时 TiProxy 仍保留主池 `labels["role"] != "read-only"` 防呆过滤。
   - **QA CI / 无动态拓扑环境兜底**：TiProxy 配置支持静态覆盖字段 `[shadow]` `backends = ["127.0.0.1:27001"]`（不依赖 etcd 也可直连指定 `tidb-rs` 实例）。

#### 1.5.2 `GET /config` 状态端口端点缺口

- **Go 与 TiProxy 现状**：Go TiDB `pkg/server/http_status.go:246-248` 暴露 `GET /config`，序列化 `config.Config` JSON（其中 `pkg/config/config.go:608-609` 含 `"security": {"session-token-signing-cert": "..."}`）。TiProxy `TP pkg/balance/observer/health_check.go:36,45-51,99,187-222` 每隔 `checkSigningCertInterval`（1 分钟）轮询 `GET /config`（解析 JSON `backendHttpConfigRespBody.Security.SessionTokenSigningCert`，标签 `security.session-token-signing-cert`），**仅当该字段非空时才把 `bh.SupportRedirection` 保持或置为 `true`**；若返回 200 JSON 且字段为空，line 221 立刻置 `SupportRedirection = false` 并禁止该节点的令牌鉴权迁移；若返回 404，line 213 `httpCli.Get` 返回非 200 错误并提前退出，导致 `SupportRedirection` 沿用初始默认值 `true` 而误判！
- **`tidb-rs` 现状缺口**：`crates/base/src/config/types_gen.rs:1557-1558` 与 `crates/base/src/config/defaults_gen.rs:119-120` **已经定义了 `session_token_signing_cert` / `session_token_signing_key`**（JSON 标签 `session-token-signing-cert` / `session-token-signing-key`），但 `crates/poc/server/src/status.rs:687-720` 目前对 `/config` 返回 **`404 page not found`**（甚至 `crates/poc/server/src/status.rs:1229` 的单测直接把 `/config` 当作期望 404 的路径）。
- **必须补齐（遵守 `#609 Q5` PoC 冻结原则）**：按 `CLAUDE.md` 规则 13，不在 `crates/poc` 新增业务特性——**在新栈 `crates/server`（如 `crates/server/src/http_status.rs`，为后续 `D03.2` 铺路）实现 `GET /config` 的脱敏 JSON 序列化与处理逻辑**（仅输出合法 JSON 对象 `{"security": {"session-token-signing-cert": "<path>", ...}}` 及基础只读配置字段，**严禁在 `/config` 明文暴露私钥、密码或内部凭据路径之外的敏感字段**）；`crates/poc/server/src/status.rs` 仅保留一行路由分派（`(&Method::GET, "/config")` 2 行轻量转发调用新栈处理函数），直至 `D03.2` 整体退役 PoC 状态端口，并同步更新 `crates/poc/server/src/status.rs:1229` 的 404 断言清单。

---

## 2. TiProxy 侧设计（`dulao5/tiproxy` @ `8940281`）

### 2.1 服务发现隔离、影子池与健康检查

1. **双池分离（`observer` / `router` 扩展）**：
   - 主路由观测器 `PrimaryObserver`：向 `ScoreBasedRouter` 提供主 Go TiDB 后端，必须过滤掉 `Labels["role"] == "read-only"` 与 `/topology/tidb-rs/` 节点。
   - 影子观测器 `ShadowObserver`：采集 `Labels["role"] == "read-only"`（及可选 `/topology/tidb-rs/` 或静态配置 `[shadow].backends`）形成只读节点列表，通过 `GET /status`（HTTP `200` 准入，`500` 立即摘除，`TP health_check.go:158-185`）、SQL 端口探活（`TP pkg/proxy/net/mysql.go:481` `CheckSqlPort`）及 **`GET /config`** 验证 `security.session-token-signing-cert` 非空。
   - **选主/选节点策略**：客户端首次触发影子连接时，从健康的 `ShadowObserver` 池按最小活跃影子连接数/同 AZ（`Local`）优先选取一个 `tidb-rs` 实例；若无健康影子实例、目标不健康、或主 Go 节点为未合入上游 PR `72996` 的旧版 `< v8.5.9` 且配置了 ECDSA 签名证书（不具备向 `tidb-rs` 影子迁移能力），**立即跳过影子转发，主链路毫发无损**。

### 2.2 逐语句/逐命令分类与路由规则

#### 2.2.1 禁止继续依赖现有手写浅词法器

实测 `TP pkg/util/lex/lex.go:21-76` 存在以下结构性缺陷，直接用于影子/路由分流会产生静默误判：
- 将所有 `/* ... */` 视作纯注释跳过（`lex.go:31-37,53-55`），无法识别 TiDB 条件注释 `/*T![...] ... */` 或优化器 Hint `/*+ ... */`；
- 不识别 `#` 单行注释与反引号标识符 `` `...` ``，遇到 `SELECT /*#...*/` 或 `# comment\nSELECT 1` 会错判首词；
- `TP pkg/util/lex/filter.go:56-101` 的 `IsReadOnly` 未排除 `FOR SHARE` / `LOCK IN SHARE MODE`、`SELECT ... INTO`、用户变量赋值 `@v := ...`、多语句混写（`; INSERT ...`）以及 `LAST_INSERT_ID()` / `FOUND_ROWS()` 等会话状态函数。

**设计要求**：`TP go.mod:25` **已经直接依赖 `pkg/parser`**（且 `TP pkg/proxy/backend/backend_conn_mgr.go:22`、`TP pkg/util/lex/filter.go:9` 均已调用）。新增的 `shadow.Classifier` 应对 `COM_QUERY` 与 `COM_STMT_PREPARE` 使用真实词法器/解析器（先用 `parser.New()` 按连接当前 `sql_mode` 如 `ANSI_QUOTES` / `PIPES_AS_CONCAT` 解析：多语句或复杂语法按 AST 节点精确分类，无需整套手写正则；且对经 `param_types` 改写后的请求，若包体长度 `len(payload) > min(streamingForwardThreshold, sessionMaxAllowedPacket) - 165`，直接跳过不包装，防止前置 165 字节 `COM_SHADOW_EXEC` 头后在 `tidb-rs` 超出 `max_allowed_packet`）。注意这只是 TiProxy 侧的**粗分类**（确定是否同步/旁路）；`tidb-rs` 侧在规划后会做包含物理计划、函数确定性及 `blocked-by` 的**细分类**（`ADR 0009 §3.2`）。

#### 2.2.2 全命令与全语句行为矩阵

| 类别 | 具体命令 / SQL 形态 | 主连接（Go TiDB） | 影子连接（`tidb-rs`） | 状态 / 漂移 / 备注 |
|---|---|---|---|---|
| **A. 影子执行并比对** | 1) `autocommit=1` 且 `!inTxn` 的只读 `SELECT`（无锁子句、无 `INTO`、无 `:=`、无副作用/节点函数）<br>2) `autocommit=1` 下的对应预处理 `COM_STMT_EXECUTE`（未启用游标与 `LongData`）<br>3) **显式只读事务内读**（在 `VS2-08` Domain 同步切换与 `VS2-09` 只读显式事务就绪且当前事务无写、非 `dirty` 时）：纯读 `SELECT` / `COM_STMT_EXECUTE`<br>4) `EXPLAIN`（可选配置 `shadow.include-explain`，默认 `false`，待只读 `EXPLAIN` 项 `VS2-07` 落地后开启） | 正常执行并实时流式返回应用；按 §2.4 获取 `readTS`（支持 Phase 1 `last_query_info`、可选 AST 单表 PK/UK 跳过、Phase 1' `unpinned_fresh` 或 Phase 2 `pd_injected`），按 §2.6 流式算摘要 `g` | 异步队列投递信封 `(stmt/execute [始终改写为 new_params_bound_flag=1], ts, g)`；`tidb-rs` 复跑比对，仅返回 1 个紧凑 OK | 排除含 `FOR UPDATE` / `FOR SHARE` / `LOCK IN SHARE MODE`、`INTO OUTFILE/DUMPFILE/var`、`@v :=`、节点相关表（见 C 类）、以及 `LAST_INSERT_ID()`/`FOUND_ROWS()`/`ROW_COUNT()`/`CONNECTION_ID()`/`@@tidb_*` 等查询。 |
| **B. 仅镜像会话状态（不比对结果）** | • `COM_INIT_DB (0x02)`、`USE <db>`<br>• 会话级 `SET`（`SET NAMES`/`CHARACTER SET`/`SET @u=...`/`SET autocommit=...`/`SET SESSION ...`/`SET TRANSACTION ...`）<br>• `PREPARE <name> FROM ...` / `DEALLOCATE PREPARE`<br>• `COM_STMT_PREPARE (0x16)` / `COM_STMT_CLOSE (0x19)` / `COM_STMT_RESET (0x1a)`<br>• `COM_RESET_CONNECTION (0x1f)`、`COM_CHANGE_USER (0x11)`<br>• 显式事务边界 `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK`（含文本及已预处理的 `BEGIN`/`COMMIT`/`ROLLBACK`） | 正常转发 Go 并更新 `CmdProcessor` 状态（`StatusInTrans`、事务写标记、`max_allowed_packet` 等） | 按序投递至影子连接执行（仅检查/同步状态，不做结果摘要比对）；`COM_STMT_PREPARE` 记录 `psIDMapping`；`COM_CHANGE_USER`/`COM_RESET_CONNECTION` 清除映射、`lastBoundParamTypes` 与脏标；`COMMIT`/`ROLLBACK` 重置 `txnDirtySkipShadow` | 若非关键 `SET` 在 `tidb-rs` 失败（如未支持的实验 sysvar），记告警并将 `sessionDirtyNeedsResync = true` 暂停比对直到下次 **`COM_RESET_CONNECTION` → `SET SESSION_STATES`** 重建；若发生致命连接断连则关闭影子连接并下次延迟重连。 |
| **C. 仅主连执行（绝不影子化）** | • `INSERT`/`UPDATE`/`DELETE`/`REPLACE`/`LOAD DATA`/一切 `DDL`/`ANALYZE`/`IMPORT`/`ADMIN`/`FLUSH`/`GRANT`/`REVOKE`/`KILL`/`SHUTDOWN`<br>• 多语句中含任意写语句、或 `COM_QUERY` 含多条语句时（Phase 1 首期对多语句默认不影子或仅镜像 `SET`）<br>• `COM_STMT_SEND_LONG_DATA (0x18)`、`COM_STMT_FETCH (0x1c)`、带 `CursorTypeReadOnly` 标志的 `EXECUTE`<br>• 载荷长度 `len(payload) > min(streamingForwardThreshold, max_allowed_packet) - 165`（`streamingForwardThreshold = pnet.MaxPayloadLen` `16 MiB - 1`；经 `param_types` 改写后复核）的流式超大包<br>• `SHOW ...`、`INFORMATION_SCHEMA.*`、`METRICS_SCHEMA.*`、`PERFORMANCE_SCHEMA.*`、`PROCESSLIST`、节点状态函数（`CONNECTION_ID()`、`FOUND_ROWS()`、`ROW_COUNT()`、`LAST_INSERT_ID()`、`@@tidb_*`、`@@warning_count`、`@@last_plan_from_cache`）<br>• **同一显式事务内出现过任何写或锁操作后的所有后续读** | 正常执行并流式返回应用 | **不转发、不比对**；如为显式事务内写/锁语句，立即置位 **`txnDirtySkipShadow = true`**（直到该事务 `COMMIT`/`ROLLBACK`） | **原因**：事务内写后 Go 读可见未提交 membuffer 而 `tidb-rs` 不可见；游标/`LongData`/超大包需避免 `psID`、OOM 及加封 165B 头后超 `max_allowed_packet`；`SHOW`/`INFORMATION_SCHEMA`/`PROCESSLIST` 属节点本地视图。 |
| **D. 触发漂移钉死（Pinning）与重同步** | • `CREATE [GLOBAL\|LOCAL] TEMPORARY TABLE`<br>• `LOCK TABLES` / `UNLOCK TABLES`<br>• `GET_LOCK(...)` / `RELEASE_LOCK(...)` / `RELEASE_ALL_LOCKS()`（advisory lock）<br>• 含用户变量副作用赋值的读写语句：`SELECT ... INTO @v`、`SELECT @v := ...`、`DO @v := ...`<br>• 影子连接侧状态同步失败或队列丢弃了 B 类状态更新命令 | 正常在 Go 执行 | 立即置位 `sessionPinnedOrDirty` 并停止比对：<br>• 若是 `SELECT ... INTO @v` / `:=` 或队列丢失 B 类命令：在**下一个事务结束边界（`finishedTxn()`）** 后台对 Go 执行一次 `SHOW SESSION_STATES`，随后在已有影子连接上**必须先发 `COM_RESET_CONNECTION (0x1f)` 清空残留 `stmts`/变量，再执行 `SET SESSION_STATES`** 解除脏标，并把 `psIDMapping` 重置为恒等映射、清空 `psBlocked`、刷新 `lastBoundParamTypes`（若返回 `1235 blocked-by:D13.2` 提示存在非空 session bindings，则维持 `sessionPinnedOrDirty` 暂停比对）；<br>• 若是临时表 / `LOCK TABLES` / `GET_LOCK`：与 Go `pkg/session/session.go:4676-4689` 对齐（Go `SHOW SESSION_STATES` 本身即报错 `8146` 拒绝迁移），保持暂停影子，直到 `DROP TEMPORARY TABLE` / `UNLOCK TABLES` / `RELEASE_LOCK` 后恢复（验证 `SHOW SESSION_STATES` 通过并走上述重置序列），或直到 `COM_RESET_CONNECTION` / `COM_CHANGE_USER` 后重建影子会话。 | 与 `ADR 0009 §3.5` 及 Go `8146` 规则完全自洽：临时表、表锁与咨询锁期间会话天然不可跨节点一致；先 `COM_RESET_CONNECTION` 再 `SET SESSION_STATES` 彻底根除旧预处理语句和旧变量残留。 |

### 2.3 影子连接初始化、`psIDMapping`、`param_types` 改写与状态重同步

1. **延迟建立影子连接（零阻塞主握手）**：客户端首连接握手（`TP pkg/proxy/backend/authenticator.go:99-284`）完全只与 Go TiDB 交互。当客户端首次出现 A 类或非平凡 B 类操作且本会话未被钉死时，异步协程（**不阻塞客户端请求**）完成以下步骤建立影子连接：
   - 对主 Go 连接**（必须先确保 `finishedTxn()` 且仅当主连接持有 `processLock` 短窗口内，避免与用户下发命令交叉）**执行一次 `SHOW SESSION_STATES`（复用 `TP pkg/proxy/backend/backend_conn_mgr.go:592-603`）；
   - 若 Go 返回 `8146`（临时表/锁/活跃事务）或 token 为空，放弃本次附着并在下一个空闲事务边界重试；
   - 否则拨号健康的 `tidb-rs` 实例，复用 `TP pkg/proxy/backend/authenticator.go:352-384` 的 `handshakeSecondTime(..., sessionToken)`（使用 `AuthTiDBSessionToken`）及 `initSessionStates(shadowIO, sessionStates)`（`TP backend_conn_mgr.go:583-590`）；
   - 初始化时从 `SessionStates` JSON 解析出初始 `PreparedStmts` 表（Go `SET SESSION_STATES` 在 `driver_tidb.go:494-496` 严格保留原 `stmtID`，因此初始时 `psIDMapping[id] = id` 且初始化 `lastBoundParamTypes[id] = PreparedStmts[id].ParamTypes`、`numParams[id]`，复用 `TP pkg/sqlreplay/sessionstates/sessionstates.go:15-44` 与 `TP pkg/sqlreplay/conn/conn.go:290-292`）。
2. **已有影子连接的原位重同步（In-place Resync，强制前置 `COM_RESET_CONNECTION`）**：
   - 当影子连接已经打开但进入 `sessionDirtyNeedsResync` 或从 `sessionPinnedOrDirty` 恢复时，TiProxy 在下一事务结束边界（`finishedTxn()`）拉取主连 `SHOW SESSION_STATES` 后，**禁止直接对已有连接发送 `SET SESSION_STATES`**（否则此前在影子连接创建但未出现在新 `PreparedStmts` 中的预处理语句、已删除的用户变量以及旧系统变量修改会继续残留）；
   - **强制序列**：(1) 先在既有影子连接发送 **`COM_RESET_CONNECTION (0x1f)`**（无新建 TCP/TLS/`tidb_session_token` 握手开销，在 `tidb-rs` 端完整清空 `TiDBContext.stmts`、`prepared_stmts`、`prepared_stmt_name_to_id`、`user_vars` 与 `system_vars` 并保留登录用户与默认库）；(2) 再发送 `SET SESSION_STATES '<json>'`；(3) 将 `psIDMapping` 全部重置为恒等映射（`psIDMapping[id] = id` 遍历新 `SessionStates.PreparedStmts`）、清空 `psBlocked`、并用 `SessionStates.PreparedStmts[id].ParamTypes` 刷新 `lastBoundParamTypes`。
3. **后续预处理 ID 映射（`psIDMapping`）与 `param_types` 缓存改写（防止丢包参数错位）**：
   - **Go 预处理参数类型缓存机制与丢包风险**：Go `pkg/server/conn_stmt.go:206-213` 与 `pkg/server/conn_stmt_params.go:46-49` 规定：仅当客户端在 `COM_STMT_EXECUTE` 中置位 `new_params_bound_flag = 1` 时，包内携带 `ParamTypes` 并由服务端缓存（`stmt.SetParamsType(paramTypes)`）；后续携带 `new_params_bound_flag = 0` 的 `COM_STMT_EXECUTE` 不再带类型字节，直接复用服务端上次缓存的 `ParamTypes`。若影子通道因 `queue_full`、`warning_count > 0` 保护、采样或排除规则丢弃了首条（或换绑了类型的）`new_params_bound_flag = 1` 执行包，而后续 `new_params_bound_flag = 0` 执行包被送往 `tidb-rs`，`tidb-rs` 将因缺失或过时的 `ParamTypes` 报 `ErrMalformPacket` 或错解参数（如回退为 `TypeBlob`）！
   - **TiProxy 强制防错位设计**：
     - TiProxy 在主连接侧为每条预处理语句维护 `numParams[primaryStmtID]`（来自 `COM_STMT_PREPARE` OK 响应或 `SessionStates`）与 `lastBoundParamTypes[primaryStmtID]`（初始来自 `SessionStates.PreparedStmts[id].ParamTypes`，每当主连观察到 `new_params_bound_flag == 1` 时即刻刷新保存）；
     - 无论原包是 `new_params_bound_flag == 1` 还是 `0`，**凡发往 `tidb-rs` 的影子 `COM_STMT_EXECUTE` 载荷均在 TiProxy 侧重写 `[1:5]` 为 `shadowStmtID`，且当 `numParams > 0` 时一律重写为 `new_params_bound_flag = 1` 并拼入缓存的 `lastBoundParamTypes[primaryStmtID]`**（随后再按 `min(streamingForwardThreshold, max_allowed_packet) - 165` 复检长度）；从而使任意早先执行的丢弃都**绝对不会**引发参数类型失步。
   - **ID 映射与生命周期**：客户端发送新 `COM_STMT_PREPARE` 时，Go 分配 `primaryStmtID`；TiProxy 将原 SQL 与 `primaryStmtID` 投递至影子队列；影子协程执行 `COM_STMT_PREPARE` 收到 `shadowStmtID` 后记录 `psIDMapping[primaryStmtID] = shadowStmtID`（若 `primaryStmtID` 在 Go 失败则不向影子发送；若影子 `PREPARE` 返回 `blocked-by:*` `1235`，记录 `psBlocked[primaryStmtID] = err` 并记 `unsupported` 统计）。收到 `COM_STMT_SEND_LONG_DATA` 或带 `CursorTypeReadOnly` 的 `COM_STMT_EXECUTE` 时，将该语句 ID 标记为不可影子（直到下次 `COM_STMT_RESET` / `COM_STMT_CLOSE`）。

### 2.4 两阶段读时间戳提供者（`ShadowReadTsProvider`）与 Phase 1 深坑规避

TiProxy 内部以统一抽象接口 `ShadowReadTsProvider` 隔离两阶段 TS 获取方式（详细接口见 §4.2）：

#### 2.4.1 Phase 1 临时方案（`LastQueryInfoTsProvider` — 零改动 Go TiDB v8.5.8）

Go `pkg/executor/adapter.go:1681-1711` 在 `FinishExecuteStmt`（`:1609`）调用 `recordLastQueryInfo`，对 `*ast.ShowStmt`（排除 `ShowSessionStates`）、`*ast.ExecuteStmt` 及 `ast.DMLNode`（Go AST 中 `*ast.SelectStmt` 实现 `ast.DMLNode`）将 `SessionVars.LastQueryInfo` 写入 `@@tidb_last_query_info`（`pkg/sessionctx/variable/sysvar.go:271-277`），其 JSON 结构为（对应 Go `session_states.go` 与 Rust `crates/sessionctx/src/sessionstates.rs:32-43`）：

```json
{"txn_scope":"global","start_ts":450000000000000000,"for_update_ts":450000000000000000,"ru_consumption":0,"error":""}
```

逐行核查 Go v8.5.8 源码后，Phase 1 存在以下 **4 个关键深坑与刚性对策**：

1. **深坑 1 — `SELECT @@tidb_last_query_info` 的会话状态覆写、RTT 延迟与 Go 指标翻倍**：
   - **Go v8.5.8 实测机制**：在主 Go 连接上紧随用户语句执行 `SELECT @@tidb_last_query_info`，会依次经过 `ResetContextOfStmt`（`pkg/executor/select.go:1166-1259`）、`recordSet.Next`（对应 Rust `crates/executor/src/adapter.rs:109-111`）和 `FinishExecuteStmt`（`pkg/executor/adapter.go:1609`）：
     1. `select.go:1171-1174` 仅对 `ShowWarnings` / `ShowErrors` / `ShowSessionStates` 保留先前 warnings，普通 `SelectStmt` 在 `:1248` 替换 `vars.StmtCtx = sc`，导致用户的 **`SHOW WARNINGS` 与 `SHOW ERRORS` 被彻底清空**；
     2. **全量普通 `SELECT` 后的 `FOUND_ROWS()` 均会被破坏（不仅限于 `SQL_CALC_FOUND_ROWS`）**：实测确认在 Go v8.5.8 上，**每条**普通被影子化的 `SELECT`（例如返回 3 行）只要紧跟执行 `SELECT @@tidb_last_query_info`，`recordSet.Next` 在读完最后 0 行块时都会将 **`vars.LastFoundRows` 改写为 `1`（从 `3` 跌落为 `1`）**；
     3. `select.go:1249-1252` 同步覆盖 **`PrevFoundInPlanCache`（`@@last_plan_from_cache`）** 与 **`PrevFoundInBinding`（`@@last_plan_from_binding`）**；
     4. `SELECT @@tidb_last_query_info` 自身也是 `ast.DMLNode`，会在 `FinishExecuteStmt` 时把 `vars.LastQueryInfo` **覆写为 `start_ts = 0`**；
     5. **额外 Go 往返与可观测性翻倍代价**：在 `mgr.processLock` 下同步追加一条 `SELECT @@tidb_last_query_info` 会使闭环负载每条被影子化的语句**增加约 1 次完整 Go RTT**（例如 ~0.5 ms 的点查单次延迟大致翻倍），并且使 Go 侧 **`statements_summary` 计数、慢日志记录与节点 QPS 翻倍**——而对于自动提交 PK/UK 点查，这一整次往返仅仅取回 `u64::MAX`！
   - **诚实可达边界（Phase 1 不夸大保证）**：因为 TiProxy 在转发用户下一条语句前**无法预知**客户端下一步是否会查 `FOUND_ROWS()`、`@@last_plan_from_cache`、`@@last_plan_from_binding` 或 `@@tidb_last_query_info`，**Phase 1（`last_query_info` 模式）无法实现“绝不改变客户端可观测语义”**：
     - TiProxy 直接从刚转发完毕的用户查询末尾 OK / EOF 包中解析 `warning_count`（`!ClientDeprecateEOF` 时见 EOF 包 `[1:3]`, `ClientDeprecateEOF` 时见 OK 包 `flags` 之后 2 字节，均无需额外查询）：**只要 `warning_count > 0`，立即跳过 `SELECT @@tidb_last_query_info` 与该语句的影子比对**（记指标 `tiproxy_shadow_skipped_total{reason="preserve_warnings"}`），这可以可靠保住 `SHOW WARNINGS` / `SHOW ERRORS` / `@@warning_count`；
     - 相比之下，`FOUND_ROWS()`（即便没有 `SQL_CALC_FOUND_ROWS`）、`@@last_plan_from_cache`、`@@last_plan_from_binding` 与 `@@tidb_last_query_info` 在 `last_query_info` 模式下**必然被后续读取覆写**：除了对显式包含 `SQL_CALC_FOUND_ROWS` 的查询跳过读取外，依赖上述变量的 QA 用例必须在 QA 侧配置规则排除、使用下方 **Phase 1'（`unpinned_fresh`）** 或升级至 **Phase 2（`pd_injected`）**。
   - **Phase 1 降本减损两条内置路径（见 §4.3.1 S3/S4）**：
     - **路径 i（AST 单表 PK/UK 点查跳过）**：当 TiProxy 的 AST 分类器结合表键元数据识别出 `autocommit=1`（`!inTxn`）单表主键/唯一键等值点查时（Go 仅会返回 `u64::MAX`），**直接跳过 `SELECT @@tidb_last_query_info`**，以 `read_ts = u64::MAX, ts_pinned = false` 下发影子信封——**0 次额外 Go RTT、0 会话状态破坏、0 Go QPS 翻倍**；
     - **路径 ii（可选 Phase 1'：`ts-mode = "unpinned_fresh"`）**：完全跳过 `SELECT @@tidb_last_query_info`，令 `tidb-rs` 以本地最新快照（`ts_pinned = false`）执行并对比——**全量实现 0 主链 RTT 开销、0 会话状态覆写、0 Go `statements_summary` 膨胀**，非常适合纯读或单写入无并发写窗口的 QA 套件（如 `sysbench oltp_read_only`）。

2. **深坑 2 — 自动提交 `Point_Get`（`MaxTS` 优化）在 `@@tidb_last_query_info` 中上报 `u64::MAX`，而非 `0`！**：
   - **Go v8.5.8 实测机制（已实盘校准）**：
     - `pkg/sessiontxn/isolation/optimistic.go:128-171` 的 `AdviseOptimizeWithPlan` 对满足 `IsPointGetWithPKOrUniqueKeyByAutoCommit`（`pkg/planner/core/common_plans.go:1450-1496`，**仅限无回表 `PointGetPlan`、单点 `PhysicalTableReader` 与单点唯一索引 `PhysicalIndexReader`**——不含普通非唯一二级索引 `IndexReader`）的自动提交查询调用 `forcePrepareConstStartTS(math.MaxUint64)` 并置 `p.optimizeWithMaxTS = true`；
     - 在 Go v8.5.8 上实测确认：`forcePrepareConstStartTS(math.MaxUint64)` 会实际落入 `TxnCtx.StartTS`，因此**所有自动提交 PK 或唯一键 `MaxTS` 点查**在 `@@tidb_last_query_info` 中均明确上报 **`start_ts = 18446744073709551615`（即 `u64::MAX`）与 `for_update_ts = 18446744073709551615`**；
     - 相比之下，非唯一键单值 `IndexReader`、`IN (5,6)` 批量点查（`Batch_Point_Get`）、范围扫描与 `COUNT(*)` 均**获取真实的 PD TSO**（`0 < ts < i64::MAX`）；
     - **只有不读 TiKV 的非 KV 查询**（如 `SELECT 1` / `TableDual`）才在 `@@tidb_last_query_info` 中记录 **`start_ts = 0, for_update_ts = 0`**！
     - 因此，**`0` 与 `u64::MAX` 在 Go `@@tidb_last_query_info` 中是完全可清晰区分的两个值**。
   - **Phase 1 与 Phase 2 明确处置**：
     - **`ts == u64::MAX`（`18446744073709551615`）**：无论来自 `@@tidb_last_query_info` 还是 AST PK/UK 点查跳过优化，TiProxy 均传 `read_ts = u64::MAX` 与 `flags` bit 0 **`ts_pinned = false`**。`tidb-rs` 识别为无锁定 `MaxTS`（注意 §3.2 #3 的非法保留区间 `[i64::MAX as u64 .. u64::MAX)` **不包含 `u64::MAX` 本身**），改用本地最新快照（`MaxTs` / 新 `Tso`）复跑：摘要一致记 **`match_unpinned`**；不一致归为 **`mismatch_unpinned_maxts`**（避免并发写下误报成逻辑 bug），而在纯读/单写者 QA 下仍能精确捕获点查缺陷；
     - **`ts == 0`**：表示 Go 未访问 TiKV。`tidb-rs` 若同样生成非 KV 计划（如 `TableDual`），`External(0)` 可 100% 确定性比对；**若 `tidb-rs` 在 `external_ts == 0` 时却规划出读取 TiKV 的算子**，则绝不能把 `ts = 0` 发给 TiKV，而是以本地快照安全执行并把该物理计划分叉记为 **`mismatch_plan_kv_under_zero_ts`**（§3.2 #1 / §3.3.3）；
     - **Phase 2（`ADR 0009 D1`）根治**：通过向 Go 注入一次性 TSO 压制 `MaxTS` 优化，消除并发写下的 `u64::MAX` 时间窗假不一致。

3. **深坑 3 — 显式事务中 `RR` 与 `RC` 隔离级别、`BeginStmt`、`ShowStmt` 与 `for_update_ts`**：
   - **Go v8.5.8 实测机制（含实盘验证）**：
     - `BeginStmt`（文本 `BEGIN` / `START TRANSACTION`）**不实现 `ast.DMLNode`**，因此 `recordLastQueryInfo`（`pkg/executor/adapter.go:1685-1690`）**不会**在文本 `BEGIN` 上更新 `LastQueryInfo`（保留上一个语句的旧值）；而预处理 `EXECUTE`（`*ast.ExecuteStmt`）与 **`*ast.ShowStmt`（仅排除 `ShowSessionStates`，`pkg/executor/adapter.go:1686`）**均会更新 `LastQueryInfo`；
     - **显式 RR（Repeatable Read）**：实测同一 RR 事务内连续两条及后续只读语句均上报完全相同的 **`start_ts == for_update_ts > 0`**（同 `pkg/executor/test/executor/executor_test.go:612-625`），因此 TiProxy **只需在事务内第一条被影子化的读语句之后读取一次 `@@tidb_last_query_info`** 并缓存 `txnShadowTS`，同事务后续读语句**无需再向 Go 发往返**；
     - **显式 RC（Read Committed）**：实测 **`start_ts` 保持事务起始时间戳不变，而 `for_update_ts` 随每条语句递增——包含单点点查（显式事务内不触发 `MaxTS`，且显式 `optimistic` 事务中的点查同样获取真实 PD TSO，不返回 `u64::MAX`）**（同 `pkg/executor/test/executor/executor_test.go:634-640`）。因此 TiProxy 在非 `RR` 或不确定隔离级别下每条语句必须提取 **`effectiveTS = max(start_ts, for_update_ts)`**（另注：若会话开启 `tidb_rc_read_check_ts = ON`，`tidb-rs` 当前依 `N11 D11` 明确返回 `1235`，见 §3.3.3）。

4. **深坑 4 — GC Safepoint 与非阻塞时序**：
   - 当影子队列存在微秒至数秒积压导致 `effectiveTS` 跌破集群 TiKV GC Safepoint 时，`tidb-rs` 执行读 KV 会返回 `9006`（`ErrGCTooEarly`，`N11 §4.2`）。`tidb-rs` 必须将其归类为 `skipped_gc` 计数器，**绝不上报为数据不一致**；同时可通过 `shadow.max-queue-age` 在 TiProxy 侧对超时未发出且已明显旧于 `tidb_gc_life_time` 的陈旧排队任务提前本地丢弃（`reason="stale_age"`）。

#### 2.4.2 Phase 2 目标方案（`PdInjectedTsProvider`，对齐 `ADR 0009` D1/D2）

在不改上层流式摘要器与影子队列的前提下，将 `ShadowReadTsProvider` 替换为 `PdInjectedTsProvider`：
1. 严格遵循 `ADR 0009 D2`：**只在收到客户端命令包之后发出 PD TSO 请求**（复用 TiProxy 集成的 PD batch TSO 客户端合并同一毫秒内到达的请求，绝不提前缓存复用旧 TSO，除非会话本身开启 `tidb_low_resolution_tso`）；
2. 对 Go TiDB（`dulao5/tidb` 补丁分支）注入一次性隐藏会话变量（如 `SET @@tidb_inject_read_ts = <ts>` 配合语句前导或 `COM_QUERY` 多语句封装，并禁用 `MaxTS` 与 `low_resolution_tso`；显式 RR 事务仅在 `BEGIN` 后首条读注入）；
3. `AfterPrimaryExec` 直接返回该 `preTS`（`ts_source = "pd_injected"`, `ts_pinned = true`），**零额外 `@@tidb_last_query_info` 往返、零会话状态破坏、零 `MaxTS` 竞态窗口**。

### 2.5 有界非阻塞异步队列与反压/丢弃原则

- **加锁不变量**：主请求转发路径在 `TP backend_conn_mgr.go:147` 持有 `mgr.processLock`。投递影子任务仅发生在 `cmdProcessor` 已将主响应全部刷给客户端、释放流式摘要器状态时做一次**微秒级内存通道非阻塞尝试发送（`select { case q <- task: ... default: drop }`）**，**绝不在持有 `mgr.processLock` 时等待影子连接网络 I/O**。
- **双维有界队列**：每个带影子会话的连接持有独立 FIFO 环形/有界队列，默认建议上限：`max_queue_len = 256` 条、单连接入队命令负载 `max_queue_bytes = 16 MiB`；全 TiProxy 进程设置全局影子工作池并发上限（`shadow.max-concurrency`）与总缓冲字节上限（`shadow.max-total-queue-bytes`）。
- **丢弃联动规则**：
  - A 类比对任务被丢弃（含首条或换绑类型的 `COM_STMT_EXECUTE`）：立即释放内存，递增 `tiproxy_shadow_dropped_total{reason="queue_full"}`（或 `global_mem_limit` / `no_backend` / `stale_age`），主流程无感；且因每条送往 `tidb-rs` 的影子 `COM_STMT_EXECUTE` 均由 TiProxy 注入缓存的 `lastBoundParamTypes`（`new_params_bound_flag = 1`），后续 `new_params_bound_flag = 0` 执行包绝不会发生参数类型失步；
  - B 类状态变更任务（`SET`/`USE`/`COM_INIT_DB`/`COM_STMT_PREPARE` 等）因队列满无法入队：必须**优先保留或同步设置 `sessionDirtyNeedsResync = true` 并暂停后续 A 类比对**，在下一安全事务边界自动以 **`SHOW SESSION_STATES` → `COM_RESET_CONNECTION (0x1f)` → `SET SESSION_STATES`**（同步重置 `psIDMapping` 与 `lastBoundParamTypes`）整体重建一致性，彻底杜绝影子连接带着过时库名/变量/预处理语句继续误比对！

### 2.6 流式线缆结果摘要算法（Go 与 Rust 逐字节对齐规范）

#### 2.6.1 哈希原语选型（零新增双端依赖）

经核对双端现有锁定依赖表：
- **TiProxy**：Go 标准库内置 `crypto/sha256`（现代 x86-64 / ARM64 均具硬件指令加速），`TP go.mod:104` 仅有 `cespare/xxhash/v2`（仅 64 位，无 128 位）；
- **`tidb-rs`**：`Cargo.lock:3371-3380` 与 `crates/privilege/Cargo.toml:18` **已锁定 `sha2 = "0.10.9"`**（`crates/server/Cargo.toml` 引入同 workspace 已有 `sha2` 即零新增锁文件依赖）。

**统一选定 `SHA-256` 作为线缆摘要核心函数**，原因如下：(1) Go 与 Rust 无需引入任何新三方库；(2) 256 位输出可无碰撞切分为 4 条独立 64 位无符号通道实现安全多重集模加，彻底消除 64 位哈希的生日碰撞风险与 XOR 相同行自消元漏洞；(3) 单线程硬件加速吞吐 > 1–2 GB/s，远高于代理转发本身拷贝成本。

#### 2.6.2 规范化线缆输入定义（消除底层分包、`ForwardUntil` 帧旁路与 `DeprecateEOF` 差异）

1. **剥离物理包头与多包重组（覆盖 `ForwardUntil` 直通快速路径）**：在 `TP pkg/proxy/net/packetio.go:531-551` 中，`ForwardUntil` 在 `end == true && !needData`（`COM_QUERY` 结果集第 0 包）及全部中间列/行包上走 `ReadFrom(&p.limitReader)` 快速路径，**直接将原始 `4 字节头 + 载荷` 从 `backendIO` 拷贝至 `clientIO` 而不会先拼成 `ReadPacket` 切片**。因此 `shadowDigestTap` 必须按物理流逐帧解析并剥离每一个 4 字节 `(len3, seq1)` 包头，并在遇到 `length == MaxPayloadLen`（`16 MiB - 1`，见 `TP pkg/proxy/net/packetio.go:380-408` 与 `crates/server/src/packetio.rs`）时把连续物理分片重组为单个逻辑包再输入摘要器（因此序号或分片边界不影响摘要）。
2. **`ResultSet` 状态机与 `ClientDeprecateEOF` 差异消除**：影子链路只比对逻辑组件（协议模式、列元数据、`row_count`、有序行链、无序行多重集、`warning_count`、`err_code`、`sql_state`、`err_msg_digest`），绝不把 `0xfe` 5 字节 EOF 与 `0xfe` 7+ 字节 OK-EOF 的包壳编码差异计入不一致。`shadowDigestTap` 对每个 `ResultSet`（文本 `COM_QUERY` 与二进制 `COM_STMT_EXECUTE`）严格执行以下状态机：
   - 解码逻辑第 0 包：`column_count = read_lenenc_int(pkt_0)`（不含 4B 包头）；
   - 将随后连续 **`column_count` 个逻辑包**（`ColumnDefinition41`）喂入 `col_hasher`；
   - **当且仅当 `ClientDeprecateEOF == 0` 时，跳过紧随列定义之后的 1 个列结束 `EOF` 中间包**（既不作为列包喂入 `col_hasher`，也不计入 `row_count`）；`ClientDeprecateEOF != 0` 时无此中间包，直接进入行数据阶段；
   - 此后逐个逻辑行包喂入有序/无序摘要器，直至终止包（`EOF` / `OK-EOF` 或中途 `ERR`）。
3. **判定文本/二进制结果集结束包的防碰撞规则**：对齐 `TP pkg/proxy/net/mysql.go:522-533`：`ClientDeprecateEOF == 0` 时使用 `length <= 5 && firstByte == 0xfe`；`ClientDeprecateEOF != 0` 时使用 `firstByte == 0xfe && length >= 7 && length < 0xFFFFFF`（说明：文本协议首列字符串长达 `>= 16 MiB` 时 lenenc 长度标识恰为 `0xfe`，限制 `< 0xFFFFFF` 可防止把超大行误判成结束 OK 包；二进制行固定以 `0x00` 开头，绝不与 `0xfe` 碰撞，见 `crates/server/src/column.rs:320`）。

#### 2.6.3 逐比特精确摘要计算公式（Go 与 Rust 必须完全一致）

记 `le_u16(x)`、`le_u32(x)`、`le_u64(x)` 为小端序定长字节，`SHA256(b)` 返回 32 字节摘要：

```text
输入（按真实 MySQL 线缆逻辑包依次流式喂入，单行内存占用 O(max_row_bytes) 或仅存当前逻辑包）：

1) proto_mode: u8 = 0 (text COM_QUERY) | 1 (binary COM_STMT_EXECUTE)
2) result_kind: u8 = 1 (OK) | 2 (ResultSet) | 3 (ERR)

--- 分支 ERR (result_kind == 3) ---
- err_code: u16 (小端)
- sql_state: [u8; 5] (如 "HY000" / "42S02")
- err_msg_digest: [u8; 32] = SHA256(err_msg_bytes)
  // ClientProtocol41 下对应 ERR 包载荷 [9..]（跳过 0xff + err_code(2B) + '#' + sql_state(5B)，与 crates/server/src/conn.rs:2195-2201 `m.message` 逐字节一致）；
  // 对齐 docs/testing/result-comparison.md §4：`both_error` 要求 err_code、sql_state 与 err_msg_digest 三者全部相同。
- 注（中途 ERR 0xff 转换）：若已进入 ResultSet（已完成列定义甚至发出部分行）的流式响应在中途收到 `ERR (0xff)` 包而非 `EOF`/`OK-EOF`
  （参见 TP cmd_processor_exec.go:109 与 crates/server/src/conn.rs:2727），shadowDigestTap 与 DigestPacketSink 均须丢弃半截 ResultSet 摘要并将 result_kind 转为 3 (ERR)，
  携带该终止包的 (err_code, sql_state, err_msg_digest)。

--- 分支 OK (result_kind == 1) ---
- affected_rows: u64
- warning_count: u16
  // 注：不携带 last_insert_id（只读影子语句不适用），使 Go WireDigest 与 tidb-rs ComShadowExec 字段 1:1 对齐。

--- 分支 ResultSet (result_kind == 2) ---
- col_digest: [u8; 32]
    以流式 SHA256 计算：
      col_hasher.update([proto_mode])
      col_hasher.update(le_u32(columns.len()))
      对每个 ColumnDefinition41 逻辑载荷 pkt_bytes（不含 4B 包头、已跳过 ClientDeprecateEOF==0 的列结束 EOF 包，含 catalog/schema/table/org_table/name/org_name/fixed_0c/charset/col_len/tp/flags/decimals/filler，与 crates/server/src/column.rs:63-101 产出字节严格等价）：
        col_hasher.update(le_u32(pkt_bytes.len()))
        col_hasher.update(pkt_bytes)
      col_digest = col_hasher.finalize()

- row_count: u64 = 0
- ordered_hasher = SHA256::new()
    ordered_hasher.update([proto_mode])
    ordered_hasher.update(col_digest)
- unordered_acc: [u64; 4] = [0, 0, 0, 0]   // 四通道独立 64 位无符号环加累加器

  对逐行逻辑载荷 row_payload（已剥离 4B 物理头并拼接 >16MiB 分片；文本行含 lenenc 列与 0xfb NULL，二进制行含 0x00 头+NULL位图+各列二进制编码）：
    // 1. 有序累加（精确捕获行序与值）
    ordered_hasher.update(le_u32(row_payload.len()))
    ordered_hasher.update(row_payload)

    // 2. 单行 256 位哈希并做四通道模 2^64 累加（满足交换律与多重集不变性：相同两行累加结果 = 2*r != 0）
    let r = SHA256(le_u32(row_payload.len()) || row_payload)   // 共 32 字节
    for k in 0..4:
      let lane = u64::from_le_bytes(r[k*8 .. (k+1)*8])
      unordered_acc[k] = unordered_acc[k].wrapping_add(lane)

    row_count += 1

- ordered_row_digest: [u8; 32] = { ordered_hasher.update(le_u64(row_count)); ordered_hasher.finalize() }
- unordered_row_digest: [u8; 32] = le_u64(acc[0]) || le_u64(acc[1]) || le_u64(acc[2]) || le_u64(acc[3])
- warning_count: u16  // 提取自结果集尾部 EOF（[1:3]）或 DeprecateEOF OK-EOF 尾包
```

> **TiProxy 流式挂载点**：在 `TP pkg/proxy/backend/cmd_processor_exec.go:105-132,190-230,264-286` 的 `forwardQueryCmd`、`forwardResultSet` 与 `forwardUntilResultEnd` 中，为 `backendIO` 插入轻量流式旁路监听器（`shadowDigestTap`），直接拦截经过 `PacketIO` 重组后转发给 `clientIO` 的每一帧载荷计算上述摘要，**绝不调用 `readResultSet` 在代理内存物化 `mysql.Resultset`**（避免重蹈 `TP pkg/sqlreplay/conn/conn.go` 提及的大结果集 OOM 风险）。若单行自身跨越多物理分片（`length == MaxPayloadLen`），仅累加单行分片或在字节流中增量 `ordered_hasher.update` 与单行 `rowHasher.update`（连单行都不必全量拷两份，内存严格受限于单行大小）。

---

## 3. `tidb-rs` 侧设计（`dulao5/tidb-rs` @ `d8f20c10`）

### 3.1 Part B1：`tidb_session_token` 认证、`GET /config` 与 `SET SESSION_STATES`

本部分将此前延后的两项会话迁移基础设施提前纳入本切片：

#### 3.1.1 `tidb_session_token` 鉴权、证书重载与 `GET /config`（`crates/privilege` + `crates/server`）

1. **参照 Go 源码**：`pkg/sessionctx/sessionstates/session_token.go:51-204`（核心结构 `SessionToken`、验证流程 `ValidateSessionToken`、证书装载/定时重载 `SetCertPath`/`SetKeyPath`/`ReloadSigningCert`/`checkAndLoadCert`，可选 `CreateSessionToken` 供未来支持迁出；默认 `tokenLifetime = 1m`、`LoadCertInterval = 10m`、`oldCertValidTime = 15m`）。
2. **仅验签免私钥改造与无私钥派发（适配只读节点部署）**：Go `checkAndLoadCert()`（`session_token.go:188-191`）强制要求 `certPath` 与 `keyPath` 同时非空方加载证书。`tidb-rs` 在 Phase 1 影子读与模式 4 迁入场景下不向只读节点分发私钥——只要 `config.security.session_token_signing_cert`（`crates/base/src/config/types_gen.rs:1557`）非空，即解析加载 X.509 证书公钥供 `ValidateSessionToken` 使用（使用 `Cargo.lock` 已有的 `x509-parser` + `ring`）；仅当 `session_token_signing_key` 同时配置时才允许签发（否则调用 `CreateSessionToken` 返回明确错误或空 token）。**验签算法派发必须完全基于证书自身的公钥类型/曲线及（仅 RSA 所需的）证书 `SignatureAlgorithm`，严禁依赖已加载私钥派发**（因为只读节点只配置公钥证书，未加载私钥）。
3. **S2 负责人已决口径（2026-12-03 增补更新，详见 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md)）：支持全部三种密钥类型（RSA / Ed25519 / 全曲线固定 `SHA-256` ECDSA）与 `hostname` 账号绑定**：
   - **RSA（匹配 Go）**：根据证书公钥类型与证书的 `SignatureAlgorithm`（`SHA{256,384,512}WithRSA` 对应 PKCS1v15、`SHA{256,384,512}WithRSAPSS` 对应 RSA-PSS）派发 `ring 0.17` 验签器（与 `crates/privilege/src/tidb_auth_token.rs:627-677` 同源，零新增依赖），行为与 Go TiDB v8.5.8 完全一致；
   - **Ed25519（匹配 Go）**：直接按 Ed25519 公钥使用 `ring 0.17` 验签，与 Go TiDB v8.5.8 行为完全一致；
   - **ECDSA（全曲线固定 `SHA-256` 摘要 + ASN.1，对齐上游 PR `72996`）**：按负责人 2026-12-03 最新批示，取代 2026-12-02 原按曲线选哈希与 `R40` P-521 拒签延伸规则——对全部三条曲线（`P-256`、`P-384`、`P-521`）统一先对完整规范化 token JSON 计算固定 **`SHA-256`** 摘要，再执行 ASN.1 ECDSA 签发与验签（仍严格依据证书主体公钥曲线派发，绝不依赖 `cert.SignatureAlgorithm` 或私钥），并同步新增 `hostname`（`json:"hostname,omitempty"`）字段、精确区分大小写 `username` 校验与 `(auth_user, auth_host)` 账号绑定；
   - **拒绝旧版原始 JSON ECDSA 令牌与跨版本部署边界**：按负责人 2026-12-03 确认，`tidb-rs` 不引入上游的旧格式降级开关，始终无条件拒绝未哈希原始 JSON ECDSA 令牌（`1045`）。因此：主 Go 节点升级至含上游 PR `72996` 的 `release-8.5` / `>= v8.5.9` 后，RSA / Ed25519 / ECDSA（`P-256`/`P-384`/`P-521`）全部双向互通；若主 Go 节点仍为未合入该补丁的 `v8.5.8`，跨版本 ECDSA 影子读将因 `1045` 被拒，QA/混合集群继续使用 RSA 或 Ed25519 证书。
4. **`ControlRuntime` 定期轮转 & 鉴权接入**：
   - 参照 `crates/poc/server/src/main.rs:1387`（JWKS 刷新挂接 `ControlRuntime`），当 `session-token-signing-cert` 非空时在 **`ControlRuntime`** 启动 `10m` 周期重读任务并持有 `15m` 内未过期的旧证书（`Arc<RwLock<Vec<CachedCert>>>`）；
   - 修改 `crates/privilege/src/privileges.rs`：若未配置 `session-token-signing-cert`，继续 fail-closed 拒为 `1045`；若已配置，执行上游修复后的 `pkg/privilege/privileges/privileges.go:679` 逻辑，传入匹配权限记录的 `(auth_user, auth_host)` 调用 `validate_token(authentication, auth_user, auth_host)`（同时保留前面 `connectionVerification` 对账号匹配、`check_ssl`、`Account_locked`、`is_valid_hash` 的全套检查，注意 `crates/server/src/conn.rs` 已照 Go 放行 `AuthTiDBSessionToken` 跳过 stored plugin 校验）。
5. **补齐 `GET /config`（新栈 `crates/server` 实现 + PoC 2 行路由转发）**：
   - 严守 `#609 Q5` PoC 冻结规则（`CLAUDE.md` 规则 13）：**在新栈 `crates/server/src/http_status.rs` 实现 `GET /config` 的脱敏 JSON 序列化与处理函数**（按 Go `pkg/server/http_status.go:246-248` / `pkg/config/config.go:608` 暴露 `security.session-token-signing-cert` 等非敏感只读字段，确保 TiProxy `TP pkg/balance/observer/health_check.go:187-222` 能准确读取并置位 `SupportRedirection`，绝不泄露私钥或凭据）；`crates/poc/server/src/status.rs:687-720` 仅增加 2 行轻量路由转发调用该新栈处理函数，并同步更新 `crates/poc/server/src/status.rs:1229` 的 404 测试名单。

#### 3.1.2 `SET SESSION_STATES` 语法解析、执行与全量会话状态恢复

1. **Parser & AST（`crates/parser` / `tools/parser-port`）**：
   - 补齐 `crates/parser/grammar/tidb_typed.y:3798` 占位规则 `| set sessionStates stringLit { ph("SetStmt#10", $span, vec![]) }` 及 `tools/parser-port/handport.py` 生成（与 `tidb_typed.y:4169` 已有 `ShowStmtType::SessionStates` 配合），输出 `ast::SetSessionStatesStmt { session_states: String }` 并补齐 `restore.rs`（`ast` 恢复文本）与 `govec` 语法测试。
2. **Plan & Executor（`crates/planner` / `crates/executor` / `crates/session` / `crates/server`）**：
   - 在 `crates/executor/src/select.rs`（`reset_context_of_stmt`）补充 `SetSessionStatesStmt` 分支标记 `sc.in_set_session_states_stmt = true` 并延续 `PrevAffectedRows`（对齐 Go `pkg/executor/select.go:1180,1217`）；
   - 在 `crates/planner/src/core/common_plans.rs:71` 扩展 `SimpleStmt::SetSessionStates(String)`（或直通执行层），在 `crates/executor/src/simple.rs` 实现 `execute_set_session_states`（对齐 Go `pkg/executor/simple.go:3100-3108`：反序列化 `crates/sessionctx/src/sessionstates.rs:32-108` 已有 `SessionStates` JSON 结构，务必在解码映射中严格保留其注释标注的 Go JSON kebab-case 字段名及 `QueryInfo.err_msg` 的 `error` 键名，并使用无浮点丢失的精确整数解析匹配 Go `UseNumber()`）。**复用已有 Go-JSON 解码实现**：`Datum`（`crates/types/src/datum.rs:2398`）、`FieldType`（`crates/parser/src/types/field_type.rs:857`）、`Time`（`crates/types/src/time.rs:749`）、`MyDecimal`（`crates/types/src/mydecimal.rs:1863`）与 `SQLWarn`（`crates/base/src/contextutil.rs:75`）**已经全部实现了与 Go 兼容的 `.unmarshal_json(&[u8])`**，因此 `SessionStates` JSON 解码可直接将 `serde_json::value::RawValue` 切片（或 `tidb_base::gostd::json::Decoder::with_source` / `raw_message` 切片）直接喂给上述类型而无需重写一套解析器；
   - 在 `crates/session/src/session.rs` 实现 `Session::decode_session_states`（对应 Go `pkg/session/session.go:4755-4780`），严格遵循 Go **先恢复 `SessionStatesHandlers`（预处理语句、bindings）→ 按 `OrderByDependency` 序恢复 `system_vars`（遇到只读节点不支持或实验性系统变量时照 Go `:4771-4774` 打 `WARN` 并继续）→ 最后恢复 `SessionVars::decode_session_states`（`crates/sessionctx/src/variable/lazy_text.rs:249-288` 已实现！）** 的顺序；
   - **`SessionStates.bindings` 的 `CLAUDE.md` 规则 3 边界（对齐 `pkg/bindinfo/session_handle.go:138`，block `D13.2`）**：为避免在 `#609 Q3` 15 块上限约束下无必要地打开 `D13.2`（会话级 SQL Binding），当 `session_states.bindings` 为空（或空数组 `[]`）时直接视作合法 no-op（`Ok(())`）；**当 `session_states.bindings` 非空时，严禁静默丢弃会话级 SQL Binding，必须明确返回 `tidb_base::blocked("D13.2", "session SQL bindings in SET SESSION_STATES")`（`1235 blocked-by:D13.2`）**；
   - 在 `crates/server/src/driver_tidb.rs` 实现 `TiDBContext::decode_session_states`（对应 Go `pkg/server/driver_tidb.go:480-520`）：
     - 二进制与文本 `PREPARE` 均**精确恢复原始 `stmt_id`**（暂设 `next_prepared_stmt_id(id - 1)` 与 `current_db = stmt_db`，结束后还原）、保存 `param_types`、还原 `prepared_stmt_name_to_id`（`PREPARE \`name\` FROM '...'`）。注：TiProxy 对**已打开**的影子连接做在位重同步时，会先发送 `COM_RESET_CONNECTION (0x1f)` 清空旧 `TiDBContext.stmts` / 变量后再发 `SET SESSION_STATES`（见 §2.3 #2）；
     - **只读节点对 Go 预处理 DML 的隔离处置（防整会话毒化）**：若客户端曾在 Go 上 `PREPARE` 过一条 `INSERT`/`UPDATE`/`DELETE` 等写语句或尚未移植语句（`Session::prepare_stmt` 返回 `1836`/`1290` 或 `1235 blocked-by:*`），若 `TiDBContext::decode_session_states` 直接返回错误会导致整条 `SET SESSION_STATES` 失败，进而令整条连接丧失全部读影子能力。规范做法：当且仅当该条预处理文本命中明确写拒错误或 `blocked_by(err).is_some()` 时，在 `TiDBContext.stmts` 与 `SessionVars` 为该 `stmt_id` 存入一条显式的**不可执行延迟报错占位符（保留原 `stmt_id` 与 `ParamTypes` 及原始报错，记录结构化 `WARN` 日志，绝不静默当成正常查询）**；正常只读 `PREPARE` 继续恢复，从而在不违背“无静默回退”前提下确保整条会话的只读预处理语句正常运行与比对！

---

### 3.2 Part B2：`ReadTsSource::External(u64)` 外部时间戳只读路径（`N11 §4.4`）

在 `crates/sessiontxn/src/sctx.rs:148` 的 `ReadTsSource` 枚举正式接入 `External(u64)` 变体，并贯穿 `BaseTxnContextProvider` / `Optimistic` / `PessimisticRR` / `PessimisticRC`（`crates/sessiontxn/src/isolation/{base,optimistic,readcommitted}.rs`）与 `crates/session/src/session.rs`：

1. **接管、无锁定 `MaxTS`（`u64::MAX`）与非 KV（`0`）精确分支**：
   - **受钉扎外部快照（`0 < external_ts < i64::MAX as u64`）**：
     - **强制返回 `ReadTsSource::External(external_ts)`**（`ts_pinned = true`）；
     - **禁用 `optimistic_advise_optimize_with_plan` 的 `MaxTS` 路径**（`crates/sessiontxn/src/isolation/optimistic.rs:70-131` 跳过 `force_prepare_const_start_ts(u64::MAX)`）；
     - **禁用 `tidb_low_resolution_tso`**；
     - **零 PD TSO RPC**：通过常量 future `force_prepare_const_start_ts(external_ts)`（或 RC 语句级 `StmtTsFuture::Constant(external_ts)`）直接下发给 TiKV Snapshot。
   - **无锁定 `MaxTS` 模式（`external_ts == u64::MAX` 且 `flags` bit 0 `ts_pinned = false`，对应 Phase 1 Go 自动提交 PK/UK 点查或 AST 跳过点查，以及 Phase 1' `unpinned_fresh`）**：
     - 注意下方 §3.2 #3 的非法保留区间 `[i64::MAX as u64 .. u64::MAX)` 是半开区间，**不包含 `u64::MAX` 本身**；
     - `tidb-rs` 识别为无锁定最新读，不拿 `u64::MAX` 当固定历史快照，而是按本地最新快照（`MaxTs` / 新 `Tso`）复跑并保持 `ts_pinned = false`（摘要一致记 **`match_unpinned`**，不一致记 **`mismatch_unpinned_maxts`**；若某条包错置 `ts_pinned = true && external_ts == u64::MAX` 则拒绝报错）。
   - **预期无 TiKV 读模式（`external_ts == 0`）**：
     - 若 `tidb-rs` 规划后物理计划**确实不含任何 TiKV 读算子**（如 `PhysicalKind::TableDual`），`External(0)` 不访问 TiKV，直接按确定性计划执行并完整比对；
     - **若 `tidb-rs` 在 `external_ts == 0` 下却规划出读取 TiKV 的算子**，**绝不允许把 `ts = 0` 发往 TiKV**；此时这本身就是一次值得显式记录的**计划形态分叉**（Go 未读 KV 而 `tidb-rs` 计划读 KV）：`tidb-rs` 改用本地安全快照（`Tso`/`MaxTs`）安全执行以采集诊断现场与样本行，并在 `ShadowCompareRecord` 中明确归类记录 **`mismatch_plan_kv_under_zero_ts`**（或附该诊断标签的 `mismatch_rows`，见 §3.3.3/§3.3.4）。
2. **Schema 版本对齐、双向 DDL 漂移与同步滞后处置（`skipped_schema_drift` vs `skipped_schema_lag`）**：
   - 稳态热路径（99.99% 无并发 DDL）：按 `N11 §4.4` 表格，`External(ts)` **使用当前同步 `InfoSchema`**（不向 TiKV 查历史 Meta），并发显式事务持有 MDL、正在执行的影子读通过 `minstartts`（`D06.5` `InfoSyncer::report_min_start_ts`）上报防止 GC 提前回收；
   - **(a) `ts` 早于本节点最新已同步 Schema（并发 DDL 向前漂移）**：在编译前/快照绑定前调用已有 O(1) 内存缓存方法 `domain.info_cache().get_by_snapshot_ts(ts)`（`crates/infoschema/src/cache.rs:176-220,261-264`）。若发现集群在 `ts` 之后发生了已同步到本节点的 DDL（缓存命中了更早的历史 `InfoSchemaV2` 版本且 `schema_meta_version != latest.schema_meta_version`，或当前最新 `InfoSchema` 建表/变更时间戳晚于 `ts`）：
     - 若能在内存 `InfoCache` 直接命中 `ts` 对应的完整版本 `is_at_ts`（按 `N13` 仅持不可变 `Arc<InfoSchemaV2>`，零锁零额外 TiKV 读），可用 `is_at_ts` 编译执行以还原 `ts` 时刻 schema（标记 `used_cached_snapshot_schema = true`）；
     - 若旧 schema 已被逐出且表结构可能已变更导致列/索引错位，将结果分类为 **`skipped_schema_drift`**（指标独立计数，不报为 `tidb-rs` 逻辑错）。
   - **(b) `ts` 晚于本节点已同步 Schema 水位（Schema Lag — 如 Go 刚执行 DDL 后立刻用新列/新表发起 `SELECT`）**：将 `external_ts`（仅对受钉扎 TSO 即 `0 < external_ts < i64::MAX as u64`）与本节点 `InfoCache` / `SchemaValidator` 最近一次成功 reload 的同步时间戳 `synced_ts` 比对。若 `external_ts > synced_ts` 且编译/规划命中对象缺失错误（`1054` `Unknown column`、`1146` `Table ... doesn't exist`、`1049` `Unknown database`）：
     - 触发一次有界单飞 reload 或短暂等待（受 `--shadow-schema-wait-timeout` 限制，例如上限 1 轮 reload / 50–200 ms，设为 `0` 则不等待）；
     - 若重编译仍命中 `1054`/`1146`/`1049` 且 `external_ts > synced_ts`（或等待超时未追平），**必须分类为 `skipped_schema_lag`，绝不误判为 `mismatch_err`**（仅当 `external_ts <= synced_ts` 仍出现 `1054`/`1146`/`1049` 时才算真正的 `mismatch_err`）。
3. **`ValidateReadTS` 与 GC 安全点 `9006` 处理**：
   - 对已知来自主节点/PD 的影子外部 TS，跳过不必要的 PD `ValidateReadTS` 同步校验往返（仅当 `external_ts` 显式落在非法保留区间 **`[i64::MAX as u64 .. u64::MAX)`** — 注意半开区间不含 `u64::MAX` — 时按 `crates/store/src/driver/tikv.rs:310-314` 拒错，或仅在观测到晚于本地 PD 缓存水印时做单飞保护）；
   - 当 TiKV 返回 **`9006` (`ErrGCTooEarly`)** 或 SafepointCache 拦截时，`tidb-rs` 影子引擎捕获该错误码并在影子通道记为 **`skipped_gc`** 诊断状态并正常给 TiProxy 回紧凑 `OK`，绝不计入 `mismatch`。

---

### 3.3 Part B3：线协议契约、流式 `DigestSink`、计划感知比对与 `N9` 诊断

#### 3.3.1 TiProxy ↔ `tidb-rs` 影子执行线协议契约（选项比选与推荐）

在一条由 `tidb_session_token` 建立的影子连接上，TiProxy 需要将 `(内部命令[COM_QUERY | COM_STMT_EXECUTE], read_ts, ts_source, ts_pinned, expected_digest)` 发往 `tidb-rs`，且希望 `tidb-rs` 在本地完成比对并返回轻量确认，**不把结果行发回 TiProxy**。两种线缆封装对比如下：

| 方案 | 机制 | 往返次数 | 工程权衡分析 |
|---|---|---|---|
| **方案 A（推荐）：专用二进制扩展包命令 `COM_SHADOW_EXEC`（`0xf8`）** | 在 `crates/server/src/conn.rs:1962` `dispatch` 分支增加受 `--shadow-exec-enabled` / 会话角色门控的 `ComShadowExec (0xf8)`；`0xf8` 命令字节之后紧跟版本化的 **165 字节**定长二进制元数据头（`spec_version(1B) || flags(1B) || read_ts(8B) || result_kind(1B) || expected_col_digest(32B) || expected_ordered_digest(32B) || expected_unordered_digest(32B) || expected_row_count(8B) || expected_affected_rows(8B) || expected_warning_count(2B) || expected_err_code(2B) || expected_sql_state(5B) || expected_err_digest(32B) || inner_cmd(1B)`，精确 `[0..165]` 偏移见 §4.2.3）和原始 `inner_payload`（`[165..]`）。`tidb-rs` 提取固定头挂载本语句的 `ShadowExecSpec` 后，将 `&payload[164..]`（即 `inner_cmd || inner_payload`）**直接交回现有 `dispatch()` 原生路径**（完全复用 `InputDecoder`、`\0` 剥离、`parse`、`execute_stmt`、`handle_stmt_execute` 全部代码，零分叉！）；TiProxy 侧排除 `len(inner_req) > min(streamingForwardThreshold, max_allowed_packet) - 165` 的包以防越限。执行完成后写回 **1 个标准 OK 包**（可选在 `last_message` 写短标签如 `shadow:match`）。 | **1 次 RTT**（单包携带所有摘要与语句） | **优点**：零每语句 JSON 解析开销；绝不触发一次性 `SET` 对 `PrevAffectedRows` / `LastQueryInfo` / `warnings` 的污染；`COM_QUERY` 与二进制 `COM_STMT_EXECUTE` 统一步调；非影子通道或 `--shadow-exec-enabled=false` 时返回 `ErrUnknown`（对普通 MySQL 客户零影响）。<br>**缺点**：需在 `tidb-server` 与 TiProxy 定义 1 个扩展命令号及配置/诊断观测面（已纳入 §4.3.1 **S5** 按宪章第九条由负责人确认）。 |
| **方案 B（备选）：一次性会话变量前缀 `SET @@tidb_shadow_context = '<json>'`** | 每次查询前先发 `COM_QUERY("SET ...")`，再发原生 `COM_QUERY` 或 `COM_STMT_EXECUTE`，下一条语句的 `reset_context_of_stmt` 消费后清空该变量。 | **2 次 RTT** | **优点**：不增加任何自定义 `COM_*` 命令号。<br>**缺点**：每条高频点查多 1 次解析和 1 次网络 RTT（双倍小包延迟）；必须小心保护 `SET` 语句自身不污染 `ResetContextOfStmt` 的上下文标志、warnings 与 `LastQueryInfo`；如遇普通客户端意外执行有语义混淆风险。 |

**结论推荐**：推荐 **方案 A（`COM_SHADOW_EXEC (0xf8)` 单包信封）**，外部开关与观测面按宪章第九条由 **§4.3.1 S5** 确认；默认关闭（`--shadow-exec-enabled = false`），且 `crates/session` 及以下分层（`rank <= 15`）完全无 `COM_SHADOW_EXEC` 感知，严守 `N0` 与 `ADR 0010` 分层规则。

#### 3.3.2 旁路流式 `DigestSink` 与字节级一致编码

1. **零传输流式比对器（`crates/server/src/conn.rs`）**：
   - 在 `ClientConn::write_result_set`（`conn.rs:2561`）、`write_chunks_with_cancel`（`conn.rs:2727`）、`write_ok_with`（`conn.rs:2117`）与 `write_error`（`conn.rs:2165`）输出端抽象一个可选的内部输出槽 `PacketSink`（默认 `WirePacketSink` 直写 `PacketIO`；处于 `ShadowExecSpec` 时切换为 **`DigestPacketSink`**）。若流式结果集中途出错调用 `write_error` 发送终止 `ERR (0xff)` 包，`DigestPacketSink` 与 `shadowDigestTap` 同步把 `result_kind` 转为 `3 (ERR)` 并写入终止 `(err_code, sql_state, err_msg_digest)`。
   - `DigestPacketSink` **直接复用现有的 `Info::dump`（`column.rs:52`）、`dump_text_row`（`column.rs:186`）、`dump_binary_row`（`column.rs:306`）和 `ResultEncoder`（`result_encoder.rs`）**，用同一只复用 `write_buf` 渲染每一列定义和每一行线缆载荷，随手喂给 §2.6.3 规范化的 `Sha256` + 四通道 64 位模加器并即时重用缓冲——**绝不经网络吐行，内存中只保留最多 5 行 / ≤ 4 KiB 越界保护的诊断样本切片**（以及对未覆盖 PK/UK 的 `ORDER BY` 查询保留前 1 行的排序键以做全行流式相邻单调性校验）！
   - 注意：务必将 `ShadowContext` 使用的 `rs_encoder`（`@@character_set_results`、`@@character_set_client`）与能力位（如 `ClientProtocol41` / `ClientDeprecateEOF`）与客户端在 TiProxy 协商好的状态完全保持一致（通过 `SET SESSION_STATES` + 影子握手协商完成）。

#### 3.3.3 基于不可变 `PhysicalPlanRef` 的计划感知判定树

执行完成后（流尽结果集之前或结束时），从本次语句执行获取只读不可变 `PhysicalPlanRef`（`crates/planner/src/physicalop/mod.rs:26`）与 `StatementContext` 函数摘要，遵循下列严格判定树（**关键实测防坑**：`crates/session/src/session.rs:2382-2388` 对二进制预处理执行 `exec_stmt.name.is_empty()` 会显式把 `self.core.sctx.current_plan = None` 清空以加速 `show process`，因此 `tidb-rs` 影子判定路径**绝不能在 `execute_stmt` 返回后依赖 `sctx.current_plan`**，必须直接在 `stmt.plan` 或执行前快照至 `ShadowExecSpec`！）；并与 [结果比较规格](../../docs/testing/result-comparison.md)（特别是 §1、§4、§5、§8）保持严格口径一致：

1. **前置过滤、计划异形、`1235` 与错误严格对齐（先于内容比对）**：
   - **零 TS 非法 KV 读**：若 `external_ts == 0` 且 `tidb-rs` 规划包含 TiKV 读算子（§3.2 #1）→ 直接记录 **`mismatch_plan_kv_under_zero_ts`**（绝不静默发 `ts=0` 到 TiKV）；
   - **`9006` 与 Schema 漂移/滞后**：若 `tidb-rs` 报错 `9006` (`ErrGCTooEarly`) → **`skipped_gc`**；若 DDL 导致旧版本不可用 → **`skipped_schema_drift`**；若 `0 < external_ts < i64::MAX as u64` 且 `external_ts > synced_ts` 并命中 `1054`/`1146`/`1049` → **`skipped_schema_lag`**；
   - **未实现 `1235`（容差 `T1`、`N11 D11`、`R44`）与偏差台账 `rulings.toml`**：
     - 若 `tidb-rs` 返回 `1235` 且命中 **`tidb_base::blocked::blocked_by(&err).is_some()`**（`crates/base/src/blocked.rs:39-48`）、或命中 `tools/ab/prototype-not-supported.txt`（容差 `T1`）、或命中非 `blocked-by:` 的既定暂行不支持 `1235`（如 `crates/sessiontxn/src/isolation/readcommitted.rs:88-94` `err_rc_read_check_ts_not_supported` 即 **`N11 D11`**），而主库 Go 执行成功（或按 `result-comparison.md` §4 `#510` Go 也返不同文案 `1235`）→ 判为 **`unsupported`**（记录 `blocked_by` 或对应原因标签，递增 `tidbrs_shadow_unsupported_total`），绝不计为 `mismatch`；
     - 若任意错误/结果差异命中 `docs/testing/rulings.toml` 中由负责人已批准的台账裁定（例如 `R44` 的 `tidb_replica_read = 'learner'` 返回 `1235`、`R29`–`R32` 权限差异等）→ 归类为 **`ruled:<id>`**（对齐 `result-comparison.md` §1 & §8：计入台账覆盖并附差异详情，**不计作 `match`** 也不算未裁定红灯）；
     - 其余未在 `blocked-by:` / `T1` / `N11 D11` / `rulings.toml` 之列的 `1235`（如移植自 Go 的 `ErrNotSupportedYet` 分支在 Go 成功时误触发）或普通运行错（如意外 `1054`/`1146`/panic）→ 判 **`mismatch_err`**；
   - **两边均报错（严格三元组比对，对齐 `result-comparison.md` §4）**：
     - 仅当 `err_code == expected_err_code && sql_state == expected_sql_state && err_msg_digest == expected_err_digest` 三项**全部相同**时，判为 **`both_error`**；
     - 若 `err_code` 与 `sql_state` 相同但 **`err_msg_digest != expected_err_digest`**（且未命中 `rulings.toml`）→ 判 **`mismatch_err_msg`**（绝不能因为只有错误码相同就判 `both_error`！）；
     - 若 `err_code` 或 `sql_state` 不同（且未命中 `rulings.toml`）→ 判 **`mismatch_err`**。
2. **列定义与警告对比（对所有返回 `ResultSet` 的语句强制执行）**：
   - `rs_col_digest != expected_col_digest` → 立即判 **`mismatch_cols`**（即使存在非确定性函数，列定义字节元数据也必须完全一致！）；
   - `rs_warning_count != expected_warning_count` → 判 **`mismatch_warnings`**；
   - 若 Go 返回 `ResultSet` 而 `tidb-rs` 返回 `OK`（或反之）→ 判 **`mismatch_shape`**。
3. **非确定性算子识别（严格遵守 `result-comparison.md` §1 & §5，绝不放宽浮点聚集）**：
   - **非确定性标量/上下文函数**：AST 或表达式树包含 `NOW` / `CURRENT_TIMESTAMP` / `LOCALTIME` / `LOCALTIMESTAMP` / `UTC_TIMESTAMP` / `UTC_DATE` / `UTC_TIME` / `CURDATE` / `CURTIME` / `SYSDATE` / `UNIX_TIMESTAMP()`(无参) / `RAND` / `UUID` / `UUID_SHORT` / `RANDOM_BYTES` / `SLEEP` / `CONNECTION_ID` / `USER` / `CURRENT_USER` / `SESSION_USER` / `SYSTEM_USER` / `VERSION` / `BENCHMARK` 等 → 行内容不一致时归类 **`nondeterministic_func`**（列定义和错误码已校验一致）；
   - **无确定序的 `LIMIT` / `PhysicalLimit` / `PhysicalTopN`**：当顶层或关键裁剪路径存在 `PhysicalKind::Limit` / `PhysicalKind::TopN`（`crates/planner/src/base.rs:92,96`）且排序键集合不能被键信息（主键/非空唯一键，可借助规划键信息接入任务 `VS2-01` 提供的 `Schema::Keys` / 物理计划 `KeyInfo`）唯一确定全部行序时 → 若 `rs_row_count != expected_row_count` 仍判 **`mismatch_rows`**；若行数相等而内容摘要有差 → 归类 **`nondeterministic_limit`**；
   - **浮点聚集函数（严禁新增私自放宽）**：遵循 `docs/testing/result-comparison.md` §1 与 §5（“不设浮点容差。数值按协议文本逐字节比较；Go 与 Rust 的浮点格式化、聚合顺序如有差异，是待修的缺陷”），**`HashAgg` / `StreamAgg` 对 `FLOAT` / `DOUBLE` 列聚集产生的任何摘要差异均保留归入 `mismatch_rows`**（且 32 字节 `SHA-256` 线缆摘要本身无法区分末位 1-ULP 舍入差与完全错误的求和值）。未来确有放宽需求时，必须先经负责人裁定并在 `docs/testing/tolerances.toml` 新增编号 `T*` 容差条目。
4. **有序 vs 无序摘要选择器（核心比对逻辑）**：
   - **必须全序精确匹配**（要求 `ordered_row_digest` 一致）：
     - `PhysicalKind::Simple`、`PhysicalKind::Explain`；
     - 顶层 `PhysicalKind::PointGet`（最多 1 行）、`PhysicalKind::TableDual`（0/1 行）、无 `GROUP BY` 的标量 `HashAgg` / `StreamAgg`（1 行）；
     - 顶层为 `PhysicalKind::Sort` / `PhysicalKind::TopN` 且排序键覆盖主键或非空唯一键（无并列行可能）。
   - **含可能并列键的 `ORDER BY`（无 `LIMIT`，顶层 `PhysicalKind::Sort` 且无唯一键保证）**：
     - 先比 `rs_ordered_row_digest == expected_ordered`：相等即 **`match`**；
     - 若不等，再核对 `rs_unordered_row_digest == expected_unordered && rs_row_count == expected_row_count`：若亦不等则确凿为 **`mismatch_rows`**；
     - 若多重集与行数一致而仅 `ordered_row_digest` 不同：`DigestPacketSink` 在流式读取结果集时对**全部输出行（而非仅 `<= 5` 样本行）**以 `O(1)` 内存保存上一行排序键并实时检验本地相邻行排序键单调性：
       - 若全量行中任意相邻两行违反本地 `ORDER BY` 单调序 → 判 **`mismatch_order`**；
       - 若全部输出行均满足本地排序键单调序 → 归入**非一致审计桶 `tie_or_order_diff`**（**明确不计为 `match`**！说明：Go 侧未回传按键分段的区间摘要，`tidb-rs` 仅凭全量局部单调性无法证明重排完全发生在 Go 的等键值区间内，故不得命名为 `match_*`，而保留为需经 QA/`ab` 复核的独立审计类别）。
   - **其余全部无 `ORDER BY` 的读计划**（`TableReader`、`IndexReader`、`IndexLookUpReader`、带 `GROUP BY` 的 `HashAgg`/`StreamAgg`、`Selection`、`Projection` 等）：
     - 比对 **`rs_unordered_row_digest == expected_unordered && rs_row_count == expected_row_count`**；相等即 **`match`**（若此时 `!ts_pinned` 即 Phase 1 `MaxTS` 记 **`match_unpinned`**），不等则依 `ts_pinned` 判 **`mismatch_rows`**（已锁 TSO 实锤不一致）或 **`mismatch_unpinned_maxts`**（Phase 1 `MaxTS` 未钉时间戳下疑似并发写差）。

#### 3.3.4 可观测性与 `N9` 诊断整合

对齐 [N9 可观测性规格](../exceptions/N9-observability/spec.md)（统一 `StmtExecRecord` 与日志脱敏原则），扩展 `ShadowCompareRecord` 作为影子执行的统一产出对象，同时驱动三类输出：

1. **核心记录字段**（所有非 `match` 必录；`match` 仅累计指标且可配置按千分比抽样）：
   - `timestamp`（RFC3339）、`conn_id`、`sql_digest`（规划归一化哈希，待补全 `NormalizeDigest` 期间同步记录规范化文本哈希）、`normalized_sql`、`raw_sql_redacted`（严格遵日志规范 `D00.3` 与 `tidb_redact_log` 脱敏开关）、`param_types` 与脱敏绑定参数、`read_ts`（关键：可在 `tikv_gc_life_time` 窗口内对两边 100% 确定性复现）、`ts_source`（`last_query_info` | `unpinned_fresh` | `pd_injected`）、`ts_pinned`、`proto_mode`（`text` | `binary`）、`verdict`（枚举：`match` | `match_unpinned` | `both_error` | `tie_or_order_diff` | `mismatch_rows` | `mismatch_order` | `mismatch_cols` | `mismatch_warnings` | `mismatch_err` | `mismatch_err_msg` | `mismatch_shape` | `mismatch_plan_kv_under_zero_ts` | `mismatch_unpinned_maxts` | `nondeterministic_func` | `nondeterministic_limit` | `unsupported` | `ruled:<id>` | `skipped_gc` | `skipped_schema_drift` | `skipped_schema_lag`）、`blocked_by`（可选，由 `tidb_base::blocked::blocked_by` 提取的未移植模块标签）、`ruling_id`（可选，`ruled:<id>` 对应的台账编号）、`expected_digest` / `actual_digest`（含列摘要、有序/无序行摘要、行数、warning 数、错误码/SQLSTATE/错误消息摘要）、`rs_explain_brief`（简短物理算子树描述）、`rs_sample_rows`（仅在不一致时记录前 `<= 5` 行且总量 `<= 4 KiB`，经 `tidb_redact_log` 策略脱敏）。
2. **三大导出面**：
   - **结构化 JSONL 文件**：由配置 `--shadow-mismatch-log=<path>` 控制输出与轮转，供 QA CI 归档及离线脚本抓取 `read_ts + SQL` 复现；
   - **Prometheus 指标（`crates/metrics` 统一注册）**：
     - TiProxy 侧：`tiproxy_shadow_requests_total{cmd,action}`（`action`: `shadowed` | `state_synced` | `excluded` | `pinned`）、`tiproxy_shadow_dropped_total{reason}`（`reason`: `queue_full` | `global_limit` | `no_backend` | `stale_age` | `sync_failed`）、`tiproxy_shadow_skipped_total{reason}`（`reason`: `preserve_warnings` | `calc_found_rows` | `streaming_large` | `cursor_or_long_data` | `dirty_txn`）、`tiproxy_shadow_resync_total{result}`、`tiproxy_shadow_ts_fetch_duration_seconds`；
     - `tidb-rs` 侧：`tidbrs_shadow_compare_total{verdict}`、`tidbrs_shadow_unsupported_total{block}`、`tidbrs_shadow_compare_duration_seconds`；
   - **HTTP 诊断端点（新栈 `crates/server` 实现 + PoC 2 行路由转发，遵守 `#609 Q5`）**：有界只读环形缓冲区 `ShadowMismatchBuffer` 与 `GET /shadow/mismatches?limit=100` 处理逻辑实现于新栈 `crates/server/src/shadow.rs` / `crates/server/src/http_status.rs`（默认内存容量上限 e.g. 1,000 条、仅输出脱敏后记录）；`crates/poc/server/src/status.rs` 仅保留 2 行路由转发至该新栈处理器（直至 `D03.2` 退役 PoC 状态服务）。

---

## 4. 分阶段交付计划、接口定义、待定决策与验收门禁

### 4.1 跨三仓并行实施计划

```text
Workstream C (QA CI): 部署拓扑 & 签名证书分发 ───────────► 对接验收 & READ ONLY 标记用例
                                                                      ▲
Workstream A (TiProxy): A1 服务发现过滤+静态配置 ─► A2 分类器+ps映射 ─┼─► A3 摘要+队列+Phase1 TS ─► A4 Phase2 PD TSO
                                                         ▲            │
Workstream B (tidb-rs): B1 Token+Config+SessionStates ───┘            │
                        B2 External(ts)只读路径 ──► B3 线协议+摘要+N9 ┘
前置独立硬依赖: #582 (字节级SQL解析, QA上线门禁) | VS2-08 (Domain切流) & VS2-09 (显式事务, 显式事务影子前提)
```

| 阶段 | 包含子任务（跨仓库可并行） | 依赖 | 目标可验证里程碑 |
|---|---|---|---|
| **Phase 0：发现与身份基础（并行开工）** | • **TiProxy A1**：实现主池 `labels["role"] == "read-only"` 强制过滤 + 影子观测池 + 静态 `[shadow]` 配置<br>• **`tidb-rs` B1**：实现 `tidb_session_token`（含仅证书验签 + `ControlRuntime` 10m 重载）、`GET /config`、`SET SESSION_STATES`（Parser + Executor + `DecodeSessionStates` + 预处理 DML 墓碑处理） | 现有 `main`（无前置外部阻塞） | TiProxy 主池绝对不把只读 `tidb-rs` 节点纳入写路由；通过 Go → TiProxy → `tidb-rs` 完整跑通 `SHOW SESSION_STATES` → token 认证 → `SET SESSION_STATES` 往返（保留系统/用户变量与 `stmt_id`）。 |
| **Phase 1a：`autocommit=1` 影子读核心闭环** | • **TiProxy A2 & A3**：基于 `tidb/pkg/parser` 分类器、漂移钉死/重同步、`psIDMapping`、有界队列、流式 `SHA-256` 双摘要（`cmd_processor_exec.go`）、`LastQueryInfoTsProvider`（含 `warning_count > 0` 保护与 RR 事务缓存）<br>• **`tidb-rs` B2 & B3**：`ReadTsSource::External(u64)`、`COM_SHADOW_EXEC` + `DigestPacketSink`、`PhysicalPlanRef` 计划感知判定、JSONL + Prometheus + `/shadow/mismatches` | Phase 0 完成（**不等待 `VS2-09`**） | 在 `autocommit=1` 文本协议与预处理（`COM_STMT_PREPARE`/`EXECUTE`）下，`SELECT`（含 `TableDual`、范围读、聚集、排序）实现全链路异步比对；故意在 `tidb-rs` 注入行/列/警告/错误差 100% 捕获；杀停或阻塞 `tidb-rs` 对主流量零报错、延迟零退化。 |
| **Phase 1b：QA CI 全量上线与显式事务影子扩展** | • **`#582`** 字节级 SQL 解析合入<br>• **`VS2-08` + `VS2-09`** 合入后：TiProxy 放开无写显式事务内读影子（含 RR 事务单次取 TS 与 RC `max(start_ts, for_update_ts)`）<br>• **QA C1**：CI 环境部署 `app → TiProxy → {tidb-go, tidb-rs}`，对未合入上游 PR `72996` 的 Go `v8.5.8` 主节点**配置 RSA 或 Ed25519 签名证书**（`tidb-rs` 拒绝旧版未哈希原始 JSON ECDSA 令牌；主 Go 节点升级至含 PR `72996` 的修复版本后 ECDSA 亦完全互通），在 Phase 1 `last_query_info` 下对 `FOUND_ROWS()`/`@@last_plan_from_*` 依赖用例配置排除（或启用 `unpinned_fresh`），校验 `/metrics` & `/shadow/mismatches`，按需要接入 `BEGIN /*T![tidb_rs_read_only] READ ONLY */` 标记回归用例 | Phase 1a + `#582`（QA 上线门禁）+ `VS2-08`/`VS2-09`（显式事务门禁） | QA 既有 CI 套在真实混合集群中稳定运行影子读：`mismatch_rows`/`mismatch_cols`/`mismatch_err`/`mismatch_err_msg`/`mismatch_warnings`/`mismatch_plan_kv_under_zero_ts` **均清零**（预期差归类到 `unsupported` / `ruled:<id>` / `nondeterministic_*` / `skipped_*`）。 |
| **Phase 2：TiProxy 合批 PD TSO + Go 注入** | • **TiProxy A4**：实现 `PdInjectedTsProvider`（复用 `ShadowReadTsProvider` 接口），接入 PD 合批 TSO 客户端并下发一次性 TS 至 Go<br>• **Go TiDB 补丁分支（`dulao5/tidb` v8.5.8）**：接收一次性读 TS 并旁路 `MaxTS` / 低精度 TSO | Phase 1a 验证稳定后独立推进 | 彻底消除并发写下 `MaxTS`（`start_ts == u64::MAX` 即 `18446744073709551615`，`ts_pinned = false`）引起的 `mismatch_unpinned_maxts`，消除 `@@tidb_last_query_info` 额外往返、QPS 翻倍与 `SHOW WARNINGS`/`FOUND_ROWS()`/`@@last_plan_from_*` 副作用。 |

### 4.2 核心跨仓接口与配置定义（严禁包含任何项目 ID）

#### 4.2.1 TiProxy 配置结构（`TP lib/config/`）

```go
type ShadowConfig struct {
    Enabled                 bool          `yaml:"enabled" toml:"enabled" json:"enabled" reloadable:"true"`
    TsMode                  string        `yaml:"ts-mode" toml:"ts-mode" json:"ts-mode" reloadable:"true"` // "last_query_info" (Phase 1) | "unpinned_fresh" (Phase 1') | "pd_injected" (Phase 2)
    SkipPkUkPointGet        bool          `yaml:"skip-pk-uk-point-get" toml:"skip-pk-uk-point-get" json:"skip-pk-uk-point-get" reloadable:"true"` // Phase 1 识别单表 PK/UK 等值点查时直接发 read_ts=MaxUint64, ts_pinned=false 省去 1 次 RTT
    Backends                []string      `yaml:"backends,omitempty" toml:"backends,omitempty" json:"backends,omitempty" reloadable:"true"` // 可选静态只读后端（绕开或补充 etcd）
    IncludeExplain          bool          `yaml:"include-explain" toml:"include-explain" json:"include-explain" reloadable:"true"`
    SafeLastStmtState       bool          `yaml:"safe-last-stmt-state" toml:"safe-last-stmt-state" json:"safe-last-stmt-state" reloadable:"true"` // Phase 1 默认 true: warning_count>0 或 SQL_CALC_FOUND_ROWS 等场景跳过读 @@tidb_last_query_info
    SampleRate              float64       `yaml:"sample-rate" toml:"sample-rate" json:"sample-rate" reloadable:"true"` // [0.0, 1.0]
    MaxConnQueueLen         int           `yaml:"max-conn-queue-len" toml:"max-conn-queue-len" json:"max-conn-queue-len" reloadable:"true"` // 默认 256
    MaxConnQueueBytes       int64         `yaml:"max-conn-queue-bytes" toml:"max-conn-queue-bytes" json:"max-conn-queue-bytes" reloadable:"true"` // 默认 16 MiB
    MaxTotalQueueBytes      int64         `yaml:"max-total-queue-bytes" toml:"max-total-queue-bytes" json:"max-total-queue-bytes" reloadable:"true"` // 默认 256 MiB
    MaxConcurrency          int           `yaml:"max-concurrency" toml:"max-concurrency" json:"max-concurrency" reloadable:"true"` // 影子执行全局协程/转发并发上限
    ExecTimeout             time.Duration `yaml:"exec-timeout" toml:"exec-timeout" json:"exec-timeout" reloadable:"true"`
    TokenVerifyTimeout      time.Duration `yaml:"token-verify-timeout" toml:"token-verify-timeout" json:"token-verify-timeout" reloadable:"true"`
}
```

#### 4.2.2 TiProxy Go 内部核心接口

```go
type StmtShadowClass uint8

const (
    ShadowClassExclude StmtShadowClass = iota // 主连执行，不发影子（含写后同事务读）
    ShadowClassCompare                        // 主连执行 + 摘要 + 异步影子复跑比对
    ShadowClassStateSync                      // 仅向影子镜像会话状态（SET / USE / PREPARE / BEGIN / COMMIT 等）
    ShadowClassPinSession                     // 临时表 / LOCK TABLES / GET_LOCK 等，暂停影子或事务边界重同步
)

type WireDigest struct {
    ProtoMode       uint8    // 0 = text, 1 = binary
    ResultKind      uint8    // 1 = OK, 2 = ResultSet, 3 = ERR
    ColDigest       [32]byte // SHA-256 of ColumnDefinition41 payloads
    OrderedDigest   [32]byte // SHA-256 chain of row payloads
    UnorderedDigest [32]byte // 4 x u64 wrapping sum of row SHA-256
    RowCount        uint64
    AffectedRows    uint64
    WarningCount    uint16
    ErrCode         uint16
    SQLState        [5]byte
    ErrMsgDigest    [32]byte // SHA-256 of ERR packet message bytes
}

// ShadowReadTsProvider 屏蔽 Phase 1 (last_query_info)、Phase 1' (unpinned_fresh) 与 Phase 2 (pd_injected) 差异
type ShadowReadTsProvider interface {
    BeforePrimaryExec(ctx context.Context, meta *StmtExecMeta) (rewrittenSQL []byte, preTS uint64, err error)
    AfterPrimaryExec(ctx context.Context, primaryIO pnet.PacketIO, meta *StmtExecMeta, preTS uint64) (readTS uint64, pinned bool, tsSource string, skipReason string)
}
```

#### 4.2.3 `tidb-rs` 侧接口与二进制信封契约

- **`tidb-privilege`（`crates/privilege/src/session_token.rs`）**：
  - `pub struct SessionTokenCertStore`：持有 `cert_path: String`、`key_path: String`、`certs: Vec<CachedSigningCert>`，暴露 `reload_from_disk(&self) -> Result<(), Error>`、`validate_token(&self, token_bytes: &[u8], username: &str, hostname: &str) -> Result<(), Error>` 与 `create_token(&self, username: &str, hostname: &str) -> Result<SessionToken, Error>`；由 `crates/poc/server/src/main.rs` 启动 `ControlRuntime` 定时重读（10m 周期，旧证书保留 15m）。仅配置 `cert_path` 时按证书公钥类型/曲线与（RSA 所需的）`SignatureAlgorithm` 派发验签（RSA PKCS1v15/PSS、Ed25519、全曲线固定 `SHA-256` ECDSA [`P-256`/`P-384`/`P-521`]，详见 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md)）。
- **`tidb-sessiontxn`（`crates/sessiontxn/src/sctx.rs`）**：
  - `ReadTsSource::External(u64)`：挂接于 `TxnContextProvider::read_ts_source`，覆盖 `optimistic_advise_optimize_with_plan` 与 `low_resolution` 路径，经 `Session` / `SessionCore` 控制一次语句或显式事务的恒定外部快照绑定（区分受钉扎 `0 < ts < i64::MAX`、无锁定 `u64::MAX` 与非 KV `0`）。
- **`tidb-server`（`crates/server/src/shadow.rs`、`http_status.rs` & `conn.rs`）**：
  - `http_status.rs` 与 `shadow.rs` 承载脱敏 `GET /config`、`ShadowMismatchBuffer` 与 `GET /shadow/mismatches` 逻辑（`crates/poc/server/src/status.rs` 仅留 2 行路由转发）。
  - `ComShadowExec` 扩展命令号 `0xf8` 载荷布局（不含外层 `0xf8` 命令字节；全部整数采用小端序；固定头共 **`165` 字节** `[0..165]`）：
    - `[0]` (1B): `spec_version = 1`
    - `[1]` (1B): `flags`（bit 0: `ts_pinned`; bit 1: `ts_source_pd_injected`; bit 2: `is_in_explicit_txn`; bit 3: `ts_source_unpinned_fresh`）
    - `[2..10]` (8B): `read_ts: u64`
    - `[10]` (1B): `result_kind: u8`（`1=OK, 2=ResultSet, 3=ERR`）
    - `[11..43]` (32B): `expected_col_digest: [u8; 32]`
    - `[43..75]` (32B): `expected_ordered_digest: [u8; 32]`
    - `[75..107]` (32B): `expected_unordered_digest: [u8; 32]`
    - `[107..115]` (8B): `expected_row_count: u64`
    - `[115..123]` (8B): `expected_affected_rows: u64`
    - `[123..125]` (2B): `expected_warning_count: u16`
    - `[125..127]` (2B): `expected_err_code: u16`
    - `[127..132]` (5B): `expected_sql_state: [u8; 5]`
    - `[132..164]` (32B): `expected_err_digest: [u8; 32]`
    - `[164]` (1B): `inner_cmd: u8`（`0x03` = `COM_QUERY` | `0x17` = `COM_STMT_EXECUTE`）
    - `[165..]`: `inner_payload: &[u8]`（原始包体不含 4B MySQL 头；`&payload[164..]` 即完整的内部 `inner_cmd || inner_payload` 命令帧）
  - 配置项（落 `crates/base/src/config/types_gen.rs` 扩展或 CLI / server config，**严禁含项目 ID**）：
    - `--shadow-exec-enabled`（布尔，默认 `false`）、`--shadow-mismatch-log`（文件路径，可选）、`--shadow-mismatch-buffer-size`（默认 `1000`）、`--shadow-schema-wait-timeout`（Schema 滞后有界等待上限，默认 `0` 或 e.g. `50ms`）。

---

### 4.3 决策清单（严格按宪章第九条划分）

#### 4.3.1 需要负责人决策（宪章第九条 1 — 对外/拓扑/契约影响）

| # | 议题 | 选项 / 裁定内容 | 维护者建议与理由 |
|---|---|---|---|
| **S1** | **拓扑发现前缀对账（`D06.5 D1` vs `ADR 0009 D3`）** | **(a)** `tidb-rs` 保持写 `/topology/tidb/<ip>:<port>/{info,ttl}` + 强制 `"role": "read-only"`，TiProxy 改造成主池强制按 `"role": "read-only"` 剔除并导流进影子池（同时兼容 `/topology/tidb-rs/`）；<br>**(b)** `tidb-rs` 改为写 `/topology/tidb-rs/<ip>:<port>/{info,ttl}` 且不写入 `/topology/tidb/`（同时 TiProxy 主池仍保留 `"role": "read-only"` 防呆过滤）。 | **推荐 (a)**：维持与 `D06.5` 已决 `D1` 一致，TiDB Dashboard 与 `information_schema.cluster_info` 自动可见，无需反复改写 `tidb-rs` 默认配置，且 TiProxy 强制标签过滤从代码层消除了写流量误入风险。 |
| **S2** | **`tidb_session_token` 密钥算法支持、ECDSA 摘要与 `hostname` 绑定** | **已决更新（负责人 2026-12-03 取代 2026-12-02 曲线哈希裁定，详见 [session-token-ecdsa-spec.md](../D04.1-privilege/session-token-ecdsa-spec.md)）**：全面支持 **RSA、Ed25519 与 ECDSA（`P-256`/`P-384`/`P-521`）** 三种证书密钥类型，均仅由证书公钥派发（不依赖私钥）：<br>• **RSA / Ed25519**：匹配 Go TiDB（RSA 按公钥类型 + 证书 `SignatureAlgorithm` 区分 PKCS1v15/PSS，Ed25519 直接验证）；<br>• **ECDSA**：对齐上游 `release-8.5` PR `72996`——**全曲线（`P-256`/`P-384`/`P-521`）统一对完整规范化 token JSON 计算固定 `SHA-256` 摘要**，再执行 ASN.1 签名与验签（取代原按曲线选哈希与 `R40` P-521 拒签延伸）；<br>• **`hostname` 与账号绑定**：新增 `hostname`（`json:"hostname,omitempty"`，空值省略以兼容旧版无主机令牌），精确区分大小写比对匹配权限账号 `(auth_user, auth_host)`；<br>• **拒绝旧版原始 JSON ECDSA 令牌**：负责人确认不引入上游的升级期旧格式降级开关，`tidb-rs` 无条件拒绝未哈希原始 JSON ECDSA 令牌。 | **已决执行**：主 Go 节点升级至含上游 PR `72996` 的修复版本后，RSA / Ed25519 / ECDSA（`P-256`/`P-384`/`P-521`）三类证书全部双向互通；若主 Go 节点仍为未打补丁的 `v8.5.8`，跨版本 ECDSA 影子连接将以 `1045` 被拒（已知局限），QA 与混合集群继续采用 RSA 或 Ed25519 证书。 |
| **S3** | **Phase 1 `SELECT @@tidb_last_query_info` 副作用、延迟与替代模式取舍** | **(a)** 启用 `safe-last-stmt-state = true`（`warning_count > 0` 与 `SQL_CALC_FOUND_ROWS` 跳过读 `@@tidb_last_query_info`）并默认配合 **AST 单表 PK/UK 点查跳过**（`skip-pk-uk-point-get = true`，省去无谓 RTT）——坦诚声明：受限“无法预知下一条语句”，**Phase 1 `last_query_info` 无法完全免除对普通 `SELECT` 后 `FOUND_ROWS()`（`3 → 1`）、`@@last_plan_from_*`、+1 Go RTT 及 Go `statements_summary`/QPS 翻倍的影响**，依赖这些观测面的 QA 用例需排除或采用 (c)；<br>**(b)** 全量追查且不做 `warning_count` 守卫（会破坏 `SHOW WARNINGS`）；<br>**(c)** 在纯读/单写入 QA 套件（如 `sysbench oltp_read_only`）直接选用可选 **Phase 1'（`ts-mode = "unpinned_fresh"`）**：完全不查 `@@tidb_last_query_info`，`tidb-rs` 以本地新 TSO 对比，**零额外 RTT、零会话状态破坏、零 Go QPS 翻倍**。 | **推荐默认 (a)（`last_query_info` + `warning_count > 0` 保护 + PK/UK 跳过），并在纯读 QA 压测开放 (c) `unpinned_fresh`**：先以无害且诚实的边界保住 `SHOW WARNINGS` 并降低点查开销，再以 Phase 2（`pd_injected`）彻底根除全部副作用。 |
| **S4** | **QA `MaxTS` 点查假不一致在 Phase 1 的处理门槛** | **(a)** 允许 `External(u64::MAX)`（`start_ts == 18446744073709551615` 且 `ts_pinned = false`，含 AST 跳过单表 PK/UK 等值点查省 1 次 RTT）在 `tidb-rs` 走本地 `MaxTs` 并以 `mismatch_unpinned_maxts` 独立分类上报（QA 单写者/纯读阶段零误报；并发写阶段仅作信息告警而非阻塞红灯）；<br>**(b)** Phase 1 对 `start_ts == u64::MAX` 的 KV 点查一律跳过比对，全部等 Phase 2 再纳入影子比较。 | **推荐 (a)**：因为 `u64::MAX` 与非 KV 的 `0` 在 Go `@@tidb_last_query_info` 中完全可区分，且 QA CI 中 `oltp_read_only` 及多数单连接点查用例没有同毫秒并发写，`match_unpinned` 可在 Phase 1 立即验真 `Point_Get` 编码和结果。 |
| **S5** | **opt-in 影子执行线协议扩展与诊断观测面（`CONSTITUTION.md` §9.1(a)/(c)）** | **(a)** 批准新增默认关闭的 opt-in 外部契约：`COM_SHADOW_EXEC (0xf8)` 扩展命令号、CLI/配置项 `--shadow-exec-enabled`（默认 `false`）、`--shadow-mismatch-log`、`--shadow-mismatch-buffer-size`、`--shadow-schema-wait-timeout`、诊断端点 `GET /shadow/mismatches`，以及 `N9` 扩展指标 `tidbrs_shadow_*`；<br>**(b)** 不引入新 `COM_*` 命令号，改用 2 次 RTT 方案 B（`SET @@tidb_shadow_context`）及仅日志文件导出。 | **推荐 (a)**：全部新接口均严格受 `--shadow-exec-enabled = false` 门控，对普通 MySQL 客户端与生产默认行为零影响，且避免双倍小包 RTT 与 `ResetContextOfStmt` 污染。 |

#### 4.3.2 维护者已定（宪章第九条 2 — 内部架构、实现分割与测试）

1. **内部流式摘要槽与分层边界**：在 `tidb-server` `dispatch` 层提取 `ShadowExecSpec` 后将 `&payload[164..]` 直接交回原生 `dispatch`，输出端以 `PacketSink` / `DigestPacketSink` 实现零网络回传流式哈希，保持 `crates/session` 及以下分层零线协议感知（外部命令号/开关/指标合约交由 §4.3.1 **S5** 裁定）。
2. **统一使用 `SHA-256` 线缆双摘要（链式有序 + 四路 64 位模加无序）**：两边分别直接复用 Go 标准库 `crypto/sha256` 与 `tidb-rs` 现有 `sha2 = "0.10"`，拒绝使用裸 XOR（防相同行互相抵消）。
3. **TiProxy 粗分类复用 `go.mod:25` 已有 `pkg/parser`**：不用现有受注释/反引号局限的浅 `lex.Lexer` 承担影子路由判定，杜绝因 `/*T![...]*/`、`#` 注释或 `FOR SHARE` 导致的误路由。
4. **`DecodeSessionStates` 对 Go 预处理写语句采用保留 `stmt_id` 的延迟报错占位（Tombstone）**：防止一条 `INSERT` 预处理语句毒化整条 `SET SESSION_STATES` 恢复流程；`SessionStates.bindings` 为空时 no-op，非空时严格返回 `1235 blocked-by:D13.2`。
5. **在位重同步前置 `COM_RESET_CONNECTION` 与预处理 `lastBoundParamTypes` 重写**：已有影子连接重同步必须先发 `COM_RESET_CONNECTION (0x1f)` 再发 `SET SESSION_STATES` 并重置恒等 `psIDMapping`；每条影子 `COM_STMT_EXECUTE` 均改写为 `new_params_bound_flag = 1` 携带缓存参数类型，杜绝丢包错位。
6. **双向 Schema 保护、`rulings.toml` 对齐与 GC 降级**：`tidb-rs` 通过 `InfoCache::get_by_snapshot_ts` 检查历史 DDL 漂移（不可匹配归 `skipped_schema_drift`），对比 `synced_ts` 处理滞后 DDL（归 `skipped_schema_lag`），遇到 `9006` 归 `skipped_gc`，并按 `docs/testing/result-comparison.md` 与 `rulings.toml` 严格对齐 `both_error`、`ruled:<id>`、浮点聚集（归 `mismatch_rows`）及全行流式排序单调性校验（`mismatch_order` vs 非一致审计 `tie_or_order_diff`）。

---

### 4.4 可量化验收门禁标准

所有工作流合入对应分支及首次联合上线 QA CI 前，必须逐条满足下表全部验证条件：

| 维度 | 具体验收项与可量化通过标准 |
|---|---|
| **1. 安全隔离与零写渗透（P0 硬门禁）** | • TiProxy 单元与集群集成测试证明：无论是否配置 `balance.label-name`，`PDFetcher` 主路由池 **0 个** `labels["role"] == "read-only"` 或 `/topology/tidb-rs/` 实例；<br>• 在只配置 1 台 `tidb-rs` 与 0 台 Go TiDB 时，普通客户端连接 TiProxy 收到 `ErrNoBackend`（**0 条写/事务流落入 `tidb-rs`**）。 |
| **2. 非侵入性、降级、延迟分拆与有界内存（SLO 门禁）** | • **故障与反压隔离门禁（Phase 1 & Phase 2 通用）**：对 `app → TiProxy → {tidb-go, tidb-rs}` 压测期间：(a) 强杀 `tidb-rs` 进程；(b) 对 `tidb-rs` 注入 5 秒网络黑洞/慢查询打满 `max-conn-queue-len`（验证 `tiproxy_shadow_dropped_total{reason="queue_full"}` 单调增长）；(c) 返回大于 `64 MiB` 结果集（`> 16 MiB` 多包拆包）。结果：**相对健康影子基线的应用侧 P99 延迟增幅 < 5%、错误率 0%、TiProxy 进程 RSS 不随结果集行数线性增长**；<br>• **代理总延迟开销门禁（< 5% P99 相对无影子 TiProxy）**：适用于 **Phase 2（`pd_injected`）** 与 **Phase 1'（`unpinned_fresh`）**；Phase 1（`last_query_info`）明确记录“每条未缓存且未跳过 PK/UK 点查的影子语句 +1 次同步 Go RTT”（显式 RR 事务内后续读已缓存且 AST 跳过 PK/UK 点查 0 额外 RTT）；<br>• Phase 1 下对执行前含 warning 的语句（`warning_count > 0`）验证紧随其后的 `SHOW WARNINGS` **100% 完整返回，未被 `@@tidb_last_query_info` 覆盖**（并在 QA 手册显式标注 `FOUND_ROWS()` / `@@last_plan_from_*` 在 `last_query_info` 模式下需测试排除）。 |
| **3. 会话同步、令牌与 `param_types` 抗丢包（`SET SESSION_STATES`）** | • **S2 密钥、防篡改与账号绑定单测**：覆盖 **RSA、Ed25519、ECDSA 全部三种密钥类型（含 `P-256`/`P-384`/`P-521` 全曲线固定 `SHA-256`）**，仅由公钥证书派发：对**每一种密钥类型**，凡签发后篡改 `hostname`、删去已签名 `hostname`、篡改 `sign-time` 或 `expire-time`、以及未哈希原始 JSON ECDSA 令牌 **必须 100% 被拒绝**；验证 `(auth_user, auth_host)` 精确大小写用户名与匹配主机绑定；**跨实现互通测试**：修复后 Go（含 PR `72996`）真实签发的 **RSA（PKCS1v15 与 RSA-PSS）、Ed25519 与 ECDSA（`P-256`/`P-384`/`P-521`）** 令牌在 `tidb-rs` 上 100% 验签通过；<br>• **M2 预处理 `param_types` 丢包恢复测试**：在 `queue_full` 或采样规则下**故意丢弃首条（及类型重绑首条）`new_params_bound_flag = 1` 的 `COM_STMT_EXECUTE`**，验证紧随其后的 **`new_params_bound_flag = 0` `COM_STMT_EXECUTE` 在 `tidb-rs` 仍 100% 正确解码执行且 0 不一致**；<br>• **集群会话端到端 + 在位重同步**：在 Go TiDB 执行系统变量、用户变量 `@x`、`USE db`、文本/二进制只读 `PREPARE` 及 1 条 DML `PREPARE`（验证墓碑占位不炸断），以及非空 `bindings` 返回 `1235 blocked-by:D13.2`；触发 `SHOW SESSION_STATES` → token 认证 → `COM_RESET_CONNECTION` + `SET SESSION_STATES` 在位重同步，验证残留语句/变量清零且只读 `stmt_id` **100% 还原**、后续 `psIDMapping` 跨多轮执行正确。 |
| **4. 摘要准确性与故意故障注入 100% 捕获** | • Go 与 Rust 对 100+ 组典型类型（整型/无符号/浮点/Decimal/JSON/Time/Datetime/Date/Enum/Set/NULL/长字符串 >16 MiB、`ClientDeprecateEOF` 开/关、文本/二进制双协议、`COM_QUERY` 中途 `ERR`）产出完全逐字节一致的 `ColDigest`、`OrderedDigest`、`UnorderedDigest`、`ErrMsgDigest`；<br>• **故障注入矩阵测试（强制 100% 检出，0 漏报）**：故意使 `tidb-rs` 与 Go 在以下场景存在 1 处微小差异，断言全数落入对应 `verdict` 并生成含可重放 `read_ts` 的 JSONL 与 `/shadow/mismatches` 条目：(1) 篡改单行单列值为不同内容（`mismatch_rows`）；(2) 无唯一键表漏 1 行或重行（检验多线程/多份行多重集模加不抵消，`mismatch_rows`）；(3) 浮点 `SUM`/`AVG` 精度差（保持归入 `mismatch_rows`）；(4) `ORDER BY pk` 乱序，以及无唯一键 `ORDER BY` 在第 `> 5` 行处出现排序单调性违反（流式全行检查捕获 **`mismatch_order`**，而非盲信前 5 行样本）；(5) 列别名/数据类型长度微小变更（`mismatch_cols`）；(6) warning 数相差 1（`mismatch_warnings`）；(7) Go 成功而 `tidb-rs` 报 `1054`/`1146` 非桩错误（`mismatch_err`）；(8) 两边返回相同 `(err_code, sql_state)` 但错误消息文本不同（严格判 **`mismatch_err_msg`** 而非 `both_error`）。 |
| **5. 分类语义准确度** | • 构造含 `NOW()`/`RAND()` 与无唯一键 `LIMIT 5` 的查询 → 验证仅记入 `nondeterministic_*`，确定性不一致率为 0；<br>• 构造尚未移植特性的语句返回 `1235 (blocked-by:...)` 或 `N11 D11` `tidb_rc_read_check_ts` → 归类 `unsupported`，匹配 `docs/testing/rulings.toml`（如 `R44`）→ 归类 `ruled:<id>`，绝不报成未裁定 `mismatch_err`；<br>• 模拟注入过旧 `ts` 触发 TiKV `9006` → 归类 `skipped_gc`；<br>• 模拟 Go 执行 DDL 建列/表后立刻以 `external_ts > tidb-rs synced_ts` 发起 `SELECT` → 验证有界等待刷新或归类 **`skipped_schema_lag`**（不报 `mismatch_err`）。 |
| **6. 端到端 QA CI 试跑与显式事务就绪门禁** | • `sysbench oltp_read_only`（`--skip_trx=on` 阶段 1a；`VS2-08`+`VS2-09` 合入后含 `--skip_trx=off` 及 `READ COMMITTED` / `REPEATABLE READ` 阶段 1b）运行影子读：**确定性不一致率 = 0**；<br>• 在 `#582` 落地后跑通含非 UTF-8 字符集用例的 QA CI 全集（允许 `unsupported` 按基线递减，所有 `mismatch_{rows,order,cols,warnings,err,err_msg,shape,plan_kv_under_zero_ts}` **严格等于 0**）。 |
