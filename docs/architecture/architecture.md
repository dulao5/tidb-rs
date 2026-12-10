# tidb-rs 架构文档

> 基线：tidb-rs `origin/main` 88f5c060（2026-12-10），对标 Go TiDB v8.5.8（commit 8b857efa2）。
> 本文按代码里真实的 crate、类型和函数写；路径均相对 tidb-rs 仓库根目录。
> 注意：`README.md` 的“已实现/未实现”清单描述的是冻结的 PoC，已经过时；个别模块头注释（如 `planner/src/core/optimizer.rs`、`find_best_task.rs`）也落后于代码。判断某个 Go 函数是否已移植，以 `// go:` 标记为准。

## 0. 总览：一个二进制，两套栈

| | 旧栈（PoC，冻结） | 新栈（逐块移植 Go v8.5.8） |
|---|---|---|
| crate | `crates/poc/*`、`mysql-protocol`、`sql`（ADR 0004 的 IR）、`meta`、`distsql` | `layers.toml` 中 rank 0–16 的分层 crate |
| 状态 | 只修崩溃和正确性问题（Rule 13，2026-12-01） | 每个函数带 `// go: <Func> L1/L2` 标记 |
| 作用 | 新栈还不支持的语句的兜底 | 计入进度的唯一来源：strict 模式下运行且结果与 Go 相同 |

唯一的服务进程是 `tidb-server`（入口在 `crates/poc/server/src/main.rs`）。每条语句由路由器决定走哪套栈：

```
--new-stack=off       全部走 PoC
--new-stack=fallback  新栈能做就做；在打开执行器之前遇到未移植的边界（blocked）就回滚会话、交给 PoC
--new-stack=strict    新栈做不了就返回 1235，并写明卡在哪个块（压测、对比都用这个模式）
```

### 一条 SELECT 的完整路径（新栈）

```
TCP accept ── Server::on_conn (server/src/server.rs) ── ExecPool::spawn_connection
  └ ClientConn::handshake → open_session_and_do_auth → IDriver::open_ctx
  └ ClientConn::run → dispatch → dispatch_com_query → handle_query_bytes（tidb_parser::parse）
      └ Router::query（poc/session/src/router）: 会话条件 → schema 检查 → 选栈
          └ TiDBContext::execute_stmt（server/src/driver_tidb.rs）
              └ Session::execute_stmt（session/src/session.rs）
                  prepare_txn_ctx(TSO future) → reset_context_of_stmt → Compiler::compile
                    └ optimize_stmt：try_fast_plan（PointGet）或
                      logical_optimize → physical_optimize(FindBestTask) → post_optimize
                  ExecStmt::exec → build_executor → open
  └ write_result_set → write_column_info → write_chunks
      每个 chunk：ResultSet::next → Executor::next → TableReader → distsql select_result
                 → copr worker → client-rust CopSender → TiKV（Go chunk 格式解码）
  └ FinishExecuteStmt：slow log、statements summary
```

## 1. 服务器框架

**启动**（`crates/poc/server/src/main.rs::main`）依次：解析参数与 TiDB 配置（与 Go `cmd/tidb-server` 一致，含 `--config-strict`）→ 日志与 metrics → 数据面运行时 `tidb_runtime::Runtime`（Steal 或 NoSteal 拓扑）→ 准入 `Admission`（Go 的 token-limit）→ 控制面运行时 `ControlRuntime`（独立 2 线程，承载 status 端口、PD TSO、etcd、schema/权限/sysvar 同步循环，保证重 SQL 不会饿死 lease 续约）→ TLS → `ServerSessionManager` → 启动 domain 并等首次 stats 加载 → 绑定监听。

**连接生命周期**：`crates/server/src/server.rs` 移植了 Go 的 `NewServer / Run / onConn / DrainClients / KillAllConnections`，支持 TCP、Unix socket、PROXY protocol v1/v2。关停顺序与 Go 相同：`/status` 先返回 500 → 等待 → 关 status → 关监听 → 排空连接（15s）→ 强杀（1s）→ 关 domain。连接循环里的 panic 用 `panic_guard::catch_unwind_future` 截住（Rule 12）。连接 ID 用全局 32/64 位分配（`conn_id.rs`），KILL 支持跨节点。

**线程模型**：一个 tokio 数据面池，连接任务就是语句任务，解析、计划、根执行器都在同一任务里跑，没有网络线程到执行线程的转手；只有并行算子的 worker 另起任务（N3）。

**TiProxy 与流量入口（ADR 0009）**：四种模式——① 影子读（Go 执行，tidb-rs 用同一 TSO 重算并比对摘要，已实现：`COM_SHADOW_EXEC` 0xf8、`shadow.rs`、`/shadow/mismatches`）；② 客户端直连只读 autocommit；③ 直连只读显式事务；④ TiProxy 按语句分流。

## 2. 网络协议处理

| 层次 | 实现 |
|---|---|
| 包编解码 | `server/src/packetio.rs`（16 KiB 缓冲、`0xffffff` 分包、动态 max_allowed_packet、读超时）；`compress.rs`（zlib/zstd 压缩协议） |
| 握手与认证 | `conn.rs`（handshake、auth switch、sha2/sm3）、`tls.rs`（rustls + auto-TLS）；插件：native_password、caching_sha2、tidb_sm3、tidb_auth_token(JWKS)、session_token。R39：sha2/sm3 非空密码必须走 TLS |
| 命令分派 | `ClientConn::dispatch`：COM_QUERY、COM_STMT_PREPARE/EXECUTE/FETCH/SEND_LONG_DATA/RESET/CLOSE、SET_OPTION、FIELD_LIST 等 |
| 结果编码 | `write_result_set` → `column.rs / dump.rs / result_encoder.rs`（Go 的 DumpTextRow / DumpBinaryRow 全量移植）；KILL 只在 chunk 边界检查，不会写出半包 |

**协议/方言分层（ADR 0010）**：① 协议适配层（`tidb-server`，rank 16，唯一接触线协议类型的地方）→ ② 协议无关的会话（`tidb-session`，输入 AST + Datum 参数，输出类型化 chunk 流 + 错误）→ ③ 语法前端（目前只有 MySQL）→ ④ 唯一的语义核心（planner、executor…）。rank ≤ 15 的 crate 看不到任何线协议类型，这为将来接 PostgreSQL 协议等留了位置。

## 3. 运行时（`crates/runtime`，rank 1）

- **池**：`ExecPool` 基于 tokio，Steal（多线程工作窃取，默认）或 NoSteal（每 worker 一个单线程运行时）。所有任务必须经 `ExecPool` 派生，以便装上时间片状态。
- **时间片与检查点**：Go 的 `HandleSQLKillerSignal` 位置对应 `ctx.checkpoint().await`：每次都检查 KILL 和内存，只有本次 poll 超过 1 ms 才让出；逐行循环用 `CheckpointStride(n)`。
- **队列**：Q1 准入（Go TokenLimiter）、Q2 按 store 的在途窗口（`tidb_store_limit`）、Q3 有界阻塞池。
- **取消**：`SqlKiller` + 会话级 `KillCancel` + 算子级 `ChildToken`。读 RPC 靠 drop future 取消；写 RPC 明确不允许靠 drop 取消（为写路径预留的约束）。
- **执行器约定（Rule 14）**：重算子拆成同步、单线程、无 channel 的 `*Core` 状态机（L1 移植）+ 保留 Go goroutine/channel 结构的外壳。已有：HashJoinCore、HashAgg Partial/Final/Unparallel Core、MergeJoinCore、IndexLookUpJoin / IndexHashJoin 内层 Core、NestedLoopApplyCore。
- **内存（`crates/memory`，A1）**：Tracker 树 + ActionOnExceed 链；`TrackedAlloc` 按实际分配字节计费（64 KiB 批量），取代 Go 的估算式 Consume 和 chunk 复用池；jemalloc 统计取代 HeapInuse。
- **N3 基准结论**（`docs/bench/n3-runtime.md`）：引入运行时无回退（中位数 −1.7%～+1.5%），暂不换 yatp 多级队列，1 ms 时间片保留。

## 4. SQL 解析（`crates/parser`，rank 1）

- 语法从 Go `parser.y` 机械转换（`tools/parser-port`），`build.rs` 用 cfgrammar/lrtable 生成 LR(1) 自动机（5,683 状态），并校验与 goyacc 的自动机同构；词法器手写。
- 3,235 条产生式，625 个已手工移植的语义动作（`tools/parser-port/check_handport.py`），其余产生式生成占位 `Node`。
- AST 目前只对 SELECT、集合运算、BEGIN/COMMIT/ROLLBACK、USE、SET、SHOW、SET SESSION_STATES、PREPARE/EXECUTE/DEALLOCATE、KILL、EXPLAIN 有真实变体；其他语句是 `Unported`，因此 DML/DDL 被拒绝或交给 PoC。
- `digester.rs` 是 Go `NormalizeDigest` 的 L1 移植，SQL digest 与 Go 一致。
- 元数据模型 `crates/model`（D06.1）由 tracker 的 `govec/cmd/rsgen` 从 Go 反射生成结构体，方法手工移植；`crates/types` 提供 Datum、MyDecimal、Time/Duration、JSON（A4）、vector、collation。

## 5. 优化器（`crates/planner`，rank 13，约 15.5 万行）

**计划表示（N1）**：逻辑计划放在每语句一个的 `PlanArena` 里，用 `PlanId` 引用；物理计划是 `Arc<dyn PhysicalPlan>` 树，写时复制；表达式是 `Arc<Expr>` 写时复制。计划 ID 按 Go 的分配顺序单独分配，所以 EXPLAIN 的 ID 与 Go 一致。

**流程**：`optimize_stmt`（应用全局绑定）→ 点查快速路径 `try_fast_plan`（PointGet / BatchPointGet）或完整路径 `do_optimize` = `logical_optimize` → `physical_optimize` → `post_optimize`。

**逻辑规则**按 Go 的 flag 顺序执行（`optimizer.rs::opt_rule_list`）：列裁剪、结果重排、建键、去相关、半连接改写、聚合消除、投影消除、MaxMin 消除、常量传播、外连接转内连接、谓词下推、外连接消除、分区处理、聚合下推、窗口推导 TopN、谓词简化、TopN 下推、Join Reorder（贪心 + DP，冲突检测）等。尚未移植：GcSubstituter、PushDownSequence、ResolveExpand。

**物理优化**：`find_best_task.rs`（memo、skyline 剪枝、表扫描/索引扫描/IndexMerge/PointGet）、`exhaust_physical_plans.rs`（HashJoin、IndexJoin、MergeJoin）、代价模型 v2（`plan_cost_ver2.rs`，v1 按例外 B5 不移植）、基数估计（`cardinality/*`）、Ranger（`ranger/*`）、动态分区裁剪（静态模式按 B1 不移植）。

**与 Go 计划一致的保证**：单元级用 govec 向量（Go 真实输出）；系统级每晚/每周比较 plan digest（`tools/weekly/plan-digest-expected.json` 棘轮）、slow log 字段（estRows/estCost 误差 1e-4）、EXPLAIN 整行相等。TPC-H SF1 22/22 条 EXPLAIN 与 Go 完全相同。

## 6. 执行器（`crates/executor`，rank 14，约 10.4 万行）

- **框架**：Volcano 模型 + chunk，`trait Executor: Send`，异步 `open / next / close`。`Compiler::compile` 是同步的（stats 同步加载、表缓存未命中时可重试）。`builder.rs` 按 `PhysicalKind` 构建执行器。
- **已有执行器**：PointGet、BatchPointGet、TableReader、IndexReader、IndexLookUp、Sort、TopN、Limit、Selection、Projection、UnionAll、CTE（含递归）、HashAgg、StreamAgg、HashJoin v1、MergeJoin、IndexJoin、IndexHashJoin、Apply（含并行）、MaxOneRow、TableDual、Show、Explain/EXPLAIN ANALYZE、MemTable、Set/Simple/Prepare/Deallocate。
- **未有**：IndexMergeJoin 执行器（D12.7 桩）、IndexMergeReader（D12.11，IM2 进行中）、Window、Shuffle、HashJoin v2、TiFlash/MPP、锁读（`blocked("X")`）。
- **表达式求值（N4）**：规划侧是 Go 形状的 `enum Expr`；每个函数只移植一份函数体（来自 Go 的行版本 `evalXxx`），由 `#[eval_fn]` 宏同时生成行驱动和向量驱动；执行侧编译为不可变的 `RpnProgram`，直接借用 chunk 列。是否向量化逐签名按 Go 的选择复现。不移植 Go 的 `vecEvalXxx`——这也是我们在 Go 向量化路径上发现一批 Go bug（R65、R67–R71 等）的原因。
- **下推与 TiKV 访问**：`crates/expr-pushdown`（D08.3）把表达式转 protobuf；`crates/store` 实现 distsql 请求构造、cop task 切分（region/bucket、paging、store-batch）、snapshot Get/BatchGet、backoff。底层用 `dulao5/client-rust` 分支替代 client-go（ADR 0008，L3 替换，契约是 client-go 可观察的读路径行为）。下推表达式的求值另用 TiKV 求值器做测试预言机（`expr-pushdown-oracle`）。

## 7. 缓存与数据结构

| 组件 | 位置 | 设计要点 |
|---|---|---|
| Schema cache | `crates/infoschema`（rank 9）、`crates/domain`（rank 12） | 只做 InfoSchema v2（多版本 + SIEVE 表缓存）；etcd 注册、后台 reload、MDL、schema validator；PD/etcd 故障时按 Go 规则继续用缓存 schema 到安全点过期（约 99 s） |
| Stats cache | `crates/statistics`（rank 10） | Handle + LFU/map 缓存、启动加载、sync load（singleflight，worker 在控制面运行时）、async load；表统计为 `Arc<Table>` 写时复制（N13）；stats v1 按 B2 视为无统计 |
| Plan cache | `planner/src/core/plan_cache*.rs`、`domain/src/plan_cache.rs`（A3） | 只做实例级 prepared plan cache：分片 RwLock、命中时按路径复制重建（不深拷贝）、按实际字节计费、默认开启；非 prepared plan cache 尚未移植（`blocked D13.1`）；会话级缓存不做 |
| Coprocessor cache | `store/src/copr/coprocessor_cache.rs`（D07.4） | 保留 Go 的准入规则和 key/value 字段；用分片 RwLock map + 零拷贝 `Bytes` + 采样 LRU（5 选 1）取代 ristretto；全进程一个 |
| Chunk | `crates/chunk`（rank 3，N5a） | Go 的列式格式 L1 移植（null bitmap、offsets、sel、RowContainer、chunk_in_disk）；不是 Arrow；缓冲区可零拷贝借用 TiKV 响应；列用 `triomphe::Arc` 共享；不做复用池 |
| 编解码 | `crates/codec`、`tablecodec`、`kv` | L1 移植，用 TiKV 的 crate 做逐字节测试预言机（ADR 0007） |

## 8. 会话、上下文与可观测性

- **Session（rank 15）**：协议无关、`Send`；`execute_stmt` 串起准入、事务上下文、参数、digest、编译执行；`StmtCheckpoint` 支持路由回滚；`external_read_ts` 支持影子读的固定读时间戳。
- **会话布局（N2）**：`Session`（独占）→ `Arc<SessionShared>`（killer、tracker、process info）→ 语句开始时冻结的 `Arc<StmtCtx>`；worker 只拿 `ExecCtx`，从不接触 SessionVars。
- **系统变量（N8）**：Go 顺序的静态注册表 + 函数指针 hook + `ArcSwap` 实例覆盖层，无动态注册。`SET GLOBAL` 经 `crates/systable` 的专用写入路径落到 `mysql.global_variables`。
- **事务（`sessiontxn`）**：只读路径的隔离级别 provider（乐观、悲观 RR、RC、可串行化）、TSO 预取、autocommit MaxTS 点查。写路径未移植。
- **权限（`crates/privilege`）**：MySQLPrivilege 缓存、认证。
- **可观测性**：`execdetails`（EXPLAIN ANALYZE 运行时统计）、`observe`（plancodec、二进制计划、statements summary）、slow log、日志格式与 Go 逐字节一致（`check_log_parity.py`）、metrics 名称/标签/桶与 Go 相同（ADR 0006）。

## 9. 分层模型（`layers.toml`，N0）

每个 crate 有 rank，只能依赖严格更低 rank 的 crate；CI 用 `scripts/check_layers.py` 检查。Go 的包依赖是一张有环图，这里强制成单向。

| rank | crate |
|---|---|
| 0 | base, metrics, expression-macros |
| 1 | parser, memory, runtime, log |
| 2–3 | types；model, chunk |
| 4–6 | execdetails, codec；kv；tablecodec |
| 7–8 | sessionctx；systable, expression, privilege |
| 9–10 | infoschema；observe, statistics |
| 11–12 | store, sessiontxn；expr-pushdown, domain |
| 13–16 | planner；executor；session；server |

## 10. 与 Go 架构的有意差异（摘要）

| 编号 | 内容 |
|---|---|
| N0 | crate 分层、单向依赖 |
| N1 | 逻辑计划 arena + PlanId；物理计划和表达式 Arc 写时复制 |
| N2 | 会话三层拆分，worker 不见 SessionVars |
| N3 / A2 | 单一 tokio 数据面池、无转手；独立控制面；1 ms 时间片；Go 的 panic 控制流改为 Result |
| A1 | 按实际分配计内存，去掉估算和复用池 |
| N4 | 每函数一份函数体，宏生成行/向量驱动，RPN 执行 |
| N5a | 保留 Go chunk 格式，零拷贝缓冲 |
| N6 / Rule 14 | 重算子 Core + 外壳；HashAgg 扁平分组表（试点） |
| N8 | 静态 sysvar 注册表 |
| N13 | 长生命周期共享元数据一律 `Arc` + 写时复制，无内部可变性 |
| A3 | 实例级 plan cache；copr cache 换实现 |
| A4 | JSON 二进制格式兼容，实现重写 |
| B1–B5 | 不移植：静态分区、stats v1、cascades、代价模型 v1 |
| ADR 0007/0008 | client-rust 替代 client-go；TiKV crate 只作测试预言机 |
| ADR 0010 | 协议无关会话，为多协议/多方言留位置 |
| 新能力 | 路由器（strict/fallback）、影子读 `COM_SHADOW_EXEC`、`/debug/route` |
