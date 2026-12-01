# 写路径纸面推演（基础设计签字前）

状态：推演结论，供基础设计签字参考（负责人 #609 Q1；执行计划 #612）。作者：Lucky；评审：Maya。
引用：TiDB `v8.5.8`（`8b857efa2`，路径相对于 `pkg/`）；client-go `c3b5079`（路径前缀 `G/`）。

## 1. 问题与结论

问题：写路径现在是 X（ROADMAP），以后要写时，能否建在现有的 N1、N2、N13 和 N3、N4、N5a 的接口上？推演了三条路径：事务 membuffer + UnionScan、悲观锁的 `for_update_ts` 重试、DDL 元数据写入。

| 路径 | 能否建在现有设计上 | 卡住的设计点 |
|---|---|---|
| membuffer + UnionScan | **不能直接建**，需要补 N2 | §2.1 会话所有权树里没有事务；§2.2 执行器在执行期写事务状态，N2 说只有用户变量会这样 |
| 悲观锁重试 | **不能直接建**，需要补 N2、收窄 N3 | §2.3 重试复用同一个 `StmtCtx`；§2.4 "drop future 即取消" 对加锁 / 提交 RPC 不安全 |
| DDL 元数据写入 | **能**，N13 加一句说明即可 | §2.5 autoid 分配器跨 schema 版本共享且可变 |

N1（`Arc` 物理计划，重试时从同一计划重建执行器）、N4（UnionScan 逐行求值条件，用 RPN 在单行 chunk 上求值即可，只是性能问题）、N5a（UnionScan 跨 `Next` 保留快照行，用 `RowHandle`，M-ROW 已覆盖）三处没有发现障碍。

**建议**：
1. N3 按负责人的 Q1 标"第 6 阶段可能演进"，并在标注里写明 §2.4 这一点：取消语义要按读 / 写分开。
2. **N2 不在 Q1 的可能演进名单里，但 §2.1–2.3 三点都落在 N2 上。** 三点都是**新增**（新字段、新的子结构），不改 N2 已有的签名，也不推翻 `ExecCtx: Send + Sync`、`SessionVars: !Sync` 这两条编译期约束。两种做法任选其一：(a) 签字前在 N2 §3.1、§3.2 补上（改一处错误陈述，加两个槽位）；(b) N2 同样标"可能演进"，范围限于事务相关部分。推荐 (a)：改动小，而且 §3.2 的陈述现在就是错的。
3. N13 加 §2.5 的一句说明，不标可逆。

## 2. 设计点

### 2.1 事务和 membuffer 在会话所有权树里没有位置（N2 §3.1，foundation-interfaces §1）

Go 事实：
- UnionScan 在 `Open` 时取 `txn.GetMemBuffer()`，加读锁，拿 `SnapshotGetter`（`executor/union_scan.go:107-113`）；每次 `Next` 都重新加读锁（`:140`）；内存行由 `SnapshotIter` 读出（`executor/mem_reader.go:355`、`:594`）。读的是语句开始时的 staging 快照，所以 `INSERT … SELECT` 读不到本语句刚写的行（`executor/adapter.go:705` 的注释说明了这一点）。
- 读者不只在会话 goroutine 上：IndexLookUpJoin 的 inner worker 在自己的 goroutine 里构建执行器（`executor/join/index_lookup_join.go:732` → `executor/builder.go:4677` `buildUnionScanForIndexJoin`），所以 UnionScan 会在 worker 上读 membuffer。
- 写者与 worker 并发：`SELECT … FOR UPDATE` 的 SelectLock 在会话 goroutine 上 `LockKeys`，往 membuffer 写锁标志，同时子树的 worker 还在读。memdb 自带读写锁（`executor/adapter.go:1250` 也加读锁）。

现有设计：
- N2 的所有权树只有 `vars`、`shared`、当前语句三项，没有事务。N2 只有一句"事务上下文用单独的 `TxnCtxMu` 保护……保留"（§1 表）。
- worker 只能拿到 `ExecCtx`（N3 / foundation-interfaces §2），其中没有事务句柄。A3 §3（"读时间戳、事务……在执行器构建时由 `ExecCtx` 提供（N2）"）与 foundation-interfaces 中 `ExecCtx` 的字段不一致。
- `tidb_kv::Transaction` 是 `&mut self` 的接口，注释写明不是线程安全的（`crates/kv/src/kv.rs:261`），只有读路径子集。

要补的：在 N2 §3.1 的树里加 `Session.txn`。事务的共享部分是一个 `Arc<…>`：membuffer 是 `Send + Sync`，内部用读写锁，提供 staging 句柄和语句开始时的快照读，对应 Go memdb 的 `RLock` + `SnapshotGetter` / `SnapshotIter` + `Staging` / `Release` / `Cleanup`。执行器在构建时捕获这个句柄：`DataReaderBuilder` 已经在构建时捕获快照，做法相同。`ExecCtx` 不必加字段，A3 的那句话改成"构建时捕获"。

membuffer 本身（Go memdb 的 ART、key 标志、内存记账）是 D07 / client-rust 的工作，不属于基础设计；这里只要求基础设计给它留出位置和线程模型。

### 2.2 执行器在执行期写事务状态（N2 §3.2）

N2 §3.2 说，执行期间修改会话状态的"唯一的例外是语句内部修改变量"（用户变量）。写路径上这一点不成立，执行器在执行期间还会写：
- 表的增量 `TxnCtx.UpdateDeltaForTable`：读路径上的加锁读也写（`executor/internal/exec/executor.go:379`，调用点 `select.go:296`、`point_get.go:299`、`batch_point_get.go:220`）；写路径上由 `AddRecord` 等写。
- 重试信息 `RetryInfo`：`INSERT` 记录和复用 autoid（`executor/insert_common.go:870-880`），使重试后的 `last_insert_id` 不变。
- `StmtCtx.ReservedRowIDAlloc`，以及脏表、缓存表、临时表的记录。

上游已经为这类写入拆出了窄接口：`table/tblctx` 的 `MutateContext`（`GetStatisticsSupport`、`GetReservedRowIDAlloc`、`GetMutateBuffers`、`GetCachedTableSupport`、`GetTemporaryTableSupport`，`table/tblctx/table.go:107`），会话实现在 `table/tblsession`。这与 N2 跟随 `exprstatic` / `sessionexpr` 的思路一致。

要补的：改正 N2 §3.2 的陈述。事务级的可变状态（增量、重试信息、脏表等）放进 §2.1 的事务共享部分，内部加锁，相当于 Go 的 `TxnCtxMu`。执行器经 `MutateContext` 风格的窄接口写入。这是新增，不改冻结快照的设计。

### 2.3 悲观重试复用同一个 `StmtCtx`（N2 §3.4）

Go 事实：`handlePessimisticLockError`（`executor/adapter.go:1298-1371`）的顺序是：`OnStmtRetry` 取新的 for-update ts → 从**同一个计划**重建执行器 → `StmtRollback(ctx, true)` 丢弃语句的 staging → `StmtCtx.ResetForRetry()` → 打开新执行器。`ResetForRetry`（`sessionctx/stmtctx/stmtctx.go:1187-1199`）就地清空同一个 `StmtCtx` 的执行期部分：affected rows、warnings、`TaskID`、执行详情、`ReservedRowIDAlloc`、distsql 上下文缓存。重试次数等保留。

现有设计：N2 §3.4 每条语句新建一个 `Arc<StmtCtx>`，不复用；`ProcessInfo` 持有它（SHOW PROCESSLIST）。

能建，但要写明做法：每次尝试新建一个 `Arc<StmtCtx>`，冻结变量共享（`Arc<FrozenVars>`，值不变），执行期部分重新创建；"语句级"的字段（重试次数、开始时间、`SET_VAR` 恢复）放在会话这边，不放进 `StmtCtx`。前一次尝试的执行器树必须先 `close()`，worker 的 `JoinHandle` 全部返回（N3 §3.5 第 1 条已有此保证），然后才能 `StmtRollback`，并把新的 `StmtCtx` 发布到 `ProcessInfo`。for-update ts 在执行器构建时取值，每次尝试都重建执行器，所以不需要放进冻结快照。

要补的：N2 §3.4 加一段"尝试与语句"的划分。这是新增。

### 2.4 "drop future 即取消" 对写 RPC 不安全（N3 §2 方案 d、§3.3、§3.5 第 4 条，runtime-control §3.2 决策 9）

Go 事实：KILL 不打断在途的写 RPC。client-go 只在发出一批请求之前协作式检查 `Killed`（`G/txnkv/transaction/2pc.go:1090` `doActionOnBatches`），并且只对标为可中断的动作检查：prewrite、悲观锁可中断（`prewrite.go:533`、`pessimistic.go:627`）；commit、cleanup、悲观回滚不可中断（`commit.go:235`、`cleanup.go:106`、`pessimistic.go:666`）。加锁等待中也检查（`2pc.go:1297`）。加锁失败或被中断后，对可能已经加上的锁做补偿的 `asyncPessimisticRollback`（`txn.go:1579`、`:1132`、`:1220`）。

现有设计：N3 采用"future 被 drop 即取消"（§2 方案 d）；存储层用 `select!` 监听 `KillCancel`，命中时 drop 掉 client-rust 的 RPC future（runtime-control §3.2，`Backoffer` / `ClientRustBackoffer`）；连接断开时 drop 语句 future（§3.5 第 4 条）。

问题：PessimisticLock、Prewrite、Commit、PessimisticRollback 的请求发出以后，drop 掉 future 并不撤回请求：
- TiKV 上的锁可能已经加上，但没有记进 membuffer。之后不会有补偿回滚，这些锁一直挡住别的事务，直到 TTL 到期。
- 提交被 drop 时，结果不确定：primary 可能已经提交，客户端却不知道。

读请求被 drop 没有副作用，所以这个模式对读是安全的。

要标的：N3 的取消语义按读 / 写分开：
- 读：保持现状（drop 即取消）。
- 写：不靠 drop 取消。加锁等待按 Go 的位置协作式检查 kill；中断后执行补偿回滚；提交一旦开始就运行到结束，连接断开时也一样（放到不随语句 drop 的 task 上，或者 shield 起来）。

这需要 client-rust 的写接口是取消安全的，或者由 tidb-rs 包一层。属于 Q1 已经给 N3 标的"可能演进"的范围，建议在标注里点名这一条。

### 2.5 autoid 分配器跨 schema 版本共享且可变（N13 规则 3）

Go 事实：InfoSchema 建新版本时，表 ID 没变的表保留旧的分配器（builder 的 `getKeptAllocators`；D06.3 已移植其测试 `TestGetKeptAllocators`）。分配器是可变的服务对象，INSERT 经表对象调用它。

现有设计：N13 规则 3 不允许共享元数据内部有内部可变性（CI 检查 `crates/model/src` 和 `FieldType`）。表对象（D06.4）持有 `Allocators`，其中是 `Arc<dyn Allocator>`（`Send + Sync`、`&self` 方法，`crates/infoschema/src/autoid.rs`）。实现上必然有内部同步，但它不在 `crates/model` 里，CI 不会报。

能建。要补一句话，免得以后有人把规则 3 套到表对象上：N13 规则 3 管的是元数据；表对象上挂的服务句柄（autoid 分配器、缓存表的租约状态、sequence）是 `Arc<dyn …>`，内部同步，与元数据分开。它们跨版本共享，是为了照 Go 保持分配状态。

DDL 的其他部分没有障碍：
- 元数据写入经 `meta.Mutator` 在一个事务里完成（单 task，`&mut`）；DDL 改表定义前先重新解码，N13 §4 已登记"DDL 提交路径先复制"。
- 新版本由 D06.3 的 v2 结构（`RwLock<BTreeMap>`，按版本存）加载。
- backfill 的 worker 用静态的表达式上下文和 `tblctx` 上下文，对应 N2 的冻结快照和 §2.2 的窄接口；内部会话按 P0 D3。
- MDL、schema 同步见 N11。

## 3. 不属于基础设计、但写路径一定要有的

不需要改基础设计，列在这里，免得排期时漏掉：
- membuffer 实现：Go memdb 的 ART、staging、key 标志（presume-not-exist、need-locked、assertion）、内存记账（A1）。client-rust 的 `Buffer` 是 `BTreeMap`，没有 staging，也不能按快照读。
- client-rust 写事务的功能：悲观锁带 for-update ts、fair locking（lock-with-conflict）、死锁检测与可重试死锁、async commit / 1PC、`asyncPessimisticRollback`。
- D05.4 现在不移植的部分（RR 的 for-update ts、`handleAfterPessimisticLockError`、fair locking 等，D05.4 spec 第 26 行）。
