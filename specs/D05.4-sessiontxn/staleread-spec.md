# D05.4 第 2 部分：过期读与历史读（stale read，spec）

状态：spec 草稿（2026-12-18，待评审）；SR0–SR2 已合并，SR3a、SR3b 已实现（§4）。块：D05.4（事务上下文，`tidb-sessiontxn`，rank 11）第 2 部分，即 VS2 收口时登记的命名切片 `VS-StaleRead`（[VS2 plan](../VS2-sysbench-readonly/plan.md) §7.2、§7.3 的 D05.3 / D05.4 两行）。承接 [spec.md](spec.md)（第 1 部分）§1.3 与 [tasks.md](tasks.md) "第 2 部分"。相关：[N11](../exceptions/N11-cluster-readts/spec.md) §4.4（`ReadTsSource::Stale` / `Snapshot`）、D8（只读事务与 1792）；[D06.5 spec](../D06.5-domain/)（历史 InfoSchema）；CLAUDE.md 规则 3、11、13、15、19、20。

Go 基准：v8.5.8（`8b857efa2`），下文 `file:line` 都指这棵树；client-go 指 TiDB `go.mod` 固定的 `v2.0.8-0.20260803075849-c3b50791b9fb`。

---

## 0. 一句话结论

- **历史 InfoSchema 已经有了**：`Domain::get_snapshot_info_schema` 与 `load_info_schema(ts, is_snapshot=true)` 已按 Go 移植（`crates/domain/src/domain.rs:1004`、`:1024`，D06.5 已关闭），本部分**不需要**新的 schema 加载器，也不依赖任何未完成的块来取得某个 ts 上的 InfoSchema。
- **真正的缺口有四处**：(1) `pkg/sessiontxn/staleread` 的 38 个函数（处理器、ts 计算、provider 的进入 / 激活）；(2) 预处理器、`BEGIN`、`SET` 三个入口的接线（D09.0 / D09.16 / D12.12 / D05.3 中的 stale read 分支，现在是边界桩）；(3) **client-rust 不能发出 stale read 请求**（`CopSender` 固定 `stale_read = false`，`ReplicaSelector` 没有 stale 模式，不处理 `DataIsNotReady`），需要一个只增不改的 opt-in API；(4) 路由：`SET <系统变量>` 现在由 PoC 执行，PoC 对 `tidb_snapshot` / `tidb_read_staleness` / `tx_read_ts` / `tidb_enable_external_ts_read` 一律 1235，而 PoC 已冻结（规则 13），所以这些 `SET` 必须改由新栈执行，且会话一旦带有过期读状态就**不得回退 PoC**。
- 拆成 7 个部分（SR0–SR6，每个非测试代码 ≤ ~1k 行），依次可独立合并；全部完成后解锁 integrationtest 中 **15 条**只读语句（另有 5 条还依赖其他块，§5.2），并去掉全部 17 个 D05.4 桩：13 个 stale read 桩由实现替换，4 个"会话没有 InfoSchema"的桩改为内部不变量错误（§1.3）。

---

## 1. 范围清单

### 1.1 D05.4 块内未移植的 stale read 函数（38 个，全部在本部分移植）

tracker `func_blocks.tsv` 中 D05.4 共 157 个函数；第 1 部分已移植的不再列出。本节逐个列出 `pkg/sessiontxn/staleread` 中尚未移植的函数。

| Go 文件 | 函数（行号） | 部分 |
|---|---|---|
| `util.go` | `CalculateAsOfTsExpr`:36、`CalculateTsWithReadStaleness`:70、`GetExternalTimestamp`:98 | SR1 |
| `processor.go` | `baseProcessor.init`:64、`.IsStaleness`:70、`.GetStalenessInfoSchema`:74、`.GetStalenessReadTS`:78、`.GetStalenessTSEvaluatorForPrepare`:82、`.OnSelectTable`:86、`.OnExecutePrepared`:90、`.setAsNonStaleRead`:94、`.setEvaluatedTS`:98、`.setEvaluatedTSWithoutEvaluator`:110、`.setEvaluatedEvaluator`:119、`.setEvaluatedValues`:133、`NewStaleReadProcessor`:151、`staleReadProcessor.OnSelectTable`:158、`.OnExecutePreparedStmt`:189、`.evaluateFromTxn`:214、`.evaluateFromStmtTSOrSysVariable`:233、`parseAndValidateAsOf`:279、`getTsEvaluatorFromReadStaleness`:296、`getTSFromExternalTS`:307、`GetSessionSnapshotInfoSchema`:320 | SR1 |
| `provider.go` | `OnInitialize`:77、`activateStaleTxn`:91、`enterNewStaleTxnWithReplaceProvider`:140、`OnStmtStart`:157、`OnPessimisticStmtStart`:164、`OnPessimisticStmtEnd`:170、`ActivateTxn`:175、`OnStmtErrorForNextAction`:196、`OnStmtRetry`:201、`GetSnapshotWithStmtReadTS`:228、`GetSnapshotWithStmtForUpdateTS`:255、`OnLocalTemporaryTableCreated`:260、`SetOptionsBeforeCommit`:263 | SR1 |
| `failpoint.go` | `AssertStmtStaleness`:25（测试钩子；照 Go 移植为普通函数，供测试与调试断言调用，不注册 failpoint） | SR1 |

合计 3 + 21 + 13 + 1 = 38。移植后 converge：D05.4 由当前的已移植数加 38。

不在本部分（保持原去向，[VS2 plan](../VS2-sysbench-readonly/plan.md) §7.3）：`pkg/session/txninfo`（16，→ `VS-Explain-Misc`）、`pkg/sessiontxn/failpoint.go`（9，测试钩子）、写路径 / 悲观锁重试（`X`，[spec.md](spec.md) §1.2）、`tidb_rc_read_check_ts` 的读检查（N11 D11）。

### 1.2 其他块中属于 stale read 的入口（随对应部分一起接线，按所属块记账）

这些函数归别的块（`func_blocks.tsv` 的块列），本部分按规则只移植"stale read 分支"或替换桩，converge 记在各自的块上。

| Go 位置 | 所属块 | Rust 现状 | 部分 |
|---|---|---|---|
| `pkg/planner/core/preprocess.go:135`（`Preprocess` 创建 `staleReadProcessor`） | D09.0 | 无处理器 | SR3 |
| `preprocess.go:422-437`（`Enter` 的 `*ast.BeginStmt`：`AS OF` / `tx_read_ts` 时置 `StmtCtx.IsStaleness`） | D09.0 | 未移植（Rust 预处理器没有 `BeginStmt` 分支） | SR4 |
| `preprocess.go:1615` `handleTableName`（`:1653` 调 `OnSelectTable`） | D09.0 | 带 `AS OF` 时 `blocked("D05.4")`（`crates/planner/src/core/preprocess.rs:780-783`） | SR3 |
| `preprocess.go:1911` `resolveExecuteStmt`（`:1918` `OnExecutePreparedStmt(prepared.SnapshotTSEvaluator)`） | D09.0 | 求值器恒为空（`preprocess.rs:1015-1027`） | SR3 |
| `preprocess.go:1994` `updateStateFromStaleReadProcessor` | D09.0 | 空实现 + `blocked-by` 注释（`preprocess.rs:1003-1008`，标注写成了 L1，SR3 改正） | SR3 |
| `preprocess.go:2089-2094`（`tryLockMDLAndUpdateSchemaIfNecessary` 在 `SnapshotInfoschema != nil` / `TxnCtx.IsStaleness` 时跳过 MDL） | D09.0 | 已移植（`preprocess.rs:1305-1308`），`snapshot_infoschema` 现在是 `bool` | SR6 改类型 |
| `pkg/planner/core/planbuilder.go:3962-3990`（`buildSimple` 的 `BeginStmt`：`AS OF`、`tx_read_ts`、外部 ts） | D09.16 | `AS OF` 与外部 ts 两支 `blocked("D05.4")`（`planbuilder.rs:689-701`），`tx_read_ts` 一支已移植 | SR4 |
| `pkg/planner/core/planbuilder.go:1221`（`INDEX_LOOKUP_PUSHDOWN` 提示在 stale read 下的警告） | D09.16 | 已移植（`planbuilder.rs:1244`） | — |
| `pkg/planner/core/plan_cache_utils.go:217`、`:574`（`PlanCacheStmt.SnapshotTSEvaluator`）与 `pkg/session/session.go:2628` | D13.1 / D05.3 | 字段不存在 | SR3 |
| `pkg/planner/core/plan_cache.go:351` `IsSafeToReusePointGetExecutor` 的 stale 分支 | D13.1 | 已移植（`plan_cache.rs:705`） | — |
| `pkg/executor/simple.go:618` `executeBegin`（`AS OF`） | D12.12 | `blocked("D05.4")`（`crates/executor/src/simple.rs:351-354`） | SR4 |
| `pkg/executor/set.go:112` `setSysVariable` 的会话快照分支（`:191-246`）、`loadSnapshotInfoSchemaIfNeeded`:331 / :338 | D12.12 | 新栈的 `SetExecutor` 只做用户变量（`crates/executor/src/set.rs:36`），系统变量由 PoC 执行并同步 | SR4（`tx_read_ts`）、SR5、SR6 |
| `pkg/executor/builder.go:146`（`isStaleness`）、`:5919`、`:5934`（缓存表 / 临时表的 stale 报错） | D12.0 | 已移植（`builder.rs:193`、`:2705`、`:2733`） | — |
| `pkg/executor/compiler.go:68-86`（`InitTxnContextProvider`） | D12.0 | 已移植，无 stale 状态 | SR3 |
| `pkg/session/session.go:2240` `validateStatementReadOnlyInStaleness`（调用点 `:2076`） | D05.3 | 桩（`crates/session/src/session.rs:4677`） | SR3 |
| `pkg/session/session.go:4520` `getSnapshotInfoSchema`（内部 SQL 的 `ExecOptionWithSnapshot`） | D05.3 | 桩（`session.rs:2073`） | SR1 |
| `pkg/session/txnmanager.go:335`（`StaleReadTS` → staleness provider） | D05.3 | 已移植（`crates/session/src/txnmanager.rs:413`） | — |
| `pkg/sessionctx/context.go:253` `ValidateSnapshotReadTS` | D00.1 | 已移植（`crates/sessionctx/src/context.rs:290`，async） | — |
| `pkg/sessionctx/variable/varsutil.go:436` `setSnapshotTS`、`:467` `setTxnReadTS`、`:488` `setReadStaleness`；`session.go:3384-3418` `TxnReadTS` | D05.2 | 已移植 | — |
| `pkg/expression/builtin_time.go:6756-6866`（`TIDB_BOUNDED_STALENESS`、`GetStmtMinSafeTime`、`CalAppropriateTime`）；`sessionexpr/sessionctx.go:324`（`now()` 用 stale TSO） | D08.7 / D08.1 | 已移植（`crates/expression/src/builtin_time_clock.rs:120-1507`） | — |
| `pkg/domain/domain.go:710` `GetSnapshotInfoSchema`；`domain_sysvars.go:149` `getExternalTimestamp` | D06.5 | 已移植 | — |
| `pkg/util/gcutil/gcutil.go:53` `ValidateSnapshot`、`:73` `GetGCSafePoint`（只用于 `SET tidb_snapshot`） | D00.3 | 未移植 | SR6 |
| `pkg/store/copr/coprocessor.go:203`、`:1375-1379`（`EnableStaleWithMixedReplicaRead` / `DisableStaleReadMeetLock`）、`:1576`、`:1724`（`meetLockFallback`） | D07.2 | SR2 之前：`meet_lock_fallback` 已移植但不影响请求；`is_staleness` 时报普通错误 "coprocessor stale read is not supported yet"。SR2：`handleTaskOnce` 照 Go 选 `CopStaleRead`（§3.3） | SR2 |
| `pkg/store/driver/txn/snapshot.go:114`、`txn_driver.go:266`（`IsStalenessReadOnly` → `KVSnapshot.SetIsStalenessReadOnly`） | D07.1 | SR2 之前：选项被记下但**没有使用**，点查在 stale 下静默按普通读发出。SR2：交给 client-rust 快照（§3.3） | SR2 |
| `pkg/table/temptable` `AttachLocalTemporaryTableInfoSchema`、`SessionSnapshotInterceptor` | D06.4 | 未移植 | SR1（见 §2.6） |
| `pkg/executor/infoschema_reader.go:127`（事务中的内存表用 `GetSnapshotInfoSchema(TxnCtx.StartTS)`） | D12.13 | 随 D12.13 `RL5` | 不在本部分 |
| `pkg/session/nontransactional.go:81-91`（非事务 DML 暂时清零 `ReadStaleness`） | D05.3 | 写路径 | `X` |

### 1.3 17 个 D05.4 边界桩的去向

tracker `data/stubs.tsv` 中 block 为 D05.4 的 17 行：

| # | Rust 位置 | 是 stale read 吗 | 由哪个部分去掉 |
|---|---|---|---|
| 1–7 | `crates/sessiontxn/src/staleread/provider.rs`：`activate_txn`、`get_snapshot_with_stmt_read_ts`、`on_initialize`、`on_stmt_error_for_next_action`、`on_stmt_retry`、`on_stmt_start`、`stale_read_blocked` | 是 | SR1 |
| 8 | `crates/session/src/session.rs` `get_snapshot_info_schema` | 是（历史 InfoSchema） | SR1 |
| 9 | `crates/planner/src/core/preprocess.rs` `handle_table_name`（`AS OF`） | 是 | SR3 |
| 10 | `crates/planner/src/core/preprocess.rs` `update_state_from_stale_read_processor` | 是 | SR3 |
| 11 | `crates/session/src/session.rs` `validate_statement_read_only_in_staleness` | 是 | SR3 |
| 12 | `crates/planner/src/core/planbuilder.rs` `build_simple`（`BEGIN ... AS OF` 与外部 ts） | 是 | SR4 |
| 13 | `crates/executor/src/simple.rs` `execute_begin` | 是 | SR4 |
| 14 | `crates/executor/src/compiler.rs` `planner_optimize` | 否：会话没有事务 InfoSchema | 见下 |
| 15 | `crates/executor/src/prepared.rs` `next` | 否：同上 | 见下 |
| 16 | `crates/planner/src/core/logical_plan_builder.rs` `build_data_source` | 否：计划构建器没有 InfoSchema | 见下 |
| 17 | `crates/planner/src/core/preprocess.rs` `ensure_info_schema` | 否：同上 | 见下 |

第 14–17 行是"没有 InfoSchema 的会话"的边界，与 stale read 无关。Go 中 `GetTxnInfoSchema` 从不返回 nil，所以这里不是"未移植的能力"，而是会话的不变量。SR1 把这 4 处改为**内部不变量错误**（不是 `blocked`，路由器不会把它当作回退理由），并从 `data/stubs.tsv` 中删除这 4 行（不改登记为 `permanent`）。生产路径上如果走到这里，是构造会话的一方的缺陷（会话必须带 domain 与 InfoSchema），按缺陷处理，不按边界处理。单元测试中没有 domain 的会话改为提供 InfoSchema，或断言这个内部错误（§7.1 第 5 条）。

桩棘轮：SR1 −12（8 个 stale read 桩 + 4 个改为内部不变量错误），SR3 −3，SR4 −2，共 −17；没有新增的临时桩（SR2 把 copr 的普通错误换成真实实现，不新增桩）。

---

## 2. 数据来源与不变量

### 2.1 读 ts 怎么来（照 Go，按优先级）

处理器 `evaluateFromStmtTSOrSysVariable`（`processor.go:233`）与 `buildSimple` 的 `BeginStmt`（`planbuilder.go:3962`）决定 ts，来源与计算如下：

| 来源 | 计算 | 外部数据 | 校验 |
|---|---|---|---|
| 语句的 `AS OF TIMESTAMP expr`（`SELECT`、`START TRANSACTION READ ONLY AS OF`） | `CalculateAsOfTsExpr`：先在语句上下文登记 stale TSO 提供者（`GetStaleTimestamp(ctx, global, 0)`，即"PD 最近一次 TSO + 本地单调时钟经过的时间"），再求值表达式；NULL → 8135；转换成 `TIMESTAMP(3)`（毫秒精度）后按会话时区转 Go 时间，`oracle.GoTimeToTS`（逻辑位为 0） | PD（低精度 TSO 缓存） | `ValidateSnapshotReadTS(ts, isStaleRead=true)` |
| `tx_read_ts`（`SET TRANSACTION READ ONLY AS OF TIMESTAMP expr` 被解析器改写成对 `tx_read_ts` 的赋值，`parser.y:10902-10910`） | `setTxnReadTS`（已移植）：按 `TypeTimestamp` + `MaxFsp` 解析，会话时区；同时清掉 `tidb_snapshot` | — | `SET` 时 `ValidateSnapshotReadTS(ts, true)`（`set.go:231`） |
| `tidb_read_staleness = -N` | `CalculateTsWithReadStaleness`：`now`（`GetStmtTimestamp`，受 stale TSO 与 `timestamp` 变量影响）`+ readStaleness`；`minSafeTS = GetStmtMinSafeTime`（store 的 min safe ts，client-rust `SafeTsCache` 经 PD `min-resolved-ts` HTTP API 与各 store 的 safe ts，client-rust#136）；`CalAppropriateTime(ts, now, minSafe)`；结果晚于 `minSafe` 时再 `ValidateSnapshotReadTS` | PD、TiKV safe ts | 条件校验 |
| `tidb_enable_external_ts_read = ON`（且非内部 SQL） | `GetExternalTimestamp`：语句缓存 `StmtExternalTSCacheKey` 中取，或经 domain 注册的 `variable.GetExternalTimestamp` 读 PD 的 external ts；错误包成 8135 | PD | `BEGIN` 时 `ValidateSnapshotReadTS(ts, true)`；`SELECT` 时不校验 |
| 显式 stale 事务中的语句 | `evaluateFromTxn`：用 `TxnCtx.StartTS` 与 `TxnCtx.InfoSchema` | — | — |
| `tidb_snapshot` | 不是处理器的来源：`setSnapshotTS` + `SET` 时 `ValidateSnapshotReadTS`（`ValidateReadTSForTidbSnapshot` 上下文）+ `gcutil.ValidateSnapshot`；读用 `ConstantFuture`（第 1 部分已移植） | PD、`mysql.tidb` 的 GC safe point | 见 SR6 |

不变量（照 Go，测试逐条覆盖）：

1. 一条语句只有一个 stale ts：多表时每张表的 `AS OF` 都求值、校验，与第一张不同 → 8135 "can not set different time in the as of"（`processor.go:182`）。
2. `AS OF` 与 `tx_read_ts` 不能同时用（8135，`:240`）；事务中不能用 `AS OF`（8135，`:161`、`:196`）；事务开始之后才打开外部 ts，不改变该事务（`:226-230`，`setAsNonStaleRead`）。
3. `tidb_read_staleness` 与 `tidb_snapshot` 互斥（`varsutil.go:443`、`:494`，已移植）；`tx_read_ts` 与 `tidb_snapshot` 互斥（`setTxnReadTS` 清 `SnapshotTS`）。
4. `tx_read_ts` 只用一次：`BEGIN` 在 `buildSimple` 中 `UseTxnReadTS()`；`SELECT` 在处理器中 `UseTxnReadTS()`；语句结束 `CleanupTxnReadTSIfUsed`（`session.go:948`、`:964`，已移植）。
5. 预处理语句：`PREPARE` 时处理器给出的求值器存进 `PlanCacheStmt.SnapshotTSEvaluator`，每次 `EXECUTE` 调用它重新求 ts（`processor.go:204-211`）。照 Go，存进去的是：`AS OF` → 重新求值该表达式（`:171-173`）；`tidb_read_staleness` → 以 `PREPARE` 时的 staleness 重新计算（`setEvaluatedEvaluator`）；`tx_read_ts` → 返回 `PREPARE` 时那个固定 ts 的求值器（`setEvaluatedTS`，并消耗 `tx_read_ts`）；外部 ts → 不存（`setEvaluatedTSWithoutEvaluator`，所以 `externals.test:62` 的 `EXECUTE` 按执行时的开关读外部 ts 或最新数据）。
6. stale read 不取 TSO（N11 §4.4 `ReadTsSource::Stale`，0 次 TSO 请求；Go 测试 `TestStaleReadNoExtraTSORequest`）。

### 2.2 该 ts 上的 InfoSchema

- `GetSessionSnapshotInfoSchema(ts)` = `domain.GetSnapshotInfoSchema(ts)` + `AttachLocalTemporaryTableInfoSchema`。`Domain::get_snapshot_info_schema`（`domain.rs:1004`）先查 `InfoCache::get_by_snapshot_ts`，未命中时 `load_info_schema(ts, true)` 读该 ts 的 meta 快照（`snapshot_meta_reader_at`，3 s 读超时，照 Go）。**结论：不依赖其他块，不需要新加载器。**
- 处理器之外，`ensureInfoSchema` 返回 `p.InfoSchema`（处理器给出的 stale InfoSchema，外包 `SessionExtendedInfoSchema`；Rust 的会话扩展 InfoSchema 仍是 D06.3 第 2 部分，见 [spec.md](spec.md) §4 第 1 条，本部分沿用现状）。
- 预处理语句的计划缓存：键里的 schema 版本取 stale InfoSchema 的版本（照 Go）；`IsSafeToReusePointGetExecutor` 在 stale 下返回 false（已移植）。
- **MDL**：stale read 与 `tidb_snapshot` 都不登记 MDL（`preprocess.go:2089-2094`，已移植）。这与 Go 相同：DDL 不等 stale read。

### 2.3 拒绝的语句（`validateStatementReadOnlyInStaleness`，`session.go:2240`，SR3 照 L1 移植）

条件：`TxnCtx.IsStaleness` 或 `tx_read_ts` 已设或 `tidb_enable_external_ts_read`，且不是内部 SQL。然后：`SPLIT REGION` 放行；`SELECT ... FOR UPDATE / LOCK IN SHARE MODE` → "select lock hasn't been supported in stale read yet"；`SELECT`、`EXPLAIN`、`DO`、`SHOW`、集合运算、`EXECUTE` 不是 `planner.IsReadOnly`（已移植，`crates/planner/src/optimize.rs:71`）→ "only support read-only statement during read-only staleness transactions"；其余 DML（`INSERT` / `UPDATE` / `DELETE` / `CALL` / `LOAD DATA`）→ 同一消息；DDL 等放行（tidb-rs 中仍由围栏 F1 报 1235，不变）。

**与 N11 D8（1792）的先后**：Go 的 `validateStatementInTxn` 只查 `IMPORT INTO`；tidb-rs 在同一函数里加了 D8 的 1792（事务中的写与加锁读）。照现在的调用顺序，stale 事务中的 `INSERT` 会报 1792，而 Go 报上面的 1105。Go 在这里本来就报错，建议把 D8 的 1792 检查放在 staleness 检查之后，使 stale 状态下与 Go 逐字一致、其他情况仍是 1792（§7.2 第 1 条）。

### 2.4 错误（逐字照 Go；SQLSTATE 取 Go 的映射）

| 码 | 消息（完整） | Go 出处 |
|---|---|---|
| 8135 | `invalid as of timestamp: as of timestamp cannot be NULL` | `util.go:52` |
| 8135 | `invalid as of timestamp: as of timestamp can't be set in transaction.` | `processor.go:161`、`:196` |
| 8135 | `can not set different time in the as of`（`GenWithStack` 替换了模板，没有前缀） | `processor.go:182` |
| 8135 | `invalid as of timestamp: can't use select as of while already set transaction as of` | `processor.go:240` |
| 8135 | `invalid as of timestamp: invalid as of timestamp: <原因>`（外部 ts 出错时 Go 包了两次：`GetExternalTimestamp` 一次、`evaluateFromStmtTSOrSysVariable` 一次；照搬） | `util.go:105`、`processor.go:269` |
| 1105 | `only support read-only statement during read-only staleness transactions` | `session.go:2245` |
| 1105 | `select lock hasn't been supported in stale read yet` | `session.go:2254` |
| 1105 | `start transaction read only as of is forbidden after set transaction read only as of` | `simple.go:630-633`（已移植） |
| 1105 | `can not stale read temporary table` / `can not stale read cache table` | `builder.go:5927`、`:5948`（已移植） |
| 1105 | `GetForUpdateTS not supported for stalenessTxnProvider`、`GetSnapshotWithStmtForUpdateTS not supported for stalenessTxnProvider` | `provider.go:73`、`:256` |
| 1105 | `cannot set read timestamp to a future time, readTS: <n>, currentTS: <n>`；`cannot set read ts to max uint64 for stale read`；`MaxInt64 <= readTS < MaxUint64, readTS=<n>` | client-go `oracle`（client-rust `errors.rs:176-189` 已逐字移植） |
| 1568 | `Transaction characteristics can't be changed while a transaction is in progress`（事务中 `SET tx_read_ts`，或 stale 事务中 `SET tidb_snapshot`） | `set.go:209-216` |
| 8055 | `snapshot is older than GC safe point <时间>` | `gcutil.go:58` |
| 1105 | `tidb_read_staleness should be clear before setting tidb_snapshot` / `tidb_snapshot should be clear before setting tidb_read_staleness` | `varsutil.go:443`、`:494`（已移植） |
| 1232 | `Incorrect argument type to variable 'tidb_read_staleness'`（`'-5s'`、`'foo'`） | sysvar 校验（D05.1，已移植） |
| 9006 | GC 安全点之后的读（`ErrGCTooEarly`） | store（已实现，[spec.md](spec.md) §6.5 第 2 条） |

内部错误 `already evaluated`、`not supported`、`Unsupported type: <n>` 照 Go 保留（只在误用时出现）。

### 2.5 事务与 provider

- 自动提交的 `SELECT ... AS OF`：预处理器在第一张表处换上 `StalenessTxnContextProvider`（`EnterNewTxnWithReplaceProvider`，`preprocess.go:2007-2022`），`enterNewStaleTxnWithReplaceProvider` 只改 `TxnCtx`（`TxnScope = global`、`IsStaleness`、`InfoSchema`），再 `OnStmtStart`，并写 `TxnCtx.StaleReadTs`。读时 `GetSnapshotWithStmtReadTS` 在事务未激活时用 `GetSnapshotWithTS(ts)` + `IsStalenessReadOnly` + follower 读选项。
- `START TRANSACTION READ ONLY AS OF` / `tx_read_ts` 后的 `BEGIN` / 外部 ts 下的 `BEGIN`：`txnManager.newProviderWithRequest` 见到 `StaleReadTS > 0` 换 provider（已移植），`OnInitialize(EnterNewTxnWithBeginStmt)` → `activateStaleTxn`：先 `CommitBeforeEnterNewTxn`，`PrepareTSFuture(ConstantFuture(ts))`，激活，设 `IsStalenessReadOnly`、`TxnScope`，新建 `TxnCtx{InfoSchema, CreateTime, StartTS, IsStaleness: true, TxnScope}`，最后清 `tidb_snapshot`。`SetTxnAssertionLevel` 与 `SetShardStep` 是写路径（`X`），照 Go 的位置留注释不执行。
- `ReadTsSource::Stale(ts)`、`stmt_tso_requests() == 0` 已在骨架中（N11 §4.4）。
- **minstartts**：Go 由 `UpdateProcessInfo` 取 `TxnCtx.StartTS`（stale 事务即 stale ts）进 `GetMinStartTS`，从而让 GC 不越过。tidb-rs 的 `StartTsGuard` / `/tidb/server/minstartts/<id>`（[spec.md](spec.md) §6.5 第 2 条）要对 stale 事务与 stale 自动提交语句同样登记；SR3 / SR4 用集群测试核对 Go 在两种情况下报告的值（`session.go:1497-1505`）。
  **SR3b 核对的结果（自动提交的 `AS OF` 语句）：Go 不登记。** `SetProcessInfo`（`session.go:1406-1418`，`adapter.go:631`）与 `UpdateProcessInfo` 取的是 `TxnCtx.StartTS`；自动提交的 `AS OF` 语句由 `EnterNewTxnWithReplaceProvider` 换上 staleness provider，它的 `GetStmtReadTS` 直接返回 stale ts、`GetSnapshotWithStmtReadTS` 用 `GetSnapshotWithTS` 而不激活事务，只有 `activateStaleTxn`（`provider.go:90-137`，`BEGIN ... AS OF` 或 `ActivateTxn`）才写 `TxnCtx.StartTS`，普通的读执行器都不调它（`Txn(true)` 只在写、`ADMIN`、`SHOW MASTER STATUS` 等处）。所以语句执行期间 `CurTxnStartTS = 0`，`ReportMinStartTS`（`infosync/info.go:814-860`）不计入它。在本地集群上核对：Go 节点执行 `select sleep(4), v from t1 as of timestamp @a`（`@a` 为 2 秒前）期间，`information_schema.cluster_processlist` 中该语句的 `TxnStart` 为空（同一查询自身的行有 `TxnStart`）。tidb-rs 照 Go：`TrackedOracle` 只登记取到的 TSO，stale 语句不取 TSO（`stale_read_as_of_autocommit_select_reads_at_its_ts` 断言 0 次 TSO 请求），所以也不登记，不需要新代码。stale 事务（`activateStaleTxn` 写 `TxnCtx.StartTS = ts`，Go 登记）留给 SR4；`tidb_snapshot`（`SetProcessInfo` 用 `SnapshotTS`）留给 SR6。

### 2.6 本地临时表

`AttachLocalTemporaryTableInfoSchema` 与 `SessionSnapshotInterceptor`（D06.4）在会话没有本地临时表时分别原样返回 InfoSchema / 返回 nil。tidb-rs 的会话不能建本地临时表（`CREATE TEMPORARY TABLE` 是被围栏的 DDL），所以这两个调用照 Go 的位置保留，经 D06.4 已有的入口：没有本地临时表时走 Go 的原样返回分支；有本地临时表的分支仍是 `blocked-by:D06.4`（现状，不新增桩）。

### 2.7 同步的预处理器与异步的取值（实现方式，维护者已定，§7.1 第 1 条）

Go 的处理器在预处理器遍历 AST 的过程中同步调用 PD / TiKV（`ValidateSnapshotReadTS`、`GetExternalTimestamp`、`GetSnapshotInfoSchema`）。Rust 的 `Compiler::compile` 与 `preprocess` 是同步的，这些 I/O 是 async（`validate_snapshot_read_ts`、`get_snapshot_info_schema` 都是 `async fn`），而执行器 / 规划器中禁止阻塞等待（宪章第二条 5 的 lint）。沿用现有做法（compile 之前由会话以 async 取好 InfoSchema 再交给预处理器，`compiler.rs:47`、`M-CTX`）：

1. **预取**（`prefetch_stale_read_inputs(ctx, sctx, calls)`，SR2b；async，由会话在每次 `Preprocess` 之前调用，接线在 SR3）：照 `staleReadProcessor` 的判断走一遍**这次** `Preprocess` 将发生的处理器调用（`calls`：按遍历顺序的 `OnSelectTable` 表名节点，或一次 `OnExecutePreparedStmt` 及其求值器），在 Go 求值的那次调用上、而且只在那里，求出处理器要取的值，存进 `StaleReadInputs`。求值有用户可见的副作用（warning；`AS OF` 可以是任意表达式，包括 `@a := …`、`sleep()`；PD 校验；语句缓存中的当前时间、stale TSO、外部 ts），所以预取必须满足：
   - **在 Go 求值的位置求值**：
     - `AS OF`：事务外的每个表名都求值（与 `OnSelectTable` 相同：已经求过值的处理器仍会求后面表名的 `AS OF` 再比较）；事务中一个都不求（Go 在那里直接报 8135）。
     - `tx_read_ts`、`tidb_read_staleness`、外部 ts：只在事务外**第一个**表名（或 `EXECUTE`）上、按 `evaluateFromStmtTSOrSysVariable` 的顺序，只在前面的来源都没有时才求。具体地：第一个表名有 `AS OF`（或 `EXECUTE` 的求值器给出 ts）时，`tidb_read_staleness` 与外部 ts 都不求；设了 `tx_read_ts` 时 `tidb_read_staleness` 不求。`tidb_read_staleness` 的求值读语句的当前时间（第一次读取后在语句中缓存），所以它求不求、在哪个 `AS OF` 之前求，会改变后面求值看到的值，**不能**提前或多求（SR1 评审第 3 条：此前"提前取不改变值"的说法是错的）。预取只看 `tx_read_ts`（`peak`），由处理器照 Go `UseTxnReadTS`。
     - `EXECUTE` 的 `SnapshotTSEvaluator`：只在事务外求（事务中 Go 不调用求值器，直接报 8135）。
     - InfoSchema：只在处理器选定的 ts 上加载。
   - **按遍历顺序、遇停即停**：预取按遍历顺序进行，在处理器会返回错误的地方停止（求值错误；与前面不同的 `AS OF` ts，即 "can not set different time in the as of"；`AS OF` 与 `tx_read_ts` 同时存在；InfoSchema 加载失败）。Go 的预处理器在 `p.err` 处停止遍历，后面的表不会被求值。
   - **warning 随条目保存**：求值在语句自己的上下文上按 Go 的顺序进行，求值产生的 warning（例如 `ConvertTo` `TIMESTAMP(3)` 的截断 warning）立即从语句中截下，随条目保存；处理器**取用**这个条目时才追加回语句。`EXECUTE` 求值器重新求 `AS OF` 产生的 warning 同样处理（SR1 评审第 2 条：`set_prepared_ts` 带 warning）。处理器没有走到的条目，其 warning 永不出现。
   - **条目与位置**：每个条目记下求值它的位置（`ProcessorSite`）：`OnSelectTable` 的序号**与表名节点的地址**，或 `OnExecutePreparedStmt`。处理器只在同一位置取用并移走条目；InfoSchema 以 ts 为键。处理器需要的条目不存在、已被取走、或位置不符（例如预取作用在 AST 的副本上，而不是预处理器遍历的那棵树）时，返回**内部错误**（不是 `blocked`，不回退），**绝不**静默改成普通读。
   - **每次 `Preprocess` 一份**（SR1 评审第 4 条）：Go 每次 `Preprocess` 都新建处理器（`preprocess.go:135`），而 `Preprocess` 不止在编译语句时调用（`compiler.go:70`）：还有事务重试（`adapter.go:444`）、`PREPARE`（`plan_cache_utils.go:115`）、`rebuildFromPrepareCache` 的重新解析（`session.go:2600`），以及 `EXECUTE` 时 schema 变化后对预处理 AST 的再次预处理（`planCachePreprocess` 第 4 步，`plan_cache.go:160`）。SR3 的接线在**每一个**这样的调用之前预取一次，交给这次的处理器，`calls` 取自**这次将被遍历的同一棵 AST**（预处理 AST 在 `PlanCacheStmt` 中原地再预处理，不复制）。一次预取的条目被这次处理器取走，不能给下一次用。
2. **处理器照 L1 移植**：`staleReadProcessor` 的分支、顺序、错误不变，只是"求值 / 校验 / 取 InfoSchema"三处调用改成从 `StaleReadInputs` 取出（L2，理由：async I/O 不能在同步遍历中进行）。错误在 Go 报告它的同一位置报告，所以**错误顺序与 Go 相同**。
3. **换 provider**：预处理器只持有 `SessionVars`，不持有事务管理器。`updateStateFromStaleReadProcessor` 照 Go 在同一位置改 `TxnCtx`（`IsStaleness`、`TxnScope`、`InfoSchema`、`StaleReadTs`，即 `enterNewStaleTxnWithReplaceProvider` 的全部效果，使随后的 MDL 跳过判断与 Go 一致），并在返回值中要求"换 provider"；compile 的 `preprocess` 胶水在预处理返回后（**无论成功与否**，与 Go 中 provider 已被换掉一致）把 provider 装进事务管理器并调 `OnStmtStart`。这一支在 Go 中没有 I/O，事务管理器提供同步入口。
4. **剩下的差异**：Go 在遍历中先于某个 `AS OF` 在**无关的节点**上出错（例如前面的子句报错）时，不会求值这个 `AS OF`；Rust 已经在预取中求值了它（预取只模拟处理器自己的判断，不模拟预处理器在其他节点上的错误）。结果与报告的错误相同，只有副作用不同：表达式的副作用（`@a := …` 的赋值、`sleep()` 的耗时）、多出的 PD 校验 / InfoSchema 加载，以及语句缓存中的当前时间 / stale TSO 已被读取。该条目的 warning 不会出现（没有被取用）。写入 §6 第 1 条，并有测试。
6. **SR3a 的接线**（`crates/session/src/session.rs`、`crates/executor/src/{compiler,prepared}.rs`、`crates/planner/src/core/{preprocess,plan_cache}.rs`）：
   - **处理器调用的列表**：`stale_read_call_sites(vars, stmt)`（规划器）按预处理器 `Walker` 的节点顺序只读地走一遍同一棵 AST，给出 `handleTableName` 会到达 `OnSelectTable` 的表名节点（`stmtTp` 为 SELECT、不是可用的 CTE 名、没有当前库时在第一个无库表名处停止 `ErrNoDB`），或 `EXECUTE` 的预处理语句（找不到时 `resolveExecuteStmt` 停止，列表为空）。`AS OF` 的表达式先于其表名被遍历（其中的子查询里的表排在前面）。测试 `preprocess_stale_read_tests.rs` 用预处理器自己记录的调用位置（`#[cfg(test)]` 的 `select_table_sites`，按节点地址）逐条对比一组语句（CTE、递归 CTE、子查询、集合运算、窗口、`SHOW`、`EXPLAIN`、序列函数、`AS OF` 子查询、`ErrNoDB`），普通遍历与 `InPrepare` 遍历都比。
   - **`Preprocess` 的调用方**（每个都在这次遍历的同一棵 AST 上预取，节点不在预取与遍历之间移动：语句的各变体都是 `Box`，移动 `Stmt` 不移动节点）：
     - `Compile`（`compiler.go:70`）：会话在 `load_stmt_tables` 之后预取一次（`SessionCore::prefetch_stale_read_for_preprocess`），每次编译（包括会话自己的编译重试：子查询读 ts、SIEVE 缺表、外部 ts 的 schema 落后、TiFlash 重规划）取同一份的副本交给这次的处理器（`take_stale_read_inputs`）。测试 `stale_read_as_of_autocommit_select_reads_at_its_ts`、`stale_read_read_staleness_reads_at_the_stale_ts`、`stale_read_as_of_in_txn_is_refused`、`stale_read_different_as_of_stops_before_the_next_table`。
     - `PREPARE`（`GeneratePlanCacheStmtWithAST`，`plan_cache_utils.go:115`）：`PrepareExec::next` 改为 async，解析后在交给 `generate_plan_cache_stmt_with_ast_bytes` 的那棵 AST 上预取；文本协议 `PREPARE` 与二进制 `COM_STMT_PREPARE` 都走这里。照 Go，`IsASTCacheable`、`Build`、`SchemaVersion`、`checkPreparedPriv` 用处理器选出的 InfoSchema（`ret.InfoSchema`），MDL 用调用方的 `is`。测试 `stale_read_prepared_as_of_text_and_binary`。
     - `EXECUTE` 时 schema 变化后的再预处理（`planCachePreprocess` 第 4 步，`plan_cache.go:160`）：规划器是同步的，不能在那里预取。第 4 步的处理器缺少输入时，若会话提供了 `PlanCacheStaleRead` 槽且这次还没有预取，规划器在槽中记下"第 4 步已决定执行"（`forced`）并返回哨兵错误；会话照其他编译重试恢复语句状态（MDL、warning、子查询计数、用户变量、只读用户变量），在预处理语句的 AST 上预取（`TakenPreparedAst`：把 `Box<Stmt>` 从共享条目中取出以免跨 await 持锁，节点地址不变，drop 时放回，取消时也放回，测试 `taken_prepared_ast_is_put_back_on_drop_and_cancel`），把输入放进槽，再编译一次。第二次编译中第 3 步已经更新了条目的表版本，`forced` 保证第 4 步仍然执行（Go 只执行一次第 3、4 步，其决定在第一次编译时作出）。预取后仍缺输入是内部错误。槽中的输入在之后的每次编译中都交给第 4 步一份副本（不是取走）：第 4 步之后会话的其他编译重试（子查询读 ts、SIEVE 缺表、TiFlash 重规划）再编译时第 4 步仍执行（`forced`），用同一份输入，不重新求值。这次预取之后会话重新记下用户变量的基线，之后的重试恢复到预取之后的状态，保留第 4 步 `AS OF` 中的赋值（Go 在第 4 步的 `Preprocess` 中求值一次）。测试 `stale_read_execute_after_schema_change_preprocesses_the_prepared_ast`（去掉这次预取时它报哨兵错误）、`stale_read_execute_step4_inputs_survive_a_later_compile_retry`（第 4 步之后的子查询读 ts 重试；取走输入时报 1815）、`stale_read_execute_step4_assignment_survives_a_later_compile_retry`（`AS OF` 中的 `@a := @a + 1` 照 Go 计两次；预取前的基线会丢掉第 4 步的一次）。
     - 不移植 / 走不到的调用方：事务重试（`adapter.go:444`，写路径）、`rebuildFromPrepareCache`（`session.go:2600`，会话的预处理去重缓存属于计划缓存例外 A3，读到时 `blocked`）、`COM_FIELD_LIST`（`conn.go:1958`，PoC 处理）、DDL / 外键 / 非事务 DML 中的 `Preprocess`（写路径）。
   - **`EXECUTE` 的求值器**：`StalenessTSEvaluator::AsOf { table_ordinal }` 在预处理 AST 中按序号找到 `AS OF`（`prepared_stale_read_as_of`，忽略 `ErrNoDB`：`PREPARE` 时那次遍历没有在它之前停下，现在的当前库可能已经变了）。
   - **stale InfoSchema 的表**：规划器同步地读表，所以预取之后会话把语句的表加载进预取得到的每个 InfoSchema（`load_stmt_tables_into`，与 `load_stmt_tables` 同一套表名与视图展开）。
   - **换 provider**：compile 胶水在 `Preprocess` 返回后（成功或失败）先设只读用户变量表（Go `Preprocess` 末尾的 `SetReadonlyUserVarMap`），再按返回值的请求调 `enter_new_txn_with_stale_read_provider(ts, is, 当前语句)`：会话以 `EnterNewTxnWithReplaceProvider` 与 `StalenessTxnContextProvider(ts, is)` 进入，再 `OnStmtStart`。给了 InfoSchema 时 provider 的 `OnInitialize` 不做 I/O，future 第一次 poll 就完成（`now_or_never`；万一挂起是内部错误，不等待，不引入阻塞原语）。
7. **测试**（SR2b，`crates/sessiontxn/tests/staleread.rs`；模拟会话记录每次求值的顺序：`as of <字面量>` 与读语句当前时间的 `now`）：`prefetch_as_of_in_walk_order_stops_where_go_stops`、`prefetch_read_staleness_where_go_evaluates_it`、`prefetch_execute_evaluator_and_its_warnings`、`prefetch_over_a_copy_of_the_ast_is_an_internal_error`、`prefetch_per_preprocess_run_over_the_same_ast`。govec `processor` 的回放改用 `prefetch_stale_read_inputs`：Go 的 govec 操作在错误之后仍继续调用处理器，而 Go 的预处理器不会，所以回放比较到第一个错误为止（错误在最后一个事件之前时不比较最终求值器）；480 条中 81 条受此影响。govec 固定了当前时间，查不出"提前求值改变当前时间"这一类问题，所以由上面的顺序测试覆盖。

## 3. 与 TiKV 的交互

### 3.1 Go 的请求

- 点查 / 批量点查：`KVSnapshot.SetIsStalenessReadOnly(true)`，client-go 发 `Context.stale_read = true`、replica read 类型 Mixed（`txnsnapshot/snapshot.go:627`、`:821` 的 `EnableStaleWithMixedReplicaRead`），遇锁后这次读改读 leader（`:680-682`、`:895-896`）。**扫描不发 stale read**：client-go 的 `Scanner` 不看 `isStaleness`（`txnsnapshot/scan.go`），扫描按快照的 replica read 设置发普通读，结果相同（同一个 ts）；`replicaSelector`（client-go `internal/locate/replica_selector.go:35-206`）对 stale read：第一次选本地（按标签匹配）副本，`DataIsNotReady`（`:507`、`region_request.go:2056-2066`）后改为不带 stale 标志读 leader，leader 忙时再试 follower；有 `tidb_tikvclient_stale_read_*` 指标，`request_seconds` 的 `stale_read` 标签取自请求。
- coprocessor：`req.IsStaleness` 时 `EnableStaleWithMixedReplicaRead()`（client-go `tikvrpc.go:335-339`），遇锁回退 `DisableStaleReadMeetLock()`（`:342-345`，TiDB `coprocessor.go:1375-1379`、`:1576`、`:1724`）。注意 `task.meetLockFallback` 对**任何**遇过锁的 task 都会设置（`:1576`、`:1724` 不看 `IsStaleness`），所以非 stale 的 follower 读遇锁后同样改读 leader（`ReplicaReadType = Leader`）。stale 请求不把 start ts 放进 `resolvedLocks`（`:203`；client-rust 的锁提示本来就从空开始，D07.1 lock-resolver.md，两种请求相同）。
- PD：`ValidateReadTS`（低精度 TSO / PD 校验）、`GetStaleTimestamp`、`GetMinSafeTS`、external ts。

### 3.2 client-rust 现状（SR0 之前固定 rev `5a09ccc`；SR2 升级到 `2ee184df`，即合并了 client-rust#138 与 #141 的 master）

| 能力 | 有吗 |
|---|---|
| `validate_read_ts(read_ts, is_stale_read)`（含 `LatestStaleRead` / `FutureTsRead` 的逐字消息） | 有（`pd/low_resolution_ts.rs:282`、`transaction/client.rs:397`） |
| `stale_ts(prev_seconds)` / `cached_stale_ts`（Go `GetStaleTimestamp`） | 有（`low_resolution_ts.rs:313`、`:332`；`transaction/client.rs:403`）；tidb-rs 的 `Oracle` trait **没有**对应方法 |
| store min safe ts（`SafeTsCache`，PD `min-resolved-ts` HTTP） | 有（client-rust#136；tidb-rs `get_min_safe_ts` 已接） |
| external ts | 有（client-rust#124） |
| 指标 `stale_read` 标签取自请求 | 有（client-rust#133） |
| **发出 stale read 请求**（`Context.stale_read = true`、Mixed 副本选择、`DataIsNotReady` 回退 leader、遇锁回退） | `5a09ccc` **没有**（`CopSender` 固定 `stale_read = false`，`ReplicaSelector` 没有 stale 模式，KV 读没有 stale 选项）；`efeeb8c0` 有（client-rust#138，§3.3） |

### 3.3 只增 API（SR0，client-rust#138，已合并；按 fork 规则只增、opt-in，默认行为不变）

SR0 实际交付的 API 与本节最初的设想有三处不同（以下按实际写；差异见 §6 第 12 条）：

1. **KV 读的 stale 选项**：`TransactionOptions::stale_read(bool)`（只对只读事务生效，client-go 也只在 `KVSnapshot` 上有）与 `Snapshot::{set_stale_read, is_stale_read}`。打开时 **get / batch_get** 按 client-go 的 `replicaSelector` stale 分支选副本并设置 `Context.stale_read`、`replica_read`，`DataIsNotReady` 时不退避、改读 leader 且清 `stale_read`（`replica_selector.go:160-206`、`:507`），遇锁后改读 leader（`DisableStaleReadMeetLock`）。**scan / scanner 不变**（与 client-go 的 `Scanner` 相同，§3.1）。指标照 client-go（`stale_read` 标签、`tidb_tikvclient_stale_read_counter` / `_bytes` / `_req_counter`）。
2. **coprocessor 的 stale 设置**：不是 `CopSendOptions` 的选项，而是新方法 `CopSender::send_with_stale_read(.., CopStaleRead)` 与枚举 `CopStaleRead { Off, StaleWithMixed, MeetLockFallback }`（对应 TiDB `copIteratorWorker` 的三种情况，`coprocessor.go:1375-1379`）；`send` / `send_with_options` 等于 `Off`，与之前逐字节相同。
3. govec：client-rust 的 replica-selector 向量加了 8 条 `stale_read_sequence`（第一次目标、`DataIsNotReady` 后的目标与标志、遇锁回退），由 client-go 的 `SendReqCtx` 生成。

tidb-rs 侧（SR2，SR2a 这个 PR）：

- `Cargo.toml` 的 client-rust 升级到 `2ee184df`：client-rust#137、#138（stale read），#141（`send` / `send_with_options` 直接返回 `send_with_stale_read` 的 future，使 coprocessor 发送的 future 保持在 jemalloc tcache 预算 16 KiB 以内；`efeeb8c0` 下在 CI 上是 16472 B），以及本部分不用的 opt-in API #139、#140；依赖不变，`Cargo.lock` 只改 `tikv-client` 一行。
- **`Oracle::get_stale_timestamp`**：TiKV oracle（`PdOracle`）实现为 client-go `pdOracle.GetStaleTimestamp`（`oracle/oracles/pd.go:599-632`）：client-rust 取过 TSO 时用 `stale_ts(prevSecond)`（同步得到结果，不发 PD 请求）；`invalid prevSecond` 照原样返回；还没有取过 TSO 时报 Go 的 `get stale timestamp fail, txnScope: global`，并像 Go 一样去取一次 TSO 以设置 last ts（Go 同步等它，这里在后台取，§6 第 13 条）。会话路径上的每一层 oracle（`CtxOracle`、路由器的 `TrackedOracle`、`StoreOracle`）都转发这个方法；SR1 时它们落到 trait 的默认错误，`AS OF` 中的 `NOW()` 会被 `getStmtTimestamp` 记日志后**静默改用本地时钟**（SR1 评审第 1 条）。
- **KV 快照**：`KVSnapshot` 把 `is_staleness`（`SetIsStalenessReadOnly`）交给 `TransactionOptions::stale_read`，改动后重建 client-rust 快照；扫描照 client-go 不变。
- **coprocessor**：去掉 `is_staleness` 时的普通错误，`handleTaskOnce` 照 Go：`meet_lock_fallback` → `MeetLockFallback`，否则 `is_staleness` → `StaleWithMixed`，否则 `Off`，经 `ClientHelper::send_req_ctx` 交给 `send_with_stale_read`。

---

## 4. 拆分（每部分非测试代码 ≤ ~1k 行，依次可独立合并）

顺序：SR0（client-rust，可与 SR1 并行）→ SR1 → SR2 → SR3 → SR4 → SR5 → SR6。SR1、SR2 不改路由，合并后用户可见行为不变；从 SR3 起每部分打开一类语句。行数为估计（不含测试、govec 向量）。

### SR0 — client-rust：stale read 请求（fork 仓库，~700 行）

§3.3 第 1–3 条。tidb-rs 侧只在 SR2 中升级 `Cargo.toml` 的 rev。解锁：0。依赖：无。**已完成**（client-rust#138，`efeeb8c0`）。

### SR1 — `staleread` 核心（`tidb-sessiontxn`，~800–950 行）

- `staleread/util.rs`：`CalculateAsOfTsExpr`、`CalculateTsWithReadStaleness`、`GetExternalTimestamp`；表达式求值（`EvalAstExprWithPlanCtx` 在规划器，rank 13）与 store / domain 经 glue trait `StaleReadCtx`（同 [spec.md](spec.md) §2 的 `SessionCtx` 做法）由会话实现。
- `staleread/processor.rs`：21 个函数照 L1；三处取值走 §2.7 的 `StaleReadInputs`。
- `staleread/provider.rs`：13 个函数，去掉 7 个桩；`activateStaleTxn` 的写路径选项照 Go 位置注释。
- `AssertStmtStaleness`。
- 会话：`StaleReadCtx` 的实现、`GetSessionSnapshotInfoSchema` / `getSnapshotInfoSchema` 用 `Domain::get_snapshot_info_schema`（去掉桩 8）。
- 第 14–17 个桩改为内部不变量错误并从 `stubs.tsv` 删除（§1.3）。
- 测试：模拟会话 / 存储 / oracle 下移植 `processor_test.go`（`TestStaleReadProcessorWithSelectTable`、`...WithExecutePreparedStmt`、`...InTxn`、`TestConsistentCalculateAsOfTsExpr`）与 `provider_test.go` 的场景；govec `sessiontxn` 领域去掉 `part2(...)` 豁免并加 §5.3 的 op。
- 桩棘轮 −12。解锁：0（路由不变）。依赖：无。PoC replaced: none。

### SR2 — store 接线与处理器的预取规则（两个 PR：SR2a、SR2b）

- **SR2a**（`tidb-kv` / `tidb-store` / 会话与路由器的 oracle 转发）：§3.3 的 tidb-rs 侧。`KvSnapshot` 不再静默忽略 `is_staleness`；TiKV oracle 实现 `get_stale_timestamp`（SR1 评审第 1 条）。依赖：SR0 合并（rev 升级）。解锁：0（路由不变；但 SR3 之前任何走到 stale 的路径都已按 Go 发请求）。PoC replaced: none。
- **SR2b**（`tidb-sessiontxn`）：§2.7 的预取规则落成代码（`prefetch_stale_read_inputs`、`ProcessorSite`、带 warning 的 `set_prepared_ts`），SR1 评审第 2–4 条；会话中的调用随 SR3 接线。见 §2.7。解锁：0（没有生产调用方之前行为不变）。PoC replaced: none。

### SR3 — 自动提交的 `SELECT ... AS OF TIMESTAMP` 与预处理语句（~700–900 行）

实现时拆成两个依次合并的 PR（维护者已定，按"处理器接线 / 路由"这条自然的边界；下面的列表是 SR3 的全部范围）：

- **SR3a（已实现，分支 `maya/staleread-sr3a`）**：预处理器三个函数、`PreprocessorReturn` 的 stale 字段、compile 胶水换 provider、`PlanCacheStmt.SnapshotTSEvaluator`、会话的预取接线（三个 `Preprocess` 调用方都接上，§2.7 第 6 条）、stale InfoSchema 的表加载、`validateStatementReadOnlyInStaleness` L1 与 1792 的先后。桩棘轮 −3（planner −2、session −2，计数含 `blocked(...)` 调用；D05.4 的 3 行 `stubs.tsv` 删除）。路由不变：路由器仍把有过期读状态的语句与 `AS OF` 留给原来的处理（1235），所以 SR3a 合并后用户可见行为不变，新代码只在新栈收到这类语句时执行（`--new-stack fallback|strict`，经 `Session::execute_stmt` / `prepare_stmt`）；会话级测试见 §5.1。
- **SR3b（已实现，分支 `maya/staleread-sr3b`）**：下面"路由"与"minstartts"两条、SR2 评审提出的 learner 检查、6 条语句的端到端解锁与 `tools/ab` 比较。
  - **路由**（`crates/poc/session/src/router/{precheck,mod}.rs`）：预检查不再拒绝表名上的 `AS OF`（任何深度：`JOIN`、派生表、子查询）；`Router::stale_read_as_of` 用规划器的 `stale_read_call_sites`（与预处理器同一遍历，§2.7 第 6 条）判断语句是否是"语句自己的 stale read"：有 `OnSelectTable` 会到达的带 `AS OF` 的表名，或 `EXECUTE` 的预处理语句带有 `SnapshotTSEvaluator`。是则 `fallback = false`：新栈遇 `blocked` 时直接返回它的 1235（与 strict 相同，不取会话检查点，`abort_unopened_attempt` 收尾），不回退 PoC。`COM_STMT_PREPARE` 的 `AS OF` 语句 PoC 本来就 lower 失败（1235），所以只能由新栈持有（`Owner::New`），`EXECUTE` 也不回退。新栈准备 `AS OF` 语句时遇 `blocked`（§6 第 17 条，元数据锁打开时 `UpdateTableInfo` 的 `blocked-by:D06.3`），`prepare_inner_bytes` 直接返回新栈的 1235 （`preparing this statement on the new stack (blocked-by:D06.3)`），不再让 PoC 去准备，以免它的 lower 错误盖住真正的原因。文本 `PREPARE` 遇 `blocked` 时 fallback 模式仍回退，PoC 拒绝一切文本 `PREPARE`（1235，明确的错误，不会读错数据）；strict 返回新栈的 1235。测试 `as_of_prepare_blocked_on_the_new_stack_is_a_1235_never_a_poc_read`（两种模式；去掉这一判断时失败）。测试 `kind_and_ast_precheck`（`AS OF` 的五种形状改为 `Route::New`）、`as_of_reads_never_fall_back_to_the_poc`（fallback 模式下 `AS OF` 的 `blocked` 是新栈的 1235，PoC 不执行；同一语句去掉 `AS OF` 仍回退；去掉这一判断时测试失败，PoC 的 "AS OF TIMESTAMP (stale reads)" 代替了新栈的错误）。
  - **自动提交语句结束后没有残留的过期读状态**：语句结束时 `CommitTxn` 的 `TxnCtx.Cleanup` 清掉 `IsStaleness`（与 Go 相同），所以路由器的 `stale_read_state`（"stale read transaction"）不会拒绝之后在 PoC 上的读。测试 `stale_read_as_of_autocommit_select_reads_at_its_ts` 在第一条 `AS OF` 之后断言 `!is_staleness`、`!in_txn()`。
  - **learner**（`crates/store/src/driver/tikv.rs`、`crates/store/src/copr/coprocessor.rs`）：Go 的 stale `Get` / `BatchGet` 与 coprocessor 请求调 `EnableStaleWithMixedReplicaRead`（client-go `txnsnapshot/snapshot.go:627`、`:821`，TiDB `coprocessor.go:1375-1379`），把副本读类型换成 Mixed，遇锁后 `DisableStaleReadMeetLock` 读 leader，所以 `tidb_replica_read = 'learner'`（只能由 Go 节点 `SET GLOBAL` 设置，ruling R44）不影响 stale 读。tidb-rs 照此：KV 快照的 `Get` / `BatchGet` 在 `is_staleness` 时、coprocessor 在 `req.is_staleness` 时不再报 learner 的 1235；client-rust 的 stale 选择器只取 `ReplicaRead` 的 match labels（learner 没有 labels，`IsClosestRead` 才有），与 Go 的 Mixed 无标签相同。扫描照 client-go 不变（`scan.go:245` 用快照的副本读类型，stale 也是 learner 读），仍报 1235。测试 `check_supported_allows_supported_replica_reads_and_rejects_learner_with_1235`、`cop_iterator_forwards_replica_read_and_rejects_learner_with_1235`（第 6 种情况）。差异见 §6 第 18 条。
  - **minstartts**：核对后不需要代码，见 §2.5。
  - 桩棘轮不变（没有增删桩）。PoC replaced: none（PoC 对 `AS OF` 的拒绝 `crates/sql/src/ir.rs:452`、`:713` 只在 `COM_QUERY` 回退与 `PREPARE` 时还会走到，随 C5 删除）。

- 预处理器：`handleTableName` 的 `OnSelectTable`、`resolveExecuteStmt`、`updateStateFromStaleReadProcessor`（L1，去掉桩 9、10）、`PreprocessorReturn` 的 stale 字段；compile 胶水换 provider（§2.7 第 3 条）。
- 会话：§2.7 的预取；`validateStatementReadOnlyInStaleness` L1（去掉桩 11），并按 §7.2 第 1 条调整与 1792 的先后。
- `PlanCacheStmt.SnapshotTSEvaluator`（`plan_cache_utils.go:217`、`:574`，`session.go:2628`）。
- 路由：预检查不再拒绝 `SELECT` 中表名上的 `AS OF`（`crates/poc/session/src/router/precheck.rs:425-428`；`BEGIN ... AS OF` 的拒绝 `router/mod.rs:1039-1042` 留到 SR4）；带 `AS OF` 的语句在新栈上遇 `blocked` 时**不回退 PoC**（PoC 本来也对 `AS OF` 报 1235，回退没有意义），直接 1235。
- minstartts 登记 stale 自动提交语句的 ts（§2.5）。
- 解锁（只读语句）：`executor/stale_txn.test:15`、`:16`、`:29`（`autocommit=0` 的延迟事务中）、`:39`（8135）；`executor/point_get.test:318`；`executor/batch_point_get.test:84`——**6 条**。另有 `stale_txn.test:4`（还要 D12.13 `RL5` 的 `DDL_JOBS`）、`executor/index_lookup_pushdown.test:176`（还要该文件其余语句所缺的提示支持）两条有条件解锁。
- 桩棘轮 −3。依赖：SR1、SR2。PoC replaced: none（PoC 对 `AS OF` 只有 1235，`crates/sql/src/ir.rs:452`、`:713` 的拒绝在 C5 随 PoC 删除）。

### SR4 — stale 事务：`START TRANSACTION READ ONLY AS OF`、`SET TRANSACTION READ ONLY AS OF` / `tx_read_ts`（~600–800 行）

- 预处理器 `Enter` 的 `BeginStmt` 分支（`preprocess.go:422-437`）；`buildSimple` 的 `BeginStmt` 全分支（含外部 ts，去掉桩 12）；`executeBegin` 的 `AS OF`（去掉桩 13）。
- 新栈执行 `SET [SESSION] tx_read_ts = ...` 与 `SET TRANSACTION READ ONLY AS OF ...`：移植 `setSysVariable` 的会话快照分支（`set.go:187-246`：取值、事务中 1568、`ValidateSnapshotReadTS`、失败回滚旧值、`loadSnapshotInfoSchemaIfNeeded`），L2（只有这一分支；其余系统变量仍由 PoC 执行并同步）。
- 路由：只给这些变量赋值的 `SET` 交新栈；去掉 `session_condition` 中的 `tx_read_ts` 条件（`router/mod.rs:966-975`），改为"会话有过期读状态时语句只在新栈执行、`blocked` 报 1235 不回退"（§7.1 第 3 条）；`BEGIN ... AS OF` 不再被 `candidate` 拒绝（`router/mod.rs:1039-1042`）。stale 事务中的写语句按 §2.3 交新栈得到 Go 的报错。
- minstartts 登记 stale 事务 start ts。
- 解锁：`stale_txn.test:41`（不是只读语句，8135）；`index_lookup_pushdown.test:178`、`:181` 两条有条件解锁（同 SR3 的提示支持）。只读口径 +0（另 +2 有条件）。
- 桩棘轮 −2。依赖：SR3。PoC replaced: none。

### SR5 — `tidb_read_staleness` 与外部 ts 读（~400–600 行）

- 新栈执行 `SET [SESSION] tidb_read_staleness` 与 `SET [SESSION] tidb_enable_external_ts_read`（复用 SR4 的 `SET` 路由）；去掉 `session_condition` 的 `tidb_read_staleness` 条件；`tidb_enable_external_ts_read = ON`（会话值，或从 Go 节点设的全局值继承）同样算过期读状态。
- 解锁：`sessiontxn/externals.test:22`、`:35`、`:37`、`:46`、`:62`（外部 ts 生效的读）与 `:24`、`:41`、`:44`、`:64`（关掉之后的读，现在因 PoC 拒绝 `SET` 而被跳过）——**9 条**；另有 `session/variable.test:146-154` 的 7 条 `SET`（不是只读语句，含两条 1232）。
- 依赖：SR4。PoC replaced: none。

### SR6 — `tidb_snapshot` 历史读（~500–700 行）

- `SessionVars.SnapshotInfoschema` 由 `bool` 改为真正的 InfoSchema（D05.2 的表示），`GetTxnInfoSchema` 在 `tidb_snapshot` 时返回它（消除 [spec.md](spec.md) §4 第 1 条）；`SET tidb_snapshot` 走 SR4 的 `SET` 分支，加 `gcutil.ValidateSnapshot` / `GetGCSafePoint`（D00.3；Go 用内部 SQL 读 `mysql.tidb`，tidb-rs 用已有的内部 SQL 执行器 `crates/sessionctx/src/expropt/sqlexec.rs`，没有可用执行器时这一处 `blocked-by:D00.3`，在 PR 中说明）。
- 去掉 `session_condition` 的 `tidb_snapshot` 条件，同样不回退。
- 解锁：`index_lookup_pushdown.test:187` 一条有条件解锁。只读口径 +0（另 +1 有条件）。依赖：SR4。PoC replaced: none。

### 汇总

| 部分 | 范围 | 非测试行（估） | 去掉的 D05.4 桩 | 解锁只读语句 | 有条件解锁 |
|---|---|---:|---:|---:|---:|
| SR0 | client-rust stale 请求 | ~700（fork） | 0 | 0 | 0 |
| SR1 | `staleread` 核心 | 800–950 | 12 | 0 | 0 |
| SR2 | store 接线 | 250–350 | 0 | 0 | 0 |
| SR3 | `SELECT ... AS OF`、预处理语句、只读校验（SR3a + SR3b） | 700–900 | 3（SR3a） | 6（SR3b） | 2 |
| SR4 | stale 事务、`tx_read_ts` | 600–800 | 2 | 0 | 2 |
| SR5 | `tidb_read_staleness`、外部 ts | 400–600 | 0 | 9 | 0 |
| SR6 | `tidb_snapshot` | 500–700 | 0 | 0 | 1 |
| 合计 | | | 17 | **15** | 5 |

---

## 5. 测试

### 5.1 单元测试

- SR1：处理器的全部分支（事务内 / 外，`AS OF` / `tx_read_ts` / `tidb_read_staleness` / 外部 ts / 都没有；多表同 ts、不同 ts；`AS OF` 与 `tx_read_ts` 同时；`EXECUTE` 有 / 无求值器；`already evaluated`）；provider 的三种进入方式、`ActivateTxn` 只激活一次、`GetSnapshotWithStmtReadTS` 的选项（`IsStalenessReadOnly`、follower 读）；`CalculateAsOfTsExpr` 的 NULL、时区、毫秒截断（`TestConsistentCalculateAsOfTsExpr`）；`CalculateTsWithReadStaleness` 的三种 `CalAppropriateTime` 情况与条件校验。全部错误按 §2.4 比较**完整**消息（规则 11）。
- SR2：store 层用模拟 RPC 检查请求的 `stale_read` / `replica_read` 标志、`DataIsNotReady` 回退、遇锁回退。
- SR3a（`crates/session/tests/external_read_ts.rs` 的 MVCC 模拟存储与 domain，两个 schema 版本）：自动提交 `AS OF`（点查读到旧值、coprocessor 请求的 ts、列元数据、TSO 请求数为 0、下一条语句读最新值）、`tidb_read_staleness`、文本与二进制 `PREPARE` / `EXECUTE`、schema 变化后的第 4 步、事务中的 8135、不同 `AS OF` 遇停即停（§6 第 1 条 (b)）、无关节点先出错时预取已求值（§6 第 1 条 (a)，记录 `@a` 的差异）；`crates/session/src/tests.rs`：`validate_statement_read_only_in_staleness_cases`（`TestValidateReadOnlyInStalenessTransaction` 的语句类别）、`taken_prepared_ast_is_put_back_on_drop_and_cancel`；规划器：`preprocess_stale_read_tests.rs`（§2.7 第 6 条）。§6 第 1 条 (c)（截断 warning 的 `SHOW WARNINGS` 全行比较）由 SR2b 的 warning 测试在处理器层覆盖，会话层的全行比较随 SR3b 的端到端比较；(d) 由 SR2b 的 `processor_missing_input_is_internal_error` 覆盖。
- SR3b：路由器 `as_of_reads_never_fall_back_to_the_poc`、`kind_and_ast_precheck`；store 的 learner 两个测试；会话 `stale_read_as_of_autocommit_select_reads_at_its_ts` 的结束状态断言；端到端见 §5.4 第 7 条。
- SR4–SR6：会话级测试（`crates/session/src/tests.rs` 的模拟存储）比较结果行与列元数据（规则 11）、TSO 请求数为 0（`TestStaleReadNoExtraTSORequest`）、`validateStatementReadOnlyInStaleness` 的语句表（照 `pkg/executor/stale_txn_test.go:595` `TestValidateReadOnlyInStalenessTransaction` 的全部用例）、MDL 不登记、路由器"不回退"的测试（同 `rc_read_check_ts_is_not_a_fallback` 的做法）。

### 5.2 integrationtest 解锁统计

只读口径与 D12.13 相同（`tools/ab` 的 `mysqltest::classify` 中的 `Read`：`SELECT` / `TABLE` / `WITH` / `SHOW` / `EXPLAIN` / 读的 `EXECUTE`）。对 v8.5.8 `tests/integrationtest/t/` 全量 grep（`as of timestamp`、`tidb_read_staleness`、`tx_read_ts`、`tidb_snapshot`、外部 ts、`read only as of`），涉及 10 个文件，其中受 stale read 影响的只读语句 20 条：

| 文件:行 | 语句 | 部分 | 还需要 |
|---|---|---|---|
| `executor/stale_txn.test:4` | `select * from information_schema.ddl_jobs as of timestamp now()` | SR3 | D12.13 `RL5` |
| `executor/stale_txn.test:15`、`:16` | 带 `AS OF @a` 的子查询 | SR3 | — |
| `executor/stale_txn.test:29` | `autocommit=0` 下的 `AS OF` | SR3 | — |
| `executor/stale_txn.test:39` | `AS OF NULL` → 8135 | SR3 | — |
| `executor/point_get.test:318`、`executor/batch_point_get.test:84` | 点查 / 批量点查 `AS OF @a` | SR3 | — |
| `executor/index_lookup_pushdown.test:176`、`:178`、`:181`、`:187` | 带 `INDEX_LOOKUP_PUSHDOWN` 提示的 `EXPLAIN`（stale / 历史读下的提示警告） | SR3 / SR4 / SR4 / SR6 | 该文件所缺的提示支持（现在 76 条读中 66 条 unsupported） |
| `sessiontxn/externals.test:22`、`:24`、`:35`、`:37`、`:41`、`:44`、`:46`、`:62`、`:64` | 外部 ts 开 / 关的读 | SR5 | — |

不计入：`session/variable.test:146-154`（7 条 `SET`）、`stale_txn.test:41`（`BEGIN`）、`session/nontransactional.test`（非事务 DML，`X`）、`executor/ddl.test:318`（`CREATE VIEW ... AS OF`，DDL 委托 Go）、`sessionctx/setvar.test:207-214`（Go 中已注释掉）、`planner/core/tests/prepare/prepare.test:510`（`SHOW VARIABLES`，与 stale read 无关）。

### 5.3 govec（tracker，领域 `sessiontxn`，amd64 向量取 tracker CI 产物）

TS 相关的值在 Go 中都可以固定：用 mockstore 的 oracle（`oracle.GoTimeToTS` 构造的固定 ts）、会话变量 `timestamp` 固定 `now()`、固定的 store min safe ts（mock `GetMinSafeTS`）、`mock.Context` 的时区。新增 op：

- `as_of_ts`：随机表达式（字面量日期时间、带时区与小数秒、`NULL`、`now() - interval`、`TIDB_BOUNDED_STALENESS(...)`）× 时区 → ts 或 `[name, msg]`；
- `read_staleness_ts`：`(stmt now, staleness, min safe ts, oracle 当前 ts)` → ts / 错误（覆盖 `CalAppropriateTime` 三支与条件校验）；
- `processor`：随机步骤序列（会话状态：`InTxn`、`TxnCtx.IsStaleness/StartTS`、`tx_read_ts`、`tidb_read_staleness`、外部 ts 开关与值；事件：`OnSelectTable(as_of?)`、`OnExecutePreparedStmt(evaluator?)`）→ 每步的 `(IsStaleness, ts, 有无求值器, 错误)`；
- `read_ts` 已有 op 扩展一个 `stale` 配置，核对 `ReadTsSource::Stale` 与 0 次 TSO。

### 5.4 Strict E2E（`tools/ab`，对 Go v8.5.8）

TS 决定结果，所以按下面的方式让两边读同一个 ts：

1. **窗口夹逼**（integrationtest 的做法）：写 → `sleep(0.1)` → `SET @a = now(6)` → `sleep(0.1)` → 写；A、B 顺序执行同一条 `SET @a`，两边的 `@a` 都落在同一窗口内，结果确定。现有的 `stale_txn` / `point_get` / `batch_point_get` 就是这样。
2. **固定 TSO**（新增 `tools/ab/workloads/staleread/`）：harness 开始时从 PD 取一次 TSO 写进占位符 `{{TS}}`，两边执行同一个字面值：`SET tidb_snapshot = {{TS}}`（整数 TSO，精确）；`AS OF TIMESTAMP TIDB_PARSE_TSO({{TS}})` 与 `SET TRANSACTION READ ONLY AS OF TIMESTAMP ...`（毫秒精度，所以相邻写之间至少隔 10 ms）；`START TRANSACTION READ ONLY AS OF ...` 中再读 `@@tidb_current_ts`（等于 stale ts，可直接比较）。
3. **外部 ts**：`SET GLOBAL tidb_external_ts` 只在 A（Go）上执行，值在 PD 中，两边读同一个值，结果精确（`externals.test` 的做法）。
4. **`tidb_read_staleness`**：只在"最近 N+1 秒没有写"的表上比较（准备数据后 `sleep(N+1)`），结果确定；`TIDB_BOUNDED_STALENESS` 只比较谓词（如 `<= now()`），不比较值。
5. **错误**：全行比较；`cannot set read timestamp to a future time, readTS: <n>, currentTS: <n>` 中的 `currentTS` 每次不同，harness 只对这一条消息把两个数字规范化后再比较（其余全行逐字）。
6. Go 测试 `pkg/executor/stale_txn_test.go` 中不依赖 failpoint 的用例（`TestSelectAsOf`、`TestSetTransactionReadOnlyAsOf`、`TestValidateReadOnlyInStalenessTransaction`、`TestStaleSelect`、`TestStaleReadPrepare`、`TestAsOfTimestampCompatibility`、`TestSpecialSQLInStalenessTxn` 等）改写为上面方式的 workload。
7. **SR3b 的比较结果**（本地 `tiup playground` v8.5.8 + patched TiKV，`scripts/integrationtest.sh` 与 `ab file`，strict / fallback × `--runtime-topology` steal / no-steal）：`ab integrationtest` 中 `stale_txn.test:15`、`:16`、`point_get.test:318`、`batch_point_get.test:84` 为 `match`（steal 两种模式），`stale_txn.test:4`（有条件解锁的 `DDL_JOBS`）也是 `match`；`stale_txn.test:29`、`:39` 被 `ab` 记为 `skipped (in transaction)`（`:28` 的 `autocommit=0` 之后 `ab` 不比较读；`:33` 的 `set autocommit = default` 没有被 `ab` 识别为恢复自动提交），改用 `ab file` 的工作负载比较（同样的写入窗口，文本与二进制协议各一遍）：`autocommit=0` + `READ-COMMITTED` 下的 `AS OF`（Go 测试中的 `tidb_txn_mode='pessimistic'` 在 tidb-rs 上被拒绝，D12.12，所以用默认的乐观模式）为 `match`，`AS OF NULL` 为 `both_error`（8135 全文相同），多表同 ts / 不同 ts、coprocessor 读、点查 / 批量点查都 `match`，全部走新栈（route trace 普查）。`tidb_replica_read = 'learner'`（Go 节点 `SET GLOBAL`）下 stale 读全部 `match`，非 stale 读仍是 learner 的 1235。no-steal 拓扑下 `stale_txn.test:15`、`:16` 是 `b_error` 1105（`EvalSubqueryFirstRow cannot execute a KV subquery on a current-thread tokio runtime`），这是 no-steal 下所有读 KV 的标量子查询的现有限制（不带 `AS OF` 的同一语句同样报错，`session.rs` 的 `build_eval_subquery_first_row`），与 stale read 无关，见 §6 第 19 条。上面 6 条都是文本协议的自动提交 `SELECT`，不是 `PREPARE`，不会走到 §6 第 17 条的缺口。§6 第 17 条也在本地集群上核对（元数据锁打开，`@a` 之后 `ALTER TABLE ... ADD COLUMN`）：`ab file` 的二进制协议 `AS OF` 两条，Go 准备成功、读到旧值，tidb-rs 在 strict 与 fallback 下都是 `unsupported`，`1235` `This version of TiDB doesn't yet support 'preparing this statement on the new stack (blocked-by:D06.3)'`，文本协议的同样两条 `match`；文本 `PREPARE` 在 strict 下是 `... 'this statement on the new stack (blocked-by:D06.3)'`，fallback 下是原型的 `... 'PREPARE statements (read-only prototype)'`；元数据锁关闭时同一 `PREPARE` + `EXECUTE` 在 strict 下成功并读到旧值。

### 5.5 混合集群

- **DDL 与历史 schema**：Go 节点在 stale ts 之后 `ADD COLUMN` / `DROP TABLE` / `RENAME`，两边 `AS OF` 读都看到旧 schema（列集合、能读到已删的表）；stale read 不登记 MDL，DDL 不等（两边相同）。
- **GC**：stale ts 早于 GC 安全点 → 两边都是 9006；`SET tidb_snapshot` 早于安全点 → 8055。stale 事务进行中 minstartts 持住 GC（§2.5，集群测试 `crates/poc/session/tests/schema_sync.rs` 的做法）。
- **外部 ts**：只由 Go 节点设置（`SET GLOBAL tidb_external_ts` 是 PD 写，tidb-rs 围栏）；Go 节点设置的全局 `tidb_enable_external_ts_read = ON` 对 tidb-rs 的新会话生效（§6 第 4 条）。
- **TiKV**：patched TiKV v8.5.8 的 resolved ts / safe ts；单副本 playground 中 stale read 打到 leader，`DataIsNotReady` 很少出现，SR0 的回退用模拟 RPC 测；三副本的 follower stale read 用 `scripts/playground.sh` 的多 TiKV 配置做一次手动验证（写在 PR 中）。

---

## 6. 已知差异与风险（每条给出处理建议）

1. **预取（§2.7）**：Rust 在每次 `Preprocess` 前 async 取值，Go 在预处理遍历中同步取值。取值只在 Go 求值的位置、按 Go 的顺序进行（SR2b），结果、错误、错误顺序、warning 与 warning 顺序、语句缓存中的当前时间都相同。剩下的差异：Go 先在与处理器无关的节点上出错时不求值的 `AS OF`（以及 `tidb_read_staleness` / 外部 ts），Rust 已在预取中求值，表达式的副作用（`@a := …` 赋值、`sleep()`）与多出的 PD / TiKV 请求会发生。L2，在代码中标注 `preprocess.go:1653`、`:1918`、`:1994`。测试：SR2b 的顺序测试（§2.7 第 7 条）；SR3 加 (a) 一条语句先在与 `AS OF` 无关的节点上出错、`AS OF` 中有 `@a := 1`，断言返回的错误与 Go 相同，并记录 `@a` 的差异（Go 不变、Rust 被赋值）；(b) 两张表 `AS OF` 不同、第二张之后的第三张表含 `@b := 1`，断言 "can not set different time in the as of" 且 `@b` 未被赋值（遇停即停）；(c) `AS OF` 产生截断 warning 的语句，`SHOW WARNINGS` 与 Go 全行一致；(d) 删掉一个预取条目时处理器返回内部错误而不是普通读。
2. **client-rust 未到位前**：若 SR0 延期，不允许 SR3 以"按普通 leader 读发出 stale 请求"的方式先合并（维护者已定，§7.1 第 2 条）。理由：结果虽相同，但副本选择、TiKV 侧的 safe ts 路径、`stale_read` 指标标签都与 Go 不同，属于与 TiKV 的交互差异。
3. ~~**`KvSnapshot` 静默忽略 `is_staleness`**~~：SR2a 已修正（§3.3），并有回归测试 `staleness_read_only_reaches_the_client_rust_snapshot`。
4. **疑似现存缺陷：全局 `tidb_enable_external_ts_read = ON`**：这个变量有全局作用域，Go 节点可以 `SET GLOBAL`。新会话继承后，`validate_statement_read_only_in_staleness` 的桩返回 `blocked`，fallback 模式下路由器回退 PoC，而 PoC 不支持外部 ts 读，会**静默读最新数据**（结果错误）；`session_condition` 也没有检查它。**正在单独修复**（issue 与 PR，分支 `maya/external-ts-guard`）：先把它作为"会话有过期读状态"处理（新栈 `blocked` 时报 1235，不回退），带规则 17 的回归测试。不在 SR5 中做；SR5 在它之上把外部 ts 读真正实现。
5. **会话有过期读状态时不回退 PoC**：PoC 不理解这些状态，回退会得到错误结果。从 SR4 起，`tx_read_ts` / `tidb_read_staleness` / 外部 ts / `tidb_snapshot` / stale 事务下，新栈遇到 `blocked` 一律 1235（strict 与 fallback 相同），与 VS2-09 "事务中不回退"的规则一致。用户可见：这些会话中原来"整体回退 PoC 后 1235"的 `SET`，变成 `SET` 成功、个别未移植的语句 1235。是移植中的暂时差异，随各切片消失。
6. **`SET` 的部分移植**：`setSysVariable` 只移植会话快照分支，其他系统变量仍由 PoC 执行后同步（`router/sync.rs`）。同一条 `SET` 中混有其他系统变量时整条仍交 PoC，PoC 对 stale 变量报 1235（明确的错误，不静默）。完整的 `SET` 执行器随 `VS-Explain-Misc`（D12.12）。
7. **1792 与 staleness 报错的先后**：见 §2.3，§7.2 第 1 条。SR3a 按默认 A 实现：`validate_statement_read_only_in_staleness` 在 D8 的 1792 检查之前（`ExecuteStmt` 中对 `Unported` 写语句提前做的 1792 检查之前也先做它）。Go 的 `validateStatementInTxn` 只有 `IMPORT INTO`（Rust AST 中没有，仍是 `blocked-by:D02.2` 的桩），它在 Go 中先于 staleness 检查；所以 stale 事务中的 `IMPORT INTO` 在 Go 报 "cannot run IMPORT INTO in explicit transaction"，在 tidb-rs 报 staleness 的 1105（两者都是 1105，只有消息不同），随 `IMPORT INTO` 的移植消失。
8. **`ErrFutureTSRead` 消息中的 `currentTS`** 不确定：E2E 规范化这两个数字（§5.4 第 5 条），单元测试用模拟 oracle 固定。
9. **本地临时表与断言级别**：§2.6、§2.5，照 Go 的位置保留，无可见差异。
10. **TiFlash 上的 stale read**：MPP / TiFlash 读整体延后（`DEF.MPP`），不在本部分。
11. **`SessionExtendedInfoSchema`**：stale InfoSchema 不包会话扩展层（D06.3 第 2 部分），与第 1 部分现状相同（[spec.md](spec.md) §4 第 1 条）。
12. **SR0 与最初设想的差异（L2，不是与 Go 的差异）**：(a) 扫描没有 stale 选项——这与 client-go 相同（`Scanner` 不发 stale read），本 spec 最初把扫描写进 stale 请求是错的；(b) coprocessor 是新方法加枚举（`send_with_stale_read`、`CopStaleRead`），不是 `CopSendOptions` 的选项；(c) **指标的位置标签**：client-rust 不解析 `req.AccessLocation`（store 的 `zone` 标签与本节点 zone 的比较），`tidb_tikvclient_stale_read_req_counter` / `_bytes` 的 `type` / `result` 标签一律是 `local`。Go 在没有配置 zone 标签时（`AccessUnknown`）同样记为 `local`；配置了 zone 标签、跨 zone 的 stale read 在 Go 记为 `cross-zone`，在 tidb-rs 记为 `local`。只影响这两个指标，读的结果与请求相同。L2，记在 client-rust `specs/locate/spec.md` §12.3 第 1 条。
13. **`GetStaleTimestamp` 在没有 last ts 时**（L2，`PdOracle::get_stale_timestamp`）：Go 同步取一次 TSO（`pd.go:624`）再返回原错误，取 TSO 失败时返回取 TSO 的错误；tidb-rs 的 stale TSO 提供者在表达式求值中同步调用，不能等待，所以在后台取 TSO，返回原错误。两边的调用方都是 `getStmtTimestamp`，只记一条 "get stale tso failed" 日志然后用本地时钟，所以只有这条日志里的错误文本在取 TSO 失败时可能不同。生产中节点启动时就取过 TSO，这一支基本走不到。
14. **非 stale 的 follower 读遇锁后改读 leader**（SR2a 起与 Go 相同）：Go 对任何遇过锁的 coprocessor task 都 `DisableStaleReadMeetLock()`（`coprocessor.go:1375`、`:1576`、`:1724`）。SR2 之前 tidb-rs 的 `meet_lock_fallback` 不影响请求，非 stale 的 follower / mixed 读遇锁后仍按原策略选副本；SR2a 照 Go 改为 leader 读。这是向 Go 靠拢的路由变化（结果不变），测试 `a_task_that_met_a_lock_retries_as_a_leader_read`。
15. **PoC 事务中在全局外部 ts 变化之后的读被拒绝**（L2，#1231 的评审记录）：#1231 起，会话有过期读状态时 PoC 上的表读一律 1235。这也包括一个在 Go 节点 `SET GLOBAL tidb_enable_external_ts_read = ON` **之前**已经开始的 PoC 事务：Go 会继续按该事务的 start ts 读（`processor.go:226-230`，事务开始后打开外部 ts 不改变该事务），tidb-rs 拒绝（1235）。这是拒绝而不是错误结果，方向安全；随 SR4 / SR5 新栈接管这些状态后消失。另外，只存在于新会话中的过期读状态（由 `SET SESSION_STATES` 恢复）只有路由器一侧的检查（`Router::stale_read_state` 读新会话）能挡住，PoC 自己的 `build_poc_read_options` 兜底只看 PoC 会话的变量（代码注释在 `poc_ts_reads` 旁）。
16. **SR3a 的内部差异（无用户可见影响）**：(a) `PREPARE` 的内部重试（子查询读 ts、SIEVE 缺表）重新解析语句，每次重试都重新预取（Go 只有一次 `Preprocess`）；重试前 warning 已截回，所以只多出 I/O。(b) `PREPARE` 的预取在 `ErrUnsupportedPs` / 参数标记的检查之前进行（这些检查在 `GeneratePlanCacheStmtWithAST` 中、`Preprocess` 之后），属于第 1 条的同一类。(c) 计划缓存第 4 步的再编译（§2.7 第 6 条）：第一次编译中在第 4 步之前做过的事（`Compile` 层处理器的取值与换 provider、规划的副作用）照会话其他编译重试的规则恢复后重做；`Compile` 层的输入是同一份的副本，不重新求值。(d) 换 provider 后 `OnStmtStart` 记录的事件名是语句种类（Rust AST 没有 `OriginalText`，D02.2，与会话自己的 `OnStmtStart` 相同）。
17. **元数据锁打开时 `PREPARE ... AS OF` 早于 schema 变化的 ts（暂时的缺口，等 D06.3 第 2 部分：会话扩展的 InfoSchema）**：`PREPARE` 不是只读语句（`planner/optimize.go:59` 的 `IsReadOnly` 对 `PrepareStmt` 走 `parser/ast/util.go:24` 的 `default`，返回 false），它在 `GeneratePlanCacheStmtWithAST` 中的 `Preprocess` 不带 `InitTxnContextProvider`，所以 `updateStateFromStaleReadProcessor`（`planner/core/preprocess.go:1994`）不换 provider、`TxnCtx.IsStaleness` 仍为 false；其 InfoSchema 是包住 stale InfoSchema 的 `SessionExtendedInfoSchema`（`preprocess.go:2003`）。于是 `handleTableName`（`preprocess.go:1668`）调用的 `tryLockMDLAndUpdateSchemaIfNecessary`（`preprocess.go:2057`）的提前返回（`EnableMDL`、`SchemaMetaVersion() == 0`、`SnapshotInfoschema`、`TxnCtx.IsStaleness`、自动提交且只读）都不成立，它从 domain 取最新的表；表的 `Revision` 不同时做列与索引检查，再 `se.UpdateTableInfo(db, tbl)`（`preprocess.go:2184`），返回 domain 的新表，Go 用新表定义完成 `PREPARE`。tidb-rs 走同一条路径，但 `UpdateTableInfo` 未移植，在 `blocked-by:D06.3` 的桩处停下（`crates/planner/src/core/preprocess.rs` 的 `try_lock_mdl_inner`）。所以元数据锁打开（生产默认）时，`AS OF` 的 ts 处的表版本与 domain 不同的 `PREPARE`（文本与二进制协议）报 blocked 错误，Go 成功。`EXECUTE` 不受影响：`IsReadOnly` 看预处理语句（只读的 `SELECT`），`Compile` 的 `Preprocess` 换 provider 后 `TxnCtx.IsStaleness` 为 true，第 3、4 步的 `tryLockMDLAndUpdateSchemaIfNecessary` 都提前返回。SR3b 起路由器把 `AS OF` 交给新栈，用户看得到这条：二进制协议 `COM_STMT_PREPARE` 在 `--new-stack=fallback` 与 `strict` 下都报 `1235` `This version of TiDB doesn't yet support 'preparing this statement on the new stack (blocked-by:D06.3)'`（原型不接受 `AS OF`，路由器不让它去准备这条语句，`crates/poc/session/src/router/mod.rs` 的 `prepare_inner_bytes`）；文本 `PREPARE` 在 `strict` 下报 `1235` `... 'this statement on the new stack (blocked-by:D06.3)'`，在 `fallback` 下由原型回答，原型拒绝一切文本 `PREPARE`（`1235` `... 'PREPARE statements (read-only prototype)'`）。任何模式都不会产生错误的结果。写在 `docs/compatibility.md` 的“Stale reads (D05.4 part 2, temporary gaps)”表中；路由测试 `as_of_prepare_blocked_on_the_new_stack_is_a_1235_never_a_poc_read`。随 D06.3 第 2 部分消失。测试 `stale_read_prepare_as_of_an_older_schema_with_mdl_is_blocked` 固定现在的 blocked 结果；其余 stale read 会话测试在元数据锁关与开两种设置下都跑（`pin_mdl`，持 `RC_GLOBAL`），打开时 `PREPARE` 用 domain 的 schema 版本、`EXECUTE` 用较旧的版本。
18. **learner 设置下 stale read 的副本选择（SR3b，结果相同）**：(a) stale `BatchGet` 遇锁后，Go 用快照自己的副本读类型重发（`snapshot.go:610`，即 learner 读），client-rust 没有 learner 读，tidb-rs 的快照把 learner 映射为 leader 读（`to_client_replica_read`），所以这次重发读 leader；(b) stale 扫描（client-go `Scanner` 不发 stale read）在 Go 是 learner 读，tidb-rs 仍报 learner 的 1235（ruling R44 的现状；普通的表读走 coprocessor，不走扫描）。只影响读哪个副本或报 1235，不会返回不同的行。
19. **no-steal 拓扑下读 KV 的标量子查询报 1105**（现有限制，不是 SR3b 引入）：`stale_txn.test:15`、`:16` 在 `--runtime-topology no-steal` 下报 `EvalSubqueryFirstRow cannot execute a KV subquery on a current-thread tokio runtime`，不带 `AS OF` 的同一语句也一样；SR3b 之前这两条在 PoC 上报 `AS OF` 的 1235。steal（默认）下与 Go 相同。随子查询求值改为 async 时消失。

---

## 7. 决定

### 7.1 维护者已定（宪章第九条 2；负责人评审时可以推翻）

1. **同步预处理器 + async 预取**（§2.7），不把预处理器改成 async；维护者已接受（PR #1219 评审），条件是 §2.7 第 1 条的要求（在 Go 求值的位置求值；按遍历顺序、遇停即停；warning 随条目保存、取用时追加；按位置核对、缺失条目报内部错误；每次 `Preprocess` 一份）与第 4 条的差异登记和测试。理由：与现有"InfoSchema 由会话取好再交给预处理器"的做法一致，处理器的分支与错误顺序仍可 L1。
2. **拆分与顺序** SR0–SR6（§4）；client-rust 的 API 先于任何 stale 路由（SR2 在 SR3 之前）。**SR0 延期时不以普通 leader 读暂代**：那是与 TiKV 交互的差异（副本选择、safe ts 路径、`stale_read` 指标标签），SR3 等 SR0 / SR2。
3. **过期读状态下不回退 PoC**（§6 第 5 条），过期读相关的 `SET` 由新栈执行（§6 第 6 条），不改 PoC（规则 13）。
4. **govec 放在已有领域 `sessiontxn`**，不新开领域（§5.3）。
5. **第 14–17 个桩**（"没有 InfoSchema"）不是 stale read：Go 在这里从不为 nil，SR1 把它们改为内部不变量错误并从 `stubs.tsv` 删除（不登记为 `permanent`）；生产路径上走到这里是构造会话一方的缺陷（§1.3）。D05.4 在 SR6 后因此可以关闭。

### 7.2 需要确认的点

1. **stale 事务中写语句的报错（建议照 Go）**：N11 D8（负责人已定）让事务中的写语句报 1792。在 stale 事务 / `tx_read_ts` / 外部 ts 下，Go 本来就拒绝写语句，报 1105 "only support read-only statement during read-only staleness transactions"（`session.go:2240`）。建议：staleness 检查在前，使这些情况与 Go 逐字一致；其他事务仍是 1792。这只是在 Go 本来报错的地方照 Go，不改变 D8 对普通事务的决定；但因为涉及负责人已定的 D8，请负责人确认（选项：A 照 Go〔建议〕；B 一律 1792）。**状态：待负责人回复；没有回复时按默认 A 实现**——staleness 情况下报 1105，与 Go 一致。
2. （已定，见 §7.1 第 2 条）client-rust 延期时不以普通 leader 读暂代。

需要负责人决定（宪章第九条 1）：只有上面第 1 条；其余无。

---

## 8. 所用 ID 定义

- D05.4：事务上下文块（`pkg/sessiontxn`），本 spec 是它的第 2 部分；D05.2 会话变量；D05.3 会话；D06.3 InfoSchema；D06.4 表与临时表；D06.5 domain；D07.1 store / KV 快照；D07.2 coprocessor；D08.1 / D08.7 表达式与时间函数；D09.0 预处理器；D09.16 `PlanBuilder.buildSimple` 等简单语句；D12.0 执行器构建；D12.12 `SimpleExec` / `SetExecutor`；D12.13 `INFORMATION_SCHEMA` 读取；D13.1 计划缓存；D00.1 会话上下文接口；D00.3 杂项工具（`gcutil`）。
- SR0–SR6：本 spec 的七个部分（§4）。
- `VS-StaleRead`：VS2 收口时为历史读与过期读登记的命名切片；`VS-Explain-Misc`：`SHOW` / `SET` / `EXPLAIN ANALYZE` 等的命名切片。
- N11：只读节点在集群中的读 ts 规则（例外 spec）；D8 / D11 是其中的决定编号（只读事务与 1792 / `tidb_rc_read_check_ts`）。
- `RL5`：D12.13 `runtime-local-diag` 的 `DDL_JOBS` 切片。
- F1：PoC 对 DDL 等语句的 1235 围栏。
- `X`：永久不移植（写路径）；`DEF.MPP`：延后的 MPP / TiFlash。
- C5：PoC 下线的里程碑。
- `M-CTX`：会话 / 语句上下文的全局映射规则。
