# D05.4 事务上下文（tasks）

spec：[spec.md](spec.md)。状态截至 2026-11-14：第 1 部分进行中（本 PR）。

## 第 1 部分：只读路径（VS1-14 的 sessiontxn 部分）

- [x] T1 crate `tidb-sessiontxn`（rank 11）；`interface.go`、`future.go`、`internal`
- [x] T2 `isolation/base.go`：进入事务、激活、TSO 预取、读 ts、快照
- [x] T3 optimistic（autocommit、点查 MaxTS）、悲观 RR（读用 start ts）、悲观 RC（每条语句一个 ts）、serializable
- [x] T4 `staleread`：`IsStmtStaleness`、provider 骨架
- [x] T5 N11：`ReadTsSource`（§4.4）、`tidb_rc_read_check_ts` 拒绝（D11）
- [x] T6 模拟会话的场景测试；tracker govec 领域 `sessiontxn`
- [ ] T7（部分完成：会话的 `SessionCtx` / `LazyTxn` / `TxnManager` 由 VS1-14 第 1 部分实现，D05.3 spec §2；lease 准入随 VS1-17，1792 随 BEGIN 的移植）由 VS1-14 接入：会话实现 `SessionCtx` / `LazyTxn` / `TxnManager`，规划器实现 `PlanInfo` / `StmtInfo`，store 实现 `Oracle`；准入时的 lease 检查使用 `ReadTsSource`；显式只读事务的 1792（D05.3）

## 第 2 部分（`blocked-by:D05.4`，块完成前移植或改为永久豁免）

tracker 豁免理由写 "D05.4 part 2"。

- stale read（38 个函数，spec：[staleread-spec.md](staleread-spec.md)；domain 的历史 InfoSchema 已就绪，不再依赖 D06.5）：
  - [x] SR0 client-rust fork：stale read 请求（快照 Get / BatchGet 与 coprocessor 的 opt-in 选项、`DataIsNotReady` / 遇锁回退；client-rust#138，`efeeb8c0`）
  - [x] SR1 `staleread` 核心：`util.go`、`processor.go`、`provider.go` 其余函数、`AssertStmtStaleness`；会话的历史 InfoSchema；4 个"没有 InfoSchema"的桩改为内部不变量错误（桩 −12；另去掉 staleness provider 的 D06.4 空方法桩，共 −13；#1229、tracker#323）
  - [x] SR2 分两个 PR：
    - [x] SR2a store：client-rust 升级到 `2ee184df`（含 #138 与缩小 coprocessor future 的 #141）；TiKV oracle 的 `get_stale_timestamp` 与会话路径上各层 oracle 的转发；KV 快照的 Get / BatchGet 与 coprocessor 按 `is_staleness` / 遇锁回退发请求（spec §3、§4 SR2；#1251、tracker#333）
    - [x] SR2b 处理器的预取规则：`EXECUTE` 求值器的 warning、`tidb_read_staleness` 在 Go 求值的位置求值、按 AST 节点核对的逐次预取（spec §2.7，SR1 评审的第 2–4 条；#1252、tracker#333）
  - [x] SR3 自动提交的 `SELECT ... AS OF`、预处理语句的 `SnapshotTSEvaluator`、`validateStatementReadOnlyInStaleness`（桩 −3，解锁 6 条），分两个 PR：
    - [x] SR3a 处理器接线：预处理器的 `handleTableName` / `resolveExecuteStmt` / `updateStateFromStaleReadProcessor`、compile 换 provider、`PlanCacheStmt.SnapshotTSEvaluator`、三个 `Preprocess` 调用方的预取（compile、`PREPARE`、计划缓存第 4 步）、`validateStatementReadOnlyInStaleness`（桩 −3；spec §2.7 第 6 条、§4 SR3）
    - [x] SR3b 路由：`AS OF` 不再被预检查拒绝、不回退 PoC；stale 的 `Get` / `BatchGet` / coprocessor 请求不报 learner 的 1235；minstartts 核对（Go 不登记自动提交的 `AS OF`，不需要代码）；6 条语句的端到端解锁（spec §4 SR3b、§5.4 第 7 条）
  - [x] SR4 stale 事务：`START TRANSACTION READ ONLY AS OF`、`SET TRANSACTION READ ONLY AS OF` / `tx_read_ts`（桩 −2）
  - [x] SR5 `tidb_read_staleness` 与外部 ts 读（解锁 9 条）
  - [x] SR6 `tidb_snapshot` 历史读（`SnapshotInfoschema`、`gcutil.ValidateSnapshot`）
- `tidb_rc_read_check_ts` 的读检查（client-rust 支持 `RcCheckTs` 之后，N11 D11 (a)）
- `failpoint.go`、`staleread/failpoint.go`（测试钩子，已归 `X`）、`isolation/metrics`（已移交 `D14.1` 指标）
- `pkg/session/txninfo`（事务摘要与 `TxnInfo.ToDatum` 已移植于 `crates/sessionctx/src/txninfo.rs` 支撑 `information_schema.trx_summary` / `TIDB_TRX`，指标函数已移交 `D14.1`）
