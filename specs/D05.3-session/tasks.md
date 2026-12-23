# D05.3 会话执行主流程（tasks）

本块按 VS1 的工作项与收口切片分部分移植，见 [spec](spec.md) 与 [closeout-spec](closeout-spec.md)：

- [x] VS1-14 第 1 部分（#235）：`ExecuteStmt` / `runStmt` / `finishStmt`、`LazyTxn` 只读部分、txnManager、回退检查点（VS1 plan §4.6）、KILL 到 coprocessor、中途丢弃的结果集
- [x] VS1-14b 第 2 部分（#247）：`PrepareStmt` / `ExecutePreparedStmt` / `DropPreparedStmt` / `resolvePreparedStmt` / `GetSessionPlanCache`，预处理语句四种组合（VS1 plan §4.7）
- [x] VS1-14m（#253）、VS1-20（#303）、VS2-09（#698）、TRY-DETACH（#1332）：只读 MDL、全局系统变量加载、显式只读事务与 `TxnInfo`/`checkTxnAborted`、服务端游标 `GetCursorTracker`/`TryDetach`
- [ ] Slice C1（收口 1，见 [closeout-spec](closeout-spec.md) §5）：`Session::parse_bytes`/`parse_sql`（首次解析前加载全局 `sql_mode`、`parse_duration` 指标、`rollback_on_error`）、`Session::last_insert_id`、`crates/session/src/metrics.rs` 消除 `D14.1` 桩、只读会话方法与 `EncodeSessionStates` 归位对齐（21 函数）、清理 `as_sctx`/`OptPropAdvisoryLock`/`validateStatementInTxn` 桩
- [ ] Slice C2（收口 2，见 [closeout-spec](closeout-spec.md) §5）：4 个 `Auth*` 方法从 `driver_tidb.rs` 下沉至 `Session`，同步 `tidb-rs-tracker` 重划 181 个非只读/Go 专用函数（1 `DEF.MPP` + 180 `X`）、清理 `govec` 过时 `D05.3` 豁免引用并结案 `D05.3`（`144/144`）

下面是从其他块移交来的条目。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D00.1）`pkg/expression/sessionexpr/sessionctx.go` 全部 57 个函数（53 个移植、4 个桩：`currentUserProp`（D04.1）与 `sequenceOperator` 的 3 个方法（D06.4）；见 spec §8）：会话背后的 ExprContext / EvalContext（SessionVars、StmtCtx、InfoSchema、sequence、SQL executor），按 N2 随会话构建：`NewEvalContext`、`NewExprContext`、`EvalContext.AllParamValues`、`EvalContext.AppendNote`、`EvalContext.AppendWarning`、`EvalContext.CopyWarnings`、`EvalContext.CtxID`、`EvalContext.CurrentDB`、`EvalContext.CurrentTime`、`EvalContext.ErrCtx`、`EvalContext.GetDefaultWeekFormatMode`、`EvalContext.GetDivPrecisionIncrement`、`EvalContext.GetMaxAllowedPacket`、`EvalContext.GetOptionalPropProvider`、`EvalContext.GetOptionalPropSet`、`EvalContext.GetParamValue`、`EvalContext.GetTiDBRedactLog`、`EvalContext.GetUserVarsReader`、`EvalContext.GetWarnHandler`、`EvalContext.IntoStatic`、`EvalContext.Location`、`EvalContext.RequestDynamicVerification`、`EvalContext.RequestVerification`、`EvalContext.SQLMode`、`EvalContext.Sctx`、`EvalContext.TruncateWarnings`、`EvalContext.TypeCtx`、`EvalContext.WarningCount`、`EvalContext.setOptionalProp`、`ExprContext.AllocPlanColumnID`、`ExprContext.ConnectionID`、`ExprContext.GetBlockEncryptionMode`、`ExprContext.GetCharsetInfo`、`ExprContext.GetDefaultCollationForUTF8MB4`、`ExprContext.GetEvalCtx`、`ExprContext.GetGroupConcatMaxLen`、`ExprContext.GetLastPlanColumnID`、`ExprContext.GetNoopFuncsMode`、`ExprContext.GetPlanCacheTracker`、`ExprContext.GetStaticConvertibleEvalContext`、`ExprContext.GetSysdateIsNow`、`ExprContext.GetWindowingUseHighPrecision`、`ExprContext.IntoStatic`、`ExprContext.IsConstantPropagateCheck`、`ExprContext.IsInNullRejectCheck`、`ExprContext.IsReadonlyUserVar`、`ExprContext.IsUseCache`、`ExprContext.Rng`、`ExprContext.SetSkipPlanCache`、`currentUserProp`、`getStmtTimestamp`、`infoSchemaProp`、`sequenceOperator.GetSequenceID`、`sequenceOperator.GetSequenceNextVal`、`sequenceOperator.SetSequenceVal`、`sequenceOperatorProp`、`sqlExecutorProp`
- [x] P1-2 （D00.1）`pkg/expression/expropt/sessionvars.go`：`NewSessionVarsProvider`、`SessionVarsPropProvider.Desc`、`SessionVarsPropReader.GetSessionVars`、`SessionVarsPropReader.RequiredOptionalEvalProps`（已于 `PREPARE1` 落地在 `crates/sessionctx/src/expropt/sessionvars.rs`）
- [x] P1-3 （D00.1）`pkg/planner/util/debugtrace/base.go` 的 `GetOrInitDebugTraceRoot`、`EnterContextCommon`、`LeaveContextCommon`、`RecordAnyValuesWithNames`（已在 `crates/sessionctx/src/debugtrace.rs` 标 `// go:` 落地）
- [x] P1-4 （D05.2）`pkg/session/cursor/tracker.go`（服务端游标，COM_STMT_FETCH）：`NewTracker`、`cursorHandle.Close`、`cursorHandle.GetState`、`cursorHandle.ID`、`cursorTracker.GetCursor`、`cursorTracker.NewCursor`、`cursorTracker.RangeCursor`、`cursorTracker.remove`（已于 `TRY-DETACH` `#1332` 落地在 `crates/sessionctx/src/cursor.rs`）
