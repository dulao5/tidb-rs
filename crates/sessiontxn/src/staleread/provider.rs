//! go-file: pkg/sessiontxn/staleread/provider.go
//!
//! The staleness provider: the transaction context of `START TRANSACTION READ ONLY AS OF`,
//! `tx_read_ts` / external-ts `BEGIN` (entered with `EnterNewTxnWithBeginStmt`) and of an
//! autocommit `SELECT ... AS OF` (the preprocessor replaces the provider,
//! `EnterNewTxnWithReplaceProvider`). Go keeps the session and `ctx` in the provider; the
//! session is passed to each method (N2) and `ctx` is not needed (M-GOCTX). The write-path
//! methods (`GetSnapshotWithStmtForUpdateTS`, the pessimistic hooks, `SetOptionsBeforeCommit`)
//! are inherent methods: the read-only trait does not have them.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_kv::kv::{Snapshot, Transaction};
use tidb_kv::option::{IsStalenessReadOnly, ReplicaRead, TxnScope};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_sessionctx::variable::session_state::{TransactionContext, TxnInfoSchema};

use super::processor::get_session_snapshot_info_schema;
use crate::internal::{commit_before_enter_new_txn, get_snapshot_with_ts};
use crate::sctx::{InfoSchemaRef, PlanInfo, ReadTsSource, SessionCtx, StmtInfo, TxnTsFuture};
use crate::{EnterNewTxnType, StmtErrorAction, StmtErrorHandlePoint, TxnContextProvider};

/// StalenessTxnContextProvider implements sessiontxn.TxnContextProvider
pub struct StalenessTxnContextProvider {
    is: Option<InfoSchemaRef>,
    ts: u64,
    /// `txn != nil`: `ActivateTxn` has activated the transaction.
    txn_active: bool,
}

/// NewStalenessTxnContextProvider creates a new StalenessTxnContextProvider
// go: NewStalenessTxnContextProvider L1
pub fn new_staleness_txn_context_provider(
    ts: u64,
    is: Option<InfoSchemaRef>,
) -> StalenessTxnContextProvider {
    StalenessTxnContextProvider {
        is,
        ts,
        txn_active: false,
    }
}

impl StalenessTxnContextProvider {
    /// GetStmtForUpdateTS will return an error because stale read does not support it
    // go: StalenessTxnContextProvider.GetStmtForUpdateTS L1
    pub fn get_stmt_for_update_ts(&self) -> Result<u64, Error> {
        Err(tidb_base::errors::new(
            "GetForUpdateTS not supported for stalenessTxnProvider",
        ))
    }

    /// GetSnapshotWithStmtForUpdateTS gets snapshot with for update ts
    // go: StalenessTxnContextProvider.GetSnapshotWithStmtForUpdateTS L1
    pub fn get_snapshot_with_stmt_for_update_ts(&self) -> Result<Arc<dyn Snapshot>, Error> {
        Err(tidb_base::errors::new(
            "GetSnapshotWithStmtForUpdateTS not supported for stalenessTxnProvider",
        ))
    }

    /// OnPessimisticStmtStart is the hook that should be called when starts handling a
    /// pessimistic DML or a pessimistic select-for-update statements.
    // go: StalenessTxnContextProvider.OnPessimisticStmtStart L1
    pub fn on_pessimistic_stmt_start(&mut self) -> Result<(), Error> {
        Ok(())
    }

    /// OnPessimisticStmtEnd is the hook that should be called when finishes handling a
    /// pessimistic DML or select-for-update statement.
    // go: StalenessTxnContextProvider.OnPessimisticStmtEnd L1
    pub fn on_pessimistic_stmt_end(&mut self, _is_successful: bool) -> Result<(), Error> {
        Ok(())
    }

    /// SetOptionsBeforeCommit sets the options before commit, because stale read txn is read
    /// only, no need to set options.
    // go: StalenessTxnContextProvider.SetOptionsBeforeCommit L1
    pub fn set_options_before_commit(
        &mut self,
        _txn: &mut dyn Transaction,
        _commit_ts_checker: &dyn Fn(u64) -> bool,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// activateStaleTxn first commit old transaction if needed, and then prepare and
    /// activate a transaction with the staleness snapshot ts. After that, it sets the
    /// relevant context variables.
    // go: StalenessTxnContextProvider.activateStaleTxn L2 (assertion level and row ID shard step are the write path; no temporary-table interceptor without local temporary tables, D06.4)
    async fn activate_stale_txn(&mut self, sctx: &mut dyn SessionCtx) -> Result<(), Error> {
        commit_before_enter_new_txn(sctx).await?;

        let txn_scope = GlobalTxnScope;
        sctx.prepare_ts_future(TxnTsFuture::Constant(self.ts), txn_scope)?;

        sctx.wait_prepared_txn_future().await?;

        let kv_vars = sctx.get_session_vars().state.kv_vars.clone();
        let txn = sctx.txn();
        txn.set_vars(&kv_vars);
        txn.set_option(IsStalenessReadOnly, Box::new(true));
        txn.set_option(TxnScope, Box::new(txn_scope.to_owned()));
        // internal.SetTxnAssertionLevel(txn, sessVars.AssertionLevel): write path (X).
        let is = get_session_snapshot_info_schema(sctx, self.ts);
        let is = is.await?;
        let start_ts = sctx.txn().start_ts();
        let sess_vars = sctx.get_session_vars_mut();
        let mut txn_ctx = TransactionContext::default();
        txn_ctx.info_schema = Some(TxnInfoSchema(is.clone()));
        txn_ctx.create_time = Some(std::time::SystemTime::now());
        txn_ctx.start_ts = start_ts;
        txn_ctx.is_staleness = true;
        txn_ctx.txn_scope = txn_scope.to_owned();
        sess_vars.state.txn_ctx = txn_ctx;
        // sessVars.GetRowIDShardGenerator().SetShardStep(...): write path (X).
        sess_vars.sync_live_mdl();

        // temptable.SessionSnapshotInterceptor(p.sctx, is) is nil without local temporary
        // tables (D06.4): no SnapInterceptor.

        self.is = Some(is);
        sctx.get_session_vars_mut()
            .set_system_var("tidb_snapshot", "")
    }

    // go: StalenessTxnContextProvider.enterNewStaleTxnWithReplaceProvider L1
    async fn enter_new_stale_txn_with_replace_provider(
        &mut self,
        sctx: &mut dyn SessionCtx,
    ) -> Result<(), Error> {
        if self.is.is_none() {
            let is = get_session_snapshot_info_schema(sctx, self.ts);
            self.is = Some(is.await?);
        }

        let txn_ctx = &mut sctx.get_session_vars_mut().state.txn_ctx;
        txn_ctx.txn_scope = GlobalTxnScope.to_owned();
        txn_ctx.is_staleness = true;
        txn_ctx.info_schema = self.is.clone().map(|is| TxnInfoSchema(is));
        Ok(())
    }
}

impl TxnContextProvider for StalenessTxnContextProvider {
    /// AdviseWarmup provides warmup for inner state
    // go: StalenessTxnContextProvider.AdviseWarmup L1
    fn advise_warmup(&mut self, _sctx: &mut dyn SessionCtx) -> Result<(), Error> {
        Ok(())
    }

    /// AdviseOptimizeWithPlan providers optimization according to the plan
    // go: StalenessTxnContextProvider.AdviseOptimizeWithPlan L1
    fn advise_optimize_with_plan(
        &mut self,
        _sctx: &mut dyn SessionCtx,
        _plan: Option<&dyn PlanInfo>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// GetTxnInfoSchema returns the information schema used by txn
    // go: StalenessTxnContextProvider.GetTxnInfoSchema L1
    fn get_txn_info_schema(&mut self, _sctx: &mut dyn SessionCtx) -> Option<InfoSchemaRef> {
        self.is.clone()
    }

    /// GetTxnScope returns the current txn scope
    // go: StalenessTxnContextProvider.GetTxnScope L1
    fn get_txn_scope(&self, sctx: &dyn SessionCtx) -> String {
        sctx.get_session_vars().state.txn_ctx.txn_scope.clone()
    }

    /// GetReadReplicaScope returns the read replica scope
    // go: StalenessTxnContextProvider.GetReadReplicaScope L1
    fn get_read_replica_scope(&self, _sctx: &dyn SessionCtx) -> String {
        tidb_base::config::get_txn_scope_from_config()
    }

    /// GetStmtReadTS return the read timestamp used by select statement (not for select ...
    /// for update)
    // go: StalenessTxnContextProvider.GetStmtReadTS L1
    fn get_stmt_read_ts<'a>(
        &'a mut self,
        _sctx: &'a mut dyn SessionCtx,
    ) -> BoxFuture<'a, Result<u64, Error>> {
        let ts = self.ts;
        async move { Ok(ts) }.boxed()
    }

    /// GetSnapshotWithStmtReadTS gets snapshot with read ts and set the transaction related
    /// options before return
    // go: StalenessTxnContextProvider.GetSnapshotWithStmtReadTS L2 (no temporary-table interceptor without local temporary tables, D06.4)
    fn get_snapshot_with_stmt_read_ts<'a>(
        &'a mut self,
        sctx: &'a mut dyn SessionCtx,
    ) -> BoxFuture<'a, Result<Arc<dyn Snapshot>, Error>> {
        async move {
            let txn = sctx.txn();
            if txn.valid() {
                return Ok(txn.get_snapshot());
            }

            // temptable.SessionSnapshotInterceptor(p.sctx, p.is) is nil (D06.4).
            let snapshot = get_snapshot_with_ts(sctx, self.ts, None);

            let replica_read_type = sctx.get_session_vars().get_replica_read();
            if replica_read_type.is_follower_read() {
                snapshot.set_option(ReplicaRead, Box::new(replica_read_type));
            }
            snapshot.set_option(IsStalenessReadOnly, Box::new(true));

            Ok(snapshot)
        }
        .boxed()
    }

    /// OnInitialize is the hook that should be called when enter a new txn with this provider
    // go: StalenessTxnContextProvider.OnInitialize L1 [M-GOCTX]
    fn on_initialize<'a>(
        &'a mut self,
        sctx: &'a mut dyn SessionCtx,
        tp: EnterNewTxnType,
    ) -> BoxFuture<'a, Result<(), Error>> {
        async move {
            match tp {
                EnterNewTxnType::EnterNewTxnDefault | EnterNewTxnType::EnterNewTxnWithBeginStmt => {
                    self.activate_stale_txn(sctx).await
                }
                EnterNewTxnType::EnterNewTxnWithReplaceProvider => {
                    self.enter_new_stale_txn_with_replace_provider(sctx).await
                }
                _ => Err(tidb_base::errors::errorf(
                    "Unsupported type: %v",
                    &[tidb_base::gofmt::Arg::from(tp as i64)],
                )),
            }
        }
        .boxed()
    }

    /// OnStmtStart is the hook that should be called when a new statement starte
    // go: StalenessTxnContextProvider.OnStmtStart L1 [M-GOCTX]
    fn on_stmt_start(
        &mut self,
        _sctx: &mut dyn SessionCtx,
        _node: Option<&dyn StmtInfo>,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// OnStmtErrorForNextAction is the hook that should be called when a new statement get an error
    // go: StalenessTxnContextProvider.OnStmtErrorForNextAction L1
    fn on_stmt_error_for_next_action(
        &mut self,
        _sctx: &mut dyn SessionCtx,
        _point: StmtErrorHandlePoint,
        _err: Error,
    ) -> (StmtErrorAction, Result<(), Error>) {
        crate::no_idea()
    }

    /// OnStmtRetry is the hook that should be called when a statement retry
    // go: StalenessTxnContextProvider.OnStmtRetry L1 [M-GOCTX]
    fn on_stmt_retry(&mut self, _sctx: &mut dyn SessionCtx) -> Result<(), Error> {
        Ok(())
    }

    /// OnStmtCommit is the hook that should be called when a statement is executed successfully.
    // go: StalenessTxnContextProvider.OnStmtCommit L1
    fn on_stmt_commit(&mut self, _sctx: &mut dyn SessionCtx) -> Result<(), Error> {
        Ok(())
    }

    /// OnStmtRollback is the hook that should be called when a statement fails to execute.
    // go: StalenessTxnContextProvider.OnStmtRollback L1
    fn on_stmt_rollback(
        &mut self,
        _sctx: &mut dyn SessionCtx,
        _is_for_pessimistic_retry: bool,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// OnLocalTemporaryTableCreated will not be called for StalenessTxnContextProvider
    // go: StalenessTxnContextProvider.OnLocalTemporaryTableCreated L1
    fn on_local_temporary_table_created(
        &mut self,
        _sctx: &mut dyn SessionCtx,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// ActivateTxn activates the transaction.
    // go: StalenessTxnContextProvider.ActivateTxn L2 (the session's transaction is not returned: callers read it from the session)
    fn activate_txn<'a>(
        &'a mut self,
        sctx: &'a mut dyn SessionCtx,
    ) -> BoxFuture<'a, Result<(), Error>> {
        async move {
            if self.txn_active {
                return Ok(());
            }

            self.activate_stale_txn(sctx).await?;

            // p.txn = sctx.Txn(false)
            self.txn_active = true;

            Ok(())
        }
        .boxed()
    }

    // glue: N11 §4.4 ReadTsSource
    fn read_ts_source(&self, _sctx: &dyn SessionCtx) -> ReadTsSource {
        ReadTsSource::Stale(self.ts)
    }

    // glue: N11 §4.4 (a stale read takes no TSO)
    fn stmt_tso_requests(&self) -> u32 {
        0
    }
}
