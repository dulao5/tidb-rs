//! go-file: pkg/session/txn.go
//!
//! `LazyTxn`: the session's transaction, lazy until a statement needs its start ts (VS1-14,
//! the read-only part; spec `specs/D05.3-session/spec.md` §2.2).
//!
//! tidb-rs is a read-only node (N11 D8): the statement buffer (`stagingHandle`, the mem
//! buffer), locking and fair locking are the write path and not ported (spec §1.3). A
//! transaction here never has a mutation, so `cleanup` has nothing to clean.

use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::time::Instant;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_kv::copr::Variables;
use tidb_kv::kv::{OptionValue, Snapshot, Storage, Transaction, TxnOption};
use tidb_runtime::cancel::KillCancel;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::session_state::KVVars;
use tidb_sessiontxn::sctx::{LazyTxn as SctxLazyTxn, TxnTsFuture};

/// `txninfo.TxnRunningState`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TxnRunningState {
    /// TxnIdle means the transaction is idle, i.e. waiting for the user's next statement
    #[default]
    TxnIdle,
    /// TxnRunning means the transaction is running, i.e. executing a statement
    TxnRunning,
    /// TxnLockAcquiring means the transaction is trying to acquire a lock
    TxnLockAcquiring,
    /// TxnCommitting means`the transaction is (at least trying to) committing
    TxnCommitting,
    /// TxnRollingBack means the transaction is rolling back
    TxnRollingBack,
}

impl TxnRunningState {
    /// Numeric `txninfo.TxnRunningState` code matching Go `iota`.
    // glue: enum -> Go iota integer code
    pub fn to_code(self) -> i32 {
        match self {
            Self::TxnIdle => tidb_sessionctx::txninfo::TxnIdle,
            Self::TxnRunning => tidb_sessionctx::txninfo::TxnRunning,
            Self::TxnLockAcquiring => tidb_sessionctx::txninfo::TxnLockAcquiring,
            Self::TxnCommitting => tidb_sessionctx::txninfo::TxnCommitting,
            Self::TxnRollingBack => tidb_sessionctx::txninfo::TxnRollingBack,
        }
    }

    /// Display name matching `txninfo.TxnRunningStateStrs`.
    // glue: enum -> Go TxnRunningStateStrs[state]
    pub fn as_str(self) -> &'static str {
        tidb_sessionctx::txninfo::TxnRunningStateStrs[self.to_code() as usize]
    }
}

/// `txninfo.ProcessInfo` subset attached by [`crate::session::Session::txn_info`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TxnProcessInfo {
    pub connection_id: u64,
    pub username: String,
    pub current_db: String,
    pub related_table_ids: std::collections::HashSet<i64>,
}

/// The fields of `txninfo.TxnInfo` that `LazyTxn` maintains, plus optional `ProcessInfo`
/// attached by [`crate::session::Session::txn_info`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TxnInfo {
    pub start_ts: u64,
    /// Digest of SQL currently running
    pub current_sql_digest: String,
    /// Digests of all SQLs executed in the transaction.
    pub all_sql_digests: Vec<String>,
    /// Current execution state of the transaction.
    pub state: TxnRunningState,
    /// When last time `State` changes, for metrics
    pub last_state_change_time: Option<Instant>,
    /// Last trying to block start time. Invalid if State is not TxnLockAcquiring.
    pub block_start_time: Option<Instant>,
    /// How many entries are in MemDB
    pub entries_count: u64,
    /// Snapshot of process & MDL table info populated by `Session::txn_info`.
    pub process_info: Option<TxnProcessInfo>,
}

/// `txnFuture`: a start ts being fetched, and what to begin the transaction with.
pub struct TxnFuture {
    future: TxnTsFuture,
    store: Arc<dyn Storage>,
    txn_scope: String,
    /// Pipelined DML is the write path: always false.
    pipelined: bool,
}

impl TxnFuture {
    /// A future for `PrepareTSFuture`.
    // glue: Go struct literal &txnFuture{...}
    pub fn new(
        future: TxnTsFuture,
        store: Arc<dyn Storage>,
        txn_scope: String,
        pipelined: bool,
    ) -> TxnFuture {
        TxnFuture {
            future,
            store,
            txn_scope,
            pipelined,
        }
    }

    /// The transaction is begun at the waited ts. Go logs a TSO error and begins without a
    /// start ts (the store then fetches one; `unistore` returns the error).
    // go: txnFuture.wait L2 (no pipelined MemDB: write path)
    async fn wait(self) -> Result<Box<dyn Transaction>, Error> {
        let mut options = vec![TxnOption::TxnScope(self.txn_scope)];
        let start_ts = match self.future {
            TxnTsFuture::Constant(ts) => Ok(ts),
            TxnTsFuture::Oracle(f) => f.await,
        };
        match start_ts {
            Ok(ts) => options.push(TxnOption::StartTS(ts)),
            Err(err) => {
                if tidb_base::config::get_global_config().store == "unistore" {
                    return Err(err);
                }
                tidb_base::log_warn!("wait tso failed", "error" => &err);
            }
        }
        // tf.pipelined: tikv.WithPipelinedMemDB() (write path, never set).
        let _ = self.pipelined;
        self.store.begin(&options).await
    }

    /// The TSO request still in flight (VS1 plan §4.6 item 2: the router may hand it over
    /// to the PoC).
    // glue: VS1 plan §4.6 item 2
    pub fn into_ts_future(self) -> TxnTsFuture {
        self.future
    }
}

/// LazyTxn wraps kv.Transaction to provide a new kv.Transaction.
/// 1. It holds all statement related modification in the buffer before flush to the txn,
///    so if execute statement meets error, the txn won't be made dirty.
/// 2. It's a lazy transaction, that means it's a txnFuture before StartTS() is really need.
#[derive(Default)]
pub struct LazyTxn {
    // States of a LazyTxn should be one of the followings:
    // Invalid: kv.Transaction == nil && txnFuture == nil
    // Pending: kv.Transaction == nil && txnFuture != nil
    // Valid:	kv.Transaction != nil && txnFuture == nil
    transaction: Option<Box<dyn Transaction>>,
    txn_future: Option<TxnFuture>,

    /// `kv.Transaction.SetVars`: session KV variables (`back_off_weight`), kept here while the
    /// transaction is pending/invalid and forwarded once active.
    kv_vars: Option<KVVars>,

    /// Session kill signal shared with the transaction's KV RPCs.
    killed: Option<Arc<AtomicU32>>,
    /// Session wakeup notifier paired with [`Self::killed`].
    kill_cancel: Option<KillCancel>,

    /// TxnInfo is added for the lock view feature, the data is frequent modified but
    /// rarely read (just in query select * from information_schema.tidb_trx).
    /// The data in this session would be query by other sessions, so Mutex is necessary.
    /// Since read is rare, the reader can copy-on-read to get a data snapshot.
    mu: Arc<Mutex<TxnInfo>>,
}

/// `""`, what `GetOption(kv.TxnScope)` returns without a transaction.
static EMPTY_TXN_SCOPE: String = String::new();

impl LazyTxn {
    /// Creates an invalid transaction bound to the session's kill handle and cancel notifier.
    // glue: N3 cancellation wiring on LazyTxn
    pub fn with_kill(killed: Arc<AtomicU32>, kill_cancel: KillCancel) -> LazyTxn {
        LazyTxn {
            killed: Some(killed),
            kill_cancel: Some(kill_cancel),
            ..LazyTxn::default()
        }
    }

    // glue: translates session KVVars into tidb_kv::copr::Variables carrying kill handles
    fn to_kv_variables(&self, vars: &KVVars) -> Variables {
        Variables {
            backoff_weight: i64::from(vars.back_off_weight),
            killed: self.killed.clone(),
            kill_cancel: self.kill_cancel.clone(),
            exec_details: None,
            ru_details: None,
        }
    }

    /// Variables attached to the active transaction, if any.
    // glue: interface method kv.Transaction.GetVars (LazyTxn)
    pub fn get_vars(&self) -> Option<Variables> {
        self.transaction.as_ref().and_then(|t| t.get_vars())
    }

    // go: LazyTxn.init L1
    pub fn init(&mut self) {
        *self.mu.lock() = TxnInfo::default();
    }

    /// call this under lock!
    // go: LazyTxn.updateState L1
    fn update_state(info: &mut TxnInfo, state: TxnRunningState) {
        if info.state != state {
            let last_state = info.state;
            let now = Instant::now();
            if let Some(last_change) = info.last_state_change_time {
                let has_lock = info.block_start_time.is_some();
                let dur = now.saturating_duration_since(last_change).as_secs_f64();
                tidb_sessionctx::txninfo::txn_duration_histogram(last_state as i32, has_lock)
                    .observe(dur);
            }
            info.state = state;
            info.last_state_change_time = Some(now);
            tidb_sessionctx::txninfo::txn_status_entering_counter(state as i32).inc();
        }
    }

    /// resetTxnInfo resets the transaction info.
    /// Note: call it under lock!
    // go: LazyTxn.resetTxnInfo L1
    fn reset_txn_info(
        info: &mut TxnInfo,
        start_ts: u64,
        state: TxnRunningState,
        entries_count: u64,
        current_sql_digest: String,
        all_sql_digests: Vec<String>,
    ) {
        let now = Instant::now();
        if let Some(last_change) = info.last_state_change_time {
            let last_state = info.state;
            let has_lock = info.block_start_time.is_some();
            let dur = now.saturating_duration_since(last_change).as_secs_f64();
            tidb_sessionctx::txninfo::txn_duration_histogram(last_state as i32, has_lock)
                .observe(dur);
        }
        if info.start_ts != 0 {
            tidb_sessionctx::txninfo::RECORDER.on_trx_end(info.start_ts, &info.all_sql_digests);
        }
        tidb_sessionctx::txninfo::txn_status_entering_counter(state as i32).inc();
        *info = TxnInfo {
            start_ts,
            state,
            last_state_change_time: Some(now),
            entries_count,
            current_sql_digest,
            all_sql_digests,
            block_start_time: None,
            process_info: None,
        };
    }

    /// Size implements the MemBuffer interface.
    // go: LazyTxn.Size L1
    pub fn size(&self) -> isize {
        match &self.transaction {
            None => 0,
            Some(t) => t.size(),
        }
    }

    /// Valid implements the kv.Transaction interface.
    // go: LazyTxn.Valid L1
    pub fn valid(&self) -> bool {
        self.transaction.as_ref().is_some_and(|t| t.valid())
    }

    /// `pending`.
    // go: LazyTxn.pending L1
    pub fn pending(&self) -> bool {
        self.transaction.is_none() && self.txn_future.is_some()
    }

    /// `validOrPending`.
    // go: LazyTxn.validOrPending L1
    pub fn valid_or_pending(&self) -> bool {
        self.txn_future.is_some() || self.valid()
    }

    // go: LazyTxn.String L2 (no fair locking: write path)
    pub fn string(&self) -> String {
        if let Some(t) = &self.transaction {
            return t.string();
        }
        if self.txn_future.is_some() {
            // " (pending fair locking)": fair locking is the write path.
            return "txnFuture".to_owned();
        }
        "invalid transaction".to_owned()
    }

    // go: LazyTxn.GoString L1
    pub fn go_string(&self) -> String {
        if self.pending() {
            "Txn{state=pending}".to_owned()
        } else if let Some(t) = &self.transaction {
            format!("Txn{{state=valid, txnStartTS={}}}", t.start_ts())
        } else {
            "Txn{state=invalid}".to_owned()
        }
    }

    /// GetOption implements the GetOption
    // go: LazyTxn.GetOption L1
    pub fn get_option(&self, opt: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        match &self.transaction {
            None => {
                if opt == tidb_kv::option::TxnScope {
                    return Some(&EMPTY_TXN_SCOPE);
                }
                None
            }
            Some(t) => t.get_option(opt),
        }
    }

    /// Updates `kv.ResourceGroupName` on a currently valid active transaction
    /// (`kv.SetTxnResourceGroup`, called for `/*+ RESOURCE_GROUP(...) */` hint).
    // glue: Go kv.SetTxnResourceGroup helper on LazyTxn
    pub fn set_resource_group_name(&mut self, name: &str) {
        if let Some(t) = self.transaction.as_mut() {
            t.set_option(
                tidb_kv::option::ResourceGroupName,
                Box::new(name.to_owned()),
            );
        }
    }

    // go: LazyTxn.changeToPending L1
    pub fn change_to_pending(&mut self, future: TxnFuture) {
        self.transaction = None;
        self.txn_future = Some(future);
    }

    /// The pending future waits for its ts and becomes a transaction.
    ///
    /// The statement buffer (`initStmtBuf`) and fair locking are the write path; the size
    /// limits (`kv.SizeLimits`) only bound writes.
    // go: LazyTxn.changePendingToValid L2 (no staging buffer or fair locking: write path)
    async fn change_pending_to_valid(&mut self, resource_group_name: String) -> Result<(), Error> {
        let Some(future) = self.txn_future.take() else {
            return Err(tidb_base::errors::new("transaction future is not set"));
        };

        let t = match future.wait().await {
            Ok(t) => t,
            Err(err) => {
                self.transaction = None;
                return Err(err);
            }
        };
        let start_ts = t.start_ts();
        let len = t.len();
        self.transaction = Some(t);

        // The txnInfo may already recorded the first statement (usually "begin") when it's
        // pending, so keep them.
        let mut info = self.mu.lock();
        let current = std::mem::take(&mut info.current_sql_digest);
        let all = std::mem::take(&mut info.all_sql_digests);
        Self::reset_txn_info(
            &mut info,
            start_ts,
            TxnRunningState::TxnIdle,
            len as u64,
            current,
            all,
        );
        drop(info);

        // set resource group name for kv request such as lock pessimistic keys.
        let kv_vars = self.kv_vars.clone().unwrap_or_default();
        let kv_variables = self.to_kv_variables(&kv_vars);
        if let Some(t) = self.transaction.as_mut() {
            t.set_option(
                tidb_kv::option::ResourceGroupName,
                Box::new(resource_group_name),
            );
            t.set_vars(kv_variables);
        }
        // TxnEntrySizeLimit -> kv.SizeLimits: limits of writes (write path).
        Ok(())
    }

    // go: LazyTxn.changeToInvalid L2 (no staging buffer: write path)
    pub fn change_to_invalid(&mut self) {
        self.transaction = None;
        self.txn_future = None;
        self.kv_vars = None;

        let (last_state, last_change, has_lock) = {
            let mut info = self.mu.lock();
            let last_state = info.state;
            let last_change = info.last_state_change_time;
            let has_lock = info.block_start_time.is_some();
            if info.start_ts != 0 {
                tidb_sessionctx::txninfo::RECORDER.on_trx_end(info.start_ts, &info.all_sql_digests);
            }
            *info = TxnInfo::default();
            (last_state, last_change, has_lock)
        };
        if let Some(last_change) = last_change {
            let dur = Instant::now()
                .saturating_duration_since(last_change)
                .as_secs_f64();
            tidb_sessionctx::txninfo::txn_duration_histogram(last_state as i32, has_lock)
                .observe(dur);
        }
    }

    // go: LazyTxn.onStmtStart L1
    pub fn on_stmt_start(&self, current_sql_digest: &str) {
        if current_sql_digest.is_empty() {
            return;
        }

        let mut info = self.mu.lock();
        Self::update_state(&mut info, TxnRunningState::TxnRunning);
        info.current_sql_digest = current_sql_digest.to_owned();
        // Keeps at most 50 history sqls to avoid consuming too much memory.
        const MAX_TRANSACTION_STMT_HISTORY: usize = 50;
        if info.all_sql_digests.len() < MAX_TRANSACTION_STMT_HISTORY {
            info.all_sql_digests.push(current_sql_digest.to_owned());
        }
    }

    // go: LazyTxn.onStmtEnd L1
    pub fn on_stmt_end(&self) {
        let mut info = self.mu.lock();
        info.current_sql_digest = String::new();
        Self::update_state(&mut info, TxnRunningState::TxnIdle);
    }

    /// Commit overrides the Transaction interface.
    // go: LazyTxn.Commit L2 (no failpoints)
    pub async fn commit(&mut self) -> Result<(), Error> {
        Self::update_state(&mut self.mu.lock(), TxnRunningState::TxnCommitting);
        let ctx = tidb_kv::Context::background();
        let r = match self.transaction.as_mut() {
            Some(t) => t.commit(&ctx).await,
            None => Err(tidb_kv::error::ErrInvalidTxn.clone()),
        };
        self.reset();
        r
    }

    /// Rollback overrides the Transaction interface.
    // go: LazyTxn.Rollback L2 (no memory footprint hook: write path)
    pub fn rollback(&mut self) -> Result<(), Error> {
        Self::update_state(&mut self.mu.lock(), TxnRunningState::TxnRollingBack);
        let r = match self.transaction.as_mut() {
            Some(t) => t.rollback(),
            None => Err(tidb_kv::error::ErrInvalidTxn.clone()),
        };
        self.reset();
        r
    }

    // go: LazyTxn.reset L1
    fn reset(&mut self) {
        self.cleanup();
        self.change_to_invalid();
    }

    /// `cleanupStmtBuf` + `initStmtBuf`: a read-only transaction has no statement buffer.
    // go: LazyTxn.cleanup L2 (no statement buffer: write path)
    pub fn cleanup(&mut self) {}

    /// Wait converts pending txn to valid
    // go: LazyTxn.Wait L2 (lazyUniquenessCheckEnabled is the write path)
    pub async fn wait(&mut self, vars: &mut SessionVars) -> Result<(), Error> {
        if !self.valid_or_pending() {
            return Err(tidb_kv::error::ErrInvalidTxn.clone());
        }
        if self.pending() {
            let begin = Instant::now();
            let rg = vars.stmt_ctx().resource_group_name.clone();
            let r = self.change_pending_to_valid(rg).await;
            vars.duration_wait_ts = begin.elapsed().as_nanos() as i64;
            if let Err(err) = r {
                tidb_base::log_warn!("active transaction fail", "error" => &err);
                self.cleanup();
                vars.state.txn_ctx.start_ts = 0;
                vars.sync_live_mdl();
                return Err(err);
            }
        }
        Ok(())
    }

    /// The pending TSO request, if the transaction is pending (VS1 plan §4.6 item 2); the
    /// transaction becomes invalid.
    // glue: VS1 plan §4.6 item 2
    pub fn take_pending_future(&mut self) -> Option<TxnFuture> {
        if !self.pending() {
            return None;
        }
        let f = self.txn_future.take();
        self.change_to_invalid();
        f
    }

    /// The transaction info (`mu.TxnInfo`), copied.
    // glue: accessor of LazyTxn.mu.TxnInfo
    pub fn txn_info(&self) -> TxnInfo {
        self.mu.lock().clone()
    }

    /// Shared handle to `LazyTxn`'s `TxnInfo` mutex for copy-on-read `TIDB_TRX` inspection.
    // glue: copy-on-read handle for ServerSessionManager::ShowTxnList
    pub fn txn_info_handle(&self) -> Arc<Mutex<TxnInfo>> {
        Arc::clone(&self.mu)
    }

    /// `IsReadOnly()` of the transaction.
    // glue: kv.Transaction.IsReadOnly through the embedded transaction
    pub fn is_read_only(&self) -> bool {
        self.transaction.as_ref().is_none_or(|t| t.is_read_only())
    }

    /// `IsPessimistic()` of the transaction.
    // glue: kv.Transaction.IsPessimistic through the embedded transaction
    pub fn is_pessimistic(&self) -> bool {
        self.transaction
            .as_ref()
            .is_some_and(|t| t.is_pessimistic())
    }
}

impl SctxLazyTxn for LazyTxn {
    // glue: interface method kv.Transaction.Valid (LazyTxn)
    fn valid(&self) -> bool {
        LazyTxn::valid(self)
    }
    /// Go calls `StartTS` on the embedded transaction (a nil transaction panics); sessiontxn
    /// only asks a valid one. 0 otherwise.
    // glue: interface method kv.Transaction.StartTS (LazyTxn)
    fn start_ts(&self) -> u64 {
        self.transaction.as_ref().map_or(0, |t| t.start_ts())
    }
    // glue: interface method kv.Transaction.GetSnapshot (LazyTxn)
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        self.transaction
            .as_ref()
            .expect("GetSnapshot of a valid transaction")
            .get_snapshot()
    }
    // glue: interface method kv.Transaction.SetOption (LazyTxn)
    fn set_option(&mut self, opt: isize, val: OptionValue) {
        if let Some(t) = self.transaction.as_mut() {
            t.set_option(opt, val);
        }
    }
    // glue: interface method kv.Transaction.SetVars (LazyTxn)
    fn set_vars(&mut self, vars: &KVVars) {
        self.kv_vars = Some(vars.clone());
        let kv_variables = self.to_kv_variables(vars);
        if let Some(t) = self.transaction.as_mut() {
            t.set_vars(kv_variables);
        }
    }
    /// Pipelined DML is the write path.
    // glue: interface method kv.Transaction.IsPipelined (LazyTxn)
    fn is_pipelined(&self) -> bool {
        false
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::collections::HashMap;
    use std::sync::Arc;

    use parking_lot::Mutex;
    use tidb_kv::Context;
    use tidb_kv::Key;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, EmptyIterator, GetOption, Getter,
        Iterator as KvIterator, KvFuture, OptionValue, Retriever, Snapshot, Storage, Transaction,
        TxnOption, ValueEntry,
    };
    use tidb_kv::version::{Version, new_version};

    use super::*;

    struct RecordingTxn {
        ts: u64,
        valid: bool,
        vars: Arc<Mutex<Vec<Variables>>>,
    }

    impl Getter for RecordingTxn {
        fn get<'a>(
            &'a self,
            _: &'a Context,
            _: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }

    impl BatchGetter for RecordingTxn {
        fn batch_get<'a>(
            &'a self,
            _: &'a Context,
            _: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            Box::pin(async { Ok(HashMap::new()) })
        }
    }

    impl Retriever for RecordingTxn {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            Box::pin(async { Ok(Box::new(EmptyIterator) as Box<dyn KvIterator + 'a>) })
        }

        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            Box::pin(async { Ok(Box::new(EmptyIterator) as Box<dyn KvIterator + 'a>) })
        }
    }

    impl Transaction for RecordingTxn {
        fn size(&self) -> isize {
            0
        }
        fn len(&self) -> isize {
            0
        }
        fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
            self.valid = false;
            Box::pin(async { Ok(()) })
        }
        fn rollback(&mut self) -> Result<(), Error> {
            self.valid = false;
            Ok(())
        }
        fn string(&self) -> String {
            format!("txn {}", self.ts)
        }
        fn set_option(&mut self, _: isize, _: OptionValue) {}
        fn get_option(&self, _: isize) -> Option<&(dyn Any + Send + Sync)> {
            None
        }
        fn is_read_only(&self) -> bool {
            true
        }
        fn start_ts(&self) -> u64 {
            self.ts
        }
        fn valid(&self) -> bool {
            self.valid
        }
        fn get_snapshot(&self) -> Arc<dyn Snapshot> {
            unreachable!("not used in LazyTxn::set_vars test")
        }
        fn set_vars(&mut self, vars: Variables) {
            self.vars.lock().push(vars);
        }
        fn get_vars(&self) -> Option<Variables> {
            self.vars.lock().last().cloned()
        }
        fn is_pessimistic(&self) -> bool {
            false
        }
    }

    struct RecordingStorage {
        recorded: Arc<Mutex<Vec<Variables>>>,
    }

    impl Storage for RecordingStorage {
        fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            let ts = opts
                .iter()
                .find_map(|o| match o {
                    TxnOption::StartTS(ts) => Some(*ts),
                    TxnOption::TxnScope(_) => None,
                })
                .unwrap_or(1);
            let txn = RecordingTxn {
                ts,
                valid: true,
                vars: Arc::clone(&self.recorded),
            };
            Box::pin(async move { Ok(Box::new(txn) as Box<dyn Transaction>) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unreachable!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unreachable!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            String::new()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(new_version(100)) })
        }
        fn name(&self) -> String {
            "recording".to_owned()
        }
        fn describe(&self) -> String {
            String::new()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    #[test]
    fn lazy_txn_forwards_kv_vars_and_kill_handles_across_activation() {
        struct Defaults;
        impl tidb_sessionctx::variable::session::GlobalVarAccessor for Defaults {
            fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
                Ok(tidb_sessionctx::variable::get_sys_var(name)
                    .map(|v| v.value.clone())
                    .unwrap_or_default())
            }
            fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
                Ok(())
            }
            fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
                Ok(String::new())
            }
            fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
                Ok(())
            }
        }
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<dyn Storage> = Arc::new(RecordingStorage {
            recorded: Arc::clone(&recorded),
        });
        let killer = tidb_memory::sqlkiller::SqlKiller::new();
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());

        let mut lazy = LazyTxn::with_kill(killer.signal_handle(), kill_cancel.clone());
        let mut s_vars = SessionVars::new(Box::new(Defaults));

        // 1. SetVars while pending caches KVVars and pushes it once Wait() activates the txn.
        lazy.change_to_pending(TxnFuture::new(
            TxnTsFuture::Constant(42),
            Arc::clone(&store),
            "global".to_owned(),
            false,
        ));
        SctxLazyTxn::set_vars(
            &mut lazy,
            &KVVars {
                backoff_lock_fast: 10,
                back_off_weight: 5,
            },
        );
        futures::executor::block_on(lazy.wait(&mut s_vars)).unwrap();
        let active_vars = lazy.get_vars().expect("active txn carries Variables");
        assert_eq!(active_vars.backoff_weight, 5);
        assert!(active_vars.killed.is_some());
        assert!(active_vars.kill_cancel.is_some());

        // 2. Subsequent SetVars while active forwards immediately to the underlying Transaction.
        SctxLazyTxn::set_vars(
            &mut lazy,
            &KVVars {
                backoff_lock_fast: 10,
                back_off_weight: 7,
            },
        );
        assert_eq!(lazy.get_vars().unwrap().backoff_weight, 7);

        // 3. Rollback clears kv_vars for the next txn while preserving session kill handles.
        lazy.rollback().unwrap();
        assert!(lazy.get_vars().is_none());
        lazy.change_to_pending(TxnFuture::new(
            TxnTsFuture::Constant(43),
            store,
            "global".to_owned(),
            false,
        ));
        futures::executor::block_on(lazy.wait(&mut s_vars)).unwrap();
        let reset_vars = lazy.get_vars().expect("second txn gets default KVVars");
        assert_eq!(reset_vars.backoff_weight, 2);
        assert!(reset_vars.kill_cancel.is_some());
        let _ = kill_cancel;
    }

    #[test]
    fn lazy_txn_records_final_state_duration_on_commit_and_reset() {
        use tidb_sessionctx::txninfo::{
            TxnCommitting, TxnIdle, TxnRollingBack, TxnRunning, txn_duration_histogram,
            txn_status_entering_counter,
        };

        struct Defaults;
        impl tidb_sessionctx::variable::session::GlobalVarAccessor for Defaults {
            fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
                Ok(tidb_sessionctx::variable::get_sys_var(name)
                    .map(|v| v.value.clone())
                    .unwrap_or_default())
            }
            fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
                Ok(())
            }
            fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
                Ok(String::new())
            }
            fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
                Ok(())
            }
        }

        let recorded = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<dyn Storage> = Arc::new(RecordingStorage {
            recorded: Arc::clone(&recorded),
        });
        let killer = tidb_memory::sqlkiller::SqlKiller::new();
        let kill_cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        let mut s_vars = SessionVars::new(Box::new(Defaults));
        let mut lazy = LazyTxn::with_kill(killer.signal_handle(), kill_cancel);

        let idle_dur_before = txn_duration_histogram(TxnIdle, false).get_sample_count();
        let running_dur_before = txn_duration_histogram(TxnRunning, false).get_sample_count();
        let committing_dur_before = txn_duration_histogram(TxnCommitting, false).get_sample_count();
        let rollback_dur_before = txn_duration_histogram(TxnRollingBack, false).get_sample_count();
        let committing_enter_before = txn_status_entering_counter(TxnCommitting).get();

        // 1. Begin -> Running -> Idle -> Commit (change_to_invalid must time final Committing state).
        lazy.change_to_pending(TxnFuture::new(
            TxnTsFuture::Constant(100),
            Arc::clone(&store),
            "global".to_owned(),
            false,
        ));
        futures::executor::block_on(lazy.wait(&mut s_vars)).unwrap();
        lazy.on_stmt_start("digest_a");
        lazy.on_stmt_end();
        futures::executor::block_on(lazy.commit()).unwrap();
        lazy.change_to_invalid();

        assert!(
            txn_duration_histogram(TxnIdle, false).get_sample_count() > idle_dur_before,
            "idle state duration must be observed"
        );
        assert!(
            txn_duration_histogram(TxnRunning, false).get_sample_count() > running_dur_before,
            "running state duration must be observed"
        );
        assert!(
            txn_status_entering_counter(TxnCommitting).get() > committing_enter_before,
            "committing entering counter must increment"
        );
        assert!(
            txn_duration_histogram(TxnCommitting, false).get_sample_count() > committing_dur_before,
            "final committing state duration must be observed in change_to_invalid"
        );

        // 2. Begin -> Rollback (change_to_invalid must time final RollingBack state).
        lazy.change_to_pending(TxnFuture::new(
            TxnTsFuture::Constant(101),
            Arc::clone(&store),
            "global".to_owned(),
            false,
        ));
        futures::executor::block_on(lazy.wait(&mut s_vars)).unwrap();
        lazy.rollback().unwrap();
        assert!(
            txn_duration_histogram(TxnRollingBack, false).get_sample_count() > rollback_dur_before,
            "final rolling_back state duration must be observed on rollback"
        );

        // 3. reset_txn_info on an active txn must time the state it leaves.
        let idle_before_reset = txn_duration_histogram(TxnIdle, false).get_sample_count();
        lazy.change_to_pending(TxnFuture::new(
            TxnTsFuture::Constant(102),
            Arc::clone(&store),
            "global".to_owned(),
            false,
        ));
        futures::executor::block_on(lazy.wait(&mut s_vars)).unwrap();
        // Second wait/reset without invalidating first exercises reset_txn_info over an active state.
        lazy.change_to_pending(TxnFuture::new(
            TxnTsFuture::Constant(103),
            store,
            "global".to_owned(),
            false,
        ));
        futures::executor::block_on(lazy.wait(&mut s_vars)).unwrap();
        assert!(
            txn_duration_histogram(TxnIdle, false).get_sample_count() > idle_before_reset,
            "reset_txn_info must observe duration of the state it leaves"
        );
        lazy.change_to_invalid();
    }
}
