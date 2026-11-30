//! Read-only transactions of the prototype session: `BEGIN` / `START TRANSACTION`,
//! `autocommit = 0`, `COMMIT` / `ROLLBACK` (glue; D05.4 spec §6, #547).
//!
//! The prototype holds the transaction (spec §6.3: the router keeps explicit transactions and
//! `autocommit = 0` off the new stack until its metadata-lock entries reach the cluster). This
//! module is the transaction's state and the read-timestamp rules of Go v8.5.8's transaction
//! context providers; the session runs the reads ([`crate::Session`]):
//!
//! - `BEGIN` takes the start ts at once (`baseTxnContextProvider.OnInitialize` with
//!   `EnterNewTxnWithBeginStmt` activates the transaction, `pkg/sessiontxn/isolation/base.go`);
//!   with `autocommit = 0` the transaction starts at the first statement that needs a read ts
//!   (`EnterNewTxnBeforeStmt`, activated by `GetStmtReadTS`; `base.go:303-305` sets `InTxn`
//!   then).
//! - Optimistic, pessimistic repeatable-read and serializable transactions read the start ts;
//!   pessimistic read-committed ones take a new ts for every statement, except the statement
//!   that activates a lazy transaction, which reads the start ts itself
//!   (`readcommitted.go:103`, `:142-158`).
//!
//! The provider's choice is Go's `txnManager.newProviderWithRequest`: the mode of `BEGIN
//! PESSIMISTIC/OPTIMISTIC`, else the session's `tidb_txn_mode` (a lazy transaction:
//! `session.PrepareTxnCtx`, pessimistic only for `tidb_txn_mode = pessimistic`); a pessimistic
//! transaction by `IsolationLevelForNewTxn`.

use std::sync::Arc;
use std::time::{Instant, SystemTime};

use parking_lot::Mutex;
use poc_domain::{StartTsGuard, TxnMdlGuard};
use tidb_meta::InfoSchema;
pub(crate) use tidb_metrics::TxnEnd;
use tidb_sessionctx::session_mgr::SessionMdlState;
use tidb_sessionctx::variable::session_state::RelatedTableForMDL;

/// Go's `ast.Pessimistic` (the value `tidb_txn_mode` and `BEGIN PESSIMISTIC` give).
const PESSIMISTIC: &str = "PESSIMISTIC";
/// Go's `ast.ReadCommitted`.
const READ_COMMITTED: &str = "READ-COMMITTED";

/// Where the statements of a transaction read (the provider's `getStmtReadTSFunc`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadTsRule {
    /// The transaction's start ts: optimistic (`optimistic.go:46`), pessimistic repeatable
    /// read (`repeatable_read.go:66`) and serializable (`serializable.go:50`).
    StartTs,
    /// A new ts for every statement: pessimistic read committed (`getStmtTS`).
    PerStatement,
}

/// The read ts of a statement in a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StmtTs {
    /// Take a TSO: it is the start ts of the transaction this statement activates (a lazy
    /// transaction), and the statement reads at it.
    Activate,
    /// Read at the transaction's start ts.
    Start(u64),
    /// Take a new TSO and read at it (read committed).
    NewTso,
}

/// Go's provider choice (`txnManager.newProviderWithRequest`): pessimistic and read committed
/// is the only combination with a ts per statement. `mode` is the transaction mode (`BEGIN
/// PESSIMISTIC/OPTIMISTIC`, else `tidb_txn_mode`; empty or `OPTIMISTIC` is optimistic),
/// `isolation` the session's `IsolationLevelForNewTxn()`.
// glue: the read-ts part of txnManager.newProviderWithRequest (D05.4 spec §6.1)
pub(crate) fn read_ts_rule(mode: &str, isolation: &str) -> ReadTsRule {
    if mode == PESSIMISTIC && isolation == READ_COMMITTED {
        ReadTsRule::PerStatement
    } else {
        ReadTsRule::StartTs
    }
}

/// The mode of a lazy transaction (`session.PrepareTxnCtx`, `session.go:4196-4202`):
/// pessimistic only when `tidb_txn_mode` is; otherwise optimistic (Go passes `ast.Optimistic`
/// explicitly, so an empty `tidb_txn_mode` is optimistic too).
// glue: the txnMode choice of session.PrepareTxnCtx (D05.4 spec §6.1)
pub(crate) fn lazy_txn_mode(tidb_txn_mode: &str) -> &'static str {
    if tidb_txn_mode == PESSIMISTIC {
        PESSIMISTIC
    } else {
        "OPTIMISTIC"
    }
}

/// The mode of a `BEGIN`: its own (`BEGIN PESSIMISTIC/OPTIMISTIC`), else the session's
/// `tidb_txn_mode` (`newProviderWithRequest`: `if txnMode == "" { txnMode = sessVars.TxnMode }`).
// glue: the txnMode default of txnManager.newProviderWithRequest (D05.4 spec §6.1)
pub(crate) fn begin_txn_mode<'a>(begin_mode: &'a str, tidb_txn_mode: &'a str) -> &'a str {
    if begin_mode.is_empty() {
        tidb_txn_mode
    } else {
        begin_mode
    }
}

/// A transaction of the prototype session, from its activation (the start ts was taken: Go's
/// `txn.Valid()` and `InTxn`) to its end.
pub(crate) struct PocTxn {
    rule: ReadTsRule,
    /// `TxnCtx.IsPessimistic`: the `txn_mode` label of the transaction metrics.
    pessimistic: bool,
    /// `TxnCtx.StartTS`.
    start_ts: u64,
    /// `TxnCtx.CreateTime`: monotonic timestamp for transaction duration metrics.
    created: Instant,
    /// `TxnCtx.CreateTime`: wall-clock timestamp exposed in `ProcessInfo.CurTxnCreateTime`
    /// for `expensive_txn` and `tidb_executor_ongoing_txn_duration_seconds`.
    create_time: SystemTime,
    /// The InfoSchema visible at `start_ts`, once a statement read at the start ts found it
    /// (D05.4 spec §6.4): the later statements that read the start ts plan with it.
    start_schema: Option<Arc<InfoSchema>>,
    /// Keeps `start_ts` registered in [`poc_domain::MinStartTsTracker`] while this
    /// transaction is open; unregistered automatically on drop in every exit path.
    _ts_guard: Option<StartTsGuard>,
    /// Snapshot of `EnableMDL` when this transaction started (`TxnCtx.EnableMDL`).
    enable_mdl: bool,
    /// Accessed `(table_id -> oldest_schema_ver)` held by this transaction until it ends (`#549` #1).
    related_tables: Option<RelatedTableForMDL>,
    /// Live session MDL state slot registered in `ConnControl::live_mdl_slots`.
    poc_live_mdl: Option<Arc<Mutex<SessionMdlState>>>,
    /// Keeps `(table_id -> oldest_schema_ver)` registered in `poc_domain::Registry`; cleared on drop.
    mdl_guard: Option<TxnMdlGuard>,
}

impl std::fmt::Debug for PocTxn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PocTxn")
            .field("rule", &self.rule)
            .field("pessimistic", &self.pessimistic)
            .field("start_ts", &self.start_ts)
            .field("enable_mdl", &self.enable_mdl)
            .finish_non_exhaustive()
    }
}

impl Drop for PocTxn {
    fn drop(&mut self) {
        if let Some(slot) = &self.poc_live_mdl {
            let mut st = slot.lock();
            st.start_ts = 0;
            st.create_time = None;
            st.related_table_for_mdl = None;
        }
    }
}

impl PocTxn {
    /// A transaction of `mode` at `isolation` activated at `start_ts`; `created` is when its
    /// context was made (`BEGIN`, or the start of the statement that activated it).
    // glue: the prototype's transaction state (D05.4 spec §6.4)
    pub(crate) fn new(
        mode: &str,
        isolation: &str,
        start_ts: u64,
        created: Instant,
        ts_guard: Option<StartTsGuard>,
    ) -> PocTxn {
        PocTxn {
            rule: read_ts_rule(mode, isolation),
            pessimistic: mode == PESSIMISTIC,
            start_ts,
            created,
            create_time: SystemTime::now(),
            start_schema: None,
            _ts_guard: ts_guard,
            enable_mdl: false,
            related_tables: None,
            poc_live_mdl: None,
            mdl_guard: None,
        }
    }

    /// Attaches live MDL state tracking (`ConnControl::live_mdl_slots` + `poc_domain::Registry`)
    /// to this explicit/autocommit-0 transaction (`#549` #1).
    pub(crate) fn with_mdl(
        mut self,
        enable_mdl: bool,
        live_mdl: Arc<Mutex<SessionMdlState>>,
        mdl_guard: Option<TxnMdlGuard>,
    ) -> Self {
        self.enable_mdl = enable_mdl;
        let rel = enable_mdl.then(RelatedTableForMDL::default);
        {
            let mut st = live_mdl.lock();
            st.in_restricted_sql = false;
            st.start_ts = self.start_ts;
            st.create_time = Some(self.create_time);
            st.related_table_for_mdl = rel.clone();
        }
        self.related_tables = rel;
        self.poc_live_mdl = Some(live_mdl);
        self.mdl_guard = mdl_guard;
        self
    }

    /// Records `table_id` locked at `schema_ver` for the duration of this transaction (`#549` #1),
    /// retaining the oldest observed schema version per table (Go `Preprocess` `RelatedTableForMDL`).
    pub(crate) fn lock_table(&self, table_id: i64, schema_ver: i64) {
        if !self.enable_mdl || schema_ver <= 0 {
            return;
        }
        if let Some(rel) = &self.related_tables {
            rel.0.lock().entry(table_id).or_insert(schema_ver);
        }
        if let Some(guard) = &self.mdl_guard {
            guard.lock_table(table_id, schema_ver);
        }
    }

    /// The start ts (`TxnCtx.StartTS`).
    // glue: the prototype's transaction state (D05.4 spec §6.4)
    pub(crate) fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// The wall-clock creation time (`TxnCtx.CreateTime`).
    // glue: ProcessInfo.CurTxnCreateTime on the prototype
    pub(crate) fn create_time(&self) -> SystemTime {
        self.create_time
    }

    #[cfg(test)]
    pub(crate) fn set_create_time_for_test(&mut self, t: SystemTime) {
        self.create_time = t;
    }

    /// The read-ts rule.
    #[cfg(test)]
    // glue: the prototype's transaction state (D05.4 spec §6.4)
    pub(crate) fn rule(&self) -> ReadTsRule {
        self.rule
    }

    /// The read ts of the next statement of this (active) transaction: the start ts, or a new
    /// TSO for read committed (after `BEGIN` already the first statement takes one:
    /// `OnStmtStart` → `prepareStmt(!isTxnPrepared)` with the transaction prepared).
    // glue: the read-ts function of the providers (getStmtReadTSFunc), D05.4 spec §6.1
    pub(crate) fn stmt_ts(&self) -> StmtTs {
        match self.rule {
            ReadTsRule::StartTs => StmtTs::Start(self.start_ts),
            ReadTsRule::PerStatement => StmtTs::NewTso,
        }
    }

    /// The InfoSchema to plan a statement that reads at `ts` with, if known.
    // glue: the InfoSchema of the transaction's start ts (D05.4 spec §6.4)
    pub(crate) fn schema_at(&self, ts: u64) -> Option<Arc<InfoSchema>> {
        (ts == self.start_ts)
            .then(|| self.start_schema.clone())
            .flatten()
    }

    /// A statement read at `ts` with `schema`, the one visible there.
    // glue: the InfoSchema of the transaction's start ts (D05.4 spec §6.4)
    pub(crate) fn read_with(&mut self, ts: u64, schema: &Arc<InfoSchema>) {
        if ts == self.start_ts && self.start_schema.is_none() {
            self.start_schema = Some(Arc::clone(schema));
        }
    }

    /// The transaction ended. Records Go's `tidb_session_transaction_duration_seconds`
    /// (`recordOnTransactionExecution` at a commit, `session.go:839-841`; the rollback
    /// executor's, `simple.go:801-815`; `recordAbortTxnDuration` when the `SET` that turned
    /// `autocommit` on failed later, `tidb.go:327-330`): the transaction is valid, it has a
    /// start ts.
    // glue: the transaction metrics at commit / rollback (D05.4 spec §6.1)
    pub(crate) fn end(self, end: TxnEnd) {
        tidb_metrics::transaction_ended(self.created.elapsed(), self.pessimistic, end);
    }
}

/// The read ts of a statement with `txn` the session's transaction (`None`: none is active,
/// so the statement activates a lazy one, `autocommit = 0`).
// glue: GetStmtReadTS with or without an active transaction (D05.4 spec §6.1)
pub(crate) fn stmt_ts(txn: Option<&PocTxn>) -> StmtTs {
    txn.map_or(StmtTs::Activate, PocTxn::stmt_ts)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's provider choice for each transaction mode and isolation level
    /// (`newProviderWithRequest`): only pessimistic read committed reads a ts per statement.
    #[test]
    fn provider_choice_follows_go() {
        for (mode, isolation, want) in [
            ("PESSIMISTIC", "READ-COMMITTED", ReadTsRule::PerStatement),
            ("PESSIMISTIC", "REPEATABLE-READ", ReadTsRule::StartTs),
            ("PESSIMISTIC", "SERIALIZABLE", ReadTsRule::StartTs),
            ("PESSIMISTIC", "READ-UNCOMMITTED", ReadTsRule::StartTs),
            ("OPTIMISTIC", "READ-COMMITTED", ReadTsRule::StartTs),
            ("OPTIMISTIC", "REPEATABLE-READ", ReadTsRule::StartTs),
            ("", "READ-COMMITTED", ReadTsRule::StartTs),
        ] {
            assert_eq!(read_ts_rule(mode, isolation), want, "{mode} {isolation}");
        }
    }

    /// `session.PrepareTxnCtx`: a lazy transaction is pessimistic only for
    /// `tidb_txn_mode = pessimistic`; `BEGIN`'s own mode wins over the variable.
    #[test]
    fn transaction_modes() {
        assert_eq!(lazy_txn_mode("PESSIMISTIC"), "PESSIMISTIC");
        assert_eq!(lazy_txn_mode("OPTIMISTIC"), "OPTIMISTIC");
        assert_eq!(lazy_txn_mode(""), "OPTIMISTIC");
        assert_eq!(begin_txn_mode("", "PESSIMISTIC"), "PESSIMISTIC");
        assert_eq!(begin_txn_mode("", ""), "");
        assert_eq!(begin_txn_mode("OPTIMISTIC", "PESSIMISTIC"), "OPTIMISTIC");
        assert_eq!(begin_txn_mode("PESSIMISTIC", "OPTIMISTIC"), "PESSIMISTIC");
    }

    /// The statements of one transaction: repeatable read reads the start ts every time;
    /// read committed takes a new TSO for every statement after the activation (the
    /// activating statement of a lazy transaction reads the start ts it took). No transaction:
    /// the statement activates one.
    #[test]
    fn statement_read_ts() {
        assert_eq!(stmt_ts(None), StmtTs::Activate);
        let now = Instant::now();
        let rr = PocTxn::new("PESSIMISTIC", "REPEATABLE-READ", 100, now, None);
        assert_eq!(rr.rule(), ReadTsRule::StartTs);
        for _ in 0..3 {
            assert_eq!(stmt_ts(Some(&rr)), StmtTs::Start(100));
        }
        let rc = PocTxn::new("PESSIMISTIC", "READ-COMMITTED", 100, now, None);
        for _ in 0..3 {
            assert_eq!(stmt_ts(Some(&rc)), StmtTs::NewTso);
        }
        let optimistic_rc = PocTxn::new("OPTIMISTIC", "READ-COMMITTED", 100, now, None);
        assert_eq!(stmt_ts(Some(&optimistic_rc)), StmtTs::Start(100));
    }

    /// The InfoSchema found at the start ts is kept for the later statements that read the
    /// start ts; a statement at another ts (read committed) neither uses nor replaces it.
    #[test]
    fn start_schema_is_cached_for_the_start_ts() {
        let mut t = PocTxn::new("PESSIMISTIC", "READ-COMMITTED", 100, Instant::now(), None);
        assert!(t.schema_at(100).is_none());
        let s7 = Arc::new(InfoSchema::new(7, vec![]));
        let s8 = Arc::new(InfoSchema::new(8, vec![]));
        t.read_with(200, &s8);
        assert!(t.schema_at(100).is_none());
        assert!(t.schema_at(200).is_none());
        t.read_with(100, &s7);
        assert_eq!(t.schema_at(100).map(|s| s.version()), Some(7));
        t.read_with(100, &s8);
        assert_eq!(t.schema_at(100).map(|s| s.version()), Some(7));
    }

    #[test]
    fn one_shot_isolation_applies_only_to_next_txn() {
        let mut s = tidb_session::Session::new(
            tidb_session::Dialect::MySQL,
            Box::new(crate::router::newstack::ClusterGlobals::compiled_defaults()),
        );
        s.load_common_global_variables_if_needed().unwrap();
        let vars = s.vars_mut();
        // Emulate `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` outside txn -> OneShotUse.
        let sv = tidb_sessionctx::variable::get_sys_var("tx_isolation_one_shot").unwrap();
        sv.set_session_from_hook(vars, "READ-COMMITTED").unwrap();
        // OneShotSet does not apply if SET itself failed before statement commit.
        assert_eq!(vars.isolation_level_for_new_txn(), "REPEATABLE-READ");

        vars.set_txn_isolation_level_one_shot_state_for_next_txn();
        let iso1 = vars.isolation_level_for_new_txn();
        assert_eq!(iso1, "READ-COMMITTED");
        let txn1 = PocTxn::new("PESSIMISTIC", &iso1, 100, Instant::now(), None);
        assert_eq!(txn1.rule(), ReadTsRule::PerStatement);
        assert_eq!(stmt_ts(Some(&txn1)), StmtTs::NewTso);

        // Next transaction after commit reverts to session `transaction_isolation` (REPEATABLE-READ).
        txn1.end(TxnEnd::Commit);
        vars.set_txn_isolation_level_one_shot_state_for_next_txn();
        let iso2 = vars.isolation_level_for_new_txn();
        assert_eq!(iso2, "REPEATABLE-READ");
        let txn2 = PocTxn::new("PESSIMISTIC", &iso2, 200, Instant::now(), None);
        assert_eq!(txn2.rule(), ReadTsRule::StartTs);
        assert_eq!(stmt_ts(Some(&txn2)), StmtTs::Start(200));
    }
}
