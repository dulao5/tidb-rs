//! glue: the parts of the session, the store and the planner that `pkg/sessiontxn` calls.
//!
//! Go's sessiontxn holds a `sessionctx.Context` (the session, D05.3, crate `tidb-session`,
//! rank 15), calls `kv.Storage.GetOracle()` (the store driver, D07.1) and inspects planner
//! values (`planner/core`, D10.x, rank 13). All of them are above this crate (rank 11,
//! N0), so the package's calls are traits here that those crates implement (D05.4 spec
//! §2). Each method is one Go call; none adds behaviour.
//!
//! The session is passed to every provider method instead of being stored in the provider
//! (N2: the session owns its transaction manager, which owns the provider).

use std::sync::Arc;

use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_infoschema::InfoSchemaV2;
use tidb_kv::kv::{OptionValue, Snapshot, Storage};
pub use tidb_kv::kv::{Oracle, TsFuture};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::session_state::KVVars;

/// The information schema of a transaction (Go `infoschema.InfoSchema`). The interface
/// comes with D06.3 part 2 (T9); until then the v2 InfoSchema itself.
pub type InfoSchemaRef = Arc<InfoSchemaV2>;

/// The future a transaction is prepared with (`LazyTxn.PrepareTSFuture`): Go passes an
/// `oracle.Future`; the two kinds sessiontxn passes.
pub enum TxnTsFuture {
    /// `sessiontxn.ConstantFuture` (`tidb_snapshot`, the point-get MaxTS).
    Constant(u64),
    /// A TSO request (`newOracleFuture`).
    Oracle(TsFuture),
}

/// The session's transaction (`*session.LazyTxn` as `kv.Transaction`): the methods
/// sessiontxn calls.
pub trait LazyTxn: Send {
    // glue: interface method kv.Transaction.Valid (LazyTxn)
    fn valid(&self) -> bool;
    // glue: interface method kv.Transaction.StartTS (LazyTxn)
    fn start_ts(&self) -> u64;
    // glue: interface method kv.Transaction.GetSnapshot (LazyTxn)
    fn get_snapshot(&self) -> Arc<dyn Snapshot>;
    // glue: interface method kv.Transaction.SetOption (LazyTxn)
    fn set_option(&mut self, opt: isize, val: OptionValue);
    // glue: interface method kv.Transaction.SetVars (LazyTxn)
    fn set_vars(&mut self, vars: &KVVars);
    // glue: interface method kv.Transaction.IsPipelined (LazyTxn)
    fn is_pipelined(&self) -> bool;
}

/// `sessionctx.Context`: the methods sessiontxn calls (implemented by the session, D05.3).
pub trait SessionCtx: Send {
    // glue: interface method sessionctx.Context.GetSessionVars
    fn get_session_vars(&self) -> &SessionVars;
    // glue: interface method sessionctx.Context.GetSessionVars (written through the pointer)
    fn get_session_vars_mut(&mut self) -> &mut SessionVars;
    /// `Txn(false)`: the transaction, valid or not (never activates it).
    // glue: interface method sessionctx.Context.Txn(false)
    fn txn(&mut self) -> &mut dyn LazyTxn;
    /// `GetPreparedTxnFuture() != nil`.
    // glue: interface method sessionctx.Context.GetPreparedTxnFuture
    fn has_prepared_txn_future(&self) -> bool;
    /// `GetPreparedTxnFuture().Wait(ctx, sctx)`: activates the transaction with the
    /// prepared future; afterwards [`SessionCtx::txn`] is valid.
    // glue: interface method sessionctx.TxnFuture.Wait
    fn wait_prepared_txn_future(&mut self) -> BoxFuture<'_, Result<(), Error>>;
    /// `PrepareTSFuture(ctx, future, scope)`.
    // glue: interface method sessionctx.Context.PrepareTSFuture
    fn prepare_ts_future(&mut self, future: TxnTsFuture, scope: &str) -> Result<(), Error>;
    /// `CommitTxn(ctx)`.
    // glue: interface method sessionctx.Context.CommitTxn
    fn commit_txn(&mut self) -> BoxFuture<'_, Result<(), Error>>;
    /// Active `TRACE` span handle (`None` outside `TRACE`, D14.3).
    // glue: D14.3 TRACE span accessor for isolation.newOracleFuture
    fn trace_span(&self) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        None
    }
    /// `GetDomainInfoSchema()`.
    // glue: interface method sessionctx.Context.GetDomainInfoSchema
    fn get_domain_info_schema(&self) -> InfoSchemaRef;
    /// `GetStore()`.
    // glue: interface method sessionctx.Context.GetStore
    fn get_store(&self) -> Arc<dyn Storage>;
    /// `GetStore().GetOracle()`.
    // glue: interface method kv.Storage.GetOracle (D07.1)
    fn get_oracle(&self) -> Arc<dyn Oracle>;
    /// `domain.GetDomain(sctx).GetSnapshotInfoSchema(snapshotTS)`: the InfoSchema at a ts
    /// (D06.5). Go's session always has a domain; a session without one is a defect of
    /// whoever built it (an internal error, not a boundary).
    // glue: domain.GetDomain(sctx).GetSnapshotInfoSchema (D06.5, a crate above this one, N0)
    fn get_domain_snapshot_info_schema(
        &self,
        snapshot_ts: u64,
    ) -> BoxFuture<'_, Result<InfoSchemaRef, Error>>;
    /// Optional externally supplied read-timestamp mode for shadow execution
    /// (`specs/tiproxy-shadow-reads/brief.md` §3.2).
    // glue: external read-ts hook for shadow reads (N11 §4.4)
    fn external_read_ts(&self) -> Option<ExternalReadTs> {
        None
    }
    /// Optional in-memory historical [`InfoSchemaRef`] resolved from `InfoCache` when concurrent
    /// DDL drift moved the latest schema past a pinned external `ts`.
    // glue: in-memory snapshot schema override for external read-ts drift
    fn external_info_schema(&self) -> Option<InfoSchemaRef> {
        None
    }
    /// Called when [`ExternalReadTs::ZeroNonKv`] encounters a physical plan that reads TiKV so
    /// the session records `mismatch_plan_kv_under_zero_ts` while safely falling back to a local
    /// snapshot (never sending `ts = 0` to TiKV).
    // glue: zero-ts KV plan divergence notification
    fn note_zero_ts_kv_plan(&mut self) {}
}

/// The calls of `staleread`'s ts calculation that reach above this crate (D05.4 stale read
/// spec §4 SR1): the planner's AST evaluation and the session's expression context.
/// Implemented by the session.
pub trait StaleReadCtx: SessionCtx {
    /// `plannerutil.EvalAstExprWithPlanCtx(sctx.GetPlanCtx(), expr)` (D09.2, rank 13).
    // glue: planner/util EvalAstExprWithPlanCtx over the session's plan context
    fn eval_ast_expr_with_plan_ctx(
        &mut self,
        expr: &tidb_parser::ast::Expr,
    ) -> Result<tidb_types::datum::Datum, Error>;
    /// `sctx.GetExprCtx()`.
    // glue: interface method sessionctx.Context.GetExprCtx
    fn get_expr_ctx(&self) -> tidb_sessionctx::exprctx::ExprContextRef;
}

/// A statement node as sessiontxn inspects it (Go `ast.StmtNode`, passed to the planner).
pub trait StmtInfo {
    /// `plannercore.IsReadOnly(node, vars)`.
    // glue: planner/core IsReadOnly (D09.x)
    fn is_read_only(&self, vars: &SessionVars) -> bool;
}

/// The planner values sessiontxn's type switches look at (M-IFACE: `kind()` enum match).
pub enum PlanKind<'a> {
    /// `*plannercore.Execute`, with its `Plan`.
    Execute(&'a dyn PlanInfo),
    /// `*plannercore.PointGetPlan`, with `Lock`.
    PointGet { lock: bool },
    /// `*plannercore.BatchPointGetPlan`, with `Lock`.
    BatchPointGet { lock: bool },
    /// Another `base.PhysicalPlan`: its children and whether it is a `*PhysicalLock`.
    Physical {
        children: Vec<&'a dyn PlanInfo>,
        is_lock: bool,
    },
    /// `*plannercore.Update`, with its `SelectPlan`.
    Update(&'a dyn PlanInfo),
    /// `*plannercore.Delete`, with its `SelectPlan`.
    Delete(&'a dyn PlanInfo),
    /// `*plannercore.Insert`: whether `SelectPlan` is set, `len(OnDuplicate) > 0`, `IsReplace`.
    Insert {
        has_select_plan: bool,
        has_on_duplicate: bool,
        is_replace: bool,
    },
    /// Any other `base.Plan`.
    Other,
}

/// A planner value (`base.Plan`) as sessiontxn inspects it.
pub trait PlanInfo {
    // glue: Go type switch on the plan (M-IFACE)
    fn plan_kind(&self) -> PlanKind<'_>;
    /// `plannercore.IsPointGetWithPKOrUniqueKeyByAutoCommit(vars, plan)` (D10.1).
    // glue: planner/core IsPointGetWithPKOrUniqueKeyByAutoCommit (D10.1)
    fn is_point_get_with_pk_or_unique_key_by_auto_commit(&self, vars: &SessionVars) -> bool;
    /// Whether this physical plan reads from TiKV (used to guard [`ExternalReadTs::ZeroNonKv`]).
    // glue: physical-plan KV read check for external read-ts zero-ts guard
    fn reads_kv(&self) -> bool {
        true
    }
}

/// Externally supplied read-timestamp mode for shadow read execution
/// (`specs/tiproxy-shadow-reads/brief.md` §3.2, `N11 §4.4`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalReadTs {
    /// Pinned external snapshot (`0 < ts < i64::MAX as u64`, `ts_pinned = true`): forces
    /// [`ReadTsSource::External`] with zero PD TSO RPCs, disabling `MaxTS` and
    /// `tidb_low_resolution_tso`.
    Pinned(u64),
    /// Unpinned fresh read (`read_ts == u64::MAX`, `ts_pinned = false`, e.g. autocommit PK/UK
    /// point get or `unpinned_fresh` mode): runs on the node's normal fresh snapshot (`MaxTs` /
    /// fresh `Tso`) instead of treating `u64::MAX` as a fixed historical timestamp.
    UnpinnedFresh,
    /// Expected non-KV read (`read_ts == 0`): plans with no TiKV operator execute without reading
    /// TiKV; if `tidb-rs` plans a TiKV read operator, it NEVER sends `ts = 0` to TiKV and instead
    /// falls back to a local fresh snapshot while notifying [`SessionCtx::note_zero_ts_kv_plan`].
    ZeroNonKv,
}

impl ExternalReadTs {
    /// Validates and classifies a `(read_ts, ts_pinned)` pair from the shadow protocol
    /// (`specs/tiproxy-shadow-reads/brief.md` §3.2 #1 and #3).
    ///
    /// Rejects:
    /// - The illegal half-open reserved range `[i64::MAX as u64 .. u64::MAX)` (matching
    ///   `PdOracle::validate_read_ts`),
    /// - `ts_pinned == true && read_ts == u64::MAX`,
    /// - `ts_pinned == false && 0 < read_ts < i64::MAX as u64`.
    // glue: wire validation & classification of external read_ts + ts_pinned flags
    pub fn from_wire(read_ts: u64, ts_pinned: bool) -> Result<Self, Error> {
        if read_ts >= i64::MAX as u64 && read_ts < u64::MAX {
            return Err(Error::plain(format!(
                "MaxInt64 <= readTS < MaxUint64, readTS={read_ts}"
            )));
        }
        if read_ts == u64::MAX {
            if ts_pinned {
                return Err(Error::plain(
                    "invalid external read_ts: ts_pinned=true cannot use MaxUint64",
                ));
            }
            return Ok(Self::UnpinnedFresh);
        }
        if read_ts == 0 {
            return Ok(Self::ZeroNonKv);
        }
        if !ts_pinned {
            return Err(Error::plain(format!(
                "invalid external read_ts: ts_pinned=false requires read_ts=0 or MaxUint64, got {read_ts}"
            )));
        }
        Ok(Self::Pinned(read_ts))
    }

    /// Returns the pinned timestamp when in [`Self::Pinned`], or `None` for
    /// [`Self::UnpinnedFresh`] / [`Self::ZeroNonKv`].
    // glue: accessor for pinned external timestamp
    pub const fn pinned_ts(self) -> Option<u64> {
        match self {
            Self::Pinned(ts) => Some(ts),
            Self::UnpinnedFresh | Self::ZeroNonKv => None,
        }
    }
}

/// Where a statement's read timestamp comes from (N11 §4.4), and so how the statement is
/// admitted against the schema lease (N11 §4.2, ADR 0005, #145).
///
/// The lease check compares a "now" with `expire_ts = phys(sync_ts) + lease - 1ms` of the
/// last successful schema sync, and only accepts a "now" obtained for this statement after
/// admission, never a transaction's start ts. Per source:
///
/// | source | schema | "now" for the lease check | TSO requests |
/// |---|---|---|---|
/// | `Tso` | synced | the statement's own fresh TSO (`phys(ts) <= expire_ts`) | 1 |
/// | `LowResolution` | synced | the low-resolution ts plus its maximum age (a conservative upper bound) | 0 (low-resolution oracle) |
/// | `MaxTs` | synced | the validator's local clock bound: monotonic time since the sync's TSO request was sent, within the etcd lease | 0 |
/// | `TxnStart` | synced (the transaction's) | as `MaxTs`: the local clock bound, not the start ts | 0 |
/// | `Stale` | the InfoSchema at the ts (`GetSnapshotInfoSchema`, no MDL) | none: the synced schema and its lease are not used | 0 |
/// | `Snapshot` | the InfoSchema at the ts (`tidb_snapshot`) | none, as `Stale` | 0 |
/// | `External` | synced (or in-memory `InfoCache` snapshot for `ts`) | none: externally pinned shadow TSO (`0 < ts < i64::MAX`) | 0 |
///
/// The provider reports the source after the statement got its read ts
/// (`TxnContextProvider::read_ts_source`), with the TSO requests the statement issued
/// (`TxnContextProvider::stmt_tso_requests`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadTsSource {
    /// A new TSO of the statement (a future: issued before planning, waited after). Admitted
    /// with this TSO.
    Tso,
    /// `tidb_low_resolution_tso`: the low-resolution oracle, no TSO request. Admitted with
    /// the low-resolution ts plus its maximum age.
    LowResolution,
    /// The autocommit point get (`IsPointGetWithPKOrUniqueKeyByAutoCommit`): reads at
    /// MaxUint64, no TSO request. Admitted with the validator's local clock bound (etcd
    /// lease).
    MaxTs,
    /// RR / optimistic statements after the first of an explicit or lazy transaction: the
    /// transaction's start ts, no TSO request. Admitted with the local clock bound, never
    /// with the start ts.
    TxnStart(u64),
    /// AS OF / `tx_read_ts` / `tidb_read_staleness`: the schema at the ts; no lease check.
    Stale(u64),
    /// `tidb_snapshot`: the schema at the ts; no lease check.
    Snapshot(u64),
    /// Externally supplied pinned read timestamp (`0 < ts < i64::MAX as u64`, `N11 §4.4`):
    /// zero PD TSO requests, bypasses `MaxTS` and `tidb_low_resolution_tso`.
    External(u64),
}
