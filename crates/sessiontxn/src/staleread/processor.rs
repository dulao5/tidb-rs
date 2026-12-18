//! go-file: pkg/sessiontxn/staleread/processor.go
//!
//! The stale read processor the preprocessor drives (D05.4 stale read spec §2.7). Go's
//! processor calls PD / TiKV / the domain synchronously while the preprocessor walks the
//! AST; the Rust preprocessor is synchronous and those calls are async, so the session
//! evaluates them before compiling and hands the results over in [`StaleReadInputs`]. The
//! processor keeps Go's branches, order and errors; only its three I/O calls (evaluate and
//! validate an `AS OF`, compute a ts from a session variable, load the InfoSchema at a ts)
//! take the prefetched value instead. A missing value is an internal error, never a silent
//! normal read.
//!
//! Go's processor holds the session; the preprocessor holds only the session variables, so
//! they are passed to each call. Go's `ctx` is not used by the processor itself (M-GOCTX).

use std::collections::HashMap;

use futures::FutureExt;
use futures::future::BoxFuture;

use tidb_base::Error;
use tidb_base::contextutil::SQLWarn;
use tidb_base::dbterror::plannererrors::{ErrAsOf, ErrInternal};
use tidb_base::go_args;
use tidb_parser::ast::{AsOfClause, TableName};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::session_state::TxnReadTS;

use super::util::{calculate_as_of_ts_expr, calculate_ts_with_read_staleness};
use crate::sctx::{InfoSchemaRef, SessionCtx, StaleReadCtx};

/// StalenessTSEvaluator is a function to get staleness ts. Go stores a closure; the Rust
/// value says which closure it is, so a prepared statement can keep it in its shared cache
/// entry and the session can evaluate it (async) before an `EXECUTE`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StalenessTSEvaluator {
    /// `parseAndValidateAsOf(ctx, sctx, tn.AsOf)` of the statement's table name with this
    /// ordinal among the preprocessor's `OnSelectTable` calls (the closure of
    /// `staleReadProcessor.OnSelectTable`).
    AsOf { table_ordinal: usize },
    /// `CalculateTsWithReadStaleness(ctx, sctx, readStaleness)` with the staleness at
    /// creation (the closure of `getTsEvaluatorFromReadStaleness`).
    ReadStaleness(i64),
    /// A fixed ts (the closure of `setEvaluatedTS`).
    Constant(u64),
}

impl StalenessTSEvaluator {
    /// Calls the evaluator (Go: `evaluator(ctx, sctx)`). `as_of` is the `AS OF` clause the
    /// [`StalenessTSEvaluator::AsOf`] closure refers to (the caller finds it in the
    /// statement by its ordinal).
    // glue: call of a StalenessTSEvaluator closure value
    pub async fn evaluate(
        &self,
        ctx: &tidb_kv::Context,
        sctx: &mut dyn StaleReadCtx,
        as_of: Option<&AsOfClause>,
    ) -> Result<u64, Error> {
        match self {
            StalenessTSEvaluator::AsOf { .. } => {
                let Some(as_of) = as_of else {
                    return Err(missing_input("the AS OF clause of the prepared evaluator"));
                };
                parse_and_validate_as_of(ctx, sctx, Some(as_of)).await
            }
            StalenessTSEvaluator::ReadStaleness(read_staleness) => {
                calculate_ts_with_read_staleness(ctx, sctx, *read_staleness).await
            }
            StalenessTSEvaluator::Constant(ts) => Ok(*ts),
        }
    }
}

/// The evaluated `AS OF` of one table name: the result of `parseAndValidateAsOf` and the
/// warnings its evaluation produced (appended to the statement when the processor consumes
/// the entry, so a table Go never reaches adds none).
struct AsOfInput {
    /// The address of the `AsOfClause` node, to check the entry belongs to the table name.
    node: usize,
    ts: Result<u64, Error>,
    warnings: Vec<SQLWarn>,
}

/// The values the session evaluated for the processor before compiling (spec §2.7 item 1).
#[derive(Default)]
pub struct StaleReadInputs {
    as_of: HashMap<usize, AsOfInput>,
    read_staleness_ts: Option<Result<u64, Error>>,
    external_ts: Option<Result<u64, Error>>,
    prepared_ts: Option<Result<u64, Error>>,
    info_schemas: HashMap<u64, Result<InfoSchemaRef, Error>>,
}

// glue: the prefetched values of the processor's I/O calls (D05.4 stale read spec §2.7)
impl StaleReadInputs {
    /// `parseAndValidateAsOf` of the table name with `table_ordinal` among the
    /// `OnSelectTable` calls, whose `AS OF` clause is `as_of`, and its warnings.
    // glue: prefetched parseAndValidateAsOf
    pub fn set_as_of(
        &mut self,
        table_ordinal: usize,
        as_of: &AsOfClause,
        ts: Result<u64, Error>,
        warnings: Vec<SQLWarn>,
    ) {
        let node = std::ptr::from_ref(as_of) as usize;
        self.as_of
            .insert(table_ordinal, AsOfInput { node, ts, warnings });
    }

    /// The `tidb_read_staleness` evaluator's result (`CalculateTsWithReadStaleness`).
    // glue: prefetched getTsEvaluatorFromReadStaleness evaluator call
    pub fn set_read_staleness_ts(&mut self, ts: Result<u64, Error>) {
        self.read_staleness_ts = Some(ts);
    }

    /// `GetExternalTimestamp` of the statement.
    // glue: prefetched getTSFromExternalTS
    pub fn set_external_ts(&mut self, ts: Result<u64, Error>) {
        self.external_ts = Some(ts);
    }

    /// The prepared statement's `SnapshotTSEvaluator` result at `EXECUTE`.
    // glue: prefetched preparedTSEvaluator call
    pub fn set_prepared_ts(&mut self, ts: Result<u64, Error>) {
        self.prepared_ts = Some(ts);
    }

    /// `GetSessionSnapshotInfoSchema(sctx, ts)`.
    // glue: prefetched GetSessionSnapshotInfoSchema
    pub fn set_info_schema(&mut self, ts: u64, is: Result<InfoSchemaRef, Error>) {
        self.info_schemas.insert(ts, is);
    }

    // glue: consume the AS OF entry; its warnings go to the statement now
    fn take_as_of(
        &mut self,
        vars: &SessionVars,
        table_ordinal: usize,
        as_of: &AsOfClause,
    ) -> Result<u64, Error> {
        let node = std::ptr::from_ref(as_of) as usize;
        match self.as_of.remove(&table_ordinal) {
            Some(entry) if entry.node == node => {
                vars.stmt_ctx().append_warnings(&entry.warnings);
                entry.ts
            }
            _ => Err(missing_input("the AS OF timestamp of a table name")),
        }
    }

    /// A statement-level value. It is read, not consumed: Go calls it again when an
    /// earlier call failed and the processor is not evaluated yet (another table name),
    /// and gets the same value (the statement caches, the fixed statement time).
    // glue: read a session-level entry
    fn get(slot: &Option<Result<u64, Error>>, what: &str) -> Result<u64, Error> {
        slot.clone().unwrap_or_else(|| Err(missing_input(what)))
    }

    // glue: read the InfoSchema at a ts
    fn get_info_schema(&self, ts: u64) -> Result<InfoSchemaRef, Error> {
        self.info_schemas
            .get(&ts)
            .cloned()
            .unwrap_or_else(|| Err(missing_input("the InfoSchema at the stale read ts")))
    }
}

/// The processor needs a value the session did not evaluate: a defect of the prefetch,
/// reported as an internal error (never a fallback to a normal read).
// glue: D05.4 stale read spec §2.7 item 1 (missing prefetched value)
fn missing_input(what: &str) -> Error {
    ErrInternal.gen_with_stack(
        "stale read: %s was not evaluated before preprocessing",
        go_args![what.to_owned()],
    )
}

/// Processor is an interface used to process stale read
pub trait Processor {
    /// IsStaleness indicates that whether we should use the staleness
    // glue: interface method Processor.IsStaleness
    fn is_staleness(&self) -> bool;
    /// GetStalenessInfoSchema returns the information schema if it is stale read, otherwise returns nil
    // glue: interface method Processor.GetStalenessInfoSchema
    fn get_staleness_info_schema(&self) -> Option<InfoSchemaRef>;
    /// GetStalenessReadTS returns the ts if it is stale read, otherwise returns 0
    // glue: interface method Processor.GetStalenessReadTS
    fn get_staleness_read_ts(&self) -> u64;
    /// GetStalenessTSEvaluatorForPrepare returns a function that will be used by prepare to evaluate ts
    // glue: interface method Processor.GetStalenessTSEvaluatorForPrepare
    fn get_staleness_ts_evaluator_for_prepare(&self) -> Option<StalenessTSEvaluator>;
    /// OnSelectTable will be called when process table in select statement
    // glue: interface method Processor.OnSelectTable
    fn on_select_table(&mut self, vars: &mut SessionVars, tn: &TableName) -> Result<(), Error>;
    /// OnExecutePreparedStmt when process execute
    // glue: interface method Processor.OnExecutePreparedStmt
    fn on_execute_prepared_stmt(
        &mut self,
        vars: &mut SessionVars,
        prepared_ts_evaluator: Option<&StalenessTSEvaluator>,
    ) -> Result<(), Error>;
}

/// The state shared by the processors (Go `baseProcessor`).
#[derive(Default)]
pub struct BaseProcessor {
    inputs: StaleReadInputs,
    evaluated: bool,
    ts: u64,
    ts_evaluator: Option<StalenessTSEvaluator>,
    is: Option<InfoSchemaRef>,
}

impl BaseProcessor {
    /// Go keeps `ctx`, `sctx` and the session's txn manager; the session variables are
    /// passed to each call and the provider is switched by the compile glue (spec §2.7
    /// item 3), so only the prefetched values are kept.
    // go: baseProcessor.init L2 (keeps the prefetched inputs; the session is passed per call)
    pub fn init(&mut self, inputs: StaleReadInputs) {
        self.inputs = inputs;
    }

    // go: baseProcessor.IsStaleness L1
    pub fn is_staleness(&self) -> bool {
        self.ts != 0
    }

    // go: baseProcessor.GetStalenessInfoSchema L1
    pub fn get_staleness_info_schema(&self) -> Option<InfoSchemaRef> {
        self.is.clone()
    }

    // go: baseProcessor.GetStalenessReadTS L1
    pub fn get_staleness_read_ts(&self) -> u64 {
        self.ts
    }

    // go: baseProcessor.GetStalenessTSEvaluatorForPrepare L1
    pub fn get_staleness_ts_evaluator_for_prepare(&self) -> Option<StalenessTSEvaluator> {
        self.ts_evaluator.clone()
    }

    // go: baseProcessor.OnSelectTable L1
    pub fn on_select_table(&mut self, _tn: &TableName) -> Result<(), Error> {
        Err(tidb_base::errors::new("not supported"))
    }

    // go: baseProcessor.OnExecutePrepared L1
    pub fn on_execute_prepared(&mut self, _: Option<&StalenessTSEvaluator>) -> Result<(), Error> {
        Err(tidb_base::errors::new("not supported"))
    }

    // go: baseProcessor.setAsNonStaleRead L1
    fn set_as_non_stale_read(&mut self) -> Result<(), Error> {
        self.set_evaluated_values(0, None, None)
    }

    // go: baseProcessor.setEvaluatedTS L2 (GetSessionSnapshotInfoSchema is prefetched, spec §2.7)
    fn set_evaluated_ts(&mut self, ts: u64) -> Result<(), Error> {
        let is = self.inputs.get_info_schema(ts)?;

        self.set_evaluated_values(ts, Some(is), Some(StalenessTSEvaluator::Constant(ts)))
    }

    /// setEvaluatedTSWithoutEvaluator sets the ts, but not set the evaluator, so it doesn't
    /// affect prepare statement
    // go: baseProcessor.setEvaluatedTSWithoutEvaluator L2 (GetSessionSnapshotInfoSchema is prefetched, spec §2.7)
    fn set_evaluated_ts_without_evaluator(&mut self, ts: u64) -> Result<(), Error> {
        let is = self.inputs.get_info_schema(ts)?;

        self.set_evaluated_values(ts, Some(is), None)
    }

    // go: baseProcessor.setEvaluatedEvaluator L2 (the evaluator's result and GetSessionSnapshotInfoSchema are prefetched, spec §2.7)
    fn set_evaluated_evaluator(&mut self, evaluator: StalenessTSEvaluator) -> Result<(), Error> {
        let ts = StaleReadInputs::get(
            &self.inputs.read_staleness_ts,
            "the tidb_read_staleness timestamp",
        )?;

        let is = self.inputs.get_info_schema(ts)?;

        self.set_evaluated_values(ts, Some(is), Some(evaluator))
    }

    // go: baseProcessor.setEvaluatedValues L1
    fn set_evaluated_values(
        &mut self,
        ts: u64,
        is: Option<InfoSchemaRef>,
        ts_evaluator: Option<StalenessTSEvaluator>,
    ) -> Result<(), Error> {
        if self.evaluated {
            return Err(tidb_base::errors::new("already evaluated"));
        }

        self.ts = ts;
        self.is = is;
        self.evaluated = true;
        self.ts_evaluator = ts_evaluator;
        Ok(())
    }
}

/// The stale read processor (Go `staleReadProcessor`).
#[derive(Default)]
pub struct StaleReadProcessor {
    base: BaseProcessor,
    stmt_ts: u64,
    /// The number of `OnSelectTable` calls so far: the key of the prefetched `AS OF`.
    table_ordinal: usize,
}

/// NewStaleReadProcessor creates a new stale read processor
// go: NewStaleReadProcessor L2 (the session's values are prefetched, spec §2.7)
pub fn new_stale_read_processor(inputs: StaleReadInputs) -> StaleReadProcessor {
    let mut p = StaleReadProcessor::default();
    p.base.init(inputs);
    p
}

impl Processor for StaleReadProcessor {
    // glue: promoted method baseProcessor.IsStaleness
    fn is_staleness(&self) -> bool {
        self.base.is_staleness()
    }
    // glue: promoted method baseProcessor.GetStalenessInfoSchema
    fn get_staleness_info_schema(&self) -> Option<InfoSchemaRef> {
        self.base.get_staleness_info_schema()
    }
    // glue: promoted method baseProcessor.GetStalenessReadTS
    fn get_staleness_read_ts(&self) -> u64 {
        self.base.get_staleness_read_ts()
    }
    // glue: promoted method baseProcessor.GetStalenessTSEvaluatorForPrepare
    fn get_staleness_ts_evaluator_for_prepare(&self) -> Option<StalenessTSEvaluator> {
        self.base.get_staleness_ts_evaluator_for_prepare()
    }

    /// OnSelectTable will be called when process table in select statement
    // go: staleReadProcessor.OnSelectTable L2 (parseAndValidateAsOf is prefetched by table ordinal, spec §2.7)
    fn on_select_table(&mut self, vars: &mut SessionVars, tn: &TableName) -> Result<(), Error> {
        let table_ordinal = self.table_ordinal;
        self.table_ordinal += 1;
        if vars.in_txn() {
            if tn.as_of.is_some() {
                return Err(ErrAsOf.fast_gen_with_cause(go_args![
                    "as of timestamp can't be set in transaction."
                ]));
            }

            if !self.base.evaluated {
                return self.evaluate_from_txn(vars);
            }
            return Ok(());
        }

        // If `stmtAsOfTS` is not 0, it means we use 'select ... from xxx as of timestamp ...'
        let evaluate_ts = StalenessTSEvaluator::AsOf { table_ordinal };
        let stmt_as_of_ts = match tn.as_of.as_deref() {
            None => 0,
            Some(as_of) => self.base.inputs.take_as_of(vars, table_ordinal, as_of)?,
        };

        if self.base.evaluated {
            // If the select statement is related to multi tables, we should guarantee that all tables use the same timestamp
            if self.stmt_ts != stmt_as_of_ts {
                return Err(
                    ErrAsOf.gen_with_stack("can not set different time in the as of", vec![])
                );
            }
            return Ok(());
        }
        self.evaluate_from_stmt_ts_or_sys_variable(vars, stmt_as_of_ts, Some(evaluate_ts))
    }

    // go: staleReadProcessor.OnExecutePreparedStmt L2 (the evaluator's result is prefetched, spec §2.7)
    fn on_execute_prepared_stmt(
        &mut self,
        vars: &mut SessionVars,
        prepared_ts_evaluator: Option<&StalenessTSEvaluator>,
    ) -> Result<(), Error> {
        if self.base.evaluated {
            return Err(tidb_base::errors::new("already evaluated"));
        }

        if vars.in_txn() {
            if prepared_ts_evaluator.is_some() {
                return Err(ErrAsOf.fast_gen_with_cause(go_args![
                    "as of timestamp can't be set in transaction."
                ]));
            }
            return self.evaluate_from_txn(vars);
        }

        let mut stmt_ts = 0;
        if prepared_ts_evaluator.is_some() {
            // If the `preparedTSEvaluator` is not nil, it means the prepared statement is stale read
            stmt_ts = StaleReadInputs::get(
                &self.base.inputs.prepared_ts,
                "the prepared statement's AS OF timestamp",
            )?;
        }
        // When executing a prepared stmt, the stmtTS is calculated once and reused to avoid
        // eval overhead, note it only takes PlanCacheStmt.SnapshotTSEvaluator without
        // overwriting it. the evaluator will be re-calculated in next execution.
        self.evaluate_from_stmt_ts_or_sys_variable(vars, stmt_ts, None)
    }
}

impl StaleReadProcessor {
    // go: staleReadProcessor.evaluateFromTxn L2 (AttachLocalTemporaryTableInfoSchema is the identity: no local temporary tables, D06.4)
    fn evaluate_from_txn(&mut self, vars: &SessionVars) -> Result<(), Error> {
        // sys variables should be ignored when in an explicit transaction
        let txn_ctx = &vars.state.txn_ctx;
        if txn_ctx.is_staleness {
            // It means we meet following case:
            // 1. `start transaction read only as of timestamp ts
            // 2. select or execute statement
            let is = txn_ctx
                .info_schema
                .as_ref()
                .and_then(|is| {
                    is.0.clone()
                        .downcast::<tidb_infoschema::InfoSchemaV2>()
                        .ok()
                })
                .ok_or_else(|| {
                    ErrInternal
                        .gen_with_stack("stale read transaction without an InfoSchema", vec![])
                })?;
            return self
                .base
                .set_evaluated_values(txn_ctx.start_ts, Some(is), None);
        }

        // Don't consider external ts, but just set non-stale read directly,because stepping
        // here means when the transaction begins, the external ts read hasn't been turned on,
        // but it was turned on during the transaction. Ignore it to avoid unexpected stepping
        // back.
        self.base.set_as_non_stale_read()
    }

    // go: staleReadProcessor.evaluateFromStmtTSOrSysVariable L2 (GetSessionSnapshotInfoSchema and getTSFromExternalTS are prefetched, spec §2.7)
    fn evaluate_from_stmt_ts_or_sys_variable(
        &mut self,
        vars: &mut SessionVars,
        stmt_ts: u64,
        evaluator: Option<StalenessTSEvaluator>,
    ) -> Result<(), Error> {
        // If `txnReadTS` is not 0, it means  we meet following situation:
        // set transaction read only as of timestamp ...
        // select from table or execute prepared statement
        let txn_read_ts = TxnReadTS::use_txn_read_ts(vars.state.txn_read_ts.as_mut());
        if txn_read_ts > 0 && stmt_ts > 0 {
            // `as of` and `@@tx_read_ts` cannot be set in the same time
            return Err(ErrAsOf.fast_gen_with_cause(go_args![
                "can't use select as of while already set transaction as of"
            ]));
        }

        if stmt_ts > 0 {
            self.stmt_ts = stmt_ts;
            if let Some(evaluator) = evaluator {
                let is = self.base.inputs.get_info_schema(stmt_ts)?;
                return self
                    .base
                    .set_evaluated_values(stmt_ts, Some(is), Some(evaluator));
            }
            return self.base.set_evaluated_ts(stmt_ts);
        }

        if txn_read_ts > 0 {
            return self.base.set_evaluated_ts(txn_read_ts);
        }

        if let Some(evaluator) = get_ts_evaluator_from_read_staleness(vars) {
            // If both txnReadTS and stmtAsOfTS is empty while the return of
            // getTsEvaluatorFromReadStaleness is not nil, it means we meet following situation:
            // set @@tidb_read_staleness='-5';
            // select from table
            // Then the following select statement should be affected by the tidb_read_staleness in session.
            return self.base.set_evaluated_evaluator(evaluator);
        }

        // getTSFromExternalTS(p.ctx, p.sctx): its condition here, its value prefetched.
        let ts = if vars.enable_external_ts_read && !vars.in_restricted_sql {
            match &self.base.inputs.external_ts {
                Some(ts) => ts.clone(),
                None => return Err(missing_input("the external timestamp")),
            }
        } else {
            Ok(0)
        };
        let ts = ts.map_err(|err| ErrAsOf.fast_gen_with_cause(go_args![err.to_string()]))?;
        if ts > 0 {
            return self.base.set_evaluated_ts_without_evaluator(ts);
        }

        // Otherwise, it means we should not use stale read.
        self.base.set_as_non_stale_read()
    }
}

/// `parseAndValidateAsOf`: the ts of an `AS OF` clause (0 without one), validated against
/// PD. The session calls it before preprocessing (spec §2.7) and for a prepared
/// statement's evaluator.
// go: parseAndValidateAsOf L1 [M-GOCTX]
pub async fn parse_and_validate_as_of(
    ctx: &tidb_kv::Context,
    sctx: &mut dyn StaleReadCtx,
    as_of: Option<&AsOfClause>,
) -> Result<u64, Error> {
    let Some(as_of) = as_of else {
        return Ok(0);
    };

    let ts = calculate_as_of_ts_expr(sctx, &as_of.ts_expr)?;

    tidb_sessionctx::context::validate_snapshot_read_ts(ctx, &*sctx.get_store(), ts, true).await?;

    Ok(ts)
}

// go: getTsEvaluatorFromReadStaleness L1
pub fn get_ts_evaluator_from_read_staleness(vars: &SessionVars) -> Option<StalenessTSEvaluator> {
    let read_staleness = vars.read_staleness;
    if read_staleness == 0 {
        return None;
    }

    Some(StalenessTSEvaluator::ReadStaleness(read_staleness))
}

/// `getTSFromExternalTS`: the external ts when `tidb_enable_external_ts_read` is on (and
/// the statement is not internal), else 0. The session calls it before preprocessing.
// go: getTSFromExternalTS L1 [M-GOCTX]
pub fn get_ts_from_external_ts(vars: &SessionVars) -> Result<u64, Error> {
    if vars.enable_external_ts_read && !vars.in_restricted_sql {
        let external_timestamp = super::util::get_external_timestamp(vars.stmt_ctx())?;
        return Ok(external_timestamp);
    }

    Ok(0)
}

/// GetSessionSnapshotInfoSchema returns the session's information schema with specified ts
// go: GetSessionSnapshotInfoSchema L2 (AttachLocalTemporaryTableInfoSchema is the identity: no local temporary tables, D06.4)
pub fn get_session_snapshot_info_schema(
    sctx: &dyn SessionCtx,
    snapshot_ts: u64,
) -> BoxFuture<'_, Result<InfoSchemaRef, Error>> {
    let is = sctx.get_domain_snapshot_info_schema(snapshot_ts);
    async move {
        let is = is.await?;
        Ok(is)
    }
    .boxed()
}
