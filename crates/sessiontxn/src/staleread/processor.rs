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

/// Where the processor (and the prefetch that mirrors it) asks for a value: an
/// `OnSelectTable` call on a table name, or the `OnExecutePreparedStmt` call. A prefetched
/// value carries the site it was evaluated at; the processor takes it only at the same
/// site, so a value is used exactly where Go evaluates it (spec §2.7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessorSite {
    /// The `OnSelectTable` call with this ordinal on the table name node at `node` (its
    /// address in the AST the preprocessor walks: a copy of the AST is another node).
    Table { ordinal: usize, node: usize },
    /// The `OnExecutePreparedStmt` call.
    Execute,
}

impl ProcessorSite {
    /// The site of the `OnSelectTable` call with `ordinal` on `tn`.
    // glue: the address of a table name node in the walked AST
    pub fn table(ordinal: usize, tn: &TableName) -> ProcessorSite {
        ProcessorSite::Table {
            ordinal,
            node: std::ptr::from_ref(tn) as usize,
        }
    }
}

/// A prefetched evaluation: its result and the warnings it produced (appended to the
/// statement when the processor takes the value, so an evaluation Go never reaches adds
/// none).
#[derive(Clone)]
struct Evaluated {
    site: ProcessorSite,
    ts: Result<u64, Error>,
    warnings: Vec<SQLWarn>,
}

/// The values the session evaluated for one processor (one `Preprocess` call) before
/// compiling (spec §2.7 item 1), each with the site where Go evaluates it.
/// [`prefetch_stale_read_inputs`] fills it; the setters are its building blocks. A clone
/// hands the same values to a repeated compile of the same statement (the session's internal
/// compile retries, which Go does not have: Go preprocesses the statement once).
#[derive(Clone, Default)]
pub struct StaleReadInputs {
    as_of: HashMap<usize, Evaluated>,
    read_staleness_ts: Option<Evaluated>,
    external_ts: Option<(ProcessorSite, Result<u64, Error>)>,
    prepared_ts: Option<Evaluated>,
    info_schemas: HashMap<u64, Result<InfoSchemaRef, Error>>,
}

// glue: the prefetched values of the processor's I/O calls (D05.4 stale read spec §2.7)
impl StaleReadInputs {
    /// `parseAndValidateAsOf` of the `AS OF` of the table name `tn`, the `OnSelectTable`
    /// call with `table_ordinal`, and its warnings.
    // glue: prefetched parseAndValidateAsOf
    pub fn set_as_of(
        &mut self,
        table_ordinal: usize,
        tn: &TableName,
        ts: Result<u64, Error>,
        warnings: Vec<SQLWarn>,
    ) {
        let site = ProcessorSite::table(table_ordinal, tn);
        self.as_of
            .insert(table_ordinal, Evaluated { site, ts, warnings });
    }

    /// The `tidb_read_staleness` evaluator's result (`CalculateTsWithReadStaleness`) at
    /// `site`, and its warnings.
    // glue: prefetched getTsEvaluatorFromReadStaleness evaluator call
    pub fn set_read_staleness_ts(
        &mut self,
        site: ProcessorSite,
        ts: Result<u64, Error>,
        warnings: Vec<SQLWarn>,
    ) {
        self.read_staleness_ts = Some(Evaluated { site, ts, warnings });
    }

    /// `GetExternalTimestamp` of the statement at `site` (it adds no warning).
    // glue: prefetched getTSFromExternalTS
    pub fn set_external_ts(&mut self, site: ProcessorSite, ts: Result<u64, Error>) {
        self.external_ts = Some((site, ts));
    }

    /// The prepared statement's `SnapshotTSEvaluator` result at `EXECUTE` and the warnings
    /// its evaluation produced (an `AS OF` evaluator evaluates the expression again).
    // glue: prefetched preparedTSEvaluator call
    pub fn set_prepared_ts(&mut self, ts: Result<u64, Error>, warnings: Vec<SQLWarn>) {
        self.prepared_ts = Some(Evaluated {
            site: ProcessorSite::Execute,
            ts,
            warnings,
        });
    }

    /// `GetSessionSnapshotInfoSchema(sctx, ts)`.
    // glue: prefetched GetSessionSnapshotInfoSchema
    pub fn set_info_schema(&mut self, ts: u64, is: Result<InfoSchemaRef, Error>) {
        self.info_schemas.insert(ts, is);
    }

    /// Takes an evaluation made at `site`: its warnings go to the statement now.
    // glue: consume a prefetched evaluation at its site
    fn take(
        slot: Option<Evaluated>,
        vars: &SessionVars,
        site: ProcessorSite,
        what: &str,
    ) -> Result<u64, Error> {
        match slot {
            Some(e) if e.site == site => {
                vars.stmt_ctx().append_warnings(&e.warnings);
                e.ts
            }
            _ => Err(missing_input(what)),
        }
    }

    // glue: consume the AS OF entry of a table name
    fn take_as_of(
        &mut self,
        vars: &SessionVars,
        table_ordinal: usize,
        tn: &TableName,
    ) -> Result<u64, Error> {
        let slot = self.as_of.remove(&table_ordinal);
        Self::take(
            slot,
            vars,
            ProcessorSite::table(table_ordinal, tn),
            "the AS OF timestamp of a table name",
        )
    }

    /// The InfoSchemas loaded at the stale read ts (the session loads the statement's tables
    /// into them before planning: the planner's table lookups do not read TiKV).
    // glue: the prefetched InfoSchemas
    pub fn info_schemas(&self) -> impl Iterator<Item = &InfoSchemaRef> {
        self.info_schemas.values().filter_map(|is| is.as_ref().ok())
    }

    /// Whether nothing was evaluated (the processor needs no value: a statement that is not
    /// a stale read).
    // glue: an empty prefetch
    pub fn is_empty(&self) -> bool {
        self.as_of.is_empty()
            && self.read_staleness_ts.is_none()
            && self.external_ts.is_none()
            && self.prepared_ts.is_none()
            && self.info_schemas.is_empty()
    }

    // glue: read the InfoSchema at a ts
    fn get_info_schema(&self, ts: u64) -> Result<InfoSchemaRef, Error> {
        self.info_schemas
            .get(&ts)
            .cloned()
            .unwrap_or_else(|| Err(missing_input("the InfoSchema at the stale read ts")))
    }
}

/// The message of [`missing_input`].
const MISSING_INPUT_FORMAT: &str = "stale read: %s was not evaluated before preprocessing";

/// The processor needs a value the session did not evaluate: a defect of the prefetch,
/// reported as an internal error (never a fallback to a normal read).
// glue: D05.4 stale read spec §2.7 item 1 (missing prefetched value)
fn missing_input(what: &str) -> Error {
    ErrInternal.gen_with_stack(MISSING_INPUT_FORMAT, go_args![what.to_owned()])
}

/// Whether `err` is the processor's "not evaluated before preprocessing" error: the plan
/// cache's second `Preprocess` of a prepared statement (whether it runs is decided while
/// planning) asks the session for its prefetch with it (spec §2.7 item 1).
// glue: D05.4 stale read spec §2.7 (recognize a missing prefetched value)
pub fn is_missing_stale_read_input(err: &Error) -> bool {
    let (prefix, suffix) = MISSING_INPUT_FORMAT
        .split_once("%s")
        .expect("the format has one verb");
    ErrInternal.equal(err) && {
        let msg = err.get_msg();
        msg.starts_with(prefix.as_bytes()) && msg.ends_with(suffix.as_bytes())
    }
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

    /// The evaluator is `getTsEvaluatorFromReadStaleness`'s: its call is the prefetched
    /// `tidb_read_staleness` ts evaluated at this `site` (with its warnings).
    // go: baseProcessor.setEvaluatedEvaluator L2 (the evaluator's result and GetSessionSnapshotInfoSchema are prefetched, spec §2.7)
    fn set_evaluated_evaluator(
        &mut self,
        vars: &SessionVars,
        site: ProcessorSite,
        evaluator: StalenessTSEvaluator,
    ) -> Result<(), Error> {
        let ts = StaleReadInputs::take(
            self.inputs.read_staleness_ts.take(),
            vars,
            site,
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
            Some(_) => self.base.inputs.take_as_of(vars, table_ordinal, tn)?,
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
        self.evaluate_from_stmt_ts_or_sys_variable(
            vars,
            ProcessorSite::table(table_ordinal, tn),
            stmt_as_of_ts,
            Some(evaluate_ts),
        )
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
            stmt_ts = StaleReadInputs::take(
                self.base.inputs.prepared_ts.take(),
                vars,
                ProcessorSite::Execute,
                "the prepared statement's AS OF timestamp",
            )?;
        }
        // When executing a prepared stmt, the stmtTS is calculated once and reused to avoid
        // eval overhead, note it only takes PlanCacheStmt.SnapshotTSEvaluator without
        // overwriting it. the evaluator will be re-calculated in next execution.
        self.evaluate_from_stmt_ts_or_sys_variable(vars, ProcessorSite::Execute, stmt_ts, None)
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

    /// `site` is the call that evaluates (Go evaluates the session's sources here).
    // go: staleReadProcessor.evaluateFromStmtTSOrSysVariable L2 (GetSessionSnapshotInfoSchema and getTSFromExternalTS are prefetched, spec §2.7)
    fn evaluate_from_stmt_ts_or_sys_variable(
        &mut self,
        vars: &mut SessionVars,
        site: ProcessorSite,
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
            return self.base.set_evaluated_evaluator(vars, site, evaluator);
        }

        // getTSFromExternalTS(p.ctx, p.sctx): its condition here, its value prefetched.
        let ts = if vars.enable_external_ts_read && !vars.in_restricted_sql {
            match self.base.inputs.external_ts.take() {
                Some((at, ts)) if at == site => ts,
                _ => return Err(missing_input("the external timestamp")),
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

/// The processor calls of one `Preprocess` run, as the session hands them to
/// [`prefetch_stale_read_inputs`] (spec §2.7).
pub enum ProcessorCalls<'a> {
    /// The `OnSelectTable` calls in the preprocessor's walk order, on the table name nodes
    /// of the AST the preprocessor walks (not a copy: the processor checks the nodes).
    SelectTables(Vec<&'a TableName>),
    /// The `OnExecutePreparedStmt(prepared.SnapshotTSEvaluator)` call; `as_of` is the `AS OF`
    /// clause an [`StalenessTSEvaluator::AsOf`] evaluator refers to (in the prepared AST).
    ExecutePrepared {
        evaluator: Option<StalenessTSEvaluator>,
        as_of: Option<&'a AsOfClause>,
    },
}

/// The processor's state that decides what it evaluates next (the prefetch's mirror of
/// `baseProcessor.evaluated` and `staleReadProcessor.stmtTS`).
#[derive(Default)]
struct PrefetchState {
    evaluated: bool,
    stmt_ts: u64,
}

/// The warnings appended to the statement since it had `before`, taken back: they belong
/// to the prefetched value and are appended again when the processor takes it.
// glue: D05.4 stale read spec §2.7 item 1 (warnings kept with the prefetched value)
fn take_warnings(sctx: &dyn StaleReadCtx, before: u16) -> Vec<SQLWarn> {
    sctx.get_session_vars()
        .stmt_ctx()
        .truncate_warnings(i64::from(before))
}

/// The prefetch (spec §2.7): runs the decisions of [`StaleReadProcessor`] over `calls` and
/// evaluates every value the processor will take, **at the call where Go evaluates it and
/// only there**: an `AS OF` at its table name (every table name outside a transaction, as
/// `OnSelectTable` does); `tx_read_ts` / `tidb_read_staleness` / the external ts at the first
/// `OnSelectTable` (or the `OnExecutePreparedStmt`) outside a transaction, in that order and
/// only when the earlier sources are absent; the prepared evaluator only outside a
/// transaction (inside one Go returns 8135 without calling it); the InfoSchema at each ts
/// the processor selects. It stops where the processor returns an error: Go's preprocessor
/// stops walking there, so nothing after it is evaluated. The evaluations run in this order
/// on the statement's own context, so the statement caches they fill (the statement time,
/// the stale TSO, the external ts) hold what they hold in Go at each point.
// glue: D05.4 stale read spec §2.7 (async prefetch of the processor's I/O)
pub async fn prefetch_stale_read_inputs(
    ctx: &tidb_kv::Context,
    sctx: &mut dyn StaleReadCtx,
    calls: ProcessorCalls<'_>,
) -> StaleReadInputs {
    let mut inputs = StaleReadInputs::default();
    let mut state = PrefetchState::default();
    // sys variables should be ignored when in an explicit transaction: `evaluateFromTxn`
    // reads the transaction context, and an `AS OF` (or a prepared evaluator) is 8135
    // before anything is evaluated.
    if sctx.get_session_vars().in_txn() {
        return inputs;
    }
    match calls {
        ProcessorCalls::SelectTables(tables) => {
            for (ordinal, tn) in tables.into_iter().enumerate() {
                let site = ProcessorSite::table(ordinal, tn);
                let mut stmt_as_of_ts = 0;
                if let Some(as_of) = tn.as_of.as_deref() {
                    let before = sctx.get_session_vars().stmt_ctx().warning_count();
                    let ts = parse_and_validate_as_of(ctx, &mut *sctx, Some(as_of)).await;
                    let warnings = take_warnings(&*sctx, before);
                    inputs.set_as_of(ordinal, tn, ts.clone(), warnings);
                    match ts {
                        Ok(ts) => stmt_as_of_ts = ts,
                        Err(_) => return inputs,
                    }
                }
                if state.evaluated {
                    // If the select statement is related to multi tables, the processor
                    // fails on a different timestamp: Go stops there.
                    if state.stmt_ts != stmt_as_of_ts {
                        return inputs;
                    }
                    continue;
                }
                state.evaluated = true;
                if !prefetch_from_stmt_ts_or_sys_variable(
                    ctx,
                    sctx,
                    &mut inputs,
                    &mut state,
                    site,
                    stmt_as_of_ts,
                )
                .await
                {
                    return inputs;
                }
            }
        }
        ProcessorCalls::ExecutePrepared { evaluator, as_of } => {
            let mut stmt_ts = 0;
            if let Some(evaluator) = evaluator {
                let before = sctx.get_session_vars().stmt_ctx().warning_count();
                let ts = evaluator.evaluate(ctx, &mut *sctx, as_of).await;
                let warnings = take_warnings(&*sctx, before);
                inputs.set_prepared_ts(ts.clone(), warnings);
                match ts {
                    Ok(ts) => stmt_ts = ts,
                    Err(_) => return inputs,
                }
            }
            state.evaluated = true;
            prefetch_from_stmt_ts_or_sys_variable(
                ctx,
                sctx,
                &mut inputs,
                &mut state,
                ProcessorSite::Execute,
                stmt_ts,
            )
            .await;
        }
    }
    inputs
}

/// The prefetch's `evaluateFromStmtTSOrSysVariable`: evaluates the source the processor
/// will select at `site` and the InfoSchema at its ts. `false` when the processor fails here.
// glue: D05.4 stale read spec §2.7 (mirror of evaluateFromStmtTSOrSysVariable)
async fn prefetch_from_stmt_ts_or_sys_variable(
    ctx: &tidb_kv::Context,
    sctx: &mut dyn StaleReadCtx,
    inputs: &mut StaleReadInputs,
    state: &mut PrefetchState,
    site: ProcessorSite,
    stmt_ts: u64,
) -> bool {
    // The processor consumes `tx_read_ts` here (`UseTxnReadTS`); the prefetch only reads it.
    let txn_read_ts = sctx
        .get_session_vars()
        .state
        .txn_read_ts
        .as_ref()
        .map_or(0, TxnReadTS::peak_txn_read_ts);
    if txn_read_ts > 0 && stmt_ts > 0 {
        return false;
    }
    let ts = if stmt_ts > 0 {
        state.stmt_ts = stmt_ts;
        stmt_ts
    } else if txn_read_ts > 0 {
        txn_read_ts
    } else if get_ts_evaluator_from_read_staleness(sctx.get_session_vars()).is_some() {
        let read_staleness = sctx.get_session_vars().read_staleness;
        let before = sctx.get_session_vars().stmt_ctx().warning_count();
        let ts = calculate_ts_with_read_staleness(ctx, &mut *sctx, read_staleness).await;
        let warnings = take_warnings(&*sctx, before);
        inputs.set_read_staleness_ts(site, ts.clone(), warnings);
        match ts {
            Ok(ts) => ts,
            Err(_) => return false,
        }
    } else {
        let vars = sctx.get_session_vars();
        if !(vars.enable_external_ts_read && !vars.in_restricted_sql) {
            return true;
        }
        let ts = get_ts_from_external_ts(vars);
        inputs.set_external_ts(site, ts.clone());
        match ts {
            Ok(0) => return true,
            Ok(ts) => ts,
            Err(_) => return false,
        }
    };
    let is = get_session_snapshot_info_schema(&*sctx, ts).await;
    let ok = is.is_ok();
    inputs.set_info_schema(ts, is);
    ok
}
