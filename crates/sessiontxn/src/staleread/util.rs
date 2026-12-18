//! go-file: pkg/sessiontxn/staleread/util.go
//!
//! The stale read ts calculations. The planner's AST evaluation and the session's
//! expression context are reached through [`StaleReadCtx`] (the session implements it);
//! `ValidateSnapshotReadTS` and the PD reads are async, so the functions that do them are
//! (the D05.4 stale read spec §2.7: the session calls them before the synchronous
//! preprocessor and hands the results to the processor).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::dbterror::plannererrors::ErrAsOf;
use tidb_base::go_args;
use tidb_base::mysql::TypeTimestamp;
use tidb_expression::builtin_time_clock::{
    cal_appropriate_time_pub, get_stmt_min_safe_time, get_stmt_timestamp_tz,
};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_parser::ast::Expr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::context::validate_snapshot_read_ts;
use tidb_sessionctx::stmtctx::{StatementContext, StmtCacheValue, StmtExternalTSCacheKey};
use tidb_sessionctx::variable::go_time_to_ts;
use tidb_sessionctx::variable::hook_state::{GetExternalTimestamp, registered};

use crate::sctx::{SessionCtx, StaleReadCtx};

/// CalculateAsOfTsExpr calculates the TsExpr of AsOfClause to get a StartTS.
// go: CalculateAsOfTsExpr L2 (M-GOCTX; the mockStaleReadTSO failpoint is a test hook, not ported)
pub fn calculate_as_of_ts_expr(sctx: &mut dyn StaleReadCtx, ts_expr: &Expr) -> Result<u64, Error> {
    let oracle = sctx.get_oracle();
    sctx.get_session_vars()
        .stmt_ctx()
        .set_stale_tso_provider_if_not_exist(Box::new(move || {
            // this function accepts a context, but we don't need it when there is a valid
            // cached ts. in most cases, the stale read ts can be calculated from
            // `cached ts + time since cache - staleness`, this can be more accurate than
            // `time.Now() - staleness`, because TiDB's local time can drift.
            oracle.get_stale_timestamp(GlobalTxnScope, 0)
        }));
    let mut ts_val = sctx.eval_ast_expr_with_plan_ctx(ts_expr)?;

    if ts_val.is_null() {
        return Err(ErrAsOf.fast_gen_with_cause(go_args!["as of timestamp cannot be NULL"]));
    }

    let mut to_type_timestamp = FieldType::new(TypeTimestamp);
    // We need at least the millionsecond here, so set fsp to 3.
    to_type_timestamp.set_decimal(3);
    let vars = sctx.get_session_vars();
    let (ts_timestamp, err) = ts_val.convert_to(&vars.stmt_ctx().type_ctx(), &to_type_timestamp);
    err?;
    let (ts_time, err) = ts_timestamp.get_mysql_time().go_time(&vars.location());
    err?;
    Ok(go_time_to_ts(&ts_time))
}

/// CalculateTsWithReadStaleness calculates the TsExpr for readStaleness duration
/// (`read_staleness` is Go's `time.Duration`, nanoseconds).
// go: CalculateTsWithReadStaleness L1 [M-GOCTX]
pub async fn calculate_ts_with_read_staleness(
    ctx: &tidb_kv::Context,
    sctx: &mut dyn StaleReadCtx,
    read_staleness: i64,
) -> Result<u64, Error> {
    let now_val = get_stmt_timestamp_tz(&*sctx.get_expr_ctx().get_eval_ctx())?;
    let ts_val = now_val.add(read_staleness);
    let store = sctx.get_store();
    let vars = sctx.get_session_vars();
    let sc = vars.stmt_ctx();
    let min_safe_ts_val = get_stmt_min_safe_time(vars, Some(&*store), &sc.time_zone());
    let calculated_time = cal_appropriate_time_pub(ts_val, now_val, min_safe_ts_val.clone());
    let read_ts = go_time_to_ts(&calculated_time);
    if calculated_time.after(&min_safe_ts_val) {
        // If the final calculated exceeds the min safe ts, we are not sure whether the ts is
        // safe to read (note that reading with a ts larger than PD's max allocated ts + 1 is
        // unsafe and may break linearizability). So in this case, do an extra check on it.
        validate_snapshot_read_ts(ctx, &*store, read_ts, true).await?;
    }
    Ok(read_ts)
}

/// IsStmtStaleness indicates whether the current statement is staleness or not
// go: IsStmtStaleness L1
pub fn is_stmt_staleness(sctx: &dyn SessionCtx) -> bool {
    sctx.get_session_vars().stmt_ctx().is_staleness
}

/// GetExternalTimestamp returns the external timestamp in cache, or get and store it in
/// cache. (`variable.GetExternalTimestamp` is the synchronous hook the domain registers.)
// go: GetExternalTimestamp L1 [M-GOCTX]
pub fn get_external_timestamp(sc: &StatementContext) -> Result<u64, Error> {
    // Try to get from the stmt cache to make sure this function is deterministic.
    let external_timestamp = sc.get_or_evaluate_stmt_cache(StmtExternalTSCacheKey, || {
        registered(&GetExternalTimestamp)().map(|ts| Arc::new(ts) as StmtCacheValue)
    });

    match external_timestamp {
        Err(err) => Err(ErrAsOf.fast_gen_with_cause(go_args![err.to_string()])),
        Ok(v) => Ok(*v
            .downcast_ref::<u64>()
            .expect("StmtExternalTSCacheKey holds a uint64")),
    }
}
