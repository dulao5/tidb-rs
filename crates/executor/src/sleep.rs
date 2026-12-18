//! Non-blocking `SLEEP()` execution helpers (`#1270`, D43).
//!
//! - Top-level `SLEEP(arg)` expressions (`SELECT SLEEP(n)`, `SELECT SLEEP(n) FROM t`,
//!   `SET @v = SLEEP(n)`) run on a pure-async Tokio timer (`tokio::time::sleep_until`) paired with
//!   [`KillCancel::cancelled`], taking zero OS blocking threads and waking immediately on `KILL`.
//! - Nested `SLEEP` expressions (`SELECT 1 + SLEEP(n)`, `WHERE SLEEP(n) = 0`, `SET @v = 1 + SLEEP(n)`)
//!   offload synchronous expression evaluation onto `tokio::task::spawn_blocking` so neither
//!   `steal` nor `no-steal` (`current_thread`) workers are ever blocked.

use std::sync::Arc;
use std::time::Duration;

use tidb_base::Error;
use tidb_chunk::chunk::{self, Chunk};
use tidb_expression::builtin_miscellaneous::validate_sleep_arg;
use tidb_expression::chunk_executor::{eval_one_column, eval_one_vec};
use tidb_expression::eval::{RpnProgram, RpnState};
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_expression::util::expr_has_sleep;
use tidb_runtime::cancel::KillCancel;
use tidb_sessionctx::exprctx::EvalContextRef;
use tidb_sessionctx::expropt::SessionVarsPropReader;
use tidb_types::datum::Datum;

/// Pure-async equivalent of Go `doSleep` (`pkg/expression/builtin_miscellaneous_vec.go`).
///
/// Waits on Tokio's timer wheel until `secs` elapses, `cancel` fires, or a 10 ms periodic
/// `handle_sleep_kill()` tick detects a kill / disconnected client (matching Go's 10 ms ticker
/// in `doSleep`, which drives `SQLKiller.HandleSignal()` -> `IsConnectionAlive`). On kill,
/// `vars.handle_sleep_kill()` resets `SQLKiller` when `no_tables && !in_dml` and returns `true`.
/// Takes zero OS threads and works identically on `steal` and `no-steal`.
// glue: pure-async SLEEP timer + KillCancel + 10ms liveness poll (D43, #1270)
pub(crate) async fn async_do_sleep(
    secs: f64,
    eval_ctx: &EvalContextRef,
    cancel: &KillCancel,
) -> Result<bool, Error> {
    if secs <= 0.0 || secs.is_nan() {
        return Ok(false);
    }
    let total = Duration::from_secs_f64(secs.min(1e15));
    let now = tokio::time::Instant::now();
    let deadline = now + total;
    let tick = Duration::from_millis(10);
    let mut ticker = tokio::time::interval_at(now + tick, tick);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if cancel.is_killed()
            && SessionVarsPropReader
                .get_session_vars(&**eval_ctx)?
                .handle_sleep_kill()
        {
            return Ok(true);
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                if SessionVarsPropReader
                    .get_session_vars(&**eval_ctx)?
                    .handle_sleep_kill()
                {
                    return Ok(true);
                }
                // Guard against a race where the watch epoch advanced during reset.
                tokio::task::yield_now().await;
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Ok(false);
            }
            _ = ticker.tick() => {
                if SessionVarsPropReader
                    .get_session_vars(&**eval_ctx)?
                    .handle_sleep_kill()
                {
                    return Ok(true);
                }
            }
        }
    }
}

/// Offloads a synchronous closure containing a nested `SLEEP()` onto Tokio's blocking thread pool
/// so current-thread (`--runtime-topology no-steal`) and multi-thread (`steal`) workers never stall.
// glue: spawn_blocking helper for nested SLEEP expressions (#1270)
pub(crate) async fn spawn_blocking_eval<F, R>(f: F) -> Result<R, Error>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| tidb_base::errors::new(format!("blocking SLEEP evaluation failed: {e}")))
}

/// Evaluates a top-level vectorized `SLEEP(arg)` expression into `output`'s `out_idx` column
/// using [`async_do_sleep`], preserving Go's `builtinSleepSig.vecEvalInt` semantics (argument
/// column evaluated upfront, per-row validation, and `i64s[i..n] = 1` kill short-circuit).
// glue: pure-async vectorized SLEEP evaluation for ProjectionExec (#1270)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn eval_async_sleep_column(
    eval_ctx: &EvalContextRef,
    eval_state: &EvalState,
    rpn: &mut RpnState,
    vec_enabled: bool,
    arg: &ExprRef,
    input: &mut Chunk,
    output: &mut Chunk,
    out_idx: usize,
    cancel: &KillCancel,
) -> Result<(), Error> {
    let _ = SessionVarsPropReader.get_session_vars(&**eval_ctx)?;
    let n = input.num_rows();
    let arg_tp = arg.get_type(&**eval_ctx).into_owned();
    let mut arg_chk = chunk::new(&[arg_tp], n, n.max(1));
    let arg_prog = RpnProgram::compile(arg);

    if expr_has_sleep(arg) {
        let eval_ctx_c = Arc::clone(eval_ctx);
        let eval_state_c = eval_state.clone();
        let arg_c = Arc::clone(arg);
        let mut rpn_owned = std::mem::take(rpn);
        let input_owned = std::mem::take(input);
        let (res, rpn_back, input_back, arg_chk_back) = spawn_blocking_eval(move || {
            let r = if vec_enabled && arg_c.vectorized() {
                eval_one_vec(
                    &*eval_ctx_c,
                    &eval_state_c,
                    &mut rpn_owned,
                    &arg_prog,
                    &arg_c,
                    &input_owned,
                    &mut arg_chk,
                    0,
                )
            } else {
                eval_one_column(
                    &*eval_ctx_c,
                    &eval_state_c,
                    &arg_c,
                    &input_owned,
                    &mut arg_chk,
                    0,
                )
            };
            (r, rpn_owned, input_owned, arg_chk)
        })
        .await?;
        *rpn = rpn_back;
        *input = input_back;
        arg_chk = arg_chk_back;
        res?;
    } else if vec_enabled && arg.vectorized() {
        eval_one_vec(
            &**eval_ctx,
            eval_state,
            rpn,
            &arg_prog,
            arg,
            input,
            &mut arg_chk,
            0,
        )?;
    } else {
        eval_one_column(&**eval_ctx, eval_state, arg, input, &mut arg_chk, 0)?;
    }

    output.column_mut(out_idx).resize_int64(n, false);
    for i in 0..n {
        let arg_val = (!arg_chk.column(0).is_null(i)).then(|| arg_chk.column(0).get_float64(i));
        let Some(secs) = validate_sleep_arg(&**eval_ctx, arg_val)? else {
            continue;
        };
        if async_do_sleep(secs, eval_ctx, cancel).await? {
            let i64s = output.column_mut(out_idx).int64s_mut();
            for slot in &mut i64s[i..n] {
                *slot = 1i64.into();
            }
            return Ok(());
        }
    }
    Ok(())
}

/// Evaluates a top-level non-vectorized `SLEEP(arg)` cell for row `row_idx` into `output`'s
/// `out_idx` column using [`async_do_sleep`]. Caller guarantees `!expr_has_sleep(arg)`.
// glue: pure-async row-by-row SLEEP evaluation for non-vectorizable ProjectionExec (#1270)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn eval_async_sleep_cell(
    eval_ctx: &EvalContextRef,
    eval_state: &EvalState,
    arg: &ExprRef,
    input: &Chunk,
    row_idx: usize,
    output: &mut Chunk,
    out_idx: usize,
    cancel: &KillCancel,
) -> Result<(), Error> {
    let _ = SessionVarsPropReader.get_session_vars(&**eval_ctx)?;
    let val = arg.eval_real(&**eval_ctx, eval_state, input.get_row(row_idx))?;
    let res = match validate_sleep_arg(&**eval_ctx, val)? {
        None => 0i64,
        Some(secs) => i64::from(async_do_sleep(secs, eval_ctx, cancel).await?),
    };
    output.append_int64(out_idx, res);
    Ok(())
}

/// Evaluates a top-level scalar `SLEEP(arg)` with empty input row (used by `SetExecutor` for
/// `SET @v = SLEEP(n)`). Caller guarantees `!expr_has_sleep(arg)`.
// glue: pure-async scalar SLEEP evaluation for SetExecutor (#1270)
pub(crate) async fn eval_async_sleep_scalar(
    eval_ctx: &EvalContextRef,
    arg: &ExprRef,
    cancel: &KillCancel,
) -> Result<Datum, Error> {
    let _ = SessionVarsPropReader.get_session_vars(&**eval_ctx)?;
    let val = arg.eval_real(
        &**eval_ctx,
        &EvalState::default(),
        tidb_chunk::Row::default(),
    )?;
    let res = match validate_sleep_arg(&**eval_ctx, val)? {
        None => 0i64,
        Some(secs) => i64::from(async_do_sleep(secs, eval_ctx, cancel).await?),
    };
    Ok(tidb_types::datum::new_int_datum(res))
}
