//! go-file: pkg/store/driver/backoff/backoff.go
//!
//! TiDB's `Backoffer`: client-go's `tikv.Backoffer` with its errors converted to TiDB
//! errors. client-go's backoffer is client-rust's [`tikv_client::Backoff`] time budget (ADR
//! 0008, client-rust#12): one budget of total sleep per read, one curve per kind of error.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use tidb_base::Error;
use tidb_execdetails::clientgo::AtomicExecDetails;
use tidb_kv::Context;
use tidb_runtime::KillCancel;
use tikv_client::metrics::BackoffType;

use super::error::{TiKVError, store_signal_to_error_for_cancel, to_tidb_err};
use crate::copr::tikv::Variables;

/// Backoffer wraps tikv.Backoffer and converts the error which returns by the functions of
/// tikv.Backoffer to tidb error.
pub struct Backoffer {
    b: tikv_client::Backoff,
    /// `tikv.Backoffer`'s context (M-GOCTX).
    ctx: Context,
    /// `tikv.Backoffer`'s vars; `None` is Go's nil.
    vars: Option<Variables>,
    /// Session-level cancellation handle checked during backoff sleeps (N3 §3.3).
    kill_cancel: Option<KillCancel>,
}

/// client-go `retry.NewBackofferWithVars`: the budget is `maxSleep` ms, times
/// `vars.BackoffWeight` when vars is given and the weight is positive.
// go-l3: ADR-0008 client-go config/retry NewBackofferWithVars
pub(crate) fn tikv_new_backoffer_with_vars(
    max_sleep: isize,
    vars: Option<&Variables>,
) -> tikv_client::Backoff {
    let mut max_sleep = max_sleep as i64;
    if let Some(vars) = vars
        && vars.backoff_weight > 0
    {
        max_sleep = max_sleep.wrapping_mul(vars.backoff_weight);
    }
    tikv_client::Backoff::time_budget(max_sleep.max(0) as u64).start()
}

/// NewBackofferWithVars creates a Backoffer with maximum sleep time(in ms) and kv.Variables.
// go: NewBackofferWithVars L1 [M-GOCTX]
pub fn new_backoffer_with_vars(
    ctx: &Context,
    max_sleep: isize,
    vars: Option<&Variables>,
) -> Backoffer {
    let b = tikv_new_backoffer_with_vars(max_sleep, vars);
    let kill_cancel = vars
        .and_then(|v| v.kill_cancel.clone())
        .or_else(|| ctx.kill_cancel().cloned());
    Backoffer {
        b,
        ctx: ctx.clone(),
        vars: vars.cloned(),
        kill_cancel,
    }
}

/// NewBackofferWithTikvBo creates a Backoffer with tikv.Backoffer
// go: NewBackofferWithTikvBo L1 [M-GOCTX]
pub fn new_backoffer_with_tikv_bo(bo: tikv_client::Backoff, ctx: &Context) -> Backoffer {
    Backoffer {
        b: bo,
        ctx: ctx.clone(),
        vars: None,
        kill_cancel: ctx.kill_cancel().cloned(),
    }
}

/// NewBackoffer creates a Backoffer with maximum sleep time(in ms).
// go: NewBackoffer L1 [M-GOCTX]
pub fn new_backoffer(ctx: &Context, max_sleep: isize) -> Backoffer {
    // client-go `tikv.NewBackoffer(ctx, maxSleep)` is NewBackofferWithVars with nil vars.
    let b = tikv_new_backoffer_with_vars(max_sleep, None);
    Backoffer {
        b,
        ctx: ctx.clone(),
        vars: None,
        kill_cancel: ctx.kill_cancel().cloned(),
    }
}

/// Awaits `fut`, returning immediately on [`KillCancel`] trigger by dropping `fut`.
///
/// Callers pin `fut` in-place *after* constructing `scope` (`ExecDetailsScope::new`) and pass
/// `Pin<&mut F>` here so the wrapper future stays O(1)-sized instead of duplicating `F`.
// glue: N3 §3.3 cooperative cancellation of backoff sleeps
async fn run_with_cancel<F>(
    kill_cancel: Option<&KillCancel>,
    scope: &super::ExecDetailsScope<'_>,
    fut: std::pin::Pin<&mut F>,
) -> Result<(), Error>
where
    F: Future<Output = Result<(), tikv_client::Error>>,
{
    match kill_cancel {
        Some(kc) => {
            tokio::select! {
                biased;
                _ = kc.cancelled() => Err(store_signal_to_error_for_cancel(Some(kc), kc.signal())),
                res = scope.run(fut) => res.map_err(|e| to_tidb_err(TiKVError::from(e))),
            }
        }
        None => scope
            .run(fut)
            .await
            .map_err(|e| to_tidb_err(TiKVError::from(e))),
    }
}

impl Backoffer {
    /// TiKVBackoffer returns tikv.Backoffer.
    // go: Backoffer.TiKVBackoffer L1
    pub fn tikv_backoffer(&mut self) -> &mut tikv_client::Backoff {
        &mut self.b
    }

    // glue: resolve ExecDetails target from vars or ctx
    fn exec_details(&self) -> Option<Arc<AtomicExecDetails>> {
        self.vars
            .as_ref()
            .and_then(|v| v.exec_details.clone())
            .or_else(|| self.ctx.exec_details().cloned())
    }

    /// Backoff sleeps a while base on the BackoffConfig and records the error message.
    /// It returns a retryable error if total sleep time exceeds maxSleep.
    // go: Backoffer.Backoff L1
    pub async fn backoff(
        &mut self,
        cfg: BackoffType,
        err: tikv_client::Error,
    ) -> Result<(), Error> {
        let kc = self.kill_cancel.clone();
        let exec_details = self.exec_details();
        let scope = super::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(self.b.backoff(cfg, err));
        run_with_cancel(kc.as_ref(), &scope, fut).await
    }

    /// BackoffWithMaxSleepTxnLockFast sleeps a while for the operation TxnLockFast and records
    /// the error message and never sleep more than maxSleepMs for each sleep.
    // go: Backoffer.BackoffWithMaxSleepTxnLockFast L1
    pub async fn backoff_with_max_sleep_txn_lock_fast(
        &mut self,
        max_sleep_ms: isize,
        err: tikv_client::Error,
    ) -> Result<(), Error> {
        let kc = self.kill_cancel.clone();
        let exec_details = self.exec_details();
        let scope = super::ExecDetailsScope::new(exec_details.as_ref());
        let fut = std::pin::pin!(
            self.b
                .backoff_with_max_sleep_txn_lock_fast(max_sleep_ms.max(0) as u64, err)
        );
        run_with_cancel(kc.as_ref(), &scope, fut).await
    }

    /// GetBackoffTimes returns a map contains backoff time count by type.
    // go: Backoffer.GetBackoffTimes L1
    pub fn get_backoff_times(&self) -> HashMap<String, isize> {
        self.b
            .backoff_times()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v as isize))
            .collect()
    }

    /// GetCtx returns the binded context.
    // go: Backoffer.GetCtx L1 [M-GOCTX]
    pub fn get_ctx(&self) -> &Context {
        &self.ctx
    }

    /// GetVars returns the binded vars.
    // go: Backoffer.GetVars L1
    pub fn get_vars(&self) -> Option<&Variables> {
        self.vars.as_ref()
    }

    /// GetBackoffSleepMS returns a map contains backoff sleep time by type.
    // go: Backoffer.GetBackoffSleepMS L1
    pub fn get_backoff_sleep_ms(&self) -> HashMap<String, isize> {
        self.b
            .backoff_sleep_ms()
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v as isize))
            .collect()
    }

    /// GetTotalSleep returns total sleep time.
    // go: Backoffer.GetTotalSleep L1
    pub fn get_total_sleep(&self) -> isize {
        self.b.total_sleep_ms() as isize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget_ms(mut b: tikv_client::Backoff) -> u128 {
        let mut total = std::time::Duration::ZERO;
        while let Some(d) = b.next_delay_duration() {
            total += d;
        }
        total.as_millis()
    }

    /// The weight multiplies the budget (client-go `NewBackofferWithVars`); without vars or
    /// with a non-positive weight it does not.
    #[test]
    fn budget_follows_the_weight() {
        let ctx = Context::background();
        let two = Variables::default();
        let b = new_backoffer_with_vars(&ctx, 20_000, Some(&two));
        assert!((38_000..=42_000).contains(&budget_ms(b.b)));
        let b = new_backoffer(&ctx, 20_000);
        assert!((18_000..=22_000).contains(&budget_ms(b.b)));
        let zero = Variables {
            backoff_weight: 0,
            ..Variables::default()
        };
        let b = new_backoffer_with_vars(&ctx, 20_000, Some(&zero));
        assert!((18_000..=22_000).contains(&budget_ms(b.b)));
        assert_eq!(new_backoffer(&ctx, 1).get_total_sleep(), 0);
    }

    #[tokio::test]
    async fn kill_cancel_aborts_backoff_sleep() {
        use std::sync::Arc;
        use tidb_memory::sqlkiller::SqlKiller;
        let killer = SqlKiller::new();
        let kc = KillCancel::new(killer.signal_handle());
        let k2 = Arc::clone(&killer);
        let kc2 = kc.clone();
        killer.set_on_kill(Some(Box::new(move || kc2.notify())));
        let ctx = Context::background().with_kill_cancel(kc);
        let mut b = new_backoffer(&ctx, 60_000);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            k2.send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
        });
        let start = std::time::Instant::now();
        let mut err = None;
        for _ in 0..16 {
            if let Err(e) = b
                .backoff_with_max_sleep_txn_lock_fast(
                    5_000,
                    tikv_client::Error::StringError("locked".into()),
                )
                .await
            {
                err = Some(e);
                break;
            }
        }
        let err = err.expect("backoff loop must be interrupted by KillCancel");
        assert_eq!(err.code(), tidb_base::errno::ErrQueryInterrupted as isize);
        assert!(start.elapsed() < std::time::Duration::from_secs(2));
    }

    #[tokio::test]
    async fn exhaustion_is_a_tidb_error() {
        // A budget of 1 ms: the first backoff sleeps (2 ms, regionMiss), the second finds the
        // budget spent (client-go checks before sleeping; a budget of 0 is unlimited).
        let mut b = new_backoffer(&Context::background(), 1);
        b.backoff(
            BackoffType::RegionMiss,
            tikv_client::Error::StringError("x".into()),
        )
        .await
        .unwrap();
        assert!(b.get_total_sleep() > 0);
        let err = b
            .backoff(
                BackoffType::RegionMiss,
                tikv_client::Error::StringError("x".into()),
            )
            .await
            .unwrap_err();
        assert!(super::super::error::ErrRegionUnavailable.equal(&err));
    }

    #[tokio::test]
    async fn pd_rpc_backoff_maps_to_pd_timeout_and_registers_scan_metrics() {
        tikv_client::metrics::register();
        let mut b = new_backoffer(&Context::background(), 1);
        b.backoff(
            BackoffType::PdRpc,
            tikv_client::Error::StringError("pd unavailable".into()),
        )
        .await
        .unwrap();
        assert!(b.get_total_sleep() >= 250);
        let err = b
            .backoff(
                BackoffType::PdRpc,
                tikv_client::Error::StringError("pd unavailable".into()),
            )
            .await
            .unwrap_err();
        assert!(super::super::error::ErrPDServerTimeout.equal(&err));
        assert_eq!(err.code(), tidb_base::errno::ErrPDServerTimeout as isize);

        let text = tidb_metrics::gather_text();
        for want in [
            r#"tidb_tikvclient_backoff_seconds_count{type="pdRPC"}"#,
            r#"tidb_tikvclient_region_cache_operations_total{result="ok",type="scan_regions"}"#,
            r#"tidb_tikvclient_region_cache_operations_total{result="ok",type="batch_scan_regions"}"#,
            r#"tidb_tikvclient_load_region_cache_seconds_count{type="scan_regions"}"#,
            r#"tidb_tikvclient_load_region_cache_seconds_count{type="batch_scan_regions"}"#,
            r#"pd_client_cmd_handle_cmds_duration_seconds_count{type="scan_regions"}"#,
            r#"pd_client_cmd_handle_cmds_duration_seconds_count{type="batch_scan_regions"}"#,
        ] {
            assert!(text.contains(want), "missing {want}");
        }
    }

    #[tokio::test]
    async fn run_with_cancel_maps_all_five_signals_via_store_error() {
        use std::sync::Arc;
        use tidb_memory::sqlkiller::{
            MaxExecTimeExceeded, QueryInterrupted, QueryMemoryExceeded, RunawayQueryExceeded,
            ServerMemoryExceeded, SqlKiller,
        };
        let expected = [
            (
                QueryInterrupted,
                "[tikv:1317]Query execution was interrupted",
            ),
            (
                MaxExecTimeExceeded,
                "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded",
            ),
            (
                QueryMemoryExceeded,
                "[executor:8175]Your query has been cancelled due to exceeding the allowed memory limit for a single SQL query. Please try narrowing your query scope or increase the tidb_mem_quota_query limit and try again.[conn=-1]",
            ),
            (
                ServerMemoryExceeded,
                "[executor:8176]Your query has been cancelled due to exceeding the allowed memory limit for the tidb-server instance and this query is currently using the most memory. Please try narrowing your query scope or increase the tidb_server_memory_limit and try again.[conn=-1]",
            ),
            (
                RunawayQueryExceeded,
                "[executor:8253]Query execution was interrupted, identified as runaway query [exceed tidb side]",
            ),
        ];
        for (sig, exp) in expected {
            let killer = Arc::new(SqlKiller::new());
            let kc = KillCancel::new(killer.signal_handle());
            killer.send_kill_signal(sig);
            let scope = crate::driver::ExecDetailsScope::new(None);
            let pending = std::pin::pin!(std::future::pending());
            let err = run_with_cancel(Some(&kc), &scope, pending)
                .await
                .unwrap_err();
            assert_eq!(err.to_string(), exp, "signal {sig}");
        }
    }

    #[tokio::test]
    async fn backoffer_records_backoff_times_and_sleep_ms_by_go_config_name() {
        let mut b = new_backoffer(&Context::background(), 10_000);
        b.backoff(
            BackoffType::RegionMiss,
            tikv_client::Error::StringError("epoch".into()),
        )
        .await
        .unwrap();
        b.backoff_with_max_sleep_txn_lock_fast(5, tikv_client::Error::StringError("locked".into()))
            .await
            .unwrap();

        let times = b.get_backoff_times();
        assert_eq!(times.get("regionMiss"), Some(&1), "backoff_times={times:?}");
        assert_eq!(
            times.get("txnLockFast"),
            Some(&1),
            "backoff_times={times:?}"
        );

        let sleep_ms = b.get_backoff_sleep_ms();
        let rm_ms = sleep_ms.get("regionMiss").copied().unwrap_or(0);
        let lf_ms = sleep_ms.get("txnLockFast").copied().unwrap_or(0);
        assert!(rm_ms > 0, "regionMiss sleep_ms={sleep_ms:?}");
        assert!(lf_ms > 0, "txnLockFast sleep_ms={sleep_ms:?}");
        assert_eq!(rm_ms + lf_ms, b.get_total_sleep());
    }
}
