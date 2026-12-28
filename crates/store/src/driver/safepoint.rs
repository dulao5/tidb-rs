//! Client-side GC safe point cache (`client-go/tikv/safepoint.go` & `CheckVisibility`, ADR 0008).
//!
//! TiDB / read-only nodes cache `/tidb/store/gcworker/saved_safe_point` from PD's etcd every
//! [`GC_SAFE_POINT_UPDATE_INTERVAL`] (`10s`, or [`GC_SAFE_POINT_QUICK_REPEAT_INTERVAL`] `1s` on
//! error). Snapshot reads call [`SafePointCache::check_visibility`] to reject stale snapshots
//! with `ErrGCTooEarly` (9006) once GC passes `start_ts`, or `ErrPDServerTimeout` (9001) if
//! the cache has not been refreshed within [`GC_SAFE_POINT_CACHE_INTERVAL`] minus
//! [`GC_CPU_TIME_INACCURACY_BOUND`] (`99s`).
//!
//! Keeping this cache in `tidb-store` (rank 11) lets both [`crate::driver`] and
//! [`crate::copr::client_rust`] check visibility locally while the optional `etcd` feature
//! drives the periodic background refresh on `ControlRuntime`.

use std::time::{Duration, Instant};

#[cfg(feature = "etcd")]
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::gofmt::Arg;

use crate::driver::error::{ErrGCTooEarly, ErrPDServerTimeout};

/// Drops the background GC safe-point checker when the owning [`crate::driver::TikvStore`] drops.
pub(crate) struct SafePointCheckerGuard {
    #[cfg_attr(not(feature = "etcd"), allow(dead_code))]
    stop: tokio::sync::watch::Sender<bool>,
}

impl Drop for SafePointCheckerGuard {
    // glue: signal background safe-point etcd checker task to stop on store drop
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

#[cfg(feature = "etcd")]
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(feature = "etcd")]
// glue: connects to PD embedded etcd for GC safe-point polling
async fn connect_etcd(
    pd_endpoints: &[String],
    tls: Option<&tidb_kv::kv::TlsConfig>,
) -> std::result::Result<etcd_client::Client, String> {
    let cfg = tidb_base::config::get_global_config_arc();
    crate::etcd::connect_etcd_with_config(pd_endpoints, &cfg, tls.cloned(), ETCD_OP_TIMEOUT, None)
        .await
        .map_err(|e| e.to_string())
}

#[cfg(feature = "etcd")]
// glue: reads /tidb/store/gcworker/saved_safe_point once from PD etcd
async fn load_safe_point_once(etcd: &mut etcd_client::Client) -> std::result::Result<u64, String> {
    let resp = tokio::time::timeout(ETCD_OP_TIMEOUT, etcd.get(GC_SAVED_SAFE_POINT, None))
        .await
        .map_err(|_| "etcd get saved_safe_point timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let Some(kv) = resp.kvs().first() else {
        return Ok(0);
    };
    let s = std::str::from_utf8(kv.value())
        .map_err(|e| format!("invalid utf-8 in saved_safe_point: {e}"))?;
    if s.is_empty() {
        return Ok(0);
    }
    s.parse::<u64>()
        .map_err(|e| format!("invalid saved_safe_point {s:?}: {e}"))
}

#[cfg(feature = "etcd")]
// glue: background periodic GC safe-point refresh loop running on ControlRuntime
async fn run_safe_point_checker(
    pd_endpoints: Vec<String>,
    tls: Option<tidb_kv::kv::TlsConfig>,
    mut etcd: Option<etcd_client::Client>,
    safe_point: Weak<SafePointCache>,
    mut stop: tokio::sync::watch::Receiver<bool>,
    mut delay: Duration,
) {
    loop {
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = stop.changed() => break,
        }
        if *stop.borrow() {
            break;
        }
        let Some(cache) = safe_point.upgrade() else {
            break;
        };
        let sp_cached_time = Instant::now();
        if etcd.is_none() {
            match connect_etcd(&pd_endpoints, tls.as_ref()).await {
                Ok(cli) => etcd = Some(cli),
                Err(err_str) => {
                    tidb_base::log_error!(
                        "fail to load safepoint from pd",
                        "error" => err_str.as_str(),
                    );
                    delay = GC_SAFE_POINT_QUICK_REPEAT_INTERVAL;
                    continue;
                }
            }
        }
        let res = match etcd.as_mut() {
            Some(cli) => load_safe_point_once(cli).await,
            None => unreachable!(),
        };
        match res {
            Ok(sp) => {
                cache.update(sp, sp_cached_time);
                delay = GC_SAFE_POINT_UPDATE_INTERVAL;
            }
            Err(err_str) => {
                tidb_base::log_error!(
                    "fail to load safepoint from pd",
                    "error" => err_str.as_str(),
                );
                etcd = None;
                delay = GC_SAFE_POINT_QUICK_REPEAT_INTERVAL;
            }
        }
    }
}

/// Performs the initial best-effort GC safe-point fetch from PD's embedded etcd and starts the
/// background refresh loop on `ctrl_handle` (when supplied) so tonic HTTP/2 I/O stays isolated on
/// `ControlRuntime`.
#[cfg(feature = "etcd")]
// glue: initializes SafePointCache from PD etcd and spawns periodic refresher on ControlRuntime
pub(crate) async fn start_safe_point_checker(
    pd_endpoints: Vec<String>,
    tls: Option<tidb_kv::kv::TlsConfig>,
    safe_point: Arc<SafePointCache>,
    ctrl_handle: Option<tokio::runtime::Handle>,
) -> Result<Option<Arc<SafePointCheckerGuard>>, Error> {
    if pd_endpoints.is_empty() {
        return Ok(None);
    }
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let sp_for_init = Arc::clone(&safe_point);
    let endpoints_for_init = pd_endpoints.clone();
    let tls_for_init = tls.clone();
    let init_and_spawn = async move {
        let mut etcd = None;
        let mut initial_ok = false;
        match connect_etcd(&endpoints_for_init, tls_for_init.as_ref()).await {
            Ok(mut cli) => {
                match load_safe_point_once(&mut cli).await {
                    Ok(sp) => {
                        sp_for_init.update(sp, Instant::now());
                        initial_ok = true;
                    }
                    Err(err_str) => {
                        tidb_base::log_warn!(
                            "initial GC safe point load failed; retrying in background",
                            "error" => err_str.as_str(),
                        );
                    }
                }
                etcd = Some(cli);
            }
            Err(err_str) => {
                tidb_base::log_warn!(
                    "connecting to PD etcd for safe point failed; retrying in background",
                    "error" => err_str.as_str(),
                );
            }
        }
        let delay = if initial_ok {
            GC_SAFE_POINT_UPDATE_INTERVAL
        } else {
            GC_SAFE_POINT_QUICK_REPEAT_INTERVAL
        };
        (etcd, delay)
    };
    if let Some(ref handle) = ctrl_handle {
        // Connect etcd on `ctrl_handle` so tonic's HTTP/2 driver and socket reactor live on
        // `ControlRuntime`, never on `ExecPool`.
        let (etcd, delay) = handle.spawn(init_and_spawn).await.map_err(|e| {
            crate::driver::error::to_tidb_err(crate::driver::error::TiKVError::from(
                tikv_client::Error::JoinError(e),
            ))
        })?;
        handle.spawn(run_safe_point_checker(
            pd_endpoints,
            tls,
            etcd,
            Arc::downgrade(&safe_point),
            stop_rx,
            delay,
        ));
    } else {
        let (etcd, delay) = init_and_spawn.await;
        tokio::spawn(run_safe_point_checker(
            pd_endpoints,
            tls,
            etcd,
            Arc::downgrade(&safe_point),
            stop_rx,
            delay,
        ));
    }
    Ok(Some(Arc::new(SafePointCheckerGuard { stop: stop_tx })))
}

/// etcd key where Go TiDB's GC worker persists the current safe point
/// (`client-go/tikv/safepoint.go`).
pub const GC_SAVED_SAFE_POINT: &str = "/tidb/store/gcworker/saved_safe_point";

/// Safe point cache expiry window (`client-go/tikv/safepoint.go`: `GcSafePointCacheInterval`).
pub const GC_SAFE_POINT_CACHE_INTERVAL: Duration = Duration::from_secs(100);

/// CPU/clock inaccuracy safety margin subtracted from [`GC_SAFE_POINT_CACHE_INTERVAL`]
/// (`client-go/tikv/safepoint.go`: `gcCPUTimeInaccuracyBound`).
pub const GC_CPU_TIME_INACCURACY_BOUND: Duration = Duration::from_secs(1);

/// Normal background refresh period (`client-go/tikv/safepoint.go`: `gcSafePointUpdateInterval`).
pub const GC_SAFE_POINT_UPDATE_INTERVAL: Duration = Duration::from_secs(10);

/// Retry delay after a failed safe point load (`client-go/tikv/safepoint.go`: `gcSafePointQuickRepeatInterval`).
pub const GC_SAFE_POINT_QUICK_REPEAT_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug)]
struct SafePointState {
    safe_point: u64,
    updated_at: Instant,
}

/// Thread-safe cache of the cluster's GC safe point timestamp and last refresh instant.
#[derive(Debug)]
pub struct SafePointCache {
    state: Mutex<SafePointState>,
}

impl Default for SafePointCache {
    // glue: Rust Default impl delegating to SafePointCache::new
    fn default() -> Self {
        Self::new()
    }
}

impl SafePointCache {
    /// Initializes an empty safe point cache (`safe_point = 0`, `updated_at = now`),
    /// matching `client-go/tikv/kv.go`.
    // go-l3: ADR-0008 client-go tikv NewKVStore safePoint init
    pub fn new() -> Self {
        Self {
            state: Mutex::new(SafePointState {
                safe_point: 0,
                updated_at: Instant::now(),
            }),
        }
    }

    /// Replaces the cached `safe_point` and `updated_at` timestamp (`KVStore.UpdateSPCache`).
    // go-l3: ADR-0008 client-go tikv KVStore.UpdateSPCache
    pub fn update(&self, safe_point: u64, at: Instant) {
        let mut s = self.state.lock();
        s.safe_point = safe_point;
        s.updated_at = at;
    }

    /// Returns the currently cached safe point TSO.
    // glue: accessor of cached safe point TSO
    pub fn safe_point(&self) -> u64 {
        self.state.lock().safe_point
    }

    /// Returns when the cache was last updated.
    // glue: accessor of last safe point refresh instant
    pub fn updated_at(&self) -> Instant {
        self.state.lock().updated_at
    }

    /// Checks whether reading at `start_ts` is still visible with respect to the cached GC
    /// safe point (`client-go/tikv/kv.go`: `KVStore.CheckVisibility`).
    // go-l3: ADR-0008 client-go tikv KVStore.CheckVisibility
    pub fn check_visibility(&self, start_ts: u64) -> Result<(), Error> {
        let (cached_safe_point, cached_time) = {
            let s = self.state.lock();
            (s.safe_point, s.updated_at)
        };
        let max_age = GC_SAFE_POINT_CACHE_INTERVAL.saturating_sub(GC_CPU_TIME_INACCURACY_BOUND);
        if cached_time.elapsed() > max_age {
            return Err(ErrPDServerTimeout.gen_with_stack_by_args(vec![Arg::from(
                "start timestamp may fall behind safe point",
            )]));
        }
        if start_ts < cached_safe_point {
            let t1 = oracle_ts_to_go_time_string(start_ts);
            let t2 = oracle_ts_to_go_time_string(cached_safe_point);
            return Err(ErrGCTooEarly.gen_with_stack_by_args(vec![Arg::from(t1), Arg::from(t2)]));
        }
        Ok(())
    }
}

/// Formats a TSO timestamp with Go's `oracle.GetTimeFromTS(ts).String()` layout in local time.
// go-l3: ADR-0008 client-go oracle.GetTimeFromTS formatted via time.Time.String
pub fn oracle_ts_to_go_time_string(ts: u64) -> String {
    let ms = (ts >> 18) as i64;
    let sec = ms.div_euclid(1_000);
    let rem_ms = ms.rem_euclid(1_000);
    tidb_base::gostd::time::unix(sec, rem_ms * 1_000_000)
        .in_loc(&tidb_base::gostd::time::local())
        .string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::errno;

    #[test]
    fn visibility_allows_max_ts_and_safe_timestamps() {
        let cache = SafePointCache::new();
        let now = Instant::now();
        let sp = 445_644_800_032_243_754_u64;
        cache.update(sp, now);
        assert_eq!(cache.safe_point(), sp);
        assert!(cache.check_visibility(sp).is_ok());
        assert!(cache.check_visibility(sp + 1).is_ok());
        assert!(cache.check_visibility(u64::MAX).is_ok());
    }

    #[test]
    fn visibility_returns_9006_when_start_ts_below_safe_point() {
        let cache = SafePointCache::new();
        let start_ts = (1_700_000_000_123_u64 << 18) + 42;
        let safe_point = (1_700_000_060_456_u64 << 18) + 1;
        cache.update(safe_point, Instant::now());
        let err = cache.check_visibility(start_ts).unwrap_err();
        assert_eq!(err.code(), errno::ErrGCTooEarly as isize);
        let sql_err = tidb_base::terror::to_sql_error(&err);
        assert_eq!(sql_err.code, 9006);
        assert_eq!(sql_err.state, "HY000");
        // Compare against Go's exact `time.Unix(sec, nsec).In(loc).String()` format literal
        // (independent of `oracle_ts_to_go_time_string`) under UTC, and check structure under
        // any non-UTC local timezone.
        let t1_utc = tidb_base::gostd::time::unix(1_700_000_000, 123_000_000)
            .in_loc(&tidb_base::gostd::time::utc())
            .string();
        let t2_utc = tidb_base::gostd::time::unix(1_700_000_060, 456_000_000)
            .in_loc(&tidb_base::gostd::time::utc())
            .string();
        assert_eq!(t1_utc, "2023-11-14 22:13:20.123 +0000 UTC");
        assert_eq!(t2_utc, "2023-11-14 22:14:20.456 +0000 UTC");

        let msg = String::from_utf8_lossy(&sql_err.message);
        if tidb_base::gostd::time::local().string() == "UTC" {
            assert_eq!(
                msg,
                "GC life time is shorter than transaction duration, transaction starts at \
                 2023-11-14 22:13:20.123 +0000 UTC, GC safe point is \
                 2023-11-14 22:14:20.456 +0000 UTC"
            );
        } else {
            let rest = msg
                .strip_prefix(
                    "GC life time is shorter than transaction duration, transaction starts at ",
                )
                .unwrap_or_else(|| panic!("unexpected 9006 prefix: {msg}"));
            let (s1, s2) = rest
                .split_once(", GC safe point is ")
                .unwrap_or_else(|| panic!("unexpected 9006 separator: {msg}"));
            assert!(s1.contains(".123 "), "expected .123 ms in {s1:?}");
            assert!(s2.contains(".456 "), "expected .456 ms in {s2:?}");
        }
    }

    #[test]
    fn visibility_returns_9001_when_cache_is_stale() {
        let cache = SafePointCache::new();
        let stale = Instant::now() - Duration::from_secs(100);
        cache.update(100, stale);
        let err = cache.check_visibility(200).unwrap_err();
        assert_eq!(err.code(), errno::ErrPDServerTimeout as isize);
        let sql_err = tidb_base::terror::to_sql_error(&err);
        assert_eq!(sql_err.code, 9001);
        assert_eq!(sql_err.state, "HY000");
        assert_eq!(
            String::from_utf8_lossy(&sql_err.message),
            "PD server timeout: start timestamp may fall behind safe point"
        );
        // MaxTS still checks cache freshness first, matching client-go.
        let err_max = cache.check_visibility(u64::MAX).unwrap_err();
        assert_eq!(err_max.code(), errno::ErrPDServerTimeout as isize);
    }
}
