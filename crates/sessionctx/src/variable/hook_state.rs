//! go-file: pkg/sessionctx/variable/tidb_vars.go
//!
//! Process-wide state that SetGlobal / GetGlobal hooks write outside the variable package
//! (D05.2 PR B2), and the callbacks other packages register into the variable package.
//!
//! - **State cells** (`go-dep`): client-go's `kv.StoreLimit` / `kv.TxnCommitBatchSize`,
//!   `util.CommitterConcurrency`, `util/tls.RequireSecureTransport`, the top-SQL limits,
//!   the gctuner switch, `GenerateBinaryPlan`, the TTL job schedule window and the slow-log
//!   rate limiter. The values are kept (and read back by GetGlobal) like Go; the components
//!   that consume them (client-go, the TLS listener, top SQL, the Go GC tuner, the TTL
//!   worker) are runtime-only or come with later blocks.
//! - **Callbacks** (Go: package-level `func` values / `atomic.Pointer[func]` that the domain,
//!   the DDL owner, the executor or stale read register at start-up): `None` until a
//!   component registers one. Calling an unregistered one panics like Go's nil function
//!   call (`runtime error: invalid memory address or nil pointer dereference`); the hooks
//!   that check for nil first (`SetLowResolutionTSOUpdateInterval`, `ChangeSchemaCacheSize`,
//!   `ChangePDMetadataCircuitBreakerErrorRateThresholdRatio`) do so here too.

#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::rate;

use super::timeparse::{DayTime, must_parse_full_day_time};

/// Go `kv.StoreLimit` (client-go): the per-store request limit (0: unlimited).
// go-dep: github.com/tikv/client-go/v2/kv.StoreLimit L1
pub static StoreLimit: AtomicI64 = AtomicI64::new(0);
/// Go `kv.DefTxnCommitBatchSize` (client-go).
// go-dep: github.com/tikv/client-go/v2/kv.DefTxnCommitBatchSize L1
pub const DefTxnCommitBatchSize: u64 = 16 * 1024;
/// Go `kv.TxnCommitBatchSize` (client-go; stored `DefTxnCommitBatchSize` at init).
// go-dep: github.com/tikv/client-go/v2/kv.TxnCommitBatchSize L1
pub static TxnCommitBatchSize: AtomicU64 = AtomicU64::new(DefTxnCommitBatchSize);
/// Go `util.CommitterConcurrency` (client-go; TiDB stores the sysvar default at start-up).
// go-dep: github.com/tikv/client-go/v2/util.CommitterConcurrency L1
pub static CommitterConcurrency: AtomicI32 =
    AtomicI32::new(super::tidb_defs::DefTiDBCommitterConcurrency as i32);
/// Go `tls.RequireSecureTransport` (pkg/util/tls).
// go-dep: github.com/pingcap/tidb/pkg/util/tls.RequireSecureTransport L1
pub static RequireSecureTransport: AtomicBool = AtomicBool::new(false);
pub use crate::topsql_state::{
    DefTiDBTopSQLEnable, DefTiDBTopSQLMaxMetaCount, DefTiDBTopSQLMaxTimeSeriesCount,
    TopSQLMaxCollect, TopSQLMaxStatementCount, disable_top_sql, enable_top_sql, top_sql_enabled,
};
/// Go `gctuner.EnableGOGCTuner` (the Go GC tuner: runtime-only, N8 §3.4).
// go-dep: github.com/pingcap/tidb/pkg/util/gctuner.EnableGOGCTuner L2 [runtime-only]
pub static EnableGOGCTuner: AtomicBool = AtomicBool::new(false);
/// Go `GenerateBinaryPlan` (session.go): binary plans in the slow log and statement summary.
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.GenerateBinaryPlan L1
pub static GenerateBinaryPlan: AtomicBool = AtomicBool::new(false);

/// Go `TTLJobScheduleWindowStartTime` (`mustParseTime(FullDayTimeFormat, "00:00 +0000")`).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.TTLJobScheduleWindowStartTime L1
pub(crate) static TTLJobScheduleWindowStartTime: LazyLock<Mutex<DayTime>> = LazyLock::new(|| {
    Mutex::new(must_parse_full_day_time(
        super::tidb_defs::DefTiDBTTLJobScheduleWindowStartTime,
    ))
});
/// Go `TTLJobScheduleWindowEndTime` (`mustParseTime(FullDayTimeFormat, "23:59 +0000")`).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.TTLJobScheduleWindowEndTime L1
pub(crate) static TTLJobScheduleWindowEndTime: LazyLock<Mutex<DayTime>> = LazyLock::new(|| {
    Mutex::new(must_parse_full_day_time(
        super::tidb_defs::DefTiDBTTLJobScheduleWindowEndTime,
    ))
});

/// GlobalSlowLogRateLimiter is used to limit the rate of writing slow logs
/// (`tidb_slow_log_max_per_sec`; `rate.Inf` = unlimited).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.GlobalSlowLogRateLimiter L1
pub static GlobalSlowLogRateLimiter: LazyLock<rate::Limiter> =
    LazyLock::new(|| rate::new_limiter(rate::Inf, 1));

/// A registered callback (`None`: Go's nil func).
pub type Callback<F> = RwLock<Option<Arc<F>>>;

/// `func(string, string) error`.
pub type PDClientDynamicOptionFn = dyn Fn(&str, &str) -> Result<(), Error> + Send + Sync;

/// Go's message of a call through a nil func value.
const NIL_FUNC: &str = "runtime error: invalid memory address or nil pointer dereference";

/// The registered callback, or Go's nil-func panic.
// glue: call through a Go package-level func value
pub fn registered<F: ?Sized>(c: &Callback<F>) -> Arc<F> {
    c.read().clone().unwrap_or_else(|| panic!("{NIL_FUNC}"))
}

/// Go `SetMemQuotaAnalyze` (registered by the executor: `GlobalAnalyzeMemoryTracker.SetBytesLimit`).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SetMemQuotaAnalyze L1
pub static SetMemQuotaAnalyze: Callback<dyn Fn(i64) + Send + Sync> = RwLock::new(None);
/// Go `GetMemQuotaAnalyze` (registered by the executor: `GlobalAnalyzeMemoryTracker.GetBytesLimit`).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.GetMemQuotaAnalyze L1
pub static GetMemQuotaAnalyze: Callback<dyn Fn() -> i64 + Send + Sync> = RwLock::new(None);
/// Go `SetStatsCacheCapacity` (registered by the domain).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SetStatsCacheCapacity L1
pub static SetStatsCacheCapacity: Callback<dyn Fn(i64) + Send + Sync> = RwLock::new(None);
/// Go `SetPDClientDynamicOption` (registered by the domain).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SetPDClientDynamicOption L1
pub static SetPDClientDynamicOption: Callback<PDClientDynamicOptionFn> = RwLock::new(None);
/// Go `SwitchMDL` (registered by the DDL owner).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SwitchMDL L1
pub static SwitchMDL: Callback<dyn Fn(bool) -> Result<(), Error> + Send + Sync> = RwLock::new(None);
/// Go `SetExternalTimestamp` (registered by the domain / stale read).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SetExternalTimestamp L1
pub static SetExternalTimestamp: Callback<dyn Fn(u64) -> Result<(), Error> + Send + Sync> =
    RwLock::new(None);
/// Go `GetExternalTimestamp` (registered by the domain / stale read).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.GetExternalTimestamp L1
pub static GetExternalTimestamp: Callback<dyn Fn() -> Result<u64, Error> + Send + Sync> =
    RwLock::new(None);
/// Go `ValidateCloudStorageURI` (registered by lightning / BR).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.ValidateCloudStorageURI L1
pub static ValidateCloudStorageURI: Callback<ValidateURIFn> = RwLock::new(None);
/// `func(ctx context.Context, uri string) error`.
pub type ValidateURIFn = dyn Fn(&str) -> Result<(), Error> + Send + Sync;
/// Go `SetGlobalResourceControl` (registered by the domain).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SetGlobalResourceControl L1
pub static SetGlobalResourceControl: Callback<dyn Fn(bool) + Send + Sync> = RwLock::new(None);
/// Go `SetLowResolutionTSOUpdateInterval` (registered by the domain; nil-checked).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.SetLowResolutionTSOUpdateInterval L1
pub static SetLowResolutionTSOUpdateInterval: Callback<
    dyn Fn(std::time::Duration) -> Result<(), Error> + Send + Sync,
> = RwLock::new(None);
/// Go `ChangeSchemaCacheSize` (registered by the domain; nil-checked).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.ChangeSchemaCacheSize L1
pub static ChangeSchemaCacheSize: Callback<dyn Fn(u64) -> Result<(), Error> + Send + Sync> =
    RwLock::new(None);
/// Resizes the domain's schema-version `InfoCache` when `tidb_schema_version_cache_limit`
/// changes (registered by `Domain::init_domain_sys_vars`; nil-checked).
// glue: Domain InfoCache::re_size callback for tidb_schema_version_cache_limit
pub static ResizeSchemaVersionCache: Callback<dyn Fn(usize) + Send + Sync> = RwLock::new(None);
/// Go `ChangePDMetadataCircuitBreakerErrorRateThresholdRatio` (nil-checked).
// go-dep: github.com/pingcap/tidb/pkg/sessionctx/variable.ChangePDMetadataCircuitBreakerErrorRateThresholdRatio L1
pub static ChangePDMetadataCircuitBreakerErrorRateThresholdRatio: Callback<
    dyn Fn(u32) + Send + Sync,
> = RwLock::new(None);
/// Dynamic `tidb_store_limit` fan-out callback registered by `tidb-store` (nil-checked).
///
/// Unlike Go (where every `client-go` client reads the single process-global `kv.StoreLimit`),
/// each `client-rust` `TransactionClient` owns its own `StoreLimiter`; `sg_tidb_store_limit`
/// updates [`StoreLimit`] and notifies this callback to push the new limit to every live client.
// glue: bridge from StoreLimit SetGlobal hook to client-rust per-client StoreLimiter registry
pub static SetStoreLimit: Callback<dyn Fn(i64) + Send + Sync> = RwLock::new(None);

/// The options of `stmtsummary.StmtSummaryByDigestMap` (statement summary v1):
/// `optEnabled`, `optEnableInternalQuery`, `optRefreshInterval`, `optHistorySize`,
/// `optMaxStmtCount`, `optMaxSQLLength`. Go keeps them in the map; they are here because the
/// SetGlobal hooks of this crate write them and the map (`tidb-observe`, a higher crate)
/// reads them. Their initial values are the "compiled defaults" `newStmtSummaryByDigestMap`
/// sets.
// go-dep: github.com/pingcap/tidb/pkg/util/stmtsummary.stmtSummaryByDigestMap L2 (the options live below the map's crate; the map registers MAP for the side effects of the setters)
pub mod stmt_summary {
    use std::sync::Arc;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU32};

    use parking_lot::RwLock;

    /// `optEnabled` (`atomic2.NewBool(true)`).
    pub static Enabled: AtomicBool = AtomicBool::new(true);
    /// `optEnableInternalQuery` (`atomic2.NewBool(false)`).
    pub static EnableInternalQuery: AtomicBool = AtomicBool::new(false);
    /// `optRefreshInterval` (`atomic2.NewInt64(1800)`).
    pub static RefreshInterval: AtomicI64 = AtomicI64::new(1800);
    /// `optHistorySize` (`atomic2.NewInt32(24)`).
    pub static HistorySize: AtomicI32 = AtomicI32::new(24);
    /// `optMaxStmtCount` (`atomic2.NewUint32(3000)`).
    pub static MaxStmtCount: AtomicU32 = AtomicU32::new(3000);
    /// `optMaxSQLLength` (`atomic2.NewInt32(4096)`).
    pub static MaxSQLLength: AtomicI32 = AtomicI32::new(4096);

    /// The side effects of the option setters on the map's contents: `SetEnabled(false)`
    /// calls `Clear`, `SetEnabledInternalQuery(false)` calls `clearInternal`,
    /// `SetMaxStmtCount` calls `summaryMap.SetCapacity`.
    // glue: the setters' calls into the map, which lives in a higher crate
    pub trait MapOps: Send + Sync {
        /// `stmtSummaryByDigestMap.Clear`.
        fn clear(&self);
        /// `stmtSummaryByDigestMap.clearInternal`.
        fn clear_internal(&self);
        /// `ssMap.summaryMap.SetCapacity(value)` under the map's lock.
        fn set_capacity(&self, value: u32) -> Result<(), tidb_base::Error>;
    }

    /// The map, registered when it is created (Go's `StmtSummaryByDigestMap` exists from
    /// package init). Before that the map is empty and the side effects have nothing to do.
    pub static MAP: OnceLock<&'static dyn MapOps> = OnceLock::new();

    /// Dynamic option setter callbacks for persistent statements summary v2
    /// (`GlobalStmtSummary`, D14.3). Registered by `tidb-observe::stmtsummary::v2::setup` /
    /// `setup_on` and cleared on `close` / `close_async`.
    // glue: SetGlobal dispatch into GlobalStmtSummary, which lives in tidb-observe (higher crate)
    pub trait V2Ops: Send + Sync {
        /// `GlobalStmtSummary.SetEnabled`.
        fn set_enabled(&self, v: bool) -> Result<(), tidb_base::Error>;
        /// `GlobalStmtSummary.SetEnableInternalQuery`.
        fn set_enable_internal_query(&self, v: bool) -> Result<(), tidb_base::Error>;
        /// `GlobalStmtSummary.SetRefreshInterval`.
        fn set_refresh_interval(&self, v: u32) -> Result<(), tidb_base::Error>;
        /// `GlobalStmtSummary.SetMaxStmtCount`.
        fn set_max_stmt_count(&self, v: u32) -> Result<(), tidb_base::Error>;
        /// `GlobalStmtSummary.SetMaxSQLLength`.
        fn set_max_sql_length(&self, v: u32) -> Result<(), tidb_base::Error>;
    }

    /// Active v2 `GlobalStmtSummary` option hooks (replaced on setup, cleared on close).
    pub static V2: RwLock<Option<Arc<dyn V2Ops>>> = RwLock::new(None);
}

/// The callbacks above that no component has registered yet. Calling one panics like Go's
/// nil function call; Go's session recovers that panic into a client error, tidb-rs must not
/// reach it in production. A server start-up test asserts this list is empty once the
/// registering components exist (D05.2 acceptance item; Lucky's review of tidb-rs #66).
// glue: start-up check for the nil-callback panic path
pub fn unregistered_callbacks() -> Vec<&'static str> {
    let mut out = Vec::new();
    macro_rules! check {
        ($($c:ident),* $(,)?) => {$(
            if $c.read().is_none() {
                out.push(stringify!($c));
            }
        )*};
    }
    check!(
        SetMemQuotaAnalyze,
        GetMemQuotaAnalyze,
        SetStatsCacheCapacity,
        SetPDClientDynamicOption,
        SwitchMDL,
        SetExternalTimestamp,
        GetExternalTimestamp,
        ValidateCloudStorageURI,
        SetGlobalResourceControl,
        SetLowResolutionTSOUpdateInterval,
        ChangeSchemaCacheSize,
        ChangePDMetadataCircuitBreakerErrorRateThresholdRatio,
    );
    out
}
