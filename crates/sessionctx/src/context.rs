//! go-file: pkg/sessionctx/context.go
//! go-file: pkg/bindinfo/binding.go
//!
//! Block D00.1 holds two functions of this file: `basicCtxType.String` and
//! `ValidateSnapshotReadTS`. The `sessionctx.Context` interface itself is the session (N2 §3.1:
//! `Session` owning `SessionVars`, `Arc<StmtCtx>` and the shared parts) and comes with D05.3.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

/// The keys of the session context values (Go `basicCtxType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BasicCtxType(pub i64);

/// QueryString is the key for original query string.
pub const QueryString: BasicCtxType = BasicCtxType(1);
/// Initing is the key for indicating if the server is running bootstrap or upgrade job.
pub const Initing: BasicCtxType = BasicCtxType(2);
/// LastExecuteDDL is the key for whether the session execute a ddl command last time.
pub const LastExecuteDDL: BasicCtxType = BasicCtxType(3);

impl BasicCtxType {
    /// String implements fmt.Stringer.
    // go: basicCtxType.String L1
    pub fn string(self) -> &'static str {
        match self {
            QueryString => "query_string",
            Initing => "initing",
            LastExecuteDDL => "last_execute_ddl",
            _ => "unknown",
        }
    }
}

impl std::fmt::Display for BasicCtxType {
    // glue: fmt.Stringer, used by `%s` / `%v`
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.string())
    }
}

/// Compilation failure for a cached [`SqlBindingEntry`]'s `bind_sql` hints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompiledBindingError {
    /// `bind_sql` has invalid SQL/hints or an unknown query block name (Go skips the row).
    InvalidHintOrSql(String),
    /// `bind_sql` parses into an AST node not yet ported in `tidb-parser` (must fail closed).
    UnsupportedAst(String),
}

/// One global SQL binding loaded from `mysql.bind_info` (`D13.2`).
///
/// Metadata is decoded in `tidb-domain`; the planner compiles `bind_sql` into a `HintsSet`
/// lazily via [`Self::compiled_hints`] (`OnceLock`) to respect the
/// `tidb-sessionctx < tidb-domain < tidb-planner` crate layering.
// glue: N0 SQL binding entry shared between tidb-domain cache, tidb-planner matcher, and ShowExec
#[derive(Debug)]
pub struct SqlBindingEntry {
    pub original_sql: String,
    pub bind_sql: String,
    /// Lowercased default DB (Go `global_handle.go:562`).
    pub default_db: String,
    /// Normalized status (`"using"` -> `"enabled"`).
    pub status: String,
    pub create_time: tidb_types::time::Time,
    pub update_time: tidb_types::time::Time,
    pub charset: String,
    pub collation: String,
    pub source: String,
    /// Effective normalized digest (`mysql.bind_info.sql_digest`, or
    /// `DigestNormalized(original_sql)` when empty in storage).
    pub sql_digest: String,
    /// Verbatim `mysql.bind_info.sql_digest` column string (Go `global_handle.go:570`,
    /// surfaced by `SHOW GLOBAL BINDINGS`).
    pub raw_sql_digest: String,
    pub plan_digest: String,
    /// Fuzzy digest (`RestoreWithoutDB` + `NormalizeDigestForBinding`) when `bind_sql` parsed.
    pub fuzzy_digest: String,
    /// Lowercased `(schema, table)` references from `collect_table_names(bind_sql)`.
    pub table_names: Vec<(String, String)>,
    /// True if `default_db == "*"` or any table reference has schema `"*"`.
    pub is_universal: bool,
    /// True if `bind_sql` parsed into an unported AST node (fail closed rather than skip).
    pub unported_ast: bool,
    /// Set in-memory when planning with this binding fails (mirrors Go `handleInvalidBinding`
    /// marking `binding.Status = Invalid` in memory on a read-only node without writing storage).
    pub invalid: std::sync::atomic::AtomicBool,
    /// Lazily compiled `Arc<tidb_planner::hint::HintsSet>` (type-erased as `dyn Any + Send + Sync`).
    pub compiled_hints: std::sync::OnceLock<
        Result<std::sync::Arc<dyn std::any::Any + Send + Sync>, CompiledBindingError>,
    >,
    /// Restored hints string (`Binding.ID`, Go `pkg/bindinfo/binding.go:181`), populated when
    /// hints are prepared (used by `Binding.isSame` and `Binding.size`).
    pub compiled_id: std::sync::OnceLock<String>,
}

impl SqlBindingEntry {
    /// Returns the restored hint `ID` if compiled, otherwise `""`.
    // glue: accessor for Binding.ID
    pub fn id(&self) -> &str {
        self.compiled_id.get().map_or("", String::as_str)
    }

    /// Compares two bindings for identity (Go `pkg/bindinfo/binding.go:79`).
    /// When both have a non-empty compiled `ID`, compares `ID`; otherwise compares `bind_sql`.
    // go: pkg/bindinfo/binding.go Binding.isSame L1
    pub fn is_same(&self, other: &Self) -> bool {
        let a = self.id();
        let b = other.id();
        if !a.is_empty() && !b.is_empty() {
            return a == b;
        }
        self.bind_sql == other.bind_sql
    }

    /// Returns `true` if the binding status is `"enabled"` or `"using"` and has not been marked
    /// invalid in memory after a failed optimization attempt.
    // go: pkg/bindinfo/binding.go Binding.IsBindingEnabled L1
    pub fn is_binding_enabled(&self) -> bool {
        (self.status == "enabled" || self.status == "using")
            && !self.invalid.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Returns `true` if the binding is usable or can be enabled (`"enabled"`, `"using"`, or `"disabled"`).
    // go: pkg/bindinfo/binding.go Binding.IsBindingAvailable L1
    pub fn is_binding_available(&self) -> bool {
        self.is_binding_enabled() || self.status == "disabled"
    }

    /// Returns the duration elapsed since `update_time` (Go `pkg/bindinfo/binding.go:100`).
    // go: pkg/bindinfo/binding.go Binding.SinceUpdateTime L1
    pub fn since_update_time(&self) -> Result<std::time::Duration, tidb_base::Error> {
        let loc = tidb_base::gostd::time::local();
        let (update_time, err) = self.update_time.go_time(&loc);
        err?;
        let now = tidb_base::gostd::time::now();
        let delta_ns = now.sub(&update_time);
        Ok(std::time::Duration::from_nanos(delta_ns.max(0) as u64))
    }

    /// Returns the estimated memory footprint in bytes matching Go `Binding.size()`
    /// (`pkg/bindinfo/binding.go:234-237`), where `unsafe.Sizeof(types.Time) == 8`.
    // go: pkg/bindinfo/binding.go Binding.size L1
    pub fn size_bytes(&self) -> f64 {
        const GO_TYPES_TIME_SIZE: usize = 8;
        let res = self.original_sql.len()
            + self.default_db.len()
            + self.bind_sql.len()
            + self.status.len()
            + 2 * GO_TYPES_TIME_SIZE
            + self.charset.len()
            + self.collation.len()
            + self.id().len();
        res as f64
    }

    /// Marks this cached binding invalid in memory (matching Go `handleInvalidBinding` skipping
    /// subsequent executions until the binding row changes in `mysql.bind_info`).
    // glue: in-memory invalidation on read-only node
    pub fn mark_invalid(&self) {
        self.invalid
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Copies a slice of bindings (Go `pkg/bindinfo/binding.go:112`).
// go: pkg/bindinfo/binding.go Bindings.Copy L1
pub fn copy_bindings(
    br: &[std::sync::Arc<SqlBindingEntry>],
) -> Vec<std::sync::Arc<SqlBindingEntry>> {
    br.to_vec()
}

/// Returns `true` if any binding in `br` is available (`enabled`, `using`, or `disabled`).
// go: pkg/bindinfo/binding.go HasAvailableBinding L1
pub fn has_available_binding(br: &[std::sync::Arc<SqlBindingEntry>]) -> bool {
    br.iter().any(|b| b.is_binding_available())
}

/// Merges two binding slices, replacing matching entries (`is_same`) when `r.update_time >= l.update_time`
/// (Go `pkg/bindinfo/binding.go:187-212`).
// go: pkg/bindinfo/binding.go merge L1
pub fn merge_bindings(
    l_bindings: &[std::sync::Arc<SqlBindingEntry>],
    r_bindings: &[std::sync::Arc<SqlBindingEntry>],
) -> Vec<std::sync::Arc<SqlBindingEntry>> {
    if l_bindings.is_empty() {
        return r_bindings.to_vec();
    }
    if r_bindings.is_empty() {
        return l_bindings.to_vec();
    }
    let mut result = copy_bindings(l_bindings);
    for rbind in r_bindings {
        let mut found = false;
        for (j, lbind) in l_bindings.iter().enumerate() {
            if lbind.is_same(rbind) {
                found = true;
                if rbind.update_time.compare(&lbind.update_time) >= 0 {
                    result[j] = std::sync::Arc::clone(rbind);
                }
                break;
            }
        }
        if !found {
            result.push(std::sync::Arc::clone(rbind));
        }
    }
    result
}

/// Filters out bindings with `status == "deleted"` (Go `pkg/bindinfo/binding.go:214-222`).
// go: pkg/bindinfo/binding.go removeDeletedBindings L1
pub fn remove_deleted_bindings(
    br: Vec<std::sync::Arc<SqlBindingEntry>>,
) -> Vec<std::sync::Arc<SqlBindingEntry>> {
    br.into_iter().filter(|b| b.status != "deleted").collect()
}

/// Total memory footprint in bytes of a binding slice (Go `pkg/bindinfo/binding.go:225-231`).
// go: pkg/bindinfo/binding.go Bindings.size L1
pub fn bindings_size(br: &[std::sync::Arc<SqlBindingEntry>]) -> f64 {
    br.iter().map(|b| b.size_bytes()).sum()
}

/// Result of querying [`DomainAccessor::sql_binding_candidates`].
#[derive(Clone, Debug)]
pub enum SqlBindingLookup {
    /// Cache is loaded and no candidates match the requested digests.
    None,
    /// `mysql.bind_info` exists in the schema but has not been loaded yet (must fail closed).
    CacheNotLoaded,
    /// Candidate enabled bindings sharing the fuzzy digest (plus an optional exact-digest
    /// fallback entry if `bind_sql` was unparsable / unported).
    Candidates {
        by_fuzzy: Vec<std::sync::Arc<SqlBindingEntry>>,
        exact_fallback: Option<std::sync::Arc<SqlBindingEntry>>,
    },
}

/// Outcome of a synchronous in-memory lookup of a table by ID from the domain's latest
/// InfoSchema (`N0` interface inversion at rank 7, avoiding any dependency on `tidb-infoschema`).
#[derive(Clone, Debug)]
pub enum LatestTableLookup {
    /// Table exists in the latest schema and is resident in the SIEVE table cache.
    Found(std::sync::Arc<tidb_model::TableInfo>),
    /// Table does not exist in the latest schema (or no schema is loaded yet).
    NotFound,
    /// Table exists in the latest schema metadata, but its `TableInfo` is not currently resident
    /// in the SIEVE table cache; the async session layer must warm it and retry.
    NotResident { table_id: i64, schema_version: i64 },
    /// Table is isolated by Layer 3 incompatible metadata (`1105`).
    Incompatible(tidb_base::Error),
}

/// Outcome of a synchronous in-memory lookup of a table by `(db, table)` name from the domain's
/// latest InfoSchema (`N0` interface inversion at rank 7).
#[derive(Clone, Debug)]
pub enum LatestTableByNameLookup {
    /// Table exists in the latest schema and is resident in the SIEVE table cache.
    Found(std::sync::Arc<tidb_model::TableInfo>),
    /// Table does not exist in the latest schema (or no schema is loaded yet).
    NotFound,
    /// Table exists in the latest schema metadata, but its `TableInfo` is not currently resident
    /// in the SIEVE table cache.
    NotResident { schema_version: i64 },
    /// Table is isolated by Layer 3 incompatible metadata (`1105`).
    Incompatible(tidb_base::Error),
}

/// Narrow synchronous domain accessor (`N0` interface inversion at rank 7, avoiding any
/// dependency on `tidb-infoschema` rank 9 or `tidb-domain` rank 12).
// glue: N0 interface inversion for domain.Domain access from planner and session
pub trait DomainAccessor: Send + Sync {
    /// Returns the latest loaded schema version, if any.
    // glue: Domain.InfoSchema().SchemaMetaVersion()
    fn latest_schema_version(&self) -> Option<i64>;

    /// Looks up a table by ID in the domain's latest InfoSchema without blocking on TiKV.
    // glue: Domain.InfoSchema().TableByID (in-memory resident lookup)
    fn latest_table_by_id_resident(&self, table_id: i64) -> LatestTableLookup;

    /// Looks up a table by `(schema, table)` name in the domain's latest InfoSchema without
    /// blocking on TiKV.
    // glue: Domain.InfoSchema().TableByName (in-memory resident lookup)
    fn latest_table_by_name_resident(
        &self,
        schema: &tidb_parser::model::CIStr,
        table: &tidb_parser::model::CIStr,
    ) -> LatestTableByNameLookup;

    /// Looks up a database by ID in the domain's latest InfoSchema without blocking on TiKV.
    // glue: Domain.InfoSchema().SchemaByID (for MDL UpdateTableInfo fallback)
    fn latest_schema_by_id(&self, _id: i64) -> Option<std::sync::Arc<tidb_model::DBInfo>> {
        None
    }

    /// Returns an explicit `1105 (HY000)` admission refusal error if this node is refused due
    /// to L2/L4 cluster metadata incompatibility (D06.5 Part 2d).
    // glue: D06.5 Part 2d L2/L4 node-level refusal admission check
    fn check_admission(&self) -> Result<(), tidb_base::Error> {
        Ok(())
    }

    /// Returns the explicit `1105 (HY000)` L3 incompatible-table error for `table_id` if known.
    // glue: D06.5 Part 2d L3 incompatible-table error lookup by ID
    fn incompatible_table_error_by_id(&self, _table_id: i64) -> Option<tidb_base::Error> {
        None
    }

    /// Fast-path check returning `true` when `mysql.bind_info` has at least one enabled
    /// global SQL binding. When `false`, callers skip per-statement binding normalization.
    // glue: D13.2 binding-fallback fast-path empty check
    fn has_any_enabled_sql_binding(&self) -> bool {
        false
    }

    /// Looks up candidate enabled global SQL bindings from `mysql.bind_info` by fuzzy/exact
    /// digest (`D13.2`).
    // glue: D13.2 SQL binding candidate lookup via DomainAccessor
    fn sql_binding_candidates(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
    ) -> SqlBindingLookup {
        let _ = (exact_digest, fuzzy_digest);
        SqlBindingLookup::None
    }

    /// Records one global SQL binding cache hit (`BindingCacheHitCounter`, D13.2 S1).
    // glue: D13.2 S1 global binding cache hit metric hook
    fn record_binding_cache_hit(&self) {}

    /// Queues a global SQL binding whose plan optimization failed so the background bind-info
    /// loop drops it from `mysql.bind_info` (`D13.2 S4`, `globalBindingHandle.AddInvalidGlobalBinding`).
    // glue: D13.2 S4 invalid global binding queue hook
    fn add_invalid_global_binding(&self, _entry: std::sync::Arc<SqlBindingEntry>) {}

    /// Records a Go-equivalent `Domain.InfoSchema()` (`InfoCache.GetLatest`) read when the
    /// planner consults its pre-fetched `domain_info_schema` handle at a Go
    /// `GetDomainInfoSchema()` / `dom.InfoSchema()` call site.
    // glue: Go-parity InfoCache.GetLatest accounting hook on DomainAccessor
    fn note_domain_info_schema_access(&self) {}

    /// Records a slow query in the domain's in-memory top-N / recent lists (`ADMIN SHOW SLOW`).
    // glue: N0 interface inversion for domain.Domain.LogSlowQuery
    fn log_slow_query(&self, _query: SlowQueryInfo) {}

    /// Returns slow queries from the domain's in-memory lists (`ADMIN SHOW SLOW`).
    // glue: N0 interface inversion for domain.Domain.ShowSlowQuery
    fn show_slow_query(&self, _show_slow: &tidb_parser::ast::ShowSlow) -> Vec<SlowQueryInfo> {
        Vec::new()
    }
}

/// SlowQueryInfo is a struct to record slow query info (`pkg/domain/topn_slow_query.go:209`).
///
/// Defined in `tidb-sessionctx` (rank 7) and re-exported by `tidb-domain` (rank 12) so
/// `tidb-executor` can pass and read slow query records through [`DomainAccessor`] without
/// inverting the crate DAG (`N0`).
// glue: N0 shared SlowQueryInfo matching domain.SlowQueryInfo
#[derive(Clone, Debug, Default)]
pub struct SlowQueryInfo {
    pub sql: String,
    pub start: tidb_base::gostd::time::Time,
    pub duration: tidb_base::gostd::time::Duration,
    pub detail: tidb_execdetails::execdetails::ExecDetails,
    pub conn_id: u64,
    pub sess_alias: String,
    pub txn_ts: u64,
    pub user: String,
    pub db: String,
    pub table_ids: String,
    pub index_names: String,
    pub digest: String,
    pub internal: bool,
    pub succ: bool,
}

/// InstancePlanCache represents the instance/node level plan cache.
///
/// Go types `Get` / `Put` with `any` (the value is the planner's `*PlanCacheValue`, the
/// options its parameter types) to avoid an import cycle. Here the trait carries the
/// management part the domain and the session call (eviction, limits, size, the flush of
/// `ADMIN FLUSH INSTANCE PLAN_CACHE`); the planner's implementation has the typed `get` /
/// `put` and reaches them through [`InstancePlanCache::as_any`] (the plan-cache exception
/// A3 spec §3.8: the interface here, the implementation in the planner, injected at start).
// glue: interface sessionctx.InstancePlanCache (Get / Put are typed methods of the planner's implementation)
pub trait InstancePlanCache: Send + Sync {
    /// Evict evicts some cached values.
    // glue: interface method sessionctx.InstancePlanCache.Evict
    fn evict(&self) -> (String, usize);
    /// Size returns the number of cached values.
    // glue: interface method sessionctx.InstancePlanCache.Size
    fn size(&self) -> i64;
    /// MemUsage returns the total memory usage of this plan cache.
    // glue: interface method sessionctx.InstancePlanCache.MemUsage
    fn mem_usage(&self) -> i64;
    /// GetLimits returns the soft and hard memory limits of this plan cache.
    // glue: interface method sessionctx.InstancePlanCache.GetLimits
    fn get_limits(&self) -> (i64, i64);
    /// SetLimits sets the soft and hard memory limits of this plan cache.
    // glue: interface method sessionctx.InstancePlanCache.SetLimits
    fn set_limits(&self, soft_limit: i64, hard_limit: i64);
    /// Removes every cached plan (`ADMIN FLUSH INSTANCE PLAN_CACHE`; Go's instance cache has
    /// no such operation, the plan-cache exception A3 decision 8). Returns the number removed.
    // glue: A3 decision 8 (delete_all of the instance plan cache)
    fn delete_all(&self) -> usize;
    /// The implementation, for the planner's typed `get` / `put`.
    // glue: Go's type assertion of the any-typed Get / Put
    fn as_any(&self) -> &dyn std::any::Any;
}

/// The instance plan caches whose limits follow the variables (the domain registers its
/// cache when it builds it).
static INSTANCE_PLAN_CACHES: parking_lot::Mutex<Vec<std::sync::Weak<dyn InstancePlanCache>>> =
    parking_lot::Mutex::new(Vec::new());

/// The soft and hard memory limits of the instance plan cache from
/// `tidb_instance_plan_cache_max_size` and `tidb_instance_plan_cache_reserved_percentage`
/// (Go computes them in `InitInstancePlanCache` and `planCacheMetricsAndVars`).
// go-part: Domain.InitInstancePlanCache (the limits)
pub fn instance_plan_cache_limits() -> (i64, i64) {
    use crate::variable::tidb_vars::{
        InstancePlanCacheMaxMemSize, InstancePlanCacheReservedPercentage,
    };
    let hard_limit = InstancePlanCacheMaxMemSize.load(std::sync::atomic::Ordering::SeqCst);
    let soft_limit =
        (hard_limit as f64 * (1.0 - InstancePlanCacheReservedPercentage.load())) as i64;
    (soft_limit, hard_limit)
}

/// Makes `cache` follow the limit variables right after a `SET GLOBAL` (the plan-cache
/// exception A3 decision 5; Go applies them within 15 s).
// glue: A3 decision 5
pub fn register_instance_plan_cache(cache: &std::sync::Arc<dyn InstancePlanCache>) {
    let mut caches = INSTANCE_PLAN_CACHES.lock();
    caches.retain(|c| c.strong_count() > 0);
    caches.push(std::sync::Arc::downgrade(cache));
}

/// Applies the limit variables to every registered instance plan cache whose limits
/// differ (the `SetGlobal` hooks of the two limit variables, A3 decision 5).
// go-part: Domain.planCacheMetricsAndVars (update limits), run by SET GLOBAL (A3 decision 5)
pub fn apply_instance_plan_cache_limits() {
    let (soft_limit, hard_limit) = instance_plan_cache_limits();
    let caches: Vec<_> = INSTANCE_PLAN_CACHES
        .lock()
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .collect();
    for cache in caches {
        let (cur_soft, cur_hard) = cache.get_limits();
        if cur_soft != soft_limit || cur_hard != hard_limit {
            cache.set_limits(soft_limit, hard_limit);
        }
    }
}

/// ValidateSnapshotReadTS strictly validates that readTS does not exceed the PD timestamp.
/// For read requests to the storage, the check can be implicitly performed when sending the RPC request. So this
/// function is only needed when it's not proper to delay the check to when RPC requests are being sent (e.g., `BEGIN`
/// statements that don't make reading operation immediately).
// go: ValidateSnapshotReadTS L1 [M-GOCTX]
pub async fn validate_snapshot_read_ts(
    ctx: &tidb_kv::Context,
    store: &dyn tidb_kv::kv::Storage,
    read_ts: u64,
    is_stale_read: bool,
) -> Result<(), tidb_base::Error> {
    let Some(oracle) = store.get_oracle() else {
        return Err(tidb_base::errors::new(
            "cannot validate snapshot read TS: storage provides no oracle",
        ));
    };
    oracle
        .validate_read_ts(
            ctx,
            read_ts,
            is_stale_read,
            tidb_kv::txn_scope_var::GlobalTxnScope,
        )
        .await
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};

    use tidb_kv::kv::{
        Client, KvFuture, Oracle, Snapshot, Storage, Transaction, TsFuture, TxnOption,
    };
    use tidb_kv::version::Version;

    use super::*;

    fn poll_ready<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        match Pin::as_mut(&mut fut).poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("expected future to be ready synchronously"),
        }
    }

    #[derive(Default)]
    struct RecordingOracle {
        calls: Mutex<Vec<(u64, bool, String, bool)>>,
        fail: bool,
    }

    impl Oracle for RecordingOracle {
        fn get_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            Box::pin(async { Ok(100) })
        }
        fn get_low_resolution_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            Box::pin(async { Ok(100) })
        }
        fn validate_read_ts<'a>(
            &'a self,
            ctx: &'a tidb_kv::Context,
            read_ts: u64,
            is_stale_read: bool,
            txn_scope: &'a str,
        ) -> KvFuture<'a, ()> {
            self.calls.lock().unwrap().push((
                read_ts,
                is_stale_read,
                txn_scope.to_owned(),
                ctx.validate_read_ts_for_tidb_snapshot(),
            ));
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    Err(tidb_base::errors::new("future read ts"))
                } else {
                    Ok(())
                }
            })
        }
    }

    struct OracleStore(Option<Arc<dyn Oracle>>);

    impl Storage for OracleStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "oracle-store".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
            self.0.clone()
        }
    }

    #[test]
    fn validate_snapshot_read_ts_forwards_to_oracle_and_rejects_missing_oracle() {
        let oracle = Arc::new(RecordingOracle::default());
        let store = OracleStore(Some(Arc::clone(&oracle) as Arc<dyn Oracle>));
        let ctx = tidb_kv::Context::background().with_validate_read_ts_for_tidb_snapshot(true);

        poll_ready(validate_snapshot_read_ts(&ctx, &store, 42, false)).unwrap();
        poll_ready(validate_snapshot_read_ts(
            &tidb_kv::Context::background(),
            &store,
            99,
            true,
        ))
        .unwrap();

        assert_eq!(
            *oracle.calls.lock().unwrap(),
            vec![
                (42, false, "global".to_owned(), true),
                (99, true, "global".to_owned(), false),
            ]
        );

        let failing_store = OracleStore(Some(Arc::new(RecordingOracle {
            calls: Mutex::default(),
            fail: true,
        })));
        let err =
            poll_ready(validate_snapshot_read_ts(&ctx, &failing_store, 123, false)).unwrap_err();
        assert!(err.to_string().contains("future read ts"), "{err}");

        let no_oracle = OracleStore(None);
        let err = poll_ready(validate_snapshot_read_ts(&ctx, &no_oracle, 123, false)).unwrap_err();
        assert!(err.to_string().contains("no oracle"), "{err}");
    }

    #[test]
    fn sql_binding_entry_helpers_match_go_semantics() {
        use std::sync::OnceLock;
        use std::sync::atomic::AtomicBool;
        use tidb_base::mysql::TypeTimestamp;
        use tidb_types::time::{from_date_checked, new_time};

        let mk_time = |sec: isize| {
            let (ct, _) = from_date_checked(2026, 1, 1, 10, 0, sec, 0);
            new_time(ct, TypeTimestamp, 3)
        };
        let mk_entry = |bind_sql: &str, status: &str, upd_sec: isize, id: Option<&str>| {
            let compiled_id = OnceLock::new();
            if let Some(id_val) = id {
                let _ = compiled_id.set(id_val.to_owned());
            }
            Arc::new(SqlBindingEntry {
                original_sql: "select * from `test` . `t` where `a` = ?".to_owned(),
                bind_sql: bind_sql.to_owned(),
                default_db: "test".to_owned(),
                status: status.to_owned(),
                create_time: mk_time(0),
                update_time: mk_time(upd_sec),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
                source: "manual".to_owned(),
                sql_digest: "d1".to_owned(),
                raw_sql_digest: "d1".to_owned(),
                plan_digest: "p1".to_owned(),
                fuzzy_digest: "f1".to_owned(),
                table_names: vec![],
                is_universal: false,
                unported_ast: false,
                invalid: AtomicBool::new(false),
                compiled_id,
                compiled_hints: OnceLock::new(),
            })
        };

        // is_same: prefers compiled_id when both are populated, else falls back to bind_sql.
        let a = mk_entry(
            "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM t",
            "enabled",
            1,
            Some("use_index(`t` `idx_a`)"),
        );
        let b = mk_entry(
            "SELECT /*+ USE_INDEX(t, idx_a) */ * FROM test.t",
            "disabled",
            2,
            Some("use_index(`t` `idx_a`)"),
        );
        let c = mk_entry(
            "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM t",
            "enabled",
            3,
            Some("use_index(`t` `idx_b`)"),
        );
        assert!(a.is_same(&b));
        assert!(!a.is_same(&c));

        let no_id_1 = mk_entry("SELECT * FROM t", "enabled", 1, None);
        let no_id_2 = mk_entry("SELECT * FROM t", "deleted", 2, None);
        assert!(no_id_1.is_same(&no_id_2));

        // is_binding_available & has_available_binding.
        assert!(a.is_binding_available());
        assert!(b.is_binding_available());
        assert!(!no_id_2.is_binding_available());
        assert!(has_available_binding(&[Arc::clone(&b)]));
        assert!(!has_available_binding(&[Arc::clone(&no_id_2)]));

        // since_update_time returns a valid non-negative duration.
        assert!(a.since_update_time().is_ok());

        // size_bytes matches Go Binding.size() formula (`pkg/bindinfo/binding.go:235`).
        let expected_size = (a.original_sql.len()
            + a.default_db.len()
            + a.bind_sql.len()
            + a.status.len()
            + 16
            + a.charset.len()
            + a.collation.len()
            + a.id().len()) as f64;
        assert_eq!(a.size_bytes(), expected_size);
        assert_eq!(
            bindings_size(&[Arc::clone(&a), Arc::clone(&c)]),
            a.size_bytes() + c.size_bytes()
        );

        // copy_bindings clones list without mutating original.
        let copied = copy_bindings(&[Arc::clone(&a)]);
        assert_eq!(copied.len(), 1);
        assert!(Arc::ptr_eq(&copied[0], &a));

        // merge_bindings + remove_deleted_bindings: newer replaces older with same ID/bind_sql;
        // older does NOT overwrite newer; deleted entries are filtered out.
        let merged = merge_bindings(&[Arc::clone(&a)], &[Arc::clone(&b), Arc::clone(&c)]);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].status, "disabled"); // b replaced a (t=2 >= t=1)
        assert_eq!(merged[1].status, "enabled"); // c appended

        let del_c = mk_entry(
            "SELECT /*+ USE_INDEX(t, idx_b) */ * FROM t",
            "deleted",
            4,
            Some("use_index(`t` `idx_b`)"),
        );
        let after_del = remove_deleted_bindings(merge_bindings(&merged, &[del_c]));
        assert_eq!(after_del.len(), 1);
        assert_eq!(after_del[0].status, "disabled");
    }
}
