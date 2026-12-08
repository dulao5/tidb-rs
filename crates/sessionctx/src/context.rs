//! go-file: pkg/sessionctx/context.go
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

    /// Returns `true` if `mysql.bind_info` currently has an enabled global SQL binding
    /// matching this statement (`#832` Option 2 fallback before full `pkg/bindinfo` port).
    // glue: D13.2 binding-fallback lookup via DomainAccessor
    fn has_enabled_sql_binding(
        &self,
        exact_digest: Option<&str>,
        fuzzy_digest: Option<&str>,
        current_db: &str,
        stmt_tables: &[(String, String)],
        enable_fuzzy_binding: bool,
    ) -> bool {
        let _ = (
            exact_digest,
            fuzzy_digest,
            current_db,
            stmt_tables,
            enable_fuzzy_binding,
        );
        false
    }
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
}
