//! go-file: pkg/util/topsql/stmtstats/kv_exec_count.go
//!
//! Per-statement KV execution counter (`KvExecCounter`) deduplicating RPC attempts per
//! TiKV target store address and implementing `tidb_kv::option::KvExecCounterHook`.

use std::collections::HashSet;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_kv::option::KvExecCounterHook;
use tidb_sessionctx::topsql_state;

use super::stmtstats::{BinaryDigest, SQLPlanDigest, StatementStats, scale_u64};

impl StatementStats {
    /// CreateKvExecCounter creates an associated `KvExecCounter` from `StatementStats`.
    /// The created counter is scoped to a single statement execution (weight = 1.0).
    // go: StatementStats.CreateKvExecCounter L1
    pub fn create_kv_exec_counter(
        self: &Arc<Self>,
        sql_digest: &[u8],
        plan_digest: &[u8],
    ) -> Arc<KvExecCounter> {
        self.create_kv_exec_counter_weighted(sql_digest, plan_digest, 1.0)
    }

    /// Extrapolating variant of [`Self::create_kv_exec_counter`] for dynamic Top SQL sampling
    /// (`#116`).
    // glue: N9 D3 #116 weighted KvExecCounter constructor
    pub fn create_kv_exec_counter_weighted(
        self: &Arc<Self>,
        sql_digest: &[u8],
        plan_digest: &[u8],
        sample_weight: f64,
    ) -> Arc<KvExecCounter> {
        Arc::new(KvExecCounter {
            stats: Arc::clone(self),
            marked: Mutex::new(HashSet::new()),
            digest: SQLPlanDigest {
                sql_digest: BinaryDigest::from(sql_digest),
                plan_digest: BinaryDigest::from(plan_digest),
            },
            sample_weight,
        })
    }
}

/// KvExecCounter counts the number of SQL executions at the TiKV layer per target store
/// address within one statement execution.
pub struct KvExecCounter {
    stats: Arc<StatementStats>,
    marked: Mutex<HashSet<String>>,
    digest: SQLPlanDigest,
    sample_weight: f64,
}

/// Wrapper implementing `KvExecCounterHook` with the Go `RPCInterceptor` TopSQL-enabled gate.
struct KvExecCounterInterceptor {
    counter: Arc<KvExecCounter>,
}

impl KvExecCounterHook for KvExecCounterInterceptor {
    // glue: Go RPCInterceptor callback gating `mark(target)` on `TopSQLEnabled()`
    fn mark(&self, target: &str) {
        if topsql_state::top_sql_enabled() {
            self.counter.mark(target);
        }
    }
}

impl KvExecCounter {
    /// RPCInterceptor returns a [`KvExecCounterHook`] for `tidb-store` / `client-rust`
    /// that checks `topsql_state::top_sql_enabled()` before marking `target`.
    // go: KvExecCounter.RPCInterceptor L2 (returns `Arc<dyn KvExecCounterHook>` wired to `client-rust` `RpcTargetObserver`)
    pub fn rpc_interceptor(self: &Arc<Self>) -> Arc<dyn KvExecCounterHook> {
        Arc::new(KvExecCounterInterceptor {
            counter: Arc::clone(self),
        })
    }

    /// Marks `target` during the current statement execution. On the first hit for `target`,
    /// increments `StatementStats::add_kv_exec_count` by `scale_u64(1, sample_weight)`.
    // go: KvExecCounter.mark L1
    pub fn mark(&self, target: &str) {
        let first_mark = {
            let mut marked = self.marked.lock();
            if marked.contains(target) {
                false
            } else {
                marked.insert(target.to_owned());
                true
            }
        };
        if first_mark {
            let inc = scale_u64(1, self.sample_weight);
            if inc > 0 {
                self.stats.add_kv_exec_count(
                    self.digest.sql_digest.as_bytes(),
                    self.digest.plan_digest.as_bytes(),
                    target,
                    inc,
                );
            }
        }
    }
}
