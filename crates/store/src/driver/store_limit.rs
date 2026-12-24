//! Dynamic `tidb_store_limit` client registry and `hook_state::SetStoreLimit` wiring (`#1602`).
//!
//! `client-go` stores `kv.StoreLimit` as a single process-global atomic read by every
//! `RegionRequestSender`. In `client-rust`, each [`TransactionClient`] owns its own
//! `StoreLimiter` (per-client scope, no process global). This module bridges
//! [`tidb_sessionctx::variable::hook_state::StoreLimit`] and
//! [`tidb_sessionctx::variable::hook_state::SetStoreLimit`] to every live [`TransactionClient`]
//! constructed in `tidb-store` and `poc-kv`:
//!
//! - Every production `TransactionClient` (and every `KVStore` / `ClientRustStore` wrapping one)
//!   registers a `Weak<TransactionClient>` here.
//! - Calling `SET GLOBAL tidb_store_limit` or `SysVarSync` (`sync_readonly_memory_globals`) runs
//!   `sg_tidb_store_limit`, which updates `hook_state::StoreLimit` and invokes
//!   `hook_state::SetStoreLimit` to push the new limit to all live clients under the registry
//!   lock (pruning dropped `Weak` handles).
//! - Clients registered after a dynamic update immediately reconcile to the latest applied limit;
//!   standalone clients created with an explicit `Config::with_store_limit` before any dynamic or
//!   sysvar update keep their configured limit untouched.

use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::Mutex;
use tidb_sessionctx::variable::hook_state;
use tikv_client::TransactionClient;

/// Target capable of applying a dynamic `tidb_store_limit` update.
///
/// Implementations MUST be non-blocking, lock-free (e.g. an atomic store) and non-reentrant,
/// because [`StoreLimitRegistry`] invokes [`Self::set_store_limit`] under its mutex to guarantee
/// linearizable ordering across concurrent `apply` and `register` calls.
// glue: testable abstraction over TransactionClient::set_store_limit
pub(crate) trait StoreLimitTarget: Send + Sync {
    fn set_store_limit(&self, limit: i64);
}

impl StoreLimitTarget for TransactionClient {
    // glue: forward dynamic tidb_store_limit to client-rust per-client StoreLimiter
    fn set_store_limit(&self, limit: i64) {
        TransactionClient::set_store_limit(self, limit);
    }
}

struct StoreLimitRegistry<T: StoreLimitTarget + ?Sized> {
    /// Last limit pushed through [`Self::apply`], if any. `None` until the first dynamic/sysvar
    /// update so standalone clients keep their explicit `Config::with_store_limit`.
    applied_limit: Option<i64>,
    clients: Vec<Weak<T>>,
}

impl<T: StoreLimitTarget + ?Sized> StoreLimitRegistry<T> {
    // glue: empty registry constructor
    const fn new() -> Self {
        Self {
            applied_limit: None,
            clients: Vec::new(),
        }
    }

    // glue: registers a Weak client (deduped by pointer, pruning dead handles) and reconciles limit
    fn register(&mut self, client: &Arc<T>, global_fallback: i64) {
        let mut already_registered = false;
        let weak = Arc::downgrade(client);
        self.clients.retain(|existing| {
            if existing.strong_count() == 0 {
                return false;
            }
            if Weak::ptr_eq(existing, &weak) {
                already_registered = true;
            }
            true
        });
        if !already_registered {
            self.clients.push(weak);
        }
        if let Some(limit) = self.applied_limit {
            client.set_store_limit(limit);
        } else if global_fallback > 0 {
            client.set_store_limit(global_fallback);
        }
    }

    // glue: updates all live registered clients linearly under the registry lock
    fn apply(&mut self, limit: i64) {
        let normalized = limit.max(0);
        self.applied_limit = Some(normalized);
        self.clients.retain(|weak| match weak.upgrade() {
            Some(client) => {
                client.set_store_limit(normalized);
                true
            }
            None => false,
        });
    }

    #[cfg(test)]
    fn live_len(&mut self) -> usize {
        self.clients.retain(|w| w.strong_count() > 0);
        self.clients.len()
    }
}

static REGISTRY: LazyLock<Mutex<StoreLimitRegistry<TransactionClient>>> =
    LazyLock::new(|| Mutex::new(StoreLimitRegistry::new()));

/// Installs the [`hook_state::SetStoreLimit`] callback that fans out `tidb_store_limit` updates
/// to every registered [`TransactionClient`]. Idempotent; safe to call multiple times.
// glue: wires hook_state::SetStoreLimit to the tidb-store client registry
pub fn install_store_limit_hook() {
    let mut slot = hook_state::SetStoreLimit.write();
    if slot.is_none() {
        *slot = Some(Arc::new(|limit: i64| {
            REGISTRY.lock().apply(limit);
        }));
    }
}

/// Registers a live [`TransactionClient`] so dynamic `SET GLOBAL tidb_store_limit` and
/// `SysVarSync` updates propagate to its per-client `StoreLimiter`, and reconciles it to the
/// current active limit if one has already been applied.
///
/// Automatically installs [`hook_state::SetStoreLimit`] if not yet installed. Duplicate
/// registrations of the same `Arc<TransactionClient>` are ignored, and dropped clients are
/// automatically pruned on subsequent register or update calls.
// glue: registers a TransactionClient in the dynamic tidb_store_limit fan-out registry
pub fn register_store_limit_client(client: &Arc<TransactionClient>) {
    install_store_limit_hook();
    let global_limit = hook_state::StoreLimit.load(SeqCst);
    REGISTRY.lock().register(client, global_limit);
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    use super::*;

    struct MockTarget {
        limit: AtomicI64,
        updates: AtomicUsize,
    }

    impl MockTarget {
        fn new(initial: i64) -> Arc<Self> {
            Arc::new(Self {
                limit: AtomicI64::new(initial),
                updates: AtomicUsize::new(0),
            })
        }

        fn limit(&self) -> i64 {
            self.limit.load(Ordering::SeqCst)
        }

        fn updates(&self) -> usize {
            self.updates.load(Ordering::SeqCst)
        }
    }

    impl StoreLimitTarget for MockTarget {
        fn set_store_limit(&self, limit: i64) {
            self.limit.store(limit, Ordering::SeqCst);
            self.updates.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn registry_fans_out_dynamic_updates_dedups_and_prunes_dropped_clients() {
        let mut reg = StoreLimitRegistry::<MockTarget>::new();

        // Standalone client created before any dynamic update keeps its explicit Config limit.
        let c1 = MockTarget::new(7);
        reg.register(&c1, 0);
        // Duplicate registration of the same Arc is a no-op.
        reg.register(&c1, 0);
        assert_eq!(reg.live_len(), 1);
        assert_eq!(c1.limit(), 7);
        assert_eq!(c1.updates(), 0);

        // Second client registered with a different initial limit.
        let c2 = MockTarget::new(0);
        reg.register(&c2, 0);
        assert_eq!(reg.live_len(), 2);

        // 0 -> N: both clients receive the dynamic limit exactly once.
        reg.apply(16);
        assert_eq!(c1.limit(), 16);
        assert_eq!(c2.limit(), 16);
        assert_eq!(c1.updates(), 1);
        assert_eq!(c2.updates(), 1);

        // Late-registered client immediately reconciles to the latest applied limit.
        let c3 = MockTarget::new(0);
        reg.register(&c3, 0);
        assert_eq!(c3.limit(), 16);
        assert_eq!(c3.updates(), 1);
        assert_eq!(reg.live_len(), 3);

        // Drop c2; next apply prunes the dead Weak and updates remaining live clients (N -> M).
        drop(c2);
        reg.apply(4);
        assert_eq!(reg.live_len(), 2);
        assert_eq!(c1.limit(), 4);
        assert_eq!(c3.limit(), 4);

        // M -> 0 (unlimited) and negative inputs clamp cleanly to 0.
        reg.apply(-5);
        assert_eq!(c1.limit(), 0);
        assert_eq!(c3.limit(), 0);

        // Client registered after an explicit reset to 0 reconciles to 0 even if constructed non-zero.
        let c4 = MockTarget::new(9);
        reg.register(&c4, 0);
        assert_eq!(c4.limit(), 0);
    }

    #[test]
    fn registry_reconciles_from_global_fallback_when_set_before_hook_install() {
        let mut reg = StoreLimitRegistry::<MockTarget>::new();
        let c1 = MockTarget::new(0);
        reg.register(&c1, 42);
        assert_eq!(c1.limit(), 42);
        assert_eq!(c1.updates(), 1);
    }
}
