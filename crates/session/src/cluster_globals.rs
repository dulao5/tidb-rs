//! The global system variables of the cluster as a session reads them (Go's
//! `GlobalVarAccessor`, which `pkg/session/session.go` implements over the domain's sysvar
//! cache; D06.5 spec §8).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_sessionctx::variable::error::ErrUnknownSystemVar;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::variable::ScopeGlobal;
use tidb_systable::sysvar_cache::SysVarCache;

/// The global values of system variables for the new session (Go's `GlobalVarAccessor`,
/// which the session itself implements over the domain's sysvar cache): the loader's
/// [`SysVarCache`] of `mysql.global_variables` (`poc_domain::sysvar_loader`, D06.5 spec §8),
/// so that the session sees the `SET GLOBAL`s made on Go TiDB.
pub struct ClusterGlobals {
    cache: Arc<SysVarCache>,
    tidb_table: Option<Arc<RwLock<HashMap<String, String>>>>,
    domain: Option<Arc<tidb_domain::Domain>>,
    /// The session the type validation of a global value runs on (Go validates on the
    /// calling session, which the accessor cannot reach from inside it; made at the first
    /// read, D06.5 spec §8.2).
    scratch: Mutex<Option<Box<SessionVars>>>,
}

impl ClusterGlobals {
    /// The accessor over `cache` (shared by every session of the process).
    pub fn new(cache: Arc<SysVarCache>) -> ClusterGlobals {
        ClusterGlobals {
            cache,
            tidb_table: None,
            domain: None,
            scratch: Mutex::new(None),
        }
    }

    /// Attach a shared `mysql.tidb` table snapshot (`tidb_gc_*`).
    pub fn with_tidb_table(mut self, tidb_table: Arc<RwLock<HashMap<String, String>>>) -> Self {
        self.tidb_table = Some(tidb_table);
        self
    }

    /// Attach an optional shared `mysql.tidb` table snapshot (`tidb_gc_*`).
    pub fn with_tidb_table_opt(
        mut self,
        tidb_table: Option<Arc<RwLock<HashMap<String, String>>>>,
    ) -> Self {
        self.tidb_table = tidb_table;
        self
    }

    /// Attach an optional ported [`tidb_domain::Domain`] so `get_tidb_table_value` delegates
    /// through `Domain::get_tidb_table_value`.
    pub fn with_domain_opt(mut self, domain: Option<Arc<tidb_domain::Domain>>) -> Self {
        self.domain = domain;
        self
    }

    /// The accessor over a cache built from an empty `mysql.global_variables`: every variable
    /// has its compiled default (the off-mode plan-cache decision before the cache is first built,
    /// and the unit tests).
    pub fn compiled_defaults() -> ClusterGlobals {
        ClusterGlobals::new(compiled_defaults_cache())
    }

    /// The error of a read while the cache was never built (the loader has not read
    /// `mysql.global_variables` yet): the session that gets it stays on the PoC.
    fn not_loaded() -> Error {
        tidb_base::errors::new(
            "the global variables of the cluster are not loaded yet (mysql.global_variables)",
        )
    }
}

/// The process's cache built from an empty table (built once; no SetGlobal hook runs).
pub fn compiled_defaults_cache() -> Arc<SysVarCache> {
    static CACHE: std::sync::LazyLock<Arc<SysVarCache>> = std::sync::LazyLock::new(|| {
        let cache = SysVarCache::new();
        cache
            .rebuild(None, &mut || Ok(std::collections::HashMap::new()))
            .expect("a rebuild from an empty table does not fail");
        Arc::new(cache)
    });
    Arc::clone(&CACHE)
}

impl GlobalVarAccessor for ClusterGlobals {
    /// GetGlobalSysVar implements GlobalVarAccessor.GetGlobalSysVar interface.
    ///
    /// Go's `GetGlobalVar` rebuilds a cache that was never built and, when that fails or
    /// the variable has no entry, reads the table row (`getTableValue`), falling back to the
    /// default. Here the new session cannot block on TiKV: a cache that was never built is
    /// an error (the router keeps the session on the PoC), and a variable without an entry
    /// (a variable without global scope; a built cache has every global one) has its
    /// default, as Go's table read finds no row for it (D06.5 spec §8.2).
    // go: pkg/session/session.go session.GetGlobalSysVar L2 (no bootstrap branch; no rebuild or table read from a session, see the doc comment)
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        // log-skip: session.GetGlobalSysVar:1297 bootstrap/upgrade Initing branch does not apply to new session
        let Some(sv) = tidb_sessionctx::variable::get_sys_var(name) else {
            // It might be a recently unregistered sysvar. We should return unknown
            // since GetSysVar is the canonical version, but we can update the cache
            // so the next request doesn't attempt to load this.
            tidb_base::log_info!("sysvar does not exist. sysvar cache may be stale", "name" => name);
            return Err(ErrUnknownSystemVar.gen_with_stack_by_args(vec![name.to_owned().into()]));
        };
        // `domain.sys_var_cache()` swaps atomic `Arc`s on rebuild, while `SysVarCache` protects
        // its internal global/session `Arc` maps under its own `RwLock`; falling back to the
        // domain's latest cache when this session-captured cache still `needs_rebuild()` is
        // race-free and picks up the cluster rebuild without blocking on KV I/O.
        let sys_var = match &self.domain {
            Some(domain)
                if Arc::ptr_eq(&domain.sys_var_cache(), &self.cache)
                    || self.cache.needs_rebuild() =>
            {
                if domain.sys_var_cache().needs_rebuild() {
                    return Err(ClusterGlobals::not_loaded());
                }
                match domain.get_global_var(name) {
                    Ok(v) => v,
                    Err(_) => {
                        // The sysvar exists, but there is no cache entry yet.
                        tidb_base::log_info!("sysvar not in cache yet. sysvar cache may be stale", "name" => name);
                        return Ok(sv.value.clone());
                    }
                }
            }
            _ => {
                if self.cache.needs_rebuild() {
                    return Err(ClusterGlobals::not_loaded());
                }
                match self.cache.global_var(name) {
                    Ok(v) => v,
                    Err(_) => {
                        // The sysvar exists, but there is no cache entry yet.
                        tidb_base::log_info!("sysvar not in cache yet. sysvar cache may be stale", "name" => name);
                        return Ok(sv.value.clone());
                    }
                }
            }
        };
        // It might have been written from an earlier TiDB version, so we should do type
        // validation. If validation fails, we should return the default value.
        let mut scratch = self.scratch.lock();
        let vars = scratch.get_or_insert_with(|| {
            Box::new(SessionVars::new(Box::new(
                ClusterGlobals::new(Arc::clone(&self.cache))
                    .with_tidb_table_opt(self.tidb_table.clone())
                    .with_domain_opt(self.domain.clone()),
            )))
        });
        let (sys_var, err) = sv.validate_from_type(vars, &sys_var, ScopeGlobal);
        if err.is_err() {
            return Ok(sv.value.clone());
        }
        Ok(sys_var)
    }
    // glue: stand-in (the read-only node never writes global variables)
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Err(blocked("X", "SET GLOBAL in the new session"))
    }
    // glue: delegates through Domain::get_tidb_table_value when attached, else reads synced mysql.tidb snapshot
    fn get_tidb_table_value(&self, name: &str) -> Result<String, Error> {
        if let Some(domain) = &self.domain {
            return domain.get_tidb_table_value(name);
        }
        if let Some(table) = &self.tidb_table
            && let Some(val) = table.read().get(name).cloned()
        {
            return Ok(val);
        }
        Err(tidb_base::errors::new("empty result"))
    }
    // glue: stand-in (the read-only node never writes mysql.tidb)
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Err(blocked("X", "mysql.tidb in the new session"))
    }
    // glue: Domain.GetSessionCache through the accessor (after the loader's rebuild; a cache never built is an error, D06.5 spec §8.2)
    fn session_cache(&self) -> Option<Result<HashMap<String, String>, Error>> {
        // Same invariant as `get_global_sys_var`: `SysVarCache` protects its internal `Arc` maps
        // under its own `RwLock`, allowing lock-safe delegation when `self.cache` still `needs_rebuild()`.
        if let Some(domain) = &self.domain
            && (Arc::ptr_eq(&domain.sys_var_cache(), &self.cache) || self.cache.needs_rebuild())
        {
            return Some(
                domain
                    .get_session_cache()
                    .map_err(|_| ClusterGlobals::not_loaded()),
            );
        }
        if self.cache.needs_rebuild() {
            return Some(Err(ClusterGlobals::not_loaded()));
        }
        Some(Ok(self.cache.session_cache()))
    }
    // glue: SysVarSync::rebuild skips SetGlobal hooks (#539), so ScopeGlobal reads come from SysVarCache
    fn uses_cached_globals(&self) -> bool {
        true
    }
}
