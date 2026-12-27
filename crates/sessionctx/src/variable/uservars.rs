//! go-file: pkg/sessionctx/variable/session.go
//!
//! User-defined variables (`@a`): `variable.UserVarsReader` and `variable.UserVars` (block
//! D05.2). `exprctx` re-exports them.
//!
//! Go's `UserVars` guards two maps with a `sync.RWMutex` and is shared by pointer (the
//! session and the expression contexts that read it); here it is shared by `Arc` with a
//! `parking_lot::RwLock` around both maps. `GetUserVarType` returns a clone of the stored
//! `FieldType` (Go returns the stored pointer; callers in TiDB only read it).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use tidb_types::datum::Datum;
use tidb_types::etc::FieldType;

/// UserVarsReader is used to read user defined variables.
// glue: Go interface variable.UserVarsReader
pub trait UserVarsReader: Send + Sync {
    /// GetUserVarVal get user defined variables' value
    // glue: interface method UserVarsReader.GetUserVarVal
    fn get_user_var_val(&self, name: &str) -> Option<Datum>;
    /// GetUserVarType get user defined variables' type
    // glue: interface method UserVarsReader.GetUserVarType
    fn get_user_var_type(&self, name: &str) -> Option<FieldType>;
    /// Clone clones the user vars
    // glue: interface method UserVarsReader.Clone
    fn clone_reader(&self) -> UserVarsReaderRef;
}

/// A shared `variable.UserVarsReader` interface value.
pub type UserVarsReaderRef = Arc<dyn UserVarsReader>;

/// UserVars is used to provide user variable operations.
///
/// The inner maps sit behind `Arc` so statement-level checkpoints (`deep_copy` / `copy_from`)
/// are O(1) copy-on-write snapshots: read-only statements never clone the maps regardless of
/// how many variables are defined, while writes clone at most once per live snapshot via
/// `Arc::make_mut`.
#[derive(Debug, Default)]
pub struct UserVars {
    /// lock is for user defined variables. values and types is read/write protected.
    inner: RwLock<Arc<UserVarsInner>>,
}

// glue: the two maps Go guards with UserVars.lock
#[derive(Clone, Debug, Default)]
struct UserVarsInner {
    /// values stores the Datum for user variables
    values: HashMap<String, Datum>,
    /// types stores the FieldType for user variables, it cannot be inferred from values when values have not been set yet.
    types: HashMap<String, FieldType>,
}

/// NewUserVars creates a new user UserVars object
// go: NewUserVars L1
pub fn new_user_vars() -> Arc<UserVars> {
    Arc::new(UserVars::default())
}

impl UserVars {
    /// SetUserVarVal set user defined variables' value
    // go: UserVars.SetUserVarVal L1
    pub fn set_user_var_val(&self, name: &str, dt: Datum) {
        let mut inner = self.inner.write();
        Arc::make_mut(&mut *inner)
            .values
            .insert(name.to_owned(), dt);
    }

    /// UnsetUserVar unset an user defined variable by name.
    // go: UserVars.UnsetUserVar L1
    pub fn unset_user_var(&self, var_name: &str) {
        let var_name = tidb_base::gostd::to_lower(var_name);
        let mut inner = self.inner.write();
        if !inner.values.contains_key(&var_name) && !inner.types.contains_key(&var_name) {
            return;
        }
        let inner = Arc::make_mut(&mut *inner);
        inner.values.remove(&var_name);
        inner.types.remove(&var_name);
    }

    /// A copy-on-write snapshot of both maps (O(1) `Arc::clone`; mutations on either side
    /// trigger `Arc::make_mut` so the checkpoint keeps the pre-statement values and types).
    // glue: VS1 plan §4.6 (checkpoint of the user variables)
    pub fn deep_copy(&self) -> UserVars {
        let snap = Arc::clone(&*self.inner.read());
        UserVars {
            inner: RwLock::new(snap),
        }
    }

    /// Replaces both maps with `other`'s snapshot (O(1) restore into the table shared by
    /// expression contexts).
    // glue: VS1 plan §4.6 (restore of the user variables)
    pub fn copy_from(&self, other: &UserVars) {
        let snap = Arc::clone(&*other.inner.read());
        *self.inner.write() = snap;
    }

    /// Whether both hold the same snapshot: `false` once either side was written after
    /// `deep_copy` (a write never reuses a shared snapshot), so a `true` proves nothing was
    /// written in between.
    // glue: compile-retry replay of uncorrelated subqueries (#1633)
    pub fn shares_snapshot_with(&self, other: &UserVars) -> bool {
        Arc::ptr_eq(&*self.inner.read(), &*other.inner.read())
    }

    /// Copies of the values and types maps, read under one lock (Go reads `values` and
    /// `types` while holding `lock.RLock()`).
    // glue: the RLock-guarded map reads of SessionVars.EncodeSessionStates
    pub fn snapshot(&self) -> (HashMap<String, Datum>, HashMap<String, FieldType>) {
        let inner = self.inner.read();
        (inner.values.clone(), inner.types.clone())
    }

    /// SetUserVarType set user defined variables' type
    // go: UserVars.SetUserVarType L1
    pub fn set_user_var_type(&self, name: &str, ft: FieldType) {
        let mut inner = self.inner.write();
        Arc::make_mut(&mut *inner).types.insert(name.to_owned(), ft);
    }
}

impl UserVarsReader for UserVars {
    /// GetUserVarVal get user defined variables' value
    // go: UserVars.GetUserVarVal L1
    fn get_user_var_val(&self, name: &str) -> Option<Datum> {
        self.inner.read().values.get(name).cloned()
    }

    /// GetUserVarType get user defined variables' type
    // go: UserVars.GetUserVarType L2 (returns a clone of the stored type)
    fn get_user_var_type(&self, name: &str) -> Option<FieldType> {
        self.inner.read().types.get(name).cloned()
    }

    /// Clone clones the user vars
    // go: UserVars.Clone L1
    fn clone_reader(&self) -> UserVarsReaderRef {
        Arc::new(self.deep_copy())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_types::datum::new_int_datum;

    #[test]
    fn cow_snapshot_isolates_writes_and_avoids_cloning_on_reads() {
        let uv = new_user_vars();
        let int_tp = FieldType::new(tidb_base::mysql::TypeLonglong);
        for i in 0..64 {
            let k = format!("v{i}");
            uv.set_user_var_val(&k, new_int_datum(i));
            uv.set_user_var_type(&k, int_tp.clone());
        }

        // Snapshot shares the underlying Arc (O(1), zero map clone).
        let snap = uv.deep_copy();
        assert!(Arc::ptr_eq(&uv.inner.read(), &snap.inner.read()));

        // Reads do not trigger a clone.
        assert_eq!(uv.get_user_var_val("v0").unwrap().get_int64(), 0);
        assert_eq!(uv.get_user_var_type("v0"), Some(int_tp.clone()));
        assert!(Arc::ptr_eq(&uv.inner.read(), &snap.inner.read()));

        // First write detaches via Arc::make_mut and leaves the snapshot intact.
        uv.set_user_var_val("v0", new_int_datum(999));
        assert!(!Arc::ptr_eq(&uv.inner.read(), &snap.inner.read()));
        assert_eq!(snap.get_user_var_val("v0").unwrap().get_int64(), 0);
        assert_eq!(uv.get_user_var_val("v0").unwrap().get_int64(), 999);

        // Subsequent writes while unshared mutate in place without re-cloning.
        let after_first_write = Arc::as_ptr(&uv.inner.read());
        uv.set_user_var_val("v1", new_int_datum(888));
        assert_eq!(Arc::as_ptr(&uv.inner.read()), after_first_write);

        // O(1) restore re-shares the snapshot Arc and reverts mutations.
        uv.copy_from(&snap);
        assert!(Arc::ptr_eq(&uv.inner.read(), &snap.inner.read()));
        assert_eq!(uv.get_user_var_val("v0").unwrap().get_int64(), 0);
        assert_eq!(uv.get_user_var_val("v1").unwrap().get_int64(), 1);
    }
}
