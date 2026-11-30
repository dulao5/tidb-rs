//! go-file: pkg/store/store.go
//!
//! Global storage driver registry (`register`, `new`) and retry-on-bootstrap opening loop.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gostd::url;
use tidb_kv::error::is_txn_retryable_error;
use tidb_kv::kv::{Driver, Storage};
use tikv_client::proto::pdpb;

/// Go `util.DefaultMaxRetries` (`pkg/util/misc.go:60`).
const DEFAULT_MAX_RETRIES: usize = 30;
/// Go `util.RetryInterval` (`pkg/util/misc.go:62`, ms).
const RETRY_INTERVAL: u64 = 500;

static STORES: LazyLock<RwLock<HashMap<String, Arc<dyn Driver>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Register registers a kv storage with unique name and its associated Driver.
///
/// Scheme names are compared case-insensitively (lowercased). Calling `register` again with the
/// same driver name overwrites/fails? Matches Go `store.Register`: returns an error if already
/// registered.
// go: Register L1
pub fn register(name: &str, driver: Arc<dyn Driver>) -> Result<(), Error> {
    let mut stores = STORES.write();
    let name = name.to_ascii_lowercase();
    if stores.contains_key(&name) {
        return Err(errors::new(format!("{name} is already registered")));
    }
    stores.insert(name, driver);
    Ok(())
}

/// Replaces or registers `driver` under `name` (lowercased), returning the previous driver if any.
/// Used by process entrypoints/tests when reconfiguring driver runtime options.
// glue: explicit re-registration helper alongside Go's idempotent-error Register
pub fn register_or_replace(name: &str, driver: Arc<dyn Driver>) -> Option<Arc<dyn Driver>> {
    let mut stores = STORES.write();
    stores.insert(name.to_ascii_lowercase(), driver)
}

/// New creates a kv Storage with path.
///
/// The path must be a URL format `'engine://path?params'`, with the driver already registered via
/// [`register`].
// go: New L1
pub async fn new(path: &str) -> Result<Arc<dyn Storage>, Error> {
    new_store_with_retry(path, DEFAULT_MAX_RETRIES).await
}

// go: newStoreWithRetry L1
async fn new_store_with_retry(path: &str, max_retries: usize) -> Result<Arc<dyn Storage>, Error> {
    new_store_with_retry_interval(path, max_retries, RETRY_INTERVAL).await
}

// go-part: newStoreWithRetry (async retry runner with configurable backoff for tests)
async fn new_store_with_retry_interval(
    path: &str,
    max_retries: usize,
    retry_interval_ms: u64,
) -> Result<Arc<dyn Storage>, Error> {
    let store_url = url::parse(path).map_err(errors::new)?;
    let name = String::from_utf8_lossy(&store_url.scheme).to_ascii_lowercase();
    let Some(d) = load_driver(&name) else {
        return Err(errors::new(format!(
            "invalid uri format, storage {name} is not registered"
        )));
    };

    let mut res: Result<Arc<dyn Storage>, Error> = Err(errors::new(format!(
        "open store {path} failed with 0 retries"
    )));
    for i in 1..=max_retries {
        tidb_base::log_info!("new store", "path" => path);
        match d.open(path).await {
            Ok(store) => {
                res = Ok(store);
                break;
            }
            Err(err) => {
                let retryable = is_new_store_retryable_error(Some(&err));
                res = Err(err);
                if !retryable || i == max_retries {
                    break;
                }
                let sleep_ms = retry_interval_ms.saturating_mul(i as u64);
                tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
            }
        }
    }

    match &res {
        Ok(_) => {
            tidb_base::log_info!("new store with retry success");
        }
        Err(err) => {
            tidb_base::log_warn!("new store with retry failed", "error" => err);
        }
    }
    res
}

// go: loadDriver L1
fn load_driver(name: &str) -> Option<Arc<dyn Driver>> {
    let stores = STORES.read();
    stores.get(name).map(Arc::clone)
}

/// isNewStoreRetryableError checks if the new store operation should be retried under given error.
///
/// Currently, it should be retried if:
/// - Transaction conflict and is retryable (`kv::error::is_txn_retryable_error`)
/// - PD is not bootstrapped at the time of request (`NOT_BOOTSTRAPPED`)
/// - Keyspace requested does not exist (`ENTRY_NOT_FOUND`)
// go: isNewStoreRetryableError L1
pub fn is_new_store_retryable_error(err: Option<&Error>) -> bool {
    let Some(err) = err else {
        return false;
    };
    is_txn_retryable_error(Some(err))
        || is_not_bootstrapped_error(Some(err))
        || is_keyspace_not_exist_error(Some(err))
}

/// IsNotBootstrappedError returns true if the error is PD not bootstrapped error.
// go: IsNotBootstrappedError L1
pub fn is_not_bootstrapped_error(err: Option<&Error>) -> bool {
    let Some(err) = err else {
        return false;
    };
    err.to_string()
        .contains(pdpb::ErrorType::NotBootstrapped.as_str_name())
}

/// IsKeyspaceNotExistError returns true if the error is caused by keyspace not existing.
// go: IsKeyspaceNotExistError L1
pub fn is_keyspace_not_exist_error(err: Option<&Error>) -> bool {
    let Some(err) = err else {
        return false;
    };
    err.to_string()
        .contains(pdpb::ErrorType::EntryNotFound.as_str_name())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tidb_kv::kv::{Client, KvFuture, Snapshot, Transaction, TxnOption};
    use tidb_kv::version::Version;

    use super::*;

    struct DummyStorage(&'static str);

    impl Storage for DummyStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            self.0.to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            "dummy".to_owned()
        }
        fn describe(&self) -> String {
            "dummy".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    struct CountingDriver {
        attempts: AtomicUsize,
        fail_until: usize,
        err_kind: &'static str,
    }

    impl Driver for CountingDriver {
        fn open<'a>(&'a self, _path: &'a str) -> KvFuture<'a, Arc<dyn Storage>> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            let fail_until = self.fail_until;
            let kind = self.err_kind;
            Box::pin(async move {
                if attempt <= fail_until {
                    let err = match kind {
                        "not_bootstrapped" => errors::new("pd error: NOT_BOOTSTRAPPED"),
                        "entry_not_found" => errors::new("pd error: ENTRY_NOT_FOUND"),
                        "retryable" => tidb_kv::error::ErrTxnRetryable.clone(),
                        other => errors::new(other),
                    };
                    return Err(err);
                }
                Ok(Arc::new(DummyStorage("dummy-1")) as Arc<dyn Storage>)
            })
        }
    }

    #[test]
    fn register_is_case_insensitive_and_rejects_duplicates() {
        let d = Arc::new(CountingDriver {
            attempts: AtomicUsize::new(0),
            fail_until: 0,
            err_kind: "",
        });
        register("StoreTestDup", Arc::clone(&d) as Arc<dyn Driver>).unwrap();
        let err = register("storetestdup", d as Arc<dyn Driver>).unwrap_err();
        assert_eq!(err.to_string(), "storetestdup is already registered");
        assert!(load_driver("storetestdup").is_some());
    }

    #[test]
    fn error_classifiers_match_go_semantics() {
        assert!(!is_new_store_retryable_error(None));
        assert!(!is_not_bootstrapped_error(None));
        assert!(!is_keyspace_not_exist_error(None));

        let non_retryable = errors::new("dial tcp refused");
        assert!(!is_new_store_retryable_error(Some(&non_retryable)));

        let not_bootstrapped = errors::new("rpc failed: NOT_BOOTSTRAPPED");
        assert!(is_not_bootstrapped_error(Some(&not_bootstrapped)));
        assert!(is_new_store_retryable_error(Some(&not_bootstrapped)));

        let keyspace_missing = errors::new("keyspace load: ENTRY_NOT_FOUND");
        assert!(is_keyspace_not_exist_error(Some(&keyspace_missing)));
        assert!(is_new_store_retryable_error(Some(&keyspace_missing)));

        assert!(is_new_store_retryable_error(Some(
            &tidb_kv::error::ErrTxnRetryable
        )));
    }

    #[tokio::test]
    async fn open_unknown_scheme_and_retry_paths() {
        let err = new_store_with_retry_interval("unknownscheme://127.0.0.1:2379", 3, 1)
            .await
            .err()
            .unwrap();
        assert_eq!(
            err.to_string(),
            "invalid uri format, storage unknownscheme is not registered"
        );

        let d_retry = Arc::new(CountingDriver {
            attempts: AtomicUsize::new(0),
            fail_until: 2,
            err_kind: "not_bootstrapped",
        });
        register("RetryOk", Arc::clone(&d_retry) as Arc<dyn Driver>).unwrap();
        let store = new_store_with_retry_interval("RETRYOK://127.0.0.1:2379", 5, 1)
            .await
            .unwrap();
        assert_eq!(store.uuid(), "dummy-1");
        assert_eq!(d_retry.attempts.load(Ordering::SeqCst), 3);

        let d_fatal = Arc::new(CountingDriver {
            attempts: AtomicUsize::new(0),
            fail_until: 5,
            err_kind: "permanent failure",
        });
        register("FatalFail", Arc::clone(&d_fatal) as Arc<dyn Driver>).unwrap();
        let err = new_store_with_retry_interval("fatalfail://127.0.0.1:2379", 5, 1)
            .await
            .err()
            .unwrap();
        assert_eq!(err.to_string(), "permanent failure");
        assert_eq!(d_fatal.attempts.load(Ordering::SeqCst), 1);

        let d_exhaust = Arc::new(CountingDriver {
            attempts: AtomicUsize::new(0),
            fail_until: 10,
            err_kind: "entry_not_found",
        });
        register("ExhaustFail", Arc::clone(&d_exhaust) as Arc<dyn Driver>).unwrap();
        let err = new_store_with_retry_interval("exhaustfail://127.0.0.1:2379", 3, 1)
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("ENTRY_NOT_FOUND"), "{err}");
        assert_eq!(d_exhaust.attempts.load(Ordering::SeqCst), 3);
    }
}
