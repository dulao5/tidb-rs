//! Re-exported from [`tidb_domain::privilege`] (migrated in D06.5 S1a), retaining only the
//! minimal retry classifier helper still used by `sync.rs` until S2 retires `poc-domain`.

use tidb_domain::{MetaReadPolicy, classify_systable_error_msg, extract_core_systable_from_error};

pub use tidb_domain::privilege::*;

use crate::Error;

/// Returns `true` for transient KV/network/timeout errors during `SchemaSync` PoC metadata reloads,
/// and `false` for deterministic metadata/JSON/systable/decode failures.
pub(crate) fn is_retryable_poc_error(err: &Error) -> bool {
    match err {
        Error::Base(base) => MetaReadPolicy::is_retryable_meta_error(base),
        Error::Kv(kv_err) => {
            if let Some(base) = kv_err.as_tidb_error() {
                return MetaReadPolicy::is_retryable_meta_error(base);
            }
            !matches!(kv_err, poc_kv::Error::KeyError(_))
        }
        Error::Meta(_) | Error::Sql(_) | Error::NonRetryableMeta(_) => false,
        Error::Etcd(_) | Error::Timeout => true,
        Error::Other(msg) => {
            let dummy = tidb_base::errors::new(msg.clone());
            MetaReadPolicy::is_retryable_meta_error(&dummy)
                && extract_core_systable_from_error(msg)
                    .and_then(|tbl| classify_systable_error_msg("mysql", tbl, msg))
                    .is_none()
        }
    }
}
