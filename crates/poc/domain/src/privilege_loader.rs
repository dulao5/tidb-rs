//! Re-exported from [`tidb_domain::privilege`] (migrated in D06.5 S1a), retaining only the
//! minimal legacy `poc_kv` metadata helper still called by `sync.rs` until S1b/S2 retires
//! `poc-domain`.

use std::collections::HashMap;

#[cfg(test)]
use futures::future::BoxFuture;
use poc_kv::{KeyRange, KvClient, ReadOptions};
use tidb_base::incompatible_metadata::is_core_systable;
use tidb_domain::{
    MetaReadPolicy, classify_systable_error_msg, decode_and_validate_core_systable,
    extract_core_systable_from_error,
};
use tidb_meta::keys as meta_keys;
use tidb_model::{StatePublic, TableInfo};
use tidb_systable::session_io::MYSQL_DB_ID;

pub use tidb_domain::privilege::*;

use crate::{Error, Result};

/// Returns `true` for transient KV/network/timeout errors during legacy `poc-domain::SchemaSync`
/// scans, and `false` for deterministic metadata/JSON/systable/decode failures.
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

#[cfg(test)]
pub(crate) type KvPairsFuture<'a> = BoxFuture<'a, Result<Vec<(Vec<u8>, Vec<u8>)>>>;

#[cfg(test)]
pub(crate) trait MetaKvReader: Send + Sync {
    fn scan_all(&self, ts: u64, range: KeyRange) -> KvPairsFuture<'_>;
}

#[cfg(test)]
pub(crate) async fn load_mysql_table_infos_filtered_with(
    kv: &dyn MetaKvReader,
    ts: u64,
    wanted: &[&str],
) -> Result<HashMap<String, TableInfo>> {
    let prefix = meta_keys::hash_data_prefix(&meta_keys::db_key(MYSQL_DB_ID));
    let range = KeyRange::new(prefix.clone(), meta_keys::prefix_next(&prefix));
    let pairs = kv.scan_all(ts, range).await?;
    decode_mysql_table_infos_pairs(pairs, &prefix, wanted)
}

pub(crate) async fn load_mysql_table_infos_filtered_with_options(
    kv: &KvClient,
    ts: u64,
    wanted: &[&str],
    options: &ReadOptions,
) -> Result<HashMap<String, TableInfo>> {
    let prefix = meta_keys::hash_data_prefix(&meta_keys::db_key(MYSQL_DB_ID));
    let range = KeyRange::new(prefix.clone(), meta_keys::prefix_next(&prefix));
    let pairs = kv
        .snapshot_with_options(ts, options.clone())
        .scan_all(range)
        .await?;
    decode_mysql_table_infos_pairs(pairs, &prefix, wanted)
}

fn peek_mysql_table_lower_name(raw: &[u8]) -> Option<String> {
    let val: serde_json::Value = serde_json::from_slice(raw).ok()?;
    val.get("name")
        .and_then(|n| n.get("L"))
        .and_then(|s| s.as_str())
        .map(str::to_lowercase)
}

fn decode_mysql_table_infos_pairs(
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
    prefix: &[u8],
    wanted: &[&str],
) -> Result<HashMap<String, TableInfo>> {
    let mut out = HashMap::new();
    for (k, v) in pairs {
        let Some(field) = meta_keys::decode_hash_field(&k, prefix) else {
            continue;
        };
        let Some(table_id) = meta_keys::parse_table_key(&field) else {
            continue;
        };
        let lower_name = peek_mysql_table_lower_name(&v);
        if let Some(lower) = lower_name.as_deref()
            && !wanted.contains(&lower)
        {
            continue;
        }
        let check_strict = lower_name
            .as_deref()
            .is_none_or(|n| is_core_systable("mysql", n));
        let t = if check_strict {
            decode_and_validate_core_systable(&v, table_id, lower_name.as_deref())?
        } else {
            let mut tbl = TableInfo::default();
            tbl.unmarshal_json(&v).map_err(|e| {
                Error::NonRetryableMeta(format!(
                    "corrupted TableInfo JSON in mysql meta (table_id={table_id}): {e}"
                ))
            })?;
            tbl
        };
        if t.state == StatePublic && wanted.contains(&t.name.l.as_str()) {
            out.insert(t.name.l.clone(), t);
        }
    }
    Ok(out)
}
