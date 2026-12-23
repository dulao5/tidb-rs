//! go-file: pkg/util/stmtsummary/v2/record.go
//!
//! Persistent statements summary v2 record model (`StmtRecord`), accumulation (`add`),
//! eviction aggregation (`merge`), SQL truncation (`format_sql`), and Go v8.5.8 wire-compatible
//! JSON Lines serialization (`D14.3` Part 2, Slice V2-1).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::Ordering;

use serde::{Deserialize, Deserializer};
use tidb_base::Error;
use tidb_base::gostd::json as gojson;
use tidb_base::gostd::time as gotime;

use crate::plancodec::codec::{BinaryPlanDiscardedEncoded, PlanDiscardedEncoded};
use crate::stmtsummary::statement_summary::{MaxEncodedPlanSizeInBytes, StmtExecInfo};

/// Empty JSON object `{}` representing Go `struct{}` map values (`map[string]struct{}`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct EmptyStruct {}

/// Flattened RU summary matching Go embedded `stmtsummary.StmtRUSummary`
/// (`pkg/util/stmtsummary/statement_summary.go:1014-1021`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct StmtRuSummary {
    #[serde(default)]
    pub sum_rru: f64,
    #[serde(default)]
    pub sum_wru: f64,
    #[serde(default)]
    pub sum_ru_wait_duration: i64,
    #[serde(default)]
    pub max_rru: f64,
    #[serde(default)]
    pub max_wru: f64,
    #[serde(default)]
    pub max_ru_wait_duration: i64,
}

impl StmtRuSummary {
    /// Accumulates one statement's `RUDetails` into `self` (matching Go `StmtRUSummary.Add`).
    // glue: helper mirroring Go StmtRUSummary.Add for StmtRecord::add
    pub fn add(&mut self, ru: Option<&tidb_execdetails::clientgo::RUDetails>) {
        let Some(ru) = ru else {
            return;
        };
        let rru = ru.rru();
        self.sum_rru += rru;
        if self.max_rru < rru {
            self.max_rru = rru;
        }
        let wru = ru.wru();
        self.sum_wru += wru;
        if self.max_wru < wru {
            self.max_wru = wru;
        }
        let wait = ru.ru_wait_duration();
        self.sum_ru_wait_duration += wait;
        if self.max_ru_wait_duration < wait {
            self.max_ru_wait_duration = wait;
        }
    }

    /// Merges another `StmtRuSummary` into `self` (matching Go `StmtRUSummary.Merge`).
    // glue: helper mirroring Go StmtRUSummary.Merge for StmtRecord::merge
    pub fn merge(&mut self, other: &StmtRuSummary) {
        self.sum_rru += other.sum_rru;
        if self.max_rru < other.max_rru {
            self.max_rru = other.max_rru;
        }
        self.sum_wru += other.sum_wru;
        if self.max_wru < other.max_wru {
            self.max_wru = other.max_wru;
        }
        self.sum_ru_wait_duration += other.sum_ru_wait_duration;
        if self.max_ru_wait_duration < other.max_ru_wait_duration {
            self.max_ru_wait_duration = other.max_ru_wait_duration;
        }
    }
}

// glue: serde null-tolerant deserializer for Go `[]string` / `map[...]`
fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

// glue: Go `string` raw-byte JSON deserializer (`null` -> empty bytes)
mod go_bytes_json {
    use serde::{Deserialize, Deserializer};

    // glue: deserialize JSON string or null into raw bytes
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        Ok(Option::<String>::deserialize(d)?
            .unwrap_or_default()
            .into_bytes())
    }
}

// glue: Go `time.Time` JSON deserializer matching `Time.UnmarshalJSON` (RFC3339Nano, `null` -> zero)
mod gotime_json {
    use serde::de::Error as DeError;
    use serde::{Deserialize, Deserializer};
    use tidb_base::gostd::time as gotime;

    // glue: serde deserialize helper for gotime::Time (`null` -> default zero time)
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<gotime::Time, D::Error> {
        let opt = Option::<String>::deserialize(d)?;
        let Some(raw) = opt else {
            return Ok(gotime::Time::default());
        };
        gotime::Time::parse_strict_rfc3339(&raw).map_err(D::Error::custom)
    }
}

/// Compact JSON encoder matching Go `encoding/json.Marshal` byte-for-byte (HTML escaping,
/// U+2028/U+2029 escaping, per-invalid-byte `\ufffd` escapes for raw Go strings, Go `float64`
/// formatting, `null` for empty `index_names`, and sorted map keys).
struct GoJsonWriter {
    out: String,
    first: bool,
}

impl GoJsonWriter {
    // glue: allocate Go-compatible JSON object buffer
    fn new(cap: usize) -> Self {
        let mut out = String::with_capacity(cap);
        out.push('{');
        Self { out, first: true }
    }

    // glue: write field comma + quoted key + colon
    fn key(&mut self, name: &str) {
        if !self.first {
            self.out.push(',');
        }
        self.first = false;
        self.out.push('"');
        self.out.push_str(name);
        self.out.push_str("\":");
    }

    // glue: write Go JSON string field (`escapeHTML = true`)
    fn field_str(&mut self, name: &str, v: &str) {
        self.key(name);
        gojson::append_string(&mut self.out, v);
    }

    // glue: write Go JSON raw-byte string field (`\ufffd` per invalid byte, raw valid U+FFFD)
    fn field_go_bytes(&mut self, name: &str, v: &[u8]) {
        self.key(name);
        gojson::append_go_string(&mut self.out, v);
    }

    // glue: write JSON boolean field
    fn field_bool(&mut self, name: &str, v: bool) {
        self.key(name);
        self.out.push_str(if v { "true" } else { "false" });
    }

    // glue: write JSON signed 64-bit integer field
    fn field_i64(&mut self, name: &str, v: i64) {
        self.key(name);
        let _ = write!(&mut self.out, "{v}");
    }

    // glue: write JSON signed 32-bit integer field
    fn field_i32(&mut self, name: &str, v: i32) {
        self.key(name);
        let _ = write!(&mut self.out, "{v}");
    }

    // glue: write JSON unsigned 64-bit integer field
    fn field_u64(&mut self, name: &str, v: u64) {
        self.key(name);
        let _ = write!(&mut self.out, "{v}");
    }

    // glue: write JSON unsigned 32-bit integer field
    fn field_u32(&mut self, name: &str, v: u32) {
        self.key(name);
        let _ = write!(&mut self.out, "{v}");
    }

    // glue: write Go JSON float64 field (`encoding/json.floatEncoder.encode`)
    fn field_f64(&mut self, name: &str, v: f64) -> Result<(), Error> {
        if v.is_nan() || v.is_infinite() {
            return Err(Error::plain(format!(
                "json: unsupported value: {v} in field {name}"
            )));
        }
        self.key(name);
        self.out.push_str(&gojson::format_float(v));
        Ok(())
    }

    // glue: write Go `time.Time.MarshalJSON` RFC3339Nano string field
    fn field_time(&mut self, name: &str, v: &gotime::Time) -> Result<(), Error> {
        let formatted = v.append_strict_rfc3339().map_err(|e| {
            Error::plain(format!(
                "json: error calling MarshalJSON for type time.Time: Time.MarshalJSON: {e}"
            ))
        })?;
        self.key(name);
        self.out.push('"');
        self.out.push_str(&formatted);
        self.out.push('"');
        Ok(())
    }

    // glue: write Go `[]string` field (`null` when empty, matching nil `StmtCtx.IndexNames`)
    fn field_str_slice_or_null(&mut self, name: &str, v: &[String]) {
        self.key(name);
        if v.is_empty() {
            self.out.push_str("null");
            return;
        }
        self.out.push('[');
        for (i, item) in v.iter().enumerate() {
            if i > 0 {
                self.out.push(',');
            }
            gojson::append_string(&mut self.out, item);
        }
        self.out.push(']');
    }

    // glue: write Go `map[string]int` field with sorted keys
    fn field_i64_map(&mut self, name: &str, map: &BTreeMap<String, i64>) {
        self.key(name);
        self.out.push('{');
        for (i, (k, v)) in map.iter().enumerate() {
            if i > 0 {
                self.out.push(',');
            }
            gojson::append_string(&mut self.out, k);
            self.out.push(':');
            let _ = write!(&mut self.out, "{v}");
        }
        self.out.push('}');
    }

    // glue: write Go `map[string]struct{}` field with sorted keys
    fn field_empty_map(&mut self, name: &str, map: &BTreeMap<String, EmptyStruct>) {
        self.key(name);
        self.out.push('{');
        for (i, k) in map.keys().enumerate() {
            if i > 0 {
                self.out.push(',');
            }
            gojson::append_string(&mut self.out, k);
            self.out.push_str(":{}");
        }
        self.out.push('}');
    }

    // glue: close JSON object and return encoded UTF-8 bytes
    fn finish(mut self) -> Vec<u8> {
        self.out.push('}');
        self.out.into_bytes()
    }
}

/// StmtRecord represents a statement statistics record (`pkg/util/stmtsummary/v2/record.go:39`).
///
/// All 111 JSON keys (105 direct + 6 flattened `StmtRuSummary`) match Go v8.5.8 `encoding/json`
/// wire format byte-for-byte via [`StmtRecord::marshal_go_json`]. All `time.Duration` fields are
/// stored as `i64` nanoseconds.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
pub struct StmtRecord {
    // Each record is summarized between [Begin, End).
    #[serde(default)]
    pub begin: i64,
    #[serde(default)]
    pub end: i64,

    // Immutable
    #[serde(default)]
    pub schema_name: String,
    #[serde(default)]
    pub digest: String,
    #[serde(default)]
    pub plan_digest: String,
    #[serde(default)]
    pub stmt_type: String,
    #[serde(default)]
    pub normalized_sql: String,
    #[serde(default)]
    pub table_names: String,
    #[serde(default)]
    pub is_internal: bool,

    // Basic
    #[serde(default, with = "go_bytes_json")]
    pub sample_sql: Vec<u8>,
    #[serde(default)]
    pub charset: String,
    #[serde(default)]
    pub collation: String,
    #[serde(default)]
    pub prev_sql: String,
    #[serde(default)]
    pub sample_plan: String,
    #[serde(default)]
    pub sample_binary_plan: String,
    #[serde(default)]
    pub plan_hint: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub index_names: Vec<String>,
    #[serde(default)]
    pub exec_count: i64,
    #[serde(default)]
    pub sum_errors: i64,
    #[serde(default)]
    pub sum_warnings: i64,

    // Latency (nanoseconds)
    #[serde(default)]
    pub sum_latency: i64,
    #[serde(default)]
    pub max_latency: i64,
    #[serde(default)]
    pub min_latency: i64,
    #[serde(default)]
    pub sum_parse_latency: i64,
    #[serde(default)]
    pub max_parse_latency: i64,
    #[serde(default)]
    pub sum_compile_latency: i64,
    #[serde(default)]
    pub max_compile_latency: i64,

    // Coprocessor
    #[serde(default)]
    pub sum_num_cop_tasks: i64,
    #[serde(default)]
    pub max_cop_process_time: i64,
    #[serde(default)]
    pub max_cop_process_address: String,
    #[serde(default)]
    pub max_cop_wait_time: i64,
    #[serde(default)]
    pub max_cop_wait_address: String,

    // TiKV
    #[serde(default)]
    pub sum_process_time: i64,
    #[serde(default)]
    pub max_process_time: i64,
    #[serde(default)]
    pub sum_wait_time: i64,
    #[serde(default)]
    pub max_wait_time: i64,
    #[serde(default)]
    pub sum_backoff_time: i64,
    #[serde(default)]
    pub max_backoff_time: i64,
    #[serde(default)]
    pub sum_total_keys: i64,
    #[serde(default)]
    pub max_total_keys: i64,
    #[serde(default)]
    pub sum_processed_keys: i64,
    #[serde(default)]
    pub max_processed_keys: i64,
    #[serde(default)]
    pub sum_rocksdb_delete_skipped_count: u64,
    #[serde(default)]
    pub max_rocksdb_delete_skipped_count: u64,
    #[serde(default)]
    pub sum_rocksdb_key_skipped_count: u64,
    #[serde(default)]
    pub max_rocksdb_key_skipped_count: u64,
    #[serde(default)]
    pub sum_rocksdb_block_cache_hit_count: u64,
    #[serde(default)]
    pub max_rocksdb_block_cache_hit_count: u64,
    #[serde(default)]
    pub sum_rocksdb_block_read_count: u64,
    #[serde(default)]
    pub max_rocksdb_block_read_count: u64,
    #[serde(default)]
    pub sum_rocksdb_block_read_byte: u64,
    #[serde(default)]
    pub max_rocksdb_block_read_byte: u64,

    // Txn
    #[serde(default)]
    pub commit_count: i64,
    #[serde(default)]
    pub sum_get_commit_ts_time: i64,
    #[serde(default)]
    pub max_get_commit_ts_time: i64,
    #[serde(default)]
    pub sum_prewrite_time: i64,
    #[serde(default)]
    pub max_prewrite_time: i64,
    #[serde(default)]
    pub sum_commit_time: i64,
    #[serde(default)]
    pub max_commit_time: i64,
    #[serde(default)]
    pub sum_local_latch_time: i64,
    #[serde(default)]
    pub max_local_latch_time: i64,
    #[serde(default)]
    pub sum_commit_backoff_time: i64,
    #[serde(default)]
    pub max_commit_backoff_time: i64,
    #[serde(default)]
    pub sum_resolve_lock_time: i64,
    #[serde(default)]
    pub max_resolve_lock_time: i64,
    #[serde(default)]
    pub sum_write_keys: i64,
    #[serde(default)]
    pub max_write_keys: i64,
    #[serde(default)]
    pub sum_write_size: i64,
    #[serde(default)]
    pub max_write_size: i64,
    #[serde(default)]
    pub sum_prewrite_region_num: i64,
    #[serde(default)]
    pub max_prewrite_region_num: i32,
    #[serde(default)]
    pub sum_txn_retry: i64,
    #[serde(default)]
    pub max_txn_retry: i64,
    #[serde(default)]
    pub sum_backoff_times: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub backoff_types: BTreeMap<String, i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub auth_users: BTreeMap<String, EmptyStruct>,

    // Other
    #[serde(default)]
    pub sum_mem: i64,
    #[serde(default)]
    pub max_mem: i64,
    #[serde(default)]
    pub sum_disk: i64,
    #[serde(default)]
    pub max_disk: i64,
    #[serde(default)]
    pub sum_affected_rows: u64,
    #[serde(default)]
    pub sum_kv_total: i64,
    #[serde(default)]
    pub sum_pd_total: i64,
    #[serde(default)]
    pub sum_backoff_total: i64,
    #[serde(default)]
    pub sum_write_sql_resp_total: i64,
    #[serde(default)]
    pub sum_tidb_cpu: i64,
    #[serde(default)]
    pub sum_tikv_cpu: i64,
    #[serde(default)]
    pub sum_result_rows: i64,
    #[serde(default)]
    pub max_result_rows: i64,
    #[serde(default)]
    pub min_result_rows: i64,
    #[serde(default)]
    pub prepared: bool,

    #[serde(default, with = "gotime_json")]
    pub first_seen: gotime::Time,
    #[serde(default, with = "gotime_json")]
    pub last_seen: gotime::Time,

    // Plan cache
    #[serde(default)]
    pub plan_in_cache: bool,
    #[serde(default)]
    pub plan_cache_hits: i64,
    #[serde(default)]
    pub plan_in_binding: bool,

    // Pessimistic execution retry information.
    #[serde(default)]
    pub exec_retry_count: u64,
    #[serde(default)]
    pub exec_retry_time: i64,

    #[serde(default)]
    pub keyspace_name: String,
    #[serde(default)]
    pub keyspace_id: u32,

    // Request units (RU)
    #[serde(default)]
    pub resource_group_name: String,
    #[serde(flatten)]
    pub ru_summary: StmtRuSummary,

    #[serde(default)]
    pub plan_cache_unqualified_count: i64,
    #[serde(default)]
    pub plan_cache_unqualified_last_reason: String,

    #[serde(default)]
    pub storage_kv: bool,
    #[serde(default)]
    pub storage_mpp: bool,
}

impl StmtRecord {
    /// Serializes this `StmtRecord` to compact JSON bytes matching Go v8.5.8
    /// `encoding/json.Marshal` byte-for-byte.
    // glue: Go encoding/json.Marshal wire encoder for StmtRecord
    pub fn marshal_go_json(&self) -> Result<Vec<u8>, Error> {
        let mut w = GoJsonWriter::new(2048);
        w.field_i64("begin", self.begin);
        w.field_i64("end", self.end);

        w.field_str("schema_name", &self.schema_name);
        w.field_str("digest", &self.digest);
        w.field_str("plan_digest", &self.plan_digest);
        w.field_str("stmt_type", &self.stmt_type);
        w.field_str("normalized_sql", &self.normalized_sql);
        w.field_str("table_names", &self.table_names);
        w.field_bool("is_internal", self.is_internal);

        w.field_go_bytes("sample_sql", &self.sample_sql);
        w.field_str("charset", &self.charset);
        w.field_str("collation", &self.collation);
        w.field_str("prev_sql", &self.prev_sql);
        w.field_str("sample_plan", &self.sample_plan);
        w.field_str("sample_binary_plan", &self.sample_binary_plan);
        w.field_str("plan_hint", &self.plan_hint);
        w.field_str_slice_or_null("index_names", &self.index_names);
        w.field_i64("exec_count", self.exec_count);
        w.field_i64("sum_errors", self.sum_errors);
        w.field_i64("sum_warnings", self.sum_warnings);

        w.field_i64("sum_latency", self.sum_latency);
        w.field_i64("max_latency", self.max_latency);
        w.field_i64("min_latency", self.min_latency);
        w.field_i64("sum_parse_latency", self.sum_parse_latency);
        w.field_i64("max_parse_latency", self.max_parse_latency);
        w.field_i64("sum_compile_latency", self.sum_compile_latency);
        w.field_i64("max_compile_latency", self.max_compile_latency);

        w.field_i64("sum_num_cop_tasks", self.sum_num_cop_tasks);
        w.field_i64("max_cop_process_time", self.max_cop_process_time);
        w.field_str("max_cop_process_address", &self.max_cop_process_address);
        w.field_i64("max_cop_wait_time", self.max_cop_wait_time);
        w.field_str("max_cop_wait_address", &self.max_cop_wait_address);

        w.field_i64("sum_process_time", self.sum_process_time);
        w.field_i64("max_process_time", self.max_process_time);
        w.field_i64("sum_wait_time", self.sum_wait_time);
        w.field_i64("max_wait_time", self.max_wait_time);
        w.field_i64("sum_backoff_time", self.sum_backoff_time);
        w.field_i64("max_backoff_time", self.max_backoff_time);
        w.field_i64("sum_total_keys", self.sum_total_keys);
        w.field_i64("max_total_keys", self.max_total_keys);
        w.field_i64("sum_processed_keys", self.sum_processed_keys);
        w.field_i64("max_processed_keys", self.max_processed_keys);
        w.field_u64(
            "sum_rocksdb_delete_skipped_count",
            self.sum_rocksdb_delete_skipped_count,
        );
        w.field_u64(
            "max_rocksdb_delete_skipped_count",
            self.max_rocksdb_delete_skipped_count,
        );
        w.field_u64(
            "sum_rocksdb_key_skipped_count",
            self.sum_rocksdb_key_skipped_count,
        );
        w.field_u64(
            "max_rocksdb_key_skipped_count",
            self.max_rocksdb_key_skipped_count,
        );
        w.field_u64(
            "sum_rocksdb_block_cache_hit_count",
            self.sum_rocksdb_block_cache_hit_count,
        );
        w.field_u64(
            "max_rocksdb_block_cache_hit_count",
            self.max_rocksdb_block_cache_hit_count,
        );
        w.field_u64(
            "sum_rocksdb_block_read_count",
            self.sum_rocksdb_block_read_count,
        );
        w.field_u64(
            "max_rocksdb_block_read_count",
            self.max_rocksdb_block_read_count,
        );
        w.field_u64(
            "sum_rocksdb_block_read_byte",
            self.sum_rocksdb_block_read_byte,
        );
        w.field_u64(
            "max_rocksdb_block_read_byte",
            self.max_rocksdb_block_read_byte,
        );

        w.field_i64("commit_count", self.commit_count);
        w.field_i64("sum_get_commit_ts_time", self.sum_get_commit_ts_time);
        w.field_i64("max_get_commit_ts_time", self.max_get_commit_ts_time);
        w.field_i64("sum_prewrite_time", self.sum_prewrite_time);
        w.field_i64("max_prewrite_time", self.max_prewrite_time);
        w.field_i64("sum_commit_time", self.sum_commit_time);
        w.field_i64("max_commit_time", self.max_commit_time);
        w.field_i64("sum_local_latch_time", self.sum_local_latch_time);
        w.field_i64("max_local_latch_time", self.max_local_latch_time);
        w.field_i64("sum_commit_backoff_time", self.sum_commit_backoff_time);
        w.field_i64("max_commit_backoff_time", self.max_commit_backoff_time);
        w.field_i64("sum_resolve_lock_time", self.sum_resolve_lock_time);
        w.field_i64("max_resolve_lock_time", self.max_resolve_lock_time);
        w.field_i64("sum_write_keys", self.sum_write_keys);
        w.field_i64("max_write_keys", self.max_write_keys);
        w.field_i64("sum_write_size", self.sum_write_size);
        w.field_i64("max_write_size", self.max_write_size);
        w.field_i64("sum_prewrite_region_num", self.sum_prewrite_region_num);
        w.field_i32("max_prewrite_region_num", self.max_prewrite_region_num);
        w.field_i64("sum_txn_retry", self.sum_txn_retry);
        w.field_i64("max_txn_retry", self.max_txn_retry);
        w.field_i64("sum_backoff_times", self.sum_backoff_times);
        w.field_i64_map("backoff_types", &self.backoff_types);
        w.field_empty_map("auth_users", &self.auth_users);

        w.field_i64("sum_mem", self.sum_mem);
        w.field_i64("max_mem", self.max_mem);
        w.field_i64("sum_disk", self.sum_disk);
        w.field_i64("max_disk", self.max_disk);
        w.field_u64("sum_affected_rows", self.sum_affected_rows);
        w.field_i64("sum_kv_total", self.sum_kv_total);
        w.field_i64("sum_pd_total", self.sum_pd_total);
        w.field_i64("sum_backoff_total", self.sum_backoff_total);
        w.field_i64("sum_write_sql_resp_total", self.sum_write_sql_resp_total);
        w.field_i64("sum_tidb_cpu", self.sum_tidb_cpu);
        w.field_i64("sum_tikv_cpu", self.sum_tikv_cpu);
        w.field_i64("sum_result_rows", self.sum_result_rows);
        w.field_i64("max_result_rows", self.max_result_rows);
        w.field_i64("min_result_rows", self.min_result_rows);
        w.field_bool("prepared", self.prepared);

        w.field_time("first_seen", &self.first_seen)?;
        w.field_time("last_seen", &self.last_seen)?;

        w.field_bool("plan_in_cache", self.plan_in_cache);
        w.field_i64("plan_cache_hits", self.plan_cache_hits);
        w.field_bool("plan_in_binding", self.plan_in_binding);

        w.field_u64("exec_retry_count", self.exec_retry_count);
        w.field_i64("exec_retry_time", self.exec_retry_time);

        if !self.keyspace_name.is_empty() {
            w.field_str("keyspace_name", &self.keyspace_name);
        }
        if self.keyspace_id != 0 {
            w.field_u32("keyspace_id", self.keyspace_id);
        }

        w.field_str("resource_group_name", &self.resource_group_name);
        w.field_f64("sum_rru", self.ru_summary.sum_rru)?;
        w.field_f64("sum_wru", self.ru_summary.sum_wru)?;
        w.field_i64("sum_ru_wait_duration", self.ru_summary.sum_ru_wait_duration);
        w.field_f64("max_rru", self.ru_summary.max_rru)?;
        w.field_f64("max_wru", self.ru_summary.max_wru)?;
        w.field_i64("max_ru_wait_duration", self.ru_summary.max_ru_wait_duration);

        w.field_i64(
            "plan_cache_unqualified_count",
            self.plan_cache_unqualified_count,
        );
        w.field_str(
            "plan_cache_unqualified_last_reason",
            &self.plan_cache_unqualified_last_reason,
        );

        w.field_bool("storage_kv", self.storage_kv);
        w.field_bool("storage_mpp", self.storage_mpp);

        Ok(w.finish())
    }

    /// NewStmtRecord creates a new `StmtRecord` from `StmtExecInfo`.
    ///
    /// `StmtExecInfo` only initializes the immutable/sample metadata; callers then invoke
    /// [`StmtRecord::add`] to accumulate execution statistics.
    // go: NewStmtRecord L2 (KeyspaceName/KeyspaceID are uncollected on StmtExecInfo and default to empty/0 with JSON omitempty; LazyInfo Result errors degrade to empty string)
    pub fn new(info: &StmtExecInfo<'_>) -> Self {
        // Use "," to separate table names to support FIND_IN_SET (preserving Go's exact loop).
        let mut table_names = String::new();
        let tables = &info.stmt_ctx.tables;
        for (i, value) in tables.iter().enumerate() {
            // In `create database` statement, DB name is not empty but table name is empty.
            if value.table.is_empty() {
                continue;
            }
            table_names.push_str(&value.db.to_lowercase());
            table_names.push('.');
            table_names.push_str(&value.table.to_lowercase());
            if i < tables.len() - 1 {
                table_names.push(',');
            }
        }

        let mut plan_digest = info.plan_digest.clone();
        if plan_digest.is_empty() {
            // It comes here only when the plan is 'Point_Get'.
            plan_digest = info.lazy_info.get_plan_digest();
        }

        let max_plan_bytes = MaxEncodedPlanSizeInBytes.load(Ordering::Relaxed);
        let (mut sample_plan, plan_hint, _panic_err) = info.lazy_info.get_encoded_plan();
        if sample_plan.len() > max_plan_bytes {
            sample_plan = PlanDiscardedEncoded.to_owned();
        }
        let mut bin_plan = info.lazy_info.get_binary_plan().unwrap_or_default();
        if bin_plan.len() > max_plan_bytes {
            bin_plan = BinaryPlanDiscardedEncoded.clone();
        }
        let orig_sql = info.lazy_info.get_original_sql().unwrap_or_default();

        StmtRecord {
            begin: 0,
            end: 0,
            schema_name: info.schema_name.clone(),
            digest: info.digest.clone(),
            plan_digest,
            stmt_type: info.stmt_ctx.stmt_type(),
            normalized_sql: info.normalized_sql.clone(),
            table_names,
            is_internal: info.is_internal,
            sample_sql: format_sql(orig_sql.as_bytes()),
            charset: info.charset.clone(),
            collation: info.collation.clone(),
            // PrevSQL is already truncated to cfg.Log.QueryLogMaxLen.
            prev_sql: info.prev_sql.clone(),
            // SamplePlan needs to be decoded so it can't be truncated.
            sample_plan,
            sample_binary_plan: bin_plan,
            plan_hint,
            index_names: info.stmt_ctx.index_names(),
            min_latency: info.total_latency,
            backoff_types: BTreeMap::new(),
            auth_users: BTreeMap::new(),
            min_result_rows: i64::MAX,
            prepared: info.prepared,
            first_seen: info.start_time.clone(),
            last_seen: info.start_time.clone(),
            resource_group_name: info.resource_group_name.clone(),
            ..StmtRecord::default()
        }
    }

    /// Add adds the statistics of `StmtExecInfo` to `StmtRecord`.
    // go: StmtRecord.Add L1
    pub fn add(&mut self, info: &StmtExecInfo<'_>) {
        self.is_internal = self.is_internal && info.is_internal;
        // Add user to auth users set.
        if !info.user.is_empty() {
            self.auth_users.insert(info.user.clone(), EmptyStruct {});
        }
        self.exec_count += 1;
        if !info.succeed {
            self.sum_errors += 1;
        }
        self.sum_warnings += i64::from(info.stmt_ctx.warning_count());

        // Latency
        self.sum_latency += info.total_latency;
        if info.total_latency > self.max_latency {
            self.max_latency = info.total_latency;
        }
        if info.total_latency < self.min_latency {
            self.min_latency = info.total_latency;
        }
        self.sum_parse_latency += info.parse_latency;
        if info.parse_latency > self.max_parse_latency {
            self.max_parse_latency = info.parse_latency;
        }
        self.sum_compile_latency += info.compile_latency;
        if info.compile_latency > self.max_compile_latency {
            self.max_compile_latency = info.compile_latency;
        }

        // Coprocessor
        if let Some(cop_tasks) = &info.cop_tasks {
            self.sum_num_cop_tasks += cop_tasks.num_cop_tasks;
            if cop_tasks.max_process_time > self.max_cop_process_time {
                self.max_cop_process_time = cop_tasks.max_process_time;
                self.max_cop_process_address = cop_tasks.max_process_address.clone();
            }
            if cop_tasks.max_wait_time > self.max_cop_wait_time {
                self.max_cop_wait_time = cop_tasks.max_wait_time;
                self.max_cop_wait_address = cop_tasks.max_wait_address.clone();
            }
        }

        // TiKV
        let td = &info.exec_detail.details_need_p90.time_detail;
        self.sum_process_time += td.process_time;
        if td.process_time > self.max_process_time {
            self.max_process_time = td.process_time;
        }
        self.sum_wait_time += td.wait_time;
        if td.wait_time > self.max_wait_time {
            self.max_wait_time = td.wait_time;
        }
        self.sum_backoff_time += info.exec_detail.backoff_time;
        if info.exec_detail.backoff_time > self.max_backoff_time {
            self.max_backoff_time = info.exec_detail.backoff_time;
        }

        if let Some(sd) = &info.exec_detail.scan_detail {
            self.sum_total_keys += sd.total_keys;
            if sd.total_keys > self.max_total_keys {
                self.max_total_keys = sd.total_keys;
            }
            self.sum_processed_keys += sd.processed_keys;
            if sd.processed_keys > self.max_processed_keys {
                self.max_processed_keys = sd.processed_keys;
            }
            self.sum_rocksdb_delete_skipped_count += sd.rocksdb_delete_skipped_count;
            if sd.rocksdb_delete_skipped_count > self.max_rocksdb_delete_skipped_count {
                self.max_rocksdb_delete_skipped_count = sd.rocksdb_delete_skipped_count;
            }
            self.sum_rocksdb_key_skipped_count += sd.rocksdb_key_skipped_count;
            if sd.rocksdb_key_skipped_count > self.max_rocksdb_key_skipped_count {
                self.max_rocksdb_key_skipped_count = sd.rocksdb_key_skipped_count;
            }
            self.sum_rocksdb_block_cache_hit_count += sd.rocksdb_block_cache_hit_count;
            if sd.rocksdb_block_cache_hit_count > self.max_rocksdb_block_cache_hit_count {
                self.max_rocksdb_block_cache_hit_count = sd.rocksdb_block_cache_hit_count;
            }
            self.sum_rocksdb_block_read_count += sd.rocksdb_block_read_count;
            if sd.rocksdb_block_read_count > self.max_rocksdb_block_read_count {
                self.max_rocksdb_block_read_count = sd.rocksdb_block_read_count;
            }
            self.sum_rocksdb_block_read_byte += sd.rocksdb_block_read_byte;
            if sd.rocksdb_block_read_byte > self.max_rocksdb_block_read_byte {
                self.max_rocksdb_block_read_byte = sd.rocksdb_block_read_byte;
            }
        }

        // Txn
        if let Some(commit_details) = &info.exec_detail.commit_detail {
            self.commit_count += 1;
            self.sum_prewrite_time += commit_details.prewrite_time;
            if commit_details.prewrite_time > self.max_prewrite_time {
                self.max_prewrite_time = commit_details.prewrite_time;
            }
            self.sum_commit_time += commit_details.commit_time;
            if commit_details.commit_time > self.max_commit_time {
                self.max_commit_time = commit_details.commit_time;
            }
            self.sum_get_commit_ts_time += commit_details.get_commit_ts_time;
            if commit_details.get_commit_ts_time > self.max_get_commit_ts_time {
                self.max_get_commit_ts_time = commit_details.get_commit_ts_time;
            }
            let resolve_lock_time = commit_details.resolve_lock.resolve_lock_time;
            self.sum_resolve_lock_time += resolve_lock_time;
            if resolve_lock_time > self.max_resolve_lock_time {
                self.max_resolve_lock_time = resolve_lock_time;
            }
            self.sum_local_latch_time += commit_details.local_latch_time;
            if commit_details.local_latch_time > self.max_local_latch_time {
                self.max_local_latch_time = commit_details.local_latch_time;
            }
            self.sum_write_keys += commit_details.write_keys;
            if commit_details.write_keys > self.max_write_keys {
                self.max_write_keys = commit_details.write_keys;
            }
            self.sum_write_size += commit_details.write_size;
            if commit_details.write_size > self.max_write_size {
                self.max_write_size = commit_details.write_size;
            }
            let prewrite_region_num = commit_details.prewrite_region_num;
            self.sum_prewrite_region_num += i64::from(prewrite_region_num);
            if prewrite_region_num > self.max_prewrite_region_num {
                self.max_prewrite_region_num = prewrite_region_num;
            }
            self.sum_txn_retry += commit_details.txn_retry;
            if commit_details.txn_retry > self.max_txn_retry {
                self.max_txn_retry = commit_details.txn_retry;
            }
            let mu = &commit_details.mu;
            let commit_backoff_time = mu.commit_backoff_time;
            self.sum_commit_backoff_time += commit_backoff_time;
            if commit_backoff_time > self.max_commit_backoff_time {
                self.max_commit_backoff_time = commit_backoff_time;
            }
            self.sum_backoff_times += mu.prewrite_backoff_types.len() as i64;
            for backoff_type in &mu.prewrite_backoff_types {
                *self.backoff_types.entry(backoff_type.clone()).or_insert(0) += 1;
            }
            self.sum_backoff_times += mu.commit_backoff_types.len() as i64;
            for backoff_type in &mu.commit_backoff_types {
                *self.backoff_types.entry(backoff_type.clone()).or_insert(0) += 1;
            }
        }

        // Plan cache
        if info.plan_in_cache {
            self.plan_in_cache = true;
            self.plan_cache_hits += 1;
        } else {
            self.plan_in_cache = false;
        }
        if !info.plan_cache_unqualified.is_empty() {
            self.plan_cache_unqualified_count += 1;
            self.plan_cache_unqualified_last_reason = info.plan_cache_unqualified.clone();
        }

        // SPM
        self.plan_in_binding = info.plan_in_binding;

        // Other
        self.sum_affected_rows += info.stmt_ctx.affected_rows();
        self.sum_mem += info.mem_max;
        if info.mem_max > self.max_mem {
            self.max_mem = info.mem_max;
        }
        self.sum_disk += info.disk_max;
        if info.disk_max > self.max_disk {
            self.max_disk = info.disk_max;
        }
        if info.start_time.before(&self.first_seen) {
            self.first_seen = info.start_time.clone();
        }
        if self.last_seen.before(&info.start_time) {
            self.last_seen = info.start_time.clone();
        }
        if info.exec_retry_count > 0 {
            self.exec_retry_count += info.exec_retry_count;
            self.exec_retry_time += info.exec_retry_time;
        }
        if info.result_rows > 0 {
            self.sum_result_rows += info.result_rows;
            if self.max_result_rows < info.result_rows {
                self.max_result_rows = info.result_rows;
            }
            if self.min_result_rows > info.result_rows {
                self.min_result_rows = info.result_rows;
            }
        } else {
            self.min_result_rows = 0;
        }
        self.sum_kv_total += info.tikv_exec_details.wait_kv_resp_duration;
        self.sum_pd_total += info.tikv_exec_details.wait_pd_resp_duration;
        self.sum_backoff_total += info.tikv_exec_details.backoff_duration;
        self.sum_write_sql_resp_total += info.stmt_exec_details.write_sql_resp_duration;
        self.sum_tidb_cpu +=
            i64::try_from(info.cpu_usages.tidb_cpu_time.as_nanos()).unwrap_or(i64::MAX);
        self.sum_tikv_cpu +=
            i64::try_from(info.cpu_usages.tikv_cpu_time.as_nanos()).unwrap_or(i64::MAX);
        self.ru_summary.add(info.ru_details.as_ref());

        self.storage_kv = info.stmt_ctx.is_tikv.load(Ordering::SeqCst);
        self.storage_mpp = info.stmt_ctx.is_tiflash.load(Ordering::SeqCst);
    }

    /// Merge merges the statistics of another `StmtRecord` into `self` (evicted summary bucket).
    // go: StmtRecord.Merge L1
    pub fn merge(&mut self, other: &StmtRecord) {
        // User
        for user in other.auth_users.keys() {
            self.auth_users.insert(user.clone(), EmptyStruct {});
        }
        // ExecCount and SumWarnings
        self.exec_count += other.exec_count;
        self.sum_warnings += other.sum_warnings;
        // Latency
        self.sum_latency += other.sum_latency;
        if self.max_latency < other.max_latency {
            self.max_latency = other.max_latency;
        }
        if self.min_latency > other.min_latency {
            self.min_latency = other.min_latency;
        }
        self.sum_parse_latency += other.sum_parse_latency;
        if self.max_parse_latency < other.max_parse_latency {
            self.max_parse_latency = other.max_parse_latency;
        }
        self.sum_compile_latency += other.sum_compile_latency;
        if self.max_compile_latency < other.max_compile_latency {
            self.max_compile_latency = other.max_compile_latency;
        }
        // Coprocessor
        self.sum_num_cop_tasks += other.sum_num_cop_tasks;
        if self.max_cop_process_time < other.max_cop_process_time {
            self.max_cop_process_time = other.max_cop_process_time;
            self.max_cop_process_address = other.max_cop_process_address.clone();
        }
        if self.max_cop_wait_time < other.max_cop_wait_time {
            self.max_cop_wait_time = other.max_cop_wait_time;
            self.max_cop_wait_address = other.max_cop_wait_address.clone();
        }
        // TiKV
        self.sum_process_time += other.sum_process_time;
        if self.max_process_time < other.max_process_time {
            self.max_process_time = other.max_process_time;
        }
        self.sum_wait_time += other.sum_wait_time;
        if self.max_wait_time < other.max_wait_time {
            self.max_wait_time = other.max_wait_time;
        }
        self.sum_backoff_time += other.sum_backoff_time;
        if self.max_backoff_time < other.max_backoff_time {
            self.max_backoff_time = other.max_backoff_time;
        }
        self.sum_total_keys += other.sum_total_keys;
        if self.max_total_keys < other.max_total_keys {
            self.max_total_keys = other.max_total_keys;
        }
        self.sum_processed_keys += other.sum_processed_keys;
        if self.max_processed_keys < other.max_processed_keys {
            self.max_processed_keys = other.max_processed_keys;
        }
        self.sum_rocksdb_delete_skipped_count += other.sum_rocksdb_delete_skipped_count;
        if self.max_rocksdb_delete_skipped_count < other.max_rocksdb_delete_skipped_count {
            self.max_rocksdb_delete_skipped_count = other.max_rocksdb_delete_skipped_count;
        }
        self.sum_rocksdb_key_skipped_count += other.sum_rocksdb_key_skipped_count;
        if self.max_rocksdb_key_skipped_count < other.max_rocksdb_key_skipped_count {
            self.max_rocksdb_key_skipped_count = other.max_rocksdb_key_skipped_count;
        }
        self.sum_rocksdb_block_cache_hit_count += other.sum_rocksdb_block_cache_hit_count;
        if self.max_rocksdb_block_cache_hit_count < other.max_rocksdb_block_cache_hit_count {
            self.max_rocksdb_block_cache_hit_count = other.max_rocksdb_block_cache_hit_count;
        }
        self.sum_rocksdb_block_read_count += other.sum_rocksdb_block_read_count;
        if self.max_rocksdb_block_read_count < other.max_rocksdb_block_read_count {
            self.max_rocksdb_block_read_count = other.max_rocksdb_block_read_count;
        }
        self.sum_rocksdb_block_read_byte += other.sum_rocksdb_block_read_byte;
        if self.max_rocksdb_block_read_byte < other.max_rocksdb_block_read_byte {
            self.max_rocksdb_block_read_byte = other.max_rocksdb_block_read_byte;
        }
        // Txn
        self.commit_count += other.commit_count;
        self.sum_prewrite_time += other.sum_prewrite_time;
        if self.max_prewrite_time < other.max_prewrite_time {
            self.max_prewrite_time = other.max_prewrite_time;
        }
        self.sum_commit_time += other.sum_commit_time;
        if self.max_commit_time < other.max_commit_time {
            self.max_commit_time = other.max_commit_time;
        }
        self.sum_get_commit_ts_time += other.sum_get_commit_ts_time;
        if self.max_get_commit_ts_time < other.max_get_commit_ts_time {
            self.max_get_commit_ts_time = other.max_get_commit_ts_time;
        }
        self.sum_commit_backoff_time += other.sum_commit_backoff_time;
        if self.max_commit_backoff_time < other.max_commit_backoff_time {
            self.max_commit_backoff_time = other.max_commit_backoff_time;
        }
        self.sum_resolve_lock_time += other.sum_resolve_lock_time;
        if self.max_resolve_lock_time < other.max_resolve_lock_time {
            self.max_resolve_lock_time = other.max_resolve_lock_time;
        }
        self.sum_local_latch_time += other.sum_local_latch_time;
        if self.max_local_latch_time < other.max_local_latch_time {
            self.max_local_latch_time = other.max_local_latch_time;
        }
        self.sum_write_keys += other.sum_write_keys;
        if self.max_write_keys < other.max_write_keys {
            self.max_write_keys = other.max_write_keys;
        }
        self.sum_write_size += other.sum_write_size;
        if self.max_write_size < other.max_write_size {
            self.max_write_size = other.max_write_size;
        }
        self.sum_prewrite_region_num += other.sum_prewrite_region_num;
        if self.max_prewrite_region_num < other.max_prewrite_region_num {
            self.max_prewrite_region_num = other.max_prewrite_region_num;
        }
        self.sum_txn_retry += other.sum_txn_retry;
        if self.max_txn_retry < other.max_txn_retry {
            self.max_txn_retry = other.max_txn_retry;
        }
        self.sum_backoff_times += other.sum_backoff_times;
        for (backoff_type, backoff_value) in &other.backoff_types {
            *self.backoff_types.entry(backoff_type.clone()).or_insert(0) += *backoff_value;
        }
        // Plan cache
        self.plan_cache_hits += other.plan_cache_hits;
        self.plan_cache_unqualified_count += other.plan_cache_unqualified_count;
        if !other.plan_cache_unqualified_last_reason.is_empty() {
            self.plan_cache_unqualified_last_reason =
                other.plan_cache_unqualified_last_reason.clone();
        }
        // Other
        self.sum_affected_rows += other.sum_affected_rows;
        self.sum_mem += other.sum_mem;
        if self.max_mem < other.max_mem {
            self.max_mem = other.max_mem;
        }
        self.sum_disk += other.sum_disk;
        if self.max_disk < other.max_disk {
            self.max_disk = other.max_disk;
        }
        if self.first_seen.after(&other.first_seen) {
            self.first_seen = other.first_seen.clone();
        }
        if self.last_seen.before(&other.last_seen) {
            self.last_seen = other.last_seen.clone();
        }
        self.exec_retry_count += other.exec_retry_count;
        self.exec_retry_time += other.exec_retry_time;
        self.sum_kv_total += other.sum_kv_total;
        self.sum_pd_total += other.sum_pd_total;
        self.sum_backoff_total += other.sum_backoff_total;
        self.sum_write_sql_resp_total += other.sum_write_sql_resp_total;
        self.sum_tidb_cpu += other.sum_tidb_cpu;
        self.sum_tikv_cpu += other.sum_tikv_cpu;
        self.sum_errors += other.sum_errors;
        self.ru_summary.merge(&other.ru_summary);
    }
}

/// Truncate SQL to `max_sql_length()` bytes, appending `(len:<bytes>)` when truncated
/// (matching Go `record.go:595-605` raw byte slicing).
// go: formatSQL L1
pub fn format_sql(sql: &[u8]) -> Vec<u8> {
    let max_len = max_sql_length() as usize;
    let length = sql.len();
    if length > max_len {
        let suffix = format!("(len:{length})");
        let mut out = Vec::with_capacity(max_len + suffix.len());
        out.extend_from_slice(&sql[..max_len]);
        out.extend_from_slice(suffix.as_bytes());
        return out;
    }
    sql.to_vec()
}

/// Returns the active `MaxSQLLength` from `GlobalStmtSummary`, or default `4096`.
// go: maxSQLLength L1
pub fn max_sql_length() -> u32 {
    super::global_max_sql_length().unwrap_or(4096)
}

#[cfg(test)]
pub(crate) mod test_helpers {
    use std::time::Duration;

    use tidb_base::Error;
    use tidb_base::gostd::time as gotime;
    use tidb_execdetails::clientgo::{
        CommitDetails, CommitDetailsMu, ResolveLockDetail, ScanDetail, TimeDetail,
    };
    use tidb_execdetails::execdetails::{
        CopTasksSummary, DetailsNeedP90, ExecDetails, StmtExecDetails,
    };
    use tidb_execdetails::ppcpuusage::CPUUsages;
    use tidb_sessionctx::stmtctx::{StatementContext, TableEntry, new_stmt_ctx};

    use crate::stmtsummary::statement_summary::{StmtExecInfo, StmtExecLazyInfo};

    pub(crate) struct MockLazyInfo;

    impl StmtExecLazyInfo for MockLazyInfo {
        // go: mockLazyInfo.GetOriginalSQL L1
        fn get_original_sql(&self) -> Result<String, Error> {
            Ok(String::new())
        }

        // go: mockLazyInfo.GetEncodedPlan L1
        fn get_encoded_plan(&self) -> (String, String, Option<String>) {
            (String::new(), String::new(), None)
        }

        // go: mockLazyInfo.GetBinaryPlan L1
        fn get_binary_plan(&self) -> Result<String, Error> {
            Ok(String::new())
        }

        // go: mockLazyInfo.GetPlanDigest L1
        fn get_plan_digest(&self) -> String {
            String::new()
        }
    }

    pub(crate) static MOCK_LAZY_INFO: MockLazyInfo = MockLazyInfo;

    /// Builds a StatementContext matching Go `GenerateStmtExecInfo4Test`.
    // glue: owns StatementContext so callers can borrow it into StmtExecInfo<'a>
    pub(crate) fn new_test_stmt_ctx() -> StatementContext {
        let mut sc = new_stmt_ctx();
        sc.set_stmt_type("Select".to_owned());
        sc.tables = vec![
            TableEntry {
                db: "db1".to_owned(),
                table: "tb1".to_owned(),
            },
            TableEntry {
                db: "db2".to_owned(),
                table: "tb2".to_owned(),
            },
        ];
        sc.append_index_name("a".to_owned());
        sc.add_affected_rows(10000);
        sc
    }

    /// GenerateStmtExecInfo4Test generates a new `StmtExecInfo` for testing purposes.
    // go: GenerateStmtExecInfo4Test L1
    pub(crate) fn generate_stmt_exec_info_for_test<'a>(
        digest: &str,
        sc: &'a StatementContext,
    ) -> StmtExecInfo<'a> {
        let mut exec_detail = ExecDetails {
            backoff_time: 80,
            request_count: 10,
            commit_detail: Some(Box::new(CommitDetails {
                get_commit_ts_time: 100,
                prewrite_time: 10_000,
                commit_time: 1_000,
                local_latch_time: 10,
                mu: CommitDetailsMu {
                    commit_backoff_time: 200,
                    prewrite_backoff_types: vec!["txnlock".to_owned()],
                    commit_backoff_types: Vec::new(),
                    ..CommitDetailsMu::default()
                },
                write_keys: 20_000,
                write_size: 200_000,
                prewrite_region_num: 20,
                txn_retry: 2,
                resolve_lock: ResolveLockDetail {
                    resolve_lock_time: 2_000,
                },
                ..CommitDetails::default()
            })),
            scan_detail: Some(Box::new(ScanDetail {
                total_keys: 1_000,
                processed_keys: 500,
                rocksdb_delete_skipped_count: 100,
                rocksdb_key_skipped_count: 10,
                rocksdb_block_cache_hit_count: 10,
                rocksdb_block_read_count: 10,
                rocksdb_block_read_byte: 1_000,
                ..ScanDetail::default()
            })),
            details_need_p90: DetailsNeedP90 {
                time_detail: TimeDetail {
                    process_time: 500,
                    wait_time: 50,
                    ..TimeDetail::default()
                },
                callee_address: "129".to_owned(),
                ..DetailsNeedP90::default()
            },
            ..ExecDetails::default()
        };
        let _ = &mut exec_detail;
        StmtExecInfo {
            schema_name: "schema_name".to_owned(),
            charset: String::new(),
            collation: String::new(),
            normalized_sql: "normalized_sql".to_owned(),
            digest: digest.to_owned(),
            prev_sql: String::new(),
            prev_sql_digest: String::new(),
            plan_digest: "plan_digest".to_owned(),
            user: "user".to_owned(),
            total_latency: 10_000,
            parse_latency: 100,
            compile_latency: 1_000,
            stmt_ctx: sc,
            cop_tasks: Some(CopTasksSummary {
                num_cop_tasks: 10,
                max_process_address: "127".to_owned(),
                max_process_time: 15_000,
                max_wait_address: "128".to_owned(),
                max_wait_time: 1_500,
                ..CopTasksSummary::default()
            }),
            exec_detail,
            mem_max: 10_000,
            disk_max: 10_000,
            start_time: gotime::date(2019, 1, 1, 10, 10, 10, 10, &gotime::utc()),
            is_internal: false,
            succeed: true,
            plan_in_cache: false,
            plan_in_binding: false,
            exec_retry_count: 0,
            exec_retry_time: 0,
            stmt_exec_details: StmtExecDetails::default(),
            result_rows: 0,
            tikv_exec_details: Default::default(),
            cpu_usages: CPUUsages {
                tidb_cpu_time: Duration::from_nanos(20),
                tikv_cpu_time: Duration::from_nanos(10_000),
            },
            prepared: false,
            resource_group_name: "rg1".to_owned(),
            ru_details: None,
            plan_cache_unqualified: String::new(),
            lazy_info: &MOCK_LAZY_INFO,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_helpers::{generate_stmt_exec_info_for_test, new_test_stmt_ctx};
    use super::*;
    use crate::stmtsummary::OPTS_LOCK;

    #[test]
    fn stmt_record_add_and_merge_match_go() {
        let sc = new_test_stmt_ctx();
        let info = generate_stmt_exec_info_for_test("digest1", &sc);
        let mut r1 = StmtRecord::new(&info);
        r1.add(&info);
        r1.add(&info);

        assert_eq!(r1.schema_name, "schema_name");
        assert_eq!(r1.table_names, "db1.tb1,db2.tb2");
        assert_eq!(r1.index_names, vec!["a"]);
        assert_eq!(r1.exec_count, 2);
        assert_eq!(r1.sum_latency, 20_000);
        assert_eq!(r1.max_latency, 10_000);
        assert_eq!(r1.min_latency, 10_000);
        assert_eq!(r1.sum_tidb_cpu, 40);
        assert_eq!(r1.sum_tikv_cpu, 20_000);
        assert_eq!(r1.commit_count, 2);
        assert_eq!(r1.sum_backoff_times, 2);
        assert_eq!(r1.backoff_types.get("txnlock"), Some(&2));
        assert!(r1.auth_users.contains_key("user"));
        assert_eq!(r1.min_result_rows, 0);

        let mut r2 = StmtRecord::new(&info);
        r2.add(&info);
        r2.ru_summary = StmtRuSummary {
            sum_rru: 1.5,
            sum_wru: 2.5,
            sum_ru_wait_duration: 1_000,
            max_rru: 1.5,
            max_wru: 2.5,
            max_ru_wait_duration: 1_000,
        };
        r1.merge(&r2);
        assert_eq!(r1.exec_count, 3);
        assert_eq!(r1.sum_latency, 30_000);
        assert_eq!(r1.backoff_types.get("txnlock"), Some(&3));
        assert_eq!(r1.ru_summary.sum_rru, 1.5);
        assert_eq!(r1.ru_summary.max_wru, 2.5);
    }

    #[test]
    fn stmt_record_json_round_trip_matches_go_v858_wire_format() {
        let sc = new_test_stmt_ctx();
        let mut info = generate_stmt_exec_info_for_test("digest_wire", &sc);
        // Non-UTC timezone (Asia/Tokyo = +09:00) to verify RFC3339Nano round-trip.
        let tokyo = gotime::fixed_zone("Asia/Tokyo", 9 * 3600);
        info.start_time = gotime::date(2026, 12, 21, 21, 5, 6, 123_456_789, &tokyo);
        info.result_rows = 42;

        let mut rec = StmtRecord::new(&info);
        rec.begin = 1_700_000_000;
        rec.end = 1_700_001_800;
        rec.add(&info);

        let json_bytes = rec.marshal_go_json().unwrap();
        let json_str = std::str::from_utf8(&json_bytes).unwrap();
        let val: serde_json::Value = serde_json::from_str(json_str).unwrap();
        let obj = val.as_object().unwrap();

        // KeyspaceName/KeyspaceID omitted via omitempty -> 109 keys present (111 total when set).
        assert_eq!(obj.len(), 109);
        assert!(!obj.contains_key("keyspace_name"));
        assert!(!obj.contains_key("keyspace_id"));
        assert_eq!(obj["begin"], 1_700_000_000);
        assert_eq!(obj["end"], 1_700_001_800);
        assert_eq!(obj["sum_latency"], 10_000);
        assert_eq!(obj["sum_tidb_cpu"], 20);
        assert_eq!(obj["sum_tikv_cpu"], 10_000);
        assert_eq!(obj["auth_users"], serde_json::json!({"user": {}}));
        assert_eq!(obj["backoff_types"], serde_json::json!({"txnlock": 1}));
        assert_eq!(obj["first_seen"], "2026-12-21T21:05:06.123456789+09:00");
        assert_eq!(obj["sum_rru"], 0);
        assert_eq!(obj["sum_ru_wait_duration"], 0);

        // When keyspace fields are populated, all 111 JSON keys are present.
        rec.keyspace_name = "ks1".to_owned();
        rec.keyspace_id = 7;
        let full_bytes = rec.marshal_go_json().unwrap();
        let full_val: serde_json::Value = serde_json::from_slice(&full_bytes).unwrap();
        assert_eq!(full_val.as_object().unwrap().len(), 111);

        let decoded: StmtRecord = serde_json::from_slice(&full_bytes).unwrap();
        assert_eq!(decoded.digest, rec.digest);
        assert!(decoded.first_seen.equal(&rec.first_seen));
        assert_eq!(decoded.auth_users, rec.auth_users);
        assert_eq!(decoded.backoff_types, rec.backoff_types);
        assert_eq!(decoded.keyspace_name, "ks1");
        assert_eq!(decoded.keyspace_id, 7);
    }

    #[test]
    fn stmt_record_marshal_go_json_matches_go_v858_byte_for_byte() {
        // Golden lines generated directly by Go 1.25.12 + TiDB v8.5.8 `v2.StmtRecord`
        // (`json.Marshal(&rec)`), exercising HTML escaping (`< > &`), control chars, U+2028/U+2029,
        // per-invalid-byte `\ufffd` vs raw valid U+FFFD, Go float formatting (`0`, `1e-7`, `1e+21`,
        // `0.000001`, `12.345`), `null` empty `index_names`, sorted maps, `omitempty`, and TZ.
        let jst = gotime::fixed_zone("Asia/Tokyo", 9 * 3600);
        let t1 = gotime::date(2026, 12, 21, 15, 30, 45, 123_456_789, &jst);
        let t2 = gotime::date(2026, 12, 21, 15, 31, 0, 0, &gotime::utc());

        let go_empty = r#"{"begin":1700000000,"end":1700001800,"schema_name":"","digest":"","plan_digest":"","stmt_type":"","normalized_sql":"","table_names":"","is_internal":false,"sample_sql":"","charset":"","collation":"","prev_sql":"","sample_plan":"","sample_binary_plan":"","plan_hint":"","index_names":null,"exec_count":0,"sum_errors":0,"sum_warnings":0,"sum_latency":0,"max_latency":0,"min_latency":9223372036854775807,"sum_parse_latency":0,"max_parse_latency":0,"sum_compile_latency":0,"max_compile_latency":0,"sum_num_cop_tasks":0,"max_cop_process_time":0,"max_cop_process_address":"","max_cop_wait_time":0,"max_cop_wait_address":"","sum_process_time":0,"max_process_time":0,"sum_wait_time":0,"max_wait_time":0,"sum_backoff_time":0,"max_backoff_time":0,"sum_total_keys":0,"max_total_keys":0,"sum_processed_keys":0,"max_processed_keys":0,"sum_rocksdb_delete_skipped_count":0,"max_rocksdb_delete_skipped_count":0,"sum_rocksdb_key_skipped_count":0,"max_rocksdb_key_skipped_count":0,"sum_rocksdb_block_cache_hit_count":0,"max_rocksdb_block_cache_hit_count":0,"sum_rocksdb_block_read_count":0,"max_rocksdb_block_read_count":0,"sum_rocksdb_block_read_byte":0,"max_rocksdb_block_read_byte":0,"commit_count":0,"sum_get_commit_ts_time":0,"max_get_commit_ts_time":0,"sum_prewrite_time":0,"max_prewrite_time":0,"sum_commit_time":0,"max_commit_time":0,"sum_local_latch_time":0,"max_local_latch_time":0,"sum_commit_backoff_time":0,"max_commit_backoff_time":0,"sum_resolve_lock_time":0,"max_resolve_lock_time":0,"sum_write_keys":0,"max_write_keys":0,"sum_write_size":0,"max_write_size":0,"sum_prewrite_region_num":0,"max_prewrite_region_num":0,"sum_txn_retry":0,"max_txn_retry":0,"sum_backoff_times":0,"backoff_types":{},"auth_users":{},"sum_mem":0,"max_mem":0,"sum_disk":0,"max_disk":0,"sum_affected_rows":0,"sum_kv_total":0,"sum_pd_total":0,"sum_backoff_total":0,"sum_write_sql_resp_total":0,"sum_tidb_cpu":0,"sum_tikv_cpu":0,"sum_result_rows":0,"max_result_rows":0,"min_result_rows":0,"prepared":false,"first_seen":"0001-01-01T00:00:00Z","last_seen":"0001-01-01T00:00:00Z","plan_in_cache":false,"plan_cache_hits":0,"plan_in_binding":false,"exec_retry_count":0,"exec_retry_time":0,"resource_group_name":"","sum_rru":0,"sum_wru":0,"sum_ru_wait_duration":0,"max_rru":0,"max_wru":0,"max_ru_wait_duration":0,"plan_cache_unqualified_count":0,"plan_cache_unqualified_last_reason":"","storage_kv":false,"storage_mpp":false}"#;
        let rec_empty = StmtRecord {
            begin: 1_700_000_000,
            end: 1_700_001_800,
            min_latency: i64::MAX,
            ..Default::default()
        };
        assert_eq!(rec_empty.marshal_go_json().unwrap(), go_empty.as_bytes());

        let go_html = r#"{"begin":1700000000,"end":1700001800,"schema_name":"test","digest":"abcd1234","plan_digest":"plan5678","stmt_type":"Select","normalized_sql":"select * from `t` where `k` \u003e ? and `b` \u003c ? \u0026 ?","table_names":"test.t","is_internal":false,"sample_sql":"select * from `t` where `k` \u003e 1 and `b` \u003c 2 \u0026 3 /* \u0000\b\f\n\r\t\u2028\u2029 */","charset":"utf8mb4","collation":"utf8mb4_bin","prev_sql":"","sample_plan":"","sample_binary_plan":"","plan_hint":"","index_names":null,"exec_count":5,"sum_errors":1,"sum_warnings":2,"sum_latency":500000,"max_latency":200000,"min_latency":50000,"sum_parse_latency":0,"max_parse_latency":0,"sum_compile_latency":0,"max_compile_latency":0,"sum_num_cop_tasks":0,"max_cop_process_time":0,"max_cop_process_address":"","max_cop_wait_time":0,"max_cop_wait_address":"","sum_process_time":0,"max_process_time":0,"sum_wait_time":0,"max_wait_time":0,"sum_backoff_time":0,"max_backoff_time":0,"sum_total_keys":0,"max_total_keys":0,"sum_processed_keys":0,"max_processed_keys":0,"sum_rocksdb_delete_skipped_count":0,"max_rocksdb_delete_skipped_count":0,"sum_rocksdb_key_skipped_count":0,"max_rocksdb_key_skipped_count":0,"sum_rocksdb_block_cache_hit_count":0,"max_rocksdb_block_cache_hit_count":0,"sum_rocksdb_block_read_count":0,"max_rocksdb_block_read_count":0,"sum_rocksdb_block_read_byte":0,"max_rocksdb_block_read_byte":0,"commit_count":0,"sum_get_commit_ts_time":0,"max_get_commit_ts_time":0,"sum_prewrite_time":0,"max_prewrite_time":0,"sum_commit_time":0,"max_commit_time":0,"sum_local_latch_time":0,"max_local_latch_time":0,"sum_commit_backoff_time":0,"max_commit_backoff_time":0,"sum_resolve_lock_time":0,"max_resolve_lock_time":0,"sum_write_keys":0,"max_write_keys":0,"sum_write_size":0,"max_write_size":0,"sum_prewrite_region_num":0,"max_prewrite_region_num":0,"sum_txn_retry":0,"max_txn_retry":0,"sum_backoff_times":0,"backoff_types":{"regionMiss":1,"tikvRPC":2},"auth_users":{"alice":{},"bob":{}},"sum_mem":0,"max_mem":0,"sum_disk":0,"max_disk":0,"sum_affected_rows":0,"sum_kv_total":0,"sum_pd_total":0,"sum_backoff_total":0,"sum_write_sql_resp_total":0,"sum_tidb_cpu":0,"sum_tikv_cpu":0,"sum_result_rows":0,"max_result_rows":0,"min_result_rows":0,"prepared":false,"first_seen":"2026-12-21T15:30:45.123456789+09:00","last_seen":"2026-12-21T15:31:00Z","plan_in_cache":false,"plan_cache_hits":0,"plan_in_binding":false,"exec_retry_count":0,"exec_retry_time":0,"resource_group_name":"","sum_rru":0,"sum_wru":0,"sum_ru_wait_duration":0,"max_rru":0,"max_wru":0,"max_ru_wait_duration":0,"plan_cache_unqualified_count":0,"plan_cache_unqualified_last_reason":"","storage_kv":true,"storage_mpp":false}"#;
        let rec_html = StmtRecord {
            begin: 1_700_000_000,
            end: 1_700_001_800,
            schema_name: "test".to_owned(),
            digest: "abcd1234".to_owned(),
            plan_digest: "plan5678".to_owned(),
            stmt_type: "Select".to_owned(),
            normalized_sql: "select * from `t` where `k` > ? and `b` < ? & ?".to_owned(),
            table_names: "test.t".to_owned(),
            sample_sql: "select * from `t` where `k` > 1 and `b` < 2 & 3 /* \x00\x08\x0c\n\r\t\u{2028}\u{2029} */"
                .as_bytes()
                .to_vec(),
            charset: "utf8mb4".to_owned(),
            collation: "utf8mb4_bin".to_owned(),
            exec_count: 5,
            sum_errors: 1,
            sum_warnings: 2,
            sum_latency: 500_000,
            max_latency: 200_000,
            min_latency: 50_000,
            backoff_types: BTreeMap::from([
                ("tikvRPC".to_owned(), 2),
                ("regionMiss".to_owned(), 1),
            ]),
            auth_users: BTreeMap::from([
                ("bob".to_owned(), EmptyStruct {}),
                ("alice".to_owned(), EmptyStruct {}),
            ]),
            first_seen: t1.clone(),
            last_seen: t2.clone(),
            storage_kv: true,
            ..Default::default()
        };
        assert_eq!(rec_html.marshal_go_json().unwrap(), go_html.as_bytes());

        // Valid literal U+FFFD is emitted as raw UTF-8 EF BF BD, while invalid truncated bytes
        // 0xE4 0xB8 are emitted as 6-character `\ufffd` escapes.
        let go_invalid_utf8 = format!(
            r#"{{"begin":1700000000,"end":1700001800,"schema_name":"","digest":"","plan_digest":"","stmt_type":"Select","normalized_sql":"","table_names":"","is_internal":false,"sample_sql":"select '{}\ufffd\ufffd(len:18)","charset":"","collation":"","prev_sql":"","sample_plan":"","sample_binary_plan":"","plan_hint":"","index_names":null,"exec_count":0,"sum_errors":0,"sum_warnings":0,"sum_latency":0,"max_latency":0,"min_latency":0,"sum_parse_latency":0,"max_parse_latency":0,"sum_compile_latency":0,"max_compile_latency":0,"sum_num_cop_tasks":0,"max_cop_process_time":0,"max_cop_process_address":"","max_cop_wait_time":0,"max_cop_wait_address":"","sum_process_time":0,"max_process_time":0,"sum_wait_time":0,"max_wait_time":0,"sum_backoff_time":0,"max_backoff_time":0,"sum_total_keys":0,"max_total_keys":0,"sum_processed_keys":0,"max_processed_keys":0,"sum_rocksdb_delete_skipped_count":0,"max_rocksdb_delete_skipped_count":0,"sum_rocksdb_key_skipped_count":0,"max_rocksdb_key_skipped_count":0,"sum_rocksdb_block_cache_hit_count":0,"max_rocksdb_block_cache_hit_count":0,"sum_rocksdb_block_read_count":0,"max_rocksdb_block_read_count":0,"sum_rocksdb_block_read_byte":0,"max_rocksdb_block_read_byte":0,"commit_count":0,"sum_get_commit_ts_time":0,"max_get_commit_ts_time":0,"sum_prewrite_time":0,"max_prewrite_time":0,"sum_commit_time":0,"max_commit_time":0,"sum_local_latch_time":0,"max_local_latch_time":0,"sum_commit_backoff_time":0,"max_commit_backoff_time":0,"sum_resolve_lock_time":0,"max_resolve_lock_time":0,"sum_write_keys":0,"max_write_keys":0,"sum_write_size":0,"max_write_size":0,"sum_prewrite_region_num":0,"max_prewrite_region_num":0,"sum_txn_retry":0,"max_txn_retry":0,"sum_backoff_times":0,"backoff_types":{{}},"auth_users":{{"root":{{}}}},"sum_mem":0,"max_mem":0,"sum_disk":0,"max_disk":0,"sum_affected_rows":0,"sum_kv_total":0,"sum_pd_total":0,"sum_backoff_total":0,"sum_write_sql_resp_total":0,"sum_tidb_cpu":0,"sum_tikv_cpu":0,"sum_result_rows":0,"max_result_rows":0,"min_result_rows":0,"prepared":false,"first_seen":"0001-01-01T00:00:00Z","last_seen":"0001-01-01T00:00:00Z","plan_in_cache":false,"plan_cache_hits":0,"plan_in_binding":false,"exec_retry_count":0,"exec_retry_time":0,"resource_group_name":"","sum_rru":0,"sum_wru":0,"sum_ru_wait_duration":0,"max_rru":0,"max_wru":0,"max_ru_wait_duration":0,"plan_cache_unqualified_count":0,"plan_cache_unqualified_last_reason":"","storage_kv":false,"storage_mpp":false}}"#,
            '\u{FFFD}'
        );
        let mut raw_sample = b"select '\xEF\xBF\xBD".to_vec();
        raw_sample.extend_from_slice(&[0xE4, 0xB8]);
        raw_sample.extend_from_slice(b"(len:18)");
        let rec_invalid_utf8 = StmtRecord {
            begin: 1_700_000_000,
            end: 1_700_001_800,
            stmt_type: "Select".to_owned(),
            sample_sql: raw_sample,
            auth_users: BTreeMap::from([("root".to_owned(), EmptyStruct {})]),
            ..Default::default()
        };
        assert_eq!(
            rec_invalid_utf8.marshal_go_json().unwrap(),
            go_invalid_utf8.as_bytes()
        );

        let go_ru = r#"{"begin":1700001800,"end":1700003600,"schema_name":"sbtest","digest":"ru_digest","plan_digest":"","stmt_type":"Select","normalized_sql":"","table_names":"","is_internal":false,"sample_sql":"","charset":"","collation":"","prev_sql":"","sample_plan":"","sample_binary_plan":"","plan_hint":"","index_names":["idx_a","idx_b"],"exec_count":3,"sum_errors":0,"sum_warnings":0,"sum_latency":0,"max_latency":0,"min_latency":0,"sum_parse_latency":0,"max_parse_latency":0,"sum_compile_latency":0,"max_compile_latency":0,"sum_num_cop_tasks":0,"max_cop_process_time":0,"max_cop_process_address":"","max_cop_wait_time":0,"max_cop_wait_address":"","sum_process_time":0,"max_process_time":0,"sum_wait_time":0,"max_wait_time":0,"sum_backoff_time":0,"max_backoff_time":0,"sum_total_keys":0,"max_total_keys":0,"sum_processed_keys":0,"max_processed_keys":0,"sum_rocksdb_delete_skipped_count":0,"max_rocksdb_delete_skipped_count":0,"sum_rocksdb_key_skipped_count":0,"max_rocksdb_key_skipped_count":0,"sum_rocksdb_block_cache_hit_count":0,"max_rocksdb_block_cache_hit_count":0,"sum_rocksdb_block_read_count":0,"max_rocksdb_block_read_count":0,"sum_rocksdb_block_read_byte":0,"max_rocksdb_block_read_byte":0,"commit_count":0,"sum_get_commit_ts_time":0,"max_get_commit_ts_time":0,"sum_prewrite_time":0,"max_prewrite_time":0,"sum_commit_time":0,"max_commit_time":0,"sum_local_latch_time":0,"max_local_latch_time":0,"sum_commit_backoff_time":0,"max_commit_backoff_time":0,"sum_resolve_lock_time":0,"max_resolve_lock_time":0,"sum_write_keys":0,"max_write_keys":0,"sum_write_size":0,"max_write_size":0,"sum_prewrite_region_num":0,"max_prewrite_region_num":0,"sum_txn_retry":0,"max_txn_retry":0,"sum_backoff_times":0,"backoff_types":{},"auth_users":{"root":{}},"sum_mem":0,"max_mem":0,"sum_disk":0,"max_disk":0,"sum_affected_rows":0,"sum_kv_total":0,"sum_pd_total":0,"sum_backoff_total":0,"sum_write_sql_resp_total":0,"sum_tidb_cpu":0,"sum_tikv_cpu":0,"sum_result_rows":0,"max_result_rows":0,"min_result_rows":0,"prepared":false,"first_seen":"0001-01-01T00:00:00Z","last_seen":"0001-01-01T00:00:00Z","plan_in_cache":false,"plan_cache_hits":0,"plan_in_binding":false,"exec_retry_count":0,"exec_retry_time":0,"keyspace_name":"ks1","keyspace_id":42,"resource_group_name":"default","sum_rru":1e-7,"sum_wru":1e+21,"sum_ru_wait_duration":1500,"max_rru":0.000001,"max_wru":12.345,"max_ru_wait_duration":900,"plan_cache_unqualified_count":2,"plan_cache_unqualified_last_reason":"a \u003c b \u0026 c \u003e d","storage_kv":true,"storage_mpp":true}"#;
        let rec_ru = StmtRecord {
            begin: 1_700_001_800,
            end: 1_700_003_600,
            schema_name: "sbtest".to_owned(),
            digest: "ru_digest".to_owned(),
            stmt_type: "Select".to_owned(),
            index_names: vec!["idx_a".to_owned(), "idx_b".to_owned()],
            exec_count: 3,
            auth_users: BTreeMap::from([("root".to_owned(), EmptyStruct {})]),
            keyspace_name: "ks1".to_owned(),
            keyspace_id: 42,
            resource_group_name: "default".to_owned(),
            ru_summary: StmtRuSummary {
                sum_rru: 1e-7,
                sum_wru: 1e21,
                sum_ru_wait_duration: 1500,
                max_rru: 1e-6,
                max_wru: 12.345,
                max_ru_wait_duration: 900,
            },
            plan_cache_unqualified_count: 2,
            plan_cache_unqualified_last_reason: "a < b & c > d".to_owned(),
            storage_kv: true,
            storage_mpp: true,
            ..Default::default()
        };
        assert_eq!(rec_ru.marshal_go_json().unwrap(), go_ru.as_bytes());

        let go_prepared = r#"{"begin":1700003600,"end":1700005400,"schema_name":"db1","digest":"prep_digest","plan_digest":"prep_plan_digest","stmt_type":"Select","normalized_sql":"select ? + ?","table_names":"","is_internal":false,"sample_sql":"select 1 + 2 [arguments: (1, 2)]","charset":"","collation":"","prev_sql":"begin /* a \u003c b \u003e c \u0026 d */","sample_plan":"Point_Get_1\t1.00\troot\ttable:t, handle:1","sample_binary_plan":"Cg1Qb2ludF9HZXRfMQ==","plan_hint":"use_index(@`sel_1` `db1`.`t` `idx_k`)","index_names":["idx_k"],"exec_count":10,"sum_errors":0,"sum_warnings":0,"sum_latency":0,"max_latency":0,"min_latency":0,"sum_parse_latency":0,"max_parse_latency":0,"sum_compile_latency":0,"max_compile_latency":0,"sum_num_cop_tasks":0,"max_cop_process_time":0,"max_cop_process_address":"","max_cop_wait_time":0,"max_cop_wait_address":"","sum_process_time":0,"max_process_time":0,"sum_wait_time":0,"max_wait_time":0,"sum_backoff_time":0,"max_backoff_time":0,"sum_total_keys":0,"max_total_keys":0,"sum_processed_keys":0,"max_processed_keys":0,"sum_rocksdb_delete_skipped_count":0,"max_rocksdb_delete_skipped_count":0,"sum_rocksdb_key_skipped_count":0,"max_rocksdb_key_skipped_count":0,"sum_rocksdb_block_cache_hit_count":0,"max_rocksdb_block_cache_hit_count":0,"sum_rocksdb_block_read_count":0,"max_rocksdb_block_read_count":0,"sum_rocksdb_block_read_byte":0,"max_rocksdb_block_read_byte":0,"commit_count":0,"sum_get_commit_ts_time":0,"max_get_commit_ts_time":0,"sum_prewrite_time":0,"max_prewrite_time":0,"sum_commit_time":0,"max_commit_time":0,"sum_local_latch_time":0,"max_local_latch_time":0,"sum_commit_backoff_time":0,"max_commit_backoff_time":0,"sum_resolve_lock_time":0,"max_resolve_lock_time":0,"sum_write_keys":0,"max_write_keys":0,"sum_write_size":0,"max_write_size":0,"sum_prewrite_region_num":0,"max_prewrite_region_num":0,"sum_txn_retry":0,"max_txn_retry":0,"sum_backoff_times":0,"backoff_types":{},"auth_users":{"root":{}},"sum_mem":0,"max_mem":0,"sum_disk":0,"max_disk":0,"sum_affected_rows":0,"sum_kv_total":0,"sum_pd_total":0,"sum_backoff_total":0,"sum_write_sql_resp_total":0,"sum_tidb_cpu":0,"sum_tikv_cpu":0,"sum_result_rows":0,"max_result_rows":0,"min_result_rows":0,"prepared":true,"first_seen":"2026-12-21T15:31:00Z","last_seen":"2026-12-21T15:30:45.123456789+09:00","plan_in_cache":true,"plan_cache_hits":9,"plan_in_binding":true,"exec_retry_count":3,"exec_retry_time":7777,"resource_group_name":"","sum_rru":0,"sum_wru":0,"sum_ru_wait_duration":0,"max_rru":0,"max_wru":0,"max_ru_wait_duration":0,"plan_cache_unqualified_count":0,"plan_cache_unqualified_last_reason":"","storage_kv":false,"storage_mpp":false}"#;
        let rec_prepared = StmtRecord {
            begin: 1_700_003_600,
            end: 1_700_005_400,
            schema_name: "db1".to_owned(),
            digest: "prep_digest".to_owned(),
            plan_digest: "prep_plan_digest".to_owned(),
            stmt_type: "Select".to_owned(),
            normalized_sql: "select ? + ?".to_owned(),
            sample_sql: b"select 1 + 2 [arguments: (1, 2)]".to_vec(),
            prev_sql: "begin /* a < b > c & d */".to_owned(),
            sample_plan: "Point_Get_1\t1.00\troot\ttable:t, handle:1".to_owned(),
            sample_binary_plan: "Cg1Qb2ludF9HZXRfMQ==".to_owned(),
            plan_hint: "use_index(@`sel_1` `db1`.`t` `idx_k`)".to_owned(),
            index_names: vec!["idx_k".to_owned()],
            exec_count: 10,
            prepared: true,
            plan_in_cache: true,
            plan_cache_hits: 9,
            plan_in_binding: true,
            exec_retry_count: 3,
            exec_retry_time: 7777,
            auth_users: BTreeMap::from([("root".to_owned(), EmptyStruct {})]),
            first_seen: t2,
            last_seen: t1,
            ..Default::default()
        };
        assert_eq!(
            rec_prepared.marshal_go_json().unwrap(),
            go_prepared.as_bytes()
        );

        // Parse -> re-marshal round-trip is also byte-identical for all valid-UTF-8 Go lines.
        for go_line in [go_empty, go_html, go_ru, go_prepared] {
            let parsed: StmtRecord = serde_json::from_str(go_line).unwrap();
            assert_eq!(parsed.marshal_go_json().unwrap(), go_line.as_bytes());
        }

        // NaN and Inf floats must fail just like Go `encoding/json.UnsupportedValueError`.
        let mut bad_float = StmtRecord::default();
        bad_float.ru_summary.sum_rru = f64::NAN;
        assert!(bad_float.marshal_go_json().is_err());
        bad_float.ru_summary.sum_rru = f64::INFINITY;
        assert!(bad_float.marshal_go_json().is_err());
    }

    #[test]
    fn stmt_record_deserializes_go_null_maps_slices_times_and_unknown_fields() {
        let go_line = r#"{"begin":10,"end":20,"digest":"d1","index_names":null,"backoff_types":null,"auth_users":null,"first_seen":null,"last_seen":"2019-01-01T10:10:10.00000001Z","sum_rru":1.2,"sum_ru_wait_duration":2000000,"future_unknown_field":123}"#;
        let rec: StmtRecord = serde_json::from_str(go_line).unwrap();
        assert_eq!(rec.begin, 10);
        assert_eq!(rec.end, 20);
        assert_eq!(rec.digest, "d1");
        assert!(rec.index_names.is_empty());
        assert!(rec.backoff_types.is_empty());
        assert!(rec.auth_users.is_empty());
        assert!(rec.first_seen.equal(&gotime::Time::zero()));
        assert!(
            rec.last_seen
                .equal(&gotime::date(2019, 1, 1, 10, 10, 10, 10, &gotime::utc()))
        );
        assert_eq!(rec.ru_summary.sum_rru, 1.2);
        assert_eq!(rec.ru_summary.sum_ru_wait_duration, 2_000_000);
    }

    #[test]
    fn format_sql_handles_zero_limit_and_multibyte_utf8_like_go() {
        let _guard = OPTS_LOCK.lock();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                super::super::TEST_MAX_SQL_LENGTH_OVERRIDE.set(None);
            }
        }
        let _reset = Reset;

        super::super::TEST_MAX_SQL_LENGTH_OVERRIDE.set(Some(0));
        assert_eq!(format_sql(b"select 1"), b"(len:8)");

        // Match Go v8.5.8: raw partial UTF-8 byte kept in memory
        // (`STATEMENTS_SUMMARY.QUERY_SAMPLE_TEXT`), emitted as 6-char `\ufffd` escape on JSON
        // marshal (matching Go `encoding/json.appendString`), and decoded back as U+FFFD (`EF BF BD`).
        let sql = "select a, '日本語テキスト' from t where id = 1";
        let sql_bytes = sql.as_bytes();
        super::super::TEST_MAX_SQL_LENGTH_OVERRIDE.set(Some(21));
        let truncated = format_sql(sql_bytes);
        // "select a, '" = 11 bytes, "日本語" = 9 bytes -> byte 20 is first byte (0xE3) of "テ".
        let mut expected_mem = Vec::new();
        expected_mem.extend_from_slice(&sql_bytes[..21]);
        expected_mem.extend_from_slice(format!("(len:{})", sql_bytes.len()).as_bytes());
        assert_eq!(truncated, expected_mem);
        assert_eq!(truncated[20], 0xE3);

        let rec = StmtRecord {
            sample_sql: truncated,
            ..Default::default()
        };
        let json_bytes = rec.marshal_go_json().unwrap();
        let json_str = std::str::from_utf8(&json_bytes).unwrap();
        assert!(
            json_str.contains(&format!(
                r#""sample_sql":"select a, '日本語\ufffd(len:{})""#,
                sql_bytes.len()
            )),
            "expected Go 6-char \\ufffd escape in JSON wire bytes, got: {json_str}"
        );
        let decoded: StmtRecord = serde_json::from_slice(&json_bytes).unwrap();
        let expected_hist = format!("select a, '日本語\u{FFFD}(len:{})", sql_bytes.len());
        assert_eq!(decoded.sample_sql, expected_hist.as_bytes());
    }
}
