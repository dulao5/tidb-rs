//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! `GET /settings` and `POST /settings` (`pkg/server/handler/tikvhandler/tikv_handler.go:411-580`,
//! block `D03.2`).

use std::sync::atomic::Ordering;
use std::time::Duration;

use tidb_base::config;
use tidb_executor::deadlock_history::GlobalDeadlockHistory;
use tidb_sessionctx::txninfo::RECORDER as TXN_SUMMARY_RECORDER;
use tidb_sessionctx::variable::tidb_vars::{DDLSlowOprThreshold, ProcessGeneralLog};

use super::fence::read_only_fence_response;
use super::sanitize_config_for_http;
use super::util::{
    HttpRequest, HttpResponse, form_get, parse_form_params, parse_go_bool, write_data_compact_json,
    write_error,
};

/// Cluster-wide write parameters that write `mysql.global_variables` in Go and are fenced on
/// read-only `tidb-rs` nodes (`specs/D03.2-http-status/spec.md` §5.1, Decision B).
const FENCED_CLUSTER_WRITE_SETTINGS: &[&str] = &[
    "tidb_enable_async_commit",
    "tidb_enable_1pc",
    "tidb_enable_mutation_checker",
];

/// Handler for `/settings` (`pkg/server/handler/tikvhandler/tikv_handler.go:411-580`).
#[derive(Clone, Default)]
pub struct SettingsHandler;

/// Go `NewSettingsHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go`).
// go: NewSettingsHandler L1
pub fn new_settings_handler() -> SettingsHandler {
    SettingsHandler
}

impl SettingsHandler {
    /// Go `SettingsHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:411-580`).
    ///
    /// - Non-`POST` (e.g., `GET`): returns sanitized `Config` formatted with `WriteData` (1-space
    ///   indent, Go struct field order, private-key paths cleared identically to `GET /config`).
    /// - `POST`: parses URL query + form body, **atomically pre-scans** the 3 cluster-write
    ///   parameters (`tidb_enable_async_commit`, `tidb_enable_1pc`,
    ///   `tidb_enable_mutation_checker`) and rejects with the read-only fence before mutating
    ///   anything; then applies the 8 node-local parameters sequentially in Go's exact order
    ///   (retaining earlier mutations if a later parameter fails validation, matching Go), and
    ///   returns `200 OK` with an empty body.
    // go: SettingsHandler.ServeHTTP L2 (redacts private key paths on GET; fences 3 cluster-write params on POST)
    pub fn serve_http(&self, req: &HttpRequest<'_>) -> HttpResponse {
        if req.method != "POST" {
            let cfg = config::get_global_config();
            let sanitized = sanitize_config_for_http(&cfg);
            return match config::marshal_json(&sanitized) {
                Ok(compact) => write_data_compact_json(&compact),
                Err(err) => write_error(&err.to_string()),
            };
        }

        let params = match parse_form_params(req.query, req.content_type, req.body) {
            Ok(p) => p,
            Err(err) => return write_error(&err),
        };

        // Atomic pre-scan for fenced cluster-write parameters: reject before any local mutation.
        for &fenced_key in FENCED_CLUSTER_WRITE_SETTINGS {
            if !form_get(&params, fenced_key).is_empty() {
                return read_only_fence_response();
            }
        }

        // 1. log_level (`tikv_handler.go:418-426`)
        let level_str = form_get(&params, "log_level");
        if !level_str.is_empty() {
            if let Err(err) = tidb_log::set_level(level_str) {
                return write_error(&err.to_string());
            }
            let level_owned = level_str.to_owned();
            config::update_global_config(|c| c.log.level = level_owned);
        }

        // 2. tidb_general_log (`tikv_handler.go:427-437`)
        let general_log = form_get(&params, "tidb_general_log");
        if !general_log.is_empty() {
            match general_log {
                "0" => ProcessGeneralLog.store(false, Ordering::SeqCst),
                "1" => ProcessGeneralLog.store(true, Ordering::SeqCst),
                _ => return write_error("illegal argument"),
            }
        }

        // 3. ddl_slow_threshold (`tikv_handler.go:482-491`)
        let ddl_slow = form_get(&params, "ddl_slow_threshold");
        if !ddl_slow.is_empty() {
            let threshold = match parse_go_atoi(ddl_slow) {
                Ok(v) => v,
                Err(err) => return write_error(&err),
            };
            if threshold > 0 {
                DDLSlowOprThreshold.store(threshold as u32, Ordering::SeqCst);
            }
        }

        // 4. check_mb4_value_in_utf8 (`tikv_handler.go:492-502`)
        let check_mb4 = form_get(&params, "check_mb4_value_in_utf8");
        if !check_mb4.is_empty() {
            match check_mb4 {
                "0" => config::get_global_config()
                    .instance
                    .check_mb4_value_in_utf8
                    .store(false),
                "1" => config::get_global_config()
                    .instance
                    .check_mb4_value_in_utf8
                    .store(true),
                _ => return write_error("illegal argument"),
            }
        }

        // 5. deadlock_history_capacity (`tikv_handler.go:503-516`)
        let dl_cap = form_get(&params, "deadlock_history_capacity");
        if !dl_cap.is_empty() {
            let Ok(capacity) = dl_cap.parse::<i64>() else {
                return write_error("illegal argument");
            };
            if !(0..=10_000).contains(&capacity) {
                return write_error(
                    "deadlock_history_capacity out of range, should be in 0 to 10000",
                );
            }
            let cap_usize = capacity as usize;
            config::update_global_config(|c| {
                c.pessimistic_txn.deadlock_history_capacity = cap_usize;
            });
            GlobalDeadlockHistory.resize(cap_usize);
        }

        // 6. deadlock_history_collect_retryable (`tikv_handler.go:517-526`)
        let dl_retryable = form_get(&params, "deadlock_history_collect_retryable");
        if !dl_retryable.is_empty() {
            let collect_retryable = match parse_go_bool(dl_retryable) {
                Ok(v) => v,
                Err(err) => return write_error(err),
            };
            config::update_global_config(|c| {
                c.pessimistic_txn.deadlock_history_collect_retryable = collect_retryable;
            });
        }

        // 7. transaction_summary_capacity (`tikv_handler.go:549-562`)
        let trx_cap = form_get(&params, "transaction_summary_capacity");
        if !trx_cap.is_empty() {
            let Ok(capacity) = trx_cap.parse::<i64>() else {
                return write_error("illegal argument");
            };
            if !(0..=5_000).contains(&capacity) {
                return write_error(
                    "transaction_summary_capacity out of range, should be in 0 to 5000",
                );
            }
            let cap_usize = capacity as usize;
            config::update_global_config(|c| {
                c.trx_summary.transaction_summary_capacity = cap_usize;
            });
            TXN_SUMMARY_RECORDER.resize_summaries(cap_usize);
        }

        // 8. transaction_id_digest_min_duration (`tikv_handler.go:563-576`)
        let trx_min_dur = form_get(&params, "transaction_id_digest_min_duration");
        if !trx_min_dur.is_empty() {
            let Ok(duration) = trx_min_dur.parse::<i64>() else {
                return write_error("illegal argument");
            };
            if !(0..=2_147_483_647).contains(&duration) {
                return write_error(
                    "transaction_id_digest_min_duration out of range, should be in 0 to 2147483647",
                );
            }
            let dur_usize = duration as usize;
            config::update_global_config(|c| {
                c.trx_summary.transaction_id_digest_min_duration = dur_usize;
            });
            TXN_SUMMARY_RECORDER.set_min_duration(Duration::from_millis(duration as u64));
        }

        HttpResponse::empty(200)
    }
}

/// Parses a signed integer matching Go `strconv.Atoi` error wording (`strconv.Atoi: parsing ...`).
fn parse_go_atoi(s: &str) -> Result<i64, String> {
    s.parse::<i64>().map_err(|_| {
        // Distinguish syntax vs range error matching Go's strconv.Atoi.
        let trimmed = s.strip_prefix(['+', '-']).unwrap_or(s);
        let all_digits = !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit());
        if all_digits {
            format!("strconv.Atoi: parsing \"{s}\": value out of range")
        } else {
            format!("strconv.Atoi: parsing \"{s}\": invalid syntax")
        }
    })
}
