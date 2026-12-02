//! HTTP status-port helpers in the new stack (`tidb-server`), laying the groundwork for block
//! `D03.2` while keeping `crates/poc/server/src/status.rs` to thin route forwarding only.
//!
//! Currently implements sanitized `GET /config` JSON serialization (matching Go
//! `pkg/server/http_status.go:246-248` and `pkg/config/config.go:608`, consumed by TiProxy's
//! `health_check.go:187-222` to read `security.session-token-signing-cert` and set
//! `SupportRedirection`).

use tidb_base::Error;
use tidb_base::config::{self, Config};

/// Returns a sanitized copy of `cfg` suitable for exposure via `GET /config`.
///
/// Retains non-sensitive configuration fields (including `security.session-token-signing-cert`,
/// which TiProxy reads to determine whether session-token redirection is enabled) while clearing
/// private-key paths (`security.ssl-key`, `security.cluster-ssl-key`, and
/// `security.session-token-signing-key`; `Config.tikv_client` is `TikvTiKVClient` and carries no
/// `security` sub-struct). Intentional divergence from Go `pkg/server/http_status.go:246-248`
/// (which emits those three key-path strings verbatim); documented in `docs/compatibility.md`.
// glue: sanitized config projection for GET /config
pub fn sanitize_config_for_http(cfg: &Config) -> Config {
    let mut sanitized = cfg.clone();
    sanitized.security.ssl_key.clear();
    sanitized.security.cluster_ssl_key.clear();
    sanitized.security.session_token_signing_key.clear();
    sanitized
}

/// Serializes `cfg` as a sanitized Go-compatible JSON object for `GET /config`.
// glue: GET /config JSON body serializer
pub fn config_json(cfg: &Config) -> Result<String, Error> {
    let sanitized = sanitize_config_for_http(cfg);
    config::marshal_json(&sanitized)
}

/// Serializes the current global [`Config`] as a sanitized JSON object for `GET /config`.
// glue: GET /config global handler helper
pub fn global_config_json() -> Result<String, Error> {
    let cfg = config::get_global_config();
    config_json(&cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_json_exposes_signing_cert_and_redacts_private_key_paths() {
        let mut cfg = Config::default();
        cfg.security.session_token_signing_cert = "/etc/tidb/session-cert.pem".to_owned();
        cfg.security.session_token_signing_key = "/etc/tidb/session-key.pem".to_owned();
        cfg.security.ssl_key = "/etc/tidb/server-key.pem".to_owned();
        cfg.security.cluster_ssl_key = "/etc/tidb/cluster-key.pem".to_owned();

        let body = config_json(&cfg).expect("config_json should serialize");
        let parsed: serde_json::Value =
            serde_json::from_str(&body).expect("GET /config output must be valid JSON");

        assert_eq!(
            parsed["security"]["session-token-signing-cert"],
            "/etc/tidb/session-cert.pem"
        );
        assert_eq!(parsed["security"]["session-token-signing-key"], "");
        assert_eq!(parsed["security"]["ssl-key"], "");
        assert_eq!(parsed["security"]["cluster-ssl-key"], "");
        assert!(!body.contains("session-key.pem"));
        assert!(!body.contains("server-key.pem"));
        assert!(!body.contains("cluster-key.pem"));
    }
}
