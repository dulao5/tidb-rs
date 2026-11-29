//! go-file: pkg/server/stat.go
//!
//! Server-level `SHOW [GLOBAL | SESSION] STATUS` variables (`Ssl_server_not_before`,
//! `Ssl_server_not_after`, `Uptime`).

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use tidb_base::{Error, errors};
use tidb_sessionctx::variable::ScopeFlag;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessionctx::variable::statusvar::{DefaultStatusVarScopeFlag, Statistics, StatusValue};

use crate::server::Server;

pub const SERVER_NOT_AFTER: &str = "Ssl_server_not_after";
pub const SERVER_NOT_BEFORE: &str = "Ssl_server_not_before";
pub const UP_TIME: &str = "Uptime";

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// Formats a UTC unix timestamp using Go's `"Jan _2 15:04:05 2006 MST"` layout.
// glue: Go time.Time.Format("Jan _2 15:04:05 2006 MST") for X.509 certificate validity
fn format_x509_validity_utc(unix_secs: i64) -> String {
    let Ok(dt) = time::OffsetDateTime::from_unix_timestamp(unix_secs) else {
        return String::new();
    };
    let month_idx = (dt.month() as usize).saturating_sub(1).min(11);
    format!(
        "{} {:>2} {:02}:{:02}:{:02} {:04} UTC",
        MONTHS[month_idx],
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        dt.year()
    )
}

impl Statistics for Server {
    /// Returns `DefaultStatusVarScopeFlag` (`ScopeGlobal | ScopeSession`) for all server status
    /// variables (`Ssl_server_not_before`, `Ssl_server_not_after`, `Uptime`), matching Go
    /// `pkg/server/stat.go:41-43`.
    // go: Server.GetScope L1
    fn get_scope(&self, _status: &str) -> ScopeFlag {
        DefaultStatusVarScopeFlag
    }

    /// Returns the server status variables (`Ssl_server_not_after`, `Ssl_server_not_before`,
    /// `Uptime`), matching Go `pkg/server/stat.go:46-76`.
    // go: Server.Stats L1
    fn stats(&self, _vars: Option<&SessionVars>) -> Result<HashMap<String, StatusValue>, Error> {
        let mut m = HashMap::with_capacity(3);
        m.insert(SERVER_NOT_AFTER.to_owned(), StatusValue::Str(String::new()));
        m.insert(
            SERVER_NOT_BEFORE.to_owned(),
            StatusValue::Str(String::new()),
        );
        m.insert(UP_TIME.to_owned(), StatusValue::Int(0));

        if let Some(tls_cfg) = self.get_tls_config()
            && let Some(leaf_der) = tls_cfg.certs_der.first()
        {
            match x509_parser::parse_x509_certificate(leaf_der) {
                Err(e) => {
                    let err = errors::new(e.to_string());
                    tidb_base::log_error!(
                        "Failed to parse TLS certficates to get server status",
                        "error" => &err,
                    );
                }
                Ok((_, pc)) => {
                    m.insert(
                        SERVER_NOT_AFTER.to_owned(),
                        StatusValue::Str(format_x509_validity_utc(
                            pc.validity().not_after.timestamp(),
                        )),
                    );
                    m.insert(
                        SERVER_NOT_BEFORE.to_owned(),
                        StatusValue::Str(format_x509_validity_utc(
                            pc.validity().not_before.timestamp(),
                        )),
                    );
                }
            }
        }

        match self.start_timestamp() {
            Err(err) => {
                tidb_base::log_error!(
                    "Failed to get ServerInfo for uptime status",
                    "error" => &err,
                );
            }
            Ok(start_ts) => {
                let now_secs = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                m.insert(
                    UP_TIME.to_owned(),
                    StatusValue::Int(now_secs.saturating_sub(start_ts)),
                );
            }
        }

        Ok(m)
    }
}
