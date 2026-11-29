//! go-file: pkg/server/metrics/metrics.go
//!
//! Server command-name formatting and startup metrics pre-registration wired into `tidb-metrics`.

use std::sync::Once;

use tidb_base::mysql;

static INIT_ONCE: Once = Once::new();

/// Ensures server metrics variables are initialized once (Go `pkg/server/metrics` `init`).
// go: init L1
pub fn init() {
    INIT_ONCE.call_once(init_metrics_vars);
}

/// Converts a MySQL wire command byte to its Prometheus `type` label string.
// go: CmdToString L1
pub fn cmd_to_string(cmd: u8) -> &'static str {
    match cmd {
        mysql::ComSleep => "Sleep",
        mysql::ComQuit => "Quit",
        mysql::ComInitDB => "InitDB",
        mysql::ComQuery => "Query",
        mysql::ComPing => "Ping",
        mysql::ComFieldList => "FieldList",
        mysql::ComStmtPrepare => "StmtPrepare",
        mysql::ComStmtExecute => "StmtExecute",
        mysql::ComStmtFetch => "StmtFetch",
        mysql::ComStmtClose => "StmtClose",
        mysql::ComStmtSendLongData => "StmtSendLongData",
        mysql::ComStmtReset => "StmtReset",
        mysql::ComSetOption => "SetOption",
        _ => tidb_metrics::command_label(cmd),
    }
}

/// Pre-registers server command counters, disconnection counters, idle duration histograms,
/// and packet I/O counters in `tidb-metrics`.
// go: InitMetricsVars L1
pub fn init_metrics_vars() {
    tidb_metrics::init_server_metrics_vars();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cmd_to_string_matches_go() {
        init();
        assert_eq!(cmd_to_string(mysql::ComSleep), "Sleep");
        assert_eq!(cmd_to_string(mysql::ComQuit), "Quit");
        assert_eq!(cmd_to_string(mysql::ComInitDB), "InitDB");
        assert_eq!(cmd_to_string(mysql::ComQuery), "Query");
        assert_eq!(cmd_to_string(mysql::ComPing), "Ping");
        assert_eq!(cmd_to_string(mysql::ComFieldList), "FieldList");
        assert_eq!(cmd_to_string(mysql::ComStmtPrepare), "StmtPrepare");
        assert_eq!(cmd_to_string(mysql::ComStmtExecute), "StmtExecute");
        assert_eq!(cmd_to_string(mysql::ComStmtFetch), "StmtFetch");
        assert_eq!(cmd_to_string(mysql::ComStmtClose), "StmtClose");
        assert_eq!(
            cmd_to_string(mysql::ComStmtSendLongData),
            "StmtSendLongData"
        );
        assert_eq!(cmd_to_string(mysql::ComStmtReset), "StmtReset");
        assert_eq!(cmd_to_string(mysql::ComSetOption), "SetOption");
        assert_eq!(cmd_to_string(mysql::ComResetConnection), "31");
        assert_eq!(cmd_to_string(mysql::ComChangeUser), "17");
    }
}
