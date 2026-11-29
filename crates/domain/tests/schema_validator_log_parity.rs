//! Whole-line log parity test for `SchemaValidator`:
//! 1. Verifies `"the schema version is much older than the latest version"` formats `deltas`
//!    as `[{},{}]` matching Go v8.5.8 `zap.Reflect("deltas", newerDeltas)` (since Go's
//!    `deltaSchemaInfo` has only unexported fields).
//! 2. Verifies `set_emit_logs(false)` suppresses all validator log output while preserving
//!    state transitions.
//!
//! Standalone test binary because `tidb_log::init_logger_with_sinks` installs the global logger.

use std::time::Duration;

use tidb_base::config::LogConfig;
use tidb_domain::{CheckResult, RelatedSchemaChange, new_schema_validator};
use tidb_log::sink::MemorySink;
use tidb_model::ActionAddColumn;

fn ts(ms: u64) -> u64 {
    (ms << 18) | 1
}

fn normalize_line(l: &str) -> String {
    if let Some((head, tail)) = l.split_once("[schema_validator.rs:")
        && let Some((digits, rest)) = tail.split_once(']')
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
    {
        format!("{head}[schema_validator.rs:<LINE>]{rest}")
    } else {
        l.to_owned()
    }
}

#[test]
fn cache_miss_deltas_format_and_emit_logs_suppression() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "info".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    let log_sink = std::sync::Arc::clone(&sink);
    tidb_log::init_logger_with_sinks(&cfg, "", log_sink, None).unwrap();

    let v = new_schema_validator(Duration::from_secs(45), None);
    let c1 = RelatedSchemaChange {
        phy_tbl_ids: vec![100],
        action_types: vec![ActionAddColumn.0 as u64],
    };
    let c2 = RelatedSchemaChange {
        phy_tbl_ids: vec![200],
        action_types: vec![ActionAddColumn.0 as u64],
    };
    v.update(ts(1_000), 0, 10, Some(&c1));
    v.update(ts(2_000), 10, 11, Some(&c2));

    // Schema version 9 is older than both deltas [10, 11] -> cache miss.
    assert_eq!(
        v.check(ts(2_000), 9, Some(&[999]), true).1,
        CheckResult::Fail
    );

    let out = String::from_utf8(sink.take()).unwrap();
    let lines: Vec<String> = out.lines().map(normalize_line).collect();
    assert_eq!(
        lines,
        vec![concat!(
            "[INFO] [schema_validator.rs:<LINE>]",
            " [\"the schema version is much older than the latest version\"]",
            " [currVer=9] [latestSchemaVer=11] [deltas=\"[{},{}]\"]",
        )]
    );

    // With `set_emit_logs(false)`, all validator logs are suppressed while state transitions work.
    v.set_emit_logs(false);
    v.stop();
    assert!(!v.is_started());
    assert_eq!(
        v.check(ts(2_000), 11, Some(&[100]), true).1,
        CheckResult::Unknown
    );
    v.update(ts(3_000), 11, 12, Some(&c1));
    v.restart_at(11);
    assert!(v.is_started());
    assert_eq!(
        v.check(ts(3_000), 10, Some(&[100]), true).1,
        CheckResult::Fail
    );
    v.update(ts(4_000), 11, 12, Some(&c1));
    assert_eq!(v.check(ts(4_000), 11, None, true).1, CheckResult::Fail);
    assert_eq!(
        v.check(ts(4_000), 10, Some(&[100]), true).1,
        CheckResult::Fail
    );
    let silent = String::from_utf8(sink.take()).unwrap();
    assert!(
        silent.is_empty(),
        "expected no logs when emit_logs=false, got:\n{silent}"
    );
}
