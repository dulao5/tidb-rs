//! `tidb_tikvclient_replica_selector_failure_counter` in the `/metrics` text: as in client-go
//! (`metrics.TiKVReplicaSelectorFailureCounter`, a vector whose children are created only by
//! `WithLabelValues(reason).Inc()` at a failure), the family has no series, and Go's text
//! encoder leaves it out, until a replica selector fails.
//!
//! Dedicated test binary: nothing else in it may count a replica selector failure first.

const FAMILY: &str = "tidb_tikvclient_replica_selector_failure_counter";

#[test]
fn replica_selector_failure_family_appears_only_after_a_failure() {
    // What the server registers at start (the fork's client families).
    tikv_client::metrics::register();
    let before = tidb_metrics::gather_text();
    assert!(
        !before.contains(FAMILY),
        "exposed before any failure:\n{}",
        before
            .lines()
            .filter(|l| l.contains(FAMILY))
            .collect::<Vec<_>>()
            .join("\n")
    );

    tikv_client::metrics::replica_selector_failure("exhausted");
    let after = tidb_metrics::gather_text();
    for want in [
        format!("# TYPE {FAMILY} counter"),
        format!(r#"{FAMILY}{{type="exhausted"}} 1"#),
    ] {
        assert!(after.contains(&want), "missing {want}\n{after}");
    }
    // Only the failure's own child, not `invalid` / `stale_store` at 0.
    assert!(!after.contains(&format!(r#"{FAMILY}{{type="invalid"}}"#)));
    assert!(!after.contains(&format!(r#"{FAMILY}{{type="stale_store"}}"#)));
}
