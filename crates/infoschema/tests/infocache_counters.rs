//! The counters of the InfoCache, to the exact number. They belong to the process and other tests
//! read caches at the same time, so this test has a process of its own: keep it the only one here.

use std::sync::Arc;

use tidb_infoschema::infoschema_v2::new_info_schema_v2;
use tidb_infoschema::metrics_vars::metrics_vars;
use tidb_infoschema::{new_cache, new_data};

#[test]
fn infocache_counters_match_go_get_and_hit_semantics() {
    let m = metrics_vars();
    let snap = || {
        (
            m.get_latest_counter.get(),
            m.hit_latest_counter.get(),
            m.get_version_counter.get(),
            m.hit_version_counter.get(),
            m.get_ts_counter.get(),
            m.hit_ts_counter.get(),
        )
    };

    let ic = new_cache(None, 4);

    // Empty cache: get increments, hit does not.
    let b = snap();
    assert!(ic.get_latest().is_none());
    assert!(ic.get_by_version(1).is_none());
    assert!(ic.get_by_snapshot_ts(100).is_none());
    let a = snap();
    assert_eq!(
        (
            a.0 - b.0,
            a.1 - b.1,
            a.2 - b.2,
            a.3 - b.3,
            a.4 - b.4,
            a.5 - b.5
        ),
        (1, 0, 1, 0, 1, 0)
    );

    // Populated cache: hit increments both get and hit; missing version/ts increments get only.
    let empty = Arc::new(new_info_schema_v2(None, None, new_data()));
    assert_eq!(empty.schema_meta_version(), 0);
    assert!(ic.insert(empty, 100));
    let b = snap();
    assert!(ic.get_latest().is_some());
    assert!(ic.get_by_version(0).is_some());
    assert!(ic.get_by_version(99).is_none());
    assert!(ic.get_by_snapshot_ts(150).is_some());
    assert!(ic.get_by_snapshot_ts(50).is_none());
    let a = snap();
    assert_eq!(
        (
            a.0 - b.0,
            a.1 - b.1,
            a.2 - b.2,
            a.3 - b.3,
            a.4 - b.4,
            a.5 - b.5
        ),
        (1, 1, 2, 1, 2, 1)
    );

    // Prometheus scrape flushes striped latest counters and exports all 6 labeled series.
    let text = tidb_metrics::gather_text();
    for (action, typ) in [
        ("get", "latest"),
        ("hit", "latest"),
        ("get", "version"),
        ("hit", "version"),
        ("get", "ts"),
        ("hit", "ts"),
    ] {
        let needle = format!(r#"tidb_domain_infocache_counters{{action="{action}",type="{typ}"}}"#);
        assert!(
            text.contains(&needle),
            "missing `{needle}` in Prometheus scrape"
        );
    }
}
