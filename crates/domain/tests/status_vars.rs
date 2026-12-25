//! Tests for domain-registered `SHOW [GLOBAL|SESSION] STATUS` providers (`#1327`):
//! - `ddl` (`server_id`, `ddl_schema_version`)
//! - `gc` (`tidb_gc_leader_uuid`, `tidb_gc_leader_desc`, `tidb_gc_leader_lease`,
//!   `tidb_gc_last_run_time`, `tidb_gc_safe_point`)
//! - lifecycle registration / unregistration on `Domain::close()` and `Drop`.

#[allow(dead_code)]
mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use tidb_domain::{
    InfoSyncer, STATUS_VAR_DDL_SCHEMA_VERSION, STATUS_VAR_SERVER_ID,
    STATUS_VAR_TIDB_GC_LAST_RUN_TIME, STATUS_VAR_TIDB_GC_LEADER_DESC,
    STATUS_VAR_TIDB_GC_LEADER_LEASE, STATUS_VAR_TIDB_GC_LEADER_UUID, STATUS_VAR_TIDB_GC_SAFE_POINT,
    ServerInfo, new_domain_with_lease,
};
use tidb_sessionctx::variable::statusvar::{
    DefaultStatusVarScopeFlag, StatusValue, get_status_vars,
};

#[tokio::test]
async fn domain_registers_ddl_and_gc_statusvars_and_unregisters_on_close_and_drop() {
    let store = Arc::new(common::MvccStore::default());
    let domain = Arc::new(new_domain_with_lease(
        Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
        Duration::from_secs(45),
    ));

    // 1. Before InfoSyncer / InfoSchema / mysql.tidb are populated:
    //    - `server_id` is empty string, `ddl_schema_version` is 0 (both DefaultStatusVarScopeFlag)
    //    - all 5 `tidb_gc_*` variables are present with empty strings (matching Go
    //      `GCWorker.Stats` / `loadValueFromSysTable` returning `("", nil)` on absent rows).
    let initial = get_status_vars(None).unwrap();
    let sid = initial
        .get(STATUS_VAR_SERVER_ID)
        .expect("server_id must be registered");
    assert_eq!(sid.scope, DefaultStatusVarScopeFlag);
    assert_eq!(sid.value, StatusValue::Str(String::new()));
    let ver = initial
        .get(STATUS_VAR_DDL_SCHEMA_VERSION)
        .expect("ddl_schema_version must be registered");
    assert_eq!(ver.scope, DefaultStatusVarScopeFlag);
    assert_eq!(ver.value, StatusValue::Int(0));
    for gc_var in [
        STATUS_VAR_TIDB_GC_LEADER_UUID,
        STATUS_VAR_TIDB_GC_LEADER_DESC,
        STATUS_VAR_TIDB_GC_LEADER_LEASE,
        STATUS_VAR_TIDB_GC_LAST_RUN_TIME,
        STATUS_VAR_TIDB_GC_SAFE_POINT,
    ] {
        let sv = initial
            .get(gc_var)
            .unwrap_or_else(|| panic!("absent mysql.tidb key must still emit {gc_var}"));
        assert_eq!(sv.scope, DefaultStatusVarScopeFlag);
        assert_eq!(sv.value, StatusValue::Str(String::new()));
    }

    // 2. Attach InfoSyncer (ddl_id), InfoSchema (schema_meta_version = 42), and partial mysql.tidb.
    let mut local_info = ServerInfo::new("127.0.0.1".into(), 4000, 10080);
    local_info.ddl_id = "test-ddl-uuid-1327".to_owned();
    let syncer = InfoSyncer::new_unregistered(local_info, None, None, None);
    domain.set_info_syncer(syncer);

    let mut is_builder =
        tidb_infoschema::new_builder(None, None, tidb_infoschema::infoschema_v2::new_data());
    is_builder
        .init_with_db_infos(vec![], vec![], vec![], 42)
        .await
        .unwrap();
    let is = Arc::new(is_builder.build(u64::MAX).await);
    domain.info_cache().insert(is, 0);

    let tidb_tbl = Arc::new(RwLock::new(HashMap::from([
        (
            "tikv_gc_leader_uuid".to_owned(),
            "gc-leader-uuid-1".to_owned(),
        ),
        (
            "tikv_gc_leader_desc".to_owned(),
            "host:127.0.0.1, pid:1234".to_owned(),
        ),
        (
            "tikv_gc_safe_point".to_owned(),
            "20261224-21:00:00.000 +0000".to_owned(),
        ),
    ])));
    domain.set_tidb_table(Arc::clone(&tidb_tbl));

    let m = tidb_infoschema::metrics_vars::metrics_vars();
    let before_get_latest = m.get_latest_counter.get();
    let before_hit_latest = m.hit_latest_counter.get();
    let partial = get_status_vars(None).unwrap();
    assert_eq!(
        m.get_latest_counter.get(),
        before_get_latest,
        "ddl_schema_version must use get_latest_uncounted() and not bump get_latest_counter"
    );
    assert_eq!(
        m.hit_latest_counter.get(),
        before_hit_latest,
        "ddl_schema_version must use get_latest_uncounted() and not bump hit_latest_counter"
    );
    assert_eq!(
        partial.get(STATUS_VAR_SERVER_ID).map(|v| &v.value),
        Some(&StatusValue::Str("test-ddl-uuid-1327".to_owned()))
    );
    assert_eq!(
        partial.get(STATUS_VAR_DDL_SCHEMA_VERSION).map(|v| &v.value),
        Some(&StatusValue::Int(42))
    );
    assert_eq!(
        partial
            .get(STATUS_VAR_TIDB_GC_LEADER_UUID)
            .map(|v| &v.value),
        Some(&StatusValue::Str("gc-leader-uuid-1".to_owned()))
    );
    assert_eq!(
        partial
            .get(STATUS_VAR_TIDB_GC_LEADER_DESC)
            .map(|v| &v.value),
        Some(&StatusValue::Str("host:127.0.0.1, pid:1234".to_owned()))
    );
    assert_eq!(
        partial.get(STATUS_VAR_TIDB_GC_SAFE_POINT).map(|v| &v.value),
        Some(&StatusValue::Str("20261224-21:00:00.000 +0000".to_owned()))
    );
    assert_eq!(
        partial
            .get(STATUS_VAR_TIDB_GC_LEADER_LEASE)
            .map(|v| &v.value),
        Some(&StatusValue::Str(String::new())),
        "missing tikv_gc_leader_lease must report empty string"
    );
    assert_eq!(
        partial
            .get(STATUS_VAR_TIDB_GC_LAST_RUN_TIME)
            .map(|v| &v.value),
        Some(&StatusValue::Str(String::new())),
        "missing tikv_gc_last_run_time must report empty string"
    );

    // 3. Populate remaining 2 mysql.tidb keys live (simulating SysVarSync refresh).
    {
        let mut guard = tidb_tbl.write();
        guard.insert(
            "tikv_gc_leader_lease".to_owned(),
            "20261224-21:02:00.000 +0000".to_owned(),
        );
        guard.insert(
            "tikv_gc_last_run_time".to_owned(),
            "20261224-20:55:00.000 +0000".to_owned(),
        );
    }
    let full = get_status_vars(None).unwrap();
    for (var, want) in [
        (
            STATUS_VAR_TIDB_GC_LEADER_LEASE,
            "20261224-21:02:00.000 +0000",
        ),
        (
            STATUS_VAR_TIDB_GC_LAST_RUN_TIME,
            "20261224-20:55:00.000 +0000",
        ),
    ] {
        let sv = full.get(var).unwrap_or_else(|| panic!("expected {var}"));
        assert_eq!(sv.scope, DefaultStatusVarScopeFlag);
        assert_eq!(sv.value, StatusValue::Str(want.to_owned()));
    }

    // 4. Domain::close() unregisters DDL and GC providers cleanly.
    domain.close().await;
    let after_close = get_status_vars(None).unwrap();
    assert!(!after_close.contains_key(STATUS_VAR_SERVER_ID));
    assert!(!after_close.contains_key(STATUS_VAR_DDL_SCHEMA_VERSION));
    assert!(!after_close.contains_key(STATUS_VAR_TIDB_GC_LEADER_UUID));

    // 5. Dropping Domain without explicit close() also unregisters providers cleanly.
    {
        let dom2 = new_domain_with_lease(
            Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
            Duration::from_secs(45),
        );
        let present = get_status_vars(None).unwrap();
        assert!(present.contains_key(STATUS_VAR_SERVER_ID));
        assert!(present.contains_key(STATUS_VAR_DDL_SCHEMA_VERSION));
        drop(dom2);
    }
    let after_drop = get_status_vars(None).unwrap();
    assert!(!after_drop.contains_key(STATUS_VAR_SERVER_ID));
    assert!(!after_drop.contains_key(STATUS_VAR_DDL_SCHEMA_VERSION));
}
