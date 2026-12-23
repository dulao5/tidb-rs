use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use tidb_base::dbterror::exeerrors;
use tidb_base::gostd::time::{self as gotime, utc};
use tidb_execdetails::clientgo::RUDetails;
use tidb_infoschema::InfoCache;
use tidb_kv::copr::{RunawayAction, RunawayCopRequestMut};
use tidb_kv::kv::Storage;
use tidb_model::{ResourceGroupInfo, ResourceGroupRunawaySettings, ResourceGroupSettings};
use tidb_parser::model::{CIStr, RunawayActionType, RunawayWatchType};
use tokio_util::sync::CancellationToken;

use super::manager::{checkpoint_gauge_value, new_runaway_manager};
use super::record::{MANUAL_SOURCE, QuarantineRecord, null_time};
use super::syncer::{
    RUNAWAY_WATCH_DONE_TABLE_NAME, RUNAWAY_WATCH_TABLE_NAME, ScannedWatchRow,
    WATCH_SYNC_BATCH_LIMIT, WATCH_SYNC_OVERLAP,
};
use crate::domain::tests::mock_test_domain;
use crate::meta_policy::MetaReadPolicy;

fn utc_sec(sec: i64) -> gotime::Time {
    gotime::unix(sec, 0).in_loc(&utc())
}

async fn make_manager_with_groups(
    groups: Vec<ResourceGroupInfo>,
) -> (Arc<super::Manager>, Arc<InfoCache>) {
    let dom = mock_test_domain();
    let store: Arc<dyn Storage> = dom.store();
    let ic = Arc::new(tidb_infoschema::new_cache(None, 8));
    let mut b = tidb_infoschema::new_builder(None, None, Arc::clone(&ic.data));
    b.init_with_db_infos(vec![], vec![], groups, 1)
        .await
        .unwrap();
    let is_owned = b.build(1).await;
    ic.insert(Arc::new(is_owned), 0);
    let rm = new_runaway_manager(
        None,
        "127.0.0.1:4000".to_owned(),
        store,
        Arc::clone(&ic),
        MetaReadPolicy::default(),
        CancellationToken::new(),
    );
    (rm, ic)
}

fn make_rg(
    id: i64,
    name: &str,
    runaway: Option<ResourceGroupRunawaySettings>,
) -> ResourceGroupInfo {
    ResourceGroupInfo {
        id,
        name: CIStr::new(name),
        resource_group_settings: Some(Box::new(ResourceGroupSettings {
            ru_rate: 1000,
            priority: 8,
            runaway: runaway.map(Box::new),
            ..Default::default()
        })),
        state: tidb_model::StatePublic,
    }
}

#[allow(clippy::too_many_arguments)]
fn make_record(
    id: i64,
    rg: &str,
    start_sec: i64,
    end_sec: Option<i64>,
    watch: i32,
    watch_text: &str,
    source: &str,
    action: RunawayAction,
    switch_group: &str,
) -> QuarantineRecord {
    QuarantineRecord {
        id,
        resource_group_name: rg.to_owned(),
        start_time: utc_sec(start_sec),
        end_time: end_sec.map_or_else(null_time, utc_sec),
        watch,
        watch_text: watch_text.to_owned(),
        source: source.to_owned(),
        exceed_cause: "exec_elapsed_time".to_owned(),
        action,
        switch_group_name: switch_group.to_owned(),
    }
}

#[test]
fn record_formatting_and_r97_tuple_key() {
    let r1 = make_record(
        1,
        "a/b",
        1_700_000_000,
        None,
        2,
        "c",
        "manual",
        RunawayAction::SwitchGroup,
        "rg2",
    );
    let r2 = make_record(
        2,
        "a",
        1_700_000_000,
        Some(1_700_000_600),
        1,
        "b/c",
        "127.0.0.1:4000",
        RunawayAction::CoolDown,
        "ignored",
    );
    // R97: structured (resource_group_name, watch_text) tuple never collides on '/'.
    assert_ne!(r1.get_record_key(), r2.get_record_key());
    assert_eq!(r1.get_switch_group_name(), "rg2");
    assert_eq!(r2.get_switch_group_name(), "");
    assert_eq!(r1.get_action_string(), "SwitchGroup(rg2)");
    assert_eq!(r2.get_action_string(), "CoolDown");
    assert_eq!(r1.to_watch_row().end_time, "UNLIMITED");
    assert_eq!(r1.to_watch_row().watch, "Similar");
    assert_eq!(r2.to_watch_row().watch, "Exact");
    assert_eq!(checkpoint_gauge_value(&null_time()), 0.0);
    assert_eq!(
        checkpoint_gauge_value(&utc_sec(1_700_000_000)),
        1_700_000_000_000.0
    );
}

#[tokio::test]
async fn manager_watch_list_dedup_override_expiry_and_active_counter() {
    let (rm, _) = make_manager_with_groups(vec![]).await;
    let now = utc_sec(1_700_000_100);

    // Expired watch is dropped without incrementing activeGroup.
    rm.add_watch_at(
        make_record(
            1,
            "rg1",
            1_700_000_000,
            Some(1_700_000_050),
            1,
            "select 1",
            "n1",
            RunawayAction::Kill,
            "",
        ),
        &now,
    );
    assert_eq!(rm.get_active_watch_count("rg1"), 0);
    assert!(rm.get_watch_list().is_empty());

    // Local auto-watched ID=0 entry added.
    rm.add_watch_at(
        make_record(
            0,
            "rg1",
            1_700_000_090,
            Some(1_700_000_500),
            1,
            "select 1",
            "127.0.0.1:4000",
            RunawayAction::DryRun,
            "",
        ),
        &now,
    );
    assert_eq!(rm.get_active_watch_count("rg1"), 1);

    // Synced ID!=0 replaces local ID=0 without double-counting activeGroup.
    rm.add_watch_at(
        make_record(
            10,
            "rg1",
            1_700_000_095,
            Some(1_700_000_500),
            1,
            "select 1",
            "n2",
            RunawayAction::CoolDown,
            "",
        ),
        &now,
    );
    assert_eq!(rm.get_active_watch_count("rg1"), 1);
    let key = ("rg1".to_owned(), "select 1".to_owned());
    let item = rm.get_watch_from_watch_list(&key).unwrap();
    assert_eq!(item.id, 10);
    assert_eq!(item.action, RunawayAction::CoolDown);

    // Non-manual duplicate with ID!=0 does NOT overwrite existing ID!=0.
    rm.add_watch_at(
        make_record(
            11,
            "rg1",
            1_700_000_096,
            Some(1_700_000_600),
            1,
            "select 1",
            "n3",
            RunawayAction::Kill,
            "",
        ),
        &now,
    );
    assert_eq!(rm.get_watch_from_watch_list(&key).unwrap().id, 10);

    // ManualSource DOES override existing ID!=0.
    rm.add_watch_at(
        make_record(
            12,
            "rg1",
            1_700_000_097,
            None, // UNLIMITED
            1,
            "select 1",
            MANUAL_SOURCE,
            RunawayAction::Kill,
            "",
        ),
        &now,
    );
    assert_eq!(rm.get_active_watch_count("rg1"), 1);
    let item = rm.get_watch_from_watch_list(&key).unwrap();
    assert_eq!(item.id, 12);
    assert_eq!(item.action, RunawayAction::Kill);

    // remove_watch with mismatched ID leaves the watch intact.
    rm.remove_watch(&make_record(
        10,
        "rg1",
        1_700_000_095,
        None,
        1,
        "select 1",
        "n2",
        RunawayAction::CoolDown,
        "",
    ));
    assert_eq!(rm.get_active_watch_count("rg1"), 1);

    // remove_watch with matching ID removes it and decrements activeGroup to 0.
    rm.remove_watch(&item);
    assert_eq!(rm.get_active_watch_count("rg1"), 0);
    assert!(!rm.examine_watch_list("rg1", "select 1").0);
}

#[tokio::test]
async fn syncer_all_five_incremental_window_and_first_sync_rules() {
    let (rm, _) = make_manager_with_groups(vec![]).await;
    let clock = Arc::new(AtomicI64::new(1_700_000_100));
    let clock_for_fn = Arc::clone(&clock);
    let now_fn = Arc::new(move || utc_sec(clock_for_fn.load(Ordering::SeqCst)));

    // First sync: empty watch table + historical watch_done row BEFORE first sync.
    // Rule: empty batch keeps watch check_point unchanged (NullTime), while first sync
    // initializes deletion_watch_reader.check_point = upper_bound - 3s so old watch_done rows
    // are skipped!
    let watch_rows = Arc::new(parking_lot::Mutex::new(Vec::<ScannedWatchRow>::new()));
    let done_rows = Arc::new(parking_lot::Mutex::new(vec![ScannedWatchRow {
        key_time: utc_sec(1_700_000_010),
        record: make_record(
            99,
            "rg1",
            1_700_000_000,
            None,
            1,
            "old_done",
            MANUAL_SOURCE,
            RunawayAction::Kill,
            "",
        ),
    }]));

    let w_ref = Arc::clone(&watch_rows);
    let d_ref = Arc::clone(&done_rows);
    let scan_hook = Arc::new(move |table: &str, _cp: &gotime::Time, _ub: &gotime::Time| {
        if table == RUNAWAY_WATCH_TABLE_NAME {
            Ok(w_ref.lock().clone())
        } else if table == RUNAWAY_WATCH_DONE_TABLE_NAME {
            Ok(d_ref.lock().clone())
        } else {
            Ok(Vec::new())
        }
    });
    rm.set_test_sync_hooks(Some(now_fn), Some(scan_hook)).await;

    rm.update_new_and_done_watch().await.unwrap();
    let (watch_cp, done_cp) = rm.syncer_checkpoints().await;
    assert_eq!(
        watch_cp,
        null_time(),
        "empty batch leaves check_point unchanged"
    );
    assert_eq!(
        done_cp,
        utc_sec(1_700_000_100 - WATCH_SYNC_OVERLAP.as_secs() as i64),
        "first sync sets deletion check_point to upper_bound - 3s"
    );

    // Second sync: partial non-empty batch with boundary rows.
    // Row at key_time == upper_bound is excluded (half-open `[CheckPoint, UpperBound)`).
    clock.store(1_700_000_200, Ordering::SeqCst);
    *watch_rows.lock() = vec![
        ScannedWatchRow {
            key_time: utc_sec(1_700_000_150),
            record: make_record(
                1,
                "rg1",
                1_700_000_150,
                None,
                1,
                "in_window",
                MANUAL_SOURCE,
                RunawayAction::Kill,
                "",
            ),
        },
        ScannedWatchRow {
            key_time: utc_sec(1_700_000_200),
            record: make_record(
                2,
                "rg1",
                1_700_000_200,
                None,
                1,
                "at_upper_bound",
                MANUAL_SOURCE,
                RunawayAction::Kill,
                "",
            ),
        },
    ];
    rm.update_new_and_done_watch().await.unwrap();
    assert!(rm.examine_watch_list("rg1", "in_window").0);
    assert!(!rm.examine_watch_list("rg1", "at_upper_bound").0);
    let (watch_cp, _) = rm.syncer_checkpoints().await;
    assert_eq!(
        watch_cp,
        utc_sec(1_700_000_200 - WATCH_SYNC_OVERLAP.as_secs() as i64),
        "partial batch advances check_point to upper_bound - 3s"
    );

    // Third sync: full batch (2048 rows) with strictly increasing timestamps -> advances to last_scan_key_time.
    clock.store(1_700_000_500, Ordering::SeqCst);
    {
        let mut w = watch_rows.lock();
        w.clear();
        for i in 0..(WATCH_SYNC_BATCH_LIMIT + 10) {
            let ts = 1_700_000_200 + (i as i64 / 100);
            w.push(ScannedWatchRow {
                key_time: utc_sec(ts),
                record: make_record(
                    100 + i as i64,
                    "rg_full",
                    ts,
                    None,
                    1,
                    &format!("q_{i}"),
                    "n1",
                    RunawayAction::DryRun,
                    "",
                ),
            });
        }
    }
    rm.update_new_and_done_watch().await.unwrap();
    let (watch_cp, _) = rm.syncer_checkpoints().await;
    assert_eq!(
        watch_cp,
        utc_sec(1_700_000_200 + ((WATCH_SYNC_BATCH_LIMIT - 1) as i64 / 100)),
        "full batch advances check_point to last_scan_key_time when > check_point"
    );

    // Fourth sync: full batch (2048 rows) ALL sharing exact check_point timestamp -> advances to upper_bound - 3s!
    let stuck_ts = watch_cp.unix();
    clock.store(1_700_000_600, Ordering::SeqCst);
    {
        let mut w = watch_rows.lock();
        w.clear();
        for i in 0..WATCH_SYNC_BATCH_LIMIT {
            w.push(ScannedWatchRow {
                key_time: utc_sec(stuck_ts),
                record: make_record(
                    5000 + i as i64,
                    "rg_same_ts",
                    stuck_ts,
                    None,
                    1,
                    &format!("same_{i}"),
                    "n1",
                    RunawayAction::DryRun,
                    "",
                ),
            });
        }
    }
    rm.update_new_and_done_watch().await.unwrap();
    let (watch_cp, _) = rm.syncer_checkpoints().await;
    assert_eq!(
        watch_cp,
        utc_sec(1_700_000_600 - WATCH_SYNC_OVERLAP.as_secs() as i64),
        "full batch with all timestamps == check_point must fall back to upper_bound - 3s"
    );

    // Fifth sync: watch_done removes ID=1 ("in_window").
    clock.store(1_700_000_610, Ordering::SeqCst);
    watch_rows.lock().clear();
    *done_rows.lock() = vec![ScannedWatchRow {
        key_time: utc_sec(1_700_000_605),
        record: make_record(
            1,
            "rg1",
            1_700_000_150,
            None,
            1,
            "in_window",
            MANUAL_SOURCE,
            RunawayAction::Kill,
            "",
        ),
    }];
    rm.update_new_and_done_watch().await.unwrap();
    assert!(!rm.examine_watch_list("rg1", "in_window").0);
}

#[tokio::test]
async fn checker_hot_path_before_executor_cop_request_thresholds_and_kill_action() {
    let rg_kill = make_rg(
        1,
        "rg_kill",
        Some(ResourceGroupRunawaySettings {
            exec_elapsed_time_ms: 50,
            processed_keys: 100,
            request_unit: 10,
            action: RunawayActionType(3), // Kill
            switch_group_name: String::new(),
            watch_type: RunawayWatchType(1), // Exact
            watch_duration_ms: 60_000,
        }),
    );
    let rg_cooldown = make_rg(
        2,
        "rg_cool",
        Some(ResourceGroupRunawaySettings {
            exec_elapsed_time_ms: 50,
            processed_keys: 0,
            request_unit: 0,
            action: RunawayActionType(2), // CoolDown
            switch_group_name: String::new(),
            watch_type: RunawayWatchType(0),
            watch_duration_ms: 0,
        }),
    );
    let rg_switch = make_rg(
        3,
        "rg_switch",
        Some(ResourceGroupRunawaySettings {
            exec_elapsed_time_ms: 50,
            processed_keys: 0,
            request_unit: 0,
            action: RunawayActionType(4), // SwitchGroup
            switch_group_name: "rg_target".to_owned(),
            watch_type: RunawayWatchType(0),
            watch_duration_ms: 0,
        }),
    );
    let rg_target = make_rg(4, "rg_target", None);
    let rg_plain = make_rg(5, "rg_plain", None);
    let (rm, _) =
        make_manager_with_groups(vec![rg_kill, rg_cooldown, rg_switch, rg_target, rg_plain]).await;

    // 1. Hot-path short-circuit: no runaway settings AND activeGroup == 0 -> None.
    assert!(
        rm.derive_checker("rg_plain", "select 1", "d1", "p1", gotime::now())
            .await
            .is_none()
    );

    // 2. Manual Kill watch -> BeforeExecutor returns ErrResourceGroupQueryRunawayQuarantine (8254).
    rm.add_watch(make_record(
        1,
        "rg_plain",
        gotime::now().unix() - 10,
        None,
        1,
        "select blocked",
        MANUAL_SOURCE,
        RunawayAction::Kill,
        "",
    ));
    let c = rm
        .derive_checker("rg_plain", "select blocked", "d2", "p2", gotime::now())
        .await
        .expect("active watch derives checker");
    let err = c.before_executor().unwrap_err();
    assert!(
        exeerrors::ErrResourceGroupQueryRunawayQuarantine.equal(&err),
        "expected 8254 quarantine error, got {err}"
    );

    // 3. Manual SwitchGroup watch -> BeforeExecutor returns target group name.
    rm.add_watch(make_record(
        2,
        "rg_plain",
        gotime::now().unix() - 10,
        None,
        2,
        "digest_sw",
        MANUAL_SOURCE,
        RunawayAction::SwitchGroup,
        "rg_target",
    ));
    let c_sw = rm
        .derive_checker("rg_plain", "select sw", "digest_sw", "p3", gotime::now())
        .await
        .unwrap();
    assert_eq!(c_sw.before_executor().unwrap(), "rg_target");

    // 4. Manual CoolDown watch -> BeforeExecutor succeeds and BeforeCopRequest overrides priority to 1.
    rm.add_watch(make_record(
        3,
        "rg_plain",
        gotime::now().unix() - 10,
        None,
        3,
        "plan_cd",
        MANUAL_SOURCE,
        RunawayAction::CoolDown,
        "",
    ));
    let c_cd = rm
        .derive_checker("rg_plain", "select cd", "d_cd", "plan_cd", gotime::now())
        .await
        .unwrap();
    assert_eq!(c_cd.before_executor().unwrap(), "");
    assert_eq!(c_cd.check_action(), RunawayAction::CoolDown);
    let mut max_ms = 60_000u64;
    let mut pri = 0u64;
    let mut rg_name = "rg_plain".to_owned();
    c_cd.before_cop_request(&mut RunawayCopRequestMut {
        max_execution_duration_ms: &mut max_ms,
        override_priority: &mut pri,
        resource_group_name: &mut rg_name,
    })
    .unwrap();
    assert_eq!(pri, 1);

    // 5. Rule thresholds: CheckThresholds on RU + ProcessedKeys (with ResetTotalProcessedKeys).
    let future_start = gotime::now().add(60_000_000_000); // deadline far in future
    let c_ru = rm
        .derive_checker(
            "rg_kill",
            "select ru_heavy",
            "d_ru",
            "p_ru",
            future_start.clone(),
        )
        .await
        .unwrap();
    assert_eq!(c_ru.before_executor().unwrap(), "");
    // ProcessedKeys below 100 passes, ResetTotalProcessedKeys resets accumulator.
    c_ru.check_thresholds(None, 60, None).unwrap();
    c_ru.reset_total_processed_keys();
    c_ru.check_thresholds(None, 60, None).unwrap();
    // Second 60 pushes total to 120 >= 100 -> 8253 Kill + local auto-watch (ID=0 under D1-A)!
    let err = c_ru.check_thresholds(None, 60, None).unwrap_err();
    assert!(
        exeerrors::ErrResourceGroupQueryRunawayInterrupted.equal(&err),
        "expected 8253 runaway interrupted, got {err}"
    );
    let auto_watch = rm
        .get_watch_from_watch_list(&("rg_kill".to_owned(), "select ru_heavy".to_owned()))
        .expect("auto-watch inserted locally under D1-A");
    assert!(
        auto_watch.id >= super::LOCAL_WATCH_ID_BASE,
        "expected unique node-local ID >= LOCAL_WATCH_ID_BASE, got {}",
        auto_watch.id
    );
    assert_eq!(auto_watch.action, RunawayAction::Kill);

    // RU threshold triggers 8253.
    let c_ru2 = rm
        .derive_checker(
            "rg_kill",
            "select ru_heavy_2",
            "d_ru2",
            "p_ru2",
            future_start,
        )
        .await
        .unwrap();
    let ru_snap = RUDetails::new_with(12.5, 0.0, 0);
    let err = c_ru2.check_thresholds(Some(&ru_snap), 0, None).unwrap_err();
    assert!(exeerrors::ErrResourceGroupQueryRunawayInterrupted.equal(&err));

    // 6. ElapsedTime deadline tightening in BeforeCopRequest + CheckRuleKillAction.
    let past_start = gotime::now().add(-5_000_000_000); // 5s ago -> past 50ms deadline
    let c_to = rm
        .derive_checker("rg_kill", "select slow", "d_to", "p_to", past_start.clone())
        .await
        .unwrap();
    let (cause, should_kill) = c_to.check_rule_kill_action();
    assert!(should_kill);
    assert!(cause.contains("ElapsedTime"), "got cause: {cause}");

    // CoolDown rule sets override_priority = 1 when deadline exceeded.
    let c_cool_rule = rm
        .derive_checker(
            "rg_cool",
            "select slow_cd",
            "d_scd",
            "p_scd",
            past_start.clone(),
        )
        .await
        .unwrap();
    let mut max_ms = 60_000u64;
    let mut pri = 0u64;
    let mut rg_name = "rg_cool".to_owned();
    c_cool_rule
        .before_cop_request(&mut RunawayCopRequestMut {
            max_execution_duration_ms: &mut max_ms,
            override_priority: &mut pri,
            resource_group_name: &mut rg_name,
        })
        .unwrap();
    assert_eq!(pri, 1);

    // SwitchGroup rule updates req.resource_group_name when deadline exceeded.
    let c_sw_rule = rm
        .derive_checker("rg_switch", "select slow_sw", "d_ssw", "p_ssw", past_start)
        .await
        .unwrap();
    let mut max_ms = 60_000u64;
    let mut pri = 0u64;
    let mut rg_name = "rg_switch".to_owned();
    c_sw_rule
        .before_cop_request(&mut RunawayCopRequestMut {
            max_execution_duration_ms: &mut max_ms,
            override_priority: &mut pri,
            resource_group_name: &mut rg_name,
        })
        .unwrap();
    assert_eq!(rg_name, "rg_target");
}

#[tokio::test]
async fn option_1b_local_auto_watch_unique_ids_and_remove_local_watch() {
    let rg_kill = make_rg(
        1,
        "rg_1b",
        Some(ResourceGroupRunawaySettings {
            exec_elapsed_time_ms: 50,
            processed_keys: 10,
            request_unit: 0,
            action: RunawayActionType(3), // Kill
            switch_group_name: String::new(),
            watch_type: RunawayWatchType(1), // Exact
            watch_duration_ms: 0,            // UNLIMITED
        }),
    );
    let (rm, _) = make_manager_with_groups(vec![rg_kill]).await;
    let future_start = gotime::now().add(60_000_000_000);

    let c1 = rm
        .derive_checker("rg_1b", "select q1", "d1", "p1", future_start.clone())
        .await
        .unwrap();
    assert!(c1.check_thresholds(None, 20, None).is_err());

    let c2 = rm
        .derive_checker("rg_1b", "select q2", "d2", "p2", future_start)
        .await
        .unwrap();
    assert!(c2.check_thresholds(None, 20, None).is_err());

    let w1 = rm
        .get_watch_from_watch_list(&("rg_1b".to_owned(), "select q1".to_owned()))
        .unwrap();
    let w2 = rm
        .get_watch_from_watch_list(&("rg_1b".to_owned(), "select q2".to_owned()))
        .unwrap();
    assert!(w1.id >= super::LOCAL_WATCH_ID_BASE);
    assert!(
        w2.id > w1.id,
        "local IDs must be unique: {} vs {}",
        w1.id,
        w2.id
    );
    assert_eq!(rm.get_active_watch_count("rg_1b"), 2);

    // Non-local cluster ID (< LOCAL_WATCH_ID_BASE) is rejected on read-only tidb-rs.
    let cluster_err = rm.remove_local_watch(42).unwrap_err();
    assert!(
        cluster_err.to_string().contains("Go TiDB"),
        "expected read-only cluster watch error, got: {cluster_err}"
    );

    // Removing local ID w1 deletes only w1 and decrements activeGroup.
    rm.remove_local_watch(w1.id).unwrap();
    assert_eq!(rm.get_active_watch_count("rg_1b"), 1);
    assert!(!rm.examine_watch_list("rg_1b", "select q1").0);
    assert!(rm.examine_watch_list("rg_1b", "select q2").0);

    // Removing the same local ID a second time returns Go's exact error message.
    let missing_err = rm.remove_local_watch(w1.id).unwrap_err();
    assert!(
        missing_err
            .to_string()
            .contains("no runaway watch with the specific ID"),
        "got: {missing_err}"
    );

    // Synced cluster row replaces remaining local auto-watch w2 without double-counting.
    rm.add_watch(make_record(
        99,
        "rg_1b",
        gotime::now().unix() - 5,
        None,
        1,
        "select q2",
        "n_go",
        RunawayAction::Kill,
        "",
    ));
    assert_eq!(rm.get_active_watch_count("rg_1b"), 1);
    assert_eq!(
        rm.get_watch_from_watch_list(&("rg_1b".to_owned(), "select q2".to_owned()))
            .unwrap()
            .id,
        99
    );
}

#[tokio::test]
async fn fetch_runaway_watches_returns_cached_list_on_sync_error() {
    let dom = mock_test_domain();
    let store: Arc<dyn Storage> = dom.store();
    let ic = Arc::new(tidb_infoschema::new_cache(None, 8));
    let rm = new_runaway_manager(
        None,
        "127.0.0.1:4000".to_owned(),
        store,
        ic,
        MetaReadPolicy::default(),
        CancellationToken::new(),
    );
    rm.add_watch(make_record(
        7,
        "rg_cached",
        gotime::now().unix() - 5,
        None,
        1,
        "select cached",
        MANUAL_SOURCE,
        RunawayAction::Kill,
        "",
    ));
    let failing_hook = Arc::new(|_table: &str, _cp: &gotime::Time, _ub: &gotime::Time| {
        Err(tidb_base::errors::new("injected transient KV error"))
    });
    rm.set_test_sync_hooks(None, Some(failing_hook)).await;
    dom.set_runaway_manager(Some(rm));

    let rows = dom
        .fetch_runaway_watches()
        .await
        .expect("M2: sync failure must log warning and still return cached watches");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, 7);
    assert_eq!(rows[0].resource_group_name, "rg_cached");
}

#[tokio::test]
async fn runaway_metrics_and_warn_rate_limiter_work() {
    let rg_m = make_rg(
        1,
        "rg_metrics_test",
        Some(ResourceGroupRunawaySettings {
            exec_elapsed_time_ms: 50,
            processed_keys: 5,
            request_unit: 0,
            action: RunawayActionType(1), // DryRun
            switch_group_name: String::new(),
            watch_type: RunawayWatchType(0),
            watch_duration_ms: 0,
        }),
    );
    let (rm, _) = make_manager_with_groups(vec![rg_m]).await;

    // 1. S1 rate limiter: 100 rapid hits within 60s emit once; next hit after 60s reports repeats=100.
    let t0 = std::time::Instant::now();
    assert_eq!(
        rm.should_log_runaway_match("rg_metrics_test", "sqld", "pland", "identify", t0),
        Some(1)
    );
    for _ in 0..99 {
        assert_eq!(
            rm.should_log_runaway_match(
                "rg_metrics_test",
                "sqld",
                "pland",
                "identify",
                t0 + std::time::Duration::from_secs(10),
            ),
            None
        );
    }
    assert_eq!(
        rm.should_log_runaway_match(
            "rg_metrics_test",
            "sqld",
            "pland",
            "identify",
            t0 + std::time::Duration::from_secs(61),
        ),
        Some(100)
    );

    // 2. M3 metrics: DeriveChecker + markRunaway + UpdateNewAndDoneWatch populate Prometheus series.
    let c = rm
        .derive_checker(
            "rg_metrics_test",
            "select m",
            "sqld_m",
            "pland_m",
            gotime::now().add(60_000_000_000),
        )
        .await
        .unwrap();
    c.check_thresholds(None, 10, None).unwrap();

    let hook = Arc::new(|_table: &str, _cp: &gotime::Time, _ub: &gotime::Time| Ok(Vec::new()));
    rm.set_test_sync_hooks(None, Some(hook)).await;
    rm.update_new_and_done_watch().await.unwrap();
    rm.update_new_and_done_watch().await.unwrap();

    let text = tidb_metrics::gather_text();
    assert!(
        text.contains(r#"tidb_server_query_runaway_check{action="",resource_group="rg_metrics_test",type="hit"}"#),
        "missing hit metric in:\n{text}"
    );
    assert!(
        text.contains(r#"tidb_server_query_runaway_check{action="dryrun",resource_group="rg_metrics_test",type="identify"}"#),
        "missing identify metric in:\n{text}"
    );
    assert!(text.contains(r#"tidb_server_runaway_syncer_total{result="ok",type="sync"}"#));
    assert!(text.contains(r#"tidb_server_runaway_syncer_checkpoint{type="watch"}"#));
    assert!(text.contains(r#"tidb_server_runaway_syncer_duration_seconds_count{type="sync"}"#));
    assert!(text.contains(r#"tidb_server_runaway_syncer_interval_seconds_count{type="sync"}"#));
}

#[test]
fn time_index_range_orders_half_open_bounds() {
    use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
    use tidb_parser::types::FieldType;

    let mut ft = FieldType::default();
    ft.set_type(tidb_base::mysql::TypeDatetime);
    ft.set_decimal(6);
    let col = ColumnInfo {
        id: 3,
        name: CIStr::new("start_time"),
        offset: 0,
        field_type: ft,
        state: StatePublic,
        ..Default::default()
    };
    let idx = IndexInfo {
        id: 3,
        name: CIStr::new("idx_start_time"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("start_time"),
            offset: 0,
            length: -1,
            use_changing_type: false,
        }]),
        state: StatePublic,
        ..Default::default()
    };
    let tbl = TableInfo {
        id: 100,
        name: CIStr::new("tidb_runaway_watch"),
        columns: Some(vec![Arc::new(col.clone())]),
        indices: Some(vec![Arc::new(idx.clone())]),
        state: StatePublic,
        ..Default::default()
    };
    let loc = utc();
    let (s0, e0) = super::syncer::build_time_index_range(
        &tbl,
        &idx,
        &col,
        &null_time(),
        &utc_sec(1_700_000_100),
        &loc,
    )
    .unwrap();
    assert!(s0.0 < e0.0);
    let (s1, e1) = super::syncer::build_time_index_range(
        &tbl,
        &idx,
        &col,
        &utc_sec(1_700_000_050),
        &utc_sec(1_700_000_100),
        &loc,
    )
    .unwrap();
    assert!(s0.0 < s1.0 && s1.0 < e1.0 && e1.0 == e0.0);
}
