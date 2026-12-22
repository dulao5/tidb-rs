use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tidb_base::config::{get_global_config, store_global_config};
use tidb_base::gostd::time as gotime;
use tidb_sessionctx::variable::get_sys_var;

use super::logger::{PersistWindow, StmtLogConfig, StmtStorage};
use super::record::test_helpers::{generate_stmt_exec_info_for_test, new_test_stmt_ctx};
use super::*;

struct GlobalConfigGuard {
    _lock: parking_lot::MutexGuard<'static, ()>,
    prev_cfg: Arc<tidb_base::config::Config>,
}

impl GlobalConfigGuard {
    fn persistent(enable: bool) -> Self {
        Self::persistent_with_file(enable, None)
    }

    fn persistent_with_file(enable: bool, filename: Option<&str>) -> Self {
        let lock = crate::stmtsummary::OPTS_LOCK.lock();
        let prev_cfg = Arc::clone(&get_global_config());
        let mut next = (*prev_cfg).clone();
        next.instance.stmt_summary_enable_persistent = enable;
        if let Some(f) = filename {
            next.instance.stmt_summary_filename = f.to_owned();
        }
        store_global_config(Arc::new(next));
        Self {
            _lock: lock,
            prev_cfg,
        }
    }
}

impl Drop for GlobalConfigGuard {
    fn drop(&mut self) {
        close();
        store_global_config(Arc::clone(&self.prev_cfg));
    }
}

#[test]
fn empty_filename_rejected_by_new_stmt_summary() {
    let cfg = StmtLogConfig {
        filename: String::new(),
        file_max_size: 64,
        file_max_days: 3,
        file_max_backups: 0,
    };
    let err = StmtSummary::new(&cfg).err().expect("empty filename error");
    assert_eq!(err.to_string(), "stmtsummary: empty filename");
}

#[test]
fn add_evict_clear_and_rebind_on_evict() {
    let (ss, _storage) = StmtSummary::new_for_test(2);
    assert!(ss.evicted().is_none());

    let sc = new_test_stmt_ctx();
    let mut i1 = generate_stmt_exec_info_for_test("d1", &sc);
    i1.user = "alice".to_owned();
    let mut i2 = generate_stmt_exec_info_for_test("d2", &sc);
    i2.user = "bob".to_owned();
    let mut i3 = generate_stmt_exec_info_for_test("d3", &sc);
    i3.user = "carol".to_owned();

    ss.add(&i1);
    ss.add(&i2);
    assert!(ss.evicted().is_none());

    // Inserting d3 evicts LRU d1 into `evicted`.
    ss.add(&i3);
    let ev = ss.evicted().expect("one evicted statement");
    assert_eq!(ev.len(), 3);
    assert_eq!(ev[2].get_int64(), 1);
    let (_, _, evicted_snap) = ss.snapshot_window();
    assert_eq!(evicted_snap.other.lock().exec_count, 1);

    // Clear resets LRU + evicted AND re-binds on_evict to the fresh bucket without mutating
    // `evicted_snap` taken before clear().
    ss.clear();
    assert!(ss.evicted().is_none());
    assert_eq!(evicted_snap.count(), 1);

    ss.add(&i1);
    ss.add(&i2);
    ss.add(&i3);
    let ev2 = ss
        .evicted()
        .expect("eviction after clear must target new bucket");
    assert_eq!(ev2[2].get_int64(), 1);
    // Older snapshot remains untouched.
    assert_eq!(evicted_snap.count(), 1);
}

#[test]
fn clear_internal_preserves_promoting_lru_order_and_drops_only_internal() {
    let (ss, _storage) = StmtSummary::new_for_test(3);

    // Insert order: d1 (user), d2 (internal), d3 (user).
    // Most-recent-first in LRU: [d3, d2, d1].
    let sc = new_test_stmt_ctx();
    let mut d1 = generate_stmt_exec_info_for_test("d1", &sc);
    d1.is_internal = false;
    let mut d2 = generate_stmt_exec_info_for_test("d2", &sc);
    d2.is_internal = true;
    let mut d3 = generate_stmt_exec_info_for_test("d3", &sc);
    d3.is_internal = false;

    ss.add(&d1);
    ss.add(&d2);
    ss.add(&d3);

    // ClearInternal walks keys() = [d3, d2, d1] and calls promoting lru.get(k) matching Go:
    //   get(d3) -> [d3, d2, d1]
    //   get(d2) -> [d2, d3, d1], then delete(d2) -> [d3, d1]
    //   get(d1) -> [d1, d3] (d1 is now most-recent, d3 is least-recent!)
    ss.set_enable_internal_query(false).unwrap();
    let (_, recs, _) = ss.snapshot_window();
    let digests: Vec<String> = recs.iter().map(|r| r.lock().digest.clone()).collect();
    assert_eq!(digests, vec!["d1", "d3"]);

    // Shrinking capacity to 1 must therefore evict d3 (matching Go's LRU order after ClearInternal).
    ss.set_max_stmt_count(1).unwrap();
    let (_, recs_after, _) = ss.snapshot_window();
    let digests_after: Vec<String> = recs_after.iter().map(|r| r.lock().digest.clone()).collect();
    assert_eq!(digests_after, vec!["d1"]);
}

#[test]
fn options_clamping_and_bindable_stmt_filtering() {
    let (ss, _storage) = StmtSummary::new_for_test(10);

    // Lower bounds clamp to 1.
    ss.set_max_stmt_count(0).unwrap();
    assert_eq!(ss.max_stmt_count(), 1);
    ss.set_max_stmt_count(10).unwrap();
    ss.set_refresh_interval(0).unwrap();
    assert_eq!(ss.refresh_interval(), 1);
    ss.set_max_sql_length(256).unwrap();
    assert_eq!(ss.max_sql_length(), 256);

    struct SampleSqlLazy(&'static str);
    impl crate::stmtsummary::StmtExecLazyInfo for SampleSqlLazy {
        fn get_original_sql(&self) -> Result<String, Error> {
            Ok(self.0.to_owned())
        }
        fn get_encoded_plan(&self) -> (String, String, Option<String>) {
            (String::new(), String::new(), None)
        }
        fn get_binary_plan(&self) -> Result<String, Error> {
            Ok(String::new())
        }
        fn get_plan_digest(&self) -> String {
            String::new()
        }
    }
    let sample_lazy = SampleSqlLazy("select * from t where a = 1");

    let sc_sel = new_test_stmt_ctx();
    // Bindable Select (exec_count = 2 > 1).
    let mut sel = generate_stmt_exec_info_for_test("sel", &sc_sel);
    sel.lazy_info = &sample_lazy;
    sel.user = "root".to_owned();
    sel.normalized_sql = "select * from t where a = ?".to_owned();
    ss.add(&sel);
    ss.add(&sel);

    // Bindable Prepared Select (uses normalized_sql).
    let mut prep = generate_stmt_exec_info_for_test("prep", &sc_sel);
    prep.user = "alice".to_owned();
    prep.prepared = true;
    prep.normalized_sql = "select * from p where id = ?".to_owned();
    ss.add(&prep);
    ss.add(&prep);

    // Non-bindable DDL ("CreateTable") must be excluded even with exec_count > 1.
    let sc_ddl = new_test_stmt_ctx();
    sc_ddl.set_stmt_type("CreateTable".to_owned());
    let mut ddl = generate_stmt_exec_info_for_test("ddl", &sc_ddl);
    ddl.user = "root".to_owned();
    ss.add(&ddl);
    ss.add(&ddl);

    // Below threshold (exec_count = 1 <= 1) must be excluded.
    let sc_low = new_test_stmt_ctx();
    sc_low.set_stmt_type("Update".to_owned());
    let mut low = generate_stmt_exec_info_for_test("low", &sc_low);
    low.user = "root".to_owned();
    ss.add(&low);

    let mut bindable = ss.get_more_than_cnt_bindable_stmt(1);
    bindable.sort_by(|a, b| a.query.cmp(&b.query));
    assert_eq!(bindable.len(), 2);
    assert!(
        bindable
            .iter()
            .any(|b| b.query == "select * from p where id = ?" && b.users.contains("alice"))
    );
    assert!(
        bindable
            .iter()
            .any(|b| b.query == "select * from t where a = 1" && b.users.contains("root"))
    );

    // lookup_digest_texts fills empty slots from current window.
    let mut map = HashMap::new();
    map.insert("sel".to_owned(), String::new());
    map.insert("prep".to_owned(), "already-filled".to_owned());
    map.insert("missing".to_owned(), String::new());
    ss.lookup_digest_texts(&mut map);
    assert_eq!(map["sel"], "select * from t where a = ?");
    assert_eq!(map["prep"], "already-filled");
    assert_eq!(map["missing"], "");
}

#[tokio::test]
async fn rotate_loop_persists_expired_window_and_close_async_flushes_and_syncs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tidb-statements.log");
    let cfg = StmtLogConfig {
        filename: path.to_string_lossy().into_owned(),
        file_max_size: 64,
        file_max_days: 3,
        file_max_backups: 0,
    };

    let ss = StmtSummary::new_on(&tokio::runtime::Handle::current(), &cfg).unwrap();
    ss.set_refresh_interval(1).unwrap();
    ss.set_rotate_check_interval_for_test(Duration::from_millis(20));

    let base = gotime::unix(1_700_000_000, 0);
    let clock = Arc::new(Mutex::new(base.clone()));
    {
        let c = Arc::clone(&clock);
        ss.set_now_fn_for_test(Arc::new(move || c.lock().clone()));
    }
    let sc = new_test_stmt_ctx();
    // Reset current window begin to `base`.
    ss.flush();
    ss.add(&generate_stmt_exec_info_for_test("win1", &sc));

    // Advance clock past refresh_interval (1s) and trigger rotate().
    *clock.lock() = gotime::unix(1_700_000_002, 0);
    ss.rotate_for_test(gotime::unix(1_700_000_002, 0));

    // Add a second record in the new window, then close_async() must drain async persist + flush + sync.
    ss.add(&generate_stmt_exec_info_for_test("win2", &sc));
    ss.close_async().await;

    // Post-close add is a no-op.
    ss.add(&generate_stmt_exec_info_for_test("after-close", &sc));

    let content = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = content.lines().collect();
    assert_eq!(lines.len(), 2, "expected 2 persisted JSON lines: {content}");
    let digests: Vec<String> = lines
        .iter()
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(l).unwrap();
            v["digest"].as_str().unwrap().to_owned()
        })
        .collect();
    assert!(digests.contains(&"win1".to_owned()));
    assert!(digests.contains(&"win2".to_owned()));
    assert!(!digests.contains(&"after-close".to_owned()));
}

#[tokio::test]
async fn persist_panic_is_recovered_and_does_not_hang_close_async() {
    struct PanicOnceStorage {
        calls: AtomicUsize,
        synced: AtomicBool,
    }

    impl StmtStorage for PanicOnceStorage {
        fn persist(&self, _window: &PersistWindow<'_>, _end: gotime::Time) {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("injected stmtsummary persist panic");
            }
        }
        fn sync(&self) -> io::Result<()> {
            self.synced.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let storage = Arc::new(PanicOnceStorage {
        calls: AtomicUsize::new(0),
        synced: AtomicBool::new(false),
    });
    let ss =
        StmtSummary::new_with_storage_for_test(10, 1, Arc::clone(&storage) as Arc<dyn StmtStorage>);
    *ss.runtime_handle.lock() = Some(tokio::runtime::Handle::current());

    let sc = new_test_stmt_ctx();
    let panics_before = tidb_metrics::panic_total("stmt-summary");
    ss.add(&generate_stmt_exec_info_for_test("panic-batch", &sc));
    ss.rotate_for_test(gotime::unix(1_700_000_010, 0));

    // close_async must drain the panicked spawn_blocking task without hanging, then sync.
    tokio::time::timeout(Duration::from_secs(3), ss.close_async())
        .await
        .expect("close_async must not hang after persist panic");
    assert!(storage.synced.load(Ordering::SeqCst));
    assert!(
        tidb_metrics::panic_total("stmt-summary") > panics_before,
        "panic in async persist must increment tidb_server_panic_total{{type=\"stmt-summary\"}}"
    );
}

#[test]
fn global_setup_sessionctx_hooks_and_v2_dispatch_work_end_to_end() {
    let _guard = GlobalConfigGuard::persistent(true);
    let dir = tempfile::tempdir().unwrap();
    let cfg = StmtLogConfig {
        filename: dir
            .path()
            .join("tidb-statements.log")
            .to_string_lossy()
            .into_owned(),
        file_max_size: 64,
        file_max_days: 3,
        file_max_backups: 0,
    };

    // Before setup: safe no-op / false.
    assert!(!enabled());
    assert!(!enabled_internal());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    setup_on(rt.handle(), &cfg).unwrap();
    assert!(enabled());
    assert!(!enabled_internal());

    // Exercise sessionctx SetGlobal hooks directly via sysvar registry.
    struct TestGlobalAccessor;
    impl tidb_sessionctx::variable::session::GlobalVarAccessor for TestGlobalAccessor {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            Ok(get_sys_var(name)
                .map(|sv| sv.value.clone())
                .unwrap_or_default())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Err(Error::plain("empty"))
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }
    let mut vars =
        tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestGlobalAccessor));
    get_sys_var("tidb_stmt_summary_internal_query")
        .unwrap()
        .set_global_from_hook(&mut vars, "ON", false)
        .unwrap();
    assert!(enabled_internal());

    get_sys_var("tidb_stmt_summary_refresh_interval")
        .unwrap()
        .set_global_from_hook(&mut vars, "120", false)
        .unwrap();
    assert_eq!(global_stmt_summary().unwrap().refresh_interval(), 120);

    get_sys_var("tidb_stmt_summary_max_stmt_count")
        .unwrap()
        .set_global_from_hook(&mut vars, "50", false)
        .unwrap();
    assert_eq!(global_stmt_summary().unwrap().max_stmt_count(), 50);

    get_sys_var("tidb_stmt_summary_max_sql_length")
        .unwrap()
        .set_global_from_hook(&mut vars, "1024", false)
        .unwrap();
    assert_eq!(global_stmt_summary().unwrap().max_sql_length(), 1024);
    assert_eq!(super::record::max_sql_length(), 1024);

    // History size is a no-op under persistent v2.
    get_sys_var("tidb_stmt_summary_history_size")
        .unwrap()
        .set_global_from_hook(&mut vars, "10", false)
        .unwrap();

    // Top-level v2::add + v2::lookup_digest_texts.
    let sc = new_test_stmt_ctx();
    let mut info = generate_stmt_exec_info_for_test("hook-digest", &sc);
    info.normalized_sql = "select ?".to_owned();
    add(&info);
    let mut lookup = HashMap::from([("hook-digest".to_owned(), String::new())]);
    lookup_digest_texts(&mut lookup);
    assert_eq!(lookup["hook-digest"], "select ?");

    // Disabling via SetGlobal clears current window.
    get_sys_var("tidb_enable_stmt_summary")
        .unwrap()
        .set_global_from_hook(&mut vars, "OFF", false)
        .unwrap();
    assert!(!enabled());
    let mut lookup2 = HashMap::from([("hook-digest".to_owned(), String::new())]);
    lookup_digest_texts(&mut lookup2);
    assert_eq!(lookup2["hook-digest"], "");

    rt.block_on(close_async());
    assert!(global_stmt_summary().is_none());
    assert!(stmt_summary_hooks::V2.read().is_none());
}

#[test]
fn evicted_row_first_seen_wraparound_matches_go_v858_go_bug_kept() {
    use tidb_log::sink::{LogSink, MemorySink};

    use super::column::{
        ColumnInfo, ColumnRecordView, DigestStr, FirstSeenStr, make_column_factories,
    };

    struct TestColInfo(Arc<tidb_base::gostd::time::Location>);
    impl ColumnInfo for TestColInfo {
        fn get_instance_addr(&self) -> &str {
            ""
        }
        fn get_time_location(&self) -> &Arc<tidb_base::gostd::time::Location> {
            &self.0
        }
    }

    // Reproduces Go v8.5.8 `newStmtEvicted()` (`stmtsummary.go:460`, #1424, go-bug-kept):
    // `gotime::unix(i64::MAX, 0)` wraps explicitly via `wrapping_add(UNIX_TO_INTERNAL)` (no debug
    // panic), so `FirstSeen.After(now) == false` and `Merge` never replaces `evicted.other.first_seen`.
    let mem_sink = MemorySink::new();
    let storage = Arc::new(StmtLogStorage::with_sink(
        Arc::clone(&mem_sink) as Arc<dyn LogSink>
    ));
    let ss = StmtSummary::new_with_storage_for_test(2, 3600, storage);
    let sc = new_test_stmt_ctx();
    for d in ["d1", "d2", "d3"] {
        let mut info = generate_stmt_exec_info_for_test(d, &sc);
        info.start_time = gotime::unix(1_700_000_000, 0);
        ss.add(&info);
    }

    // 1. In-memory evicted aggregation row has DIGEST = NULL and wrapped FIRST_SEEN matching Go
    //    `STATEMENTS_SUMMARY` (`16164-12-04 15:30:07` UTC, `16164-12-05 00:30:07` Asia/Tokyo).
    let (begin, records, evicted) = ss.snapshot_window();
    assert_eq!(records.len(), 2);
    assert_eq!(evicted.count(), 1);
    let other = evicted.other.lock().clone();
    assert_eq!(other.exec_count, 1);
    assert!(!other.first_seen.after(&gotime::unix(1_700_000_000, 0)));

    let factories = make_column_factories(&[DigestStr, FirstSeenStr]).unwrap();
    let view = ColumnRecordView::with_window(&other, begin.unix(), begin.unix() + 60);

    let utc_info = TestColInfo(gotime::utc());
    assert!(matches!(factories[0](&utc_info, view), GoValue::Nil));
    match factories[1](&utc_info, view) {
        GoValue::Time(t) => assert_eq!(t.string(), b"16164-12-04 15:30:07"),
        other_v => panic!("expected Time for FIRST_SEEN, got {other_v:?}"),
    }

    let jst_info = TestColInfo(gotime::fixed_zone("Asia/Tokyo", 9 * 3600));
    match factories[1](&jst_info, view) {
        GoValue::Time(t) => assert_eq!(t.string(), b"16164-12-05 00:30:07"),
        other_v => panic!("expected Time for FIRST_SEEN, got {other_v:?}"),
    }

    // 2. Marshaling `evicted.other` fails with Go's exact error string.
    let err = other.marshal_go_json().unwrap_err();
    assert_eq!(
        err.to_string(),
        "json: error calling MarshalJSON for type time.Time: Time.MarshalJSON: year outside of range [0,9999]"
    );

    // 3. Rotating/flushing persists only the 2 active records and drops the evicted row with Go's
    //    WARN "failed to marshal statement summary" (matching Go `logger.go:76`).
    ss.flush();
    let raw = mem_sink.snapshot_string();
    let lines: Vec<&str> = raw.lines().collect();
    assert_eq!(
        lines.len(),
        2,
        "evicted row must be dropped on persist like Go v8.5.8"
    );
    for line in lines {
        let dec: StmtRecord = serde_json::from_str(line).unwrap();
        assert!(!dec.digest.is_empty());
    }
}

#[test]
fn add_separates_same_digest_by_resource_group_name() {
    let (ss, _storage) = StmtSummary::new_for_test(10);
    let sc = new_test_stmt_ctx();

    let mut rg_info = generate_stmt_exec_info_for_test("same-digest", &sc);
    rg_info.resource_group_name = "rg1423".to_owned();
    ss.add(&rg_info);

    let mut default_info = generate_stmt_exec_info_for_test("same-digest", &sc);
    default_info.resource_group_name = "default".to_owned();
    ss.add(&default_info);
    ss.add(&default_info);

    let (_begin, records, _evicted) = ss.snapshot_window();
    assert_eq!(
        records.len(),
        2,
        "same digest under two resource groups must produce 2 distinct records"
    );
    let mut got: Vec<(String, i64)> = records
        .iter()
        .map(|r| {
            let g = r.lock();
            (g.resource_group_name.clone(), g.exec_count)
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![("default".to_owned(), 2), ("rg1423".to_owned(), 1)]
    );
}

#[test]
fn clear_internal_leaving_only_evicted_skips_persist_on_flush_and_rotate() {
    let (ss, storage) = StmtSummary::new_for_test(2);
    let sc = new_test_stmt_ctx();

    // Insert 3 internal queries so one is evicted while 2 remain in LRU.
    for d in ["int1", "int2", "int3"] {
        let mut info = generate_stmt_exec_info_for_test(d, &sc);
        info.is_internal = true;
        ss.add(&info);
    }
    ss.clear_internal();

    // LRU is now empty while evicted.count() == 1.
    let (_begin, records, evicted) = ss.snapshot_window();
    assert_eq!(records.len(), 0);
    assert_eq!(evicted.count(), 1);

    // Go only persists when `lru.Size() > 0` (`stmtsummary.go:325,382`).
    ss.rotate_for_test(gotime::unix(1_700_000_000, 0));
    assert!(
        storage.windows.lock().is_empty(),
        "rotate must not persist when LRU is empty even if evicted.count() > 0"
    );

    // Repeat the same state and check flush().
    ss.set_max_stmt_count(2).unwrap();
    for d in ["int4", "int5", "int6"] {
        let mut info = generate_stmt_exec_info_for_test(d, &sc);
        info.is_internal = true;
        ss.add(&info);
    }
    ss.clear_internal();
    ss.flush();
    assert!(
        storage.windows.lock().is_empty(),
        "flush must not persist when LRU is empty even if evicted.count() > 0"
    );
    assert_eq!(storage.sync_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn test_lookup_digest_texts_disk_only_history() {
    let dir = std::env::temp_dir().join(format!(
        "tidb-rs-v2-lookup-disk-only-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    struct DirCleanup(std::path::PathBuf);
    impl Drop for DirCleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _dir_cleanup = DirCleanup(dir.clone());

    let log_path = dir.join("tidb-statements.log");
    let log_path_str = log_path.to_string_lossy().into_owned();
    let _cfg_guard = GlobalConfigGuard::persistent_with_file(true, Some(&log_path_str));

    // Pre-write rotated disk history files containing digests that are absent from the
    // current in-memory window.
    std::fs::write(
        &log_path,
        "{\"begin\":1700000000,\"end\":1700000005,\"digest\":\"disk-only-digest\",\"normalized_sql\":\"select `v` as `gomark` from `d1433` . `t` where `id` = ?\",\"exec_count\":1,\"auth_users\":{\"root\":{}}}\n",
    )
    .unwrap();
    let older_path = dir.join("tidb-statements-2023-11-14T22-10-00.000.log");
    std::fs::write(
        &older_path,
        "{\"begin\":1699999000,\"end\":1699999005,\"digest\":\"older-disk-digest\",\"normalized_sql\":\"select `older` from `t`\",\"exec_count\":1,\"auth_users\":{\"root\":{}}}\n",
    )
    .unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let cfg = StmtLogConfig {
        filename: log_path_str,
        file_max_size: 16,
        file_max_days: 0,
        file_max_backups: 0,
    };
    setup_on(rt.handle(), &cfg).unwrap();

    // Add ONLY `mem-digest` to the current memory window; `disk-only-digest` and
    // `older-disk-digest` exist solely on disk.
    let sc = new_test_stmt_ctx();
    let mut mem_info = generate_stmt_exec_info_for_test("mem-digest", &sc);
    mem_info.normalized_sql = "select `mem` from `t`".to_owned();
    add(&mem_info);

    let mut lookup = HashMap::from([
        ("mem-digest".to_owned(), String::new()),
        ("disk-only-digest".to_owned(), String::new()),
        ("older-disk-digest".to_owned(), String::new()),
        ("absent-digest".to_owned(), String::new()),
    ]);
    rt.block_on(lookup_digest_texts_async(&mut lookup)).unwrap();

    assert_eq!(lookup["mem-digest"], "select `mem` from `t`");
    assert_eq!(
        lookup["disk-only-digest"],
        "select `v` as `gomark` from `d1433` . `t` where `id` = ?"
    );
    assert_eq!(lookup["older-disk-digest"], "select `older` from `t`");
    assert_eq!(lookup["absent-digest"], "");

    // Early-stop path: requesting only a digest present on the latest file resolves cleanly.
    let mut early = HashMap::from([("disk-only-digest".to_owned(), String::new())]);
    rt.block_on(lookup_digest_texts_async(&mut early)).unwrap();
    assert_eq!(
        early["disk-only-digest"],
        "select `v` as `gomark` from `d1433` . `t` where `id` = ?"
    );

    rt.block_on(close_async());
}

#[test]
fn test_lookup_digest_texts_propagates_history_io_error() {
    let missing_path = std::env::temp_dir()
        .join(format!(
            "tidb-rs-v2-missing-dir-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
        .join("tidb-statements.log");
    let missing_path_str = missing_path.to_string_lossy().into_owned();
    let _cfg_guard = GlobalConfigGuard::persistent_with_file(true, Some(&missing_path_str));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // When a requested digest is absent from memory and the history directory cannot be read,
    // lookup_digest_texts_async must propagate the IO error instead of silently returning Ok.
    let mut lookup = HashMap::from([("unmatched-digest".to_owned(), String::new())]);
    let err = rt
        .block_on(lookup_digest_texts_async(&mut lookup))
        .expect_err("missing history directory must return IO error");
    assert!(
        !err.to_string().is_empty(),
        "expected non-empty error message"
    );
}

#[test]
fn test_lookup_digest_texts_propagates_history_rows_async_read_error() {
    use tidb_types::datum::new_string_datum;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        // Case 1: immediate rows_async() read error propagates Err and closes HistoryReader.
        let mut history = reader::HistoryReader::from_test_read_error(
            None,
            tidb_base::Error::plain("simulated history scan IO failure"),
        );
        let mut lookup = HashMap::from([("missing-digest-1".to_owned(), String::new())]);
        let err = fill_digest_texts_from_history(&mut history, &mut lookup, 1)
            .await
            .expect_err("rows_async read error must propagate");
        assert!(
            err.to_string()
                .contains("simulated history scan IO failure"),
            "unexpected error: {err}"
        );
        assert!(
            history.is_closed_for_test(),
            "HistoryReader must be closed before returning read error"
        );

        // Case 2: partial match in first batch followed by mid-stream read error still propagates
        // the error and closes HistoryReader while preserving the resolved entry.
        let initial_batch = vec![vec![
            new_string_datum("found-digest".to_owned()),
            new_string_datum("select ?".to_owned()),
        ]];
        let mut history2 = reader::HistoryReader::from_test_read_error(
            Some(initial_batch),
            tidb_base::Error::plain("mid-stream history read error"),
        );
        let mut lookup2 = HashMap::from([
            ("found-digest".to_owned(), String::new()),
            ("missing-digest-2".to_owned(), String::new()),
        ]);
        let err2 = fill_digest_texts_from_history(&mut history2, &mut lookup2, 2)
            .await
            .expect_err("mid-stream rows_async read error must propagate");
        assert!(
            err2.to_string().contains("mid-stream history read error"),
            "unexpected error: {err2}"
        );
        assert_eq!(
            lookup2.get("found-digest").map(String::as_str),
            Some("select ?")
        );
        assert_eq!(
            lookup2.get("missing-digest-2").map(String::as_str),
            Some("")
        );
        assert!(
            history2.is_closed_for_test(),
            "HistoryReader must be closed after mid-stream read error"
        );
    });
}
