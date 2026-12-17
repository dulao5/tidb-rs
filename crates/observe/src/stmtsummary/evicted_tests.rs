// Tests of the evicted summary (after Go `evicted_test.go`).

use super::*;

/// newInduceSsbde: an element of [begin, end).
fn induce_element(begin_time: i64, end_time: i64) -> Arc<StmtSummaryByDigestElement> {
    Arc::new(StmtSummaryByDigestElement {
        begin_time,
        inner: Mutex::new(ElementInner {
            end_time,
            min_latency: i64::MAX,
            ..ElementInner::default()
        }),
    })
}

/// generateStmtSummaryByDigestKeyValue: a key of `schema` and a summary with one element.
fn key_value(
    schema: &str,
    begin_time: i64,
    end_time: i64,
) -> (StmtDigestKey, Arc<StmtSummaryByDigest>) {
    let mut key = StmtDigestKey::default();
    key.init(schema, "", "", "", "");
    let value = Arc::new(StmtSummaryByDigest::default());
    {
        let mut inner = value.inner.lock();
        inner.initialized = true;
        inner
            .history
            .push_back(induce_element(begin_time, end_time));
    }
    (key, value)
}

fn push(value: &Arc<StmtSummaryByDigest>, begin_time: i64, end_time: i64) {
    value
        .inner
        .lock()
        .history
        .push_back(induce_element(begin_time, end_time));
}

/// getAllEvicted: latest first.
fn all_evicted(ssbde: &StmtSummaryByDigestEvicted) -> String {
    ssbde
        .history
        .lock()
        .iter()
        .rev()
        .map(|v| {
            format!(
                "{{begin: {}, end: {}, count: {}}}",
                v.begin_time,
                v.end_time,
                v.count()
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// TestSimpleStmtSummaryByDigestEvicted.
#[test]
fn simple_stmt_summary_by_digest_evicted() {
    let ssbde = new_stmt_summary_by_digest_evicted();
    let (evicted_key, evicted_value) = key_value("a", 1, 2);

    // test NULL
    ssbde.add_evicted(None, None, 10);
    assert_eq!(ssbde.history.lock().len(), 0);
    ssbde.clear();
    // passing NULL key is used as *refresh*.
    ssbde.add_evicted(None, Some(&evicted_value), 10);
    assert_eq!(ssbde.history.lock().len(), 1);
    ssbde.clear();
    ssbde.add_evicted(Some(&evicted_key), None, 10);
    assert_eq!(ssbde.history.lock().len(), 0);
    ssbde.clear();

    // test zero historySize
    ssbde.add_evicted(Some(&evicted_key), Some(&evicted_value), 0);
    assert_eq!(ssbde.history.lock().len(), 0);

    let ssbde = new_stmt_summary_by_digest_evicted();
    ssbde.add_evicted(Some(&evicted_key), Some(&evicted_value), 1);
    assert_eq!(all_evicted(&ssbde), "{begin: 1, end: 2, count: 1}");
    // test insert same *kind* of digest
    ssbde.add_evicted(Some(&evicted_key), Some(&evicted_value), 1);
    assert_eq!(all_evicted(&ssbde), "{begin: 1, end: 2, count: 2}");

    let (k, v) = key_value("b", 1, 2);
    ssbde.add_evicted(Some(&k), Some(&v), 1);
    assert_eq!(all_evicted(&ssbde), "{begin: 1, end: 2, count: 3}");

    let (k, v) = key_value("b", 5, 6);
    ssbde.add_evicted(Some(&k), Some(&v), 2);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 5, end: 6, count: 1}, {begin: 1, end: 2, count: 3}"
    );

    let (k, v) = key_value("b", 3, 4);
    ssbde.add_evicted(Some(&k), Some(&v), 3);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 5, end: 6, count: 1}, {begin: 3, end: 4, count: 1}, {begin: 1, end: 2, count: 3}"
    );

    // test evicted element with multi-time range value.
    let ssbde = new_stmt_summary_by_digest_evicted();
    let (k, v) = key_value("a", 1, 2);
    push(&v, 2, 3);
    push(&v, 5, 6);
    push(&v, 8, 9);
    ssbde.add_evicted(Some(&k), Some(&v), 3);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 8, end: 9, count: 1}, {begin: 5, end: 6, count: 1}, {begin: 2, end: 3, count: 1}"
    );

    let mut k = StmtDigestKey::default();
    k.init("b", "", "", "", "");
    ssbde.add_evicted(Some(&k), Some(&v), 4);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 8, end: 9, count: 2}, {begin: 5, end: 6, count: 2}, {begin: 2, end: 3, count: 2}, {begin: 1, end: 2, count: 1}"
    );

    let (k, v) = key_value("c", 4, 5);
    push(&v, 5, 6);
    push(&v, 7, 8);
    ssbde.add_evicted(Some(&k), Some(&v), 4);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 8, end: 9, count: 2}, {begin: 7, end: 8, count: 1}, {begin: 5, end: 6, count: 3}, {begin: 4, end: 5, count: 1}"
    );
    let (k, v) = key_value("d", 7, 8);
    ssbde.add_evicted(Some(&k), Some(&v), 4);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 8, end: 9, count: 2}, {begin: 7, end: 8, count: 2}, {begin: 5, end: 6, count: 3}, {begin: 4, end: 5, count: 1}"
    );

    // test for too old
    let (k, v) = key_value("d", 0, 1);
    push(&v, 1, 2);
    push(&v, 2, 3);
    push(&v, 4, 5);
    ssbde.add_evicted(Some(&k), Some(&v), 4);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 8, end: 9, count: 2}, {begin: 7, end: 8, count: 2}, {begin: 5, end: 6, count: 3}, {begin: 4, end: 5, count: 2}"
    );

    // test for too young
    let (k, v) = key_value("d", 1, 2);
    push(&v, 9, 10);
    ssbde.add_evicted(Some(&k), Some(&v), 4);
    assert_eq!(
        all_evicted(&ssbde),
        "{begin: 9, end: 10, count: 1}, {begin: 8, end: 9, count: 2}, {begin: 7, end: 8, count: 2}, {begin: 5, end: 6, count: 3}"
    );
}

/// The trimming loop removes the record the cursor is on: Go keeps using the detached list
/// element, so the rest of the call changes nothing.
#[test]
fn trimmed_cursor_is_detached() {
    let ssbde = new_stmt_summary_by_digest_evicted();
    let (k, v) = key_value("a", 1, 2);
    ssbde.add_evicted(Some(&k), Some(&v), 1);

    let (k, v) = key_value("b", 0, 1);
    push(&v, 5, 6);
    ssbde.add_evicted(Some(&k), Some(&v), 1);
    // {5, 6} is inserted after {1, 2}, the trim removes {1, 2} (the cursor), and {0, 1} is
    // lost.
    assert_eq!(all_evicted(&ssbde), "{begin: 5, end: 6, count: 1}");
}

/// TestStmtSummaryByDigestEvictedElement.
#[test]
fn evicted_element_add() {
    let record = new_stmt_summary_by_digest_evicted_element(0, 1);
    let (k, v) = key_value("alpha", 0, 1);
    let digest_value = Arc::clone(v.inner.lock().history.back().unwrap());
    let get = |r: &StmtSummaryByDigestEvictedElement| {
        format!(
            "{{begin: {}, end: {}, count: {}}}",
            r.begin_time,
            r.end_time,
            r.count()
        )
    };

    record.add_evicted(None, &digest_value.inner.lock());
    assert_eq!(get(&record), "{begin: 0, end: 1, count: 0}");

    record.add_evicted(Some(&k), &digest_value.inner.lock());
    assert_eq!(get(&record), "{begin: 0, end: 1, count: 1}");
    record.add_evicted(Some(&k), &digest_value.inner.lock());
    assert_eq!(get(&record), "{begin: 0, end: 1, count: 2}");

    // test poisoning with empty-history digestValue
    let ssbde = new_stmt_summary_by_digest_evicted();
    ssbde.add_evicted(
        Some(&StmtDigestKey::default()),
        Some(&Arc::new(StmtSummaryByDigest::default())),
        100,
    );
    assert_eq!(ssbde.history.lock().len(), 0);
}

/// TestNewStmtSummaryByDigestEvictedElement.
#[test]
fn new_evicted_element() {
    let e = new_stmt_summary_by_digest_evicted_element(100, 160);
    assert_eq!((e.begin_time, e.end_time, e.count()), (100, 160, 0));
    let s = e.other_summary.inner.lock();
    assert_eq!(s.end_time, 160);
    assert_eq!(s.min_latency, i64::MAX);
    assert_eq!(s.first_seen.unix(), 160);
}

/// TestAddInfo (the collected fields).
#[test]
fn add_info_sums() {
    let add_to = new_stmt_summary_by_digest_evicted_element(0, 60).other_summary;
    let mut with = ElementInner {
        exec_count: 3,
        sum_latency: 300,
        max_latency: 200,
        min_latency: 50,
        sum_num_cop_tasks: 4,
        max_cop_process_time: 9,
        max_cop_process_address: "a".to_string(),
        sum_errors: 1,
        sum_kv_total: 20,
        sum_pd_total: 10,
        sum_backoff_total: 6,
        sum_write_sql_resp_total: 100,
        plan_cache_hits: 2,
        resource_group_name: "rg".to_string(),
        first_seen: gotime::unix(10, 0),
        last_seen: gotime::unix(20, 0),
        ..ElementInner::default()
    };
    with.auth_users.insert("u".to_string());
    with.backoff_types.insert("txnLock".to_string(), 2);
    add_info(&add_to, &with);
    add_info(&add_to, &with);
    let e = add_to.inner.lock();
    assert_eq!(e.exec_count, 6);
    assert_eq!(e.sum_latency, 600);
    assert_eq!(e.max_latency, 200);
    assert_eq!(e.min_latency, 50);
    assert_eq!(e.sum_num_cop_tasks, 8);
    assert_eq!(e.max_cop_process_address, "a");
    assert_eq!(e.sum_errors, 2);
    assert_eq!(e.sum_kv_total, 40);
    assert_eq!(e.sum_pd_total, 20);
    assert_eq!(e.sum_backoff_total, 12);
    assert_eq!(e.sum_write_sql_resp_total, 200);
    assert_eq!(e.plan_cache_hits, 4);
    assert_eq!(e.backoff_types.get("txnLock"), Some(&4));
    assert_eq!(e.resource_group_name, "rg");
    assert_eq!(e.first_seen.unix(), 10);
    assert_eq!(e.last_seen.unix(), 20);
    assert!(e.auth_users.contains("u"));
}

/// TestMapToEvictedCountDatum: reverse order (newest interval first) and Timestamp(0) + int64 columns.
#[test]
fn to_evicted_count_datum_matches_go() {
    let ssbde = new_stmt_summary_by_digest_evicted();
    assert!(ssbde.to_evicted_count_datum().is_empty());

    let (k1, v1) = key_value("db1", 1000, 2800);
    let (k2, v2) = key_value("db2", 1000, 2800);
    let (k3, v3) = key_value("db3", 2800, 4600);
    ssbde.add_evicted(Some(&k1), Some(&v1), 24);
    ssbde.add_evicted(Some(&k2), Some(&v2), 24);
    ssbde.add_evicted(Some(&k3), Some(&v3), 24);

    let rows = ssbde.to_evicted_count_datum();
    assert_eq!(rows.len(), 2);
    // Newest interval first (`history.Back()` -> `Prev()`).
    // Go `time.Unix(sec, 0)` (`evicted.go:199-200`) returns local time in the process timezone.
    let local = gotime::local();
    assert_eq!(rows[0].len(), 3);
    assert_eq!(
        rows[0][0].get_mysql_time(),
        new_time(
            from_go_time(&gotime::unix(2800, 0).in_loc(&local)),
            mysql::TypeTimestamp,
            0
        )
    );
    assert_eq!(
        rows[0][1].get_mysql_time(),
        new_time(
            from_go_time(&gotime::unix(4600, 0).in_loc(&local)),
            mysql::TypeTimestamp,
            0
        )
    );
    assert_eq!(rows[0][2].get_int64(), 1);

    assert_eq!(
        rows[1][0].get_mysql_time(),
        new_time(
            from_go_time(&gotime::unix(1000, 0).in_loc(&local)),
            mysql::TypeTimestamp,
            0
        )
    );
    assert_eq!(
        rows[1][1].get_mysql_time(),
        new_time(
            from_go_time(&gotime::unix(2800, 0).in_loc(&local)),
            mysql::TypeTimestamp,
            0
        )
    );
    assert_eq!(rows[1][2].get_int64(), 2);
}
