//! Whole-line log parity tests for `infosync` etcd/owner/PD helpers matching Go TiDB v8.5.8:
//! - `pkg/ddl/util/util.go`: `"etcd-cli put kv failed"`, `"etcd-cli delete key failed"`
//!   (emitted via `logutil.DDLLogger()` with `[category=ddl]`)
//! - `pkg/util/etcd.go`: `"failed to new session to etcd"`
//! - `pkg/owner/manager.go`: `"etcd-cli get owner info failed"` (INFO retries + WARN final),
//!   `"get owner"` (emitted via `m.logCtx` with `["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager <id>"]`,
//!   and `"get owner"` is emitted ONLY on query-time `ddl_owner_fn()` lookup, never during
//!   background refresh)
//! - `pkg/domain/infosync/info.go`: `"response not 200"`
//!
//! Note (D06.5 Part 2b): `store_server_info`, `remove_min_start_ts`, and `restart` are ported
//! here as Part 2c groundwork (in Part 2b `/tidb/server/info/<ddl_id>` initial registration and
//! shutdown deletion remain owned by `poc-domain::SchemaSync`). `put_kv_to_etcd`,
//! `delete_key_from_etcd`, `new_etcd_session`, and `DdlOwnerCache` are live in production via
//! topology registration/shutdown, `POST /labels`, `report_min_start_ts`, and `watch_ddl_owner_loop`.
//!
//! Standalone test binary because `tidb_log::init_logger_with_sinks` installs the global logger.

use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use parking_lot::Mutex;
use tidb_base::config::LogConfig;
use tidb_base::errors::{self, Error};
use tidb_domain::infosync::{
    EtcdBackend, EtcdKv, EtcdSession, InfoSyncer, PdHttpResponse, ServerInfo, pd_response_handler,
};
use tidb_log::sink::MemorySink;
use tokio::sync::mpsc;

fn normalize_line(l: &str) -> String {
    if let Some((head, tail)) = l.split_once("[infosync.rs:")
        && let Some((digits, rest)) = tail.split_once(']')
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
    {
        format!("{head}[infosync.rs:<LINE>]{rest}")
    } else {
        l.to_owned()
    }
}

#[derive(Default)]
struct ScriptedEtcd {
    fail_put: Mutex<bool>,
    put_deadline_failures_remaining: Mutex<usize>,
    put_calls: Mutex<usize>,
    fail_delete: Mutex<bool>,
    fail_session: Mutex<bool>,
    fail_get: Mutex<bool>,
    owner_kvs: Mutex<Vec<EtcdKv>>,
    server_kvs: Mutex<Vec<EtcdKv>>,
}

impl EtcdBackend for ScriptedEtcd {
    fn endpoints(&self) -> Vec<String> {
        vec!["http://127.0.0.1:2379".to_owned()]
    }

    fn get(
        &self,
        key: &str,
        _prefix: bool,
        first_create: bool,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<EtcdKv>, Error>> {
        let key = key.to_owned();
        Box::pin(async move {
            if *self.fail_get.lock() {
                return Err(errors::new("boom get"));
            }
            if first_create {
                return Ok(self.owner_kvs.lock().clone());
            }
            if key.starts_with("/tidb/server/info/") {
                return Ok(self.server_kvs.lock().clone());
            }
            Ok(Vec::new())
        })
    }

    fn put(
        &self,
        _key: &str,
        _value: &str,
        _lease: Option<i64>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            *self.put_calls.lock() += 1;
            {
                let mut rem = self.put_deadline_failures_remaining.lock();
                if *rem > 0 {
                    *rem -= 1;
                    return Err(errors::new("context deadline exceeded"));
                }
            }
            if *self.fail_put.lock() {
                return Err(errors::new("boom put"));
            }
            Ok(())
        })
    }

    fn put_mono_once(
        &self,
        _key: &str,
        _value: &str,
        _lease: Option<i64>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<bool, Error>> {
        Box::pin(async { Ok(true) })
    }

    fn delete(&self, _key: &str, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            if *self.fail_delete.lock() {
                return Err(errors::new("boom del"));
            }
            Ok(())
        })
    }

    fn new_session(&self, _ttl_secs: i64) -> BoxFuture<'_, Result<EtcdSession, Error>> {
        Box::pin(async move {
            if *self.fail_session.lock() {
                return Err(errors::new("boom session"));
            }
            let (_tx, rx) = tokio::sync::watch::channel(false);
            Ok(EtcdSession::new(42, rx, None))
        })
    }

    fn revoke_lease(&self, _lease_id: i64, _timeout: Duration) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async { Ok(()) })
    }

    fn watch_key(&self, _key: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        Box::pin(async {
            let (_tx, rx) = mpsc::channel(1);
            Ok(rx)
        })
    }

    fn watch_prefix(&self, _prefix: &str) -> BoxFuture<'_, Result<mpsc::Receiver<()>, Error>> {
        Box::pin(async {
            let (_tx, rx) = mpsc::channel(1);
            Ok(rx)
        })
    }
}

#[tokio::test]
async fn infosync_etcd_owner_and_pd_log_lines_match_go_verbatim() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "info".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    let log_sink = Arc::clone(&sink);
    tidb_log::init_logger_with_sinks(&cfg, "", log_sink, None).unwrap();

    let etcd = Arc::new(ScriptedEtcd::default());
    let mut local = ServerInfo::new("10.0.0.1".to_owned(), 4000, 10080).with_server_id(1);
    local.ddl_id = "node-1".to_owned();
    let expected_val = local.to_json();
    let syncer = InfoSyncer::new_unregistered(
        local,
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        Some(Arc::clone(&etcd) as Arc<dyn EtcdBackend>),
        None,
    );
    syncer.set_external_lease(Some(99));

    // 1. PutKVToEtcd (DDLLogger -> [category=ddl]): keyOpDefaultRetryCnt=5 attempts (retryCnt=0..5).
    //    `store_server_info` exercises the shared `put_kv_to_etcd` helper (Part 2c groundwork; live
    //    Part 2b callers are `update_server_label_inner`, `store_min_start_ts`, `store_topology_info`).
    *etcd.fail_put.lock() = true;
    assert!(syncer.store_server_info().await.is_err());
    *etcd.fail_put.lock() = false;
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    let quoted_val = serde_json::to_string(&expected_val).unwrap();
    let expected_puts: Vec<String> = (0..5)
        .map(|i| {
            format!(
                r#"[WARN] [infosync.rs:<LINE>] ["etcd-cli put kv failed"] [category=ddl] [key=/tidb/server/info/node-1] [value={quoted_val}] [error="boom put"] [retryCnt={i}]"#
            )
        })
        .collect();
    assert_eq!(lines, expected_puts);

    // 1b. PutKVToEtcd per-attempt "context deadline exceeded" retries until Ok (Go ddl/util/util.go:343-368):
    //     2 timeouts followed by Ok succeeds after 3 attempts and emits exactly 2 WARN lines.
    *etcd.put_calls.lock() = 0;
    *etcd.put_deadline_failures_remaining.lock() = 2;
    assert!(syncer.store_server_info().await.is_ok());
    assert_eq!(*etcd.put_calls.lock(), 3);
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    let expected_timeout_puts: Vec<String> = (0..2)
        .map(|i| {
            format!(
                r#"[WARN] [infosync.rs:<LINE>] ["etcd-cli put kv failed"] [category=ddl] [key=/tidb/server/info/node-1] [value={quoted_val}] [error="context deadline exceeded"] [retryCnt={i}]"#
            )
        })
        .collect();
    assert_eq!(lines, expected_timeout_puts);

    // 2. DeleteKeyFromEtcd (DDLLogger -> [category=ddl]): keyOpDefaultRetryCnt=5 attempts (retryCnt=0..5).
    //    `remove_min_start_ts` is Part 2c groundwork; live Part 2b caller is `remove_topology_info`.
    *etcd.fail_delete.lock() = true;
    syncer.remove_min_start_ts().await;
    *etcd.fail_delete.lock() = false;
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    let mut expected_dels: Vec<String> = (0..5)
        .map(|i| {
            format!(
                r#"[WARN] [infosync.rs:<LINE>] ["etcd-cli delete key failed"] [category=ddl] [key=/tidb/server/minstartts/node-1] [error="boom del"] [retryCnt={i}]"#
            )
        })
        .collect();
    expected_dels.push(
        r#"[WARN] [infosync.rs:<LINE>] ["remove minStartTS failed"] [error="boom del"]"#.to_owned(),
    );
    assert_eq!(lines, expected_dels);

    // 3. util.NewSession: logged once on failedCnt=0 (logIntervalCnt=15) across 3 retries.
    //    `restart` is Part 2c groundwork; live Part 2b caller is `restart_topology`.
    *etcd.fail_session.lock() = true;
    assert!(syncer.restart().await.is_err());
    *etcd.fail_session.lock() = false;
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            r#"[WARN] [infosync.rs:<LINE>] ["failed to new session to etcd"] [ownerInfo="[Info-syncer] /tidb/server/info/node-1"] [error="boom session"]"#,
        ]
    );

    // 4a. owner.getOwnerInfo failure: 3 INFO retries + 1 WARN final line, all with ["owner info"=...].
    *etcd.fail_get.lock() = true;
    assert!(syncer.refresh_ddl_owner_once().await.is_err());
    *etcd.fail_get.lock() = false;
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            r#"[INFO] [infosync.rs:<LINE>] ["etcd-cli get owner info failed"] ["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager node-1"] [key=/tidb/ddl/fg/owner] [retryCnt=0] [error="boom get"]"#,
            r#"[INFO] [infosync.rs:<LINE>] ["etcd-cli get owner info failed"] ["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager node-1"] [key=/tidb/ddl/fg/owner] [retryCnt=1] [error="boom get"]"#,
            r#"[INFO] [infosync.rs:<LINE>] ["etcd-cli get owner info failed"] ["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager node-1"] [key=/tidb/ddl/fg/owner] [retryCnt=2] [error="boom get"]"#,
            r#"[WARN] [infosync.rs:<LINE>] ["etcd-cli get owner info failed"] ["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager node-1"] [error="boom get"]"#,
        ]
    );

    // 4b. Background `refresh_ddl_owner_once` stays silent (ZERO "get owner" INFO spam on an idle node);
    //     INFO "get owner" with ["owner info"=...] is emitted ONLY when a query consumes `ddl_owner_fn`.
    let mut peer = ServerInfo::new("10.0.0.2".to_owned(), 4000, 10080).with_server_id(7);
    peer.ddl_id = "owner-2".to_owned();
    *etcd.server_kvs.lock() = vec![EtcdKv {
        key: peer.key().into_bytes(),
        value: peer.to_json().into_bytes(),
    }];
    *etcd.owner_kvs.lock() = vec![EtcdKv {
        key: b"/tidb/ddl/fg/owner/1001".to_vec(),
        value: b"owner-2_0".to_vec(),
    }];
    assert_eq!(syncer.refresh_ddl_owner_once().await.unwrap(), 7);
    assert!(
        sink.take().is_empty(),
        "background refresh_ddl_owner_once must not emit INFO 'get owner'"
    );

    let owner_fn = syncer.ddl_owner_fn();
    let kv_ctx = tidb_kv::Context::background();
    assert_eq!(owner_fn(&kv_ctx).unwrap(), 7);

    *etcd.owner_kvs.lock() = vec![EtcdKv {
        key: b"/tidb/ddl/fg/owner/1002".to_vec(),
        value: vec![b'o', b'w', b'n', b'e', b'r', b'-', b'2', b'_', 1],
    }];
    assert_eq!(syncer.refresh_ddl_owner_once().await.unwrap(), 7);
    assert_eq!(owner_fn(&kv_ctx).unwrap(), 7);

    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            r#"[INFO] [infosync.rs:<LINE>] ["get owner"] ["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager node-1"] ["owner key"=/tidb/ddl/fg/owner/1001] [ownerID=owner-2] [op=none]"#,
            r#"[INFO] [infosync.rs:<LINE>] ["get owner"] ["owner info"="[ddl] /tidb/ddl/fg/owner ownerManager node-1"] ["owner key"=/tidb/ddl/fg/owner/1002] [ownerID=owner-2] [op="sync upgrading state"]"#,
        ]
    );

    // 5. pdResponseHandler: WARN "response not 200".
    let resp = PdHttpResponse {
        status_code: 404,
        method: "GET".to_owned(),
        host: "127.0.0.1:2379".to_owned(),
        url: "/pd/api/v1/rule".to_owned(),
        body: b"not found".to_vec(),
    };
    pd_response_handler::<serde_json::Value>(&resp, None).unwrap();
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(normalize_line)
        .collect();
    assert_eq!(
        lines,
        vec![
            r#"[WARN] [infosync.rs:<LINE>] ["response not 200"] [method=GET] [host=127.0.0.1:2379] [url=/pd/api/v1/rule] ["http status"=404]"#,
        ]
    );
}
