//! The control-plane KV store keeps serving reads while every ExecPool worker is blocked.
//!
//! Skipped unless `TIDB_RS_PD` (PD address, e.g. `127.0.0.1:23379`) is set. For example:
//!
//! ```sh
//! PLAYGROUND_TAG=maya-kv PLAYGROUND_OFFSET=21000 scripts/playground.sh start
//! TIDB_RS_PD=127.0.0.1:23379 cargo test -p tidb-store --features etcd --test control_plane_isolation -- --nocapture
//! ```
//!
//! The server connects the control-plane store from its `main` task, which runs on the
//! ExecPool, and makes its first TiKV request there too (reading `mysql.tidb`). The stats
//! sync-load workers later read through this store from ControlRuntime while the sessions
//! that wait for them occupy the ExecPool workers. The client's per-store connection tasks
//! (the gRPC connection, the `BatchCommands` send and receive loops) must therefore run on
//! ControlRuntime, not on the runtime that happened to make the first request.

#![allow(
    clippy::disallowed_methods,
    reason = "test code: the test deliberately blocks ExecPool workers with std mpsc waits"
)]

use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use tidb_kv::Context;
use tidb_kv::Key;
use tidb_kv::kv::Storage;
use tidb_runtime::pool::Runtime;
use tidb_runtime::pool::RuntimeConfig;
use tidb_runtime::pool::Topology;
use tidb_store::driver::TiKVDriver;
use tidb_store::driver::TikvStore;
use tidb_store::driver::security_to_tls_config;
use tidb_store::driver::with_tikv_connections;

const EXEC_WORKERS: usize = 2;
const READ_TIMEOUT: Duration = Duration::from_secs(3);

/// One snapshot point get at a fresh TSO, as the stats reader does (`open_snapshot` then
/// `Snapshot::get`). A missing key is a completed read.
async fn read_once(store: &Arc<dyn Storage>) -> Result<(), String> {
    let ver = store
        .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
        .await
        .map_err(|e| e.to_string())?;
    let snap = store.get_snapshot(ver);
    let key = Key(b"tidb_rs_control_plane_isolation_probe".to_vec());
    match snap.get(&Context::default(), &key, &[]).await {
        Ok(_) => Ok(()),
        Err(e) if tidb_kv::error::is_err_not_found(&e) => Ok(()),
        Err(e) => Err(e.to_string()),
    }
}

fn check(topology: Topology) {
    let Ok(pd) = std::env::var("TIDB_RS_PD") else {
        return;
    };
    let ctrl = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("test-ctrl")
        .enable_all()
        .build()
        .unwrap();
    let exec = Runtime::new(RuntimeConfig {
        topology,
        worker_threads: EXEC_WORKERS,
        thread_name: "test-exec".to_owned(),
        ..RuntimeConfig::default()
    })
    .unwrap();

    // As in the server's `main`: connect on ControlRuntime, from a task on the ExecPool, and
    // make the first TiKV request from the ExecPool.
    let ctrl_handle = ctrl.handle().clone();
    let store: Arc<dyn Storage> = exec.block_on(async move {
        let cluster_security = tidb_base::config::get_global_config()
            .security
            .cluster_security();
        let config = TiKVDriver::from_global_defaults_with_options([with_tikv_connections(1)])
            .build_tikv_client_config();
        let tls = security_to_tls_config(&cluster_security).expect("valid cluster TLS config");
        let store: Arc<dyn Storage> =
            TikvStore::connect_on_control_with_config(vec![pd], ctrl_handle, config, tls)
                .await
                .expect("connect control-plane store");
        read_once(&store).await.expect("first read");
        store
    });

    // Occupy every ExecPool worker with a task that blocks its thread until released.
    let (started_tx, started_rx) = mpsc::channel::<()>();
    let mut releases = Vec::new();
    for _ in 0..EXEC_WORKERS {
        let (release_tx, release_rx) = mpsc::channel::<()>();
        releases.push(release_tx);
        let started_tx = started_tx.clone();
        exec.pool().spawn_connection("blocked-session", async move {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
    }
    for _ in 0..EXEC_WORKERS {
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("all ExecPool workers blocked");
    }

    // A read from ControlRuntime must not need an ExecPool thread.
    let start = Instant::now();
    let res = ctrl.block_on(async {
        tokio::time::timeout(READ_TIMEOUT, read_once(&store))
            .await
            .map_err(|_| format!("read did not finish within {READ_TIMEOUT:?}"))
            .and_then(|r| r)
    });
    let _took = start.elapsed();
    drop(releases);
    res.unwrap_or_else(|e| {
        panic!("{topology:?}: control-plane read stalled while the ExecPool was blocked: {e}")
    });
}

#[test]
fn control_plane_read_with_blocked_steal_exec_pool() {
    check(Topology::Steal);
}

#[test]
fn control_plane_read_with_blocked_no_steal_exec_pool() {
    check(Topology::NoSteal);
}
