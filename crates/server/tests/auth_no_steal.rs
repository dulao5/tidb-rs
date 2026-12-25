//! Regression tests for `#1293`: `caching_sha2_password` and `tidb_sm3_password` full-auth
//! password hashing must run on Tokio's blocking pool (`spawn_blocking`) so a long password
//! never pins an async worker thread (especially under `--runtime-topology no-steal`).

use std::os::unix::net::UnixStream as StdUnixStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_base::{Error, errno, mysql};
use tidb_privilege::auth_crypto::{
    hash_crypt, new_sha256_hash, new_sm3_hash, sha256_hash, sm3_hash,
};
use tidb_privilege::cache::{Handle as PrivHandle, MySQLPrivilege, UserRecord};
use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
use tidb_runtime::slice::SliceConfig;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::ClientConn;
use tidb_server::driver::IDriver;
use tidb_server::driver_tidb::TiDBDriver;
use tidb_server::server::Server;
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::variable::session::GlobalVarAccessor;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

struct MockTestStore;

impl tidb_sessiontxn::sctx::Oracle for MockTestStore {
    fn get_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
        Box::pin(async { Ok(1) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> tidb_sessiontxn::sctx::TsFuture {
        Box::pin(async { Ok(1) })
    }
}

impl tidb_kv::kv::Storage for MockTestStore {
    fn begin<'a>(
        &'a self,
        _: &'a [tidb_kv::kv::TxnOption],
    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unused")) })
    }
    fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
        unreachable!()
    }
    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
        unreachable!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "mock-auth-no-steal".to_owned()
    }
    fn current_version<'a>(
        &'a self,
        _: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
        Box::pin(async { Ok(tidb_kv::version::new_version(1)) })
    }
    fn name(&self) -> String {
        "mock-auth-no-steal".to_owned()
    }
    fn describe(&self) -> String {
        "mock-auth-no-steal".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct StubGlobalVars;

impl GlobalVarAccessor for StubGlobalVars {
    fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
        if name == "default_authentication_plugin" {
            return Ok(mysql::AuthNativePassword.to_owned());
        }
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _n: &str, _v: &str, _u: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _n: &str, _v: &str, _c: &str) -> Result<(), Error> {
        Ok(())
    }
}

fn new_hash_password(pwd: &str, plugin: &str) -> String {
    let salt = b"01234567890123456789";
    let bytes = match plugin {
        mysql::AuthCachingSha2Password => {
            hash_crypt(pwd.as_bytes(), salt, 5000, sha256_hash, new_sha256_hash)
        }
        mysql::AuthTiDBSM3Password => {
            hash_crypt(pwd.as_bytes(), salt, 5000, sm3_hash, new_sm3_hash)
        }
        _ => panic!("unsupported test plugin {plugin}"),
    };
    String::from_utf8(bytes).unwrap()
}

async fn read_mysql_packet<S: AsyncReadExt + Unpin>(s: &mut S) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).await.unwrap();
    let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], 0]) as usize;
    let seq = hdr[3];
    let mut payload = vec![0u8; len];
    s.read_exact(&mut payload).await.unwrap();
    (seq, payload)
}

async fn write_mysql_packet<S: AsyncWriteExt + Unpin>(s: &mut S, seq: u8, payload: &[u8]) {
    let len = payload.len();
    assert!(
        len < (1 << 24),
        "single test packet must fit in 24-bit length"
    );
    let hdr = [
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ];
    s.write_all(&hdr).await.unwrap();
    s.write_all(payload).await.unwrap();
    s.flush().await.unwrap();
}

fn build_handshake_response(cap: u32, user: &str, auth: &[u8], plugin: &str) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&cap.to_le_bytes());
    out.extend_from_slice(&(16u32 * 1024 * 1024).to_le_bytes());
    out.push(mysql::DefaultCollationID as u8);
    out.extend_from_slice(&[0u8; 23]);
    out.extend_from_slice(user.as_bytes());
    out.push(0);
    assert!(auth.len() < 251);
    out.push(auth.len() as u8);
    out.extend_from_slice(auth);
    if cap & mysql::ClientPluginAuth != 0 {
        out.extend_from_slice(plugin.as_bytes());
        out.push(0);
    }
    out
}

fn parse_err_code(pkt: &[u8]) -> u16 {
    assert_eq!(pkt[0], mysql::ErrHeader, "expected ERR packet, got {pkt:?}");
    u16::from_le_bytes([pkt[1], pkt[2]])
}

fn nonblocking_unix_pair() -> (StdUnixStream, StdUnixStream) {
    let (a, b) = StdUnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    b.set_nonblocking(true).unwrap();
    (a, b)
}

/// Regression test for `#1293`: under `--runtime-topology no-steal` (1-worker `current_thread`
/// `Runtime`), verifying a long password during `caching_sha2_password` or `tidb_sm3_password`
/// full authentication must not block the single async worker thread. While the long-password
/// handshake is hashing, both a peer timer/task and a peer MySQL handshake scheduled on the same
/// single-worker runtime must still make progress within a small bound.
#[test]
fn no_steal_full_auth_password_hashing_does_not_block_worker() {
    full_auth_password_hashing_does_not_block_worker(Topology::NoSteal);
}

/// The same with the connections of one session thread of `--runtime-topology pinned`.
#[test]
fn pinned_full_auth_password_hashing_does_not_block_worker() {
    full_auth_password_hashing_does_not_block_worker(Topology::Pinned);
}

#[expect(
    clippy::disallowed_methods,
    reason = "test: the synchronous #[test] thread waits on mpsc channels and drives the runtimes; it is not an async worker"
)]
fn full_auth_password_hashing_does_not_block_worker(topology: Topology) {
    let mut mp = MySQLPrivilege::new();
    mp.add_user(
        UserRecord::new("%", "u_sha2", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthCachingSha2Password)
            .with_auth_string(new_hash_password("pw_sha2", mysql::AuthCachingSha2Password)),
    );
    mp.add_user(
        UserRecord::new("%", "u_sm3", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthTiDBSM3Password)
            .with_auth_string(new_hash_password("pw_sm3", mysql::AuthTiDBSM3Password)),
    );
    mp.add_user(
        UserRecord::new("%", "u_peer", mysql::SelectPriv)
            .with_auth_plugin(mysql::AuthNativePassword)
            .with_auth_string(""),
    );

    let store = Arc::new(MockTestStore);
    let driver: Arc<dyn IDriver> = Arc::new(
        TiDBDriver::new(
            Arc::clone(&store) as Arc<dyn tidb_kv::kv::Storage>,
            store,
            Arc::new(|| Box::new(StubGlobalVars)),
        )
        .with_privilege_handle(Arc::new(PrivHandle::new(mp))),
    );
    let mgr = ServerSessionManager::new_simple();
    let server = Server::new(driver, mgr, None);

    // One thread for all connections.
    let server_rt = Runtime::new(RuntimeConfig {
        topology,
        worker_threads: 1,
        slice: SliceConfig {
            stall_threshold: Duration::from_secs(60),
            ..SliceConfig::default()
        },
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = server_rt.pool();

    // Independent client runtime so client I/O cannot be starved by the server worker.
    let client_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // Pick a password long enough that 5000 rounds takes several hundred milliseconds without
    // making the test slow, so the peer connection clearly runs concurrently while hashing is in
    // flight on both debug and optimized builds.
    #[cfg(debug_assertions)]
    let long_wrong_pwd = vec![b'x'; 2048];
    #[cfg(not(debug_assertions))]
    let long_wrong_pwd = vec![b'x'; 65536];

    for (conn_id, user, plugin, valid_pwd) in [
        (10u64, "u_sha2", mysql::AuthCachingSha2Password, "pw_sha2"),
        (20u64, "u_sm3", mysql::AuthTiDBSM3Password, "pw_sm3"),
    ] {
        // 1) Long wrong password over Unix socket must NOT stall peer tasks/connections on the
        //    same 1-worker no-steal runtime, and must still return 1045 Access denied.
        let (srv_std, cli_std) = nonblocking_unix_pair();
        let srv_c = Arc::clone(&server);
        let (auth_done_tx, auth_done_rx) =
            std::sync::mpsc::channel::<(Instant, Result<(), Error>)>();
        pool.spawn_connection("long_auth", async move {
            let srv_stream = UnixStream::from_std(srv_std).unwrap();
            let mut cc =
                ClientConn::with_server(conn_id, srv_c, BufferedReadConn::from_unix(srv_stream));
            let res = cc.handshake().await;
            let _ = auth_done_tx.send((Instant::now(), res));
        });

        let (sent_tx, sent_rx) = std::sync::mpsc::channel::<Instant>();
        let pwd_payload = {
            let mut v = long_wrong_pwd.clone();
            v.push(0);
            v
        };
        let cli_handle = client_rt.spawn(async move {
            let mut cli = UnixStream::from_std(cli_std).unwrap();
            let _ = read_mysql_packet(&mut cli).await;
            let cap =
                mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
            let resp = build_handshake_response(cap, user, b"dummy_scramble", plugin);
            write_mysql_packet(&mut cli, 1, &resp).await;
            let (seq, sw) = read_mysql_packet(&mut cli).await;
            assert_eq!(sw[0], mysql::AuthSwitchRequest);
            write_mysql_packet(&mut cli, seq + 1, b"dummy_scramble").await;
            let (seq, more) = read_mysql_packet(&mut cli).await;
            assert_eq!(more, [0x01, 0x04], "{plugin}: expected FastAuthFail");
            write_mysql_packet(&mut cli, seq + 1, &pwd_payload).await;
            let _ = sent_tx.send(Instant::now());
            let (_seq, err_pkt) = read_mysql_packet(&mut cli).await;
            assert_eq!(
                parse_err_code(&err_pkt),
                errno::ErrAccessDenied,
                "{plugin}: long wrong password must fail with 1045"
            );
        });

        let sent_at = sent_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // Give the server worker a brief moment to read the cleartext packet and enter hashing.
        std::thread::sleep(Duration::from_millis(25));

        // Spawn a peer MySQL handshake + timer task on the SAME 1-worker no-steal runtime.
        let peer_start = Instant::now();
        let (peer_srv_std, peer_cli_std) = nonblocking_unix_pair();
        let srv_peer = Arc::clone(&server);
        let (peer_done_tx, peer_done_rx) = std::sync::mpsc::channel::<Instant>();
        pool.spawn_connection("peer_handshake", async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let srv_stream = UnixStream::from_std(peer_srv_std).unwrap();
            let mut cc = ClientConn::with_server(
                conn_id + 1,
                srv_peer,
                BufferedReadConn::from_unix(srv_stream),
            );
            cc.handshake().await.unwrap();
            let _ = peer_done_tx.send(Instant::now());
        });
        let peer_cli = client_rt.spawn(async move {
            let mut cli = UnixStream::from_std(peer_cli_std).unwrap();
            let _ = read_mysql_packet(&mut cli).await;
            let cap =
                mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
            let resp = build_handshake_response(cap, "u_peer", &[], mysql::AuthNativePassword);
            write_mysql_packet(&mut cli, 1, &resp).await;
            let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
            assert_eq!(ok_pkt[0], mysql::OKHeader, "peer handshake must succeed");
        });

        let peer_done_at = peer_done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let peer_elapsed = peer_done_at.saturating_duration_since(peer_start);
        client_rt.block_on(peer_cli).unwrap();

        let (auth_done_at, auth_res) = auth_done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let auth_elapsed = auth_done_at.saturating_duration_since(sent_at);
        client_rt.block_on(cli_handle).unwrap();
        assert!(
            auth_res.is_err(),
            "{plugin}: long wrong password must error"
        );

        // If password hashing regresses onto the 1-worker no-steal thread, `peer_handshake`
        // cannot progress until hashing finishes (`peer_done_at >= auth_done_at` and
        // `peer_elapsed ≈ auth_elapsed - 25ms`). Checking both strict completion ordering and a
        // bound relative to `auth_elapsed` stays immune to shared-CI scheduling jitter (#1520)
        // while catching any blocking regression deterministically.
        assert!(
            peer_done_at < auth_done_at,
            "{plugin}: peer connection on 1-worker no-steal runtime did not finish before \
             long-password auth (peer_elapsed={peer_elapsed:?}, auth_elapsed={auth_elapsed:?})"
        );
        let max_peer_elapsed = (auth_elapsed / 2).max(Duration::from_millis(150));
        assert!(
            peer_elapsed < max_peer_elapsed,
            "{plugin}: peer connection on 1-worker no-steal runtime stalled for {peer_elapsed:?} \
             (>= {max_peer_elapsed:?}) while long-password auth took {auth_elapsed:?}"
        );

        // 2) Valid password over Unix socket still succeeds with OK.
        let (ok_srv_std, ok_cli_std) = nonblocking_unix_pair();
        let srv_ok = Arc::clone(&server);
        let (ok_done_tx, ok_done_rx) = std::sync::mpsc::channel::<Result<(), Error>>();
        pool.spawn_connection("valid_auth", async move {
            let srv_stream = UnixStream::from_std(ok_srv_std).unwrap();
            let mut cc = ClientConn::with_server(
                conn_id + 2,
                srv_ok,
                BufferedReadConn::from_unix(srv_stream),
            );
            let _ = ok_done_tx.send(cc.handshake().await);
        });
        let ok_cli = client_rt.spawn(async move {
            let mut cli = UnixStream::from_std(ok_cli_std).unwrap();
            let _ = read_mysql_packet(&mut cli).await;
            let cap =
                mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientPluginAuth;
            let resp = build_handshake_response(cap, user, b"dummy_scramble", plugin);
            write_mysql_packet(&mut cli, 1, &resp).await;
            let (seq, sw) = read_mysql_packet(&mut cli).await;
            assert_eq!(sw[0], mysql::AuthSwitchRequest);
            write_mysql_packet(&mut cli, seq + 1, b"dummy_scramble").await;
            let (seq, more) = read_mysql_packet(&mut cli).await;
            assert_eq!(more, [0x01, 0x04]);
            let mut cleartext = valid_pwd.as_bytes().to_vec();
            cleartext.push(0);
            write_mysql_packet(&mut cli, seq + 1, &cleartext).await;
            let (_seq, ok_pkt) = read_mysql_packet(&mut cli).await;
            assert_eq!(
                ok_pkt[0],
                mysql::OKHeader,
                "{plugin}: valid password must succeed"
            );
        });
        ok_done_rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        client_rt.block_on(ok_cli).unwrap();
    }

    drop(client_rt);
    drop(server_rt);
}
