//! The `tidb-server` process in a real cluster (ADR 0005): how long a DDL on Go TiDB waits
//! after the node is killed (`kill -9`: until its etcd lease expires) and after a graceful stop
//! (SIGTERM: it deletes its keys at once), plus the stall-file test hook.
//!
//! Skipped unless `TIDB_RS_PD` (PD address) and `TIDB_RS_TIDB_PORT` (Go TiDB's MySQL port on
//! 127.0.0.1) are set; needs the `mysql` client. The kill -9 case waits for the 90 s lease, so
//! it also needs `TIDB_RS_SLOW=1`. Creates and drops database `tidb_rs_proc_it`. For example:
//!
//! ```sh
//! TIDB_RS_PD=127.0.0.1:27379 TIDB_RS_TIDB_PORT=29000 TIDB_RS_SLOW=1 \
//!     cargo test -p tidb-server-bin --test schema_sync_process -- --nocapture --test-threads 1
//! ```
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::io::{Read, Write};
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

use tidb_base::mysql;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const DB: &str = "tidb_rs_proc_it";

/// The tests share `DB` and measure how long Go TiDB's DDL waits for registered nodes, so they
/// must not run concurrently (a killed node would stall the others' DDL for the lease TTL).
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn mysql(port: &str, sql: &str) -> Result<String, String> {
    let out = Command::new("mysql")
        .args([
            "-h",
            "127.0.0.1",
            "-P",
            port,
            "-u",
            "root",
            "-N",
            "-B",
            "-e",
            sql,
        ])
        .output()
        .expect("run mysql client");
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

fn go_sql(port: &str, sql: &str) -> String {
    mysql(port, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn timed_ddl(port: &str, sql: &str) -> Duration {
    let start = Instant::now();
    go_sql(port, sql);
    let took = start.elapsed();
    println!("{took:>10.3?}  {sql}");
    took
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Node {
    child: Child,
    port: u16,
}

impl Node {
    fn start(pd: &str, extra: &[&str]) -> Node {
        let port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
            .args(["--pd", pd, "--host", "127.0.0.1", "-P", &port.to_string()])
            // Several nodes run at once: no fixed status port.
            .args(["--status-port", "0"])
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start tidb-server");
        Node { child, port }
    }

    /// Whether Go TiDB lists this node in `information_schema.tidb_servers_info`.
    fn listed(&self, go_port: &str) -> bool {
        go_sql(
            go_port,
            &format!(
                "SELECT count(*) FROM information_schema.tidb_servers_info WHERE port = {}",
                self.port
            ),
        )
        .trim()
            == "1"
    }

    /// The node's `SERVER_ID` in `information_schema.cluster_info`, if currently listed.
    fn cluster_info_server_id(&self, go_port: &str) -> Option<u64> {
        let out = go_sql(
            go_port,
            &format!(
                "SELECT SERVER_ID FROM information_schema.cluster_info \
                 WHERE TYPE = 'tidb' AND INSTANCE = '127.0.0.1:{}'",
                self.port
            ),
        );
        let trimmed = out.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.parse().expect("parse cluster_info SERVER_ID"))
        }
    }

    fn wait_listed(&self, go_port: &str, want: bool, limit: Duration) -> Duration {
        let start = Instant::now();
        while self.listed(go_port) != want {
            assert!(start.elapsed() < limit, "listed != {want} after {limit:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
        start.elapsed()
    }

    /// A query on this node (wait until it answers).
    fn query(&self, sql: &str) -> String {
        let port = self.port.to_string();
        let start = Instant::now();
        loop {
            match mysql(&port, sql) {
                Ok(out) => return out,
                Err(e) => {
                    assert!(start.elapsed() < Duration::from_secs(20), "{sql}: {e}");
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    fn signal(&self, sig: &str) {
        let ok = Command::new("kill")
            .args([sig, &self.child.id().to_string()])
            .status()
            .unwrap()
            .success();
        assert!(ok, "kill {sig}");
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn cluster() -> Option<(String, String)> {
    match (
        std::env::var("TIDB_RS_PD"),
        std::env::var("TIDB_RS_TIDB_PORT"),
    ) {
        (Ok(pd), Ok(port)) => Some((pd, port)),
        _ => {
            eprintln!("TIDB_RS_PD / TIDB_RS_TIDB_PORT not set; skipping");
            None
        }
    }
}

fn create_table(go: &str) {
    go_sql(
        go,
        &format!(
            "CREATE DATABASE IF NOT EXISTS {DB}; DROP TABLE IF EXISTS {DB}.t; \
             CREATE TABLE {DB}.t(id INT PRIMARY KEY, v INT); INSERT INTO {DB}.t VALUES (1, 1);"
        ),
    );
}

/// Graceful stop: the node deletes its keys, so the next DDL does not wait for it.
#[test]
fn graceful_stop_releases_ddl_at_once() {
    let Some((pd, go)) = cluster() else {
        return;
    };
    let _serial = serial();
    create_table(&go);
    let baseline = timed_ddl(&go, &format!("ALTER TABLE {DB}.t ADD COLUMN c1 INT"));

    let node = Node::start(&pd, &[]);
    let took = node.wait_listed(&go, true, Duration::from_secs(20));
    println!("registered after {took:?}");
    assert_eq!(
        node.query(&format!("SELECT * FROM {DB}.t WHERE id = 1")),
        "1\t1\tNULL\n"
    );
    let registered = timed_ddl(&go, &format!("ALTER TABLE {DB}.t ADD COLUMN c2 INT"));
    assert_eq!(
        node.query(&format!("SELECT * FROM {DB}.t WHERE id = 1")),
        "1\t1\tNULL\tNULL\n"
    );

    let stopped = Instant::now();
    node.signal("-TERM");
    let gone = node.wait_listed(&go, false, Duration::from_secs(5));
    let after_stop = timed_ddl(&go, &format!("ALTER TABLE {DB}.t ADD COLUMN c3 INT"));
    let total = stopped.elapsed();
    println!(
        "ADD COLUMN: {baseline:?} unregistered, {registered:?} registered; after SIGTERM: \
         unlisted in {gone:?}, next DDL {after_stop:?} ({total:?} from the signal)"
    );
    assert!(total < Duration::from_secs(3), "{total:?}");

    go_sql(&go, &format!("DROP DATABASE {DB}"));
}

/// The stall-file hook: while the file exists the node deregisters, so DDL proceeds without it.
/// Its schema may then be wrong, and it refuses statements on tables with 8027; other statements
/// run. When the file is removed the node registers again and answers with the current schema.
#[test]
fn stall_file_deregisters_and_recovers() {
    let Some((pd, go)) = cluster() else {
        return;
    };
    let _serial = serial();
    create_table(&go);
    let stall = std::env::temp_dir().join(format!("tidb-rs-stall-{}", std::process::id()));
    let _ = std::fs::remove_file(&stall);
    let node = Node::start(
        &pd,
        &[
            "--schema-sync-stall-file",
            stall.to_str().unwrap(),
            "--lease",
            "2s",
            "--schema-sync-max-staleness",
            "2",
        ],
    );
    node.wait_listed(&go, true, Duration::from_secs(20));
    std::fs::write(&stall, b"").unwrap();
    let gone = node.wait_listed(&go, false, Duration::from_secs(10));
    println!("stalled node unlisted after {gone:?} (bound 2 s)");
    timed_ddl(
        &go,
        &format!("ALTER TABLE {DB}.t ADD COLUMN c1 INT DEFAULT 3"),
    );
    let err = mysql(
        &node.port.to_string(),
        &format!("SELECT * FROM {DB}.t WHERE id = 1"),
    )
    .unwrap_err();
    assert!(err.contains("ERROR 8027 (HY000)"), "{err}");
    assert_eq!(node.query("SELECT 1"), "1\n");
    std::fs::remove_file(&stall).unwrap();
    let back = node.wait_listed(&go, true, Duration::from_secs(20));
    println!("re-registered {back:?} after the stall ended");
    assert_eq!(
        node.query(&format!("SELECT * FROM {DB}.t WHERE id = 1")),
        "1\t1\t3\n"
    );
    let took = timed_ddl(&go, &format!("ALTER TABLE {DB}.t DROP COLUMN c1"));
    assert!(took < Duration::from_secs(10));
    assert_eq!(
        node.query(&format!("SELECT * FROM {DB}.t WHERE id = 1")),
        "1\t1\n"
    );
    node.signal("-TERM");
    node.wait_listed(&go, false, Duration::from_secs(5));
    go_sql(&go, &format!("DROP DATABASE {DB}"));
}

/// `kill -9`: the node's keys stay until its 90 s lease expires, and DDL waits that long.
#[test]
fn kill_9_blocks_ddl_until_lease_expiry() {
    let Some((pd, go)) = cluster() else {
        return;
    };
    let _serial = serial();
    if std::env::var("TIDB_RS_SLOW").is_err() {
        eprintln!("TIDB_RS_SLOW not set; skipping the 90 s lease wait");
        return;
    }
    create_table(&go);
    let mut node = Node::start(&pd, &[]);
    node.wait_listed(&go, true, Duration::from_secs(20));
    node.query(&format!("SELECT * FROM {DB}.t WHERE id = 1"));
    node.child.kill().unwrap();
    node.child.wait().unwrap();
    let killed = Instant::now();
    let took = timed_ddl(&go, &format!("ALTER TABLE {DB}.t ADD COLUMN c1 INT"));
    println!(
        "after kill -9: DDL took {took:?} ({:?} after the kill)",
        killed.elapsed()
    );
    assert!(
        took > Duration::from_secs(30),
        "the dead node's lease must hold DDL"
    );
    assert!(took < Duration::from_secs(120), "{took:?}");
    assert!(!node.listed(&go));
    go_sql(&go, &format!("DROP DATABASE {DB}"));
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Checks whether `key` currently exists in PD's embedded etcd via its HTTP `/v3/kv/range` API.
fn etcd_key_exists(pd: &str, key: &str) -> bool {
    let ep = pd
        .split(',')
        .next()
        .unwrap_or(pd)
        .trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    let body = format!(r#"{{"key":"{}"}}"#, base64_encode(key.as_bytes()));
    let mut s = std::net::TcpStream::connect(ep).expect("connect PD HTTP");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    write!(
        s,
        "POST /v3/kv/range HTTP/1.0\r\nHost: {ep}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let (head, json_body) = resp.split_once("\r\n\r\n").expect("HTTP response");
    assert!(head.contains("200 OK"), "unexpected PD response: {head}");
    let v: serde_json::Value = serde_json::from_str(json_body).expect("parse etcd range JSON");
    v.get("kvs")
        .and_then(|kvs| kvs.as_array())
        .is_some_and(|kvs| !kvs.is_empty())
}

fn read_lenenc_int(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let first = *buf.get(*pos)?;
    *pos += 1;
    match first {
        0..=0xfa => Some(u64::from(first)),
        0xfb => None,
        0xfc => {
            let b = buf.get(*pos..*pos + 2)?;
            *pos += 2;
            Some(u64::from(u16::from_le_bytes([b[0], b[1]])))
        }
        0xfd => {
            let b = buf.get(*pos..*pos + 3)?;
            *pos += 3;
            Some(u64::from(b[0]) | (u64::from(b[1]) << 8) | (u64::from(b[2]) << 16))
        }
        0xfe => {
            let b = buf.get(*pos..*pos + 8)?;
            *pos += 8;
            Some(u64::from_le_bytes(b.try_into().ok()?))
        }
        0xff => None,
    }
}

fn encode_handshake_response(caps: u32, user: &str, plugin: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + user.len() + plugin.len());
    out.extend_from_slice(&caps.to_le_bytes());
    out.extend_from_slice(&(64u32 << 20).to_le_bytes());
    out.push(45);
    out.extend_from_slice(&[0u8; 23]);
    out.extend_from_slice(user.as_bytes());
    out.push(0);
    out.push(0);
    out.extend_from_slice(plugin.as_bytes());
    out.push(0);
    out
}

struct MiniMysqlClient {
    stream: TcpStream,
    seq: u8,
}

impl MiniMysqlClient {
    async fn read_packet(&mut self) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        loop {
            let mut hdr = [0u8; 4];
            self.stream
                .read_exact(&mut hdr)
                .await
                .map_err(|e| e.to_string())?;
            let len =
                usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
            self.seq = hdr[3].wrapping_add(1);
            let start = out.len();
            out.resize(start + len, 0);
            if len > 0 {
                self.stream
                    .read_exact(&mut out[start..])
                    .await
                    .map_err(|e| e.to_string())?;
            }
            if len < 0x00ff_ffff {
                return Ok(out);
            }
        }
    }

    async fn write_packet(&mut self, payload: &[u8]) -> Result<(), String> {
        let mut offset = 0;
        loop {
            let chunk_len = (payload.len() - offset).min(0x00ff_ffff);
            let hdr = [
                (chunk_len & 0xff) as u8,
                ((chunk_len >> 8) & 0xff) as u8,
                ((chunk_len >> 16) & 0xff) as u8,
                self.seq,
            ];
            self.seq = self.seq.wrapping_add(1);
            self.stream
                .write_all(&hdr)
                .await
                .map_err(|e| e.to_string())?;
            if chunk_len > 0 {
                self.stream
                    .write_all(&payload[offset..offset + chunk_len])
                    .await
                    .map_err(|e| e.to_string())?;
            }
            offset += chunk_len;
            if chunk_len < 0x00ff_ffff {
                break;
            }
        }
        self.stream.flush().await.map_err(|e| e.to_string())
    }

    async fn connect(port: u16) -> Result<Self, String> {
        let stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let mut cli = Self { stream, seq: 0 };
        let _hs = cli
            .read_packet()
            .await
            .map_err(|e| format!("read handshake: {e}"))?;
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientPluginAuth
            | mysql::ClientDeprecateEOF;
        let auth = encode_handshake_response(cap, "root", mysql::AuthNativePassword);
        cli.write_packet(&auth)
            .await
            .map_err(|e| format!("write auth: {e}"))?;
        let reply = cli
            .read_packet()
            .await
            .map_err(|e| format!("read auth reply: {e}"))?;
        if reply.first() != Some(&mysql::OKHeader) {
            return Err(format!("auth failed: {reply:?}"));
        }
        Ok(cli)
    }

    async fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(mysql::ComQuery);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd)
            .await
            .map_err(|e| format!("write {sql}: {e}"))?;
        let first = self
            .read_packet()
            .await
            .map_err(|e| format!("read {sql}: {e}"))?;
        match first.first().copied() {
            Some(mysql::OKHeader) => Ok(Vec::new()),
            Some(mysql::ErrHeader) => Err(format!("ERR on {sql}: {first:?}")),
            _ => {
                let mut pos = 0;
                let ncols = read_lenenc_int(&first, &mut pos).unwrap_or(0) as usize;
                for _ in 0..ncols {
                    self.read_packet()
                        .await
                        .map_err(|e| format!("col {sql}: {e}"))?;
                }
                let mut rows = Vec::new();
                loop {
                    let pkt = self
                        .read_packet()
                        .await
                        .map_err(|e| format!("row {sql}: {e}"))?;
                    if pkt.first() == Some(&mysql::ErrHeader) {
                        return Err(format!("row ERR on {sql}: {pkt:?}"));
                    }
                    if pkt.first() == Some(&mysql::EOFHeader) && pkt.len() < 9 {
                        break;
                    }
                    let mut rpos = 0;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        let cell = read_lenenc_int(&pkt, &mut rpos).and_then(|len| {
                            let end = rpos.checked_add(len as usize)?;
                            let slice = pkt.get(rpos..end)?;
                            rpos = end;
                            Some(String::from_utf8_lossy(slice).into_owned())
                        });
                        row.push(cell);
                    }
                    rows.push(row);
                }
                Ok(rows)
            }
        }
    }
}

/// Match Go graceful shutdown order (`cmd/tidb-server/main.go:327-334, 915-932`,
/// `pkg/domain/domain.go:1254-1321`, #570): while a client holds an open explicit transaction
/// during `SIGTERM` drain, the node refuses new MySQL connections immediately, stays registered
/// in `information_schema.cluster_info` / `tidb_servers_info` and keeps its `/tidb/server_id`
/// lease, and exits cleanly + leaves the cluster promptly once the transaction finishes.
#[test]
fn sigterm_drain_keeps_cluster_lease_until_in_txn_client_finishes() {
    let Some((pd, go)) = cluster() else {
        return;
    };
    let _serial = serial();
    create_table(&go);

    let mut node = Node::start(&pd, &[]);
    node.wait_listed(&go, true, Duration::from_secs(20));
    // Wait until the node accepts MySQL queries.
    assert_eq!(
        node.query(&format!("SELECT * FROM {DB}.t WHERE id = 1")),
        "1\t1\n"
    );
    let server_id = node
        .cluster_info_server_id(&go)
        .expect("node must appear in information_schema.cluster_info");
    assert!(server_id > 0, "expected non-zero server_id");
    let server_id_key = format!("/tidb/server_id/{server_id}");
    assert!(
        etcd_key_exists(&pd, &server_id_key),
        "{server_id_key} must exist in etcd before shutdown"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut client = rt
        .block_on(MiniMysqlClient::connect(node.port))
        .expect("connect to tidb-server");
    rt.block_on(client.query("BEGIN")).expect("BEGIN");
    let rows = rt
        .block_on(client.query(&format!("SELECT id, v FROM {DB}.t WHERE id = 1")))
        .expect("SELECT in explicit txn");
    assert_eq!(rows, vec![vec![Some("1".into()), Some("1".into())]]);

    // Send SIGTERM while the explicit transaction is still open.
    node.signal("-TERM");

    // 1. New MySQL TCP connections must be refused immediately (`drop(listener)` before drain).
    let refuse_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match std::net::TcpStream::connect(("127.0.0.1", node.port)) {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => break,
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
            Err(e) => panic!("unexpected connect error during drain: {e}"),
        }
        assert!(
            Instant::now() < refuse_deadline,
            "tidb-server kept accepting new connections after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // 2. During the drain window, the process stays alive, keeps its cluster_info /
    //    tidb_servers_info registration and `/tidb/server_id` lease, refuses new connections,
    //    and continues serving the draining transaction.
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        node.child.try_wait().unwrap().is_none(),
        "tidb-server exited while explicit transaction was still open"
    );
    assert!(
        node.listed(&go),
        "node must stay listed in information_schema.tidb_servers_info during drain"
    );
    assert_eq!(
        node.cluster_info_server_id(&go),
        Some(server_id),
        "node must stay listed in information_schema.cluster_info during drain"
    );
    assert!(
        etcd_key_exists(&pd, &server_id_key),
        "{server_id_key} must stay alive in etcd during drain"
    );
    let refused = std::net::TcpStream::connect(("127.0.0.1", node.port)).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::ConnectionRefused);
    let rows_during_drain = rt
        .block_on(client.query(&format!("SELECT id, v FROM {DB}.t WHERE id = 1")))
        .expect("existing explicit txn must keep working during drain");
    assert_eq!(
        rows_during_drain,
        vec![vec![Some("1".into()), Some("1".into())]]
    );

    // 3. Finish the explicit transaction and disconnect; tidb-server must exit cleanly and
    //    disappear from cluster_info, tidb_servers_info, and `/tidb/server_id` promptly.
    rt.block_on(client.query("COMMIT")).expect("COMMIT");
    drop(client);

    let exit_deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(st) = node.child.try_wait().unwrap() {
            break st;
        }
        assert!(
            Instant::now() < exit_deadline,
            "tidb-server did not exit promptly after COMMIT"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    assert!(status.success(), "tidb-server exited with {status}");
    node.wait_listed(&go, false, Duration::from_secs(5));
    assert_eq!(
        node.cluster_info_server_id(&go),
        None,
        "node must disappear from information_schema.cluster_info after exit"
    );
    assert!(
        !etcd_key_exists(&pd, &server_id_key),
        "{server_id_key} must be released after exit"
    );
    go_sql(&go, &format!("DROP DATABASE {DB}"));
}
