//! The `tidb-server` process in a real cluster: a server that starts with rows in
//! `mysql.expr_pushdown_blacklist` and `mysql.opt_rule_blacklist` plans like Go TiDB, and `ADMIN
//! RELOAD` applies later changes.
//!
//! Skipped unless `TIDB_RS_PD` (PD address) and `TIDB_RS_TIDB_PORT` (Go TiDB's MySQL port on
//! 127.0.0.1) are set; needs the `mysql` client. Creates and drops database
//! `tidb_rs_blacklist_it`, and adds and removes one row in each of the two tables. For example:
//!
//! ```sh
//! TIDB_RS_PD=127.0.0.1:28379 TIDB_RS_TIDB_PORT=30000 \
//!     cargo test -p tidb-server-bin --test blacklist_process -- --nocapture
//! ```
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

const DB: &str = "tidb_rs_blacklist_it";
const RELOAD: &str = "ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST; ADMIN RELOAD OPT_RULE_BLACKLIST";

fn mysql(port: u16, sql: &str) -> Result<String, String> {
    let out = Command::new("mysql")
        .args(["-h", "127.0.0.1", "-P", &port.to_string(), "-u", "root"])
        .args(["-N", "-B", "-e", sql])
        .output()
        .expect("run mysql client");
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).into_owned())
    }
}

fn cluster() -> Option<(String, u16)> {
    match (
        std::env::var("TIDB_RS_PD"),
        std::env::var("TIDB_RS_TIDB_PORT"),
    ) {
        (Ok(pd), Ok(port)) => Some((pd, port.parse().expect("TIDB_RS_TIDB_PORT"))),
        _ => {
            eprintln!("skipped: set TIDB_RS_PD and TIDB_RS_TIDB_PORT to run");
            None
        }
    }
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

/// Outside the checkout: the default is `tidb-slow.log` in the working directory.
fn slow_log(port: u16) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("{DB}_{port}_slow.log"))
}

impl Node {
    fn start(pd: &str) -> Node {
        let port = free_port();
        let status_port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
            .args(["--pd", pd, "--host", "127.0.0.1", "-P", &port.to_string()])
            .args(["--status-port", &status_port.to_string()])
            .arg("--log-slow-query")
            .arg(slow_log(port))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start tidb-server");
        let node = Node { child, port };
        let deadline = Instant::now() + Duration::from_secs(30);
        while mysql(port, "SELECT 1").is_err() {
            assert!(Instant::now() < deadline, "tidb-server did not start");
            std::thread::sleep(Duration::from_millis(200));
        }
        node
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(slow_log(self.port));
    }
}

/// Removes the rows and the database, also when the test fails.
struct Cleanup(u16);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = mysql(
            self.0,
            &format!("{}; DROP DATABASE IF EXISTS {DB}", remove()),
        );
    }
}

fn remove() -> String {
    format!(
        "DELETE FROM mysql.expr_pushdown_blacklist WHERE reason = '{DB}'; \
         DELETE FROM mysql.opt_rule_blacklist WHERE name = 'topn_push_down'; {RELOAD}"
    )
}

fn plans(port: u16) -> String {
    mysql(
        port,
        &format!(
            "EXPLAIN FORMAT = 'brief' SELECT * FROM {DB}.t WHERE MOD(a, 2) = 1; \
             EXPLAIN FORMAT = 'brief' SELECT * FROM {DB}.t ORDER BY a LIMIT 1"
        ),
    )
    .unwrap()
}

#[test]
fn blacklist_tables_change_the_plans_as_in_go() {
    let Some((pd, go)) = cluster() else { return };
    let _cleanup = Cleanup(go);
    mysql(
        go,
        &format!(
            "DROP DATABASE IF EXISTS {DB}; CREATE DATABASE {DB}; CREATE TABLE {DB}.t (a INT); \
             INSERT INTO mysql.expr_pushdown_blacklist (name, reason) VALUES ('%', '{DB}'); \
             INSERT INTO mysql.opt_rule_blacklist VALUES ('topn_push_down'); {RELOAD}"
        ),
    )
    .unwrap();

    let node = Node::start(&pd);
    let restricted = plans(go);
    assert!(restricted.contains("Sort"), "{restricted}");
    assert_eq!(plans(node.port), restricted, "loaded at start");

    mysql(go, &remove()).unwrap();
    let unrestricted = plans(go);
    assert_ne!(unrestricted, restricted);
    assert_eq!(plans(node.port), restricted, "not reloaded yet");
    mysql(node.port, RELOAD).unwrap();
    assert_eq!(plans(node.port), unrestricted, "reloaded");
}
