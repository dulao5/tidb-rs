//! Process-level CLI and startup checks for `--temp-dir`, `--tmp-storage-path`, and
//! `--tmp-storage-quota` on `tidb-server` (D01.10 Part 1 / SP1).

use std::fs::{self, OpenOptions};
use std::process::Command;

#[test]
fn tidb_server_binary_exits_nonzero_on_excessive_tmp_storage_quota() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tmp_root = std::env::temp_dir().join(format!(
        "tidb-rs-bin-quota-test-{}-{nanos}",
        std::process::id()
    ));
    let slow_log = tmp_root.join("tidb-slow.log");
    let bin = env!("CARGO_BIN_EXE_tidb-server");
    let output = Command::new(bin)
        .args([
            "--pd",
            "127.0.0.1:2379",
            "--port",
            "4499",
            "--status-port",
            "10499",
            "--log-slow-query",
            &slow_log.to_string_lossy(),
            "--tmp-storage-path",
            &tmp_root.to_string_lossy(),
            "--tmp-storage-quota",
            &i64::MAX.to_string(),
        ])
        .output()
        .expect("spawn tidb-server binary");

    assert!(
        !output.status.success(),
        "expected non-zero exit when tmp-storage-quota exceeds disk capacity"
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains(
            "value of [tmp-storage-quota](9223372036854775807 byte) exceeds the capacity("
        ),
        "expected Go quota fatal message in output, got:\n{combined}"
    );
    let _ = fs::remove_dir_all(&tmp_root);
}

#[test]
fn tidb_server_binary_rejects_occupied_tmp_storage_dir_lock() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let tmp_root = std::env::temp_dir().join(format!(
        "tidb-rs-bin-lock-test-{}-{nanos}",
        std::process::id()
    ));

    // Compute the exact resolved directory `UpdateTempStoragePath` produces for host=127.0.0.1,
    // port=4498, status_host=127.0.0.1, status_port=10498 and pre-hold its `_dir.lock`.
    let mut cfg = tidb_base::config::new_config();
    cfg.host = "127.0.0.1".to_owned();
    cfg.port = 4498;
    cfg.status.status_host = "127.0.0.1".to_owned();
    cfg.status.status_port = 10498;
    cfg.temp_storage_path = tmp_root.to_string_lossy().into_owned();
    cfg.update_temp_storage_path();

    let resolved = std::path::PathBuf::from(&cfg.temp_storage_path);
    fs::create_dir_all(&resolved).expect("create resolved tmp-storage dir");
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(resolved.join("_dir.lock"))
        .expect("open _dir.lock");
    lock_file.try_lock().expect("hold exclusive _dir.lock");

    let slow_log = tmp_root.join("tidb-slow.log");
    let bin = env!("CARGO_BIN_EXE_tidb-server");
    let output = Command::new(bin)
        .args([
            "--pd",
            "127.0.0.1:2379",
            "--host",
            "127.0.0.1",
            "--port",
            "4498",
            "--status-host",
            "127.0.0.1",
            "--status-port",
            "10498",
            "--log-slow-query",
            &slow_log.to_string_lossy(),
            "--tmp-storage-path",
            &tmp_root.to_string_lossy(),
        ])
        .output()
        .expect("spawn tidb-server binary");

    assert!(
        !output.status.success(),
        "expected non-zero exit when _dir.lock is already held"
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined
            .contains("The current temporary storage dir has been occupied by another instance"),
        "expected Go lock conflict log in output, got:\n{combined}"
    );

    lock_file.unlock().expect("unlock");
    drop(lock_file);
    let _ = fs::remove_dir_all(&tmp_root);
}
