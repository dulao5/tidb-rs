//! Anti-omission guard for `tidb_store_limit` client registration (`#1602`).
//!
//! `client-rust` scopes `StoreLimiter` per `TransactionClient` / `RawClient` (no process-global
//! atomic as in `client-go`). To guarantee dynamic `SET GLOBAL tidb_store_limit` and `SysVarSync`
//! reach every live TiKV client in production, this test scans all production Rust sources under
//! `crates/` and fails if any new `TransactionClient::new*` or `RawClient::new*` construction site
//! is introduced without wiring `register_store_limit_client` (and explicitly listed below).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use tidb_store::driver::TiKVDriver;

/// Production files allowed to construct `tikv_client::TransactionClient` / `RawClient`, each
/// verified to register the created client with `register_store_limit_client`.
const REGISTERED_CLIENT_CONSTRUCTORS: &[&str] =
    &["crates/poc/kv/src/lib.rs", "crates/store/src/driver/mod.rs"];

fn collect_prod_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if path.is_dir() {
            if matches!(
                name_str.as_ref(),
                "tests" | "benches" | "examples" | "spike" | "target"
            ) {
                continue;
            }
            collect_prod_rs_files(&path, out);
        } else if name_str.ends_with(".rs") && !name_str.ends_with("_tests.rs") {
            out.push(path);
        }
    }
}

/// Strips `#[cfg(test)]` tail sections (standard unit-test modules at the bottom of a file) so
/// test-only constructors do not trigger the production wiring guard.
fn production_prefix(src: &str) -> &str {
    // Match a top-level `#[cfg(test)]` attribute line.
    let mut offset = 0;
    for line in src.split_inclusive('\n') {
        if line.trim_start() == "#[cfg(test)]\n" || line.trim() == "#[cfg(test)]" {
            return &src[..offset];
        }
        offset += line.len();
    }
    src
}

fn contains_client_constructor(src: &str) -> bool {
    const PATTERNS: &[&str] = &[
        "TransactionClient::new(",
        "TransactionClient::new_with_config(",
        "RawClient::new(",
        "RawClient::new_with_config(",
    ];
    for line in src.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("//") {
            continue;
        }
        if PATTERNS.iter().any(|p| trimmed.contains(p)) {
            return true;
        }
    }
    false
}

#[test]
fn every_production_tikv_client_constructor_registers_store_limit() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let workspace_root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .expect("crates/store is two levels under workspace root");
    let crates_dir = workspace_root.join("crates");

    let mut files = Vec::new();
    collect_prod_rs_files(&crates_dir, &mut files);
    files.sort();

    let mut found = BTreeSet::new();
    for path in files {
        let rel = path
            .strip_prefix(workspace_root)
            .expect("under workspace root")
            .to_string_lossy()
            .replace('\\', "/");
        let src = fs::read_to_string(&path).expect("read source file");
        let prod = production_prefix(&src);
        if contains_client_constructor(prod) {
            assert!(
                prod.contains("register_store_limit_client("),
                "{rel} constructs a TiKV client in production without calling register_store_limit_client(...)"
            );
            found.insert(rel);
        }
    }

    let expected: BTreeSet<String> = REGISTERED_CLIENT_CONSTRUCTORS
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    assert_eq!(
        found, expected,
        "production TiKV client constructor set changed; ensure every new client registers with register_store_limit_client and update REGISTERED_CLIENT_CONSTRUCTORS"
    );
}

#[test]
fn tikv_driver_propagates_config_store_limit() {
    let prev = tidb_base::config::get_global_config();
    struct Restore(tidb_base::config::Config);
    impl Drop for Restore {
        fn drop(&mut self) {
            let old = self.0.clone();
            tidb_base::config::update_global_config(|c| *c = old);
        }
    }
    let _guard = Restore((**prev).clone());

    tidb_base::config::update_global_config(|c| c.tikv_client.store_limit = 64);
    let driver = TiKVDriver::from_global_defaults_with_options([]);
    assert_eq!(driver.build_tikv_client_config().store_limit, 64);

    // Negative config values clamp cleanly to 0 (unlimited).
    tidb_base::config::update_global_config(|c| c.tikv_client.store_limit = -10);
    let driver = TiKVDriver::from_global_defaults_with_options([]);
    assert_eq!(driver.build_tikv_client_config().store_limit, 0);
}
