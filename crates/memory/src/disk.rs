//! go-file: pkg/util/disk/tempDir.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/disk` (`tempDir.go` and `tracker.go`, block D00.3, ported
//! whole into its lowest user `tidb-memory`, N0 rank 1): temporary spill directory creation,
//! exclusive `_dir.lock` file lock, asynchronous stale-file cleanup, and disk tracker aliases.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use tidb_base::Error;

/// Disk usage tracker alias (Go `pkg/util/disk/tracker.go`: `type Tracker = memory.Tracker`).
pub type Tracker = crate::tracker::Tracker;

/// Convenience alias for callers distinguishing disk trackers from memory trackers.
pub type DiskTracker = crate::tracker::Tracker;

/// Creates a disk tracker (`bytes_limit <= 0` means unlimited).
// glue: Go `disk.NewTracker = memory.NewTracker` (pkg/util/disk/tracker.go)
pub fn new_tracker(label: isize, bytes_limit: i64) -> Arc<Tracker> {
    crate::tracker::new_tracker(label, bytes_limit)
}

/// Creates a global disk tracker (`is_global = true`, `bytes_limit <= 0` means unlimited).
// glue: Go `disk.NewGlobalTrcaker = memory.NewGlobalTracker` (pkg/util/disk/tracker.go)
pub fn new_global_tracker(label: isize, bytes_limit: i64) -> Arc<Tracker> {
    crate::tracker::new_global_tracker(label, bytes_limit)
}

const LOCK_FILE: &str = "_dir.lock";
const RECORD_DIR: &str = "record";

/// Process-wide handle holding the exclusive lock on `<temp_storage_path>/_dir.lock`.
static TEMP_DIR_LOCK: LazyLock<Mutex<Option<File>>> = LazyLock::new(|| Mutex::new(None));

/// Single-flight gate serializing concurrent `check_and_init_temp_dir` calls.
static INIT_SINGLEFLIGHT: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// Checks whether the configured temporary storage directory exists; if not, initializes it.
// go: CheckAndInitTempDir L1
pub fn check_and_init_temp_dir() -> Result<(), Error> {
    let _guard = INIT_SINGLEFLIGHT.lock();
    if !check_temp_dir_exist() {
        tidb_base::log_info!("Tmp-storage-path not found. Try to initialize TempDir.");
        initialize_temp_dir()?;
    }
    Ok(())
}

/// Returns whether the configured `temp_storage_path` currently exists on disk.
// go: checkTempDirExist L1
pub fn check_temp_dir_exist() -> bool {
    let temp_dir = tidb_base::config::get_global_config()
        .temp_storage_path
        .clone();
    fs::metadata(&temp_dir).is_ok()
}

/// Initializes the configured temporary storage directory: creates it with mode `0750` if
/// missing, acquires an exclusive non-blocking lock on `_dir.lock`, and spawns a background
/// thread to remove any stale files/subdirectories other than `_dir.lock` and `record`.
// go: InitializeTempDir L2 (cleans any stale entry beyond _dir.lock/record rather than only when len(subDirs) > 2)
pub fn initialize_temp_dir() -> Result<(), Error> {
    let temp_dir = tidb_base::config::get_global_config()
        .temp_storage_path
        .clone();
    let lock = initialize_temp_dir_at(Path::new(&temp_dir))?;
    *TEMP_DIR_LOCK.lock() = Some(lock);
    Ok(())
}

/// Releases the global `_dir.lock` file handle when exiting TiDB.
// go: CleanUp L1
pub fn cleanup() {
    let lock = TEMP_DIR_LOCK.lock().take();
    if let Some(file) = lock {
        if let Err(err) = file.unlock() {
            tidb_base::terror::log(Some(&Error::plain(err.to_string())));
        }
        drop(file);
    }
}

/// Checks whether `path` exists; if not, creates it recursively with mode `0750`.
// go: CheckAndCreateDir L1
pub fn check_and_create_dir(path: &Path) -> Result<(), Error> {
    if fs::metadata(path).is_err() {
        create_dir_all_0750(path).map_err(|e| Error::plain(e.to_string()))?;
    }
    Ok(())
}

/// Core directory initialization returning the acquired exclusive lock handle (factored out so
/// unit tests can isolate locks without racing on `TEMP_DIR_LOCK`).
// go-part: InitializeTempDir (directory creation, _dir.lock acquisition, background stale cleanup)
fn initialize_temp_dir_at(temp_dir: &Path) -> Result<File, Error> {
    let temp_dir_str = temp_dir.to_string_lossy();
    if fs::metadata(temp_dir).is_err() {
        create_dir_all_0750(temp_dir).map_err(|e| Error::plain(e.to_string()))?;
    }

    let lock_path = temp_dir.join(LOCK_FILE);
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|err| {
            let err_str = err.to_string();
            tidb_base::log_error!(
                "Failed to acquire exclusive lock on the temporary storage dir.",
                "TempStoragePath" => temp_dir_str.as_ref(),
                "error" => err_str.as_str(),
            );
            Error::plain(err_str)
        })?;

    if let Err(err) = lock_file.try_lock() {
        return match err {
            TryLockError::WouldBlock => {
                tidb_base::log_error!(
                    "The current temporary storage dir has been occupied by another instance, check tmp-storage-path config and make sure they are different.",
                    "TempStoragePath" => temp_dir_str.as_ref(),
                    "error" => "lock is held",
                );
                Err(Error::plain(format!(
                    "temporary storage dir {temp_dir_str} is occupied by another instance: lock is held"
                )))
            }
            TryLockError::Error(io_err) => {
                let err_str = io_err.to_string();
                tidb_base::log_error!(
                    "Failed to acquire exclusive lock on the temporary storage dir.",
                    "TempStoragePath" => temp_dir_str.as_ref(),
                    "error" => err_str.as_str(),
                );
                Err(Error::plain(err_str))
            }
        };
    }

    let entries = fs::read_dir(temp_dir).map_err(|e| Error::plain(e.to_string()))?;
    let mut stale: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| Error::plain(e.to_string()))?;
        let name = entry.file_name();
        if name == LOCK_FILE || name == RECORD_DIR {
            continue;
        }
        stale.push(entry.path());
    }

    if !stale.is_empty() {
        let spawn_res = std::thread::Builder::new()
            .name("tidb-tempdir-cleanup".to_owned())
            .spawn(move || {
                for path in stale {
                    if let Err(err) = remove_all(&path) {
                        let path_str = path.to_string_lossy();
                        let err_str = err.to_string();
                        tidb_base::log_warn!(
                            "Remove temporary file error",
                            "tempStorageSubDir" => path_str.as_ref(),
                            "error" => err_str.as_str(),
                        );
                    }
                }
            });
        if let Err(err) = spawn_res {
            let err_str = err.to_string();
            tidb_base::log_warn!(
                "Failed to spawn temporary file cleanup thread",
                "TempStoragePath" => temp_dir_str.as_ref(),
                "error" => err_str.as_str(),
            );
        }
    }

    Ok(lock_file)
}

// glue: os.MkdirAll(path, 0750) with Unix mode 0o750
fn create_dir_all_0750(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o750);
    }
    builder.create(path)
}

// glue: os.RemoveAll handling files, directories, symlinks, and NotFound
fn remove_all(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    /// Serializes tests that mutate process-global `Config::temp_storage_path` / `TEMP_DIR_LOCK`.
    static GLOBAL_DISK_TEST_MU: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

    fn unique_test_dir(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "tidb-rs-disk-test-{tag}-{}-{nanos}",
            std::process::id()
        ))
    }

    #[test]
    fn initialize_temp_dir_permissions_lock_conflict_and_stale_cleanup() {
        let dir = unique_test_dir("init-lock-cleanup");
        let _ = fs::remove_dir_all(&dir);

        // First create directory with 0750 permissions and acquire lock.
        let lock1 = initialize_temp_dir_at(&dir).expect("first init succeeds");
        assert!(dir.join(LOCK_FILE).exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&dir).expect("stat dir").permissions().mode() & 0o777;
            // Under default umask 0022, 0o750 & !0o022 == 0o750; ensure no world bits and no group write.
            assert_eq!(mode & 0o027, 0, "unexpected permissive mode: {mode:#o}");
            assert_eq!(mode & 0o700, 0o700, "owner rwx missing: {mode:#o}");
        }

        // A second instance attempting to lock the same dir must be rejected.
        let err = initialize_temp_dir_at(&dir).expect_err("second lock must fail");
        assert!(
            err.to_string().contains("occupied by another instance"),
            "unexpected error: {err}"
        );

        // Release first lock so a subsequent init can take over and clean stale entries.
        lock1.unlock().expect("unlock");
        drop(lock1);

        // Plant a `record` dir (must be preserved), a stale file, and a stale subdir (must be removed).
        let record_dir = dir.join(RECORD_DIR);
        let record_file = record_dir.join("keep.txt");
        fs::create_dir_all(&record_dir).expect("create record");
        fs::write(&record_file, b"keep").expect("write record/keep.txt");

        let stale_file = dir.join("chunk_in_disk_stale.tmp");
        let stale_subdir = dir.join("old_spill_subdir");
        fs::write(&stale_file, b"stale").expect("write stale file");
        fs::create_dir_all(&stale_subdir).expect("create stale subdir");
        fs::write(stale_subdir.join("nested.tmp"), b"nested").expect("write nested");

        let lock2 = initialize_temp_dir_at(&dir).expect("re-init succeeds after unlock");

        // Wait up to 2s for background cleanup thread to remove stale entries.
        let deadline = Instant::now() + Duration::from_secs(2);
        while (stale_file.exists() || stale_subdir.exists()) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!stale_file.exists(), "stale file should be removed");
        assert!(!stale_subdir.exists(), "stale subdir should be removed");
        assert!(dir.join(LOCK_FILE).exists(), "_dir.lock must be kept");
        assert!(record_file.exists(), "record/ must be kept");

        lock2.unlock().expect("unlock2");
        drop(lock2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn check_and_init_and_cleanup_global_temp_dir() {
        let _test_guard = GLOBAL_DISK_TEST_MU.lock();
        let dir = unique_test_dir("global-lifecycle");
        let _ = fs::remove_dir_all(&dir);

        let prev_cfg = tidb_base::config::get_global_config_arc();
        tidb_base::config::update_global_config(|cfg| {
            cfg.temp_storage_path = dir.to_string_lossy().into_owned();
        });

        assert!(!check_temp_dir_exist());
        check_and_init_temp_dir().expect("check_and_init creates and locks dir");
        assert!(check_temp_dir_exist());

        // While global lock is held, a second direct lock fails.
        assert!(initialize_temp_dir_at(&dir).is_err());

        // CleanUp releases the lock so another instance can acquire it.
        cleanup();
        let lock = initialize_temp_dir_at(&dir).expect("lock acquirable after cleanup");
        lock.unlock().expect("unlock");
        drop(lock);

        // CheckAndCreateDir creates missing nested directory.
        let nested = dir.join("a/b/c");
        check_and_create_dir(&nested).expect("check_and_create_dir");
        assert!(nested.is_dir());

        tidb_base::config::store_global_config(prev_cfg);
        let _ = fs::remove_dir_all(&dir);
    }
}
