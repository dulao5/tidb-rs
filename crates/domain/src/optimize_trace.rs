//! go-file: pkg/domain/optimize_trace.go
//! go-file: pkg/domain/plan_replayer.go
//!
//! Optimizer trace dump directory (`GetOptimizerTraceDirName`) and periodic dump-file GC
//! (`DumpFileGcChecker`, mirroring `pkg/domain/plan_replayer.go:47-134` for optimizer trace
//! files: scans `paths` every 10 minutes and removes files whose filename `<unix_nano>`
//! timestamp is older than 1 hour).

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Interval between dump-file GC passes (`pkg/session/tidb.go`: `dumpFileGcLease = 10 * time.Minute`).
pub const DUMP_FILE_GC_LEASE: Duration = Duration::from_secs(10 * 60);

/// Default retention window for dump files (`pkg/domain/domain.go`: `gcDurationDefault = time.Hour`).
pub const DUMP_FILE_GC_DURATION_DEFAULT: Duration = Duration::from_secs(60 * 60);

/// `GetOptimizerTraceDirName` returns optimizer trace directory path.
/// The path is related to the process id.
// go: GetOptimizerTraceDirName L1
pub fn get_optimizer_trace_dir_name() -> PathBuf {
    std::env::temp_dir()
        .join("optimizer_trace")
        .join(std::process::id().to_string())
}

/// Parses the `<unix_nano>` timestamp embedded between the last `_` and last `.` of a dump
/// filename (matching `pkg/domain/plan_replayer.go:55-69` `parseTime`).
// glue: pkg/domain/plan_replayer.go parseTime
pub fn parse_dump_file_time(s: &str) -> Result<i64, String> {
    let Some(start_idx) = s.rfind('_') else {
        return Err(format!("failed to parse the file :{s}"));
    };
    let Some(end_idx) = s.rfind('.') else {
        return Err(format!("failed to parse the file :{s}"));
    };
    if end_idx <= start_idx + 1 {
        return Err(format!("failed to parse the file :{s}"));
    }
    s[start_idx + 1..end_idx]
        .parse::<i64>()
        .map_err(|_| format!("failed to parse the file :{s}"))
}

/// Periodic dump-file garbage collector accepting an extensible list of dump directories
/// (matching Go `dumpFileGcChecker`, `pkg/domain/plan_replayer.go:47-134`).
// glue: pkg/domain/plan_replayer.go dumpFileGcChecker (trace dump directory GC)
#[derive(Debug, Clone)]
pub struct DumpFileGcChecker {
    paths: Vec<PathBuf>,
}

impl DumpFileGcChecker {
    /// Creates a checker covering the given dump directories.
    // glue: constructor for DumpFileGcChecker
    pub fn new(paths: Vec<PathBuf>) -> Self {
        Self { paths }
    }

    /// Scans all configured directories and removes dump files whose embedded timestamp is
    /// at or before `now - gc_duration_default`.
    // go: dumpFileGcChecker.GCDumpFiles L2 (M-LOCK: immutable paths Vec; M-CTX: optimizer trace directories only)
    pub fn gc_dump_files(&self, gc_duration_default: Duration) {
        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
            .unwrap_or(0);
        self.gc_dump_files_at(now_nanos, gc_duration_default);
    }

    /// Deterministic GC pass at `now_nanos` (Unix nanoseconds), exposed for unit tests.
    // glue: deterministic clock helper for gc_dump_files
    pub fn gc_dump_files_at(&self, now_nanos: i64, gc_duration_default: Duration) {
        let dur_nanos = gc_duration_default.as_nanos().min(i64::MAX as u128) as i64;
        let gc_target = now_nanos.saturating_sub(dur_nanos);
        for path in &self.paths {
            gc_dump_files_by_path(path, gc_target);
        }
    }
}

// go: dumpFileGcChecker.gcDumpFilesByPath L1
fn gc_dump_files_by_path(path: &Path, gc_target_nanos: i64) {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
        Err(err) => {
            let path_str = path.display().to_string();
            let err_str = err.to_string();
            tidb_base::log_warn!(
                "open dump file directory failed",
                "category" => "dumpFileGcChecker",
                "path" => path_str.as_str(),
                "error" => err_str.as_str()
            );
            return;
        }
    };

    for entry in entries {
        let entry = match entry {
            Ok(e) => e,
            Err(err) => {
                let err_str = err.to_string();
                tidb_base::log_warn!(
                    "read dump file directory entry failed",
                    "category" => "dumpFileGcChecker",
                    "error" => err_str.as_str()
                );
                continue;
            }
        };
        let file_name_os = entry.file_name();
        let Some(file_name) = file_name_os.to_str() else {
            continue;
        };
        let create_time = match parse_dump_file_time(file_name) {
            Ok(ts) => ts,
            Err(err) => {
                tidb_base::log_warn!(
                    "parseTime failed",
                    "category" => "dumpFileGcChecker",
                    "filename" => file_name,
                    "error" => err.as_str()
                );
                continue;
            }
        };
        if create_time <= gc_target_nanos {
            let full_path = path.join(&file_name_os);
            if let Err(err) = std::fs::remove_file(&full_path) {
                let err_str = err.to_string();
                tidb_base::log_warn!(
                    "remove file failed",
                    "category" => "dumpFileGcChecker",
                    "filename" => file_name,
                    "error" => err_str.as_str()
                );
                continue;
            }
            tidb_base::log_info!(
                "dumpFileGcChecker successful",
                "filename" => file_name
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optimizer_trace_dir_matches_go_layout() {
        let dir = get_optimizer_trace_dir_name();
        let expected = std::env::temp_dir()
            .join("optimizer_trace")
            .join(std::process::id().to_string());
        assert_eq!(dir, expected);
    }

    #[test]
    fn parse_dump_file_time_edge_cases() {
        assert_eq!(
            parse_dump_file_time("optimizer_trace_abc_1700000000000000000.zip").unwrap(),
            1_700_000_000_000_000_000
        );
        // Base64 URL-safe keys may contain `_` before the trailing `_<unix_nano>.zip`.
        assert_eq!(
            parse_dump_file_time("optimizer_trace_a_b-c==_42.zip").unwrap(),
            42
        );
        assert!(parse_dump_file_time("no_dot_123").is_err());
        assert!(parse_dump_file_time("nounderscore.zip").is_err());
        assert!(parse_dump_file_time("dot.before_underscore").is_err());
        assert!(parse_dump_file_time("optimizer_trace_empty_.zip").is_err());
        assert!(parse_dump_file_time("optimizer_trace_abc_notnum.zip").is_err());
    }

    #[test]
    fn gc_removes_expired_and_keeps_fresh_and_unparseable() {
        let dir = std::env::temp_dir().join(format!(
            "tidb_rs_dump_gc_test_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let now_nanos: i64 = 10_000_000_000_000_000;
        let one_hour_nanos: i64 = 3_600_000_000_000;
        let expired_exact = dir.join(format!(
            "optimizer_trace_exp1_{}.zip",
            now_nanos - one_hour_nanos
        ));
        let expired_old = dir.join(format!(
            "optimizer_trace_exp2_{}.zip",
            now_nanos - one_hour_nanos - 1
        ));
        let fresh = dir.join(format!(
            "optimizer_trace_fresh_{}.zip",
            now_nanos - one_hour_nanos + 1
        ));
        let ignored = dir.join("unrelated.txt");

        for p in [&expired_exact, &expired_old, &fresh, &ignored] {
            std::fs::write(p, b"zip").unwrap();
        }

        let checker = DumpFileGcChecker::new(vec![dir.clone(), dir.join("nonexistent_subdir")]);
        checker.gc_dump_files_at(now_nanos, DUMP_FILE_GC_DURATION_DEFAULT);

        assert!(!expired_exact.exists());
        assert!(!expired_old.exists());
        assert!(fresh.exists());
        assert!(ignored.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
