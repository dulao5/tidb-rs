//! go-file: pkg/util/stmtsummary/v2/logger.go
//!
//! Rotating JSON Lines file storage for persistent statements summary v2 (`D14.3` Part 2,
//! Slice V2-1). Reuses `tidb-log::sink::RotatingFileSink` (uncompressed lumberjack rotation)
//! with Go-identical log messages and fallback semantics.

use std::io;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::config::ZaplogFileLogConfig;
use tidb_base::gostd::time as gotime;
use tidb_log::sink::{LogSink, RotatingFileSink};

use super::record::StmtRecord;

/// Go `pingcap/log.defaultLogMaxSize` (300 MiB) when `FileMaxSize == 0`.
const PINGCAP_LOG_DEFAULT_MAX_SIZE_MB: u64 = 300;

/// Static file-rotation configuration for persistent statements summary v2
/// (matching Go `stmtsummaryv2.Config`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StmtLogConfig {
    pub filename: String,
    pub file_max_size: isize,
    pub file_max_days: isize,
    pub file_max_backups: isize,
}

/// Snapshot of a statements-summary window handed to [`StmtStorage::persist`].
pub struct PersistWindow<'a> {
    pub begin: gotime::Time,
    pub records: &'a [Arc<Mutex<StmtRecord>>],
    pub evicted_other: &'a Mutex<StmtRecord>,
}

/// Storage backend trait for persisting rotated statements-summary windows (`stmtStorage`).
pub trait StmtStorage: Send + Sync {
    // glue: interface method of stmtStorage
    fn persist(&self, window: &PersistWindow<'_>, end: gotime::Time);
    // glue: interface method of stmtStorage
    fn sync(&self) -> io::Result<()>;
}

/// No-op sink used when logger initialization fails (matching Go `zap.NewNop()`).
struct NopSink;

impl LogSink for NopSink {
    // glue: LogSink impl for NopSink
    fn write_entry(&self, _data: &[u8]) -> io::Result<()> {
        Ok(())
    }

    // glue: LogSink impl for NopSink
    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

/// Encoder emitting `<json>\n` without unified-log prefixes (`stmtLogEncoder`).
pub struct StmtLogEncoder;

impl StmtLogEncoder {
    /// Appends the raw JSON message followed by `\n`.
    // go: stmtLogEncoder.EncodeEntry L1
    pub fn encode_entry(msg: &[u8], out: &mut Vec<u8>) {
        out.reserve(msg.len() + 1);
        out.extend_from_slice(msg);
        out.push(b'\n');
    }
}

/// File-backed JSON Lines storage using [`RotatingFileSink`] (`stmtLogStorage`).
pub struct StmtLogStorage {
    sink: Arc<dyn LogSink>,
}

impl StmtLogStorage {
    /// Creates a new `StmtLogStorage` from `StmtLogConfig`.
    ///
    /// - `file_max_size == 0`: uses Go `pingcap/log` default (`300 MiB`).
    /// - `file_max_size < 0`: matches Go `lumberjack.Write` rejecting every write (`writeLen >
    ///   l.max()`) before creating/writing/rotating by degrading to `NopSink`.
    /// - On initialization error, logs Go-exact `ERROR "failed to init logger"` and degrades to a
    ///   no-op sink so server startup is never blocked.
    // go: newStmtLogStorage L2 (uses tidb-log RotatingFileSink instead of pingcap/log zapcore)
    pub fn new(cfg: &StmtLogConfig) -> Self {
        if cfg.file_max_size < 0 {
            return Self {
                sink: Arc::new(NopSink),
            };
        }
        let max_mb = if cfg.file_max_size == 0 {
            PINGCAP_LOG_DEFAULT_MAX_SIZE_MB
        } else {
            cfg.file_max_size as u64
        };
        let max_bytes = max_mb.saturating_mul(1024 * 1024);
        Self::new_with_max_bytes(cfg, max_bytes)
    }

    /// Constructor accepting an explicit byte rotation threshold (used by rotation tests).
    // glue: byte-level rotation threshold constructor for tests
    pub fn new_with_max_bytes(cfg: &StmtLogConfig, max_bytes: u64) -> Self {
        let file_cfg = ZaplogFileLogConfig {
            filename: cfg.filename.clone(),
            max_size: cfg.file_max_size,
            max_days: cfg.file_max_days,
            max_backups: cfg.file_max_backups,
            compression: String::new(),
            ..ZaplogFileLogConfig::default()
        };
        match RotatingFileSink::new_with_max_bytes(&file_cfg, max_bytes, 0) {
            Ok(sink) => Self {
                sink: Arc::new(sink),
            },
            Err(err) => {
                tidb_base::log_error!(
                    "failed to init logger",
                    "error" => &err,
                );
                Self {
                    sink: Arc::new(NopSink),
                }
            }
        }
    }

    /// Constructs a storage backed by an injected [`LogSink`] (tests).
    // glue: test constructor with custom sink
    #[cfg(test)]
    pub(crate) fn with_sink(sink: Arc<dyn LogSink>) -> Self {
        Self { sink }
    }

    /// Serializes a single `StmtRecord` as compact JSON matching Go `encoding/json.Marshal`
    /// byte-for-byte and writes one `\n`-terminated line.
    // go: stmtLogStorage.log L1
    pub fn log(&self, record: &StmtRecord) {
        match record.marshal_go_json() {
            Ok(json) => self.write_json_line(&json),
            Err(err) => {
                let err_str = err.to_string();
                tidb_base::log_warn!(
                    "failed to marshal statement summary",
                    "error" => err_str.as_str(),
                );
            }
        }
    }

    // glue: writes pre-serialized JSON bytes outside record locks
    fn write_json_line(&self, json: &[u8]) {
        let mut line = Vec::with_capacity(json.len() + 1);
        StmtLogEncoder::encode_entry(json, &mut line);
        let _ = self.sink.write_entry(&line);
    }

    /// Persists all records in `window` plus the evicted summary row if `exec_count > 0`.
    ///
    /// Serializes each record to JSON bytes while holding `record.lock()`, then releases the lock
    /// before writing to disk so slow I/O or file rotation cannot stall concurrent readers/writers.
    // go: stmtLogStorage.persist L1
    pub fn persist_window(&self, window: &PersistWindow<'_>, end: gotime::Time) {
        let begin_sec = window.begin.unix();
        let end_sec = end.unix();
        for rec_arc in window.records {
            let encoded = {
                let mut r = rec_arc.lock();
                r.begin = begin_sec;
                r.end = end_sec;
                r.marshal_go_json()
            };
            match encoded {
                Ok(json) => self.write_json_line(&json),
                Err(err) => {
                    let err_str = err.to_string();
                    tidb_base::log_warn!(
                        "failed to marshal statement summary",
                        "error" => err_str.as_str(),
                    );
                }
            }
        }

        let evicted_encoded = {
            let mut other = window.evicted_other.lock();
            if other.exec_count > 0 {
                other.begin = begin_sec;
                other.end = end_sec;
                Some(other.marshal_go_json())
            } else {
                None
            }
        };
        if let Some(encoded) = evicted_encoded {
            match encoded {
                Ok(json) => self.write_json_line(&json),
                Err(err) => {
                    let err_str = err.to_string();
                    tidb_base::log_warn!(
                        "failed to marshal statement summary",
                        "error" => err_str.as_str(),
                    );
                }
            }
        }
    }

    /// Flushes and syncs the underlying rotating file sink (`stmtLogStorage.sync`).
    // go: stmtLogStorage.sync L1
    pub fn sync_storage(&self) -> io::Result<()> {
        self.sink.sync()
    }
}

impl StmtStorage for StmtLogStorage {
    // glue: StmtStorage trait dispatch to StmtLogStorage::persist_window
    fn persist(&self, window: &PersistWindow<'_>, end: gotime::Time) {
        self.persist_window(window, end);
    }

    // glue: StmtStorage trait dispatch to StmtLogStorage::sync_storage
    fn sync(&self) -> io::Result<()> {
        self.sync_storage()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tidb_log::sink::MemorySink;

    use super::*;
    use crate::stmtsummary::v2::record::test_helpers::{
        generate_stmt_exec_info_for_test, new_test_stmt_ctx,
    };

    #[test]
    fn stmt_log_storage_persists_records_and_evicted_as_jsonl() {
        let mem = MemorySink::new();
        let storage = StmtLogStorage::with_sink(Arc::clone(&mem) as Arc<dyn LogSink>);

        let sc = new_test_stmt_ctx();
        let info1 = generate_stmt_exec_info_for_test("d1", &sc);
        let mut r1 = StmtRecord::new(&info1);
        r1.add(&info1);

        let info2 = generate_stmt_exec_info_for_test("evicted", &sc);
        let mut evicted = StmtRecord::new(&info2);
        evicted.add(&info2);

        let records = vec![Arc::new(Mutex::new(r1))];
        let evicted_lock = Mutex::new(evicted);
        let win = PersistWindow {
            begin: gotime::unix(1000, 0),
            records: &records,
            evicted_other: &evicted_lock,
        };
        storage.persist(&win, gotime::unix(2800, 0));
        storage.sync().unwrap();

        let text = mem.snapshot_string();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);

        let dec1: StmtRecord = serde_json::from_str(lines[0]).unwrap();
        let dec2: StmtRecord = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(dec1.digest, "d1");
        assert_eq!(dec1.begin, 1000);
        assert_eq!(dec1.end, 2800);
        assert_eq!(dec2.digest, "evicted");
        assert_eq!(dec2.begin, 1000);
        assert_eq!(dec2.end, 2800);
    }

    #[test]
    fn stmt_log_storage_rotates_files_with_lumberjack_naming_and_syncs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tidb-statements.log");
        let cfg = StmtLogConfig {
            filename: path.to_string_lossy().into_owned(),
            file_max_size: 1,
            file_max_days: 3,
            file_max_backups: 5,
        };
        // Small 200-byte threshold so two records trigger rotation immediately.
        let storage = StmtLogStorage::new_with_max_bytes(&cfg, 200);

        let sc = new_test_stmt_ctx();
        let info = generate_stmt_exec_info_for_test("rot_digest", &sc);
        let mut r = StmtRecord::new(&info);
        r.add(&info);

        storage.log(&r);
        storage.log(&r);
        storage.sync().unwrap();

        let mut names: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(
            names.len(),
            2,
            "expected active + 1 rotated file: {names:?}"
        );
        assert!(names.contains(&"tidb-statements.log".to_owned()));
        let backup = names
            .iter()
            .find(|n| n.as_str() != "tidb-statements.log")
            .unwrap();
        assert!(
            backup.starts_with("tidb-statements-") && backup.ends_with(".log"),
            "unexpected backup name: {backup}"
        );
    }

    #[test]
    fn stmt_log_storage_falls_back_to_nop_when_path_is_directory() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = StmtLogConfig {
            filename: dir.path().to_string_lossy().into_owned(),
            file_max_size: 64,
            file_max_days: 3,
            file_max_backups: 0,
        };
        // Passing a directory fails sink creation and must degrade cleanly to NopSink.
        let storage = StmtLogStorage::new(&cfg);
        let sc = new_test_stmt_ctx();
        let info = generate_stmt_exec_info_for_test("nop_digest", &sc);
        let r = StmtRecord::new(&info);
        storage.log(&r);
        storage.sync().unwrap();
    }

    #[test]
    fn stmt_log_storage_zero_uses_300mb_default_and_negative_drops_writes() {
        let dir = tempfile::tempdir().unwrap();
        let zero_path = dir.path().join("zero.log");
        let zero_storage = StmtLogStorage::new(&StmtLogConfig {
            filename: zero_path.to_string_lossy().into_owned(),
            file_max_size: 0,
            file_max_days: 3,
            file_max_backups: 0,
        });
        let sc = new_test_stmt_ctx();
        let info = generate_stmt_exec_info_for_test("zero_digest", &sc);
        let r = StmtRecord::new(&info);
        zero_storage.log(&r);
        zero_storage.sync().unwrap();
        assert!(zero_path.exists());
        assert!(!fs::read_to_string(&zero_path).unwrap().is_empty());

        let neg_path = dir.path().join("neg.log");
        let neg_storage = StmtLogStorage::new(&StmtLogConfig {
            filename: neg_path.to_string_lossy().into_owned(),
            file_max_size: -1,
            file_max_days: 3,
            file_max_backups: 0,
        });
        neg_storage.log(&r);
        neg_storage.sync().unwrap();
        assert!(!neg_path.exists());
    }
}
