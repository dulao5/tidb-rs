//! The dedicated logger of the slow query log (`logutil.SlowQueryLogger`): a copy of the
//! main log configuration whose file is `log.slow-query-file`, at the default level, with an
//! encoder that writes only `# Time: <RFC3339Nano>` and the message.
//!
//! go-file: pkg/util/logutil/slow_query_logger.go

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::config::LogConfig;
use tidb_base::gostd::time::Time;
use tidb_base::structured_log::LogLevel;

use crate::sink::{self, LogSink};

/// The slow query logger: its sink (the file of `log.slow-query-file`, or the main log's
/// when that is empty) and its level (always the default level: the slow log decides by
/// execution duration whether to write, not by the global log level).
pub struct SlowQueryLogger {
    sink: Arc<dyn LogSink>,
    level: LogLevel,
}

impl SlowQueryLogger {
    /// `SlowQueryLogger.Warn(msg)`: encodes the entry with [`SlowLogEncoder`] and writes it
    /// (the logger's level is the default, so a warning is always enabled).
    // glue: zap.Logger.Warn of the slow query logger (level check, encode, write)
    pub fn warn(&self, msg: &str) {
        if (LogLevel::Warn as u8) < (self.level as u8) {
            return;
        }
        let mut buf = Vec::with_capacity(msg.len() + 48);
        SlowLogEncoder::encode_entry(&tidb_base::gostd::time::now(), msg, &mut buf);
        let _ = self.sink.write_entry(&buf);
    }

    /// The sink the logger writes to.
    // glue: accessor
    pub fn sink(&self) -> &Arc<dyn LogSink> {
        &self.sink
    }

    /// A logger over `sink` at the default level (tests).
    // glue: test constructor with an injected sink
    pub fn with_sink(sink: Arc<dyn LogSink>) -> SlowQueryLogger {
        SlowQueryLogger {
            sink,
            level: LogLevel::Info,
        }
    }
}

/// Creates the slow query logger. Go opens the file through a second `log.InitLogger`; here a
/// slow log file that is the main log file shares the main log's sink (one writer per file,
/// so rotation and buffering are not done twice on one file).
// go: newSlowQueryLogger L2 (shares the main sink when the slow log file is the main log file)
pub(crate) fn new_slow_query_logger(
    cfg: &LogConfig,
    main_sink: &Arc<dyn LogSink>,
) -> Result<SlowQueryLogger, Error> {
    // create the slow query logger
    let sq_cfg = new_slow_query_log_config(cfg);
    let level = LogLevel::parse_level(&sq_cfg.level)?;
    let sink = if sq_cfg.file.filename == cfg.file.filename {
        Arc::clone(main_sink)
    } else {
        sink::build_sink(&sq_cfg.file, sq_cfg.timeout)?
    };
    // replace 2018-12-19-unified-log-format text encoder with slow log encoder
    Ok(SlowQueryLogger { sink, level })
}

/// The configuration of the slow query logger.
// go: newSlowQueryLogConfig L1
pub fn new_slow_query_log_config(cfg: &LogConfig) -> LogConfig {
    // copy the global log config to slow log config
    // if the filename of slow log config is empty, slow log will behave the same as global log.
    let mut sq_config = cfg.clone();
    // level of the global log config doesn't affect the slow query logger which determines whether to
    // log by execution duration.
    sq_config.level = LogConfig::default().level;
    if !cfg.slow_query_file.is_empty() {
        sq_config.file = cfg.file.clone();
        sq_config.file.filename = cfg.slow_query_file.clone();
    }
    sq_config
}

/// The encoder of the slow query logger: `# Time: <entry time>` and the message, each on its
/// own line; the fields are dropped.
pub struct SlowLogEncoder;

impl SlowLogEncoder {
    /// `EncodeEntry`: the time in `SlowLogTimeFormat` (`time.RFC3339Nano`, the entry's local
    /// time zone) and the message.
    // go: slowLogEncoder.EncodeEntry L1
    pub fn encode_entry(time: &Time, msg: &str, b: &mut Vec<u8>) {
        b.extend_from_slice(b"# Time: ");
        time.append_format_rfc3339_nano(b);
        b.push(b'\n');
        b.extend_from_slice(msg.as_bytes());
        b.push(b'\n');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_query_log_config_copies_the_main_config() {
        let mut cfg = LogConfig {
            level: "error".to_owned(),
            ..Default::default()
        };
        cfg.file.filename = "tidb.log".to_owned();
        cfg.file.max_size = 7;
        let sq = new_slow_query_log_config(&cfg);
        assert_eq!(sq.level, LogConfig::default().level);
        assert_eq!(sq.file.filename, "tidb.log");
        cfg.slow_query_file = "tidb-slow.log".to_owned();
        let sq = new_slow_query_log_config(&cfg);
        assert_eq!(sq.file.filename, "tidb-slow.log");
        assert_eq!(sq.file.max_size, 7);
    }

    #[test]
    fn slow_log_encoder_writes_time_and_message() {
        // 2019-04-28T15:24:04.309074+08:00
        let loc = tidb_base::gostd::time::fixed_zone("", 8 * 3600);
        let t = tidb_base::gostd::time::unix(1_556_436_244, 309_074_000).in_loc(&loc);
        let mut b = Vec::new();
        SlowLogEncoder::encode_entry(&t, "# Txn_start_ts: 1\nselect 1;", &mut b);
        assert_eq!(
            String::from_utf8(b).unwrap(),
            "# Time: 2019-04-28T15:24:04.309074+08:00\n# Txn_start_ts: 1\nselect 1;\n"
        );
        let utc =
            tidb_base::gostd::time::unix(1_556_436_244, 0).in_loc(&tidb_base::gostd::time::utc());
        let mut b = Vec::new();
        SlowLogEncoder::encode_entry(&utc, "m", &mut b);
        assert_eq!(
            String::from_utf8(b).unwrap(),
            "# Time: 2019-04-28T07:24:04Z\nm\n"
        );
    }

    #[test]
    fn slow_query_logger_warn_uses_local_timezone() {
        use std::sync::Mutex;

        struct CaptureSink(Mutex<Vec<u8>>);
        impl LogSink for CaptureSink {
            fn write_entry(&self, bytes: &[u8]) -> std::io::Result<()> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(())
            }
            fn sync(&self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let sink = Arc::new(CaptureSink(Mutex::new(Vec::new())));
        let logger = SlowQueryLogger::with_sink(sink.clone());
        let before = tidb_base::gostd::time::now();
        logger.warn("# Query_time: 0.1\nselect 1;");
        let raw = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
        let first_line = raw.lines().next().expect("time header line");
        assert!(
            first_line.starts_with("# Time: "),
            "unexpected header: {first_line}"
        );
        let (_, expected_offset) = before.zone();
        if expected_offset == 0 {
            assert!(
                first_line.ends_with('Z'),
                "expected UTC 'Z' suffix in {first_line}"
            );
        } else {
            let sign = if expected_offset >= 0 { '+' } else { '-' };
            let abs = expected_offset.unsigned_abs();
            let suffix = format!("{sign}{:02}:{:02}", abs / 3600, (abs % 3600) / 60);
            assert!(
                first_line.ends_with(&suffix),
                "expected local TZ suffix {suffix} in {first_line}"
            );
        }
    }
}
