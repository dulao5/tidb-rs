//! Dedicated whole-line `MemorySink` log parity integration test binary for D03.1 Part 2e:
//! - `CompressionStats::stats` unexpected compression algorithm (`DEBUG`,
//!   `"unexpected compression algorithm value"`, `[algorithm=99]`) matching Go `conn.go:2834-2837`
//! - MariaDB Connector/J 2.x non-strict inner sequence mismatch under active compression
//!   (`terror::log` emitting `ErrInvalidSequence` `"invalid sequence, received 1 while expecting 0"`)
//!   matching Go `packetio.go:162-171`.

use std::sync::Arc;

use tidb_base::config::LogConfig;
use tidb_base::{Error, mysql};
use tidb_log::sink::{LogSink, MemorySink};
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::conn::CompressionStats;
use tidb_server::packetio::PacketIO;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::statusvar::Statistics as _;
use tokio::io::AsyncWriteExt;

struct DummyGlobalAccessor;

impl GlobalVarAccessor for DummyGlobalAccessor {
    fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(
        &mut self,
        _name: &str,
        _val: &str,
        _update_local: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(
        &mut self,
        _name: &str,
        _val: &str,
        _comment: &str,
    ) -> Result<(), Error> {
        Ok(())
    }
}

fn normalize_line(line: &str) -> String {
    assert!(
        !line.contains('\n') && !line.contains('\r'),
        "log line must be single-line: {line:?}"
    );
    let Some((level_part, rest)) = line.split_once("] [") else {
        return line.to_owned();
    };
    let Some((caller, tail)) = rest.split_once("] ") else {
        return line.to_owned();
    };
    let Some((file, line_no)) = caller.rsplit_once(':') else {
        return line.to_owned();
    };
    assert!(
        !line_no.is_empty() && line_no.bytes().all(|b| b.is_ascii_digit()),
        "expected numeric caller line in {line:?}"
    );
    format!("{level_part}] [{file}:<LINE>] {tail}")
}

#[tokio::test]
async fn compression_log_parity_whole_line() {
    let sink = MemorySink::new();
    let cfg = LogConfig {
        level: "debug".to_owned(),
        format: "text".to_owned(),
        disable_timestamp: true,
        disable_error_verbose: true,
        ..LogConfig::default()
    };
    tidb_log::init_logger_with_sinks(&cfg, "", Arc::clone(&sink) as Arc<dyn LogSink>, None)
        .expect("init global logger");

    // 1. CompressionStats unexpected algorithm value (Go conn.go:2834-2837).
    let _ = sink.take();
    let mut vars = SessionVars::new(Box::new(DummyGlobalAccessor));
    vars.compression_algorithm = 99;
    let _ = CompressionStats.stats(Some(&vars)).unwrap();
    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(lines.len(), 1, "expected 1 debug log line, got: {lines:?}");
    let normalized = normalize_line(&lines[0]);
    assert_eq!(
        normalized,
        "[DEBUG] [conn.rs:<LINE>] [\"unexpected compression algorithm value\"] [algorithm=99]",
        "unexpected whole-line format: {normalized}"
    );

    // 2. MariaDB Connector/J 2.x non-strict inner sequence mismatch under active compression
    // (Go packetio.go:162-171: `terror.Log(err)` with `ErrInvalidSequence`).
    let _ = sink.take();
    let (server_io, mut client_io) = tokio::io::duplex(4096);
    let wire: &[u8] = &[
        0x0e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0a, 0x00, 0x00, 0x01, 0x03, 0x73, 0x65, 0x6c,
        0x65, 0x63, 0x74, 0x20, 0x31, 0x3b,
    ];
    client_io.write_all(wire).await.unwrap();
    let mut pkt = PacketIO::new(BufferedReadConn::new(server_io));
    pkt.set_compression_algorithm(mysql::CompressionZlib).await;
    let got = pkt.read_packet().await.unwrap();
    assert_eq!(got, b"\x03select 1;");

    let lines: Vec<String> = String::from_utf8(sink.take())
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert!(
        !lines.is_empty(),
        "expected terror::log line for non-strict inner sequence mismatch"
    );
    let norm = normalize_line(&lines[0]);
    assert!(
        norm.starts_with("[ERROR] [")
            && norm.contains("invalid sequence, received 1 while expecting 0"),
        "unexpected MariaDB sequence log line: {norm}"
    );
}
