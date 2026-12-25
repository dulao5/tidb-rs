//! Read-only TiDB-compatible SQL node (prototype). See docs/adr/0001.
//!
//! The MySQL protocol layer is wired to the SQL sessions of `tidb-session`, which read from the
//! TiKV cluster behind `--pd` (see docs/adr/0004-prototype-sql-layer.md).

#![forbid(unsafe_code)]

mod rpc;
mod server_engine;
mod status;

use std::net::IpAddr;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::CommandFactory;
use clap::FromArgMatches;
use clap::Parser;
use clap::parser::ValueSource;
use poc_kv::KvClient;
use poc_session::Factory;
use poc_session::Shared;
use tidb_distsql::DagContext;
use tidb_domain::{ClusterDomainConfig, Domain, ServerInfo};
use tidb_meta::SchemaCache;
use tidb_mysql_protocol::constants::auth_plugin;
use tidb_mysql_protocol::tls::{self, TlsConfig};
use tidb_mysql_protocol::{Credential, Server, ServerConfig};
use tidb_sessionctx::session_mgr::SessionManager;

// Process-wide allocator: jemalloc (A1 / P0 decision D7), the same one the benchmarks use.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(feature = "heap-prof")]
use tidb_prof_conf as _;

#[derive(Debug, Parser)]
#[command(
    name = "tidb-server",
    about = "tidb-rs read-only SQL node (prototype)",
    disable_version_flag = true
)]
struct Args {
    /// Print TiDB version information and exit (`-V` / `--version`).
    #[arg(short = 'V', long = "version")]
    show_version: bool,
    /// Path to TiDB TOML configuration file (`--config`).
    #[arg(long)]
    config: Option<PathBuf>,
    /// Check config file validity and exit (`--config-check`).
    #[arg(long)]
    config_check: bool,
    /// Enforce strict config file checking (`--config-strict`).
    #[arg(long)]
    config_strict: bool,
    /// Keyspace name (`--keyspace-name`).
    #[arg(long, default_value = "")]
    keyspace_name: String,
    /// Address to listen on for MySQL clients.
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Port to listen on (4001 avoids clashing with a Go TiDB on 4000).
    #[arg(short = 'P', long, default_value_t = 4001)]
    port: u16,
    /// Unix domain socket path for MySQL client connections (Go `--socket`, default
    /// `"/tmp/tidb-{Port}.sock"`; pass `--socket ""` to disable).
    #[arg(long)]
    socket: Option<String>,
    /// TiDB temporary directory (Go `--temp-dir`, overrides `temp-dir` in config; default
    /// `"/tmp/tidb"`, unrelated to OOM spill-to-disk storage).
    #[arg(long)]
    temp_dir: Option<String>,
    /// [tidb-rs CLI extension] Temporary storage directory for OOM spill-to-disk
    /// (overrides TOML `tmp-storage-path`; Go `tidb-server` configures this only via TOML).
    #[arg(long)]
    tmp_storage_path: Option<String>,
    /// [tidb-rs CLI extension] Disk quota in bytes for OOM spill-to-disk (`-1` means unlimited;
    /// overrides TOML `tmp-storage-quota`; Go `tidb-server` configures this only via TOML).
    #[arg(long, allow_hyphen_values = true)]
    tmp_storage_quota: Option<i64>,
    /// Legacy single-account username flag (kept for CLI compatibility; authentication reads
    /// `mysql.user` from the cluster).
    #[arg(long, default_value = "root")]
    user: String,
    /// Legacy password flag for `--user` (kept for CLI compatibility; authentication reads
    /// `mysql.user` from the cluster).
    #[arg(long, default_value = "")]
    password: String,
    /// Auth plugin advertised in the handshake (TiDB's default_authentication_plugin).
    /// Clients answering with another plugin are switched to mysql_native_password.
    #[arg(long, default_value = auth_plugin::MYSQL_NATIVE_PASSWORD,
          value_parser = [auth_plugin::MYSQL_NATIVE_PASSWORD, auth_plugin::CACHING_SHA2_PASSWORD])]
    default_auth_plugin: String,
    /// Generate a self-signed certificate at startup when --ssl-cert/--ssl-key are not given
    /// (TiDB's security.auto-tls, default false per D03.1-D3(a) / R41 / #473).
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    auto_tls: bool,
    /// PEM certificate (chain) for TLS connections (TiDB security.ssl-cert).
    #[arg(long, requires = "ssl_key")]
    ssl_cert: Option<PathBuf>,
    /// PEM private key for --ssl-cert (TiDB security.ssl-key).
    #[arg(long, requires = "ssl_cert")]
    ssl_key: Option<PathBuf>,
    /// PEM CA bundle; client certificates are verified when presented (TiDB security.ssl-ca).
    #[arg(long)]
    ssl_ca: Option<PathBuf>,
    /// PD endpoints of the cluster (`host:port`, comma-separated or repeated).
    #[arg(long, value_delimiter = ',')]
    pd: Vec<String>,
    /// gRPC connections to each TiKV store (TiDB: tikv-client.grpc-connection-count).
    #[arg(long, default_value_t = 4)]
    tikv_connections: usize,
    /// Log per-statement phase timings (average microseconds by statement shape) every SECS
    /// seconds; 0 (the default) disables collection.
    #[arg(long, value_name = "SECS", default_value_t = 0)]
    stmt_timing: u64,
    /// Join TiDB's schema sync (ADR 0005): register in PD's etcd as a TiDB server, keep the
    /// schema loaded in the background and follow the metadata-lock protocol, so statements
    /// use the in-memory schema and autocommit point gets read at MaxTS. The DDL owner then
    /// waits for this node. `false` is refused: only the retired prototype could read the
    /// schema without it.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set, value_parser = schema_sync_value)]
    schema_sync: bool,
    /// IP address published in the server info (`ip`); together with --port it must be
    /// unique among all TiDB servers. Default: --host, or the address used to reach PD when
    /// --host is a wildcard.
    #[arg(long)]
    advertise_address: Option<IpAddr>,
    /// Address of the status HTTP server (`/metrics`, `/status`; TiDB's status.status-host).
    /// Default: --host.
    #[arg(long)]
    status_host: Option<String>,
    /// Port of the status HTTP server (TiDB's status.status-port; 10081 avoids clashing with a
    /// Go TiDB on 10080, as 4001 does for --port). 0 disables it.
    #[arg(long, default_value_t = 10081)]
    status_port: u16,
    /// `status_port` published in the server info. Default: the status server's port, or 0
    /// (nothing listens: Go TiDB's cluster-table fan-out to this node fails at once with a
    /// warning) with --status-port 0.
    #[arg(long)]
    advertise_status_port: Option<u16>,
    /// Schema lease (Go's `--lease`, a Go duration such as `45s`, `15s`, or `45`; defaults to
    /// `45s`, matching Go's `DefSchemaLease`, reloaded every `15s` per owner decision
    /// 2026-12-02): bounds schema-sync staleness and deregistration while autocommit MaxTS
    /// point gets follow Go's read path without checking the lease.
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "45s",
        allow_hyphen_values = true
    )]
    lease: String,
    /// The node deregisters (DDL stops waiting for it) when it has completed no reload + MDL
    /// cycle for SECS, or has lagged the cluster's schema version for SECS; statements then
    /// fall back until it is in sync again. Default and minimum: the schema lease, so the
    /// node stops admitting statements before it deregisters.
    #[arg(long, value_name = "SECS")]
    schema_sync_max_staleness: Option<f64>,
    /// Test hook: while this file exists the schema sync loop does nothing, as if stuck.
    #[arg(long, hide = true)]
    schema_sync_stall_file: Option<PathBuf>,
    /// Concurrently executing commands (TiDB's token-limit, `server.concurrentLimiter`): a
    /// command waits for a token, it is never rejected. 0 means 1000 and the value is capped
    /// at 1048576, as Go's `Config.Valid` does.
    #[arg(long, default_value_t = 1000)]
    token_limit: usize,
    /// Thread topology of the runtime (N3 3.1): `steal` (work-stealing, default) or
    /// `no-steal` (one current-thread runtime per worker; a connection stays on its thread).
    #[arg(long, default_value = "steal", value_parser = ["steal", "no-steal"])]
    runtime_topology: String,
    /// Deprecated, without effect: every statement runs on the ported stack, which answers it or
    /// refuses it with error 1235. `off` and `fallback`, which ran statements on the retired
    /// prototype, are refused. The environment variable TIDB_RS_NEW_STACK is read the same way.
    #[arg(long, default_value = "strict", value_parser = new_stack_value)]
    new_stack: String,
    /// Deprecated, without effect: the MySQL protocol is served by the ported server. `poc`, the
    /// retired prototype, is refused.
    #[arg(long, default_value = "server", value_parser = protocol_engine_value)]
    protocol_engine: String,
    /// Record which engine ran each connection's last statement and serve it on the status
    /// port as `GET /debug/route?conn=<id>` (the test harness's coverage census, #260; off by
    /// default). TIDB_RS_ROUTE_TRACE=1 turns it on too.
    #[arg(long)]
    route_trace: bool,
    /// Log level: debug, info, warn, error, dpanic, panic or fatal (`-L` / `--log-level`).
    #[arg(short = 'L', long, default_value = "info")]
    log_level: String,
    /// Log file path (empty writes to stdout; `--log-file`).
    #[arg(long, default_value = "")]
    log_file: String,
    /// Log format: text or json (`--log-format`).
    #[arg(long, default_value = "text")]
    log_format: String,
    /// General log file path (`--log-general`).
    #[arg(long, default_value = "")]
    log_general: String,
    /// Slow query log file path (`--log-slow-query`).
    #[arg(long, default_value = "")]
    log_slow_query: String,
    /// Enable opt-in `COM_SHADOW_EXEC (0xf8)` shadow read comparison (default: false).
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    shadow_exec_enabled: bool,
    /// Optional JSONL output file for shadow read mismatch records (`--shadow-mismatch-log`).
    #[arg(long)]
    shadow_mismatch_log: Option<PathBuf>,
    /// Maximum records retained in memory for `GET /shadow/mismatches` (default: 1000).
    #[arg(
        long,
        default_value_t = tidb_server::shadow_compare::DEFAULT_SHADOW_MISMATCH_BUFFER_SIZE
    )]
    shadow_mismatch_buffer_size: usize,
    /// Bounded wait duration for pinned shadow read timestamps lagging behind local schema sync
    /// (Go duration string, e.g. `0s` to disable waiting or `200ms`; default: `200ms`).
    #[arg(long, value_name = "DURATION", default_value = "200ms")]
    shadow_schema_wait_timeout: String,
}

/// Parses `--shadow-schema-wait-timeout` (`0` / `0s` disables waiting; negative values error).
fn parse_shadow_schema_wait_timeout(s: &str) -> Result<Duration, String> {
    let ns = tidb_base::gostd::time::parse_duration(s)
        .or_else(|_| tidb_base::gostd::time::parse_duration(&format!("{s}s")))?;
    if ns < 0 {
        return Err(format!("negative shadow-schema-wait-timeout: {s}"));
    }
    Ok(Duration::from_nanos(ns as u64))
}

/// Parses a lease argument string (Go `parseDuration`, `cmd/tidb-server/main.go:462-472`):
/// tries Go `time.ParseDuration(s)`, retries `format!("{s}s")` (so bare `"3"` -> `3s`), and
/// returns `Err` for unparsable or negative durations (the caller logs Go's
/// `FATAL "invalid lease duration"` and exits).
// go: cmd/tidb-server/main.go parseDuration L1
fn parse_duration(s: &str) -> Result<Duration, String> {
    let ns = tidb_base::gostd::time::parse_duration(s)
        .or_else(|_| tidb_base::gostd::time::parse_duration(&format!("{s}s")))?;
    if ns < 0 {
        return Err(format!("negative lease duration: {s}"));
    }
    Ok(Duration::from_nanos(ns as u64))
}

/// Parses a TiDB `lease` string (`cmd/tidb-server/main.go:463-472,712-719`): [`parse_duration`]
/// (so bare `"45"` -> `45s`; `Err` for unparsable or negative durations, `FATAL "invalid lease
/// duration"`), and warns + falls back to [`tidb_domain::DEFAULT_SCHEMA_LEASE`] (`45s`, matching Go) when `== 0`.
// go: parseLease L1
fn parse_lease(s: &str) -> Result<Duration, String> {
    let d = parse_duration(s)?;
    if d.is_zero() {
        let dur_str = tidb_base::gostd::time::duration_string(0);
        tidb_base::log_warn!(
            "schema lease is invalid, use default value",
            "lease" => dur_str.as_str(),
        );
        return Ok(tidb_domain::DEFAULT_SCHEMA_LEASE);
    }
    Ok(d)
}

/// Returns whether a TOML config document explicitly defines a top-level `lease` key (before the
/// first `[section]` table header), so `--config x.toml` without `lease` falls back to
/// [`tidb_domain::DEFAULT_SCHEMA_LEASE`] (`45s`).
fn toml_sets_top_level_lease(src: &str) -> bool {
    let mut in_multiline: Option<&str> = None;
    for raw_line in src.lines() {
        let mut line = raw_line;
        if let Some(delim) = in_multiline {
            if let Some(idx) = line.find(delim) {
                in_multiline = None;
                line = &line[idx + delim.len()..];
            } else {
                continue;
            }
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') {
            return false;
        }
        if let Some((lhs, rhs)) = trimmed.split_once('=') {
            let key = lhs.trim();
            if key == "lease" || key == "\"lease\"" || key == "'lease'" {
                return true;
            }
            let rhs_trimmed = rhs.trim_start();
            for delim in ["\"\"\"", "'''"] {
                if let Some(after_open) = rhs_trimmed.strip_prefix(delim)
                    && !after_open.contains(delim)
                {
                    in_multiline = Some(delim);
                    break;
                }
            }
        }
    }
    false
}

/// Validates startup `--lease` and `--schema-sync-max-staleness` bounds (`max_staleness >= lease`,
/// `D06.5` spec §7.1 D5).
// glue: fail-fast startup validation before connecting to PD/TiKV
fn validate_schema_lease_limits(
    schema_lease: Duration,
    max_staleness: Duration,
) -> Result<(), String> {
    tidb_domain::validate_schema_lease_limits(schema_lease, max_staleness)
}

/// The only accepted value of `--new-stack` and `TIDB_RS_NEW_STACK`.
fn new_stack_value(value: &str) -> Result<String, String> {
    match value {
        "strict" => Ok(value.to_owned()),
        "off" | "fallback" => Err(
            "the prototype SQL engine is retired, every statement runs on the ported stack; \
             remove this setting"
                .to_owned(),
        ),
        _ => Err("the only value is `strict`; remove this setting".to_owned()),
    }
}

/// The only accepted value of `--schema-sync`.
fn schema_sync_value(value: &str) -> Result<bool, String> {
    match value {
        "true" => Ok(true),
        "false" => Err(
            "the server cannot run without the schema sync, only the retired prototype could; \
             remove this setting"
                .to_owned(),
        ),
        _ => Err("the only value is `true`; remove this setting".to_owned()),
    }
}

/// The only accepted value of `--protocol-engine`.
fn protocol_engine_value(value: &str) -> Result<String, String> {
    match value {
        "server" => Ok(value.to_owned()),
        "poc" => Err("the prototype protocol engine is retired; remove this setting".to_owned()),
        _ => Err("the only value is `server`; remove this setting".to_owned()),
    }
}

/// Returns `Some(args.tikv_connections)` only when `--tikv-connections` was explicitly passed on
/// the command line, so `[tikv-client] grpc-connection-count` from `--config` takes precedence
/// otherwise.
fn cli_tikv_connections(matches: &clap::ArgMatches, args: &Args) -> Option<usize> {
    (matches.value_source("tikv_connections") == Some(ValueSource::CommandLine))
        .then_some(args.tikv_connections)
}

fn main() {
    #[cfg(feature = "heap-prof")]
    tidb_prof_conf::ensure_linked();
    tidb_planner::register_expression_hooks();
    let matches = Args::command().get_matches();
    let args = Args::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    let is_cli = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);
    let cli_tikv_conns = cli_tikv_connections(&matches, &args);

    let conf_path = args
        .config
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let has_config_file = args.config.is_some();
    let config_sets_lease = args
        .config
        .as_ref()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .is_some_and(|s| toml_sets_top_level_lease(&s));
    if let Err(tidb_base::config::InitializeExit::Exit(code)) = tidb_base::config::initialize_config(
        &conf_path,
        args.config_check,
        args.config_strict,
        |cfg| {
            // Match Go cmd/tidb-server/main.go:485-585 (`actualFlags`): CLI flags only override
            // values from `--config` when explicitly given on the command line. When no config
            // file is provided, keep tidb-rs's default listen ports (127.0.0.1:4001, status 10081).
            if is_cli("host") || !has_config_file {
                cfg.host.clone_from(&args.host);
            }
            if is_cli("port") || !has_config_file {
                cfg.port = usize::from(args.port);
            }
            if is_cli("advertise_address")
                && let Some(ip) = args.advertise_address
            {
                cfg.advertise_address = ip.to_string();
            }
            if cfg.advertise_address.is_empty() {
                cfg.advertise_address = advertise_ip(&args, &cfg.host).to_string();
            }
            if is_cli("status_host")
                && let Some(sh) = &args.status_host
            {
                cfg.status.status_host.clone_from(sh);
            } else if !has_config_file {
                cfg.status.status_host =
                    args.status_host.clone().unwrap_or_else(|| cfg.host.clone());
            }
            if is_cli("status_port") || !has_config_file {
                cfg.status.status_port = usize::from(args.status_port);
            }
            if is_cli("token_limit") {
                cfg.token_limit = args.token_limit;
            }
            if let Some(conns) = cli_tikv_conns {
                cfg.tikv_client.grpc_connection_count = conns.max(1);
            }
            if !args.pd.is_empty() {
                cfg.store = "tikv".to_owned();
                cfg.path = args.pd.join(",");
            }
            if is_cli("log_level") {
                cfg.log.level.clone_from(&args.log_level);
            }
            if is_cli("log_file") && !args.log_file.is_empty() {
                cfg.log
                    .file
                    .file_log_config
                    .filename
                    .clone_from(&args.log_file);
            }
            if is_cli("log_format") && !args.log_format.is_empty() {
                cfg.log.format.clone_from(&args.log_format);
            }
            if is_cli("log_general") && !args.log_general.is_empty() {
                cfg.log.general_log_file.clone_from(&args.log_general);
            }
            if is_cli("log_slow_query") && !args.log_slow_query.is_empty() {
                cfg.log.slow_query_file.clone_from(&args.log_slow_query);
            }
            if is_cli("keyspace_name") && !args.keyspace_name.is_empty() {
                cfg.keyspace_name.clone_from(&args.keyspace_name);
            }
            if is_cli("lease") {
                cfg.lease.clone_from(&args.lease);
            } else if !config_sets_lease {
                cfg.lease = tidb_base::gostd::time::duration_string(
                    tidb_domain::DEFAULT_SCHEMA_LEASE
                        .as_nanos()
                        .min(i64::MAX as u128) as i64,
                );
            }
            if let Some(ref sock) = args.socket {
                cfg.socket.clone_from(sock);
            }
            if is_cli("temp_dir")
                && let Some(ref dir) = args.temp_dir
            {
                cfg.temp_dir.clone_from(dir);
            }
            if is_cli("tmp_storage_path")
                && let Some(ref path) = args.tmp_storage_path
            {
                cfg.temp_storage_path.clone_from(path);
            }
            if is_cli("tmp_storage_quota")
                && let Some(quota) = args.tmp_storage_quota
            {
                cfg.temp_storage_quota = quota;
            }
            // Match Go cmd/tidb-server/main.go:673: propagate legacy max-server-connections to
            // instance.max-connections when instance.max-connections is unset.
            if cfg.instance.max_connections == 0 && cfg.max_server_connections > 0 {
                cfg.instance.max_connections = cfg.max_server_connections;
            }
            // Match Go cmd/tidb-server/main.go:774 & :284 (`setGlobalVars` / `UpdateTempStoragePath`)
            // so `loaded config` carries resolved socket and tmp-storage-path values.
            cfg.socket = cfg.socket.replace("{Port}", &cfg.port.to_string());
            cfg.update_temp_storage_path();
        },
    ) {
        std::process::exit(code);
    }

    let tidb_cfg = tidb_base::config::get_global_config_arc();
    if args.show_version {
        // log-skip: -V CLI version output parity with Go cmd/tidb-server/main.go
        println!("{}", tidb_log::get_tidb_info(&tidb_cfg));
        std::process::exit(0);
    }

    if args.pd.is_empty() {
        // log-skip: pre-logger CLI argument error
        eprintln!("error: the following required arguments were not provided:\n  --pd <PD>");
        std::process::exit(2);
    }

    tidb_log::init_version(&tidb_cfg);
    // D1: ensure global config labels include `"role": "read-only"` from startup so
    // `POST /labels` with `{}` returns `{"role": "read-only"}` plus any configured labels.
    // Also sync `enableAdaptiveReplicaRead` from whether `labels.zone` is configured (Go
    // `pkg/domain/domain.go:1673-1676`: without a `zone` label, `closest-adaptive` falls back
    // to leader).
    tidb_base::config::update_global_config(|c| {
        let mut labels = c.labels.clone().unwrap_or_default();
        tidb_domain::infosync::enforce_read_only_label(&mut labels);
        let has_zone = labels.get("zone").is_some_and(|v| !v.is_empty());
        tidb_sessionctx::variable::session_methods::set_enable_adaptive_replica_read(has_zone);
        c.labels = Some(labels);
    });
    let server_ver = tidb_log::server_version(&tidb_cfg);
    tidb_sessionctx::variable::set_sys_var("version", &server_ver);
    if let Some(comment) = tidb_log::version_comment(&tidb_cfg) {
        tidb_sessionctx::variable::set_sys_var("version_comment", &comment);
    }
    if tidb_cfg.log.query_log_max_len > 0 {
        tidb_sessionctx::variable::tidb_vars::QueryLogMaxLen.store(
            tidb_cfg.log.query_log_max_len as i32,
            std::sync::atomic::Ordering::SeqCst,
        );
    }
    if let Err(e) = tidb_log::init_logger(&tidb_cfg.log.to_log_config(), &tidb_cfg.keyspace_name) {
        // log-skip: pre-logger init failure
        eprintln!("init logger failed: {e}");
        std::process::exit(1);
    }
    log_wrappers::set_redact_provider(|| match tidb_base::errors::redact_log_enabled_load() {
        tidb_base::errors::RedactLogEnable => log_wrappers::RedactMode::On,
        tidb_base::errors::RedactLogMarker => log_wrappers::RedactMode::Marker,
        _ => log_wrappers::RedactMode::Off,
    });
    if tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        if let Err(err) = tidb_memory::disk::initialize_temp_dir() {
            let err_str = err.to_string();
            tidb_base::log_fatal!(
                "failed to initialize temporary storage directory",
                "TempStoragePath" => tidb_cfg.temp_storage_path.as_str(),
                "error" => err_str.as_str(),
            );
            let _ = tidb_log::sync();
            std::process::exit(1);
        }
        if let Err(msg) = check_temp_storage_quota(&tidb_cfg) {
            tidb_memory::disk::cleanup();
            tidb_base::log_fatal!(msg.as_str());
            let _ = tidb_log::sync();
            std::process::exit(1);
        }
    }
    // Go `cmd/tidb-server/main.go:290`: detect non-container cgroup limits (e.g. systemd
    // `MemoryMax`) before the first `meminfo::mem_total()` / sysvar read.
    tidb_memory::meminfo::init_memory_hook();
    tidb_log::print_tidb_info(&tidb_cfg);

    let effective_lease = match parse_lease(&tidb_cfg.lease) {
        Ok(d) => d,
        Err(_) => {
            tidb_base::log_fatal!(
                "invalid lease duration",
                "lease" => tidb_cfg.lease.as_str(),
            );
            let _ = tidb_log::sync();
            std::process::exit(1);
        }
    };
    // Go `cmd/tidb-server/main.go:721-722`: `session.SetStatsLease(parseDuration(cfg.Performance.StatsLease))`;
    // the ported domain's stats loop takes it through `SyncConfig::stats_lease`.
    let stats_lease = match parse_duration(&tidb_cfg.performance.stats_lease) {
        Ok(d) => d,
        Err(_) => {
            tidb_base::log_fatal!(
                "invalid lease duration",
                "lease" => tidb_cfg.performance.stats_lease.as_str(),
            );
            let _ = tidb_log::sync();
            std::process::exit(1);
        }
    };
    let effective_max_staleness = args
        .schema_sync_max_staleness
        .map_or(effective_lease, Duration::from_secs_f64);
    if args.schema_sync
        && let Err(e) = validate_schema_lease_limits(effective_lease, effective_max_staleness)
    {
        tidb_base::log_error!(
            "invalid schema sync lease configuration",
            "error" => e.as_str(),
        );
        let _ = tidb_log::sync();
        std::process::exit(2);
    }
    let effective_host = tidb_cfg.host.clone();
    let effective_port = u16::try_from(tidb_cfg.port).unwrap_or(args.port);
    let effective_status_host = if tidb_cfg.status.status_host.is_empty() {
        if effective_host.is_empty() {
            "127.0.0.1".to_owned()
        } else {
            effective_host.clone()
        }
    } else {
        tidb_cfg.status.status_host.clone()
    };
    let effective_status_port =
        u16::try_from(tidb_cfg.status.status_port).unwrap_or(args.status_port);
    status::register_local_profilers();
    let (addr, effective_socket) = if args.protocol_engine == "server" {
        match resolve_server_listen_targets(&effective_host, effective_port, &tidb_cfg.socket) {
            Ok(pair) => pair,
            Err(err_str) => {
                let bt = std::backtrace::Backtrace::force_capture().to_string();
                tidb_base::log_fatal!(
                    "failed to create the server",
                    "error" => err_str.as_str(),
                    "stack" => bt.as_str(),
                );
                let _ = tidb_log::sync();
                std::process::exit(1);
            }
        }
    } else {
        match format!("{effective_host}:{effective_port}").parse::<SocketAddr>() {
            Ok(a) => (Some(a), None),
            Err(e) => {
                let err_str = e.to_string();
                tidb_base::log_error!(
                    "invalid listen address",
                    "host" => effective_host.as_str(),
                    "port" => u64::from(effective_port),
                    "error" => err_str.as_str(),
                );
                let _ = tidb_log::sync();
                std::process::exit(2);
            }
        }
    };
    let new_stack_env = std::env::var("TIDB_RS_NEW_STACK").unwrap_or_default();
    if !new_stack_env.is_empty()
        && let Err(e) = new_stack_value(&new_stack_env)
    {
        tidb_base::log_error!("invalid TIDB_RS_NEW_STACK", "error" => e.as_str());
        let _ = tidb_log::sync();
        std::process::exit(2);
    }
    for (setting, given) in [
        ("--new-stack", is_cli("new_stack")),
        ("TIDB_RS_NEW_STACK", !new_stack_env.is_empty()),
        ("--protocol-engine", is_cli("protocol_engine")),
    ] {
        if given {
            tidb_base::log_warn!(
                "deprecated setting without effect, it will be removed",
                "setting" => setting,
            );
        }
    }
    if let Err(e) = poc_kv::point_get_store_driver_from_env() {
        tidb_base::log_error!("invalid TIDB_RS_POINT_GET", "error" => e.as_str());
        let _ = tidb_log::sync();
        std::process::exit(2);
    }
    let poc_tls = if args.protocol_engine == "server" {
        None
    } else {
        match tls_config(&args) {
            Ok(tls) => tls,
            Err(e) => {
                // Like TiDB: invalid configured certificates halt startup rather than silently
                // downgrading connections.
                let err_str = e.to_string();
                tidb_base::log_error!("failed to set up TLS", "error" => err_str.as_str());
                let _ = tidb_log::sync();
                std::process::exit(2);
            }
        }
    };
    let server_tls_paths = if args.protocol_engine == "server" {
        let ssl_ca = args
            .ssl_ca
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| tidb_cfg.security.ssl_ca.clone());
        let ssl_cert = args
            .ssl_cert
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| tidb_cfg.security.ssl_cert.clone());
        let ssl_key = args
            .ssl_key
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| tidb_cfg.security.ssl_key.clone());
        let auto_tls = args.auto_tls || tidb_cfg.security.auto_tls;
        let rsa_key_size = usize::try_from(tidb_cfg.security.rsa_key_size).unwrap_or(4096);
        Some((ssl_ca, ssl_key, ssl_cert, auto_tls, rsa_key_size))
    } else {
        None
    };
    let poc_tls_enabled = poc_tls.is_some();
    let config = ServerConfig {
        server_version: server_ver.clone(),
        default_auth_plugin: args.default_auth_plugin.clone(),
        tls: poc_tls,
        ..ServerConfig::default()
    };
    tidb_sessionctx::variable::set_sys_var(
        "default_authentication_plugin",
        &args.default_auth_plugin,
    );
    if config.tls.is_some() {
        tidb_sessionctx::variable::set_sys_var("have_ssl", "YES");
        tidb_sessionctx::variable::set_sys_var("have_openssl", "YES");
        if let Some(p) = &args.ssl_cert {
            tidb_sessionctx::variable::set_sys_var("ssl_cert", &p.to_string_lossy());
        }
        if let Some(p) = &args.ssl_key {
            tidb_sessionctx::variable::set_sys_var("ssl_key", &p.to_string_lossy());
        }
        if let Some(p) = &args.ssl_ca {
            tidb_sessionctx::variable::set_sys_var("ssl_ca", &p.to_string_lossy());
        }
    }
    tidb_metrics::init(&tidb_metrics::ServerFacts {
        version: tidb_log::release_version(&tidb_cfg),
        git_hash: tidb_log::TIDB_GIT_HASH.to_owned(),
        maxprocs: worker_threads(),
    });
    let runtime = match tidb_runtime::Runtime::new(tidb_runtime::RuntimeConfig {
        topology: if args.runtime_topology == "no-steal" {
            tidb_runtime::Topology::NoSteal
        } else {
            tidb_runtime::Topology::Steal
        },
        worker_threads: worker_threads(),
        thread_name: "tidb-rs-worker".to_owned(),
        ..tidb_runtime::RuntimeConfig::default()
    }) {
        Ok(rt) => rt,
        Err(e) => {
            let err_str = e.to_string();
            tidb_base::log_error!(
                "failed to start the async runtime",
                "error" => err_str.as_str(),
            );
            let _ = tidb_log::sync();
            std::process::exit(1);
        }
    };
    tidb_runtime::metrics::init();
    // Go `Config.Valid`: token-limit 0 -> 1000, at most MaxTokenLimit (1 << 20).
    let token_limit = match args.token_limit {
        0 => 1000,
        n => n.min(1 << 20),
    };
    let admission = match tidb_runtime::Admission::new(&tidb_runtime::AdmissionConfig {
        token_limit,
        ..tidb_runtime::AdmissionConfig::default()
    }) {
        Ok(a) => a,
        Err(e) => {
            let err_str = e.to_string();
            tidb_base::log_error!(
                "invalid admission configuration",
                "error" => err_str.as_str(),
            );
            let _ = tidb_log::sync();
            std::process::exit(2);
        }
    };
    let ctrl_rt = match tidb_runtime::ControlRuntime::new() {
        Ok(rt) => rt,
        Err(e) => {
            let err_str = e.to_string();
            tidb_base::log_error!(
                "failed to start the control-plane async runtime",
                "error" => err_str.as_str(),
            );
            let _ = tidb_log::sync();
            std::process::exit(1);
        }
    };
    let ctrl_handle = ctrl_rt.handle();
    let stmt_summary_enable_persistent = tidb_cfg.instance.stmt_summary_enable_persistent;
    if stmt_summary_enable_persistent {
        let ss_cfg = tidb_observe::stmtsummary::v2::logger::StmtLogConfig {
            filename: tidb_cfg.instance.stmt_summary_filename.clone(),
            file_max_size: tidb_cfg.instance.stmt_summary_file_max_size,
            file_max_days: tidb_cfg.instance.stmt_summary_file_max_days,
            file_max_backups: tidb_cfg.instance.stmt_summary_file_max_backups,
        };
        if let Err(err) = tidb_observe::stmtsummary::v2::setup_on(&ctrl_handle, &ss_cfg) {
            let err_str = err.to_string();
            tidb_base::log_error!(
                "failed to setup statements summary",
                "error" => err_str.as_str(),
            );
        }
    }
    // Run `apply_startup_global_vars` AFTER `v2::setup_on` (matching Go `cmd/tidb-server/main.go`:
    // `setupStmtSummary()` at L292 precedes `setGlobalVars()` at L313) so `sync_readonly_memory_globals`
    // forwards startup sysvars through the registered v2 hooks instead of hitting a no-op.
    apply_startup_global_vars(&tidb_cfg, effective_port);
    let pool = runtime.pool().clone();
    tidb_store::driver::register_client_metrics();
    let socket_for_err = tidb_cfg.socket.clone();
    let result = runtime.block_on(async move {
        // Bind the status port on ControlRuntime so its TCP listener reactor and accepted
        // connections live on `tidb-rs-ctrl`, never on `ExecPool`.
        let (status_listener, status_cluster_tls, status_cluster_tls_client) =
            if effective_status_port == 0 {
                (None, None, None)
            } else {
                let cluster_tls = match status::build_cluster_tls_config(&tidb_cfg.security) {
                    Ok(cfg) => cfg,
                    Err(e) => {
                        tidb_base::log_error!("invalid TLS config", "error" => e.as_str());
                        return Err(std::io::Error::other(format!(
                            "invalid cluster TLS config: {e}"
                        )));
                    }
                };
                let cluster_tls_client =
                    match status::build_cluster_tls_client_config(&tidb_cfg.security) {
                        Ok(cfg) => cfg,
                        Err(e) => {
                            tidb_base::log_error!(
                                "invalid cluster TLS client config",
                                "error" => e.as_str()
                            );
                            return Err(std::io::Error::other(format!(
                                "invalid cluster TLS client config: {e}"
                            )));
                        }
                    };
            let host = effective_status_host.clone();
            let listener = ctrl_handle
                .spawn(async move {
                    tokio::net::TcpListener::bind((host.as_str(), effective_status_port))
                        .await
                        .map_err(|e| {
                            std::io::Error::other(format!(
                                "listen on status address {host}:{effective_status_port}: {e}",
                            ))
                        })
                })
                .await
                .map_err(|e| std::io::Error::other(format!("bind status listener task: {e}")))??;
            (Some(listener), cluster_tls, cluster_tls_client)
        };
        let advertised_status_port = match (args.advertise_status_port, &status_listener) {
            (Some(p), _) => p,
            (None, Some(l)) => l.local_addr()?.port(),
            (None, None) => 0,
        };
        // Dedicated lightweight control-plane TiKV store (1 gRPC connection per TiKV store)
        // connected directly on ControlRuntime so PD TSO, BatchConn, tonic HTTP/2 I/O,
        // StoreLiveness, and safe-point refresh are isolated from ExecPool (#474 R-5).
        // Reuse `TiKVDriver::build_tikv_client_config` with `grpc_connection_count = 1` so
        // `ctrl_tikv_store` shares `[security]` cluster TLS (CA-only or mTLS), `[tikv-client]`
        // batch and HTTP/2 keepalive config, and `[pd-client]` `pd-server-timeout`.
        let cluster_security = tidb_cfg.security.cluster_security();
        let ctrl_tikv_cfg = tidb_store::driver::TiKVDriver::from_global_defaults_with_options([
            tidb_store::driver::with_security(cluster_security.clone()),
            tidb_store::driver::with_tikv_connections(1),
        ])
        .build_tikv_client_config();
        let ctrl_tls = tidb_store::driver::security_to_tls_config(&cluster_security)
            .map_err(|e| std::io::Error::other(format!("invalid cluster TLS config: {e}")))?;
        let ctrl_tikv_store = tidb_store::driver::TikvStore::connect_on_control_with_config(
            args.pd.clone(),
            ctrl_handle.clone(),
            ctrl_tikv_cfg,
            ctrl_tls,
        )
        .await
        .map_err(|e| {
            std::io::Error::other(format!("connect control-plane KV to PD {:?}: {e}", args.pd))
        })?;
        // `@@global.tidb_external_ts` reads PD through `GetExternalTimestamp` (Go registers it
        // in `Domain.initDomainSysVars`). Register it over the control-plane store now, so
        // runs without schema sync have it too; the domain, when built, re-registers it over
        // its own control-plane store. The store lives until `main` returns.
        let ctrl_store: std::sync::Arc<dyn tidb_kv::kv::Storage> =
            std::sync::Arc::clone(&ctrl_tikv_store) as std::sync::Arc<dyn tidb_kv::kv::Storage>;
        {
            let ctrl = ctrl_handle.clone();
            tidb_domain::domain_sysvars::register_get_external_timestamp(
                std::sync::Arc::downgrade(&ctrl_store),
                move || Some(ctrl.clone()),
            );
        }
        // Register and open the canonical data-plane TiKV Storage driver via `store::register`
        // + `store::new("tikv://...")` (Rule 11), preserving ExecPool, ControlRuntime, and
        // shared SafePointCache isolation (#474 R-5). Only override `[tikv-client]
        // grpc-connection-count` when `--tikv-connections` was explicitly passed on the CLI.
        let mut driver_opts = vec![
            tidb_store::driver::with_security(tidb_cfg.security.cluster_security()),
            tidb_store::driver::with_exec_pool(pool.clone()),
            tidb_store::driver::with_control_handle(ctrl_handle.clone()),
            tidb_store::driver::with_shared_safe_point(std::sync::Arc::clone(
                ctrl_tikv_store.safe_point_cache(),
            )),
        ];
        if let Some(conns) = cli_tikv_conns {
            driver_opts.push(tidb_store::driver::with_tikv_connections(conns));
        }
        let driver = tidb_store::driver::TiKVDriver::new().with_options(driver_opts);
        tidb_store::store::register("tikv", std::sync::Arc::new(driver))
            .map_err(|e| std::io::Error::other(format!("register tikv store driver: {e}")))?;
        let store_path = if tidb_cfg.keyspace_name.is_empty() {
            format!("tikv://{}", args.pd.join(","))
        } else {
            format!(
                "tikv://{}?keyspaceName={}",
                args.pd.join(","),
                tidb_cfg.keyspace_name
            )
        };
        let storage = tidb_store::store::new(&store_path)
            .await
            .map_err(|e| std::io::Error::other(format!("open tikv storage {store_path}: {e}")))?;
        let data_store = storage
            .into_any_arc()
            .and_then(|any| any.downcast::<tidb_store::driver::TikvStore>().ok())
            .ok_or_else(|| {
                std::io::Error::other("registered tikv driver did not return TikvStore")
            })?;
        let data_store_for_fatal = std::sync::Arc::clone(&data_store);
        let data_store_for_catchup = std::sync::Arc::clone(&data_store);
        let data_store_for_shutdown = std::sync::Arc::clone(&data_store);
        // Exercise `etcd::new_etcd_cli` (`PD GetMembers` discovery + `tls_config`) on
        // ControlRuntime so tonic HTTP/2 I/O never touches ExecPool (#474 R-5).
        let etcd_probe_store = std::sync::Arc::clone(&data_store);
        let etcd_probe = ctrl_handle
            .spawn(async move { tidb_store::etcd::new_etcd_cli(etcd_probe_store.as_ref()).await })
            .await
            .map_err(|e| std::io::Error::other(format!("etcd discovery task failed: {e}")))?;
        match etcd_probe {
            Ok(Some(etcd_cli)) => drop(etcd_cli),
            Ok(None) => tidb_base::log_debug!("tikv store returned no etcd endpoints"),
            Err(err) => tidb_base::log_warn!(
                "etcd client check from tikv store backend failed",
                "error" => &err,
            ),
        }
        install_low_resolution_tso_hook(std::sync::Arc::downgrade(&data_store));
        let kv = KvClient::from_driver_store(&data_store, pool.clone())
            .map_err(|e| std::io::Error::other(format!("coprocessor client: {e}")))?;
        let kv_for_shutdown = kv.clone();
        let schema = SchemaCache::new(kv.clone());
        let tidb_table = {
            let ctrl_tidb_kv = KvClient::from_control_store(&ctrl_tikv_store).map_err(|e| {
                std::io::Error::other(format!("control-plane mysql.tidb client: {e}"))
            })?;
            poc_session::TidbTable::read(&ctrl_tidb_kv)
                .await
                .map_err(|e| std::io::Error::other(format!("read mysql.tidb: {e}")))?
        };
        let upgrade_guard = std::sync::Arc::new(tidb_domain::UpgradeGuard::new());
        tidb_table.observe_upgrade_guard(&upgrade_guard);
        // Go: `BootstrapSession` reads mysql.tidb system_tz (failing when it is missing),
        // then the server start runs `setSystemTimeZoneVariable`.
        tidb_table
            .load_system_tz()
            .map_err(|e| std::io::Error::other(format!("read mysql.tidb system_tz: {e}")))?;
        // Go: then `collate.SetNewCollationEnabledForTest(loadCollationParameter(..))`,
        // before the domain starts and any session is served; a missing row fails the start.
        let new_collation = tidb_table.new_collation_enabled().map_err(|e| {
            std::io::Error::other(format!("read mysql.tidb new_collation_enabled: {e}"))
        })?;
        poc_session::TidbTable::apply_new_collation_enabled(new_collation);
        let pd_refs: Vec<&str> = args.pd.iter().map(String::as_str).collect();
        tidb_base::log_info!(
            "connected to the cluster",
            "pd" => pd_refs.as_slice(),
            "new_collation" => new_collation,
        );
        let dag = DagContext {
            new_collation_enabled: new_collation,
            ..DagContext::select_utc()
        };
        let has_status_server = status_listener.is_some();
        // The sessions read the cluster's global variables (`mysql.global_variables`) from
        // the sysvar cache the loader keeps in step with the cluster, as Go's domain does
        // (D06.5 spec §8). Started before `SchemaSync` so
        // `tidb_gc_max_wait_time` is visible to `minstartts` reporting from the first tick.
        let sys_vars = tidb_domain::SysVarSync::start_with_guard(
            std::sync::Arc::clone(&ctrl_store),
            args.pd.clone(),
            ctrl_handle.clone(),
            Some(std::sync::Arc::clone(&upgrade_guard)),
        );
        // Wait for the initial `mysql.global_variables` load attempt when running with
        // `--schema-sync` or persistent statements summary v2 (without TLS, which waits below)
        // so persisted cluster globals such as `tidb_schema_cache_size` and `tidb_stmt_summary_*`
        // take effect before initial schema load and query serving (matching Go
        // `BootstrapSession` -> `loadGlobalVariables` in `cmd/tidb-server/main.go:323`).
        if server_tls_paths.is_none() && (args.schema_sync || stmt_summary_enable_persistent) {
            sys_vars.wait_initial_load(Duration::from_secs(5)).await;
        }
        // Wait for the initial `mysql.global_variables` load attempt so persisted
        // `require_secure_transport` is synced into `RequireSecureTransport` BEFORE
        // `load_tls_certificates` chooses `ClientAuth` (matching Go `BootstrapSession` -> `NewServer`).
        let server_tls_state = if let Some((ssl_ca, ssl_key, ssl_cert, auto_tls, rsa_key_size)) =
            server_tls_paths
        {
            sys_vars.wait_initial_load(Duration::from_secs(5)).await;
            // Read `is_loaded()` BEFORE `RequireSecureTransport`: if `initial_loaded` is true,
            // `RequireSecureTransport` already reflects the initial `mysql.global_variables` load.
            let initial_loaded = sys_vars.is_loaded();
            let require_secure_transport =
                tidb_sessionctx::variable::hook_state::RequireSecureTransport
                    .load(std::sync::atomic::Ordering::SeqCst);
            let (srv_tls, auto_reload) = match tidb_server::tls::load_tls_certificates(
                &ssl_ca,
                &ssl_key,
                &ssl_cert,
                auto_tls,
                rsa_key_size,
                &tidb_cfg.security.min_tls_version,
                &tidb_cfg.temp_storage_path,
                require_secure_transport,
            ) {
                Ok(pair) => pair,
                Err(e) => {
                    // Go cleans up (`closeDDLOwnerMgrDomainAndStorage`) before `log.Fatal`
                    // (`cmd/tidb-server/main.go:866-868`); Rust logs FATAL first and then
                    // shuts down handles so the fatal line is flushed even if teardown stalls.
                    let bt = std::backtrace::Backtrace::force_capture().to_string();
                    tidb_base::log_fatal!(
                        "failed to create the server",
                        "error" => &e,
                        "stack" => bt.as_str(),
                    );
                    sys_vars.shutdown();
                    let _ = data_store_for_fatal.close();
                    kv_for_shutdown.shutdown_liveness();
                    ctrl_tikv_store.shutdown_liveness();
                    tidb_memory::disk::cleanup();
                    let _ = tidb_log::sync();
                    std::process::exit(1);
                }
            };
            if srv_tls.is_some() {
                tidb_server::server::set_ssl_variable(&ssl_ca, &ssl_key, &ssl_cert);
            }
            Some((
                srv_tls,
                auto_reload,
                ssl_ca,
                ssl_key,
                ssl_cert,
                auto_tls,
                rsa_key_size,
                require_secure_transport,
                initial_loaded,
            ))
        } else {
            None
        };
        let tls_enabled = poc_tls_enabled
            || server_tls_state
                .as_ref()
                .is_some_and(|(srv_tls, ..)| srv_tls.is_some());
        let (session_mgr, domain) = if args.schema_sync {
            let mgr = tidb_server::session_mgr::ServerSessionManager::new_with_config(
                0,
                false,
                tidb_cfg.enable_global_kill,
                tidb_cfg.enable_32bits_connection_id,
            );
            let ip = advertise_ip(&args, &effective_host);
            let lease_str = tidb_base::gostd::time::duration_string(
                effective_lease.as_nanos().min(i64::MAX as u128) as i64,
            );
            let info = ServerInfo::new(
                ip.to_string(),
                u32::from(effective_port),
                u32::from(advertised_status_port),
            )
            .with_version(config.server_version.clone())
            .with_lease(lease_str)
            .with_labels(tidb_cfg.labels.clone().unwrap_or_default())
            .with_disable_rpc(!has_status_server);
            let mut cfg = ClusterDomainConfig::new(args.pd.clone(), info);
            cfg.schema_lease = effective_lease;
            cfg.max_staleness = effective_max_staleness;
            cfg.stats_lease = Some(stats_lease);
            cfg.stall_file = args.schema_sync_stall_file.clone();
            cfg.acquire_server_id = tidb_cfg.enable_global_kill;
            cfg.enable_32bits_conn_id = tidb_cfg.enable_32bits_connection_id;
            if tidb_cfg.enable_global_kill {
                let mgr_for_sid = std::sync::Arc::clone(&mgr);
                cfg.on_server_id_change = Some(std::sync::Arc::new(move |id, valid| {
                    mgr_for_sid.set_server_id(id, valid);
                }));
                let mgr_for_kill_all = std::sync::Arc::clone(&mgr);
                cfg.kill_all_connections = Some(std::sync::Arc::new(move || {
                    mgr_for_kill_all.kill_all_connections();
                }));
            }
            cfg.sys_var_cache = Some(std::sync::Arc::clone(sys_vars.cache()));
            cfg.session_mgr =
                Some(std::sync::Arc::clone(&mgr) as std::sync::Arc<dyn SessionManager>);
            cfg.tidb_table = Some(sys_vars.tidb_table());
            cfg.skip_register_to_dashboard = tidb_cfg.skip_register_to_dashboard;
            cfg.upgrade_guard = Some(std::sync::Arc::clone(&upgrade_guard));
            let domain = Domain::start_cluster_on(
                std::sync::Arc::clone(&ctrl_store),
                cfg,
                ctrl_handle.clone(),
            )
            .await
            .map_err(|e| std::io::Error::other(format!("start schema sync: {e}")))?;
            // Install the live Domain InfoSyncer as both process-global InfoSyncer and
            // tidb_kv::ServerInfoProvider (D06.5 Part 2b, D07.2-1).
            if let Some(info_syncer) = domain.info_syncer() {
                tidb_domain::infosync::set_global_info_syncer(Some(std::sync::Arc::clone(
                    &info_syncer,
                )));
                if tidb_cfg.enable_global_kill {
                    let sid = domain.server_id();
                    let lost_pd = domain.is_lost_connection_to_pd()
                        || domain
                            .server_id_lease()
                            .is_some_and(|l| l.is_lost_connection_to_pd());
                    mgr.set_server_id(sid, sid != 0 && !lost_pd);
                    let info_for_kill = std::sync::Arc::clone(&info_syncer);
                    let ctrl_for_kill = ctrl_handle.clone();
                    mgr.set_remote_kill_hook(std::sync::Arc::new(
                        move |target_sid, conn_id, query| {
                            let info = std::sync::Arc::clone(&info_for_kill);
                            let ctrl = ctrl_for_kill.clone();
                            Box::pin(async move {
                                match ctrl
                                    .spawn(async move {
                                        rpc::send_remote_kill(&info, target_sid, conn_id, query)
                                            .await
                                    })
                                    .await
                                {
                                    Ok(res) => res,
                                    Err(e) => Err(tidb_base::errors::new(format!(
                                        "remote kill task failed: {e}"
                                    ))),
                                }
                            })
                        },
                    ));
                }
            }
            (mgr, Some(domain))
        } else {
            tidb_base::log_info!(
                "schema sync is off: every statement checks the schema version (ADR 0003)",
            );
            (
                tidb_server::session_mgr::ServerSessionManager::new_with_config(
                    1,
                    true,
                    tidb_cfg.enable_global_kill,
                    tidb_cfg.enable_32bits_connection_id,
                ),
                None,
            )
        };
        let priv_sync = tidb_domain::PrivilegeSync::start_on_with_guard(
            std::sync::Arc::clone(&ctrl_store),
            args.pd.clone(),
            ctrl_handle.clone(),
            Some(std::sync::Arc::clone(&upgrade_guard)),
        )
        .await
        .map_err(|e| std::io::Error::other(format!("load mysql.* privilege tables: {e}")))?;
        if let Some(domain_ref) = domain.as_ref() {
            let domain_for_sid = std::sync::Arc::clone(domain_ref);
            priv_sync.set_server_id_getter(std::sync::Arc::new(move || {
                if domain_for_sid.is_lost_connection_to_pd() {
                    0
                } else {
                    domain_for_sid.server_id()
                }
            }));
            domain_ref.set_privilege_handle(std::sync::Arc::clone(priv_sync.handle()));
            let mgr_next = std::sync::Arc::clone(&session_mgr);
            let mgr_rel = std::sync::Arc::clone(&session_mgr);
            domain_ref.set_conn_id_hooks(
                std::sync::Arc::new(move || mgr_next.next_conn_id()),
                std::sync::Arc::new(move |id| mgr_rel.release_conn_id(id)),
            );
        }
        // `Domain::init_domain_sys_vars` (inside `Domain::start_cluster_on`) sets the process-wide
        // callback to `Domain`'s control-plane `TikvStore`; chain `data_store` behind it so both
        // data-plane and control-plane `PdOracle`s track `tidb_low_resolution_tso_update_interval`,
        // and share `Domain`'s PD-backed `ResourceGroupController` on `data_store` so user-query
        // TiKV/Coprocessor RPCs account RU and apply `OverridePriority` (block D15.2).
        if let Some(domain_ref) = domain.as_ref() {
            if let Some(ctl) = domain_ref.resource_groups_controller() {
                data_store.client().set_resource_group_controller(Some(ctl));
            }
            install_low_resolution_tso_hook(std::sync::Arc::downgrade(&data_store));
            let tso_ms = tidb_sessionctx::variable::tidb_vars::LowResolutionTSOUpdateInterval
                .load(std::sync::atomic::Ordering::SeqCst);
            if tso_ms > 0 {
                let _ = tidb_kv::kv::Oracle::set_low_resolution_timestamp_update_interval(
                    &data_store.get_oracle(),
                    Duration::from_millis(u64::from(tso_ms)),
                );
            }
        }
        let factory = Factory::new(Shared {
            kv,
            schema,
            dag,
            domain: domain.clone(),
            privileges: Some(poc_session::privilege::PrivilegeSource::from_sync(
                priv_sync.clone(),
            )),
            user: args.user.clone(),
            credential: Credential::native_from_password(&args.password),
            server_version: config.server_version.clone(),
            tls_enabled,
        })
        .with_new_stack_store(
            poc_session::router::NewStackMode::Strict,
            std::sync::Arc::clone(&data_store),
        )
        .with_sys_var_cache(std::sync::Arc::clone(sys_vars.cache()))
        .with_tidb_table(sys_vars.tidb_table())
        .with_session_manager(std::sync::Arc::clone(&session_mgr))
        .with_upgrade_guard(std::sync::Arc::clone(&upgrade_guard));
        if args.route_trace || std::env::var("TIDB_RS_ROUTE_TRACE").is_ok_and(|v| v == "1") {
            poc_session::router::trace::enable();
            tidb_base::log_info!("route trace on: GET /debug/route?conn=<id> on the status port",);
        }
        // Go `pkg/server/server.go:449-455`: wait for initial stats load before binding the
        // MySQL protocol listener when `performance.force-init-stats` is enabled.
        if tidb_cfg.performance.force_init_stats
            && let Some(stats_handle) = domain.as_ref().and_then(|d| d.stats_handle())
        {
            stats_handle.wait_init_stats_done().await;
        }
        let tcp_listener = match addr {
            Some(a) => {
                let l = if args.protocol_engine == "server" {
                    tidb_server::server::bind_tcp_listener(
                        &effective_host,
                        usize::from(effective_port),
                        tidb_cfg.enable_tcp4_only,
                    )?
                } else {
                    tokio::net::TcpListener::bind(a).await?
                };
                if args.protocol_engine == "server" {
                    let addr_str = a.to_string();
                    tidb_base::log_info!(
                        "server is running MySQL protocol",
                        "addr" => addr_str.as_str(),
                    );
                }
                Some(l)
            }
            None => None,
        };
        let unix_listener = match effective_socket {
            Some(sock_path) => {
                server_engine::cleanup_stale_socket(&sock_path)?;
                let l = tokio::net::UnixListener::bind(&sock_path)?;
                let sock_str = sock_path.to_string_lossy();
                tidb_base::log_info!(
                    "server is running MySQL protocol",
                    "socket" => sock_str.as_ref(),
                );
                Some((l, sock_path))
            }
            None => None,
        };
        let (stop_watchdogs_tx, stop_watchdogs_rx) = tokio::sync::watch::channel(false);
        if args.stmt_timing > 0 {
            poc_session::timing::set_enabled(true);
            let every = std::time::Duration::from_secs(args.stmt_timing);
            let mut stop_rx = stop_watchdogs_rx.clone();
            ctrl_handle.spawn(async move {
                let mut tick = tokio::time::interval(every);
                tick.tick().await;
                loop {
                    tokio::select! {
                        _ = tick.tick() => {
                            let report = poc_session::timing::report();
                            tidb_base::log_info!("statement timing", "report" => &report);
                        }
                        _ = stop_rx.changed() => {
                            if *stop_rx.borrow() {
                                break;
                            }
                        }
                    }
                }
            });
        }
        let expensive_query_handle = tidb_session::expensive_query::ExpensiveQueryHandle::new();
        expensive_query_handle.set_session_manager(
            std::sync::Arc::clone(&session_mgr) as std::sync::Arc<dyn SessionManager>
        );
        let server_mem_limit_handle =
            tidb_session::server_memory_limit::ServerMemoryLimitHandle::new();
        server_mem_limit_handle.set_session_manager(
            std::sync::Arc::clone(&session_mgr) as std::sync::Arc<dyn SessionManager>
        );
        if let Some(domain_ref) = domain.as_ref() {
            domain_ref.set_expensive_query_handle(
                std::sync::Arc::clone(&expensive_query_handle)
                    as std::sync::Arc<dyn std::any::Any + Send + Sync>,
            );
            domain_ref.set_server_memory_limit_handle(
                std::sync::Arc::clone(&server_mem_limit_handle)
                    as std::sync::Arc<dyn std::any::Any + Send + Sync>,
            );
        }
        let (eq_done_tx, eq_done_rx) = tokio::sync::oneshot::channel::<()>();
        let (sml_done_tx, sml_done_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let handle = std::sync::Arc::clone(&expensive_query_handle);
            let rx = stop_watchdogs_rx.clone();
            ctrl_handle.spawn(async move {
                handle.run(rx).await;
                let _ = eq_done_tx.send(());
            });
        }
        {
            let handle = std::sync::Arc::clone(&server_mem_limit_handle);
            let rx = stop_watchdogs_rx;
            ctrl_handle.spawn(async move {
                handle.run(rx).await;
                let _ = sml_done_tx.send(());
            });
        }
        let local_shutdown_notify = std::sync::Arc::new(tokio::sync::Notify::new());
        enum EngineInit {
            Server {
                server: std::sync::Arc<tidb_server::server::Server>,
                auto_reload: bool,
                ssl_ca: String,
                ssl_key: String,
                ssl_cert: String,
                auto_tls: bool,
                rsa_key_size: usize,
            },
            Poc(Factory),
        }
        let (shadow_mismatches, shadow_setup) = if args.shadow_exec_enabled {
            let schema_wait_timeout =
                parse_shadow_schema_wait_timeout(&args.shadow_schema_wait_timeout).map_err(
                    |e| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("invalid --shadow-schema-wait-timeout: {e}"),
                        )
                    },
                )?;
            let buf = std::sync::Arc::new(
                tidb_server::shadow_compare::ShadowMismatchBuffer::new(
                    args.shadow_mismatch_buffer_size,
                ),
            );
            let comparator = tidb_server::shadow_compare::PlanAwareShadowComparator::new(
                tidb_server::shadow_compare::ShadowComparatorConfig {
                    mismatch_buffer: Some(std::sync::Arc::clone(&buf)),
                    mismatch_log_path: args.shadow_mismatch_log.clone(),
                    ..Default::default()
                },
            )
            .map_err(|e| {
                std::io::Error::other(format!("failed to open --shadow-mismatch-log: {e}"))
            })?;
            let cfg = tidb_server::shadow::ShadowExecConfig {
                enabled: true,
                schema_wait_timeout,
            };
            let handler: std::sync::Arc<dyn tidb_server::shadow::ShadowCompareHandler> =
                std::sync::Arc::new(comparator);
            (Some(buf), Some((cfg, handler)))
        } else {
            (None, None)
        };
        let engine_init = if args.protocol_engine == "server" {
            tidb_base::log_info!(
                "MySQL protocol engine set to ported tidb-server transport (Part 2c command loop + handshake + TLS)",
            );
            let (
                srv_tls,
                auto_reload,
                ssl_ca,
                ssl_key,
                ssl_cert,
                auto_tls,
                rsa_key_size,
                initial_require_tls,
                initial_loaded,
            ) = server_tls_state.expect("server_tls_state initialized for --protocol-engine=server");
            let driver: std::sync::Arc<dyn tidb_server::driver::IDriver> =
                std::sync::Arc::new(poc_session::server_driver::PocDriver::new(factory));
            let server_ready =
                std::sync::Arc::new(std::sync::atomic::AtomicBool::new(initial_loaded));
            let tidb_server = tidb_server::server::Server::new_with_config_and_sysvar_ready(
                (*tidb_cfg).clone(),
                driver,
                std::sync::Arc::clone(&session_mgr),
                srv_tls,
                std::sync::Arc::clone(&server_ready),
            )
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?;
            tidb_server.set_port(effective_port);
            if let Some((shadow_cfg, shadow_handler)) = shadow_setup {
                tidb_server.set_shadow_exec_config(shadow_cfg);
                tidb_server.set_shadow_compare_handler(Some(shadow_handler));
            }
            if let Some(ref d) = domain {
                let domain_hooks: std::sync::Arc<dyn tidb_server::server::DomainHooks> =
                    std::sync::Arc::new(PocDomainHooks {
                        domain: std::sync::Arc::clone(d),
                    });
                tidb_server.set_domain(Some(domain_hooks));
            }
            let shutdown_notify_hook = std::sync::Arc::clone(&local_shutdown_notify);
            tidb_server.set_shutdown_hook(Some(std::sync::Arc::new(move || {
                shutdown_notify_hook.notify_one();
            })));
            // One-shot startup catch-up ONLY when `wait_initial_load` timed out before the first
            // `mysql.global_variables` load completed. Matches Go `sysvar.go:1281`: runtime
            // `SET GLOBAL require_secure_transport` toggles only update the atomic and NEVER
            // rebuild TLS `ClientAuth` or regenerate `auto-tls` certificates.
            // TCP readiness (`server_ready`) stays `false` until this catch-up finishes so no TCP
            // handshake can observe stale `ClientAuth` or bypass persisted `require_secure_transport`.
            if !initial_loaded {
                let srv_for_reload = std::sync::Arc::clone(&tidb_server);
                let server_ready_for_cb = std::sync::Arc::clone(&server_ready);
                let priv_sync_for_fatal = priv_sync.clone();
                let data_store_for_fatal = std::sync::Arc::clone(&data_store_for_catchup);
                let kv_for_fatal = kv_for_shutdown.clone();
                let ctrl_tikv_store_for_fatal = std::sync::Arc::clone(&ctrl_tikv_store);
                let ca_r = ssl_ca.clone();
                let key_r = ssl_key.clone();
                let cert_r = ssl_cert.clone();
                let min_ver_r = tidb_cfg.security.min_tls_version.clone();
                let tmp_r = tidb_cfg.temp_storage_path.clone();
                let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
                let run_catchup = std::sync::Arc::new(move || {
                    let cur = tidb_sessionctx::variable::hook_state::RequireSecureTransport
                        .load(std::sync::atomic::Ordering::SeqCst);
                    let has_tls = srv_for_reload.get_tls_config().is_some();
                    try_startup_tls_catchup(
                        &armed,
                        &server_ready_for_cb,
                        has_tls,
                        initial_require_tls,
                        cur,
                        |rst| {
                            let (new_tls, _) = tidb_server::tls::load_tls_certificates(
                                &ca_r,
                                &key_r,
                                &cert_r,
                                auto_tls,
                                rsa_key_size,
                                &min_ver_r,
                                &tmp_r,
                                rst,
                            )?;
                            srv_for_reload.update_tls_config(new_tls);
                            Ok(())
                        },
                        |err| {
                            // Go cleans up (`closeDDLOwnerMgrDomainAndStorage`) before `log.Fatal`
                            // (`cmd/tidb-server/main.go:866-868`); Rust logs FATAL first and then
                            // shuts down handles so the fatal line is flushed even if teardown stalls.
                            let bt = std::backtrace::Backtrace::force_capture().to_string();
                            tidb_base::log_fatal!(
                                "failed to create the server",
                                "error" => &err,
                                "stack" => bt.as_str(),
                            );
                            priv_sync_for_fatal.shutdown();
                            let _ = data_store_for_fatal.close();
                            kv_for_fatal.shutdown_liveness();
                            ctrl_tikv_store_for_fatal.shutdown_liveness();
                            tidb_memory::disk::cleanup();
                            let _ = tidb_log::sync();
                            std::process::exit(1);
                        },
                    );
                });
                let cb_catchup = std::sync::Arc::clone(&run_catchup);
                sys_vars.set_on_rebuild(std::sync::Arc::new(move |_cache| {
                    cb_catchup();
                }));
                // Close the window between `!initial_loaded` and `set_on_rebuild`: if the first
                // load finished in between, catch up once right now.
                if sys_vars.is_loaded() {
                    run_catchup();
                }
            }
            EngineInit::Server {
                server: tidb_server,
                auto_reload,
                ssl_ca,
                ssl_key,
                ssl_cert,
                auto_tls,
                rsa_key_size,
            }
        } else {
            EngineInit::Poc(factory)
        };
        let (tidb_server_for_signal, health) = match &engine_init {
            EngineInit::Server { server, .. } => {
                (Some(std::sync::Arc::clone(server)), server.health_handle())
            }
            EngineInit::Poc(_) => (
                None,
                std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
            ),
        };
        // Start Top SQL reporter, CPU collector, legacy single-target sink, and stmtstats
        // aggregator on ControlRuntime (Go `cmd/tidb-server/main.go:335`, D14.3).
        tidb_observe::topsql::setup_top_sql_on(
            &ctrl_handle,
            Some(std::sync::Arc::clone(&session_mgr)
                as std::sync::Arc<dyn tidb_observe::topsql::collector::ProcessCpuTimeUpdater>),
        );
        let graceful_wait_secs = u64::try_from(tidb_cfg.graceful_wait_before_shutdown).unwrap_or(0);
        let (stop_status, status_stopped) = tokio::sync::oneshot::channel::<()>();
        let (status_done_tx, status_done_rx) = tokio::sync::oneshot::channel::<()>();
        if let Some(status_listener) = status_listener {
            let label_updater: Option<status::LabelUpdater> =
                domain.as_ref().and_then(|d| d.info_syncer()).map(|info_syncer| {
                    let ctrl_for_labels = ctrl_handle.clone();
                    std::sync::Arc::new(
                        move |labels: std::collections::BTreeMap<String, String>| {
                            let info_syncer = std::sync::Arc::clone(&info_syncer);
                            let ctrl = ctrl_for_labels.clone();
                            Box::pin(async move {
                                struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);
                                impl<T> Drop for AbortOnDrop<T> {
                                    fn drop(&mut self) {
                                        if let Some(h) = self.0.take() {
                                            h.abort();
                                        }
                                    }
                                }
                                let mut guard = AbortOnDrop(Some(ctrl.spawn(async move {
                                    info_syncer
                                        .update_server_label_inner(&labels)
                                        .await
                                        .map_err(|e| e.to_string())
                                })));
                                let task_res = guard.0.as_mut().expect("handle present").await;
                                guard.0 = None;
                                match task_res {
                                    Ok(r) => r,
                                    Err(e) => Err(format!("label update task failed: {e}")),
                                }
                            })
                                as std::pin::Pin<
                                    Box<
                                        dyn std::future::Future<Output = Result<(), String>> + Send,
                                    >,
                                >
                        },
                    ) as status::LabelUpdater
                });
            let fallback_cop_is = tidb_server::coprocessor::build_virtual_info_schema().await;
            let cop_domain = domain.clone();
            let cop_info_schema_fn: tidb_server::coprocessor::InfoSchemaProvider =
                std::sync::Arc::new(move || {
                    cop_domain
                        .as_ref()
                        .and_then(|d| d.info_schema())
                        .unwrap_or_else(|| std::sync::Arc::clone(&fallback_cop_is))
                });
            let cop_priv_fn = tidb_server::coprocessor::privilege_provider_from_handle(
                std::sync::Arc::clone(priv_sync.handle()),
            );
            let cop_sys_cache = std::sync::Arc::clone(sys_vars.cache());
            let cop_tidb_table = sys_vars.tidb_table();
            let cop_globals_fn: tidb_server::coprocessor::GlobalVarsProvider =
                std::sync::Arc::new(move || {
                    Box::new(
                        poc_session::router::newstack::ClusterGlobals::new(std::sync::Arc::clone(
                            &cop_sys_cache,
                        ))
                        .with_tidb_table(std::sync::Arc::clone(&cop_tidb_table)),
                    )
                });
            let cop_fallback_addr = if domain.is_some() {
                None
            } else {
                Some(tidb_server::coprocessor::format_instance_addr(
                    &effective_status_host,
                    advertised_status_port,
                ))
            };
            let mp_is_fn = std::sync::Arc::clone(&cop_info_schema_fn);
            let mp_globals_fn = std::sync::Arc::clone(&cop_globals_fn);
            let mp_domain = domain.clone();
            let mp_store =
                std::sync::Arc::clone(&data_store) as std::sync::Arc<dyn tidb_kv::kv::Storage>;
            let mp_oracle = std::sync::Arc::new(data_store.get_oracle())
                as std::sync::Arc<dyn tidb_kv::kv::Oracle>;
            let mp_session_mgr = std::sync::Arc::clone(&session_mgr)
                as std::sync::Arc<dyn tidb_sessionctx::session_mgr::SessionManager>;
            let metrics_profile_factory: tidb_server::http_status::MetricsProfileSessionFactory =
                std::sync::Arc::new(move || {
                    let mut se = tidb_session::Session::with_store(
                        tidb_session::Dialect::MySQL,
                        mp_globals_fn(),
                        std::sync::Arc::clone(&mp_store),
                        std::sync::Arc::clone(&mp_oracle),
                    );
                    se.set_domain_info_schema(mp_is_fn());
                    se.set_domain(mp_domain.clone());
                    se.set_session_manager(Some(std::sync::Arc::clone(&mp_session_mgr)));
                    let loc = se.vars().location();
                    Ok((se.restricted_sql_executor(), loc))
                });
            let cop_server = std::sync::Arc::new(
                tidb_server::coprocessor::CoprocessorServer::new(
                    cop_info_schema_fn,
                    cop_priv_fn,
                    cop_globals_fn,
                    Some(
                        std::sync::Arc::clone(&session_mgr)
                            as std::sync::Arc<dyn tidb_sessionctx::session_mgr::SessionManager>,
                    ),
                    std::sync::Arc::clone(&data_store) as std::sync::Arc<dyn tidb_kv::kv::Storage>,
                    std::sync::Arc::new(data_store.get_oracle())
                        as std::sync::Arc<dyn tidb_kv::kv::Oracle>,
                    cop_fallback_addr,
                )
                .with_stats_handle(domain.as_ref().and_then(|d| d.stats_handle())),
            );
            let info = status::StatusInfo {
                version: config.server_version.clone(),
                git_hash: tidb_log::TIDB_GIT_HASH.to_owned(),
                listen_host: effective_status_host.clone(),
                session_mgr: Some(std::sync::Arc::clone(&session_mgr)),
                label_updater,
                upgrade_guard: Some(std::sync::Arc::clone(&upgrade_guard)),
                health: std::sync::Arc::clone(&health),
                cluster_tls: status_cluster_tls,
                plaintext_health_check: tidb_cfg.status.plaintext_health_check,
                shadow_mismatches,
                log_file: tidb_cfg.log.file.file_log_config.filename.clone(),
                coprocessor: Some(cop_server),
                domain: domain.clone(),
                metrics_profile_factory: Some(metrics_profile_factory),
                optimize_trace: status::OptimizeTraceStatusConfig {
                    info_syncer: domain.as_ref().and_then(|d| d.info_syncer()),
                    advertise_address: advertise_ip(&args, &effective_host).to_string(),
                    status_port: u32::from(advertised_status_port),
                    cluster_tls_client: status_cluster_tls_client,
                    dir_override: None,
                },
            };
            let status_ctrl = ctrl_handle.clone();
            ctrl_handle.spawn(async move {
                status::serve_on(
                    status_listener,
                    info,
                    async move {
                        let _ = status_stopped.await;
                    },
                    status_ctrl,
                )
                .await;
                let _ = status_done_tx.send(());
            });
        }
        // Step 1 & Step 2 of Go 5-step graceful shutdown: listen for exit signals (or local
        // COM_SHUTDOWN), flip shared `health` to `false` (`/status` 500 + `COM_PING` 1053) and
        // wait `graceful-wait-before-shutdown` via `Server::start_shutdown`, then stop `/status`
        // HTTP + gRPC (<= 5s) on ControlRuntime before waking MySQL accept/drain shutdown.
        let (serve_shutdown_tx, serve_shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let local_shutdown_waiter = std::sync::Arc::clone(&local_shutdown_notify);
        let health_for_signal = std::sync::Arc::clone(&health);
        let signal_task = ctrl_handle.spawn(async move {
            let wait_signal = async {
                let mut sig_term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
                let mut sig_hup =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
                let mut sig_quit =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::quit())?;
                let sig_name = tokio::select! {
                    r = tokio::signal::ctrl_c() => {
                        r?;
                        "interrupt"
                    }
                    _ = sig_term.recv() => "terminated",
                    _ = sig_hup.recv() => "hangup",
                    _ = sig_quit.recv() => "quit",
                    _ = local_shutdown_waiter.notified() => "shutdown",
                };
                tidb_base::log_info!("got signal to exit", "signal" => sig_name);
                Ok::<(), std::io::Error>(())
            };
            if let Err(e) = wait_signal.await {
                let err_str = e.to_string();
                tidb_base::log_warn!(
                    "signal handling failed; shutting down",
                    "error" => err_str.as_str(),
                );
            }
            if let Some(srv) = tidb_server_for_signal {
                srv.start_shutdown().await;
            } else {
                tidb_base::log_info!("setting tidb-server to report unhealthy (shutting-down)");
                health_for_signal.store(false, std::sync::atomic::Ordering::SeqCst);
                if graceful_wait_secs > 0 {
                    let wait_time = Duration::from_secs(graceful_wait_secs);
                    tidb_base::log_info!(
                        "waiting for stray connections before starting shutdown process",
                        "waitTime" => wait_time,
                    );
                    tokio::time::sleep(wait_time).await;
                }
            }
            let _ = stop_status.send(());
            if has_status_server {
                let _ = tokio::time::timeout(Duration::from_secs(5), status_done_rx).await;
            }
            let _ = serve_shutdown_tx.send(());
        });
        let shutdown = async {
            let _ = serve_shutdown_rx.await;
        };
        // Steps 3-4: close MySQL TCP/Unix accept listeners via `Server::close()` ->
        // `Server::drain_clients(15s, 1s)` -> `KillAllConnections()` while watchdogs,
        // `/tidb/server/info`, `minstartts`, `all_schema_versions`, `mdlCheckLoop`, and
        // `/tidb/server_id` stay alive throughout the drain window.
        let serve_res = match engine_init {
            EngineInit::Server {
                server: tidb_server,
                auto_reload,
                ssl_ca,
                ssl_key,
                ssl_cert,
                auto_tls,
                rsa_key_size,
            } => {
                let bg_cancel = tokio_util::sync::CancellationToken::new();
                let auto_tls_handle = if auto_reload {
                    Some(tidb_server::tls::spawn_auto_tls_rotation(
                        &ctrl_handle,
                        bg_cancel.clone(),
                        std::sync::Arc::clone(&tidb_server),
                        tidb_server::tls::AutoTlsRotationConfig {
                            ssl_ca,
                            ssl_key,
                            ssl_cert,
                            auto_tls,
                            rsa_key_size,
                            min_tls_version: tidb_cfg.security.min_tls_version.clone(),
                            temp_storage_path: tidb_cfg.temp_storage_path.clone(),
                            interval: tidb_server::tls::AUTO_TLS_ROTATION_INTERVAL,
                        },
                    ))
                } else {
                    None
                };
                tidb_server::tls::init_jwks_reload(
                    &ctrl_handle,
                    bg_cancel.clone(),
                    &tidb_cfg.security.auth_token_jwks,
                    &tidb_cfg.security.auth_token_refresh_interval,
                );
                tidb_server::tls::init_session_token_cert_reload(
                    &ctrl_handle,
                    bg_cancel.clone(),
                    &tidb_cfg.security.session_token_signing_cert,
                    &tidb_cfg.security.session_token_signing_key,
                );
                let res = server_engine::serve(
                    tcp_listener,
                    unix_listener,
                    std::sync::Arc::clone(&tidb_server),
                    std::sync::Arc::clone(&session_mgr),
                    pool,
                    shutdown,
                )
                .await;
                bg_cancel.cancel();
                if let Some(handle) = auto_tls_handle {
                    let _ = handle.await;
                }
                tidb_server.set_domain(None);
                res
            }
            EngineInit::Poc(factory) => {
                let listener = tcp_listener.expect("tcp_listener bound for --protocol-engine=poc");
                Server::new(config, factory)
                    .with_runtime(pool, admission)
                    .serve(listener, shutdown)
                    .await
            }
        };
        signal_task.abort();
        // Step 3: stop and join the 100ms watchdogs (<= 5s) cleanly after Server::serve exits.
        let _ = stop_watchdogs_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), eq_done_rx).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), sml_done_rx).await;
        // Step 4: leave the cluster (`cmd/tidb-server/main.go:327-334, 915-932` and
        // `pkg/domain/domain.go:1254-1321`, #570): stop privilege/sysvar sync and revoke
        // `/tidb/server/info`, `minstartts`, schema syncer lease, and `/tidb/server_id`.
        priv_sync.shutdown();
        sys_vars.shutdown();
        if let Some(domain_ref) = &domain {
            let d = std::sync::Arc::clone(domain_ref);
            let _ = ctrl_handle
                .spawn(async move {
                    d.close().await;
                })
                .await;
            tidb_domain::infosync::clear_global_info_syncer();
        }
        if stmt_summary_enable_persistent {
            // Flush and sync persistent statements summary v2 before stopping Top SQL and
            // shutting down ControlRuntime (Go `cmd/tidb-server/main.go:929`, D14.3).
            tidb_observe::stmtsummary::v2::close_async().await;
        }
        // Stop Top SQL background tasks (SingleTargetDataSink, RemoteTopSqlReporter,
        // SqlCpuCollector, stmtstats::Aggregator) before shutting down ControlRuntime
        // (Go `cmd/tidb-server/main.go:930`, D14.3).
        tidb_observe::topsql::close_async().await;
        // Step 5 (async portion): stop StoreLiveness probes, remove from `mc.cache`, and drop
        // data/control-plane clients before returning to the main thread to shut down
        // `ControlRuntime` and `ExecPool`.
        let _ = data_store_for_shutdown.close();
        kv_for_shutdown.shutdown_liveness();
        ctrl_tikv_store.shutdown_liveness();
        drop(domain);
        drop(priv_sync);
        drop(sys_vars);
        drop(ctrl_tikv_store);
        drop(ctrl_store);
        drop(kv_for_shutdown);
        drop(data_store_for_shutdown);
        // TODO(audit-plugin #448): Go calls plugin.Shutdown(context.Background()) here (cmd/tidb-server/main.go:926).
        serve_res
    });
    // Step 5 (main thread, outside any Tokio runtime): shut down ControlRuntime, then ExecPool,
    // release temp storage dir lock, then flush logs.
    ctrl_rt.shutdown_timeout(Duration::from_secs(5));
    drop(runtime);
    tidb_memory::disk::cleanup();
    let _ = tidb_log::sync();
    if let Err(e) = result {
        let addr_str = addr.map_or_else(|| socket_for_err, |a| a.to_string());
        let err_str = e.to_string();
        tidb_base::log_error!(
            "server failed",
            "addr" => addr_str.as_str(),
            "error" => err_str.as_str(),
        );
        let _ = tidb_log::sync();
        std::process::exit(1);
    }
}

fn install_low_resolution_tso_hook(store: std::sync::Weak<tidb_store::driver::TikvStore>) {
    let prev = tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval
        .read()
        .clone();
    let cb: std::sync::Arc<dyn Fn(Duration) -> Result<(), tidb_base::Error> + Send + Sync> =
        std::sync::Arc::new(move |interval: Duration| {
            if let Some(prev) = &prev {
                prev(interval)?;
            }
            if let Some(store) = store.upgrade() {
                tidb_kv::kv::Oracle::set_low_resolution_timestamp_update_interval(
                    &store.get_oracle(),
                    interval,
                )?;
            }
            Ok(())
        });
    *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() = Some(cb);
}

struct PocDomainHooks {
    domain: std::sync::Arc<Domain>,
}

impl tidb_server::server::DomainHooks for PocDomainHooks {
    fn server_id(&self) -> u64 {
        self.domain.server_id()
    }

    fn is_lost_connection_to_pd(&self) -> bool {
        self.domain.is_lost_connection_to_pd()
            || self
                .domain
                .server_id_lease()
                .is_some_and(|l| l.is_lost_connection_to_pd())
    }

    fn wait_init_stats_done(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        let stats_handle = self.domain.stats_handle();
        Box::pin(async move {
            if let Some(handle) = stats_handle {
                handle.wait_init_stats_done().await;
            }
        })
    }
}

/// Resolves MySQL TCP and Unix-socket listen targets for `--protocol-engine=server`, matching
/// Go `pkg/server/server.go:306-331` (`Server.initTiDBListener`).
///
/// TCP is enabled only when `host` is non-empty AND `port != 0`. If neither TCP nor Unix socket
/// is configured, returns Go's exact error message rather than binding an ephemeral port 0.
// go-part: pkg/server/server.go Server.initTiDBListener (306-331)
fn resolve_server_listen_targets(
    host: &str,
    port: u16,
    socket: &str,
) -> Result<(Option<SocketAddr>, Option<PathBuf>), String> {
    let tcp = if !host.is_empty() && port != 0 {
        let addr = format!("{host}:{port}")
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid listen address {host}:{port}: {e}"))?;
        Some(addr)
    } else {
        None
    };
    let unix = if !socket.is_empty() {
        Some(PathBuf::from(socket))
    } else {
        None
    };
    if tcp.is_none() && unix.is_none() {
        return Err(
            "Server not configured to listen on either -socket or -host and -port".to_owned(),
        );
    }
    Ok((tcp, unix))
}

/// One-shot startup catch-up helper for TLS `ClientAuth` and TCP readiness when
/// `wait_initial_load` timed out.
///
/// Disarms itself atomically on the first invocation so subsequent runtime
/// `SET GLOBAL require_secure_transport` toggles never rebuild TLS `ClientAuth` or regenerate
/// `auto-tls` certificates. Publishes `server_ready = true` strictly AFTER any TLS rebuild
/// succeeds (and only from the single invocation that disarmed `armed`) so no TCP login can
/// race ahead of the TLS config swap.
///
/// If `rebuild` fails, matches Go `NewServer` / `createServer` (`pkg/server/server.go:271-273`,
/// `cmd/tidb-server/main.go:866-869`): leaves `server_ready = false` permanently and invokes
/// `on_fatal(err)` to halt startup with Go's exact error rather than serving with stale TLS.
// glue: one-shot startup TLS ClientAuth catch-up
fn try_startup_tls_catchup<F, OnFatal>(
    armed: &std::sync::atomic::AtomicBool,
    server_ready: &std::sync::atomic::AtomicBool,
    has_tls: bool,
    initial_rst: bool,
    current_rst: bool,
    rebuild: F,
    on_fatal: OnFatal,
) -> bool
where
    F: FnOnce(bool) -> Result<(), tidb_base::Error>,
    OnFatal: FnOnce(tidb_base::Error),
{
    if !armed.swap(false, std::sync::atomic::Ordering::AcqRel) {
        return false;
    }
    let rebuilt = if has_tls && current_rst != initial_rst {
        if let Err(err) = rebuild(current_rst) {
            on_fatal(err);
            return false;
        }
        true
    } else {
        false
    };
    server_ready.store(true, std::sync::atomic::Ordering::SeqCst);
    rebuilt
}

/// Resolves the host name to publish in the `hostname` global system variable.
fn system_hostname() -> String {
    if let Ok(name) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    std::env::var("HOSTNAME")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_owned())
}

/// Applies Go's `cmd/tidb-server/main.go:setGlobalVars` (770-784, 823-826) startup config
/// onto global system variables and runtime diagnostic recorders so `SHOW [GLOBAL] VARIABLES`,
/// `SELECT @@...`, `INFORMATION_SCHEMA.DEADLOCKS`, and `INFORMATION_SCHEMA.TRX_SUMMARY` reflect
/// the server's config.
// go-part: setGlobalVars (cmd/tidb-server/main.go:770-784, 823-826)
fn apply_startup_global_vars(cfg: &tidb_base::config::Config, effective_port: u16) {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_base::mysql::{Priority2Str, str2_priority};
    use tidb_sessionctx::variable::set_sys_var;
    use tidb_sessionctx::variable::tidb_vars::ForcePriority;
    use tidb_sessionctx::variable::varsutil::bool_to_on_off;

    let priority = str2_priority(&cfg.performance.force_priority);
    ForcePriority.store(priority.0 as i32, SeqCst);
    let priority_str = Priority2Str
        .get(&priority)
        .copied()
        .unwrap_or("NO_PRIORITY");
    set_sys_var("tidb_force_priority", priority_str);
    set_sys_var(
        "tidb_opt_distinct_agg_push_down",
        bool_to_on_off(cfg.performance.distinct_agg_push_down),
    );
    set_sys_var(
        "tidb_opt_projection_push_down",
        bool_to_on_off(cfg.performance.projection_push_down),
    );
    set_sys_var("port", &effective_port.to_string());
    if !cfg.socket.is_empty() {
        set_sys_var("socket", &cfg.socket);
    }
    if !cfg.path.is_empty() {
        set_sys_var("datadir", &cfg.path);
    }
    set_sys_var("tidb_slow_query_file", &cfg.log.slow_query_file);
    if let Some(engines) = &cfg.isolation_read.engines {
        set_sys_var("tidb_isolation_read_engines", &engines.join(","));
    }
    set_sys_var(
        "tidb_enforce_mpp",
        bool_to_on_off(cfg.performance.enforce_mpp),
    );
    set_sys_var(
        "tidb_constraint_check_in_place_pessimistic",
        bool_to_on_off(cfg.pessimistic_txn.constraint_check_in_place_pessimistic),
    );
    set_sys_var("hostname", &system_hostname());
    // `cmd/tidb-server/main.go:823`: hides the integer display width in `FieldType` strings
    // (EXPLAIN casts print `bigint BINARY`, not `bigint(20) BINARY`).
    tidb_parser::types::TiDBStrictIntegerDisplayWidth
        .store(cfg.deprecate_integer_display_width, SeqCst);
    // `cmd/tidb-server/main.go:824`: configure `INFORMATION_SCHEMA.DEADLOCKS` history capacity.
    tidb_executor::deadlock_history::GlobalDeadlockHistory
        .resize(cfg.pessimistic_txn.deadlock_history_capacity);
    // `cmd/tidb-server/main.go:825-826`: configure `INFORMATION_SCHEMA.TRX_SUMMARY` recorder.
    tidb_sessionctx::txninfo::RECORDER
        .resize_summaries(cfg.trx_summary.transaction_summary_capacity);
    tidb_sessionctx::txninfo::RECORDER.set_min_duration(Duration::from_millis(
        cfg.trx_summary.transaction_id_digest_min_duration as u64,
    ));
    if cfg.instance.expensive_query_time_threshold > 0 {
        tidb_sessionctx::variable::tidb_vars::ExpensiveQueryTimeThreshold
            .store(cfg.instance.expensive_query_time_threshold, SeqCst);
    }
    if cfg.instance.expensive_txn_time_threshold > 0 {
        tidb_sessionctx::variable::tidb_vars::ExpensiveTxnTimeThreshold
            .store(cfg.instance.expensive_txn_time_threshold, SeqCst);
    }
    // Install `tidb_store_limit` fan-out hook before `sync_readonly_memory_globals` so startup
    // config `[tikv-client] store-limit` and subsequent `SysVarSync` updates reach every live
    // `TransactionClient` (both data-plane and control-plane, #1602).
    tidb_store::driver::install_store_limit_hook();
    if cfg.tikv_client.store_limit > 0 {
        set_sys_var("tidb_store_limit", &cfg.tikv_client.store_limit.to_string());
    }
    // Initialize the whitelisted global atomics (memory/OOM/log, binary plan, store limit) from
    // defaults (and config overrides if set) so ServerMemoryLimit and StoreLimit are active even
    // when `--schema-sync=false`.
    let cfg_query_log_max_len =
        (cfg.log.query_log_max_len > 0).then(|| cfg.log.query_log_max_len.to_string());
    tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
        if name == "tidb_query_log_max_len" {
            cfg_query_log_max_len.clone()
        } else {
            None
        }
    });
    // Go `cmd/tidb-server/main.go:808`: `executor.GlobalDiskUsageTracker.SetBytesLimit(cfg.TempStorageQuota)`.
    tidb_executor::select::GLOBAL_DISK_USAGE_TRACKER.set_bytes_limit(cfg.temp_storage_quota);
}

/// Verifies that the configured `tmp-storage-quota` does not exceed the available capacity of
/// `temp_storage_path`, matching Go `cmd/tidb-server/main.go:354-365`.
// go-part: checkTempStorageQuota (cmd/tidb-server/main.go:354-365)
fn check_temp_storage_quota(cfg: &tidb_base::config::Config) -> Result<(), String> {
    if cfg.temp_storage_quota >= 0 {
        let capacity_byte = tidb_memory::sys_storage::get_target_directory_capacity(
            std::path::Path::new(&cfg.temp_storage_path),
        )
        .map_err(|e| e.to_string())?;
        if capacity_byte < cfg.temp_storage_quota as u64 {
            return Err(format!(
                "value of [tmp-storage-quota]({} byte) exceeds the capacity({} byte) of the [{}] directory",
                cfg.temp_storage_quota, capacity_byte, cfg.temp_storage_path
            ));
        }
    }
    Ok(())
}

/// Worker threads of the multi-threaded runtime (tokio: `TOKIO_WORKER_THREADS`, else the
/// available parallelism), reported as `tidb_server_maxprocs` (Go: `GOMAXPROCS`).
fn worker_threads() -> usize {
    std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
}

/// The IP published in the server info: --advertise-address, else `host` unless it is a
/// wildcard, else the local address of a route to the first PD endpoint.
fn advertise_ip(args: &Args, host: &str) -> IpAddr {
    if let Some(ip) = args.advertise_address {
        return ip;
    }
    if let Ok(ip) = host.parse::<IpAddr>()
        && !ip.is_unspecified()
    {
        return ip;
    }
    let pd = args
        .pd
        .first()
        .map(String::as_str)
        .unwrap_or("127.0.0.1:2379");
    let pd = pd
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    std::net::UdpSocket::bind("0.0.0.0:0")
        .and_then(|s| {
            s.connect(pd)?;
            s.local_addr()
        })
        .map(|a| a.ip())
        .unwrap_or(IpAddr::from([127, 0, 0, 1]))
}

/// TLS configuration from the flags, mirroring TiDB's `LoadTLSCertificates`: the given
/// certificate and key, else an auto-generated self-signed certificate if `--auto-tls`.
fn tls_config(args: &Args) -> std::io::Result<Option<TlsConfig>> {
    if let (Some(cert), Some(key)) = (&args.ssl_cert, &args.ssl_key) {
        let config = tls::load_tls_config(cert, key, args.ssl_ca.as_deref())?;
        tidb_base::log_info!(
            "mysql protocol server secure connection is enabled",
            "client verification enabled" => args.ssl_ca.is_some(),
        );
        return Ok(Some(config));
    }
    if !args.auto_tls {
        tidb_base::log_info!("TLS is disabled (no --ssl-cert/--ssl-key and --auto-tls=false)",);
        return Ok(None);
    }
    let mut names = vec!["localhost"];
    if !args.host.is_empty()
        && args.host != "0.0.0.0"
        && args.host != "::"
        && args.host != "localhost"
    {
        names.push(&args.host);
    }
    let config = tls::auto_tls_config(&names)?;
    tidb_base::log_info!(
        "mysql protocol server secure connection is enabled",
        "client verification enabled" => false,
    );
    Ok(Some(config))
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;

    use tidb_parser::types::{FieldType, TiDBStrictIntegerDisplayWidth};
    use tidb_sessionctx::variable::get_sys_var;
    use tidb_sessionctx::variable::tidb_vars::ForcePriority;

    use super::{
        Args, apply_startup_global_vars, parse_duration, parse_lease, system_hostname,
        toml_sets_top_level_lease, validate_schema_lease_limits,
    };

    #[test]
    fn parse_duration_follows_go() {
        // Go `parseDuration` (cmd/tidb-server/main.go:462-472): bare seconds retry, zero kept
        // (unlike the schema lease, Go does not replace a zero stats lease), negative or
        // unparsable is an error (the caller logs FATAL "invalid lease duration").
        assert_eq!(parse_duration("3s").unwrap(), Duration::from_secs(3));
        assert_eq!(parse_duration("3").unwrap(), Duration::from_secs(3));
        assert_eq!(parse_duration("100ms").unwrap(), Duration::from_millis(100));
        assert_eq!(parse_duration("0").unwrap(), Duration::ZERO);
        assert!(parse_duration("-1s").is_err());
        assert!(parse_duration("-1").is_err());
        assert!(parse_duration("soon").is_err());
    }

    #[test]
    fn cli_auto_tls_default_is_false_per_r41() {
        let args = Args::parse_from(["tidb-server"]);
        assert!(
            !args.auto_tls,
            "R41 / #473: --auto-tls must default to false"
        );
    }

    #[test]
    fn default_schema_lease_is_45s_and_max_staleness_validated() {
        let args = Args::try_parse_from(["tidb-server", "--pd", "127.0.0.1:2379"]).unwrap();
        assert_eq!(args.lease, "45s");
        let parsed = parse_lease(&args.lease).unwrap();
        assert_eq!(parsed, Duration::from_secs(45));

        // Go cmd/tidb-server/main.go:463-472,712-719 parity:
        // - bare seconds retry (`"45"` -> 45s)
        assert_eq!(parse_lease("45").unwrap(), Duration::from_secs(45));
        assert_eq!(parse_lease("45s").unwrap(), Duration::from_secs(45));
        assert_eq!(parse_lease("15s").unwrap(), Duration::from_secs(15));
        assert_eq!(parse_lease("500ms").unwrap(), Duration::from_millis(500));
        // - == 0 warns (with dur.String() == "0s") and falls back to default (45s)
        assert_eq!(parse_lease("0s").unwrap(), Duration::from_secs(45));
        assert_eq!(parse_lease("0").unwrap(), Duration::from_secs(45));
        // - negative or invalid string returns Err (caller logs FATAL "invalid lease duration" and exits 1)
        assert!(parse_lease("-5s").is_err());
        assert!(parse_lease("-5").is_err());
        assert!(parse_lease("not-a-duration").is_err());

        // TOML top-level `lease` detection.
        assert!(!toml_sets_top_level_lease(""));
        assert!(!toml_sets_top_level_lease(
            "# lease = \"15s\"\n[log]\nlevel = \"info\"\nlease = \"15s\"\n"
        ));
        assert!(toml_sets_top_level_lease("lease = \"15s\"\n[log]\n"));
        assert!(toml_sets_top_level_lease("\"lease\" = \"45\"\n"));
        assert!(toml_sets_top_level_lease(
            "desc = \"\"\"\n[not_a_section]\n\"\"\"\nlease = \"30s\"\n"
        ));

        // Default max_staleness == lease (45s) passes; max_staleness < lease is rejected.
        assert!(validate_schema_lease_limits(parsed, parsed).is_ok());
        assert!(validate_schema_lease_limits(parsed, Duration::from_secs(60)).is_ok());
        let err = validate_schema_lease_limits(parsed, Duration::from_secs(30)).unwrap_err();
        assert!(err.contains("must not be shorter"), "{err}");
    }

    #[test]
    fn schema_sync_engine_poc_flag_is_removed() {
        let default_args = Args::try_parse_from(["tidb-server", "--pd", "127.0.0.1:2379"]).unwrap();
        assert!(default_args.schema_sync);

        let poc_rejected = Args::try_parse_from([
            "tidb-server",
            "--pd",
            "127.0.0.1:2379",
            "--schema-sync-engine=poc",
        ]);
        assert!(
            poc_rejected.is_err(),
            "retired --schema-sync-engine=poc flag must be rejected"
        );
    }

    /// The settings that chose the prototype accept only the value of the ported stack; the
    /// retired values say why they are refused.
    #[test]
    fn retired_engine_settings_are_refused() {
        let parse = |extra: &[&str]| {
            Args::try_parse_from(
                ["tidb-server", "--pd", "127.0.0.1:2379"]
                    .iter()
                    .chain(extra),
            )
            .map_err(|e| e.to_string())
        };
        let default_args = parse(&[]).unwrap();
        assert_eq!(default_args.new_stack, "strict");
        assert_eq!(default_args.protocol_engine, "server");
        parse(&[
            "--new-stack=strict",
            "--protocol-engine=server",
            "--schema-sync=true",
        ])
        .unwrap();
        for (arg, why) in [
            ("--new-stack=off", "the prototype SQL engine is retired"),
            (
                "--new-stack=fallback",
                "the prototype SQL engine is retired",
            ),
            ("--new-stack=other", "the only value is `strict`"),
            (
                "--protocol-engine=poc",
                "the prototype protocol engine is retired",
            ),
            ("--protocol-engine=other", "the only value is `server`"),
            ("--schema-sync=false", "cannot run without the schema sync"),
        ] {
            let err = parse(&[arg]).unwrap_err();
            assert!(err.contains(why), "{arg}: {err}");
            assert!(err.contains("remove this setting"), "{arg}: {err}");
        }
    }

    #[test]
    fn startup_global_vars_match_config() {
        let base = tidb_base::config::Config::default();
        let cfg = tidb_base::config::Config {
            socket: "/tmp/test-tidb-{Port}.sock".replace("{Port}", "4401"),
            path: "/tmp/tidb-data".to_owned(),
            log: tidb_base::config::Log {
                slow_query_file: "/var/log/tidb-slow.log".to_owned(),
                ..base.log
            },
            isolation_read: tidb_base::config::IsolationRead {
                engines: Some(vec!["tikv".to_owned(), "tidb".to_owned()]),
            },
            performance: tidb_base::config::Performance {
                force_priority: "HIGH_PRIORITY".to_owned(),
                distinct_agg_push_down: true,
                projection_push_down: false,
                enforce_mpp: true,
                ..base.performance
            },
            pessimistic_txn: tidb_base::config::PessimisticTxn {
                constraint_check_in_place_pessimistic: false,
                ..base.pessimistic_txn
            },
            ..base
        };

        apply_startup_global_vars(&cfg, 4401);

        assert_eq!(get_sys_var("port").unwrap().value, "4401");
        assert_eq!(
            get_sys_var("socket").unwrap().value,
            "/tmp/test-tidb-4401.sock"
        );
        assert_eq!(get_sys_var("datadir").unwrap().value, "/tmp/tidb-data");
        assert_eq!(
            get_sys_var("tidb_slow_query_file").unwrap().value,
            "/var/log/tidb-slow.log"
        );
        assert_eq!(
            get_sys_var("tidb_isolation_read_engines").unwrap().value,
            "tikv,tidb"
        );
        assert_eq!(
            get_sys_var("tidb_force_priority").unwrap().value,
            "HIGH_PRIORITY"
        );
        assert_eq!(
            ForcePriority.load(SeqCst),
            tidb_base::mysql::HighPriority.0 as i32
        );
        assert_eq!(
            get_sys_var("tidb_opt_distinct_agg_push_down")
                .unwrap()
                .value,
            "ON"
        );
        assert_eq!(
            get_sys_var("tidb_opt_projection_push_down").unwrap().value,
            "OFF"
        );
        assert_eq!(get_sys_var("tidb_enforce_mpp").unwrap().value, "ON");
        assert_eq!(
            get_sys_var("tidb_constraint_check_in_place_pessimistic")
                .unwrap()
                .value,
            "OFF"
        );
        assert_eq!(get_sys_var("hostname").unwrap().value, system_hostname());
        assert!(!system_hostname().is_empty());

        // `deprecate-integer-display-length` (Go default true) reaches the parser's
        // `TiDBStrictIntegerDisplayWidth` as in Go's `setGlobalVars`, so the cast target of an
        // EXPLAIN prints like Go: `bigint BINARY` (`bigint(23) BINARY` when turned off). Kept in
        // this test because `apply_startup_global_vars` writes process-wide globals.
        let mut cast_tp = FieldType::new(tidb_base::mysql::TypeLonglong);
        cast_tp.set_flen(23);
        cast_tp.set_decimal(0);
        cast_tp.set_charset("binary");
        cast_tp.set_collate("binary");
        cast_tp.add_flag(tidb_base::mysql::BinaryFlag);

        // Go's default config (`NewConfig`): `deprecate-integer-display-length = true`.
        let mut cfg = tidb_base::config::new_config();
        assert!(cfg.deprecate_integer_display_width);
        apply_startup_global_vars(&cfg, 4401);
        assert!(TiDBStrictIntegerDisplayWidth.load(SeqCst));
        assert_eq!(cast_tp.to_string(), "bigint BINARY");

        cfg.deprecate_integer_display_width = false;
        apply_startup_global_vars(&cfg, 4401);
        assert_eq!(cast_tp.to_string(), "bigint(23) BINARY");

        cfg.deprecate_integer_display_width = true;
        apply_startup_global_vars(&cfg, 4401);
        assert_eq!(cast_tp.to_string(), "bigint BINARY");

        // `cmd/tidb-server/main.go:825-826`: `[transaction-summary]` reaches `txninfo::RECORDER`.
        let rec = &tidb_sessionctx::txninfo::RECORDER;
        rec.clean();
        let old_ts = (1700000000000u64 << 18) | 1;
        // Default config has min_duration = 2147483647ms (~24.8 days), so a recent txn is skipped.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let recent_ts = (now_ms << 18) | 1;
        rec.on_trx_end(recent_ts, &["recent_dig".to_owned()]);
        assert!(rec.dump_trx_summary().is_empty());

        // Configured capacity & min_duration = 0 records completed txns up to capacity.
        cfg.trx_summary.transaction_summary_capacity = 2;
        cfg.trx_summary.transaction_id_digest_min_duration = 0;
        apply_startup_global_vars(&cfg, 4401);
        rec.on_trx_end(old_ts, &["dig_1".to_owned()]);
        rec.on_trx_end(old_ts, &["dig_2".to_owned()]);
        rec.on_trx_end(old_ts, &["dig_3".to_owned()]);
        assert_eq!(
            rec.dump_trx_summary().len(),
            2,
            "configured [transaction-summary] capacity and min_duration must reach RECORDER"
        );

        // `cmd/tidb-server/main.go:824`: `[pessimistic-txn].deadlock-history-capacity` reaches
        // `deadlock_history::GlobalDeadlockHistory`.
        let dl_hist = &tidb_executor::deadlock_history::GlobalDeadlockHistory;
        dl_hist.clear();
        cfg.pessimistic_txn.deadlock_history_capacity = 2;
        apply_startup_global_vars(&cfg, 4401);
        for _ in 0..3 {
            dl_hist.push(tidb_executor::deadlock_history::DeadlockRecord {
                occur_time: tidb_base::gostd::time::Time::zero(),
                wait_chain: Vec::new(),
                id: 0,
                is_retryable: false,
            });
        }
        assert_eq!(
            dl_hist.get_all().len(),
            2,
            "configured [pessimistic-txn].deadlock-history-capacity must reach GlobalDeadlockHistory"
        );
        cfg.pessimistic_txn.deadlock_history_capacity = tidb_base::config::new_config()
            .pessimistic_txn
            .deadlock_history_capacity;
        apply_startup_global_vars(&cfg, 4401);
        dl_hist.clear();

        // Restore recorder to clean default state.
        cfg.trx_summary = tidb_base::config::default_trx_summary();
        apply_startup_global_vars(&cfg, 4401);
        rec.clean();

        // `tmp-storage-quota` reaches `GLOBAL_DISK_USAGE_TRACKER` (Go `main.go:808`), kept in this
        // test so process-wide `apply_startup_global_vars` mutations never race in parallel tests.
        let prev_disk_limit = tidb_executor::select::GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit();
        cfg.temp_storage_quota = 1_048_576;
        apply_startup_global_vars(&cfg, 4401);
        assert_eq!(
            tidb_executor::select::GLOBAL_DISK_USAGE_TRACKER.get_bytes_limit(),
            1_048_576
        );
        cfg.temp_storage_quota = prev_disk_limit;
        apply_startup_global_vars(&cfg, 4401);
    }

    #[test]
    fn startup_tls_catchup_is_one_shot_and_gates_server_ready() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        // Case 1: initial load timed out with rst=false and TLS enabled; first load delivers
        // rst=true -> rebuilds once while `server_ready` stays `false`, then sets `server_ready = true`.
        let armed = AtomicBool::new(true);
        let ready = AtomicBool::new(false);
        let rebuilds = AtomicUsize::new(0);
        let mut last_seen = None;
        let panic_fatal = |err: tidb_base::Error| panic!("unexpected fatal error: {err}");
        assert!(super::try_startup_tls_catchup(
            &armed,
            &ready,
            true,
            false,
            true,
            |rst| {
                assert!(
                    !ready.load(SeqCst),
                    "server_ready must stay false until TLS catch-up rebuild finishes"
                );
                // A concurrent invocation losing `armed.swap(false)` while rebuild is in flight
                // MUST NOT prematurely flip `server_ready` to true.
                assert!(!super::try_startup_tls_catchup(
                    &armed,
                    &ready,
                    true,
                    false,
                    true,
                    |_| {
                        rebuilds.fetch_add(1, SeqCst);
                        Ok(())
                    },
                    panic_fatal,
                ));
                assert!(
                    !ready.load(SeqCst),
                    "concurrent caller must not set server_ready before rebuild finishes"
                );
                rebuilds.fetch_add(1, SeqCst);
                last_seen = Some(rst);
                Ok(())
            },
            panic_fatal,
        ));
        assert!(
            ready.load(SeqCst),
            "server_ready must be true immediately after catch-up finishes"
        );
        assert_eq!(rebuilds.load(SeqCst), 1);
        assert_eq!(last_seen, Some(true));
        // Subsequent runtime toggles MUST NOT rebuild TLS.
        assert!(!super::try_startup_tls_catchup(
            &armed,
            &ready,
            true,
            false,
            false,
            |_| {
                rebuilds.fetch_add(1, SeqCst);
                Ok(())
            },
            panic_fatal,
        ));
        assert!(!super::try_startup_tls_catchup(
            &armed,
            &ready,
            true,
            false,
            true,
            |_| {
                rebuilds.fetch_add(1, SeqCst);
                Ok(())
            },
            panic_fatal,
        ));
        assert_eq!(rebuilds.load(SeqCst), 1);

        // Case 2: initial load timed out with rst=false, first load confirms rst=false -> no
        // rebuild, flips `server_ready = true`, and disarms so later runtime toggles never rebuild.
        let armed2 = AtomicBool::new(true);
        let ready2 = AtomicBool::new(false);
        let rebuilds2 = AtomicUsize::new(0);
        assert!(!super::try_startup_tls_catchup(
            &armed2,
            &ready2,
            true,
            false,
            false,
            |_| {
                rebuilds2.fetch_add(1, SeqCst);
                Ok(())
            },
            panic_fatal,
        ));
        assert!(
            ready2.load(SeqCst),
            "server_ready must become true even when cur == initial_require_tls"
        );
        assert!(!super::try_startup_tls_catchup(
            &armed2,
            &ready2,
            true,
            false,
            true,
            |_| {
                rebuilds2.fetch_add(1, SeqCst);
                Ok(())
            },
            panic_fatal,
        ));
        assert_eq!(rebuilds2.load(SeqCst), 0);

        // Case 3: TLS disabled (`has_tls = false`) and initial load timed out -> skips TLS rebuild
        // even when `cur != initial_require_tls`, and sets `server_ready = true` so plain TCP
        // logins unblock once `RequireSecureTransport` has been loaded.
        let armed3 = AtomicBool::new(true);
        let ready3 = AtomicBool::new(false);
        let rebuilds3 = AtomicUsize::new(0);
        assert!(!super::try_startup_tls_catchup(
            &armed3,
            &ready3,
            false,
            false,
            true,
            |_| {
                rebuilds3.fetch_add(1, SeqCst);
                Ok(())
            },
            panic_fatal,
        ));
        assert!(
            ready3.load(SeqCst),
            "server_ready must become true when TLS is disabled after first sysvar load"
        );
        assert_eq!(rebuilds3.load(SeqCst), 0);
    }

    /// Matching Go `NewServer` / `createServer` (`pkg/server/server.go:271-273`,
    /// `cmd/tidb-server/main.go:866-869`): if `load_tls_certificates` fails during the startup
    /// TLS catch-up, `server_ready` must stay `false`, `on_fatal` must receive Go's exact error,
    /// and subsequent rebuilds must never flip `server_ready` to `true`.
    #[test]
    fn startup_tls_catchup_failure_keeps_server_unready_and_exits_with_go_error() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        // Case 1: missing certificate file -> Go `open <path>: no such file or directory`.
        let missing_cert = std::env::temp_dir().join(format!(
            "tidb-rs-issue-580-missing-cert-{}.pem",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&missing_cert);
        let missing_cert_str = missing_cert.to_string_lossy().into_owned();

        let armed = AtomicBool::new(true);
        let ready = AtomicBool::new(false);
        let fatal_calls = AtomicUsize::new(0);
        let mut fatal_err = None;
        assert!(!super::try_startup_tls_catchup(
            &armed,
            &ready,
            true,
            false,
            true,
            |rst| {
                tidb_server::tls::load_tls_certificates(
                    "",
                    &missing_cert_str,
                    &missing_cert_str,
                    false,
                    4096,
                    "TLSv1.2",
                    "",
                    rst,
                )
                .map(|_| ())
            },
            |err| {
                assert!(
                    !ready.load(SeqCst),
                    "server_ready must stay false when on_fatal is called"
                );
                fatal_calls.fetch_add(1, SeqCst);
                fatal_err = Some(err.to_string());
            },
        ));
        assert!(
            !ready.load(SeqCst),
            "server_ready must remain false after startup TLS catch-up failure"
        );
        assert_eq!(fatal_calls.load(SeqCst), 1);
        assert_eq!(
            fatal_err.as_deref(),
            Some(format!("open {missing_cert_str}: no such file or directory").as_str()),
            "on_fatal must receive Go's exact LoadTLSCertificates error"
        );

        // Subsequent rebuilds (even if they would succeed or skip rebuilding) must NEVER flip
        // `server_ready` to `true` or re-run rebuild/on_fatal.
        let later_rebuilds = AtomicUsize::new(0);
        assert!(!super::try_startup_tls_catchup(
            &armed,
            &ready,
            true,
            false,
            false,
            |_| {
                later_rebuilds.fetch_add(1, SeqCst);
                Ok(())
            },
            |_| {
                fatal_calls.fetch_add(1, SeqCst);
            },
        ));
        assert!(!super::try_startup_tls_catchup(
            &armed,
            &ready,
            true,
            false,
            true,
            |_| {
                later_rebuilds.fetch_add(1, SeqCst);
                Ok(())
            },
            |_| {
                fatal_calls.fetch_add(1, SeqCst);
            },
        ));
        assert!(
            !ready.load(SeqCst),
            "subsequent rebuilds must not flip server_ready to true after fatal TLS failure"
        );
        assert_eq!(later_rebuilds.load(SeqCst), 0);
        assert_eq!(fatal_calls.load(SeqCst), 1);

        // Case 2: corrupted PEM file -> Go `tls: failed to find any PEM data in certificate input`.
        let bad_cert = std::env::temp_dir().join(format!(
            "tidb-rs-issue-580-bad-cert-{}.pem",
            std::process::id()
        ));
        std::fs::write(&bad_cert, b"not-a-valid-pem").unwrap();
        let bad_cert_str = bad_cert.to_string_lossy().into_owned();

        let armed2 = AtomicBool::new(true);
        let ready2 = AtomicBool::new(false);
        let mut fatal_err2 = None;
        assert!(!super::try_startup_tls_catchup(
            &armed2,
            &ready2,
            true,
            false,
            true,
            |rst| {
                tidb_server::tls::load_tls_certificates(
                    "",
                    &bad_cert_str,
                    &bad_cert_str,
                    false,
                    4096,
                    "TLSv1.2",
                    "",
                    rst,
                )
                .map(|_| ())
            },
            |err| {
                fatal_err2 = Some(err.to_string());
            },
        ));
        let _ = std::fs::remove_file(&bad_cert);
        assert!(!ready2.load(SeqCst));
        assert_eq!(
            fatal_err2.as_deref(),
            Some("tls: failed to find any PEM data in certificate input")
        );
    }

    #[test]
    fn resolve_server_listen_targets_matches_go_port_zero_rules() {
        // port == 0 without socket MUST fail with Go's exact error (never bind ephemeral port 0).
        let err = super::resolve_server_listen_targets("127.0.0.1", 0, "").unwrap_err();
        assert_eq!(
            err,
            "Server not configured to listen on either -socket or -host and -port"
        );

        // empty host and empty socket MUST also fail with Go's exact error.
        let err = super::resolve_server_listen_targets("", 4001, "").unwrap_err();
        assert_eq!(
            err,
            "Server not configured to listen on either -socket or -host and -port"
        );

        // port == 0 with socket listens on Unix socket ONLY (no TCP listener).
        let (tcp, unix) =
            super::resolve_server_listen_targets("127.0.0.1", 0, "/tmp/tidb-test.sock").unwrap();
        assert!(tcp.is_none(), "port=0 must not enable TCP listener");
        assert_eq!(unix, Some(std::path::PathBuf::from("/tmp/tidb-test.sock")));

        // non-zero port with socket enables both TCP and Unix listeners.
        let (tcp, unix) =
            super::resolve_server_listen_targets("127.0.0.1", 4001, "/tmp/tidb-4001.sock").unwrap();
        assert_eq!(tcp, Some("127.0.0.1:4001".parse().unwrap()));
        assert_eq!(unix, Some(std::path::PathBuf::from("/tmp/tidb-4001.sock")));
    }

    #[test]
    fn tikv_connections_cli_vs_toml_precedence() {
        use clap::{CommandFactory, FromArgMatches};

        let parse = |argv: &[&str]| {
            let matches = Args::command().try_get_matches_from(argv).unwrap();
            let args = Args::from_arg_matches(&matches).unwrap();
            super::cli_tikv_connections(&matches, &args)
        };

        let load_toml_conns = |cli_override: Option<usize>| {
            let mut cfg = tidb_base::config::new_config();
            cfg.load_data(
                "tikv-conns.toml",
                b"[tikv-client]\ngrpc-connection-count = 8\n",
            )
            .unwrap();
            if let Some(conns) = cli_override {
                cfg.tikv_client.grpc_connection_count = conns.max(1);
            }
            cfg.tikv_client.grpc_connection_count
        };

        // Without --tikv-connections on CLI, TOML grpc-connection-count wins (8, not CLI default 4).
        let cli_none = parse(&[
            "tidb-server",
            "--pd",
            "127.0.0.1:2379",
            "--config",
            "t.toml",
        ]);
        assert_eq!(cli_none, None);
        assert_eq!(load_toml_conns(cli_none), 8);

        // Even when --tikv-connections explicitly passes the default value 4, CLI overrides TOML.
        let cli_explicit_default = parse(&[
            "tidb-server",
            "--pd",
            "127.0.0.1:2379",
            "--config",
            "t.toml",
            "--tikv-connections",
            "4",
        ]);
        assert_eq!(cli_explicit_default, Some(4));
        assert_eq!(load_toml_conns(cli_explicit_default), 4);

        // Explicit --tikv-connections with a custom value overrides TOML.
        let cli_explicit_custom = parse(&[
            "tidb-server",
            "--pd",
            "127.0.0.1:2379",
            "--config",
            "t.toml",
            "--tikv-connections",
            "12",
        ]);
        assert_eq!(cli_explicit_custom, Some(12));
        assert_eq!(load_toml_conns(cli_explicit_custom), 12);

        // Without --config or --tikv-connections, new_config() provides 4 connections.
        assert_eq!(parse(&["tidb-server", "--pd", "127.0.0.1:2379"]), None);
        assert_eq!(
            tidb_base::config::new_config()
                .tikv_client
                .grpc_connection_count,
            4
        );
    }

    #[test]
    fn shadow_exec_cli_flags_default_off_and_parse_custom_values() {
        let default_args = Args::try_parse_from(["tidb-server"]).unwrap();
        assert!(!default_args.shadow_exec_enabled);
        assert!(default_args.shadow_mismatch_log.is_none());
        assert_eq!(
            default_args.shadow_mismatch_buffer_size,
            tidb_server::shadow_compare::DEFAULT_SHADOW_MISMATCH_BUFFER_SIZE
        );
        assert_eq!(default_args.shadow_schema_wait_timeout, "200ms");
        assert_eq!(
            super::parse_shadow_schema_wait_timeout(&default_args.shadow_schema_wait_timeout)
                .unwrap(),
            Duration::from_millis(200)
        );
        assert_eq!(
            super::parse_shadow_schema_wait_timeout("0s").unwrap(),
            Duration::ZERO
        );

        let custom_args = Args::try_parse_from([
            "tidb-server",
            "--shadow-exec-enabled=true",
            "--shadow-mismatch-log",
            "/tmp/shadow-mismatches.jsonl",
            "--shadow-mismatch-buffer-size",
            "250",
            "--shadow-schema-wait-timeout",
            "50ms",
        ])
        .unwrap();
        assert!(custom_args.shadow_exec_enabled);
        assert_eq!(
            custom_args.shadow_mismatch_log.as_deref(),
            Some(std::path::Path::new("/tmp/shadow-mismatches.jsonl"))
        );
        assert_eq!(custom_args.shadow_mismatch_buffer_size, 250);
        assert_eq!(
            super::parse_shadow_schema_wait_timeout(&custom_args.shadow_schema_wait_timeout)
                .unwrap(),
            Duration::from_millis(50)
        );
        assert!(super::parse_shadow_schema_wait_timeout("-5ms").is_err());
    }

    #[test]
    fn temp_dir_and_tmp_storage_cli_flags_and_help_extension_markers() {
        use clap::{CommandFactory, FromArgMatches};

        let help = Args::command().render_long_help().to_string();
        assert!(
            help.contains("--temp-dir"),
            "help must document --temp-dir: {help}"
        );
        assert!(
            help.contains("--tmp-storage-path") && help.contains("[tidb-rs CLI extension]"),
            "help must mark --tmp-storage-path as a tidb-rs CLI extension"
        );
        assert!(
            help.contains("--tmp-storage-quota") && help.contains("[tidb-rs CLI extension]"),
            "help must mark --tmp-storage-quota as a tidb-rs CLI extension"
        );

        let matches = Args::command()
            .try_get_matches_from([
                "tidb-server",
                "--pd",
                "127.0.0.1:2379",
                "--temp-dir",
                "/var/tmp/custom-tidb",
                "--tmp-storage-path",
                "/var/tmp/custom-spill",
                "--tmp-storage-quota",
                "-1",
            ])
            .unwrap();
        let args = Args::from_arg_matches(&matches).unwrap();
        assert_eq!(args.temp_dir.as_deref(), Some("/var/tmp/custom-tidb"));
        assert_eq!(
            args.tmp_storage_path.as_deref(),
            Some("/var/tmp/custom-spill")
        );
        assert_eq!(args.tmp_storage_quota, Some(-1));

        // --temp-dir and --tmp-storage-path map to distinct Config fields (never aliases).
        let mut cfg = tidb_base::config::new_config();
        cfg.temp_dir = args.temp_dir.clone().unwrap();
        cfg.temp_storage_path = args.tmp_storage_path.clone().unwrap();
        cfg.temp_storage_quota = args.tmp_storage_quota.unwrap();
        cfg.update_temp_storage_path();
        assert_eq!(cfg.temp_dir, "/var/tmp/custom-tidb");
        assert!(
            cfg.temp_storage_path.starts_with("/var/tmp/custom-spill/"),
            "resolved temp_storage_path={}",
            cfg.temp_storage_path
        );
        assert_eq!(cfg.temp_storage_quota, -1);

        // Verify TOML vs CLI override precedence for --temp-dir, --tmp-storage-path, --tmp-storage-quota.
        let mut toml_cfg = tidb_base::config::new_config();
        toml_cfg
            .load_data(
                "tmp-storage.toml",
                b"temp-dir = \"/var/tmp/toml-temp\"\ntmp-storage-path = \"/var/tmp/toml-spill\"\ntmp-storage-quota = 2048\n",
            )
            .unwrap();
        assert_eq!(toml_cfg.temp_dir, "/var/tmp/toml-temp");
        assert_eq!(toml_cfg.temp_storage_path, "/var/tmp/toml-spill");
        assert_eq!(toml_cfg.temp_storage_quota, 2048);

        // When CLI flags are omitted, TOML values survive.
        let no_cli = Args::command()
            .try_get_matches_from(["tidb-server", "--pd", "127.0.0.1:2379"])
            .unwrap();
        let no_cli_args = Args::from_arg_matches(&no_cli).unwrap();
        assert!(no_cli_args.temp_dir.is_none());
        assert!(no_cli_args.tmp_storage_path.is_none());
        assert!(no_cli_args.tmp_storage_quota.is_none());

        // When CLI flags are passed, CLI overrides TOML cleanly (and --temp-dir never aliases tmp-storage-path).
        let cli_matches = Args::command()
            .try_get_matches_from([
                "tidb-server",
                "--pd",
                "127.0.0.1:2379",
                "--temp-dir",
                "/var/tmp/cli-temp",
                "--tmp-storage-path",
                "/var/tmp/cli-spill",
                "--tmp-storage-quota",
                "1048576",
            ])
            .unwrap();
        let cli_args = Args::from_arg_matches(&cli_matches).unwrap();
        if cli_matches.value_source("temp_dir") == Some(clap::parser::ValueSource::CommandLine)
            && let Some(ref d) = cli_args.temp_dir
        {
            toml_cfg.temp_dir.clone_from(d);
        }
        if cli_matches.value_source("tmp_storage_path")
            == Some(clap::parser::ValueSource::CommandLine)
            && let Some(ref p) = cli_args.tmp_storage_path
        {
            toml_cfg.temp_storage_path.clone_from(p);
        }
        if cli_matches.value_source("tmp_storage_quota")
            == Some(clap::parser::ValueSource::CommandLine)
            && let Some(q) = cli_args.tmp_storage_quota
        {
            toml_cfg.temp_storage_quota = q;
        }
        toml_cfg.update_temp_storage_path();
        assert_eq!(toml_cfg.temp_dir, "/var/tmp/cli-temp");
        assert!(
            toml_cfg
                .temp_storage_path
                .starts_with("/var/tmp/cli-spill/")
        );
        assert_eq!(toml_cfg.temp_storage_quota, 1_048_576);
    }

    #[test]
    fn check_temp_storage_quota_validates_against_directory_capacity() {
        let dir =
            std::env::temp_dir().join(format!("tidb-rs-poc-quota-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let mut cfg = tidb_base::config::new_config();
        cfg.temp_storage_path = dir.to_string_lossy().into_owned();

        // Unlimited (-1) always succeeds.
        cfg.temp_storage_quota = -1;
        assert!(super::check_temp_storage_quota(&cfg).is_ok());

        // Small quota within available disk space succeeds.
        cfg.temp_storage_quota = 1024;
        assert!(super::check_temp_storage_quota(&cfg).is_ok());

        // Absurdly huge quota fails with exact Go message format.
        cfg.temp_storage_quota = i64::MAX;
        let err = super::check_temp_storage_quota(&cfg).unwrap_err();
        assert!(
            err.starts_with(&format!(
                "value of [tmp-storage-quota]({} byte) exceeds the capacity(",
                i64::MAX
            )),
            "unexpected quota error: {err}"
        );
        assert!(
            err.ends_with(&format!(" of the [{}] directory", cfg.temp_storage_path)),
            "unexpected quota error suffix: {err}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
