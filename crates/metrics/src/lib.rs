//! Prometheus metrics of tidb-rs, named, labelled and bucketed exactly like Go TiDB v8.5.8 so
//! the stock TiDB Grafana dashboard shows the node (see `docs/adr/0006-metrics.md` for the
//! table of Go sources and the semantic deviations).
//!
//! Everything is registered in the `prometheus` crate's default registry, which tikv-client
//! (`tidb_tikvclient_*`, `pd_client_*`) uses too; [`gather_text`] renders all of it in Go's
//! text format ([`encode`]).
//!
//! Hot-path cost: every series that statements touch is a pre-resolved child (an `Arc` to the
//! counter or histogram) kept in a static, created once on first use or at [`init`]. Recording
//! is then a few relaxed atomic adds, with no label hashing, locking or allocation.

#![forbid(unsafe_code)]

pub mod encode;
pub mod golden;
pub mod process;
pub mod registry;
pub mod striped;
pub mod topsql;
pub mod wrapper;

pub use prometheus::{Gauge, Histogram, IntCounter};
pub use registry::toggle_simplified_mode;
pub use striped::StripedIntCounter;
pub use wrapper::{SummaryObserver, SummaryVec};

use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::OnceLock;
use std::time::Duration;

use crate::striped::FlushingCollector;
use prometheus::HistogramOpts;
use prometheus::HistogramVec;
use prometheus::IntCounterVec;
use prometheus::IntGauge;
use prometheus::IntGaugeVec;
use prometheus::Opts;
use prometheus::exponential_buckets;

/// Go `resourcegroup.DefaultResourceGroupName`: every session of this node is in it.
pub const DEFAULT_RESOURCE_GROUP: &str = "default";
/// Go `metrics.LblGeneral`: user (not internal) statements.
pub const GENERAL: &str = "general";
/// The `db` label: Go only fills it with `status.record-db-label = true` (default false).
const NO_DB: &str = "";

/// Go's slow-query threshold (`instance.tidb_slow_log_threshold`, default 300 ms): statements
/// at least this long are observed in `tidb_server_slow_query_process_duration_seconds`.
pub const SLOW_THRESHOLD: Duration = Duration::from_millis(300);

fn exp_buckets(start: f64, factor: f64, count: usize) -> Vec<f64> {
    exponential_buckets(start, factor, count).expect("valid buckets")
}

fn register<C: prometheus::core::Collector + Clone + 'static>(c: C) -> C {
    // A second registration of the same collector (tests running `init` twice) is harmless;
    // any other error (e.g. a real name/label clash) trips in debug/test builds.
    if let Err(err) = prometheus::register(Box::new(c.clone())) {
        debug_assert!(
            matches!(err, prometheus::Error::AlreadyReg),
            "prometheus register failed: {err}"
        );
    }
    c
}

fn counter_vec(ns_sub_name: (&str, &str, &str), help: &str, labels: &[&str]) -> IntCounterVec {
    let (ns, sub, name) = ns_sub_name;
    register(wrapper::new_counter_vec(
        Opts::new(name, help).namespace(ns).subsystem(sub),
        labels,
    ))
}

fn flushing_counter_vec(
    ns_sub_name: (&str, &str, &str),
    help: &str,
    labels: &[&str],
) -> FlushingCollector<IntCounterVec> {
    let (ns, sub, name) = ns_sub_name;
    register(FlushingCollector::new(
        IntCounterVec::new(Opts::new(name, help).namespace(ns).subsystem(sub), labels)
            .expect("valid metric"),
    ))
}

fn histogram_vec(
    ns_sub_name: (&str, &str, &str),
    help: &str,
    buckets: Vec<f64>,
    labels: &[&str],
) -> HistogramVec {
    let (ns, sub, name) = ns_sub_name;
    register(wrapper::new_histogram_vec(
        HistogramOpts::new(name, help)
            .namespace(ns)
            .subsystem(sub)
            .buckets(buckets),
        labels,
    ))
}

fn histogram(ns_sub_name: (&str, &str, &str), help: &str, buckets: Vec<f64>) -> Histogram {
    let (ns, sub, name) = ns_sub_name;
    register(wrapper::new_histogram(
        HistogramOpts::new(name, help)
            .namespace(ns)
            .subsystem(sub)
            .buckets(buckets),
    ))
}

// ---------------------------------------------------------------------------------------------
// Label values.

/// Statement type label (Go `ast.GetStmtLabel`, stored in `StmtCtx.StmtType`), plus
/// `general` for commands that ran no statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum StmtType {
    General,
    Select,
    Use,
    Set,
    Show,
    Begin,
    Commit,
    Rollback,
    Other,
}

impl StmtType {
    const COUNT: usize = 9;

    /// The label value.
    pub fn as_str(self) -> &'static str {
        match self {
            StmtType::General => GENERAL,
            StmtType::Select => "Select",
            StmtType::Use => "Use",
            StmtType::Set => "Set",
            StmtType::Show => "Show",
            StmtType::Begin => "Begin",
            StmtType::Commit => "Commit",
            StmtType::Rollback => "Rollback",
            StmtType::Other => "other",
        }
    }

    /// Parses a known [`StmtType`] label for zero-lock cached child lookup.
    pub fn from_label(s: &str) -> Option<StmtType> {
        match s {
            GENERAL => Some(StmtType::General),
            "Select" => Some(StmtType::Select),
            "Use" => Some(StmtType::Use),
            "Set" => Some(StmtType::Set),
            "Show" => Some(StmtType::Show),
            "Begin" => Some(StmtType::Begin),
            "Commit" => Some(StmtType::Commit),
            "Rollback" => Some(StmtType::Rollback),
            "other" => Some(StmtType::Other),
            _ => None,
        }
    }
}

/// Go `server/metrics.CmdToString`: named commands, others as their decimal number.
pub fn command_label(cmd: u8) -> &'static str {
    static NUMBERS: LazyLock<Vec<String>> =
        LazyLock::new(|| (0..=255u16).map(|n| n.to_string()).collect());
    match cmd {
        0x00 => "Sleep",
        0x01 => "Quit",
        0x02 => "InitDB",
        0x03 => "Query",
        0x0e => "Ping",
        0x04 => "FieldList",
        0x16 => "StmtPrepare",
        0x17 => "StmtExecute",
        0x1c => "StmtFetch",
        0x19 => "StmtClose",
        0x18 => "StmtSendLongData",
        0x1a => "StmtReset",
        0x1b => "SetOption",
        n => &NUMBERS[usize::from(n)],
    }
}

/// The `type` of `tidb_server_execute_error_total` for a MySQL error code (Go
/// `metrics.ExecuteErrorToLabel`: the `class:code` RFC code of a `terror.Error`, `unknown`
/// for other errors). Codes whose Go error class is unambiguous for the statements this node
/// runs get Go's label; the rest are `unknown`.
pub fn error_label(code: u16) -> &'static str {
    match code {
        // parser.ErrParse
        1064 => "parser:1064",
        // infoschema.ErrTableNotExists / ErrDatabaseNotExists
        1146 => "schema:1146",
        1049 => "schema:1049",
        // plannererrors.ErrUnknownColumn / ErrNoDB / ErrNonUniq
        1054 => "planner:1054",
        1046 => "planner:1046",
        1052 => "planner:1052",
        _ => "unknown",
    }
}

/// The commands whose `query_total` children Go creates at start-up
/// (`server/metrics.InitMetricsVars`).
const NAMED_COMMANDS: [u8; 13] = [
    0x00, 0x01, 0x02, 0x03, 0x0e, 0x04, 0x16, 0x17, 0x1c, 0x19, 0x18, 0x1a, 0x1b,
];

/// `tidb_executor_expensive_total` types (Go `executor/metrics`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ExpensiveExec {
    MergeJoin,
    HashJoin,
    HashAgg,
    StreamAgg,
    Sort,
    TopN,
    NestedLoopApply,
    IndexLookUpJoin,
    IndexLookUpExecutor,
    IndexMergeReaderExecutor,
}

const EXPENSIVE_NAMES: [&str; 10] = [
    "MergeJoinExec",
    "HashJoinExec",
    "HashAggExec",
    "StreamAggExec",
    "SortExec",
    "TopNExec",
    "NestedLoopApplyExec",
    "IndexLookUpJoin",
    "IndexLookUpExecutor",
    "IndexMergeReaderExecutor",
];

// ---------------------------------------------------------------------------------------------
// tidb_server_* (Go pkg/metrics/server.go).

pub(crate) static PACKET_IO_BYTES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "packet_io_bytes"),
        "Counters of packet IO bytes.",
        &["type"],
    )
});
static PACKET_IN: LazyLock<IntCounter> =
    LazyLock::new(|| PACKET_IO_BYTES.with_label_values(&["In"]));
static PACKET_OUT: LazyLock<IntCounter> =
    LazyLock::new(|| PACKET_IO_BYTES.with_label_values(&["Out"]));

pub(crate) static QUERY_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "handle_query_duration_seconds"),
        "Bucketed histogram of processing time (s) of handled queries.",
        exp_buckets(0.0005, 2.0, 29),
        &["sql_type", "db", "resource_group"],
    )
});
static QUERY_DURATION_CHILDREN: [OnceLock<Histogram>; StmtType::COUNT] =
    [const { OnceLock::new() }; StmtType::COUNT];
static QUERY_RPC_COUNT_CHILDREN: [OnceLock<Histogram>; StmtType::COUNT] =
    [const { OnceLock::new() }; StmtType::COUNT];
static QUERY_PROCESSED_KEYS_CHILDREN: [OnceLock<Histogram>; StmtType::COUNT] =
    [const { OnceLock::new() }; StmtType::COUNT];
/// `[pessimistic: 0|1][end: Commit=0, Rollback=1, Abort=2][internal: 0|1]`.
static TRANSACTION_DURATION_CHILDREN: [[[OnceLock<Histogram>; 2]; 3]; 2] =
    [const { [const { [const { OnceLock::new() }; 2] }; 3] }; 2];
static ROUTE_NEW_OK: LazyLock<IntCounter> =
    LazyLock::new(|| ROUTE_TOTAL.with_label_values(&["new", "ok"]));

pub(crate) static QUERY_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "query_total"),
        "Counter of queries.",
        &["type", "result", "resource_group"],
    )
});
/// `[ok, error][command byte]`.
static QUERY_TOTAL_CHILDREN: [[OnceLock<IntCounter>; 256]; 2] =
    [const { [const { OnceLock::new() }; 256] }; 2];

pub(crate) static CONNECTIONS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register(
        IntGaugeVec::new(
            Opts::new("connections", "Number of connections.")
                .namespace("tidb")
                .subsystem("server"),
            &["resource_group"],
        )
        .expect("valid metric"),
    )
});
static CONNECTIONS_DEFAULT: LazyLock<IntGauge> =
    LazyLock::new(|| CONNECTIONS.with_label_values(&[DEFAULT_RESOURCE_GROUP]));

pub(crate) static DISCONNECTION_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "disconnection_total"),
        "Counter of connections disconnected.",
        &["result"],
    )
});

pub(crate) static PREPARED_STMTS: LazyLock<Gauge> = LazyLock::new(|| {
    register(wrapper::new_gauge(
        Opts::new("prepared_stmts", "number of prepared statements.")
            .namespace("tidb")
            .subsystem("server"),
    ))
});

pub(crate) static PANIC_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "panic_total"),
        "Counter of panic.",
        &["type"],
    )
});

pub(crate) static EXECUTE_ERROR_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "execute_error_total"),
        "Counter of execute errors.",
        &["type", "db", "resource_group"],
    )
});

pub(crate) static CRITICAL_ERROR_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register(wrapper::new_counter(
        Opts::new("critical_error_total", "Counter of critical errors.")
            .namespace("tidb")
            .subsystem("server"),
    ))
});

pub(crate) static QUERY_RPC_COUNT: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "query_statement_rpc_count"),
        "Bucketed histogram of execution rpc count of handled query statements.",
        exp_buckets(1.0, 1.5, 23),
        &["sql_type", "db"],
    )
});

pub(crate) static QUERY_PROCESSED_KEYS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "query_statement_processed_keys"),
        "Bucketed histogram of processed key count during the scan of handled query statements.",
        exp_buckets(1.0, 2.0, 32),
        &["sql_type", "db"],
    )
});

pub(crate) static SERVER_EVENT_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "event_total"),
        "Counter of tidb-server event.",
        &["type"],
    )
});
static SERVER_EVENT_KILL: LazyLock<IntCounter> =
    LazyLock::new(|| SERVER_EVENT_TOTAL.with_label_values(&["kill"]));
static SERVER_EVENT_START: LazyLock<IntCounter> =
    LazyLock::new(|| SERVER_EVENT_TOTAL.with_label_values(&["server-start"]));
static SERVER_EVENT_STOP: LazyLock<IntCounter> =
    LazyLock::new(|| SERVER_EVENT_TOTAL.with_label_values(&["server-stop"]));

pub(crate) static CONFIG_STATUS: LazyLock<prometheus::GaugeVec> = LazyLock::new(|| {
    register(
        prometheus::GaugeVec::new(
            Opts::new("status", "Status of the TiDB server configurations.")
                .namespace("tidb")
                .subsystem("config"),
            &["type"],
        )
        .expect("valid metric"),
    )
});

pub(crate) static INTERNAL_SESSIONS: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new("internal_sessions", "The total count of internal sessions.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

pub(crate) static HANDSHAKE_ERROR_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new("handshake_error_total", "Counter of hand shake error.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

pub(crate) static READ_FROM_TABLE_CACHE_COLLECTOR: LazyLock<FlushingCollector<IntCounter>> =
    LazyLock::new(|| {
        register(FlushingCollector::new(
            IntCounter::with_opts(
                Opts::new(
                    "read_from_tablecache_total",
                    "Counter of query read from table cache.",
                )
                .namespace("tidb")
                .subsystem("server"),
            )
            .expect("valid metric"),
        ))
    });
static READ_FROM_TABLE_CACHE_TOTAL: LazyLock<Arc<StripedIntCounter>> =
    LazyLock::new(|| READ_FROM_TABLE_CACHE_COLLECTOR.striped());

/// Go `metrics.LoadTableCacheDurationHistogram` (`pkg/metrics/server.go:373`).
/// Keeps Go's exact name, Help text, buckets (`ExponentialBuckets(1, 2, 30)`), and seconds
/// observation unit per `#1273` / `specs/D06.4-table/cached-table-spec.md` §5.
pub(crate) static LOAD_TABLE_CACHE_DURATION_SECONDS: LazyLock<Histogram> = LazyLock::new(|| {
    register(
        Histogram::with_opts(
            HistogramOpts::new(
                "load_table_cache_seconds",
                "Duration (us) for loading table cache.",
            )
            .namespace("tidb")
            .subsystem("server")
            .buckets(exp_buckets(1.0, 2.0, 30)),
        )
        .expect("valid metric"),
    )
});

pub(crate) static ONGOING_TXN_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "executor", "ongoing_txn_duration_seconds"),
        "Bucketed histogram of processing time (s) of ongoing transactions.",
        exp_buckets(60.0, 2.0, 15),
        &["type"],
    )
});
static ONGOING_TXN_DURATION_INTERNAL: LazyLock<Histogram> =
    LazyLock::new(|| ONGOING_TXN_DURATION.with_label_values(&["internal"]));
static ONGOING_TXN_DURATION_GENERAL: LazyLock<Histogram> =
    LazyLock::new(|| ONGOING_TXN_DURATION.with_label_values(&[GENERAL]));

/// Returns the total sample count recorded for `tidb_executor_ongoing_txn_duration_seconds`.
pub fn ongoing_txn_duration_sample_count(internal: bool) -> u64 {
    if internal {
        ONGOING_TXN_DURATION_INTERNAL.get_sample_count()
    } else {
        ONGOING_TXN_DURATION_GENERAL.get_sample_count()
    }
}

pub(crate) static PLAN_CACHE_TOTAL: LazyLock<FlushingCollector<IntCounterVec>> =
    LazyLock::new(|| {
        flushing_counter_vec(
            ("tidb", "server", "plan_cache_total"),
            "Counter of query using plan cache.",
            &["type"],
        )
    });
pub(crate) static PLAN_CACHE_MISS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "plan_cache_miss_total"),
        "Counter of plan cache miss.",
        &["type"],
    )
});
static PLAN_CACHE_MISS_PREPARED: LazyLock<IntCounter> =
    LazyLock::new(|| PLAN_CACHE_MISS_TOTAL.with_label_values(&["prepared"]));
static PLAN_CACHE_HIT_PREPARED: LazyLock<Arc<StripedIntCounter>> =
    LazyLock::new(|| PLAN_CACHE_TOTAL.striped_child(&["prepared"]));
static PLAN_CACHE_MISS_NON_PREPARED: LazyLock<IntCounter> =
    LazyLock::new(|| PLAN_CACHE_MISS_TOTAL.with_label_values(&["non-prepared"]));
static PLAN_CACHE_MISS_NON_PREPARED_UNSUPPORTED: LazyLock<IntCounter> =
    LazyLock::new(|| PLAN_CACHE_MISS_TOTAL.with_label_values(&["non-prepared-unsupported"]));
static PLAN_CACHE_HIT_NON_PREPARED: LazyLock<Arc<StripedIntCounter>> =
    LazyLock::new(|| PLAN_CACHE_TOTAL.striped_child(&["non-prepared"]));
pub(crate) static PLAN_CACHE_INSTANCE_MEMORY_USAGE: LazyLock<prometheus::GaugeVec> =
    LazyLock::new(|| {
        register(
            prometheus::GaugeVec::new(
                Opts::new(
                    "plan_cache_instance_memory_usage",
                    "Total plan cache memory usage of all sessions in a instance",
                )
                .namespace("tidb")
                .subsystem("server"),
                &["type"],
            )
            .expect("valid metric"),
        )
    });
pub(crate) static PLAN_CACHE_INSTANCE_PLAN_NUM: LazyLock<prometheus::GaugeVec> =
    LazyLock::new(|| {
        register(
            prometheus::GaugeVec::new(
                Opts::new(
                    "plan_cache_instance_plan_num_total",
                    "Counter of plan of all prepared plan cache in a instance",
                )
                .namespace("tidb")
                .subsystem("server"),
                &["type"],
            )
            .expect("valid metric"),
        )
    });

pub(crate) static MEMORY_USAGE: LazyLock<prometheus::GaugeVec> = LazyLock::new(|| {
    register(wrapper::new_gauge_vec(
        Opts::new("memory_usage", "Memory Usage")
            .namespace("tidb")
            .subsystem("server"),
        &["module", "type"],
    ))
});

/// Go `metrics.RCCheckTSWriteConfilictCounter` (`pkg/metrics/server.go:382`).
pub(crate) static RC_CHECK_TS_CONFLICT_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "rc_check_ts_conflict_total"),
        "Counter of WriteConflict caused by RCCheckTS.",
        &["type"],
    )
});

pub(crate) static GET_TOKEN_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidb", "server", "get_token_duration_seconds"),
        "Duration (us) for getting token, it should be small until concurrency limit is reached.",
        exp_buckets(1.0, 2.0, 30),
    )
});

pub(crate) static MULTI_QUERY_NUM: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidb", "server", "multi_query_num"),
        "The number of queries contained in a multi-query statement.",
        exp_buckets(1.0, 2.0, 20),
    )
});

pub(crate) static SLOW_QUERY_PROCESS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "slow_query_process_duration_seconds"),
        "Bucketed histogram of processing time (s) of of slow queries.",
        exp_buckets(0.001, 2.0, 28),
        &["sql_type"],
    )
});
static SLOW_QUERY_PROCESS_GENERAL: LazyLock<Histogram> =
    LazyLock::new(|| SLOW_QUERY_PROCESS.with_label_values(&[GENERAL]));
pub(crate) static SLOW_QUERY_COP: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "slow_query_cop_duration_seconds"),
        "Bucketed histogram of all cop processing time (s) of of slow queries.",
        exp_buckets(0.001, 2.0, 28),
        &["sql_type"],
    )
});
pub(crate) static SLOW_QUERY_WAIT: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "slow_query_wait_duration_seconds"),
        "Bucketed histogram of all cop waiting time (s) of of slow queries.",
        exp_buckets(0.001, 2.0, 28),
        &["sql_type"],
    )
});
/// `[cop, wait][internal: 0|1]`: the children Go's `executor/metrics.InitMetricsVars`
/// creates at start (`TotalCop{Proc,Wait}Histogram{General,Internal}`,
/// `pkg/executor/metrics/metrics.go:150-155`).
static SLOW_QUERY_COP_WAIT_CHILDREN: LazyLock<[[Histogram; 2]; 2]> = LazyLock::new(|| {
    [&*SLOW_QUERY_COP, &*SLOW_QUERY_WAIT]
        .map(|vec| [GENERAL, "internal"].map(|scope| vec.with_label_values(&[scope])))
});

/// Go `metrics.CopMVCCRatioHistogram` (`pkg/metrics/server.go:276`).
pub(crate) static SLOW_QUERY_COP_MVCC_RATIO: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "slow_query_cop_mvcc_ratio"),
        "Bucketed histogram of all cop total keys / processed keys in slow queries.",
        exp_buckets(0.5, 2.0, 21),
        &["sql_type"],
    )
});
static SLOW_QUERY_COP_MVCC_RATIO_GENERAL: LazyLock<Histogram> =
    LazyLock::new(|| SLOW_QUERY_COP_MVCC_RATIO.with_label_values(&[GENERAL]));

/// Go `metrics.MemoryLimit` (`pkg/metrics/server.go:390`).
pub(crate) static MEMORY_LIMIT: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new("memory_quota_bytes", "The value of memory quota bytes.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

/// Go `metrics.CPUProfileCounter` (`pkg/metrics/server.go:365`).
pub(crate) static CPU_PROFILE_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register(wrapper::new_counter(
        Opts::new("cpu_profile_total", "Counter of cpu profiling")
            .namespace("tidb")
            .subsystem("server"),
    ))
});

/// Go `metrics.PDAPIExecutionHistogram` (`pkg/metrics/server.go:348`).
pub(crate) static PD_API_EXECUTION_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "pd_api_execution_duration_seconds"),
        "Bucketed histogram of all pd api execution time (s)",
        exp_buckets(0.001, 2.0, 20),
        &["type"],
    )
});

/// Go `metrics.PDAPIRequestCounter` (`pkg/metrics/server.go:357`).
pub(crate) static PD_API_REQUEST_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "pd_api_request_total"),
        "Counter of the pd http api requests",
        &["type", "result"],
    )
});

pub(crate) static MAXPROCS: LazyLock<IntGauge> = LazyLock::new(|| {
    register(
        IntGauge::with_opts(
            Opts::new("maxprocs", "The value of GOMAXPROCS.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

pub(crate) static CONN_IDLE: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "conn_idle_duration_seconds"),
        "Bucketed histogram of connection idle time (s).",
        exp_buckets(0.0005, 2.0, 29),
        &["in_txn"],
    )
});
static CONN_IDLE_NOT_IN_TXN: LazyLock<Histogram> =
    LazyLock::new(|| CONN_IDLE.with_label_values(&["0"]));
static CONN_IDLE_IN_TXN: LazyLock<Histogram> =
    LazyLock::new(|| CONN_IDLE.with_label_values(&["1"]));

pub(crate) static SERVER_INFO: LazyLock<prometheus::GaugeVec> = LazyLock::new(|| {
    register(
        prometheus::GaugeVec::new(
            Opts::new(
                "info",
                "Indicate the tidb server info, and the value is the start timestamp (s).",
            )
            .namespace("tidb")
            .subsystem("server"),
            &["version", "hash"],
        )
        .expect("valid metric"),
    )
});

pub(crate) static TOKENS: LazyLock<IntGauge> = LazyLock::new(|| {
    register(wrapper::new_int_gauge(
        Opts::new("tokens", "The number of concurrent executing session")
            .namespace("tidb")
            .subsystem("server"),
    ))
});

// ---------------------------------------------------------------------------------------------
// tidb_session_* (Go pkg/metrics/session.go).

pub(crate) static PARSE_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "session", "parse_duration_seconds"),
        "Bucketed histogram of processing time (s) in parse SQL.",
        exp_buckets(0.00004, 2.0, 28),
        &["sql_type"],
    )
});
static PARSE_GENERAL: LazyLock<Histogram> =
    LazyLock::new(|| PARSE_DURATION.with_label_values(&[GENERAL]));
static PARSE_INTERNAL: LazyLock<Histogram> =
    LazyLock::new(|| PARSE_DURATION.with_label_values(&["internal"]));

pub(crate) static COMPILE_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "session", "compile_duration_seconds"),
        "Bucketed histogram of processing time (s) in query optimize.",
        exp_buckets(0.00004, 2.0, 28),
        &["sql_type"],
    )
});
static COMPILE_GENERAL: LazyLock<Histogram> =
    LazyLock::new(|| COMPILE_DURATION.with_label_values(&[GENERAL]));
static COMPILE_INTERNAL: LazyLock<Histogram> =
    LazyLock::new(|| COMPILE_DURATION.with_label_values(&["internal"]));

pub(crate) static EXECUTE_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "session", "execute_duration_seconds"),
        "Bucketed histogram of processing time (s) in running executor.",
        exp_buckets(0.0001, 2.0, 30),
        &["sql_type"],
    )
});
static EXECUTE_GENERAL: LazyLock<Histogram> =
    LazyLock::new(|| EXECUTE_DURATION.with_label_values(&[GENERAL]));
static EXECUTE_INTERNAL: LazyLock<Histogram> =
    LazyLock::new(|| EXECUTE_DURATION.with_label_values(&["internal"]));

pub(crate) static TRANSACTION_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "session", "transaction_duration_seconds"),
        "Bucketed histogram of a transaction execution duration, including retry.",
        exp_buckets(0.001, 2.0, 28),
        &["txn_mode", "type", "scope"],
    )
});
static TXN_OPTIMISTIC_COMMIT: LazyLock<Histogram> =
    LazyLock::new(|| TRANSACTION_DURATION.with_label_values(&["optimistic", "commit", GENERAL]));
static TXN_OPTIMISTIC_ABORT: LazyLock<Histogram> =
    LazyLock::new(|| TRANSACTION_DURATION.with_label_values(&["optimistic", "abort", GENERAL]));

pub(crate) static STATEMENT_PER_TRANSACTION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "session", "transaction_statement_num"),
        "Bucketed histogram of statements count in each transaction.",
        exp_buckets(1.0, 2.0, 16),
        &["txn_mode", "type", "scope"],
    )
});
/// `[pessimistic: 0|1][ok: 0|1][internal: 0|1]`: the eight children Go's
/// `session/metrics.InitMetricsVars` creates at start (`pkg/session/metrics/metrics.go:93-100`).
static STATEMENT_PER_TRANSACTION_CHILDREN: LazyLock<[[[Histogram; 2]; 2]; 2]> =
    LazyLock::new(|| {
        std::array::from_fn(|pessimistic| {
            std::array::from_fn(|ok| {
                std::array::from_fn(|internal| {
                    let mode = if pessimistic == 1 {
                        "pessimistic"
                    } else {
                        "optimistic"
                    };
                    let tp = if ok == 1 { "ok" } else { "error" };
                    let scope = if internal == 1 { "internal" } else { GENERAL };
                    STATEMENT_PER_TRANSACTION.with_label_values(&[mode, tp, scope])
                })
            })
        })
    });

/// Go `metrics.SchemaLeaseErrorCounter`: `"changed"` / `"outdated"`.
pub const SCHEMA_LEASE_ERROR_CHANGED: &str = "changed";
pub const SCHEMA_LEASE_ERROR_OUTDATED: &str = "outdated";

pub(crate) static SCHEMA_LEASE_ERROR_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "session", "schema_lease_error_total"),
        "Counter of schema lease error",
        &["type"],
    )
});

/// Go `metrics.TxnStatusEnteringCounter` (`pkg/metrics/session.go:189`).
pub(crate) static TXN_STATUS_ENTERING_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "session", "txn_state_entering_count"),
        "How many times transactions enter this state",
        &["type"],
    )
});

/// Go `metrics.SessionRestrictedSQLCounter` (`pkg/metrics/session.go:109`).
pub(crate) static SESSION_RESTRICTED_SQL_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register(wrapper::new_counter(
        Opts::new(
            "restricted_sql_total",
            "Counter of internal restricted sql.",
        )
        .namespace("tidb")
        .subsystem("session"),
    ))
});

/// Go `metrics.TxnDurationHistogram` (`pkg/metrics/session.go:198`).
pub(crate) static TXN_DURATION_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "session", "txn_state_seconds"),
        "Bucketed histogram of different states of a transaction.",
        exp_buckets(0.0005, 2.0, 29),
        &["type", "has_lock"],
    )
});

// ---------------------------------------------------------------------------------------------
// tidb_meta_* (Go pkg/metrics/meta.go).

/// Go `metrics.GetSchemaDiff` (`pkg/metrics/meta.go:28`).
pub const META_GET_SCHEMA_DIFF: &str = "get_schema_diff";
/// Go `metrics.SetSchemaDiff` (`pkg/metrics/meta.go:29`).
pub const META_SET_SCHEMA_DIFF: &str = "set_schema_diff";
/// Go `metrics.GetHistoryDDLJob` (`pkg/metrics/meta.go:30`).
pub const META_GET_HISTORY_DDL_JOB: &str = "get_history_ddl_job";

/// Go `metrics.MetaHistogram` (`pkg/metrics/meta.go:47`).
pub(crate) static META_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "meta", "operation_duration_seconds"),
        "Bucketed histogram of processing time (s) of tidb meta data operations.",
        exp_buckets(0.0005, 2.0, 29),
        &["type", "result"],
    )
});

// ---------------------------------------------------------------------------------------------
// tidb_domain_* (Go pkg/metrics/domain.go).

/// Go `metrics.SchemaValidator*` and `LoadSchemaCounter` `type` label values.
pub const SCHEMA_VALIDATOR_STOP: &str = "stop";
pub const SCHEMA_VALIDATOR_RESTART: &str = "restart";
pub const SCHEMA_VALIDATOR_RESET: &str = "reset";
pub const SCHEMA_VALIDATOR_CACHE_EMPTY: &str = "cache_empty";
pub const SCHEMA_VALIDATOR_CACHE_MISS: &str = "cache_miss";
pub const LOAD_SCHEMA_SUCC: &str = "succ";
pub const LOAD_SCHEMA_FAILED: &str = "failed";

pub(crate) static LEASE_EXPIRE_TIME: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new(
                "lease_expire_time",
                "When the last time the lease is expired, it is in seconds",
            )
            .namespace("tidb")
            .subsystem("domain"),
        )
        .expect("valid metric"),
    )
});

pub(crate) static LOAD_SCHEMA_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "domain", "load_schema_total"),
        "Counter of load schema",
        &["type"],
    )
});

pub(crate) static LOAD_SCHEMA_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "domain", "load_schema_duration_seconds"),
        "Bucketed histogram of processing time (s) in load schema.",
        exp_buckets(0.001, 2.0, 20),
        &["action"],
    )
});

pub(crate) static INFO_CACHE_COUNTERS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "domain", "infocache_counters"),
        "Counters of infoCache: get/hit.",
        &["action", "type"],
    )
});

/// Go `metrics.LoadPrivilegeCounter` (`pkg/metrics/domain.go:90`).
pub(crate) static LOAD_PRIVILEGE_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "domain", "load_privilege_total"),
        "Counter of load privilege",
        &["type"],
    )
});

/// Go `metrics.LoadSysVarCacheCounter` (`pkg/metrics/domain.go:98`).
pub(crate) static LOAD_SYSVAR_CACHE_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "domain", "load_sysvarcache_total"),
        "Counter of load sysvar cache",
        &["type"],
    )
});

/// Pre-bound infoschema cache and load-schema metric series
/// (Go `pkg/infoschema/metrics/metrics.go:23-58`).
#[derive(Clone)]
pub struct InfoSchemaMetrics {
    pub get_latest_counter: IntCounter,
    pub get_ts_counter: IntCounter,
    pub get_version_counter: IntCounter,
    pub hit_latest_counter: IntCounter,
    pub hit_ts_counter: IntCounter,
    pub hit_version_counter: IntCounter,
    pub load_schema_counter_snapshot: IntCounter,
    pub load_schema_duration_total: Histogram,
    pub load_schema_duration_load_diff: Histogram,
    pub load_schema_duration_load_all: Histogram,
}

impl InfoSchemaMetrics {
    /// Initializes all 10 infoschema metric children matching Go `InitMetricsVars`.
    pub fn new() -> Self {
        Self {
            get_latest_counter: INFO_CACHE_COUNTERS.with_label_values(&["get", "latest"]),
            get_ts_counter: INFO_CACHE_COUNTERS.with_label_values(&["get", "ts"]),
            get_version_counter: INFO_CACHE_COUNTERS.with_label_values(&["get", "version"]),
            hit_latest_counter: INFO_CACHE_COUNTERS.with_label_values(&["hit", "latest"]),
            hit_ts_counter: INFO_CACHE_COUNTERS.with_label_values(&["hit", "ts"]),
            hit_version_counter: INFO_CACHE_COUNTERS.with_label_values(&["hit", "version"]),
            load_schema_counter_snapshot: LOAD_SCHEMA_COUNTER.with_label_values(&["snapshot"]),
            load_schema_duration_total: LOAD_SCHEMA_DURATION.with_label_values(&["total"]),
            load_schema_duration_load_diff: LOAD_SCHEMA_DURATION.with_label_values(&["load-diff"]),
            load_schema_duration_load_all: LOAD_SCHEMA_DURATION.with_label_values(&["load-all"]),
        }
    }
}

impl Default for InfoSchemaMetrics {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------------------------
// tidb_domain_infoschema_v2_cache* (Go pkg/metrics/infoschema.go `InitInfoSchemaV2Metrics`).

pub(crate) static INFOSCHEMA_V2_CACHE: LazyLock<FlushingCollector<IntCounterVec>> =
    LazyLock::new(|| {
        flushing_counter_vec(
            ("tidb", "domain", "infoschema_v2_cache"),
            "infoschema cache v2 hit, evict and miss number",
            &["type"],
        )
    });
static INFOSCHEMA_V2_CACHE_HIT: LazyLock<Arc<StripedIntCounter>> =
    LazyLock::new(|| INFOSCHEMA_V2_CACHE.striped_child(&["hit"]));
pub(crate) static INFOSCHEMA_V2_CACHE_SIZE: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new("infoschema_v2_cache_size", "infoschema cache v2 size")
                .namespace("tidb")
                .subsystem("domain"),
        )
        .expect("valid metric"),
    )
});
pub(crate) static INFOSCHEMA_V2_CACHE_LIMIT: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new("infoschema_v2_cache_limit", "infoschema cache v2 limit")
                .namespace("tidb")
                .subsystem("domain"),
        )
        .expect("valid metric"),
    )
});

/// The series of infoschema v2's table cache (Go `sieveStatusHookImpl`'s fields,
/// `pkg/infoschema/metrics.go:22-40`): the `evict`, `hit` and `miss` children of
/// `tidb_domain_infoschema_v2_cache`, created by [`InfoSchemaV2CacheMetrics::new`] as
/// `newSieveStatusHookImpl` creates them, and the two gauges.
#[derive(Clone)]
pub struct InfoSchemaV2CacheMetrics {
    evict: IntCounter,
    hit: Arc<StripedIntCounter>,
    miss: IntCounter,
    mem_usage: Gauge,
    mem_limit: Gauge,
}

impl InfoSchemaV2CacheMetrics {
    /// Go `newSieveStatusHookImpl`'s `WithLabelValues("evict" | "hit" | "miss")` and gauges.
    pub fn new() -> Self {
        InfoSchemaV2CacheMetrics {
            evict: INFOSCHEMA_V2_CACHE.with_label_values(&["evict"]),
            hit: Arc::clone(&INFOSCHEMA_V2_CACHE_HIT),
            miss: INFOSCHEMA_V2_CACHE.with_label_values(&["miss"]),
            mem_usage: INFOSCHEMA_V2_CACHE_SIZE.clone(),
            mem_limit: INFOSCHEMA_V2_CACHE_LIMIT.clone(),
        }
    }

    /// An entry was evicted (`evict.Inc()`).
    pub fn evict(&self) {
        self.evict.inc();
    }

    /// A lookup hit (`hit.Inc()`).
    pub fn hit(&self) {
        self.hit.inc();
    }

    /// A lookup missed (`miss.Inc()`).
    pub fn miss(&self) {
        self.miss.inc();
    }

    /// The cache's size in bytes (`memUsage.Set(float64(size))`).
    pub fn set_size(&self, size: u64) {
        self.mem_usage.set(size as f64);
    }

    /// The cache's capacity in bytes (`memLimit.Set(float64(limit))`).
    pub fn set_limit(&self, limit: u64) {
        self.mem_limit.set(limit as f64);
    }
}

impl Default for InfoSchemaV2CacheMetrics {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------------------------
// tidb_ddl_* (Go pkg/metrics/ddl.go).

/// Go `metrics.Syncer*` `type` label values for `tidb_ddl_deploy_syncer_duration_seconds`.
pub const SYNCER_INIT: &str = "init";
pub const SYNCER_RESTART: &str = "restart";
pub const SYNCER_CLEAR: &str = "clear";
pub const SYNCER_REWATCH: &str = "rewatch";

/// Go `metrics.RetLabel(err)`: `"ok"` on success, `"err"` on failure.
pub(crate) fn ret_label(ok: bool) -> &'static str {
    if ok { "ok" } else { "err" }
}

pub(crate) static DEPLOY_SYNCER_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "ddl", "deploy_syncer_duration_seconds"),
        "Bucketed histogram of processing time (s) of deploy syncer",
        exp_buckets(0.001, 2.0, 20), // 1ms ~ 524s
        &["type", "result"],
    )
});

pub(crate) static UPDATE_SELF_VERSION_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "ddl", "update_self_ver_duration_seconds"),
        "Bucketed histogram of processing time (s) of update self version",
        exp_buckets(0.001, 2.0, 20), // 1ms ~ 524s
        &["result"],
    )
});

// ---------------------------------------------------------------------------------------------
// tidb_executor_* (Go pkg/metrics/executor.go).

pub(crate) static EXPENSIVE_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "executor", "expensive_total"),
        "Counter of Expensive Executors.",
        &["type"],
    )
});
static EXPENSIVE_CHILDREN: LazyLock<Vec<IntCounter>> = LazyLock::new(|| {
    EXPENSIVE_NAMES
        .iter()
        .map(|n| EXPENSIVE_TOTAL.with_label_values(&[n]))
        .collect()
});

pub(crate) static STATEMENT_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "executor", "statement_total"),
        "Counter of StmtNode.",
        &["type", "db", "resource_group"],
    )
});
static STATEMENT_TOTAL_CHILDREN: [OnceLock<IntCounter>; StmtType::COUNT] =
    [const { OnceLock::new() }; StmtType::COUNT];

/// Go `metrics.DbStmtNodeCounter` (`pkg/metrics/executor.go:99`).
pub(crate) static DB_STMT_NODE_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "executor", "statement_db_total"),
        "Counter of StmtNode by Database.",
        &["db", "type"],
    )
});

/// Go `metrics.ExecPhaseDuration` (`pkg/metrics/executor.go:107`).
pub(crate) static EXEC_PHASE_DURATION: LazyLock<wrapper::SummaryVec> = LazyLock::new(|| {
    register(wrapper::new_summary_vec(
        Opts::new(
            "phase_duration_seconds",
            "Summary of each execution phase duration.",
        )
        .namespace("tidb")
        .subsystem("executor"),
        &["phase", "internal"],
    ))
});

/// Go `metrics.IndexLookUpExecutorDuration` (`pkg/metrics/executor.go:159`).
pub(crate) static INDEX_LOOKUP_EXECUTOR_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "executor", "index_lookup_execute_duration_seconds"),
        "Bucketed histogram of processing time (s) in running index-lookup executor.",
        exp_buckets(0.0001, 2.0, 30),
        &["type"],
    )
});
static INDEX_LOOKUP_PUSH_DOWN_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    INDEX_LOOKUP_EXECUTOR_DURATION.with_label_values(&["enable_index_lookup_push_down"])
});

/// Go `metrics.IndexLookRowsCounter` (`pkg/metrics/executor.go:168`).
pub(crate) static INDEX_LOOKUP_ROWS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "executor", "index_lookup_rows"),
        "Counter of index lookup push-down rows.",
        &["type"],
    )
});
static INDEX_LOOKUP_ROWS_NORMAL: LazyLock<IntCounter> =
    LazyLock::new(|| INDEX_LOOKUP_ROWS.with_label_values(&["normal"]));
static INDEX_LOOKUP_ROWS_PUSH_DOWN_HIT: LazyLock<IntCounter> =
    LazyLock::new(|| INDEX_LOOKUP_ROWS.with_label_values(&["index_lookup_push_down_hit"]));
static INDEX_LOOKUP_ROWS_PUSH_DOWN_MISS: LazyLock<IntCounter> =
    LazyLock::new(|| INDEX_LOOKUP_ROWS.with_label_values(&["index_lookup_push_down_miss"]));

/// Go `metrics.IndexLookUpExecutorRowNumber` (`pkg/metrics/executor.go:176`).
pub(crate) static INDEX_LOOKUP_EXECUTOR_ROW_NUMBER: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "executor", "index_lookup_row_number"),
        "Row number for each index lookup executor",
        exp_buckets(1.0, 2.0, 10),
        &["type"],
    )
});
static INDEX_LOOKUP_PUSH_DOWN_ROW_NUMBER: LazyLock<Histogram> = LazyLock::new(|| {
    INDEX_LOOKUP_EXECUTOR_ROW_NUMBER.with_label_values(&["enable_index_lookup_push_down"])
});

/// Go `metrics.IndexLookUpCopTaskCount` (`pkg/metrics/executor.go:185`).
pub(crate) static INDEX_LOOKUP_COP_TASK_COUNT: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "executor", "index_lookup_cop_task_count"),
        "Counter for index lookup cop tasks",
        &["type"],
    )
});
static INDEX_LOOKUP_COP_TASKS_NORMAL: LazyLock<IntCounter> =
    LazyLock::new(|| INDEX_LOOKUP_COP_TASK_COUNT.with_label_values(&["index_scan_normal"]));
static INDEX_LOOKUP_COP_TASKS_PUSH_DOWN: LazyLock<IntCounter> = LazyLock::new(|| {
    INDEX_LOOKUP_COP_TASK_COUNT.with_label_values(&["index_scan_with_lookup_push_down"])
});

// ---------------------------------------------------------------------------------------------
// tidb_distsql_* (Go pkg/metrics/distsql.go).

pub(crate) static DISTSQL_QUERY: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "distsql", "handle_query_duration_seconds"),
        "Bucketed histogram of processing time (s) of handled queries.",
        exp_buckets(0.0005, 2.0, 29),
        &["type", "sql_type", "copr_type"],
    )
});
static DISTSQL_DAG_PAGING: LazyLock<Histogram> =
    LazyLock::new(|| DISTSQL_QUERY.with_label_values(&["dag", GENERAL, "paging"]));
static DISTSQL_DAG_COMMON: LazyLock<Histogram> =
    LazyLock::new(|| DISTSQL_QUERY.with_label_values(&["dag", GENERAL, "common"]));
pub(crate) static DISTSQL_COPR_CACHE: LazyLock<FlushingCollector<IntCounterVec>> =
    LazyLock::new(|| {
        flushing_counter_vec(
            ("tidb", "distsql", "copr_cache"),
            "coprocessor cache hit, evict and miss number",
            &["type"],
        )
    });
static COPR_CACHE_EVICT: LazyLock<IntCounter> =
    LazyLock::new(|| DISTSQL_COPR_CACHE.with_label_values(&["evict"]));
static COPR_CACHE_HIT: LazyLock<Arc<StripedIntCounter>> =
    LazyLock::new(|| DISTSQL_COPR_CACHE.striped_child(&["hit"]));
static COPR_CACHE_MISS: LazyLock<IntCounter> =
    LazyLock::new(|| DISTSQL_COPR_CACHE.with_label_values(&["miss"]));
pub(crate) static DISTSQL_PARTIAL_NUM: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidb", "distsql", "partial_num"),
        "number of partial results for each query.",
        prometheus::DEFAULT_BUCKETS.to_vec(),
    )
});

/// Go `metrics.DistSQLCoprClosestReadCounter` (`pkg/metrics/distsql.go:78`).
pub(crate) static DISTSQL_COPR_CLOSEST_READ: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "distsql", "copr_closest_read"),
        "counter of total copr read local read hit.",
        &["type"],
    )
});

/// Go `metrics.DistSQLCoprRespBodySize` (`pkg/metrics/distsql.go:86`).
pub(crate) static DISTSQL_COPR_RESP_SIZE: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "distsql", "copr_resp_size"),
        "copr task response data size in bytes.",
        exp_buckets(1.0, 2.0, 10),
        &["store"],
    )
});

// ---------------------------------------------------------------------------------------------
// tidb_tikvclient_txn_cmd_duration_seconds (client-go metrics/metrics.go). The other client-go
// families are recorded by the tikv-client fork; this one is recorded by `tidb-store`, which
// ports the `KVSnapshot` and `KVTxn` boundary where client-go observes it
// (docs/adr/0006-metrics.md, decision 4).

static TXN_CMD: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "tikvclient", "txn_cmd_duration_seconds"),
        "Bucketed histogram of processing time of txn cmds.",
        exp_buckets(0.0005, 2.0, 29),
        &["type", "scope"],
    )
});

/// The `type` of `tidb_tikvclient_txn_cmd_duration_seconds` (client-go `metrics.Lbl*`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnCmd {
    /// `LblCommit`: `KVTxn.Commit`.
    Commit,
    /// `LblRollback`: `KVTxn.Rollback`.
    Rollback,
    /// `LblBatchGet`: `KVSnapshot.batchGetKeysByRegions`.
    BatchGet,
    /// `LblGet`: `KVSnapshot.Get`.
    Get,
    /// `LblLockKeys`: `KVTxn.LockKeys`.
    LockKeys,
    /// `LblSharedLockKeys`: `KVTxn.LockKeys` of shared locks.
    SharedLockKeys,
}

/// `[type][internal: 0|1]`: the children client-go's `metrics.initShortcuts` creates at start
/// (`TxnCmdHistogramWith{Commit,Rollback,BatchGet,Get,LockKeys,SharedLockKeys}{General,Internal}`,
/// `metrics/shortcuts.go:206-217`), indexed by [`TxnCmd`].
static TXN_CMD_CHILDREN: LazyLock<[[Histogram; 2]; 6]> = LazyLock::new(|| {
    [
        "commit",
        "rollback",
        "batch_get",
        "get",
        "lock_keys",
        "shared_lock_keys",
    ]
    .map(|tp| [GENERAL, "internal"].map(|scope| TXN_CMD.with_label_values(&[tp, scope])))
});

// ---------------------------------------------------------------------------------------------
// Statistics (Go pkg/metrics/stats.go & pkg/statistics/handle/cache/internal/metrics/metrics.go).

static STATS_CACHE_COUNTER: LazyLock<FlushingCollector<IntCounterVec>> = LazyLock::new(|| {
    flushing_counter_vec(
        ("tidb", "statistics", "stats_cache_op"),
        "Counter for statsCache operation",
        &["type"],
    )
});
static STATS_CACHE_GAUGE: LazyLock<prometheus::GaugeVec> = LazyLock::new(|| {
    register(
        prometheus::GaugeVec::new(
            Opts::new("stats_cache_val", "gauge of stats cache value")
                .namespace("tidb")
                .subsystem("statistics"),
            &["type"],
        )
        .expect("valid metric"),
    )
});
static STATS_HEALTHY_GAUGE: LazyLock<prometheus::GaugeVec> = LazyLock::new(|| {
    register(
        prometheus::GaugeVec::new(
            Opts::new("stats_healthy", "Gauge of stats healthy")
                .namespace("tidb")
                .subsystem("statistics"),
            &["type"],
        )
        .expect("valid metric"),
    )
});
static HISTORICAL_STATS_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "statistics", "historical_stats"),
        "counter of the historical stats operation",
        &["type", "result"],
    )
});
static STATS_DELTA_LOAD_HISTOGRAM: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidb", "statistics", "stats_delta_load_duration_seconds"),
        "Bucketed histogram of processing time for the background statistics loading job",
        exp_buckets(0.01, 2.0, 24),
    )
});
static PSEUDO_ESTIMATION_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "statistics", "pseudo_estimation_total"),
        "Counter of pseudo estimation caused by outdated stats.",
        &["type"],
    )
});
static SYNC_LOAD_COUNTER: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new("sync_load_total", "Counter of sync load.")
                .namespace("tidb")
                .subsystem("statistics"),
        )
        .expect("valid metric"),
    )
});
static SYNC_LOAD_TIMEOUT_COUNTER: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new("sync_load_timeout_total", "Counter of sync load timeout.")
                .namespace("tidb")
                .subsystem("statistics"),
        )
        .expect("valid metric"),
    )
});
static SYNC_LOAD_DEDUP_COUNTER: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new(
                "sync_load_dedup_total",
                "Counter of deduplicated sync load.",
            )
            .namespace("tidb")
            .subsystem("statistics"),
        )
        .expect("valid metric"),
    )
});
static SYNC_LOAD_HISTOGRAM: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidb", "statistics", "sync_load_latency_millis"),
        "Bucketed histogram of latency time (ms) of sync load.",
        exp_buckets(1.0, 2.0, 22),
    )
});
static READ_STATS_HISTOGRAM: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidb", "statistics", "read_stats_latency_millis"),
        "Bucketed histogram of latency time (ms) of stats read during sync-load.",
        exp_buckets(1.0, 2.0, 22),
    )
});

// ---------------------------------------------------------------------------------------------
// Start-up.

/// Static facts about this server, set once by [`init`].
#[derive(Clone, Debug)]
pub struct ServerFacts {
    /// `tidb_server_info{version}` (Go: `mysql.TiDBReleaseVersion`).
    pub version: String,
    /// `tidb_server_info{hash}` (Go: `versioninfo.TiDBGitHash`).
    pub git_hash: String,
    /// `tidb_server_maxprocs` (Go: `GOMAXPROCS`): the runtime's worker threads.
    pub maxprocs: usize,
}

static PROCESS_START: OnceLock<f64> = OnceLock::new();

/// Register every metric (so the series Go creates at start-up exist from the first scrape,
/// in particular `tidb_server_connections`, which the dashboard's `$instance` variable lists),
/// the process collector, and the server facts. Idempotent apart from the facts.
pub fn init(facts: &ServerFacts) {
    let start = *PROCESS_START.get_or_init(|| {
        let collector = process::ProcessCollector::new();
        let start = collector.start_time();
        let _ = prometheus::register(Box::new(collector));
        start
    });
    SERVER_INFO
        .with_label_values(&[facts.version.as_str(), facts.git_hash.as_str()])
        .set(start.floor());
    MAXPROCS.set(i64::try_from(facts.maxprocs).unwrap_or(i64::MAX));
    registry::register_metrics();
}

/// Force every metric and the children Go creates eagerly.
pub(crate) fn register_all_eager_children() {
    LazyLock::force(&PACKET_IN);
    LazyLock::force(&PACKET_OUT);
    LazyLock::force(&QUERY_DURATION);
    for cmd in NAMED_COMMANDS {
        query_total_child(cmd, true);
        query_total_child(cmd, false);
    }
    LazyLock::force(&CONNECTIONS_DEFAULT);
    for r in ["ok", "error", "undetermined"] {
        DISCONNECTION_TOTAL.with_label_values(&[r]);
    }
    LazyLock::force(&PREPARED_STMTS);
    LazyLock::force(&EXECUTE_ERROR_TOTAL);
    LazyLock::force(&CRITICAL_ERROR_TOTAL);
    LazyLock::force(&QUERY_RPC_COUNT);
    LazyLock::force(&QUERY_PROCESSED_KEYS);
    LazyLock::force(&SERVER_EVENT_KILL);
    LazyLock::force(&SERVER_EVENT_START);
    LazyLock::force(&SERVER_EVENT_STOP);
    for t in ["token-limit", "max_connections"] {
        CONFIG_STATUS.with_label_values(&[t]);
    }
    LazyLock::force(&INTERNAL_SESSIONS);
    LazyLock::force(&HANDSHAKE_ERROR_TOTAL);
    LazyLock::force(&READ_FROM_TABLE_CACHE_TOTAL);
    LazyLock::force(&LOAD_TABLE_CACHE_DURATION_SECONDS);
    LazyLock::force(&PLAN_CACHE_HIT_PREPARED);
    LazyLock::force(&PLAN_CACHE_HIT_NON_PREPARED);
    for t in ["prepared", "non-prepared", "non-prepared-unsupported"] {
        PLAN_CACHE_MISS_TOTAL.with_label_values(&[t]);
    }
    PLAN_CACHE_INSTANCE_MEMORY_USAGE.with_label_values(&[" instance-plan-cache"]);
    for t in [" instance-plan-cache", " instance-plan-cache-last-evict"] {
        PLAN_CACHE_INSTANCE_PLAN_NUM.with_label_values(&[t]);
    }
    LazyLock::force(&GET_TOKEN_DURATION);
    LazyLock::force(&MULTI_QUERY_NUM);
    LazyLock::force(&SLOW_QUERY_PROCESS_GENERAL);
    LazyLock::force(&SLOW_QUERY_COP_WAIT_CHILDREN);
    LazyLock::force(&SLOW_QUERY_COP_MVCC_RATIO_GENERAL);
    LazyLock::force(&MAXPROCS);
    LazyLock::force(&MEMORY_LIMIT);
    LazyLock::force(&CPU_PROFILE_TOTAL);
    LazyLock::force(&PD_API_EXECUTION_DURATION);
    LazyLock::force(&PD_API_REQUEST_TOTAL);
    LazyLock::force(&CONN_IDLE_NOT_IN_TXN);
    CONN_IDLE.with_label_values(&["1"]);
    LazyLock::force(&SERVER_INFO);
    LazyLock::force(&TOKENS);
    init_session_metrics_vars();
    LazyLock::force(&SCHEMA_LEASE_ERROR_COUNTER);
    LazyLock::force(&SESSION_RESTRICTED_SQL_TOTAL);
    LazyLock::force(&LEASE_EXPIRE_TIME);
    LazyLock::force(&LOAD_SCHEMA_COUNTER);
    LazyLock::force(&LOAD_PRIVILEGE_TOTAL);
    LazyLock::force(&LOAD_SYSVAR_CACHE_TOTAL);
    LazyLock::force(&META_HISTOGRAM);
    // Go registers these at start (`pkg/metrics/metrics.go:303-305`); the vector's children
    // come with the table cache's hook (`InfoSchemaV2CacheMetrics::new`).
    LazyLock::force(&INFOSCHEMA_V2_CACHE);
    LazyLock::force(&INFOSCHEMA_V2_CACHE_SIZE);
    LazyLock::force(&INFOSCHEMA_V2_CACHE_LIMIT);
    LazyLock::force(&DEPLOY_SYNCER_HISTOGRAM);
    LazyLock::force(&UPDATE_SELF_VERSION_HISTOGRAM);
    LazyLock::force(&EXPENSIVE_CHILDREN);
    LazyLock::force(&STATEMENT_TOTAL);
    LazyLock::force(&INDEX_LOOKUP_PUSH_DOWN_DURATION);
    LazyLock::force(&INDEX_LOOKUP_ROWS_NORMAL);
    LazyLock::force(&INDEX_LOOKUP_ROWS_PUSH_DOWN_HIT);
    LazyLock::force(&INDEX_LOOKUP_ROWS_PUSH_DOWN_MISS);
    LazyLock::force(&INDEX_LOOKUP_PUSH_DOWN_ROW_NUMBER);
    LazyLock::force(&INDEX_LOOKUP_COP_TASKS_NORMAL);
    LazyLock::force(&INDEX_LOOKUP_COP_TASKS_PUSH_DOWN);
    LazyLock::force(&DISTSQL_QUERY);
    LazyLock::force(&DISTSQL_PARTIAL_NUM);
    LazyLock::force(&DISTSQL_COPR_CLOSEST_READ);
    LazyLock::force(&DISTSQL_COPR_RESP_SIZE);
    LazyLock::force(&TXN_CMD_CHILDREN);
    for kind in UNKNOWN_META_KINDS {
        UNKNOWN_METADATA.with_label_values(&[kind]);
    }
    LazyLock::force(&POC_SCHEMA_FULL_LOAD_TOTAL);
    LazyLock::force(&RUNAWAY_CHECKER_COUNTER);
    LazyLock::force(&RUNAWAY_SYNCER_DURATION_SYNC);
    LazyLock::force(&RUNAWAY_SYNCER_INTERVAL_SYNC);
    LazyLock::force(&RUNAWAY_SYNCER_CHECKPOINT_WATCH);
    LazyLock::force(&RUNAWAY_SYNCER_CHECKPOINT_WATCH_DONE);
    LazyLock::force(&RUNAWAY_SYNCER_OK);
    LazyLock::force(&RUNAWAY_SYNCER_ERROR);
    // Series Go's package init() -> InitMetricsVars creates eagerly at startup:
    for t in ["read_check", "write_check"] {
        RC_CHECK_TS_CONFLICT_COUNTER.with_label_values(&[t]);
    }
    for state in [
        "idle",
        "executing_sql",
        "acquiring_lock",
        "committing",
        "rolling_back",
    ] {
        TXN_STATUS_ENTERING_COUNTER.with_label_values(&[state]);
        for has_lock in ["false", "true"] {
            TXN_DURATION_HISTOGRAM.with_label_values(&[state, has_lock]);
        }
    }
    for phase in [
        "unknown",
        "build:locking",
        "open:locking",
        "next:locking",
        "lock:locking",
        "build:final",
        "open:final",
        "next:final",
        "lock:final",
        "commit:prewrite",
        "commit:commit",
        "commit:wait:commit-ts",
        "commit:wait:latest-ts",
        "commit:wait:local-latch",
        "commit:wait:prewrite-binlog",
        "write-response",
    ] {
        for internal in ["0", "1"] {
            EXEC_PHASE_DURATION.with_label_values(&[phase, internal]);
        }
    }
    for t in ["nodata", "outdate"] {
        PSEUDO_ESTIMATION_COUNTER.with_label_values(&[t]);
    }
}

// ---------------------------------------------------------------------------------------------
// Resource group / runaway query metrics (`pkg/metrics/resource_group.go`).

pub(crate) static RUNAWAY_CHECKER_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "query_runaway_check"),
        "Counter of query triggering runaway check.",
        &["resource_group", "type", "action"],
    )
});

pub(crate) static RUNAWAY_SYNCER_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "runaway_syncer_duration_seconds"),
        "Duration of runaway syncer read operations in seconds.",
        exp_buckets(0.001, 2.0, 15),
        &["type"],
    )
});

static RUNAWAY_SYNCER_DURATION_SYNC: LazyLock<Histogram> =
    LazyLock::new(|| RUNAWAY_SYNCER_DURATION.with_label_values(&["sync"]));

pub(crate) static RUNAWAY_SYNCER_INTERVAL: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram_vec(
        ("tidb", "server", "runaway_syncer_interval_seconds"),
        "Interval between runaway syncer read operations in seconds.",
        exp_buckets(0.1, 2.0, 12),
        &["type"],
    )
});

static RUNAWAY_SYNCER_INTERVAL_SYNC: LazyLock<Histogram> =
    LazyLock::new(|| RUNAWAY_SYNCER_INTERVAL.with_label_values(&["sync"]));

pub(crate) static RUNAWAY_SYNCER_CHECKPOINT: LazyLock<prometheus::GaugeVec> = LazyLock::new(|| {
    register(
        prometheus::GaugeVec::new(
            Opts::new(
                "runaway_syncer_checkpoint",
                "Current lower-bound checkpoint of runaway syncer: Unix milliseconds of the next scan window for start_time (watch) or done_time (watch_done).",
            )
            .namespace("tidb")
            .subsystem("server"),
            &["type"],
        )
        .expect("valid metric"),
    )
});

static RUNAWAY_SYNCER_CHECKPOINT_WATCH: LazyLock<Gauge> =
    LazyLock::new(|| RUNAWAY_SYNCER_CHECKPOINT.with_label_values(&["watch"]));

static RUNAWAY_SYNCER_CHECKPOINT_WATCH_DONE: LazyLock<Gauge> =
    LazyLock::new(|| RUNAWAY_SYNCER_CHECKPOINT.with_label_values(&["watch_done"]));

pub(crate) static RUNAWAY_SYNCER_COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidb", "server", "runaway_syncer_total"),
        "Counter of runaway syncer operations.",
        &["type", "result"],
    )
});

static RUNAWAY_SYNCER_OK: LazyLock<IntCounter> =
    LazyLock::new(|| RUNAWAY_SYNCER_COUNTER.with_label_values(&["sync", "ok"]));

static RUNAWAY_SYNCER_ERROR: LazyLock<IntCounter> =
    LazyLock::new(|| RUNAWAY_SYNCER_COUNTER.with_label_values(&["sync", "error"]));

/// Pre-resolved counter handle for `tidb_server_query_runaway_check` (cached per resource group).
pub use prometheus::IntCounter as RunawayCheckerCounter;

/// Returns a pre-resolved `tidb_server_query_runaway_check{resource_group, type, action}` counter
/// (Go `metrics.RunawayCheckerCounter.WithLabelValues(...)`).
pub fn runaway_checker_counter(
    resource_group: &str,
    match_type: &str,
    action: &str,
) -> RunawayCheckerCounter {
    RUNAWAY_CHECKER_COUNTER.with_label_values(&[resource_group, match_type, action])
}

/// Observes `tidb_server_runaway_syncer_duration_seconds{type="sync"}`.
pub fn observe_runaway_syncer_duration(secs: f64) {
    RUNAWAY_SYNCER_DURATION_SYNC.observe(secs);
}

/// Observes `tidb_server_runaway_syncer_interval_seconds{type="sync"}`.
pub fn observe_runaway_syncer_interval(secs: f64) {
    RUNAWAY_SYNCER_INTERVAL_SYNC.observe(secs);
}

/// Sets `tidb_server_runaway_syncer_checkpoint{type="watch"}` (Unix milliseconds, or `0.0`).
pub fn set_runaway_syncer_checkpoint_watch(ms: f64) {
    RUNAWAY_SYNCER_CHECKPOINT_WATCH.set(ms);
}

/// Sets `tidb_server_runaway_syncer_checkpoint{type="watch_done"}` (Unix milliseconds, or `0.0`).
pub fn set_runaway_syncer_checkpoint_watch_done(ms: f64) {
    RUNAWAY_SYNCER_CHECKPOINT_WATCH_DONE.set(ms);
}

/// Increments `tidb_server_runaway_syncer_total{type="sync", result="ok"}`.
pub fn inc_runaway_syncer_ok() {
    RUNAWAY_SYNCER_OK.inc();
}

/// Increments `tidb_server_runaway_syncer_total{type="sync", result="error"}`.
pub fn inc_runaway_syncer_error() {
    RUNAWAY_SYNCER_ERROR.inc();
}

// ---------------------------------------------------------------------------------------------
// tidbrs_* (tidb-rs's own metrics; no Go counterpart).

/// `tidbrs_route_total{engine, reason}`: statements by the engine that ran them and why
/// (VS1 plan §4.3). Registered on first use, so `--new-stack=off` exposes nothing new.
static ROUTE_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidbrs", "", "route_total"),
        "Statements by the engine that ran them (new: the ported stack, poc: the prototype) \
         and the routing reason (VS1).",
        &["engine", "reason"],
    )
});

/// A statement routed to `engine` (`new` / `poc`, or `none`: answered 1235, run nowhere) for `reason` (`ok`, `error`, `session`,
/// `schema_lease`, `schema_version`, `schema_uninitialized`, `kind`, `ast`, or the block of a boundary stub).
pub fn route(engine: &str, reason: &str) {
    if engine == "new" && reason == "ok" {
        ROUTE_NEW_OK.inc();
    } else {
        ROUTE_TOTAL.with_label_values(&[engine, reason]).inc();
    }
}

/// `tidbrs_sysvar_cache_loaded`: 1 once the sysvar cache was built from the cluster's
/// `mysql.global_variables`, 0 before (D06.5 spec §8.3: until then the new stack's sessions
/// stay on the prototype). Registered when the loader starts.
static SYSVAR_CACHE_LOADED: LazyLock<IntGauge> = LazyLock::new(|| {
    register(
        IntGauge::with_opts(
            Opts::new(
                "sysvar_cache_loaded",
                "1 once the global variables were loaded from mysql.global_variables, 0 before.",
            )
            .namespace("tidbrs"),
        )
        .expect("valid metric"),
    )
});

/// The sysvar cache was built (`true`) or not yet (`false`).
pub fn sysvar_cache_loaded(loaded: bool) {
    SYSVAR_CACHE_LOADED.set(i64::from(loaded));
}

/// `tidbrs_poc_schema_full_load_total`: legacy PoC `tidb_meta::InfoSchema::load` full-catalog
/// scans triggered by `SchemaCache` (#1612). Must stay 0 for ported workloads so large catalogs
/// (e.g. 700k tables) never trigger a full TiKV schema scan.
static POC_SCHEMA_FULL_LOAD_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new(
                "poc_schema_full_load_total",
                "Legacy PoC InfoSchema::load full-catalog scans triggered by SchemaCache.",
            )
            .namespace("tidbrs"),
        )
        .expect("valid metric"),
    )
});

/// Records one legacy PoC full-catalog schema load (`tidbrs_poc_schema_full_load_total`).
pub fn inc_poc_schema_full_load() {
    POC_SCHEMA_FULL_LOAD_TOTAL.inc();
}

/// Current value of `tidbrs_poc_schema_full_load_total` (for tests).
pub fn poc_schema_full_load_total() -> u64 {
    POC_SCHEMA_FULL_LOAD_TOTAL.get()
}

/// Labels for `tidbrs_unknown_metadata{kind}` (D06.5 Part 2d mixed-cluster rolling upgrade).
pub const UNKNOWN_META_BOOTSTRAP: &str = "bootstrap";
pub const UNKNOWN_META_PEER: &str = "peer";
pub const UNKNOWN_META_DIFF: &str = "diff";
pub const UNKNOWN_META_TABLE: &str = "table";
pub const UNKNOWN_META_SYSTABLE: &str = "systable";
pub const UNKNOWN_META_KINDS: [&str; 5] = [
    UNKNOWN_META_BOOTSTRAP,
    UNKNOWN_META_PEER,
    UNKNOWN_META_DIFF,
    UNKNOWN_META_TABLE,
    UNKNOWN_META_SYSTABLE,
];

/// `tidbrs_unknown_metadata{kind}`: 1 when newer incompatible cluster metadata is active for
/// `bootstrap` | `peer` | `diff` | `systable`, or count of currently incompatible tables for
/// `kind="table"`.
static UNKNOWN_METADATA: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    register(
        IntGaugeVec::new(
            Opts::new(
                "unknown_metadata",
                "Status (0/1) or incompatible table count (kind=\"table\") of newer cluster metadata.",
            )
            .namespace("tidbrs"),
            &["kind"],
        )
        .expect("valid metric"),
    )
});

/// Sets `tidbrs_unknown_metadata{kind}` (0/1 for global/node layers, count for `kind="table"`).
pub fn unknown_metadata_set(kind: &str, value: i64) {
    UNKNOWN_METADATA.with_label_values(&[kind]).set(value);
}

/// Every registered metric in Go's text format (the body of `GET /metrics`).
pub fn gather_text() -> String {
    encode::encode_text(&prometheus::gather())
}

// ---------------------------------------------------------------------------------------------
// Recording (protocol layer).

/// Packet payload bytes read (Go counts the payload, without the 4-byte header).
#[inline]
pub fn packet_in(bytes: usize) {
    PACKET_IN.inc_by(bytes as u64);
}

/// Packet bytes written (Go counts header + payload).
#[inline]
pub fn packet_out(bytes: usize) {
    PACKET_OUT.inc_by(bytes as u64);
}

/// A client connection was accepted (Go counts it before the handshake).
pub fn connection_opened() {
    CONNECTIONS_DEFAULT.inc();
}

pub fn connection_closed() {
    CONNECTIONS_DEFAULT.dec();
}

/// Increment `tidb_server_connections{resource_group}`.
pub fn connection_inc(resource_group: &str) {
    if resource_group.is_empty() || resource_group == DEFAULT_RESOURCE_GROUP {
        CONNECTIONS_DEFAULT.inc();
    } else {
        CONNECTIONS.with_label_values(&[resource_group]).inc();
    }
}

/// Decrement `tidb_server_connections{resource_group}`.
pub fn connection_dec(resource_group: &str) {
    if resource_group.is_empty() || resource_group == DEFAULT_RESOURCE_GROUP {
        CONNECTIONS_DEFAULT.dec();
    } else {
        CONNECTIONS.with_label_values(&[resource_group]).dec();
    }
}

/// Current `tidb_server_connections{resource_group}` (tests).
pub fn connections_for_group(resource_group: &str) -> i64 {
    if resource_group.is_empty() || resource_group == DEFAULT_RESOURCE_GROUP {
        CONNECTIONS_DEFAULT.get()
    } else {
        CONNECTIONS.with_label_values(&[resource_group]).get()
    }
}

/// Current `tidb_server_connections` (Go's `/status` reports the live connection count).
pub fn connections() -> i64 {
    CONNECTIONS_DEFAULT.get()
}

/// Why a connection ended (Go `server/metrics`: `ok` after COM_QUIT, `error` when reading the
/// next command failed, including EOF without COM_QUIT, `undetermined` on `ErrResultUndetermined`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disconnect {
    Ok,
    Error,
    Undetermined,
}

/// Go `metrics.LabelSession`: the `type` of a panic recovered in a connection's loop.
pub const PANIC_SESSION: &str = "session";

/// Go `metrics.PanicCounter.WithLabelValues(kind).Inc()`.
pub fn panicked(kind: &str) {
    PANIC_TOTAL.with_label_values(&[kind]).inc();
}

/// `tidb_server_panic_total{type}` (tests).
pub fn panic_total(kind: &str) -> u64 {
    PANIC_TOTAL.with_label_values(&[kind]).get()
}

/// Go `metrics.ServerEventCounter.WithLabelValues(metrics.EventKill).Inc()`.
pub fn server_event_kill() {
    SERVER_EVENT_KILL.inc();
}

/// Current `tidb_server_event_total{type="kill"}` (tests).
pub fn server_event_kill_total() -> u64 {
    SERVER_EVENT_KILL.get()
}

/// Go `metrics.ServerEventCounter.WithLabelValues(metrics.ServerStart).Inc()`.
pub fn server_event_start() {
    SERVER_EVENT_START.inc();
}

/// Current `tidb_server_event_total{type="server-start"}` (tests).
pub fn server_event_start_total() -> u64 {
    SERVER_EVENT_START.get()
}

/// Go `metrics.ServerEventCounter.WithLabelValues(metrics.ServerStop).Inc()`.
pub fn server_event_stop() {
    SERVER_EVENT_STOP.inc();
}

/// Current `tidb_server_event_total{type="server-stop"}` (tests).
pub fn server_event_stop_total() -> u64 {
    SERVER_EVENT_STOP.get()
}

/// Sets `tidb_config_status{type}` (`metrics.ConfigStatus.WithLabelValues(typ).Set(val)`).
pub fn config_status_set(typ: &str, val: f64) {
    CONFIG_STATUS.with_label_values(&[typ]).set(val);
}

/// Current `tidb_config_status{type}` value (tests).
pub fn config_status(typ: &str) -> f64 {
    CONFIG_STATUS.with_label_values(&[typ]).get()
}

/// Sets `tidb_server_internal_sessions` (`metrics.InternalSessions.Set(float64(count))`).
pub fn internal_sessions_set(count: usize) {
    INTERNAL_SESSIONS.set(count as f64);
}

/// Current `tidb_server_internal_sessions` value (tests).
pub fn internal_sessions() -> f64 {
    INTERNAL_SESSIONS.get()
}

/// Go `metrics.HandShakeErrorCounter.Inc()`.
pub fn handshake_error_inc() {
    HANDSHAKE_ERROR_TOTAL.inc();
}

/// Current `tidb_server_handshake_error_total` value (tests).
pub fn handshake_error_total() -> u64 {
    HANDSHAKE_ERROR_TOTAL.get()
}

/// Go `metrics.ReadFromTableCacheCounter.Inc()`.
pub fn read_from_table_cache_inc() {
    READ_FROM_TABLE_CACHE_TOTAL.inc();
}

/// Current `tidb_server_read_from_tablecache_total` value (tests).
pub fn read_from_table_cache_total() -> u64 {
    READ_FROM_TABLE_CACHE_TOTAL.get()
}

/// Go `metrics.LoadTableCacheDurationHistogram.Observe(secs)`.
pub fn observe_load_table_cache_duration(secs: f64) {
    LOAD_TABLE_CACHE_DURATION_SECONDS.observe(secs);
}

/// Current `tidb_server_load_table_cache_seconds` sample count (tests).
pub fn load_table_cache_duration_count() -> u64 {
    LOAD_TABLE_CACHE_DURATION_SECONDS.get_sample_count()
}

/// Go `metrics.CriticalErrorCounter.Add(1)`.
pub fn critical_error_inc() {
    CRITICAL_ERROR_TOTAL.inc();
}

/// Current `tidb_server_critical_error_total` value (tests).
pub fn critical_error_total() -> u64 {
    CRITICAL_ERROR_TOTAL.get()
}

/// Sets `tidb_server_prepared_stmts` (`metrics.PreparedStmtGauge.Set(float64(n))`).
pub fn prepared_stmts_set(count: i64) {
    PREPARED_STMTS.set(count as f64);
}

/// Current `tidb_server_prepared_stmts` value (tests).
pub fn prepared_stmts() -> f64 {
    PREPARED_STMTS.get()
}

pub fn disconnected(how: Disconnect) {
    let label = match how {
        Disconnect::Ok => "ok",
        Disconnect::Error => "error",
        Disconnect::Undetermined => "undetermined",
    };
    DISCONNECTION_TOTAL.with_label_values(&[label]).inc();
}

/// Current `tidb_server_disconnection_total{result}` value (tests).
pub fn disconnection_total(how: Disconnect) -> u64 {
    let label = match how {
        Disconnect::Ok => "ok",
        Disconnect::Error => "error",
        Disconnect::Undetermined => "undetermined",
    };
    DISCONNECTION_TOTAL.with_label_values(&[label]).get()
}

/// Pre-initializes the server metrics children (`server/metrics.InitMetricsVars`).
pub fn init_server_metrics_vars() {
    for cmd in NAMED_COMMANDS {
        query_total_child(cmd, true);
        query_total_child(cmd, false);
    }
    for r in ["ok", "error", "undetermined"] {
        DISCONNECTION_TOTAL.with_label_values(&[r]);
    }
    LazyLock::force(&CONN_IDLE_NOT_IN_TXN);
    LazyLock::force(&CONN_IDLE_IN_TXN);
    LazyLock::force(&PACKET_IN);
    LazyLock::force(&PACKET_OUT);
}

/// Increments `tidb_server_query_total{type, result, resource_group}`.
pub fn query_total_inc(cmd: u8, ok: bool, resource_group: &str) {
    if resource_group.is_empty() || resource_group == DEFAULT_RESOURCE_GROUP {
        query_total_child(cmd, ok).inc();
    } else {
        QUERY_TOTAL
            .with_label_values(&[
                command_label(cmd),
                if ok { "OK" } else { "Error" },
                resource_group,
            ])
            .inc();
    }
}

/// Observes `tidb_server_handle_query_duration_seconds{sql_type, db, resource_group}`.
pub fn observe_query_duration(sql_type: &str, db: &str, resource_group: &str, elapsed: Duration) {
    let rg = if resource_group.is_empty() {
        DEFAULT_RESOURCE_GROUP
    } else {
        resource_group
    };
    if db.is_empty()
        && rg == DEFAULT_RESOURCE_GROUP
        && let Some(st) = StmtType::from_label(sql_type)
    {
        query_duration_child(st).observe(elapsed.as_secs_f64());
        return;
    }
    QUERY_DURATION
        .with_label_values(&[sql_type, db, rg])
        .observe(elapsed.as_secs_f64());
}

/// Observes `tidb_server_query_statement_rpc_count{sql_type, db}`.
pub fn observe_query_rpc_count(sql_type: &str, db: &str, count: f64) {
    if db.is_empty()
        && let Some(st) = StmtType::from_label(sql_type)
    {
        QUERY_RPC_COUNT_CHILDREN[st as usize]
            .get_or_init(|| QUERY_RPC_COUNT.with_label_values(&[st.as_str(), NO_DB]))
            .observe(count);
        return;
    }
    QUERY_RPC_COUNT
        .with_label_values(&[sql_type, db])
        .observe(count);
}

/// Observes `tidb_server_query_statement_processed_keys{sql_type, db}`.
pub fn observe_query_processed_keys(sql_type: &str, db: &str, keys: f64) {
    if db.is_empty()
        && let Some(st) = StmtType::from_label(sql_type)
    {
        QUERY_PROCESSED_KEYS_CHILDREN[st as usize]
            .get_or_init(|| QUERY_PROCESSED_KEYS.with_label_values(&[st.as_str(), NO_DB]))
            .observe(keys);
        return;
    }
    QUERY_PROCESSED_KEYS
        .with_label_values(&[sql_type, db])
        .observe(keys);
}

/// Increments `tidb_server_execute_error_total{type, db, resource_group}`.
pub fn execute_error_inc(err_label: &str, db: &str, resource_group: &str) {
    let rg = if resource_group.is_empty() {
        DEFAULT_RESOURCE_GROUP
    } else {
        resource_group
    };
    EXECUTE_ERROR_TOTAL
        .with_label_values(&[err_label, db, rg])
        .inc();
}

/// Current `tidb_server_multi_query_num` sample count (tests).
pub fn multi_query_sample_count() -> u64 {
    MULTI_QUERY_NUM.get_sample_count()
}

fn query_total_child(cmd: u8, ok: bool) -> &'static IntCounter {
    QUERY_TOTAL_CHILDREN[usize::from(!ok)][usize::from(cmd)].get_or_init(|| {
        QUERY_TOTAL.with_label_values(&[
            command_label(cmd),
            if ok { "OK" } else { "Error" },
            DEFAULT_RESOURCE_GROUP,
        ])
    })
}

fn query_duration_child(t: StmtType) -> &'static Histogram {
    QUERY_DURATION_CHILDREN[t as usize].get_or_init(|| {
        QUERY_DURATION.with_label_values(&[t.as_str(), NO_DB, DEFAULT_RESOURCE_GROUP])
    })
}

/// Start of a command (Go `clientConn.dispatch`): the idle time since the previous command
/// ended, labelled by whether the session status has `SERVER_STATUS_IN_TRANS`. The
/// statement-admission token is recorded separately ([`token_acquired`] /
/// [`token_released`]), as Go's `getToken` / `releaseToken` do.
pub fn command_started(idle: Duration, in_txn: bool) {
    if in_txn {
        CONN_IDLE_IN_TXN.observe(idle.as_secs_f64());
    } else {
        CONN_IDLE_NOT_IN_TXN.observe(idle.as_secs_f64());
    }
}

/// A statement-admission token was obtained after waiting `wait` (Go `server.getToken`):
/// `tokens` + 1, and the wait in **microseconds**, truncated, in this "seconds" histogram (Go
/// observes `time.Since(start).Nanoseconds() / 1e3`). For the token limiter of
/// `tidb-runtime` (N3 Q1).
pub fn token_acquired(wait: Duration) {
    TOKENS.inc();
    GET_TOKEN_DURATION.observe((wait.as_nanos() / 1000) as f64);
}

/// `tidb_server_memory_usage{module, type}` (Go `metrics.MemoryUsage`), set by the memory
/// tracker for the labels of `memory.MetricsTypes`.
pub fn memory_usage_set(module: &str, typ: &str, v: f64) {
    MEMORY_USAGE.with_label_values(&[module, typ]).set(v);
}

/// The token was put back (Go `server.releaseToken`): `tokens` - 1.
pub fn token_released() {
    TOKENS.dec();
}

/// Current value of `tidb_server_tokens` (tests).
pub fn tokens() -> i64 {
    TOKENS.get()
}

/// End of a command (Go `clientConn.addMetrics`): `query_total` by command and result, the
/// handling time by the type of the last statement, and an execute error.
pub fn command_finished(cmd: u8, stmt_type: StmtType, elapsed: Duration, error: Option<&str>) {
    query_total_child(cmd, error.is_none()).inc();
    query_duration_child(stmt_type).observe(elapsed.as_secs_f64());
    if let Some(label) = error {
        EXECUTE_ERROR_TOTAL
            .with_label_values(&[label, NO_DB, DEFAULT_RESOURCE_GROUP])
            .inc();
    }
}

/// A multi-statement COM_QUERY with `n` statements (never: multi-statements are rejected).
pub fn multi_query(n: usize) {
    MULTI_QUERY_NUM.observe(n as f64);
}

// ---------------------------------------------------------------------------------------------
// Recording (session / executor).

/// A statement started executing (Go `executor.CountStmtNode`).
pub fn statement(t: StmtType) {
    STATEMENT_TOTAL_CHILDREN[t as usize]
        .get_or_init(|| {
            STATEMENT_TOTAL.with_label_values(&[t.as_str(), NO_DB, DEFAULT_RESOURCE_GROUP])
        })
        .inc();
}

pub fn parse_duration(d: Duration) {
    parse_duration_scoped(d, false);
}

/// Observes `tidb_session_parse_duration_seconds{sql_type}` (`"internal"` vs `"general"`,
/// Go `SessionExecuteParseDurationInternal` / `SessionExecuteParseDurationGeneral`).
pub fn parse_duration_scoped(d: Duration, internal: bool) {
    let hist = if internal {
        &*PARSE_INTERNAL
    } else {
        &*PARSE_GENERAL
    };
    hist.observe(d.as_secs_f64());
}

/// Pre-initializes the session metrics children (`pkg/session/metrics.InitMetricsVars`).
pub fn init_session_metrics_vars() {
    LazyLock::force(&PARSE_GENERAL);
    LazyLock::force(&PARSE_INTERNAL);
    LazyLock::force(&COMPILE_GENERAL);
    LazyLock::force(&COMPILE_INTERNAL);
    LazyLock::force(&EXECUTE_GENERAL);
    LazyLock::force(&EXECUTE_INTERNAL);
    LazyLock::force(&TXN_OPTIMISTIC_COMMIT);
    LazyLock::force(&TXN_OPTIMISTIC_ABORT);
    for pessimistic in [false, true] {
        for (end_idx, tp) in [(0, "commit"), (1, "rollback"), (2, "abort")] {
            for internal in [false, true] {
                let mode = if pessimistic {
                    "pessimistic"
                } else {
                    "optimistic"
                };
                let scope = if internal { "internal" } else { GENERAL };
                TRANSACTION_DURATION_CHILDREN[usize::from(pessimistic)][end_idx]
                    [usize::from(internal)]
                .get_or_init(|| TRANSACTION_DURATION.with_label_values(&[mode, tp, scope]));
            }
        }
    }
    LazyLock::force(&STATEMENT_PER_TRANSACTION_CHILDREN);
}

pub fn compile_duration(d: Duration) {
    COMPILE_GENERAL.observe(d.as_secs_f64());
}

pub fn execute_duration(d: Duration) {
    EXECUTE_GENERAL.observe(d.as_secs_f64());
}

/// An autocommit transaction (one that took a start timestamp) ended.
pub fn transaction(d: Duration, committed: bool) {
    if committed {
        TXN_OPTIMISTIC_COMMIT.observe(d.as_secs_f64());
    } else {
        TXN_OPTIMISTIC_ABORT.observe(d.as_secs_f64());
    }
}

/// How a transaction ended (the `type` label of `tidb_session_transaction_duration_seconds`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnEnd {
    /// Committed: Go's `recordOnTransactionExecution` at `CommitTxn`.
    Commit,
    /// `ROLLBACK`: the rollback executor's observation.
    Rollback,
    /// Rolled back after a statement that ended it failed: Go's `recordAbortTxnDuration`.
    Abort,
}

/// An explicit or `autocommit = 0` transaction that took a start timestamp ended, labelled
/// by `TxnCtx.IsPessimistic` and how it ended.
pub fn transaction_ended(d: Duration, pessimistic: bool, end: TxnEnd) {
    transaction_ended_scoped(d, pessimistic, end, false);
}

/// Scoped variant of [`transaction_ended`] distinguishing `"internal"` vs `"general"` sessions
/// (Go `TransactionDuration{Pessimistic,Optimistic}{Commit,Rollback,Abort}{Internal,General}`).
pub fn transaction_ended_scoped(d: Duration, pessimistic: bool, end: TxnEnd, internal: bool) {
    let end_idx = match end {
        TxnEnd::Commit => 0,
        TxnEnd::Rollback => 1,
        TxnEnd::Abort => 2,
    };
    TRANSACTION_DURATION_CHILDREN[usize::from(pessimistic)][end_idx][usize::from(internal)]
        .get_or_init(|| {
            let mode = if pessimistic {
                "pessimistic"
            } else {
                "optimistic"
            };
            let tp = match end {
                TxnEnd::Commit => "commit",
                TxnEnd::Rollback => "rollback",
                TxnEnd::Abort => "abort",
            };
            let scope = if internal { "internal" } else { GENERAL };
            TRANSACTION_DURATION.with_label_values(&[mode, tp, scope])
        })
        .observe(d.as_secs_f64());
}

/// A transaction committed (`ok`) or failed to commit (`error`): observes its statement
/// count in `tidb_session_transaction_statement_num{txn_mode, type, scope}` (Go's
/// `recordOnTransactionExecution`, `pkg/session/session.go:4369-4403`, called by
/// `doCommitWithRetry` at `:839-841` with `TxnCtx.StatementCount`).
pub fn transaction_statement_num(count: i32, pessimistic: bool, ok: bool, internal: bool) {
    STATEMENT_PER_TRANSACTION_CHILDREN[usize::from(pessimistic)][usize::from(ok)]
        [usize::from(internal)]
    .observe(f64::from(count));
}

/// A statement took at least [`SLOW_THRESHOLD`] (total cost, Go `LogSlowQuery`).
pub fn slow_query(total: Duration) {
    SLOW_QUERY_PROCESS_GENERAL.observe(total.as_secs_f64());
}

/// A statement was written to the slow log: observes the coprocessor process and wait times
/// of its execution details (Go `ExecStmt.LogSlowQuery`, `pkg/executor/adapter.go:1826-1835`:
/// `TotalCopProcHistogram` / `TotalCopWaitHistogram`, `sql_type` = `internal` for restricted
/// SQL, else `general`).
/// The times are in seconds (Go `time.Duration.Seconds()`).
pub fn slow_query_cop_wait(process_secs: f64, wait_secs: f64, internal: bool) {
    let [cop, wait] = &*SLOW_QUERY_COP_WAIT_CHILDREN;
    cop[usize::from(internal)].observe(process_secs);
    wait[usize::from(internal)].observe(wait_secs);
}

/// A transaction command ended: observes its duration in
/// `tidb_tikvclient_txn_cmd_duration_seconds{type, scope}` (client-go `TxnCmdHistogramWith*`;
/// `scope` = `internal` when the request source is internal, client-go `IsInternal`). The time
/// is in seconds (Go `time.Since(start).Seconds()`).
pub fn txn_cmd_duration(cmd: TxnCmd, internal: bool, secs: f64) {
    TXN_CMD_CHILDREN[cmd as usize][usize::from(internal)].observe(secs);
}

/// A prepared statement was executed without a cached plan (Go `plan_cache.go`:
/// `GetPlanCacheMissCounter`; the PoC has no plan cache, so every PoC `EXECUTE` is one).
pub fn plan_cache_miss_prepared() {
    PLAN_CACHE_MISS_PREPARED.inc();
}

/// A prepared statement used a cached plan (Go `plan_cache.go`: `GetPlanCacheHitCounter`).
pub fn plan_cache_hit_prepared() {
    PLAN_CACHE_HIT_PREPARED.inc();
}

/// A non-prepared statement was executed without a cached plan (Go `plan_cache.go`:
/// `GetPlanCacheMissCounter(true)`).
pub fn plan_cache_miss_non_prepared() {
    PLAN_CACHE_MISS_NON_PREPARED.inc();
}

/// A non-prepared statement used a cached plan (Go `plan_cache.go`: `GetPlanCacheHitCounter(true)`).
pub fn plan_cache_hit_non_prepared() {
    PLAN_CACHE_HIT_NON_PREPARED.inc();
}

/// A non-prepared statement was rejected during `NonPreparedPlanCacheableWithCtx`'s AST walk
/// (Go `plan_cacheable_checker.go:297`: `GetNonPrepPlanCacheUnsupportedCounter().Inc()`).
pub fn plan_cache_miss_non_prepared_unsupported() {
    PLAN_CACHE_MISS_NON_PREPARED_UNSUPPORTED.inc();
}

/// Current value of `tidb_server_plan_cache_total{type="non-prepared"}`.
pub fn plan_cache_hit_non_prepared_total() -> u64 {
    PLAN_CACHE_HIT_NON_PREPARED.get()
}

/// Current value of `tidb_server_plan_cache_miss_total{type="non-prepared"}`.
pub fn plan_cache_miss_non_prepared_total() -> u64 {
    PLAN_CACHE_MISS_NON_PREPARED.get()
}

/// Current value of `tidb_server_plan_cache_miss_total{type="non-prepared-unsupported"}`.
pub fn plan_cache_miss_non_prepared_unsupported_total() -> u64 {
    PLAN_CACHE_MISS_NON_PREPARED_UNSUPPORTED.get()
}

/// An executor Go counts as expensive was built.
pub fn expensive(e: ExpensiveExec) {
    EXPENSIVE_CHILDREN[e as usize].inc();
}

/// A DAG coprocessor read finished (Go `selectResult.fetchResp`: total time spent waiting for
/// the responses, labelled `paging` or `common`).
pub fn distsql_query(d: Duration, paging: bool) {
    if paging {
        DISTSQL_DAG_PAGING.observe(d.as_secs_f64());
    } else {
        DISTSQL_DAG_COMMON.observe(d.as_secs_f64());
    }
}

/// Observe `tidb_distsql_handle_query_duration_seconds` with explicit `type` and `sql_type`
/// labels (Go `DistSQLQueryHistogram.WithLabelValues(label, sqlType, coprType)`).
pub fn distsql_query_with_labels(label: &str, sql_type: &str, paging: bool, d: Duration) {
    if label == "dag" && sql_type == GENERAL {
        distsql_query(d, paging);
        return;
    }
    let copr_type = if paging { "paging" } else { "common" };
    DISTSQL_QUERY
        .with_label_values(&[label, sql_type, copr_type])
        .observe(d.as_secs_f64());
}

/// Create the `tidb_distsql_copr_cache` children `evict`, `hit` and `miss` (Go
/// `pkg/store/copr/metrics.InitMetricsVars`), so that they are exported as 0 from the start.
pub fn copr_cache_init_metrics() {
    LazyLock::force(&COPR_CACHE_EVICT);
    LazyLock::force(&COPR_CACHE_HIT);
    LazyLock::force(&COPR_CACHE_MISS);
}

/// `tidb_distsql_copr_cache{type="evict"}` += n (Go `CoprCacheCounterEvict`, ristretto's
/// `OnEvict`).
pub fn copr_cache_evict(n: u64) {
    COPR_CACHE_EVICT.inc_by(n);
}

/// `tidb_distsql_copr_cache{type="hit"}` += 1 (Go `CoprCacheCounterHit`).
pub fn copr_cache_hit() {
    COPR_CACHE_HIT.inc();
}

/// `tidb_distsql_copr_cache{type="miss"}` += 1 (Go `CoprCacheCounterMiss`).
pub fn copr_cache_miss() {
    COPR_CACHE_MISS.inc();
}

/// Observe `tidb_distsql_partial_num` (Go `metrics.DistSQLPartialCountHistogram`).
pub fn distsql_partial_num(n: f64) {
    DISTSQL_PARTIAL_NUM.observe(n);
}

/// Observe `tidb_executor_ongoing_txn_duration_seconds` (Go `metrics.OngoingTxnDurationHistogram`).
pub fn observe_ongoing_txn_duration(internal: bool, seconds: f64) {
    if internal {
        ONGOING_TXN_DURATION_INTERNAL.observe(seconds);
    } else {
        ONGOING_TXN_DURATION_GENERAL.observe(seconds);
    }
}

/// Set `tidb_domain_lease_expire_time` (Go `metrics.LeaseExpireTime.Set(float64(leaseExpire.Unix()))`).
pub fn lease_expire_time_set(unix_secs: f64) {
    LEASE_EXPIRE_TIME.set(unix_secs);
}

/// Current value of `tidb_domain_lease_expire_time` (tests).
pub fn lease_expire_time() -> f64 {
    LEASE_EXPIRE_TIME.get()
}

/// Increment `tidb_domain_load_schema_total{type}` (Go `metrics.LoadSchemaCounter.WithLabelValues(typ).Inc()`).
pub fn load_schema_inc(typ: &str) {
    LOAD_SCHEMA_COUNTER.with_label_values(&[typ]).inc();
}

/// Current value of `tidb_domain_load_schema_total{type}` (tests).
pub fn load_schema_total(typ: &str) -> u64 {
    LOAD_SCHEMA_COUNTER.with_label_values(&[typ]).get()
}

/// Increment `tidb_session_schema_lease_error_total{type}` (Go `metrics.SchemaLeaseErrorCounter.WithLabelValues(typ).Inc()`).
pub fn schema_lease_error_inc(typ: &str) {
    SCHEMA_LEASE_ERROR_COUNTER.with_label_values(&[typ]).inc();
}

/// Current value of `tidb_session_schema_lease_error_total{type}` (tests).
pub fn schema_lease_error_total(typ: &str) -> u64 {
    SCHEMA_LEASE_ERROR_COUNTER.with_label_values(&[typ]).get()
}

/// Observe `tidb_ddl_deploy_syncer_duration_seconds{type, result}` (Go
/// `metrics.DeploySyncerHistogram.WithLabelValues(typ, metrics.RetLabel(err)).Observe(...)`).
pub fn deploy_syncer_duration(typ: &str, ok: bool, elapsed: Duration) {
    DEPLOY_SYNCER_HISTOGRAM
        .with_label_values(&[typ, ret_label(ok)])
        .observe(elapsed.as_secs_f64());
}

/// Sample count of `tidb_ddl_deploy_syncer_duration_seconds{type, result}` (tests).
pub fn deploy_syncer_sample_count(typ: &str, ok: bool) -> u64 {
    DEPLOY_SYNCER_HISTOGRAM
        .with_label_values(&[typ, ret_label(ok)])
        .get_sample_count()
}

/// Observe `tidb_ddl_update_self_ver_duration_seconds{result}` (Go
/// `metrics.UpdateSelfVersionHistogram.WithLabelValues(metrics.RetLabel(err)).Observe(...)`).
pub fn update_self_version_duration(ok: bool, elapsed: Duration) {
    UPDATE_SELF_VERSION_HISTOGRAM
        .with_label_values(&[ret_label(ok)])
        .observe(elapsed.as_secs_f64());
}

/// Sample count of `tidb_ddl_update_self_ver_duration_seconds{result}` (tests).
pub fn update_self_version_sample_count(ok: bool) -> u64 {
    UPDATE_SELF_VERSION_HISTOGRAM
        .with_label_values(&[ret_label(ok)])
        .get_sample_count()
}

static STATS_CACHE_HIT_COUNTER: LazyLock<Arc<StripedIntCounter>> =
    LazyLock::new(|| STATS_CACHE_COUNTER.striped_child(&["hit"]));
static STATS_CACHE_MISS_COUNTER: LazyLock<IntCounter> =
    LazyLock::new(|| STATS_CACHE_COUNTER.with_label_values(&["miss"]));

/// Increment `tidb_statistics_stats_cache_op{type}` (Go `cache/internal/metrics`).
pub fn stats_cache_op_inc(typ: &str) {
    match typ {
        "hit" => STATS_CACHE_HIT_COUNTER.inc(),
        "miss" => STATS_CACHE_MISS_COUNTER.inc(),
        _ => STATS_CACHE_COUNTER.with_label_values(&[typ]).inc(),
    }
}

/// Add `v` to `tidb_statistics_stats_cache_op{type}`.
pub fn stats_cache_op_add(typ: &str, v: u64) {
    if typ == "hit" {
        STATS_CACHE_HIT_COUNTER.inc_by(v);
    } else {
        STATS_CACHE_COUNTER.with_label_values(&[typ]).inc_by(v);
    }
}

/// Current value of `tidb_statistics_stats_cache_op{type}` (tests).
pub fn stats_cache_op_total(typ: &str) -> u64 {
    if typ == "hit" {
        STATS_CACHE_HIT_COUNTER.get()
    } else {
        STATS_CACHE_COUNTER.with_label_values(&[typ]).get()
    }
}

/// Set `tidb_statistics_stats_cache_val{type}` (`"track"` or `"capacity"`).
pub fn stats_cache_val_set(typ: &str, val: f64) {
    STATS_CACHE_GAUGE.with_label_values(&[typ]).set(val);
}

/// Current value of `tidb_statistics_stats_cache_val{type}` (tests).
pub fn stats_cache_val(typ: &str) -> f64 {
    STATS_CACHE_GAUGE.with_label_values(&[typ]).get()
}

/// Set `tidb_statistics_stats_healthy{type}` (Go `metrics.StatsHealthyGauge`).
pub fn stats_healthy_set(label: &str, val: f64) {
    STATS_HEALTHY_GAUGE.with_label_values(&[label]).set(val);
}

/// Current value of `tidb_statistics_stats_healthy{type}` (tests).
pub fn stats_healthy(label: &str) -> f64 {
    STATS_HEALTHY_GAUGE.with_label_values(&[label]).get()
}

/// Increment `tidb_statistics_historical_stats{type, result}`.
pub fn historical_stats_inc(typ: &str, result: &str) {
    HISTORICAL_STATS_COUNTER
        .with_label_values(&[typ, result])
        .inc();
}

/// Observe `tidb_statistics_stats_delta_load_duration_seconds` (Go `metrics.StatsDeltaLoadHistogram`).
pub fn stats_delta_load_observe(secs: f64) {
    STATS_DELTA_LOAD_HISTOGRAM.observe(secs);
}

/// Increment `tidb_statistics_pseudo_estimation_total{type}` (`"nodata"` or `"outdate"`).
pub fn pseudo_estimation_inc(typ: &str) {
    PSEUDO_ESTIMATION_COUNTER.with_label_values(&[typ]).inc();
}

/// Current value of `tidb_statistics_pseudo_estimation_total{type}` (tests).
pub fn pseudo_estimation_total(typ: &str) -> u64 {
    PSEUDO_ESTIMATION_COUNTER.with_label_values(&[typ]).get()
}

/// Increment `tidb_statistics_sync_load_total` (Go `metrics.SyncLoadCounter`).
pub fn sync_load_inc() {
    SYNC_LOAD_COUNTER.inc();
}

/// Current value of `tidb_statistics_sync_load_total` (tests).
pub fn sync_load_total() -> u64 {
    SYNC_LOAD_COUNTER.get()
}

/// Increment `tidb_statistics_sync_load_timeout_total` (Go `metrics.SyncLoadTimeoutCounter`).
pub fn sync_load_timeout_inc() {
    SYNC_LOAD_TIMEOUT_COUNTER.inc();
}

/// Current value of `tidb_statistics_sync_load_timeout_total` (tests).
pub fn sync_load_timeout_total() -> u64 {
    SYNC_LOAD_TIMEOUT_COUNTER.get()
}

/// Increment `tidb_statistics_sync_load_dedup_total` (Go `metrics.SyncLoadDedupCounter`).
pub fn sync_load_dedup_inc() {
    SYNC_LOAD_DEDUP_COUNTER.inc();
}

/// Current value of `tidb_statistics_sync_load_dedup_total` (tests).
pub fn sync_load_dedup_total() -> u64 {
    SYNC_LOAD_DEDUP_COUNTER.get()
}

/// Observe `tidb_statistics_sync_load_latency_millis` (Go `metrics.SyncLoadHistogram`).
pub fn sync_load_latency_observe(millis: f64) {
    SYNC_LOAD_HISTOGRAM.observe(millis);
}

/// Observe `tidb_statistics_read_stats_latency_millis` (Go `metrics.ReadStatsHistogram`).
pub fn read_stats_latency_observe(millis: f64) {
    READ_STATS_HISTOGRAM.observe(millis);
}

/// Initialize the statistics metric vectors eagerly (called from `statistics::handle::metrics`).
pub fn init_stats_metrics() {
    LazyLock::force(&STATS_CACHE_COUNTER);
    LazyLock::force(&STATS_CACHE_GAUGE);
    LazyLock::force(&STATS_HEALTHY_GAUGE);
    LazyLock::force(&HISTORICAL_STATS_COUNTER);
    LazyLock::force(&STATS_DELTA_LOAD_HISTOGRAM);
    LazyLock::force(&PSEUDO_ESTIMATION_COUNTER);
    LazyLock::force(&SYNC_LOAD_COUNTER);
    LazyLock::force(&SYNC_LOAD_TIMEOUT_COUNTER);
    LazyLock::force(&SYNC_LOAD_DEDUP_COUNTER);
    LazyLock::force(&SYNC_LOAD_HISTOGRAM);
    LazyLock::force(&READ_STATS_HISTOGRAM);
}

// ---------------------------------------------------------------------------------------------
// Shadow read comparison metrics (opt-in COM_SHADOW_EXEC, `tidbrs_shadow_*`).

static SHADOW_COMPARE_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidbrs", "shadow", "compare_total"),
        "Total shadow read comparisons by verdict.",
        &["verdict"],
    )
});

static SHADOW_UNSUPPORTED_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        ("tidbrs", "shadow", "unsupported_total"),
        "Total shadow read comparisons classified as unsupported, by block or reason.",
        &["block"],
    )
});

static SHADOW_COMPARE_DURATION: LazyLock<Histogram> = LazyLock::new(|| {
    histogram(
        ("tidbrs", "shadow", "compare_duration_seconds"),
        "Bucketed duration (s) of shadow read execution and comparison.",
        exp_buckets(0.0001, 2.0, 20),
    )
});

/// Record one shadow read comparison verdict and duration (`tidbrs_shadow_compare_total{verdict}`
/// and `tidbrs_shadow_compare_duration_seconds`).
pub fn shadow_compare(verdict: &str, duration: Duration) {
    SHADOW_COMPARE_TOTAL.with_label_values(&[verdict]).inc();
    SHADOW_COMPARE_DURATION.observe(duration.as_secs_f64());
}

/// Record one unsupported shadow read comparison under `tidbrs_shadow_unsupported_total{block}`.
pub fn shadow_unsupported(block: &str) {
    SHADOW_UNSUPPORTED_TOTAL.with_label_values(&[block]).inc();
}

/// Current value of `tidbrs_shadow_compare_total{verdict}` (tests).
pub fn shadow_compare_total(verdict: &str) -> u64 {
    SHADOW_COMPARE_TOTAL.with_label_values(&[verdict]).get()
}

/// Current value of `tidbrs_shadow_unsupported_total{block}` (tests).
pub fn shadow_unsupported_total(block: &str) -> u64 {
    SHADOW_UNSUPPORTED_TOTAL.with_label_values(&[block]).get()
}

// ---------------------------------------------------------------------------------------------
// SQL Binding Cache metrics (Go pkg/metrics/bindinfo.go:21-65, D13.2 S1).

static BINDING_CACHE_HIT_COUNTER: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new("binding_cache_hit_total", "Counter of binding cache hit.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

static BINDING_CACHE_MISS_COUNTER: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::with_opts(
            Opts::new("binding_cache_miss_total", "Counter of binding cache miss.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

static BINDING_CACHE_MEM_USAGE: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new("binding_cache_mem_usage", "Memory usage of binding cache.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

static BINDING_CACHE_MEM_LIMIT: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new("binding_cache_mem_limit", "Memory limit of binding cache.")
                .namespace("tidb")
                .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

static BINDING_CACHE_NUM_BINDINGS: LazyLock<Gauge> = LazyLock::new(|| {
    register(
        Gauge::with_opts(
            Opts::new(
                "binding_cache_num_bindings",
                "Number of bindings in binding cache.",
            )
            .namespace("tidb")
            .subsystem("server"),
        )
        .expect("valid metric"),
    )
});

/// Eagerly initialize the 5 SQL binding cache metrics (Go `metrics.InitBindInfoMetrics`).
pub fn init_bindinfo_metrics() {
    LazyLock::force(&BINDING_CACHE_HIT_COUNTER);
    LazyLock::force(&BINDING_CACHE_MISS_COUNTER);
    LazyLock::force(&BINDING_CACHE_MEM_USAGE);
    LazyLock::force(&BINDING_CACHE_MEM_LIMIT);
    LazyLock::force(&BINDING_CACHE_NUM_BINDINGS);
}

/// Increment `tidb_server_binding_cache_hit_total` (`BindingCacheHitCounter`).
pub fn binding_cache_hit_inc() {
    BINDING_CACHE_HIT_COUNTER.inc();
}

/// Current value of `tidb_server_binding_cache_hit_total` (tests).
pub fn binding_cache_hit_total() -> u64 {
    BINDING_CACHE_HIT_COUNTER.get()
}

/// Increment `tidb_server_binding_cache_miss_total` (`BindingCacheMissCounter`).
pub fn binding_cache_miss_inc() {
    BINDING_CACHE_MISS_COUNTER.inc();
}

/// Current value of `tidb_server_binding_cache_miss_total` (tests).
pub fn binding_cache_miss_total() -> u64 {
    BINDING_CACHE_MISS_COUNTER.get()
}

/// Set `tidb_server_binding_cache_mem_usage` (`BindingCacheMemUsage`).
pub fn binding_cache_mem_usage_set(val: f64) {
    BINDING_CACHE_MEM_USAGE.set(val);
}

/// Current value of `tidb_server_binding_cache_mem_usage` (tests).
pub fn binding_cache_mem_usage() -> f64 {
    BINDING_CACHE_MEM_USAGE.get()
}

/// Set `tidb_server_binding_cache_mem_limit` (`BindingCacheMemLimit`).
pub fn binding_cache_mem_limit_set(val: f64) {
    BINDING_CACHE_MEM_LIMIT.set(val);
}

/// Current value of `tidb_server_binding_cache_mem_limit` (tests).
pub fn binding_cache_mem_limit() -> f64 {
    BINDING_CACHE_MEM_LIMIT.get()
}

/// Set `tidb_server_binding_cache_num_bindings` (`BindingCacheNumBindings`).
pub fn binding_cache_num_bindings_set(val: f64) {
    BINDING_CACHE_NUM_BINDINGS.set(val);
}

/// Current value of `tidb_server_binding_cache_num_bindings` (tests).
pub fn binding_cache_num_bindings() -> f64 {
    BINDING_CACHE_NUM_BINDINGS.get()
}

// ---------------------------------------------------------------------------------------------
// D14.1 sub-package metric accessors (executor, session, planner/core, sessiontxn/isolation).

/// Observe `tidb_session_compile_duration_seconds{sql_type}` (`"general"` or `"internal"`).
pub fn compile_duration_scoped(d: Duration, internal: bool) {
    let hist = if internal {
        &*COMPILE_INTERNAL
    } else {
        &*COMPILE_GENERAL
    };
    hist.observe(d.as_secs_f64());
}

/// Returns the pre-resolved `tidb_session_execute_duration_seconds{sql_type}` observer.
pub fn execute_duration_observer(internal: bool) -> Histogram {
    if internal {
        EXECUTE_INTERNAL.clone()
    } else {
        EXECUTE_GENERAL.clone()
    }
}

/// Returns the pre-resolved `tidb_executor_phase_duration_seconds{phase, internal}` summary observer.
pub fn exec_phase_duration_observer(phase: &str, internal: bool) -> SummaryObserver {
    EXEC_PHASE_DURATION.with_label_values(&[phase, if internal { "1" } else { "0" }])
}

/// Increment `tidb_executor_statement_total{type, db, resource_group}` (`metrics.StmtNodeCounter`).
pub fn stmt_node_inc(stmt_type: &str, db: &str, resource_group: &str) {
    let rg = if resource_group.is_empty() {
        DEFAULT_RESOURCE_GROUP
    } else {
        resource_group
    };
    if db.is_empty()
        && rg == DEFAULT_RESOURCE_GROUP
        && let Some(st) = StmtType::from_label(stmt_type)
    {
        statement(st);
        return;
    }
    STATEMENT_TOTAL
        .with_label_values(&[stmt_type, db, rg])
        .inc();
}

/// Current value of `tidb_executor_statement_total{type, db, resource_group}` (tests).
pub fn stmt_node_total(stmt_type: &str, db: &str, resource_group: &str) -> u64 {
    let rg = if resource_group.is_empty() {
        DEFAULT_RESOURCE_GROUP
    } else {
        resource_group
    };
    STATEMENT_TOTAL
        .with_label_values(&[stmt_type, db, rg])
        .get()
}

/// Increment `tidb_executor_statement_db_total{db, type}` (`metrics.DbStmtNodeCounter`).
pub fn db_stmt_node_inc(db: &str, stmt_type: &str) {
    DB_STMT_NODE_COUNTER
        .with_label_values(&[db, stmt_type])
        .inc();
}

/// Current value of `tidb_executor_statement_db_total{db, type}` (tests).
pub fn db_stmt_node_total(db: &str, stmt_type: &str) -> u64 {
    DB_STMT_NODE_COUNTER
        .with_label_values(&[db, stmt_type])
        .get()
}

/// Returns a `tidb_session_txn_state_entering_count{type}` counter handle.
pub fn txn_status_entering_counter(state: &str) -> IntCounter {
    TXN_STATUS_ENTERING_COUNTER.with_label_values(&[state])
}

/// Returns a `tidb_session_txn_state_seconds{type, has_lock}` histogram handle.
pub fn txn_duration_histogram(state: &str, has_lock: bool) -> Histogram {
    TXN_DURATION_HISTOGRAM.with_label_values(&[state, if has_lock { "true" } else { "false" }])
}

/// Returns a `tidb_server_rc_check_ts_conflict_total{type}` counter handle.
pub fn rc_check_ts_conflict_counter(typ: &str) -> IntCounter {
    RC_CHECK_TS_CONFLICT_COUNTER.with_label_values(&[typ])
}

/// Returns `tidb_server_plan_cache_total{type}` (`"prepared"` or `"non-prepared"`).
pub fn plan_cache_hit_counter(is_non_prepared: bool) -> Arc<StripedIntCounter> {
    if is_non_prepared {
        Arc::clone(&PLAN_CACHE_HIT_NON_PREPARED)
    } else {
        Arc::clone(&PLAN_CACHE_HIT_PREPARED)
    }
}

/// Returns `tidb_server_plan_cache_miss_total{type}` (`"prepared"` or `"non-prepared"`).
pub fn plan_cache_miss_counter(is_non_prepared: bool) -> IntCounter {
    if is_non_prepared {
        PLAN_CACHE_MISS_NON_PREPARED.clone()
    } else {
        PLAN_CACHE_MISS_PREPARED.clone()
    }
}

/// Returns `tidb_server_plan_cache_miss_total{type="non-prepared-unsupported"}`.
pub fn non_prep_plan_cache_unsupported_counter() -> IntCounter {
    PLAN_CACHE_MISS_NON_PREPARED_UNSUPPORTED.clone()
}

/// Returns `tidb_statistics_pseudo_estimation_total{type}` (`"nodata"` or `"outdate"`).
pub fn pseudo_estimation_counter(typ: &str) -> IntCounter {
    PSEUDO_ESTIMATION_COUNTER.with_label_values(&[typ])
}

/// Observes `tidb_server_slow_query_cop_mvcc_ratio{sql_type="general"}`
/// (Go `executor_metrics.CopMVCCRatioHistogramGeneral.Observe(ratio)`).
pub fn slow_query_cop_mvcc_ratio_observe(ratio: f64) {
    SLOW_QUERY_COP_MVCC_RATIO_GENERAL.observe(ratio);
}

/// Sample count of `tidb_server_slow_query_cop_mvcc_ratio{sql_type="general"}` (tests).
pub fn slow_query_cop_mvcc_ratio_count() -> u64 {
    SLOW_QUERY_COP_MVCC_RATIO_GENERAL.get_sample_count()
}

/// Sets `tidb_server_memory_quota_bytes` (`metrics.MemoryLimit.Set(bytes)`).
pub fn memory_limit_set(bytes: f64) {
    MEMORY_LIMIT.set(bytes);
}

/// Current value of `tidb_server_memory_quota_bytes` (tests).
pub fn memory_limit() -> f64 {
    MEMORY_LIMIT.get()
}

/// Increments `tidb_server_cpu_profile_total` (`metrics.CPUProfileCounter.Inc()`).
pub fn cpu_profile_inc() {
    CPU_PROFILE_TOTAL.inc();
}

/// Current value of `tidb_server_cpu_profile_total` (tests).
pub fn cpu_profile_total() -> u64 {
    CPU_PROFILE_TOTAL.get()
}

/// Observes `tidb_server_pd_api_execution_duration_seconds{type}`
/// (`metrics.PDAPIExecutionHistogram.WithLabelValues(api_type).Observe(elapsed.as_secs_f64())`).
pub fn pd_api_execution_observe(api_type: &str, elapsed: Duration) {
    PD_API_EXECUTION_DURATION
        .with_label_values(&[api_type])
        .observe(elapsed.as_secs_f64());
}

/// Increments `tidb_server_pd_api_request_total{type, result}`
/// (`metrics.PDAPIRequestCounter.WithLabelValues(api_type, result).Inc()`).
pub fn pd_api_request_inc(api_type: &str, result: &str) {
    PD_API_REQUEST_TOTAL
        .with_label_values(&[api_type, result])
        .inc();
}

/// Current value of `tidb_server_pd_api_request_total{type, result}` (tests).
pub fn pd_api_request_total(api_type: &str, result: &str) -> u64 {
    PD_API_REQUEST_TOTAL
        .with_label_values(&[api_type, result])
        .get()
}

/// Increments `tidb_session_restricted_sql_total` (`metrics.SessionRestrictedSQLCounter.Inc()`).
pub fn session_restricted_sql_inc() {
    SESSION_RESTRICTED_SQL_TOTAL.inc();
}

/// Current value of `tidb_session_restricted_sql_total` (tests).
pub fn session_restricted_sql_total() -> u64 {
    SESSION_RESTRICTED_SQL_TOTAL.get()
}

/// Increments `tidb_domain_load_privilege_total{type}`
/// (`metrics.LoadPrivilegeCounter.WithLabelValues(metrics.RetLabel(err)).Inc()`).
pub fn load_privilege_inc(ok: bool) {
    LOAD_PRIVILEGE_TOTAL
        .with_label_values(&[ret_label(ok)])
        .inc();
}

/// Current value of `tidb_domain_load_privilege_total{type}` (tests).
pub fn load_privilege_total(ok: bool) -> u64 {
    LOAD_PRIVILEGE_TOTAL
        .with_label_values(&[ret_label(ok)])
        .get()
}

/// Increments `tidb_domain_load_sysvarcache_total{type}`
/// (`metrics.LoadSysVarCacheCounter.WithLabelValues(metrics.RetLabel(err)).Inc()`).
pub fn load_sysvar_cache_inc(ok: bool) {
    LOAD_SYSVAR_CACHE_TOTAL
        .with_label_values(&[ret_label(ok)])
        .inc();
}

/// Current value of `tidb_domain_load_sysvarcache_total{type}` (tests).
pub fn load_sysvar_cache_total(ok: bool) -> u64 {
    LOAD_SYSVAR_CACHE_TOTAL
        .with_label_values(&[ret_label(ok)])
        .get()
}

/// Observes `tidb_meta_operation_duration_seconds{type, result}`
/// (`metrics.MetaHistogram.WithLabelValues(op, metrics.RetLabel(err)).Observe(...)`).
pub fn meta_operation_duration(op: &str, ok: bool, elapsed: Duration) {
    META_HISTOGRAM
        .with_label_values(&[op, ret_label(ok)])
        .observe(elapsed.as_secs_f64());
}

/// Sample count of `tidb_meta_operation_duration_seconds{type, result}` (tests).
pub fn meta_operation_sample_count(op: &str, ok: bool) -> u64 {
    META_HISTOGRAM
        .with_label_values(&[op, ret_label(ok)])
        .get_sample_count()
}

/// Observes `tidb_executor_index_lookup_execute_duration_seconds{type="enable_index_lookup_push_down"}`.
pub fn index_lookup_push_down_duration_observe(secs: f64) {
    INDEX_LOOKUP_PUSH_DOWN_DURATION.observe(secs);
}

/// Observes `tidb_executor_index_lookup_row_number{type="enable_index_lookup_push_down"}`.
pub fn index_lookup_push_down_row_number_observe(rows: f64) {
    INDEX_LOOKUP_PUSH_DOWN_ROW_NUMBER.observe(rows);
}

/// Adds to `tidb_executor_index_lookup_rows{type="normal"}`.
pub fn index_lookup_rows_normal_add(rows: u64) {
    INDEX_LOOKUP_ROWS_NORMAL.inc_by(rows);
}

/// Adds to `tidb_executor_index_lookup_rows{type="index_lookup_push_down_hit"}`.
pub fn index_lookup_rows_push_down_hit_add(rows: u64) {
    INDEX_LOOKUP_ROWS_PUSH_DOWN_HIT.inc_by(rows);
}

/// Adds to `tidb_executor_index_lookup_rows{type="index_lookup_push_down_miss"}`.
pub fn index_lookup_rows_push_down_miss_add(rows: u64) {
    INDEX_LOOKUP_ROWS_PUSH_DOWN_MISS.inc_by(rows);
}

/// Adds to `tidb_executor_index_lookup_cop_task_count{type}` (`index_scan_normal` or
/// `index_scan_with_lookup_push_down`).
pub fn index_lookup_cop_tasks_add(push_down: bool, tasks: u64) {
    if push_down {
        INDEX_LOOKUP_COP_TASKS_PUSH_DOWN.inc_by(tasks);
    } else {
        INDEX_LOOKUP_COP_TASKS_NORMAL.inc_by(tasks);
    }
}

/// Increments `tidb_distsql_copr_closest_read{type}` (`"null"`, `"hit"`, or `"miss"`).
pub fn distsql_copr_closest_read_inc(req_type: &str) {
    DISTSQL_COPR_CLOSEST_READ
        .with_label_values(&[req_type])
        .inc();
}

/// Observes `tidb_distsql_copr_resp_size{store}` (Go observes `float64(len(copResp.Data) / 1024)`).
pub fn distsql_copr_resp_body_size_observe(store_addr: &str, size_kib: f64) {
    DISTSQL_COPR_RESP_SIZE
        .with_label_values(&[store_addr])
        .observe(size_kib);
}

#[cfg(test)]
mod tests;
