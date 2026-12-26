//! Execution runtime of tidb-rs: the parts of N3 (`specs/exceptions/N3-A1-concurrency-memory/
//! spec.md`) that sit below every executor, session and store crate (N0 rank 1).
//!
//! | Module | N3 | What |
//! |---|---|---|
//! | [`pool`] | 3.1 第 2 条, 3.2 | The one data-plane tokio runtime in three topologies (Steal / NoSteal / Pinned) and the [`ExecPool`] handle: `spawn`, `spawn_with_recover` |
//! | [`control`] | 3.6 (#474 R-5) | Dedicated 2-thread [`ControlRuntime`] (`tidb-rs-ctrl`) for control-plane tasks |
//! | [`place`] | 3.1 第 2 条 | `Pinned`: long commands leave the connection's thread; connections leave busy threads |
//! | [`slice`] | 3.1 第 5 条, 3.6 | Per-task poll instrumentation: CPU-slice accounting, poll-stall detection, the time-sliced [`checkpoint`] |
//! | [`admission`] | 3.6 Q1 | Statement admission: Go `util.TokenLimiter` (`token-limit`) |
//! | [`store_window`] | 3.6 Q2 | Per-store in-flight window and Go/client-go `tidb_store_limit` |
//! | [`blocking`] | 3.6 Q3, 3.7 | Bounded blocking pool |
//! | [`metrics`] | 3.6 观测 | Queue depth and wait time, poll stalls, CPU slices |
//!
//! Defaults equal Go: unlimited Q2 window, `tidb_store_limit` 0 (off), `token-limit` 1000 and
//! queueing (never rejecting). The functional exceptions of N3 3.6 (per-group shares, rejecting
//! on overload, AIMD) are configuration that is off by default and reports "not supported" when
//! switched on, until their benchmarks decide.
//!
//! Every task must be started through [`ExecPool`] (or [`Runtime::spawn_connection`]): that
//! is what installs the per-task slice state that [`checkpoint`] and the stall detector use.

#![forbid(unsafe_code)]

pub mod admission;
mod balance;
pub mod blocking;
pub mod cancel;
pub mod channel;
pub mod control;
pub mod home_tasks;
pub mod local;
pub mod metrics;
pub mod overflow;
pub mod place;
pub mod pool;
pub mod slice;
pub mod stall;
pub mod store_window;
pub mod topsql_cpu;
pub mod wait_group;

pub use admission::Admission;
pub use admission::AdmissionConfig;
pub use admission::TokenLimiter;
pub use blocking::BlockingConfig;
pub use blocking::BlockingKind;
pub use blocking::BlockingPool;
pub use blocking::block_in_place;
pub use cancel::ChildToken;
pub use cancel::KillCancel;
pub use control::ControlRuntime;
pub use pool::ExecPool;
pub use pool::PanicError;
pub use pool::Runtime;
pub use pool::RuntimeConfig;
pub use pool::TaskExit;
pub use pool::Topology;
pub use slice::CheckpointHook;
pub use slice::CheckpointStride;
pub use slice::SliceConfig;
pub use slice::checkpoint;
pub use store_window::InflightPermit;
pub use store_window::StoreTokenLimitError;
pub use store_window::StoreWindows;
pub use store_window::StoreWindowsConfig;
pub use topsql_cpu::SmallDigest;
pub use topsql_cpu::StmtCpuSink;
pub use topsql_cpu::TopSqlTagGuard;
pub use topsql_cpu::TopSqlTaskTag;
pub use wait_group::DoneGuard;
pub use wait_group::WaitGroup;

/// A configuration switch of a functional exception (N3 3.6) that has not been implemented:
/// the default (Go) behaviour is the only one available until its benchmark decides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotSupported(pub &'static str);

impl std::fmt::Display for NotSupported {
    // glue: error text of a not-yet-implemented N3 functional exception
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} is not supported yet (N3 3.6 functional exception, off by default)",
            self.0
        )
    }
}

impl std::error::Error for NotSupported {}
