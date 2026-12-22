//! `pkg/util/tracing` (block D14.0 & D14.3).
//!
//! [`opt_trace`] holds the optimizer trace structures (D14.0). [`util`] provides the lightweight
//! in-process span recorder, `appdash` JSON / row / log formatters, and TiKV `ExecDetailsV2`
//! child-span builder for `TRACE` (D14.3, TR-3).

pub mod opt_trace;
pub mod util;
