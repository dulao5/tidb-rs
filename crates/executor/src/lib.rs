//! Port of Go TiDB v8.5.8 `pkg/executor` (blocks D12.x; N0 rank 14).
//!
//! This crate starts with the executor interface of N3
//! (`specs/exceptions/N3-A1-concurrency-memory/spec.md` §3.1, foundation-interfaces §2):
//! [`exec::Executor`] is Go's Volcano interface `Open` / `Next(ctx, chk)` / `Close` with
//! async methods, used as `Box<dyn Executor>` (one boxed future per call); it is `Send`, not
//! `Sync`. Worker tasks only get an [`exec::ExecCtx`], never the session.
//!
//! VS1-13 (block D12.0): the executor interface and base executor (`internal::exec`),
//! `ExecStmt` / `recordSet` ([`adapter`]), the [`compiler`], the executor builder's dispatch
//! ([`builder`]), [`detach`], the executor metrics and helpers. What the framework needs from
//! the session and from unported blocks is in [`glue`]. The executors come with VS1-12 and
//! VS1-34…VS1-36.
//!
//! VS1-12 (block D12.1): the point get executor ([`point_get`]) and the builder helpers it
//! needs (`NewRowDecoder`, the snapshot, ... in [`builder`]).
//!
//! VS1-36 (block D12.5): the in-memory sort and top-n executors ([`sortexec`]) and their
//! `buildSort` / `buildTopN` in [`builder`].
//!
//! D12.3 part A (the aggregation executors): the stream aggregation ([`aggregate`]), its
//! group checker (`internal::vecgroupchecker`, counted in D12.0) and
//! `buildStreamAggFromChildExec` in [`builder`].
#![deny(unsafe_code)]
// N13 rule 5 (M-SHARE): a clone of an `Arc` is written `Arc::clone(&x)`, so a bare `.clone()`
// is always a value clone (Go `Clone`).
#![warn(clippy::clone_on_ref_ptr)]

pub mod adapter;
pub mod adapter_slow_log;
pub mod aggfuncs;
pub mod aggregate;
pub mod analyze_utils;
#[cfg(test)]
mod basic_executors_test;
pub mod batch_point_get;
pub mod bind;
pub mod builder;
pub(crate) mod cluster_info;
pub mod compiler;
pub mod consistency;
pub mod coprocessor;
pub mod cte;
pub mod cte_table_reader;
pub mod cteutil;
pub mod ddl;
pub mod deadlock_history;
pub mod decode_sql_digests;
pub mod detach;
pub mod distsql;
pub mod exec;
#[cfg(test)]
mod executor_required_rows_test;
pub mod expand;
pub mod explain;
#[cfg(test)]
mod explain_tests;
pub(crate) mod final_detach;
pub mod glue;
#[cfg(test)]
mod govec_aggexec_test;
#[cfg(test)]
mod govec_basicexec_test;
pub mod index_merge;
pub mod index_merge_core;
pub mod infoschema_reader;
pub mod inspection_common;
pub mod inspection_profile;
pub mod inspection_result;
pub mod inspection_summary;
pub mod internal;
pub mod join;
pub mod keydecoder;
mod lazy_workers;
pub mod mem_reader;
pub mod memtable_reader;
pub mod metrics;
pub mod metrics_reader;
pub mod opt_rule_blacklist;
pub mod perfschema_reader;
pub mod pipelined_window;
pub mod point_get;
pub mod prepared;
pub mod profile;
pub mod projection;
pub mod reload_expr_pushdown_blacklist;
pub mod retry_guard;
pub mod sample;
pub mod select;
pub mod set;
pub mod show;
pub mod show_affinity;
pub mod show_bdr_role;
pub mod show_ddl;
pub mod show_ddl_job_queries;
pub mod show_ddl_jobs;
pub mod show_import_jobs;
pub mod show_next_row_id;
pub mod show_partition;
pub mod show_placement;
pub mod show_regions;
pub mod show_slow_queries;
pub mod show_stats;
pub mod shuffle;
pub mod simple;
pub(crate) mod sleep;
pub mod slow_query;
pub mod sortexec;
pub mod staticrecordset;
pub mod stmtsummary;
pub mod table_reader;
#[cfg(any(test, feature = "test-util"))]
pub mod testutil;
pub mod trace;
pub mod union_scan;
pub mod unionexec;
pub mod utils;
pub mod window;

pub use exec::{ExecCtx, Executor};
