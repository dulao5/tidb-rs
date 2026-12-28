//! Port of Go TiDB v8.5.8 block D00.2: constants, error codes and errors
//! (`pkg/parser/mysql`, `pkg/parser/terror`, `pkg/errno`, `pkg/util/dbterror`,
//! `kv.StoreType`, `pkg/config`, `metrics.ExecuteErrorToLabel`, `contextutil.WarnAppender`).
//!
//! The lowest layer of tidb-rs (N0, rank 0): every other crate may depend on it, it depends
//! on no tidb-rs crate. The Go code is the specification; see `specs/D00.2-base/` and the
//! `// go:` annotations.

#![forbid(unsafe_code)]

pub mod bitmap;
pub mod blocked;
pub mod config;
pub mod contextutil;
pub mod dbterror;
pub mod disjointset;
pub mod errno;
pub mod errors;
pub mod farm;
pub mod gofmt;
pub mod gomap;
pub mod gostd;
pub mod gotoml;
pub mod incompatible_metadata;
pub mod intset;
pub mod kv;
pub mod metrics;
pub mod mvmap;
pub mod mysql;
pub mod panic_guard;
pub mod rate;
pub mod redact;
pub mod selection;
pub mod sem;
pub mod structured_log;
pub mod terror;
mod terror_registry;
pub mod texttree;
pub mod tikvutil;
pub mod timeutil;
pub mod tls;
pub mod util_format;

pub use errors::Error;
pub use gofmt::Arg;
