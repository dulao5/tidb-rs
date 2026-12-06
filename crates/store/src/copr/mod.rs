//! `pkg/store/copr`: the coprocessor client (block D07.2).
//!
//! Batch coprocessor and MPP (`batch_coprocessor.go`, `batch_request_sender.go`, `mpp*.go`)
//! are TiFlash only and belong to DEF.MPP. The coprocessor cache (`coprocessor_cache.go`)
//! is block D07.4, under the cache exception (A3).

pub mod client_rust;
pub mod coprocessor;
pub mod coprocessor_cache;
pub mod key_ranges;
pub mod region_cache;
pub mod store;
pub mod tikv;
