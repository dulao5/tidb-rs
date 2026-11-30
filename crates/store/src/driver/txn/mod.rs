//! `pkg/store/driver/txn`: the snapshot, scanner, union iterator, buffer batch getter, key
//! errors, and the read-only transaction driver (block D07.1 part 1 & part 2a).

pub mod batch_getter;
pub mod error;
pub mod scanner;
pub mod snapshot;
pub mod txn_driver;
pub mod union_iter;
