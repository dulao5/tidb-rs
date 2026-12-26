//! SQL from the client's socket to the executors and back: every test speaks the MySQL protocol
//! to a connection of tidb-rs over a store without data, and checks the columns, rows, warnings
//! and errors that the client receives.
//!
//! The expected answers are those of Go TiDB v8.5.8; see [`client`] for how to check them against
//! a Go server. Tests of what only tidb-rs answers (a feature that is not ported) say so.

mod allocations;
mod client;
mod memory_tables;
mod prepared;
mod queries;
mod refusals;
mod sql_mode;
mod statement_state;
mod store;
mod variables;
