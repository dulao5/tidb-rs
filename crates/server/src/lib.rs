//! Port of Go TiDB v8.5.8 `pkg/server` (block D03.1; N0 rank 16): MySQL wire transport,
//! `BufferedReadConn`, `PacketIO`, async `IDriver` / `QueryCtx` / `PreparedStatement` /
//! `ResultSet` traits, `TiDBDriver` / `TiDBContext`, `ClientConn` with streaming
//! `writeResultSet`, connection ID allocation, session manager, and result/parameter encoding.
//!
//! - [`buffered_read_conn`]: buffered async stream with non-blocking `is_alive` probe
//!   (`internal/util/buffered_read_conn.go`);
//! - [`packetio`]: 16 KiB buffered packet framing, `0xffffff` splitting, dynamic
//!   `max_allowed_packet`, read timeout, and `conn_shutdown` cancellation (`internal/packetio.go`);
//! - [`err`]: `dbterror.ClassServer` error definitions (`err/error.go`);
//! - [`driver`], [`driver_tidb`]: async driver/context/resultset traits and layered TiDB
//!   session implementation (`driver.go`, `driver_tidb.go`);
//! - [`conn`]: `ClientConn` transport, response packets, and streaming `writeResultSet`
//!   (`conn.go`);
//! - [`dump`], [`column`], [`convert`], [`result_encoder`], [`util`], [`params`],
//!   [`resultset`]: MySQL protocol encoding and binary parameter parsing;
//! - [`server`], [`session_mgr`], [`conn_id`]: server lifecycle, kill dispatch, and global
//!   connection ID allocation.
#![deny(unsafe_code)]
// N13 rule 5 (M-SHARE): a clone of an `Arc` is written `Arc::clone(&x)`.
#![warn(clippy::clone_on_ref_ptr)]

pub mod buffered_read_conn;
pub mod column;
pub mod compress;
pub mod conn;
pub mod conn_id;
pub mod conn_stmt;
pub mod convert;
pub mod coprocessor;
pub mod cursor;
pub mod diagnostics;
pub mod driver;
pub mod driver_tidb;
pub mod dump;
pub mod err;
pub mod http_status;
pub mod metrics;
mod movable_socket;
pub mod packetio;
pub mod params;
pub mod parse;
pub mod proxy_protocol;
pub mod result_encoder;
pub mod resultset;
pub mod route_trace;
pub mod server;
pub mod session_mgr;
pub mod shadow;
pub mod shadow_compare;
pub mod stat;
pub mod tls;
pub mod user_connections;
pub mod util;
