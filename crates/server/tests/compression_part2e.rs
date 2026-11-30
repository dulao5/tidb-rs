//! End-to-end D03.1 Part 2e wire protocol compression tests (`zlib` & `zstd`):
//! - Go `pkg/server/internal/packetio_test.go` wire vectors (short uncompressed, zlib, zstd,
//!   16 MiB multi-chunk header verification, MariaDB Connector/J 2.x non-strict inner sequence)
//! - Exact `minCompressLength = 50` boundary (`<= 50` uncompressed with `uncompressed_length = 0`,
//!   `> 50` compressed) and `1 MiB` (`1_048_576`) multi-chunk splitting
//! - Multiple zstd levels (`0`, `1`, `3`, `6`, `10`, `19`, `22`, and out-of-range clamp)
//! - Large multi-chunk (`> 1 MiB`) and multi-packet (`> 16 MiB` `0xffffff` fragmented) compressed
//!   reads/writes, plus coalesced multi-packet frames
//! - Dual sequence sync on `Flush()`, command-boundary reset to 0, strict outer compressed
//!   sequence error (`ErrInvalidSequence`), and MariaDB non-strict inner sequence compatibility
//! - `CLIENT_COMPRESS` vs `CLIENT_ZSTD_COMPRESSION_ALGORITHM` precedence (zlib wins when both set)
//! - `CompressionStats` (`Compression`, `Compression_algorithm`, `Compression_level`, strictly
//!   `ScopeSession`) and `SHOW SESSION STATUS LIKE 'Compression%'`
//! - Full `ClientConn` handshake + `COM_PING` + `COM_QUERY` + `COM_CHANGE_USER` round-trips over
//!   both `zlib` and `zstd` compressed connections.

use std::any::Any;
use std::collections::HashMap;
use std::io::Read as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicIsize, AtomicU8, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tidb_base::contextutil::SQLWarn;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, mysql};
use tidb_chunk::Chunk;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_server::buffered_read_conn::BufferedReadConn;
use tidb_server::column::Info as ColumnInfo;
use tidb_server::compress::{
    ASYNC_OFFLOAD_THRESHOLD, compress_payload, decompress_payload, map_zstd_encoder_level,
    normalize_zstd_level,
};
use tidb_server::conn::{
    ClientConn, CompressionStats, STATUS_COMPRESSION, STATUS_COMPRESSION_ALGORITHM,
    STATUS_COMPRESSION_LEVEL, init as init_conn_stats,
};
use tidb_server::driver::{IDriver, QueryCtx, QueryStmt, ResultSet};
use tidb_server::packetio::{
    DEFAULT_WRITER_SIZE, MAX_COMPRESSED_SIZE, MIN_COMPRESS_LENGTH, PacketIO, is_eof_error,
    is_unexpected_eof_error, new_compressed_reader, new_compressed_writer,
};
use tidb_server::server::{DEFAULT_CAPABILITY, Server};
use tidb_server::session_mgr::ServerSessionManager;
use tidb_sessionctx::session_mgr::{ProcessInfo, SessionManager};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::statusvar::{Statistics as _, StatusValue, get_status_vars};
use tidb_sessionctx::variable::{ScopeGlobal, ScopeSession};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};

// ---------------------------------------------------------------------------
// Helpers: DummyGlobalAccessor & Mock Driver/QueryCtx for ClientConn E2E
// ---------------------------------------------------------------------------

struct DummyGlobalAccessor;

impl GlobalVarAccessor for DummyGlobalAccessor {
    fn get_global_sys_var(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(
        &mut self,
        _name: &str,
        _val: &str,
        _update_local: bool,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(
        &mut self,
        _name: &str,
        _val: &str,
        _comment: &str,
    ) -> Result<(), Error> {
        Ok(())
    }
}

struct StringRowsResultSet {
    cols: Vec<ColumnInfo>,
    rows: Vec<Vec<String>>,
    idx: usize,
    closed: bool,
}

impl StringRowsResultSet {
    fn new(col_names: &[&str], rows: Vec<Vec<String>>) -> Self {
        let cols = col_names
            .iter()
            .map(|name| ColumnInfo {
                name: (*name).to_owned(),
                org_name: (*name).to_owned(),
                column_length: 255,
                charset: mysql::DefaultCollationID as u16,
                tp: mysql::TypeVarString,
                ..ColumnInfo::default()
            })
            .collect();
        Self {
            cols,
            rows,
            idx: 0,
            closed: false,
        }
    }
}

#[async_trait]
impl ResultSet for StringRowsResultSet {
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let fts: Vec<FieldType> = self
            .cols
            .iter()
            .map(|_| tidb_types::field_type::new_field_type(mysql::TypeVarString))
            .collect();
        Ok(new_chunk_with_capacity(&fts, 64))
    }
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.closed || self.idx >= self.rows.len() {
            return Ok(());
        }
        let end = (self.idx + 64).min(self.rows.len());
        for row in &self.rows[self.idx..end] {
            for (c, val) in row.iter().enumerate() {
                req.append_bytes(c, val.as_bytes());
            }
        }
        self.idx = end;
        Ok(())
    }
    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }
    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        Ok(())
    }
    fn is_closed(&self) -> bool {
        self.closed
    }
    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [ColumnInfo], Error> {
        Ok(&self.cols)
    }
    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self
            .cols
            .iter()
            .map(|_| tidb_types::field_type::new_field_type(mysql::TypeVarString))
            .collect())
    }
}

struct CompressionTestDriver {
    last_alg: Arc<AtomicIsize>,
    last_level: Arc<AtomicI32>,
}

impl CompressionTestDriver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            last_alg: Arc::new(AtomicIsize::new(-1)),
            last_level: Arc::new(AtomicI32::new(-1)),
        })
    }
}

struct CompressionTestCtx {
    conn_id: u64,
    driver: Arc<CompressionTestDriver>,
    capability: u32,
    vars: SessionVars,
    killer: Arc<SqlKiller>,
    user: Option<UserIdentity>,
}

#[async_trait]
impl IDriver for CompressionTestDriver {
    async fn open_ctx(
        &self,
        conn_id: u64,
        capability: u32,
        _collation: u8,
        _dbname: &str,
        _tls_state: Option<Arc<TlsConnectionState>>,
    ) -> Result<Box<dyn QueryCtx>, Error> {
        Ok(Box::new(CompressionTestCtx {
            conn_id,
            driver: Arc::new(CompressionTestDriver {
                last_alg: Arc::clone(&self.last_alg),
                last_level: Arc::clone(&self.last_level),
            }),
            capability,
            vars: SessionVars::new(Box::new(DummyGlobalAccessor)),
            killer: SqlKiller::new(),
            user: None,
        }))
    }
}

#[async_trait]
impl QueryCtx for CompressionTestCtx {
    fn status(&self) -> u16 {
        mysql::ServerStatusAutocommit
    }
    fn last_message(&self) -> String {
        String::new()
    }
    fn affected_rows(&self) -> u64 {
        0
    }
    fn last_insert_id(&self) -> u64 {
        0
    }
    fn warnings(&self) -> Vec<SQLWarn> {
        Vec::new()
    }
    fn warning_count(&self) -> u16 {
        0
    }
    fn max_allowed_packet(&self) -> u64 {
        67_108_864
    }
    fn connection_id(&self) -> u64 {
        self.conn_id
    }
    fn session_alias(&self) -> String {
        String::new()
    }
    fn enable_redact_log(&self) -> String {
        "OFF".to_owned()
    }
    fn set_connection_status(&mut self, _status: i32) {}
    fn add_in_packet_bytes(&self, _bytes: u64) {}
    fn add_out_packet_bytes(&self, _bytes: u64) {}
    fn get_character_set_results(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_character_set_client(&mut self) -> Result<String, Error> {
        Ok("utf8mb4".to_owned())
    }
    fn get_global_system_var(&self, name: &str) -> Result<String, Error> {
        match name {
            "default_authentication_plugin" => Ok(mysql::AuthNativePassword.to_owned()),
            _ => Ok(String::new()),
        }
    }
    fn match_identity(&self, user: &str, host: &str) -> Result<(String, String), Error> {
        Ok((user.to_owned(), host.to_owned()))
    }
    fn auth_plugin_for_user(&self, _auth_user: &str, _auth_host: &str) -> Result<String, Error> {
        Ok(mysql::AuthNativePassword.to_owned())
    }
    fn auth(
        &mut self,
        user: &UserIdentity,
        _auth_data: &[u8],
        _salt: &[u8],
        _is_unix_socket: bool,
    ) -> Result<(), Error> {
        self.user = Some(user.clone());
        Ok(())
    }
    fn auth_without_verification(&mut self, user: &UserIdentity) -> bool {
        self.user = Some(user.clone());
        true
    }
    fn set_port(&mut self, _port: &str) {}
    fn set_compression_level(&mut self, level: i32) {
        self.vars.compression_level = i64::from(level);
        self.driver.last_level.store(level, Ordering::SeqCst);
    }
    fn set_compression_algorithm(&mut self, alg: isize) {
        self.vars.compression_algorithm = alg as i64;
        self.driver.last_alg.store(alg, Ordering::SeqCst);
    }
    fn has_connection_admin_priv(&self) -> bool {
        false
    }
    fn set_client_capability(&mut self, capability: u32) {
        self.capability = capability;
    }
    fn set_collation(&mut self, _co_id: i32) -> Result<(), Error> {
        Ok(())
    }
    fn set_session_manager(&mut self, _sm: Option<Arc<dyn SessionManager>>) {}
    fn show_process(&self) -> Option<Arc<ProcessInfo>> {
        None
    }
    fn sql_killer(&self) -> Arc<SqlKiller> {
        Arc::clone(&self.killer)
    }
    fn user(&self) -> Option<UserIdentity> {
        self.user.clone()
    }
    fn client_capability(&self) -> u32 {
        self.capability
    }
    fn get_system_var(&self, name: &str) -> (String, bool) {
        if name == "wait_timeout" {
            return ("28800".to_owned(), true);
        }
        (String::new(), false)
    }
    fn parse(&mut self, sql: &str) -> Result<(Vec<QueryStmt>, Vec<SQLWarn>), Error> {
        let dummy = tidb_parser::parse("SELECT 1", &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .into_iter()
            .next()
            .unwrap();
        Ok((
            vec![QueryStmt {
                node: Box::new(dummy),
                raw_sql: sql.to_owned(),
            }],
            Vec::new(),
        ))
    }
    async fn execute_stmt(&mut self, stmt: QueryStmt) -> Result<Option<Box<dyn ResultSet>>, Error> {
        let sql = stmt.raw_sql.trim();
        if sql.eq_ignore_ascii_case("SHOW SESSION STATUS LIKE 'Compression%'") {
            let status = get_status_vars(Some(&self.vars))?;
            let mut rows = Vec::new();
            for key in [
                STATUS_COMPRESSION,
                STATUS_COMPRESSION_ALGORITHM,
                STATUS_COMPRESSION_LEVEL,
            ] {
                if let Some(sv) = status.get(key)
                    && (sv.scope.0 & ScopeSession.0) != 0
                {
                    rows.push(vec![key.to_owned(), sv.value.to_string()]);
                }
            }
            return Ok(Some(Box::new(StringRowsResultSet::new(
                &["Variable_name", "Value"],
                rows,
            ))));
        }
        if sql.eq_ignore_ascii_case("SELECT BIG_PAYLOAD") {
            // > 1.2 MiB response across rows so compressedWriter hits 1 MiB chunking!
            let row_val = "A".repeat(4096);
            let rows = (0..320).map(|_| vec![row_val.clone()]).collect();
            return Ok(Some(Box::new(StringRowsResultSet::new(&["payload"], rows))));
        }
        // Echo query text back in a 1-row result set.
        Ok(Some(Box::new(StringRowsResultSet::new(
            &["val"],
            vec![vec![sql.to_owned()]],
        ))))
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Builds a `HandshakeResponse41` payload advertising `client_cap` and optional `zstd_level`.
fn build_handshake_response41(client_cap: u32, user: &str, zstd_level: Option<u8>) -> Vec<u8> {
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&client_cap.to_le_bytes());
    pkt.extend_from_slice(&0x0100_0000_u32.to_le_bytes()); // max packet size
    pkt.push(mysql::DefaultCollationID as u8);
    pkt.extend_from_slice(&[0u8; 23]); // reserved
    pkt.extend_from_slice(user.as_bytes());
    pkt.push(0); // NUL
    // Empty auth response (ClientSecureConnection => 1-byte len = 0).
    pkt.push(0);
    if client_cap & mysql::ClientPluginAuth > 0 {
        pkt.extend_from_slice(mysql::AuthNativePassword.as_bytes());
        pkt.push(0);
    }
    if client_cap & mysql::ClientConnectAtts > 0 {
        pkt.push(0); // empty attrs
    }
    if client_cap & mysql::ClientZstdCompressionAlgorithm > 0 {
        pkt.push(zstd_level.unwrap_or(3));
    }
    pkt
}

/// Parses server capability bits out of an initial MySQL v10 handshake greeting payload.
fn parse_server_capabilities(greeting: &[u8]) -> u32 {
    assert_eq!(greeting[0], 10, "protocol version 10");
    let nul_pos = greeting[1..]
        .iter()
        .position(|&b| b == 0)
        .expect("version NUL")
        + 1;
    // After version NUL: 4B conn_id + 8B auth_plugin_data_part1 + 1B filler = 13B
    let cap_low_off = nul_pos + 1 + 4 + 8 + 1;
    let low = u16::from_le_bytes([greeting[cap_low_off], greeting[cap_low_off + 1]]);
    // After low(2) + charset(1) + status(2) = +5
    let cap_high_off = cap_low_off + 5;
    let high = u16::from_le_bytes([greeting[cap_high_off], greeting[cap_high_off + 1]]);
    u32::from(low) | (u32::from(high) << 16)
}

/// Reads all result-set rows from a `PacketIO` until the terminating EOF/OK packet.
async fn read_text_result_set(client: &mut PacketIO, deprecate_eof: bool) -> Vec<Vec<String>> {
    let col_cnt_pkt = client.read_packet().await.unwrap();
    let col_cnt = col_cnt_pkt[0] as usize;
    for _ in 0..col_cnt {
        let _col_def = client.read_packet().await.unwrap();
    }
    if !deprecate_eof {
        let eof = client.read_packet().await.unwrap();
        assert_eq!(eof[0], mysql::EOFHeader);
    }
    let mut rows = Vec::new();
    loop {
        let pkt = client.read_packet().await.unwrap();
        if pkt[0] == mysql::EOFHeader && pkt.len() < 9 {
            break;
        }
        let mut off = 0;
        let mut row = Vec::with_capacity(col_cnt);
        for _ in 0..col_cnt {
            let (len, consumed) = decode_lenenc_int(&pkt[off..]);
            off += consumed;
            let s = std::str::from_utf8(&pkt[off..off + len])
                .unwrap()
                .to_owned();
            off += len;
            row.push(s);
        }
        rows.push(row);
    }
    rows
}

fn decode_lenenc_int(data: &[u8]) -> (usize, usize) {
    match data[0] {
        0..=250 => (usize::from(data[0]), 1),
        0xfc => (usize::from(u16::from_le_bytes([data[1], data[2]])), 3),
        0xfd => (
            (u32::from(data[1]) | (u32::from(data[2]) << 8) | (u32::from(data[3]) << 16)) as usize,
            4,
        ),
        0xfe => (
            u64::from_le_bytes(data[1..9].try_into().unwrap()) as usize,
            9,
        ),
        other => panic!("unexpected lenenc prefix {other:#x}"),
    }
}

// ---------------------------------------------------------------------------
// 1. Go pkg/server/internal/packetio_test.go wire vector compatibility
// ---------------------------------------------------------------------------

#[tokio::test]
async fn go_wire_vectors_short_zlib_zstd_and_mariadb_subheader_seq() {
    // 1a. TestPacketIORead/compressed_short
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x27, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x23, 0x00, 0x00, 0x00, 0x03, 0x00, 0x01,
            0x73, 0x65, 0x6c, 0x65, 0x63, 0x74, 0x20, 0x40, 0x40, 0x76, 0x65, 0x72, 0x73, 0x69,
            0x6f, 0x6e, 0x5f, 0x63, 0x6f, 0x6d, 0x6d, 0x65, 0x6e, 0x74, 0x20, 0x6c, 0x69, 0x6d,
            0x69, 0x74, 0x20, 0x31,
        ];
        client_io.write_all(wire).await.unwrap();
        let mut pkt = PacketIO::new(BufferedReadConn::new(server_io));
        pkt.set_compression_algorithm(mysql::CompressionZlib).await;
        let got = pkt.read_packet().await.unwrap();
        assert_eq!(pkt.sequence(), 1);
        assert_eq!(pkt.compressed_sequence(), 1);
        assert_eq!(got, &wire[11..]);
    }

    // 1b. TestPacketIORead/zlib (real MySQL client zlib 0x78 0x5e capture)
    let expected_select_comment =
        b"\x03SELECT 1 /* abcdefghijklmnopqrstuvwxyz_abcdefghijklmnopqrstuvwxyz */";
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x39, 0x00, 0x00, 0x00, 0x49, 0x00, 0x00, 0x78, 0x5e, 0x73, 0x65, 0x60, 0x60, 0x60,
            0x0e, 0x76, 0xf5, 0x71, 0x75, 0x0e, 0x51, 0x30, 0x54, 0xd0, 0xd7, 0x52, 0x48, 0x4c,
            0x4a, 0x4e, 0x49, 0x4d, 0x4b, 0xcf, 0xc8, 0xcc, 0xca, 0xce, 0xc9, 0xcd, 0xcb, 0x2f,
            0x28, 0x2c, 0x2a, 0x2e, 0x29, 0x2d, 0x2b, 0xaf, 0xa8, 0xac, 0x8a, 0xc7, 0x2d, 0xa5,
            0xa0, 0xa5, 0x0f, 0x00, 0x59, 0xd8, 0x1a, 0x09,
        ];
        client_io.write_all(wire).await.unwrap();
        let mut pkt = PacketIO::new(BufferedReadConn::new(server_io));
        pkt.set_compression_algorithm(mysql::CompressionZlib).await;
        let got = pkt.read_packet().await.unwrap();
        assert_eq!(pkt.sequence(), 1);
        assert_eq!(got, expected_select_comment);
    }

    // 1c. TestPacketIORead/zstd (real MySQL client zstd 0x28 0xb5 0x2f 0xfd capture)
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x40, 0x00, 0x00, 0x00, 0x49, 0x00, 0x00, 0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x49, 0xbd,
            0x01, 0x00, 0xf4, 0x02, 0x45, 0x00, 0x00, 0x00, 0x03, 0x53, 0x45, 0x4c, 0x45, 0x43,
            0x54, 0x20, 0x31, 0x20, 0x2f, 0x2a, 0x20, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67,
            0x68, 0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f, 0x70, 0x71, 0x72, 0x73, 0x74, 0x75,
            0x76, 0x77, 0x78, 0x79, 0x7a, 0x5f, 0x20, 0x2a, 0x2f, 0x01, 0x00, 0x74, 0x7b, 0x96,
            0x01,
        ];
        client_io.write_all(wire).await.unwrap();
        let mut pkt = PacketIO::new(BufferedReadConn::new(server_io));
        pkt.set_compression_algorithm(mysql::CompressionZstd).await;
        let got = pkt.read_packet().await.unwrap();
        assert_eq!(pkt.sequence(), 1);
        assert_eq!(got, expected_select_comment);
    }

    // 1d. TestCompressedReaderShort & TestCompressedReaderLong (zlib + zstd) directly
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x19, 0x0, 0x0, 0x0, 0x9c, 0x0, 0x0, 0x78, 0x5e, 0x9b, 0xc1, 0xc0, 0xc0, 0xc0, 0x1c,
            0xec, 0xea, 0xe3, 0xea, 0x1c, 0xa2, 0xa0, 0xe4, 0x38, 0xa8, 0x80, 0x12, 0x0, 0xbe,
            0xe6, 0x26, 0xce,
        ];
        client_io.write_all(wire).await.unwrap();
        let seq = Arc::new(AtomicU8::new(0));
        let mut cr = new_compressed_reader(
            BufferedReadConn::new(server_io),
            mysql::CompressionZlib,
            Arc::clone(&seq),
        );
        let mut hdr = [0u8; 4];
        assert_eq!(cr.read(&mut hdr, Duration::ZERO, None).await.unwrap(), 4);
        assert_eq!(hdr, [0x98, 0x0, 0x0, 0x0]);
        let mut body = vec![0u8; 152];
        assert_eq!(cr.read(&mut body, Duration::ZERO, None).await.unwrap(), 152);
        let expected_aaa = format!("\x03SELECT \"{}\"", "A".repeat(142));
        assert_eq!(body, expected_aaa.as_bytes());
        assert_eq!(seq.load(Ordering::SeqCst), 1);
        cr.close().unwrap();
    }
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x1f, 0x0, 0x0, 0x0, 0x9c, 0x0, 0x0, 0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x9c, 0xb5, 0x0,
            0x0, 0x78, 0x98, 0x0, 0x0, 0x0, 0x3, 0x53, 0x45, 0x4c, 0x45, 0x43, 0x54, 0x20, 0x22,
            0x41, 0x22, 0x1, 0x0, 0xa, 0xa, 0x28, 0x1,
        ];
        client_io.write_all(wire).await.unwrap();
        let seq = Arc::new(AtomicU8::new(0));
        let mut cr = new_compressed_reader(
            BufferedReadConn::new(server_io),
            mysql::CompressionZstd,
            Arc::clone(&seq),
        );
        let mut hdr = [0u8; 4];
        assert_eq!(cr.read(&mut hdr, Duration::ZERO, None).await.unwrap(), 4);
        assert_eq!(hdr, [0x98, 0x0, 0x0, 0x0]);
        let mut body = vec![0u8; 152];
        assert_eq!(cr.read(&mut body, Duration::ZERO, None).await.unwrap(), 152);
        let expected_aaa = format!("\x03SELECT \"{}\"", "A".repeat(142));
        assert_eq!(body, expected_aaa.as_bytes());
        assert_eq!(seq.load(Ordering::SeqCst), 1);
    }

    // 1e. TestSubHeaderWithWrongSequenceNumber (MariaDB Connector/J 2.x compatibility):
    // Outer compressed seq == 0 (valid), inner MySQL seq == 1 (expected 0) -> logs & succeeds!
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x0e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0a, 0x00, 0x00, 0x01, 0x03, 0x73, 0x65,
            0x6c, 0x65, 0x63, 0x74, 0x20, 0x31, 0x3b,
        ];
        client_io.write_all(wire).await.unwrap();
        let mut pkt = PacketIO::new(BufferedReadConn::new(server_io));
        pkt.set_compression_algorithm(mysql::CompressionZlib).await;
        let got = pkt.read_packet().await.unwrap();
        assert_eq!(pkt.sequence(), 1);
        assert_eq!(pkt.compressed_sequence(), 1);
        assert_eq!(got, b"\x03select 1;");
    }

    // 1f. Outer compressed sequence mismatch MUST fail strictly with ErrInvalidSequence (8052).
    {
        let (server_io, mut client_io) = tokio::io::duplex(4096);
        let wire: &[u8] = &[
            0x0e, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, // compressedSequence=5 != expected 0
            0x0a, 0x00, 0x00, 0x00, 0x03, b's', b'e', b'l', b'e', b'c', b't', b' ', b'1', b';',
        ];
        client_io.write_all(wire).await.unwrap();
        let mut pkt = PacketIO::new(BufferedReadConn::new(server_io));
        pkt.set_compression_algorithm(mysql::CompressionZlib).await;
        let err = pkt
            .read_packet()
            .await
            .expect_err("wrong compressed sequence must error");
        assert_eq!(err.code(), errno::ErrInvalidSequence as isize);
        assert!(
            err.to_string()
                .contains("invalid compressed sequence, received 5 while expecting 0"),
            "unexpected error: {err}"
        );
    }
}

// ---------------------------------------------------------------------------
// 2. MinCompressLength (50B) boundary, 1 MiB chunking, zlib/zstd levels
// ---------------------------------------------------------------------------

#[tokio::test]
async fn min_compress_length_boundary_and_writer_header_encoding() {
    // Exactly 10 bytes (< 50): sent uncompressed (uncompressed_length = 0).
    for alg in [mysql::CompressionZlib, mysql::CompressionZstd] {
        let (w_io, mut r_io) = tokio::io::duplex(4096);
        let seq = Arc::new(AtomicU8::new(0));
        let mut cw = new_compressed_writer(Box::new(w_io), alg, Arc::clone(&seq));
        let payload = b"test_short";
        assert_eq!(cw.write(payload, None).await.unwrap(), payload.len());
        cw.flush(None).await.unwrap();

        let mut wire = vec![0u8; 7 + payload.len()];
        r_io.read_exact(&mut wire).await.unwrap();
        assert_eq!(&wire[0..3], &[0x0a, 0x00, 0x00]); // compressed_length = 10
        assert_eq!(wire[3], 0); // seq = 0
        assert_eq!(&wire[4..7], &[0x00, 0x00, 0x00]); // uncompressed_length = 0
        assert_eq!(&wire[7..], payload);
        assert_eq!(seq.load(Ordering::SeqCst), 1);
    }

    // Exactly 50 bytes (== MIN_COMPRESS_LENGTH): MUST NOT compress (Go uses `len(data) > 50`).
    {
        let (w_io, mut r_io) = tokio::io::duplex(4096);
        let seq = Arc::new(AtomicU8::new(0));
        let mut cw = new_compressed_writer(Box::new(w_io), mysql::CompressionZlib, seq);
        let payload = vec![b'X'; MIN_COMPRESS_LENGTH];
        cw.write(&payload, None).await.unwrap();
        cw.flush(None).await.unwrap();

        let mut wire = vec![0u8; 7 + MIN_COMPRESS_LENGTH];
        r_io.read_exact(&mut wire).await.unwrap();
        assert_eq!(&wire[0..3], &[50, 0, 0]);
        assert_eq!(&wire[4..7], &[0, 0, 0], "50 bytes must stay uncompressed");
        assert_eq!(&wire[7..], payload.as_slice());
    }

    // 51 bytes (> MIN_COMPRESS_LENGTH): MUST compress with uncompressed_length = 51.
    for alg in [mysql::CompressionZlib, mysql::CompressionZstd] {
        let (w_io, mut r_io) = tokio::io::duplex(4096);
        let seq = Arc::new(AtomicU8::new(0));
        let mut cw = new_compressed_writer(Box::new(w_io), alg, seq);
        let payload = vec![b'X'; MIN_COMPRESS_LENGTH + 1];
        cw.write(&payload, None).await.unwrap();
        cw.flush(None).await.unwrap();

        let mut hdr = [0u8; 7];
        r_io.read_exact(&mut hdr).await.unwrap();
        let comp_len =
            (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
        let uncomp_len =
            (u32::from(hdr[4]) | (u32::from(hdr[5]) << 8) | (u32::from(hdr[6]) << 16)) as usize;
        assert_eq!(uncomp_len, MIN_COMPRESS_LENGTH + 1);
        assert!(
            comp_len < uncomp_len,
            "repetitive 51B must compress smaller"
        );
        let mut comp_body = vec![0u8; comp_len];
        r_io.read_exact(&mut comp_body).await.unwrap();
        let decoded = decompress_payload(alg, &comp_body, uncomp_len).unwrap();
        assert_eq!(decoded, payload);
    }

    // Unknown compression algorithm errors cleanly in both writer and compress/decompress helpers.
    {
        let (w_io, _r_io) = tokio::io::duplex(4096);
        let seq = Arc::new(AtomicU8::new(0));
        let mut cw = new_compressed_writer(Box::new(w_io), 99, seq);
        cw.write(b"abc", None).await.unwrap();
        let err = cw.flush(None).await.expect_err("unknown alg must fail");
        assert!(err.to_string().contains("Unknown compression algorithm"));
        assert!(compress_payload(99, 3, b"abc").is_err());
        assert!(decompress_payload(99, b"abc", 3).is_err());
    }
}

#[tokio::test]
async fn zstd_multiple_levels_and_clamping_roundtrip() {
    assert_eq!(normalize_zstd_level(0), 3);
    assert_eq!(normalize_zstd_level(-5), 3);
    assert_eq!(normalize_zstd_level(1), 1);
    assert_eq!(normalize_zstd_level(22), 22);
    assert_eq!(normalize_zstd_level(255), 22);

    let payload = "test_zstd ".repeat(200);
    for level in [0, 1, 3, 6, 10, 19, 22, 255] {
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let mut writer = PacketIO::new(BufferedReadConn::new(client_io));
        writer.set_zstd_level(level);
        writer
            .set_compression_algorithm(mysql::CompressionZstd)
            .await;

        let mut reader = PacketIO::new(BufferedReadConn::new(server_io));
        reader.set_zstd_level(level);
        reader
            .set_compression_algorithm(mysql::CompressionZstd)
            .await;

        let mut pkt = Vec::with_capacity(4 + payload.len());
        pkt.extend_from_slice(&[0u8; 4]);
        pkt.extend_from_slice(payload.as_bytes());
        writer.write_packet(&mut pkt).await.unwrap();
        writer.flush().await.unwrap();

        let got = reader.read_packet().await.unwrap();
        assert_eq!(got, payload.as_bytes(), "zstd level {level} mismatch");
    }
}

// ---------------------------------------------------------------------------
// 3. Large >1 MiB chunking, >16 MiB multi-packet, and coalesced frames
// ---------------------------------------------------------------------------

#[tokio::test]
async fn large_1mib_chunking_and_16mib_multipacket_over_zlib_and_zstd() {
    // 3a. Verify 16 MiB 'A' payload emits 1 MiB (0x00, 0x00, 0x10) first compressed chunk header
    // matching Go TestPacketIOWriteCompressed.
    {
        let (w_io, mut r_io) = tokio::io::duplex(256 * 1024);
        let mut pkt = PacketIO::new_for_test(BufWriter::with_capacity(
            DEFAULT_WRITER_SIZE,
            Box::new(w_io),
        ));
        pkt.set_compression_algorithm(mysql::CompressionZlib).await;

        let reader_task = tokio::spawn(async move {
            let mut frames = Vec::new();
            let mut total_uncomp = 0usize;
            loop {
                let mut hdr = [0u8; 7];
                match r_io.read_exact(&mut hdr).await {
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                    Err(e) => panic!("read hdr: {e}"),
                }
                let comp_len = (u32::from(hdr[0])
                    | (u32::from(hdr[1]) << 8)
                    | (u32::from(hdr[2]) << 16)) as usize;
                let seq = hdr[3];
                let uncomp_len = (u32::from(hdr[4])
                    | (u32::from(hdr[5]) << 8)
                    | (u32::from(hdr[6]) << 16)) as usize;
                let mut body = vec![0u8; comp_len];
                r_io.read_exact(&mut body).await.unwrap();
                if uncomp_len > 0 {
                    let mut dec = flate2::read::ZlibDecoder::new(body.as_slice());
                    let mut plain = vec![0u8; uncomp_len];
                    dec.read_exact(&mut plain).await_or_sync();
                    total_uncomp += plain.len();
                } else {
                    total_uncomp += body.len();
                }
                frames.push((comp_len, seq, uncomp_len));
            }
            (frames, total_uncomp)
        });

        let mut payload = vec![b'A'; 16 * 1024 * 1024];
        pkt.write_packet(&mut payload).await.unwrap();
        pkt.flush().await.unwrap();
        drop(pkt); // close duplex so reader sees EOF

        let (frames, total_uncomp) = reader_task.await.unwrap();
        assert_eq!(frames[0].1, 0, "first compressed seq must be 0");
        assert_eq!(
            frames[0].2, MAX_COMPRESSED_SIZE,
            "first chunk uncompressed_length must be 1 MiB (1048576)"
        );
        // 16 MiB input = 4B header + (16 MiB - 4B) payload (< 0xffffff) => 1 MySQL packet
        // of exactly 16 * 1 MiB bytes => 16 compressed chunks of 1 MiB each!
        assert_eq!(frames.len(), 16);
        assert_eq!(frames[15].1, 15);
        assert_eq!(frames[15].2, MAX_COMPRESSED_SIZE);
        assert_eq!(total_uncomp, 16 * 1024 * 1024);
    }

    // 3b. Full PacketIO <-> PacketIO round-trip of >16 MiB (0xffffff + 1024) multi-packet
    // over BOTH zlib and zstd.
    let big_len = mysql::MaxPayloadLen as usize + 1024;
    for alg in [mysql::CompressionZlib, mysql::CompressionZstd] {
        let (server_io, client_io) = tokio::io::duplex(256 * 1024);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let mut client = PacketIO::new(BufferedReadConn::new(client_io));
        server.set_max_allowed_packet((big_len + 1024) as u64);
        server.set_compression_algorithm(alg).await;
        client.set_compression_algorithm(alg).await;

        let writer_task = tokio::spawn(async move {
            let mut pkt = vec![0x42_u8; 4 + big_len];
            pkt[4] = 0x11;
            pkt[4 + MAX_COMPRESSED_SIZE] = 0x77;
            pkt[4 + big_len - 1] = 0x99;
            client.write_packet(&mut pkt).await.unwrap();
            client.flush().await.unwrap();
            // After flush(), sequence MUST equal compressed_sequence.
            assert_eq!(client.sequence(), client.compressed_sequence());
            client
        });

        let got = server.read_packet().await.unwrap();
        assert_eq!(got.len(), big_len);
        assert_eq!(got[0], 0x11);
        assert_eq!(got[MAX_COMPRESSED_SIZE], 0x77);
        assert_eq!(got[big_len - 1], 0x99);
        // Logical MySQL sequence incremented twice (0xffffff + 1024).
        assert_eq!(server.sequence(), 2);
        // Compressed sequence incremented across all 1 MiB chunks (17 chunks).
        assert_eq!(server.compressed_sequence(), 17);

        let _client = writer_task.await.unwrap();
    }

    // 3c. Multiple small MySQL packets coalesced into a single compressed frame before flush.
    for alg in [mysql::CompressionZlib, mysql::CompressionZstd] {
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let mut server = PacketIO::new(BufferedReadConn::new(server_io));
        let mut client = PacketIO::new(BufferedReadConn::new(client_io));
        server.set_compression_algorithm(alg).await;
        client.set_compression_algorithm(alg).await;

        for i in 0u8..10 {
            let mut pkt = vec![0, 0, 0, 0, i, b'r', b'o', b'w', b'_', b'0' + i];
            client.write_packet(&mut pkt).await.unwrap();
        }
        client.flush().await.unwrap();
        // 10 logical packets coalesced into 1 compressed frame => compressed_seq=1, synced to seq=1.
        assert_eq!(client.compressed_sequence(), 1);
        assert_eq!(client.sequence(), 1);

        for i in 0u8..10 {
            let got = server.read_packet().await.unwrap();
            assert_eq!(got, &[i, b'r', b'o', b'w', b'_', b'0' + i]);
            assert_eq!(server.sequence(), i + 1);
            assert_eq!(server.compressed_sequence(), 1);
        }

        // Command-boundary reset brings both sequences back to 0.
        server.set_sequence(0);
        server.set_compressed_sequence(0);
        assert_eq!(server.sequence(), 0);
        assert_eq!(server.compressed_sequence(), 0);
    }
}

trait SyncReadHelper {
    fn await_or_sync(self);
}

impl SyncReadHelper for std::io::Result<()> {
    fn await_or_sync(self) {
        self.unwrap();
    }
}

// ---------------------------------------------------------------------------
// 4. CompressionStats status variables (ScopeSession only, off/zlib/zstd)
// ---------------------------------------------------------------------------

#[test]
fn compression_stats_scope_session_and_values_match_go() {
    init_conn_stats();
    let stats = CompressionStats;
    for name in [
        STATUS_COMPRESSION,
        STATUS_COMPRESSION_ALGORITHM,
        STATUS_COMPRESSION_LEVEL,
    ] {
        let scope = stats.get_scope(name);
        assert_eq!(scope, ScopeSession, "{name} must have ScopeSession");
        assert_eq!(
            scope.0 & ScopeGlobal.0,
            0,
            "{name} must NOT expose ScopeGlobal"
        );
    }

    let mut vars = SessionVars::new(Box::new(DummyGlobalAccessor));

    // No compression
    let m = stats.stats(Some(&vars)).unwrap();
    assert_eq!(m[STATUS_COMPRESSION], StatusValue::Str("OFF".to_owned()));
    assert_eq!(
        m[STATUS_COMPRESSION_ALGORITHM],
        StatusValue::Str(String::new())
    );
    assert_eq!(m[STATUS_COMPRESSION_LEVEL], StatusValue::Int(0));

    // Global registry returns identical values & ScopeSession
    let all = get_status_vars(Some(&vars)).unwrap();
    assert_eq!(all[STATUS_COMPRESSION].scope, ScopeSession);
    assert_eq!(
        all[STATUS_COMPRESSION].value,
        StatusValue::Str("OFF".to_owned())
    );

    // zlib compression (level is always ZlibCompressDefaultLevel = 6)
    vars.compression_algorithm = mysql::CompressionZlib as i64;
    vars.compression_level = 0;
    let m = stats.stats(Some(&vars)).unwrap();
    assert_eq!(m[STATUS_COMPRESSION], StatusValue::Str("ON".to_owned()));
    assert_eq!(
        m[STATUS_COMPRESSION_ALGORITHM],
        StatusValue::Str("zlib".to_owned())
    );
    assert_eq!(
        m[STATUS_COMPRESSION_LEVEL],
        StatusValue::Int(mysql::ZlibCompressDefaultLevel as i64)
    );

    // zstd compression with level 1 & level 11
    vars.compression_algorithm = mysql::CompressionZstd as i64;
    vars.compression_level = 1;
    let m = stats.stats(Some(&vars)).unwrap();
    assert_eq!(m[STATUS_COMPRESSION], StatusValue::Str("ON".to_owned()));
    assert_eq!(
        m[STATUS_COMPRESSION_ALGORITHM],
        StatusValue::Str("zstd".to_owned())
    );
    assert_eq!(m[STATUS_COMPRESSION_LEVEL], StatusValue::Int(1));

    vars.compression_level = 11;
    let all = get_status_vars(Some(&vars)).unwrap();
    assert_eq!(all[STATUS_COMPRESSION_LEVEL].value, StatusValue::Int(11));
    assert_eq!(all[STATUS_COMPRESSION_LEVEL].scope, ScopeSession);

    // Unexpected algorithm value falls back to OFF / "" / 0
    vars.compression_algorithm = 99;
    let m = stats.stats(Some(&vars)).unwrap();
    assert_eq!(m[STATUS_COMPRESSION], StatusValue::Str("OFF".to_owned()));
    assert_eq!(
        m[STATUS_COMPRESSION_ALGORITHM],
        StatusValue::Str(String::new())
    );
    assert_eq!(m[STATUS_COMPRESSION_LEVEL], StatusValue::Int(0));
}

// ---------------------------------------------------------------------------
// 5. Real ClientConn handshake + precedence + COM_PING + COM_QUERY + COM_CHANGE_USER
// ---------------------------------------------------------------------------

async fn run_compressed_client_conn_session(
    client_flags: u32,
    zstd_level: Option<u8>,
    expected_alg: isize,
    expected_status: (&str, &str, &str),
) {
    assert_ne!(
        DEFAULT_CAPABILITY & mysql::ClientCompress,
        0,
        "DEFAULT_CAPABILITY must advertise CLIENT_COMPRESS"
    );
    assert_ne!(
        DEFAULT_CAPABILITY & mysql::ClientZstdCompressionAlgorithm,
        0,
        "DEFAULT_CAPABILITY must advertise CLIENT_ZSTD_COMPRESSION_ALGORITHM"
    );

    let driver = CompressionTestDriver::new();
    let sm = ServerSessionManager::new_standalone();
    let conn_id = sm.next_conn_id();
    let server = Server::new(Arc::clone(&driver) as Arc<dyn IDriver>, sm, None);

    let (server_io, client_io) = tokio::io::duplex(256 * 1024);
    let mut cc = ClientConn::with_server(
        conn_id,
        Arc::clone(&server),
        BufferedReadConn::new_with_addr(server_io, "127.0.0.1:43210"),
    );

    let server_task = tokio::spawn(async move {
        cc.handshake().await.expect("handshake succeeds");
        cc.run().await;
    });

    let mut client = PacketIO::new(BufferedReadConn::new(client_io));
    client.set_max_allowed_packet(67_108_864);

    // 1. Read uncompressed initial greeting and verify advertised compression capabilities.
    let greeting = client.read_packet().await.unwrap();
    let server_caps = parse_server_capabilities(&greeting);
    assert_ne!(server_caps & mysql::ClientCompress, 0);
    assert_ne!(server_caps & mysql::ClientZstdCompressionAlgorithm, 0);

    // 2. Send HandshakeResponse41 (uncompressed).
    let base_caps = mysql::ClientProtocol41
        | mysql::ClientSecureConnection
        | mysql::ClientPluginAuth
        | mysql::ClientDeprecateEOF
        | client_flags;
    let body = build_handshake_response41(base_caps, "root", zstd_level);
    let mut resp_pkt = Vec::with_capacity(4 + body.len());
    resp_pkt.extend_from_slice(&[0u8; 4]);
    resp_pkt.extend_from_slice(&body);
    client.write_packet(&mut resp_pkt).await.unwrap();
    client.flush().await.unwrap();

    // 3. Final handshake OK MUST still be uncompressed.
    let ok = client.read_packet().await.unwrap();
    assert_eq!(ok[0], mysql::OKHeader, "handshake OK must be uncompressed");

    // 4. Switch client wire to negotiated compression algorithm & reset sequences to 0.
    client.set_sequence(0);
    client.set_compressed_sequence(0);
    if expected_alg != mysql::CompressionNone {
        if let Some(lvl) = zstd_level {
            client.set_zstd_level(i32::from(lvl));
        }
        client.set_compression_algorithm(expected_alg).await;
    }

    // 5. COM_PING round-trip (short payload < 50 bytes, uncompressed inner frame inside 7B header).
    let mut ping = vec![0, 0, 0, 0, mysql::ComPing];
    client.write_packet(&mut ping).await.unwrap();
    client.flush().await.unwrap();
    let ping_ok = client.read_packet().await.unwrap();
    assert_eq!(ping_ok[0], mysql::OKHeader);
    client.set_sequence(0);
    client.set_compressed_sequence(0);

    // 6. COM_QUERY SHOW SESSION STATUS LIKE 'Compression%'
    let show_sql = b"SHOW SESSION STATUS LIKE 'Compression%'";
    let mut q_pkt = Vec::with_capacity(5 + show_sql.len());
    q_pkt.extend_from_slice(&[0, 0, 0, 0, mysql::ComQuery]);
    q_pkt.extend_from_slice(show_sql);
    client.write_packet(&mut q_pkt).await.unwrap();
    client.flush().await.unwrap();
    let rows = read_text_result_set(&mut client, true).await;
    let map: HashMap<String, String> = rows
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    assert_eq!(map[STATUS_COMPRESSION], expected_status.0);
    assert_eq!(map[STATUS_COMPRESSION_ALGORITHM], expected_status.1);
    assert_eq!(map[STATUS_COMPRESSION_LEVEL], expected_status.2);
    client.set_sequence(0);
    client.set_compressed_sequence(0);

    // 7. Large compressible query (> 50B request) and > 1 MiB multi-chunk result set!
    let big_q = b"SELECT BIG_PAYLOAD";
    let mut big_pkt = Vec::with_capacity(5 + big_q.len());
    big_pkt.extend_from_slice(&[0, 0, 0, 0, mysql::ComQuery]);
    big_pkt.extend_from_slice(big_q);
    client.write_packet(&mut big_pkt).await.unwrap();
    client.flush().await.unwrap();
    let big_rows = read_text_result_set(&mut client, true).await;
    assert_eq!(big_rows.len(), 320);
    assert_eq!(big_rows[0][0].len(), 4096);
    assert_eq!(big_rows[319][0].len(), 4096);
    client.set_sequence(0);
    client.set_compressed_sequence(0);

    // 8. Long > 50B COM_QUERY request (compressed client -> server) echoing back.
    let long_sql = format!("SELECT '{}'", "B".repeat(200));
    let mut long_pkt = Vec::with_capacity(5 + long_sql.len());
    long_pkt.extend_from_slice(&[0, 0, 0, 0, mysql::ComQuery]);
    long_pkt.extend_from_slice(long_sql.as_bytes());
    client.write_packet(&mut long_pkt).await.unwrap();
    client.flush().await.unwrap();
    let echo_rows = read_text_result_set(&mut client, true).await;
    assert_eq!(echo_rows, vec![vec![long_sql]]);
    client.set_sequence(0);
    client.set_compressed_sequence(0);

    // 9. COM_CHANGE_USER over active compressed connection resets session ZstdLevel to 0
    // while keeping wire compression active.
    if expected_alg == mysql::CompressionZstd {
        let mut cu = vec![0, 0, 0, 0, mysql::ComChangeUser];
        cu.extend_from_slice(b"bob\0");
        cu.push(0); // empty password
        cu.push(0); // empty db
        cu.extend_from_slice(&[mysql::DefaultCollationID as u8, 0]); // 2-byte charset
        cu.extend_from_slice(mysql::AuthNativePassword.as_bytes());
        cu.push(0);
        client.write_packet(&mut cu).await.unwrap();
        client.flush().await.unwrap();
        let cu_ok = client.read_packet().await.unwrap();
        assert_eq!(cu_ok[0], mysql::OKHeader);
        assert_eq!(
            driver.last_level.load(Ordering::SeqCst),
            0,
            "COM_CHANGE_USER must reset ZstdLevel to 0"
        );
        client.set_sequence(0);
        client.set_compressed_sequence(0);

        // Subsequent COM_PING still succeeds over the compressed wire.
        let mut ping2 = vec![0, 0, 0, 0, mysql::ComPing];
        client.write_packet(&mut ping2).await.unwrap();
        client.flush().await.unwrap();
        let ping2_ok = client.read_packet().await.unwrap();
        assert_eq!(ping2_ok[0], mysql::OKHeader);
        client.set_sequence(0);
        client.set_compressed_sequence(0);
    }

    // 10. Clean COM_QUIT.
    let mut quit = vec![0, 0, 0, 0, mysql::ComQuit];
    client.write_packet(&mut quit).await.unwrap();
    client.flush().await.unwrap();
    server_task.await.unwrap();
}

#[tokio::test]
async fn client_conn_handshake_and_queries_zlib_zstd_precedence_and_none() {
    // No compression
    run_compressed_client_conn_session(0, None, mysql::CompressionNone, ("OFF", "", "0")).await;

    // zlib only (CLIENT_COMPRESS)
    run_compressed_client_conn_session(
        mysql::ClientCompress,
        None,
        mysql::CompressionZlib,
        ("ON", "zlib", "6"),
    )
    .await;

    // zstd only (CLIENT_ZSTD_COMPRESSION_ALGORITHM) with level 1 and level 9
    run_compressed_client_conn_session(
        mysql::ClientZstdCompressionAlgorithm,
        Some(1),
        mysql::CompressionZstd,
        ("ON", "zstd", "1"),
    )
    .await;
    run_compressed_client_conn_session(
        mysql::ClientZstdCompressionAlgorithm,
        Some(9),
        mysql::CompressionZstd,
        ("ON", "zstd", "9"),
    )
    .await;

    // Precedence: BOTH CLIENT_COMPRESS and CLIENT_ZSTD_COMPRESSION_ALGORITHM set
    // (e.g. `mysql --compression-algorithms=zlib,zstd`) => zlib MUST win!
    run_compressed_client_conn_session(
        mysql::ClientCompress | mysql::ClientZstdCompressionAlgorithm,
        Some(5),
        mysql::CompressionZlib,
        ("ON", "zlib", "6"),
    )
    .await;
}

#[test]
fn zstd_level_mapping_and_level22_small_payload_resource_bound() {
    // Four bounded tiers matching Go klauspost/compress/zstd.EncoderLevelFromZstd:
    // 0 -> default (3), 1..=2 -> 1, 3..=5 -> 3, 6..=9 -> 7, 10..=22 -> 11.
    assert_eq!(map_zstd_encoder_level(0), 3);
    assert_eq!(map_zstd_encoder_level(-1), 3);
    assert_eq!(map_zstd_encoder_level(1), 1);
    assert_eq!(map_zstd_encoder_level(2), 1);
    assert_eq!(map_zstd_encoder_level(3), 3);
    assert_eq!(map_zstd_encoder_level(5), 3);
    assert_eq!(map_zstd_encoder_level(6), 7);
    assert_eq!(map_zstd_encoder_level(9), 7);
    assert_eq!(map_zstd_encoder_level(10), 11);
    assert_eq!(map_zstd_encoder_level(22), 11);
    assert_eq!(map_zstd_encoder_level(255), 11);

    // Regression guard: `zstd::bulk::compress` with bounded level mapping must compress small
    // packets at client level 22 in microseconds/single-digit ms (streaming Encoder without
    // pledged_src_size took ~164 ms and allocated ~723 MB per call).
    for &size in &[100usize, 2048] {
        let payload = vec![b'x'; size];
        let start = std::time::Instant::now();
        for _ in 0..10 {
            let compressed = compress_payload(mysql::CompressionZstd, 22, &payload).unwrap();
            let decoded = decompress_payload(mysql::CompressionZstd, &compressed, size).unwrap();
            assert_eq!(decoded, payload);
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(200),
            "10x zstd level-22 compress+decompress of {size}B took {elapsed:?}; expected < 200ms"
        );
    }
}

#[tokio::test]
async fn large_payload_async_offload_roundtrip_zlib_and_zstd_level22() {
    let payload_len = ASYNC_OFFLOAD_THRESHOLD + 32 * 1024; // 96 KiB -> exercises spawn_blocking path
    let body: Vec<u8> = (0..payload_len)
        .map(|i| ((i * 31 + (i >> 7)) & 0xff) as u8)
        .collect();

    for &(alg, level) in &[(mysql::CompressionZlib, 0), (mysql::CompressionZstd, 22)] {
        let (server_io, client_io) = tokio::io::duplex(256 * 1024);
        let mut writer_pkt = PacketIO::new(BufferedReadConn::new(client_io));
        if alg == mysql::CompressionZstd {
            writer_pkt.set_zstd_level(level);
        }
        writer_pkt.set_compression_algorithm(alg).await;

        let mut reader_pkt = PacketIO::new(BufferedReadConn::new(server_io));
        reader_pkt.set_compression_algorithm(alg).await;

        let mut wire = vec![0u8; 4 + body.len()];
        wire[4..].copy_from_slice(&body);
        let writer_task = tokio::spawn(async move {
            writer_pkt.write_packet(&mut wire).await.unwrap();
            writer_pkt.flush().await.unwrap();
        });

        let got = reader_pkt.read_packet().await.unwrap();
        writer_task.await.unwrap();
        assert_eq!(got, body);
    }
}

#[tokio::test]
async fn truncated_compressed_frame_body_matches_go_eof_semantics() {
    use tokio::io::AsyncWriteExt;

    // 1. 7-byte compressed header declaring compressed_length = 10, followed by 0 body bytes -> ERR_EOF
    //    (matching Go `io.ReadFull(cr.r, cr.data)` returning `io.EOF`).
    {
        let (server_io, mut client_io) = tokio::io::duplex(1024);
        let mut reader_pkt = PacketIO::new(BufferedReadConn::new(server_io));
        reader_pkt
            .set_compression_algorithm(mysql::CompressionZlib)
            .await;

        // compressed_length = 10, seq = 0, uncompressed_length = 0
        client_io.write_all(&[10, 0, 0, 0, 0, 0, 0]).await.unwrap();
        drop(client_io);

        let err = reader_pkt.read_packet().await.expect_err("expected EOF");
        assert!(
            is_eof_error(&err),
            "expected ERR_EOF for 0-byte body after compressed header, got {err}"
        );
        assert!(!is_unexpected_eof_error(&err));
    }

    // 2. 7-byte compressed header declaring compressed_length = 10, followed by 3 body bytes -> ERR_UNEXPECTED_EOF.
    {
        let (server_io, mut client_io) = tokio::io::duplex(1024);
        let mut reader_pkt = PacketIO::new(BufferedReadConn::new(server_io));
        reader_pkt
            .set_compression_algorithm(mysql::CompressionZlib)
            .await;

        client_io
            .write_all(&[10, 0, 0, 0, 0, 0, 0, 1, 2, 3])
            .await
            .unwrap();
        drop(client_io);

        let err = reader_pkt
            .read_packet()
            .await
            .expect_err("expected unexpected EOF");
        assert!(
            is_unexpected_eof_error(&err),
            "expected ERR_UNEXPECTED_EOF for partial compressed body, got {err}"
        );
    }
}
