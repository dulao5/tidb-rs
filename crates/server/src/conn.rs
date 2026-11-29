//! go-file: pkg/server/conn.go
//!
//! MySQL client connection transport, packet/response helpers (`readPacket`, `writePacket`,
//! `flush`, `writeOK`, `writeOkWith`, `writeError`, `writeEOF`), streaming result-set writing
//! (`writeResultSet`, `writeChunks`, `writeColumnInfo`), connection status CAS, and SQL killer
//! liveness probes.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Instant;

use tidb_base::gofmt::Arg;
use tidb_base::tls::TlsConnectionState;
use tidb_base::{Error, errno, errors, go_args, mysql, terror};
use tidb_execdetails::execdetails::StmtExecDetails;
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_parser::auth::UserIdentity;
use tidb_runtime::cancel::ChildToken;
use tidb_session::Session;
use tidb_sessionctx::variable::names::InitConnect;
use tidb_sessionctx::variable::tidb_defs::{DefHostname, DefaultAuthPlugin};

use crate::buffered_read_conn::BufferedReadConn;
use crate::column::{Info, ResultEncoder, dump_binary_row, dump_text_row};
use crate::driver::{self, QueryCtx};
use crate::dump;
use crate::err::{
    ErrAccessDenied, ErrAccessDeniedNoPassword, ErrNewAbortingConnection, ErrNotSupportedAuthMode,
    ErrSecureTransportRequired,
};
use crate::packetio::{PacketIO, is_eof_error};
use crate::parse::{self, Response41};
use crate::resultset::ResultSet as TiDBResultSet;
use crate::server::Server;
use crate::tls::{RewindDuplex, TlsServerConfig, extract_tls_connection_state};
use crate::util::{InputDecoder, length_encoded_int_size};

/// Connection status: actively dispatching / executing a command.
pub const CONN_STATUS_DISPATCHING: i32 = 0;
/// Connection status: idle and waiting to read the next client packet.
pub const CONN_STATUS_READING: i32 = 1;
/// Connection status: closed by server (`variable.ConnStatusShutdown`).
pub const CONN_STATUS_SHUTDOWN: i32 = 2;
/// Connection status: notified by server (`KILL CONNECTION` / drain) to close.
pub const CONN_STATUS_WAIT_SHUTDOWN: i32 = 3;

/// RAII guard restoring `SqlKiller.in_write_result_set`, finish callback, and connection-alive
/// probe on drop.
struct WriteResultGuard {
    killer: Arc<SqlKiller>,
    clear_alive: Option<Box<dyn FnOnce() + Send>>,
}

impl Drop for WriteResultGuard {
    // glue: restore in_write_result_set, finish callback, and alive probe on exit, cancel, or unwind
    fn drop(&mut self) {
        self.killer.clear_finish_func();
        self.killer
            .in_write_result_set
            .store(false, Ordering::SeqCst);
        if let Some(clear) = self.clear_alive.take() {
            clear();
        }
    }
}

/// Represents a MySQL client connection and its protocol transport state.
pub struct ClientConn {
    pkt: Option<PacketIO>,
    buf_read_conn: Option<Arc<BufferedReadConn>>,
    server: Option<Arc<Server>>,
    capability: u32,
    connection_id: u64,
    user: String,
    dbname: String,
    salt: [u8; 20],
    last_packet: Vec<u8>,
    ctx: Option<Box<dyn QueryCtx>>,
    attrs: HashMap<String, String>,
    peer_host: String,
    peer_port: String,
    server_host: String,
    status: AtomicI32,
    last_code: u16,
    collation: u8,
    last_active: Instant,
    auth_plugin: String,
    is_unix_socket: bool,
    socket_cred_uid: Option<u32>,
    pp_enabled: bool,
    tls_state: Option<Arc<TlsConnectionState>>,
    rs_encoder: Option<ResultEncoder>,
    input_decoder: Option<InputDecoder>,
    /// Per-statement cancellation token checked at packet boundaries during streaming writes.
    finish_cancel: Option<Arc<ChildToken>>,
    /// Per-connection shutdown token attached to `PacketIO` for `KILL CONNECTION`.
    conn_shutdown: Option<ChildToken>,
    /// Optional OS username override for `auth_socket` unit tests (Go `mockOSUserForAuthSocketTest`).
    #[cfg(test)]
    mock_os_user: Option<String>,
}

// glue: generate a 20-byte MySQL handshake salt matching Go fastrand.Buf(20) (bytes in 1..=126 excluding '$')
fn generate_handshake_salt() -> [u8; 20] {
    let mut raw = [0u8; 80];
    getrandom::fill(&mut raw).expect("OS RNG failed when generating MySQL handshake salt");
    let mut salt = [0u8; 20];
    for (i, dst) in salt.iter_mut().enumerate() {
        let word = u32::from_le_bytes([raw[i * 4], raw[i * 4 + 1], raw[i * 4 + 2], raw[i * 4 + 3]]);
        let mut b = ((u64::from(word) * 127) >> 32) as u8;
        if b == 0 || b == b'$' {
            b += 1;
        }
        *dst = b;
    }
    salt
}

// glue: Go bytes.Trim(data, "\x00") for caching_sha2_password / tidb_sm3_password responses
fn trim_nul_bytes(data: &[u8]) -> Vec<u8> {
    let start = data.iter().position(|&b| b != 0).unwrap_or(data.len());
    let end = data
        .iter()
        .rposition(|&b| b != 0)
        .map_or(start, |idx| idx + 1);
    data[start..end].to_vec()
}

// glue: net.SplitHostPort equivalent handling IPv4, IPv6 `[::1]:port`, and hostnames
fn split_host_port(addr: &str) -> Result<(&str, &str), Error> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, port_part) = rest
            .split_once("]:")
            .ok_or_else(|| errors::new(format!("missing port in address {addr}")))?;
        return Ok((host, port_part));
    }
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| errors::new(format!("missing port in address {addr}")))?;
    if host.contains(':') {
        return Err(errors::new(format!("too many colons in address {addr}")));
    }
    Ok((host, port))
}

impl ClientConn {
    /// Creates a new [`ClientConn`] initialized with default collation, status, salt, and auth plugin.
    // go: newClientConn L2 (arena/chunk allocators wire in Part 2c)
    pub fn new(connection_id: u64) -> Self {
        Self {
            pkt: None,
            buf_read_conn: None,
            server: None,
            capability: 0,
            connection_id,
            user: String::new(),
            dbname: String::new(),
            salt: generate_handshake_salt(),
            last_packet: Vec::new(),
            ctx: None,
            attrs: HashMap::new(),
            peer_host: String::new(),
            peer_port: String::new(),
            server_host: String::new(),
            status: AtomicI32::new(CONN_STATUS_DISPATCHING),
            last_code: 0,
            collation: mysql::DefaultCollationID as u8,
            last_active: Instant::now(),
            auth_plugin: mysql::AuthNativePassword.to_owned(),
            is_unix_socket: false,
            socket_cred_uid: None,
            pp_enabled: false,
            tls_state: None,
            rs_encoder: None,
            input_decoder: None,
            finish_cancel: None,
            conn_shutdown: None,
            #[cfg(test)]
            mock_os_user: None,
        }
    }

    /// Creates a [`ClientConn`] attached to `server` and `conn`, ready for [`Self::handshake`].
    // glue: Server-bound ClientConn constructor for handshake & connection lifecycle
    pub fn with_server(
        connection_id: u64,
        server: Arc<Server>,
        conn: Arc<BufferedReadConn>,
    ) -> Self {
        let mut cc = Self::new(connection_id);
        cc.server = Some(server);
        cc.is_unix_socket = conn.is_unix_socket();
        cc.socket_cred_uid = conn.socket_cred_uid();
        cc.set_conn(conn);
        cc
    }

    /// Returns a shared reference to the attached [`QueryCtx`].
    // go: clientConn.getCtx L1
    pub fn get_ctx(&self) -> Option<&dyn QueryCtx> {
        self.ctx.as_deref()
    }

    /// Returns a mutable reference to the attached [`QueryCtx`].
    // glue: mutable QueryCtx accessor
    pub fn get_ctx_mut(&mut self) -> Option<&mut (dyn QueryCtx + 'static)> {
        self.ctx.as_deref_mut()
    }

    /// Replaces the attached [`QueryCtx`].
    // go: clientConn.SetCtx L1
    pub fn set_ctx(&mut self, ctx: Option<Box<dyn QueryCtx>>) {
        self.ctx = ctx;
    }

    /// Formats connection summary matching Go `clientConn.String()`.
    // go: clientConn.String L1
    pub fn conn_string(&self) -> String {
        let collation_str = mysql::Collations
            .get(&u16::from(self.collation))
            .copied()
            .unwrap_or("");
        let remote_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr())
            .unwrap_or("");
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        format!(
            "id:{}, addr:{} status:{:b}, collation:{}, user:{}",
            self.connection_id, remote_addr, status, collation_str, self.user
        )
    }

    /// Sets the connection status atomically and mirrors it into `SessionVars.connection_status`.
    // go: clientConn.setStatus L1
    pub fn set_status(&mut self, status: i32) {
        self.status.store(status, Ordering::SeqCst);
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_connection_status(status);
        }
    }

    /// Loads the current connection status atomically.
    // go: clientConn.getStatus L1
    pub fn get_status(&self) -> i32 {
        self.status.load(Ordering::SeqCst)
    }

    /// Atomically compares and swaps the connection status.
    // go: clientConn.CompareAndSwapStatus L1
    pub fn compare_and_swap_status(&self, old_status: i32, new_status: i32) -> bool {
        self.status
            .compare_exchange(old_status, new_status, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Sends an `AuthSwitchRequest` (`0xfe`) asking the client to switch authentication plugin
    /// and returns the client's follow-up auth response packet.
    // go: clientConn.authSwitchRequest L2 (LDAP SASL method and extension plugins omitted per D03.1-D2(b) / #448)
    pub async fn auth_switch_request(&mut self, plugin: &str) -> Result<Vec<u8>, Error> {
        let client_plugin = if plugin == mysql::AuthLDAPSASL {
            format!("{plugin}_client")
        } else if plugin == mysql::AuthLDAPSimple {
            mysql::AuthMySQLClearPassword.to_owned()
        } else {
            plugin.to_owned()
        };

        let enclen = 1 + client_plugin.len() + 1 + self.salt.len() + 1;
        let mut data = Vec::with_capacity(4 + enclen);
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::AuthSwitchRequest);
        data.extend_from_slice(client_plugin.as_bytes());
        data.push(0x00);
        data.extend_from_slice(&self.salt);
        data.push(0x00);

        if let Err(err) = self.write_packet(&mut data).await {
            tidb_base::log_debug!(
                "write response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        if let Err(err) = self.flush(None).await {
            tidb_base::log_debug!(
                "flush response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        let resp = match self.read_packet().await {
            Ok(r) => r,
            Err(err) => {
                if is_eof_error(&err) {
                    tidb_base::log_warn!(
                        "authSwitchRequest response fail due to connection has be closed by client-side",
                        "conn" => self.connection_id,
                    );
                } else {
                    tidb_base::log_warn!(
                        "authSwitchRequest response fail",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                }
                return Err(err);
            }
        };
        self.auth_plugin = plugin.to_owned();
        Ok(resp)
    }

    /// Runs the full MySQL connection handshake: initial greeting, optional TLS upgrade,
    /// `HandshakeResponse41` parsing, plugin authentication, `use_db`, `init_connect` (`1184` on
    /// error), and final handshake OK packet (resetting `sequence = 0`).
    // go: clientConn.handshake L2 (PacketIO compression activation lands in Part 2e)
    pub async fn handshake(&mut self) -> Result<(), Error> {
        if let Err(err) = self.write_initial_handshake().await {
            if is_eof_error(&err) {
                tidb_base::log_debug!(
                    "Could not send handshake due to connection has be closed by client-side",
                    "conn" => self.connection_id,
                );
            } else {
                tidb_base::log_debug!(
                    "Write init handshake to client fail",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
            }
            return Err(err);
        }

        if let Err(err) = self
            .read_optional_ssl_request_and_handshake_response()
            .await
        {
            if let Err(err1) = self.write_error(&err, None).await {
                tidb_base::log_debug!(
                    "writeError failed",
                    "conn" => self.connection_id,
                    "error" => &err1,
                );
            }
            return Err(err);
        }

        // MySQL supports an "init_connect" query run on initial connection before sending OK.
        if let Err(err) = self.init_connect().await {
            tidb_base::log_warn!(
                "init_connect failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            let init_err = ErrNewAbortingConnection.fast_gen_by_args(go_args!(
                self.connection_id,
                "unconnected",
                self.user.clone(),
                self.peer_host.clone(),
                "init_connect command failed"
            ));
            if let Err(err1) = self.write_error(&init_err, None).await {
                terror::log(Some(&err1));
            }
            return Err(init_err);
        }

        let mut data = Vec::with_capacity(4 + 32);
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::OKHeader);
        data.extend_from_slice(&[0, 0]);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, mysql::ServerStatusAutocommit);
            data.extend_from_slice(&[0, 0]);
        }

        let write_res = self.write_packet(&mut data).await;
        if let Some(pkt) = self.pkt.as_mut() {
            pkt.set_sequence(0);
        }
        if let Err(err) = write_res {
            tidb_base::log_debug!(
                "write response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }

        if let Err(err) = self.flush(None).await {
            tidb_base::log_debug!(
                "flush response to client failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }

        // With `mysql --compression-algorithms=zlib,zstd` both flags are set; zlib takes precedence.
        if self.capability & mysql::ClientCompress > 0 {
            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.set_compression_algorithm(mysql::CompressionZlib);
            }
        } else if self.capability & mysql::ClientZstdCompressionAlgorithm > 0
            && let Some(ctx) = self.ctx.as_deref_mut()
        {
            ctx.set_compression_algorithm(mysql::CompressionZstd);
        }

        Ok(())
    }

    /// Writes the server's initial MySQL v10 handshake greeting packet.
    ///
    /// Opens a temporary session to enforce the 1st `max-connections` (`1040`) check point and
    /// read `@@global.default_authentication_plugin`, then closes and clears the temporary session
    /// before sending the greeting packet.
    // go: clientConn.writeInitialHandshake L1
    pub async fn write_initial_handshake(&mut self) -> Result<(), Error> {
        let server_cap = self
            .server
            .as_ref()
            .map_or(crate::server::DEFAULT_CAPABILITY, |s| s.capability());

        let mut data = Vec::with_capacity(128);
        data.extend_from_slice(&[0u8; 4]);

        // min protocol version 10
        data.push(10);
        // server version[00] (R35 unified version string from tidb-log)
        let global_cfg = tidb_base::config::get_global_config();
        let version = tidb_log::server_version(&global_cfg);
        data.extend_from_slice(version.as_bytes());
        data.push(0);
        // connection id (low 32 bits)
        data.extend_from_slice(&(self.connection_id as u32).to_le_bytes());
        // auth-plugin-data-part-1 (8 bytes)
        data.extend_from_slice(&self.salt[0..8]);
        // filler [00]
        data.push(0);
        // capability flags lower 2 bytes
        data.push(server_cap as u8);
        data.push((server_cap >> 8) as u8);
        // default collation byte
        if self.collation == 0 {
            self.collation = mysql::DefaultCollationID as u8;
        }
        data.push(self.collation);
        // server status
        dump::uint16(&mut data, mysql::ServerStatusAutocommit);
        // capability flags upper 2 bytes
        data.push((server_cap >> 16) as u8);
        data.push((server_cap >> 24) as u8);
        // length of auth-plugin-data (20 + 1)
        data.push((self.salt.len() + 1) as u8);
        // reserved 10 [00]
        data.extend_from_slice(&[0u8; 10]);
        // auth-plugin-data-part-2 (12 bytes) + NUL
        data.extend_from_slice(&self.salt[8..]);
        data.push(0);

        // Open temporary session for 1st max-connections check and default_authentication_plugin.
        if self.ctx.is_none() {
            self.open_session().await?;
        }
        let def_auth_plugin = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.get_global_system_var(DefaultAuthPlugin)?
        };
        self.auth_plugin = def_auth_plugin.clone();
        data.extend_from_slice(def_auth_plugin.as_bytes());

        // Close the temporary session so it is reopened with client capability/collation/TLS state.
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.close()?;
        }
        self.set_ctx(None);

        data.push(0);
        self.write_packet(&mut data).await?;
        self.flush(None).await
    }

    /// Reads one MySQL packet after syncing `PacketIO::max_allowed_packet` from `SessionVars`
    /// (closes `#215`), and accounts incoming bytes on `SessionVars.in_packet_bytes`.
    // go: clientConn.readPacket L1
    pub async fn read_packet(&mut self) -> Result<Vec<u8>, Error> {
        let max_allowed = self.ctx.as_ref().map(|c| c.max_allowed_packet());
        let Some(pkt) = self.pkt.as_mut() else {
            return Err(errors::new("clientConn has no PacketIO"));
        };
        if let Some(limit) = max_allowed {
            pkt.set_max_allowed_packet(limit);
        }
        let data = pkt.read_packet().await?;
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.add_in_packet_bytes(data.len() as u64);
        }
        Ok(data)
    }

    /// Writes one MySQL packet (with 4 leading header bytes) and accounts outgoing bytes on
    /// `SessionVars.out_packet_bytes`.
    // go: clientConn.writePacket L1
    pub async fn write_packet(&mut self, data: &mut [u8]) -> Result<(), Error> {
        if let Some(ctx) = self.ctx.as_ref() {
            ctx.add_out_packet_bytes(data.len() as u64);
        }
        let Some(pkt) = self.pkt.as_mut() else {
            return Ok(());
        };
        pkt.write_packet(data).await
    }

    /// Reads the client's `SSLRequest` (optional) and `HandshakeResponse41`, upgrades to TLS
    /// when negotiated, enforces `@@global.require_secure_transport` (`3159`), runs plugin
    /// negotiation & full auth exchanges, and authenticates the session.
    // go: clientConn.readOptionalSSLRequestAndHandshakeResponse L2 (zstd PacketIO level wires in Part 2e; audit plugin hook marked #448)
    pub async fn read_optional_ssl_request_and_handshake_response(&mut self) -> Result<(), Error> {
        let mut data = match self.read_packet().await {
            Ok(d) => d,
            Err(err) => {
                if is_eof_error(&err) {
                    tidb_base::log_debug!(
                        "wait handshake response fail due to connection has be closed by client-side",
                        "conn" => self.connection_id,
                    );
                } else {
                    tidb_base::log_debug!(
                        "wait handshake response fail",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                }
                return Err(err);
            }
        };

        if data.len() < 2 {
            tidb_base::log_warn!(
                "got malformed handshake response",
                "conn" => self.connection_id,
                "packetData" => data.as_slice(),
            );
            return Err(mysql::ErrMalformPacket.clone());
        }

        let cap_low = u32::from(u16::from_le_bytes([data[0], data[1]]));
        if cap_low & mysql::ClientProtocol41 == 0 {
            tidb_base::log_warn!(
                "ClientProtocol41 flag is not set, please upgrade client",
                "conn" => self.connection_id,
            );
            return Err(ErrNotSupportedAuthMode.clone());
        }

        let mut resp = Response41::default();
        let mut pos = match parse::handshake_response_header(self.connection_id, &mut resp, &data) {
            Ok(p) => p,
            Err(err) => {
                terror::log(Some(&err));
                return Err(err);
            }
        };

        if let Err(err) = self.peer_host("", true) {
            terror::log(Some(&err));
            return Err(err);
        }

        // TODO(audit-plugin #448): Go calls cc.server.checkAuditPlugin(cc) (plugin.PreAuth) at pkg/server/conn.go:599 when PROXY protocol is enabled

        // Close the pre-bootstrap window: before `mysql.global_variables` has loaded at least once,
        // `require_secure_transport` is unknown, so fail closed on TCP logins.
        if !self.is_unix_socket && self.server.as_ref().is_some_and(|s| !s.is_sysvar_ready()) {
            let err = ErrSecureTransportRequired.fast_gen_by_args(vec![]);
            terror::log(Some(&err));
            return Err(err);
        }

        if resp.capability & mysql::ClientSSL > 0 {
            let tls_cfg = self.server.as_ref().and_then(|s| s.get_tls_config());
            if let Some(tls_cfg) = tls_cfg {
                self.upgrade_to_tls(tls_cfg).await?;
                data = match self.read_packet().await {
                    Ok(d) => d,
                    Err(err) => {
                        tidb_base::log_warn!(
                            "read handshake response failure after upgrade to TLS",
                            "conn" => self.connection_id,
                            "error" => &err,
                        );
                        return Err(err);
                    }
                };
                pos = match parse::handshake_response_header(self.connection_id, &mut resp, &data) {
                    Ok(p) => p,
                    Err(err) => {
                        terror::log(Some(&err));
                        return Err(err);
                    }
                };
            }
        } else if tidb_sessionctx::variable::hook_state::RequireSecureTransport
            .load(Ordering::SeqCst)
            && !self.is_unix_socket
        {
            let err = ErrSecureTransportRequired.fast_gen_by_args(vec![]);
            terror::log(Some(&err));
            return Err(err);
        }

        if let Err(err) = parse::handshake_response_body(self.connection_id, &mut resp, &data, pos)
        {
            terror::log(Some(&err));
            return Err(err);
        }

        let server_cap = self
            .server
            .as_ref()
            .map_or(crate::server::DEFAULT_CAPABILITY, |s| s.capability());
        self.capability = resp.capability & server_cap;
        self.user = resp.user.clone();
        self.dbname = resp.db_name.clone();
        self.collation = resp.collation;
        self.attrs = resp.attrs.clone();

        self.handle_auth_plugin(&mut resp).await?;

        match resp.auth_plugin.as_str() {
            mysql::AuthCachingSha2Password => {
                resp.auth = self.auth_sha(&resp).await?;
            }
            mysql::AuthTiDBSM3Password => {
                resp.auth = self.auth_sm3(&resp).await?;
            }
            mysql::AuthNativePassword
            | mysql::AuthSocket
            | mysql::AuthTiDBSessionToken
            | mysql::AuthTiDBAuthToken
            | mysql::AuthMySQLClearPassword
            | mysql::AuthLDAPSASL
            | mysql::AuthLDAPSimple => {}
            _ => return Err(errors::new("Unknown auth plugin")),
        }

        if let Err(err) = self
            .open_session_and_do_auth(&resp.auth, &resp.auth_plugin, resp.zstd_level)
            .await
        {
            tidb_base::log_warn!(
                "open new session or authentication failure",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        Ok(())
    }

    /// Negotiates the client/server authentication plugin based on `CLIENT_PLUGIN_AUTH` and
    /// the matched account's configured plugin.
    // go: clientConn.handleAuthPlugin L2 (extension authPlugins omitted per #448)
    pub async fn handle_auth_plugin(&mut self, resp: &mut Response41) -> Result<(), Error> {
        if resp.capability & mysql::ClientPluginAuth > 0 {
            let new_auth = match self.check_auth_plugin(resp).await {
                Ok(a) => a,
                Err(err) => {
                    tidb_base::log_warn!(
                        "failed to check the user authplugin",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                    return Err(err);
                }
            };
            if !new_auth.is_empty() {
                resp.auth = new_auth;
            }
            match resp.auth_plugin.as_str() {
                mysql::AuthCachingSha2Password
                | mysql::AuthTiDBSM3Password
                | mysql::AuthNativePassword
                | mysql::AuthSocket
                | mysql::AuthTiDBSessionToken
                | mysql::AuthMySQLClearPassword
                | mysql::AuthLDAPSASL
                | mysql::AuthLDAPSimple => {}
                _ => {
                    tidb_base::log_warn!(
                        "Unknown Auth Plugin",
                        "conn" => self.connection_id,
                        "plugin" => resp.auth_plugin.as_str(),
                    );
                }
            }
        } else {
            // MySQL 5.1 and older clients don't support authentication plugins.
            tidb_base::log_warn!(
                "Client without Auth Plugin support; Please upgrade client",
                "conn" => self.connection_id,
            );
            self.check_auth_plugin(resp).await?;
            resp.auth_plugin = mysql::AuthNativePassword.to_owned();
        }
        Ok(())
    }

    /// Implements the `caching_sha2_password` full-authentication round trip (`AuthMoreData [0x01, 0x04]`).
    ///
    /// Enforces ruling `R39` (`D03.1-D2(a)`): non-empty passwords are accepted only over TLS or
    /// local Unix domain socket (plain TCP and RSA public-key request `0x02` are rejected with `1045`).
    // go: clientConn.authSha L2 (ruling R39 rejects non-empty password on plain TCP and 0x02 RSA pubkey request; delegates wire I/O through AuthConn methods)
    pub async fn auth_sha(&mut self, resp: &Response41) -> Result<Vec<u8>, Error> {
        const REQUEST_RSA_PUB_KEY: u8 = 2;
        const FAST_AUTH_FAIL: u8 = 4;

        // Empty password (`[]`): skip FastAuthFail (matches Go #40831).
        if resp.auth.is_empty() {
            return Ok(Vec::new());
        }

        // Ruling R39: non-empty password full-auth requires TLS or Unix socket.
        if self.tls_state.is_none() && !self.is_unix_socket {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }

        if let Err(err) = self.write_auth_more_data(&[FAST_AUTH_FAIL]).await {
            tidb_base::log_warn!(
                "authSha packet write failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        if let Err(err) = self.flush_auth().await {
            tidb_base::log_warn!(
                "authSha packet flush failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        let data = match self.read_packet_auth().await {
            Ok(d) => d,
            Err(err) => {
                tidb_base::log_warn!(
                    "authSha packet read failed",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
                return Err(err);
            }
        };
        if data == [REQUEST_RSA_PUB_KEY] {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }
        Ok(trim_nul_bytes(&data))
    }

    /// Implements the `tidb_sm3_password` full-authentication round trip (`AuthMoreData [0x01, 0x04]`).
    ///
    /// Enforces ruling `R39` (`D03.1-D2(a)`): unified with `caching_sha2_password` to allow
    /// non-empty passwords over TLS or Unix domain socket and reject plain TCP (`1045`).
    // go: clientConn.authSM3 L2 (ruling R39 rejects non-empty password on plain TCP and 0x02 RSA pubkey request; delegates wire I/O through AuthConn methods)
    pub async fn auth_sm3(&mut self, resp: &Response41) -> Result<Vec<u8>, Error> {
        const REQUEST_RSA_PUB_KEY: u8 = 2;
        const FAST_AUTH_FAIL: u8 = 4;

        if resp.auth.is_empty() {
            return Ok(Vec::new());
        }

        // Ruling R39: unified with caching_sha2_password — require TLS or Unix socket.
        if self.tls_state.is_none() && !self.is_unix_socket {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }

        if let Err(err) = self.write_auth_more_data(&[FAST_AUTH_FAIL]).await {
            tidb_base::log_error!(
                "authSM3 packet write failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        if let Err(err) = self.flush_auth().await {
            tidb_base::log_error!(
                "authSM3 packet flush failed",
                "conn" => self.connection_id,
                "error" => &err,
            );
            return Err(err);
        }
        let data = match self.read_packet_auth().await {
            Ok(d) => d,
            Err(err) => {
                tidb_base::log_error!(
                    "authSM3 packet read failed",
                    "conn" => self.connection_id,
                    "error" => &err,
                );
                return Err(err);
            }
        };
        if data == [REQUEST_RSA_PUB_KEY] {
            let host = if self.peer_host.is_empty() {
                DefHostname.to_owned()
            } else {
                self.peer_host.clone()
            };
            return Err(ErrAccessDenied.fast_gen_by_args(go_args!(self.user.clone(), host, "YES")));
        }
        Ok(trim_nul_bytes(&data))
    }

    /// Opens a fresh [`QueryCtx`] from the server driver and checks `instance.max-connections` (`1040`).
    // go: clientConn.openSession L1
    pub async fn open_session(&mut self) -> Result<(), Error> {
        let server = self
            .server
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| errors::new("clientConn has no Server"))?;
        let ctx = server
            .driver()
            .open_ctx(
                self.connection_id,
                self.capability,
                self.collation,
                &self.dbname,
                self.tls_state.as_ref().map(Arc::clone),
            )
            .await?;
        self.set_ctx(Some(ctx));
        server.check_connection_count_limit()?;
        Ok(())
    }

    /// Ensures a session is open, runs credential/SSL/lock/expiration authentication, configures
    /// port/compression/default database (`use_db`), and attaches the `SessionManager`.
    // go: clientConn.openSessionAndDoAuth L1
    pub async fn open_session_and_do_auth(
        &mut self,
        auth_data: &[u8],
        auth_plugin: &str,
        zstd_level: i32,
    ) -> Result<(), Error> {
        if self.ctx.is_none() {
            self.open_session().await?;
        }

        let has_password = if auth_data.is_empty() { "NO" } else { "YES" };
        let (host, port) = self.peer_host(has_password, false)?;

        // Defensive Go conn.go:839-841 check: TCP auth_socket returns 1698 if reached directly.
        if !self.is_unix_socket && auth_plugin == mysql::AuthSocket {
            return Err(
                ErrAccessDeniedNoPassword.fast_gen_by_args(go_args!(self.user.clone(), host))
            );
        }

        let user_identity = UserIdentity {
            username: self.user.clone(),
            hostname: host,
            current_user: false,
            auth_username: String::new(),
            auth_hostname: String::new(),
            auth_plugin: auth_plugin.to_owned(),
        };

        {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.auth(&user_identity, auth_data, &self.salt, self.is_unix_socket)?;
            ctx.set_port(&port);
            ctx.set_compression_level(zstd_level);
        }

        if !self.dbname.is_empty() {
            let db = self.dbname.clone();
            self.use_db(&db).await?;
        }

        if let (Some(server), Some(ctx)) = (self.server.as_ref(), self.ctx.as_deref_mut()) {
            ctx.set_session_manager(Some(server.session_manager()));
        }
        Ok(())
    }

    /// Resolves the user's configured authentication plugin and triggers `authSwitchRequest`
    /// (including empty-password fallback to `mysql_native_password`, `tidb_auth_token` ->
    /// `mysql_clear_password`, and Unix `SO_PEERCRED` lookup for `auth_socket`).
    // go: clientConn.checkAuthPlugin L1
    pub async fn check_auth_plugin(&mut self, resp: &mut Response41) -> Result<Vec<u8>, Error> {
        if self.ctx.is_none() {
            self.open_session().await?;
        }

        if resp.auth_plugin == mysql::AuthTiDBSessionToken {
            return Ok(resp.auth.clone());
        }

        let has_password = if resp.auth.is_empty() { "NO" } else { "YES" };
        let (host, _) = self.peer_host(has_password, false)?;

        let (auth_user, auth_host) = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            match ctx.match_identity(&self.user, &host) {
                Ok(id) => id,
                Err(_) => {
                    return Err(ErrAccessDenied.fast_gen_by_args(go_args!(
                        self.user.clone(),
                        host,
                        has_password
                    )));
                }
            }
        };

        let user_plugin = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            match ctx.auth_plugin_for_user(&auth_user, &auth_host) {
                Ok(p) => p,
                Err(_) => {
                    tidb_base::log_warn!(
                        "Failed to get authentication method for user",
                        "conn" => self.connection_id,
                        "user" => self.user.as_str(),
                        "host" => host.as_str(),
                    );
                    String::new()
                }
            }
        };

        if user_plugin == mysql::AuthSocket {
            if !self.is_unix_socket {
                return Err(ErrAccessDenied.fast_gen_by_args(go_args!(
                    self.user.clone(),
                    host,
                    has_password
                )));
            }
            resp.auth_plugin = mysql::AuthSocket.to_owned();
            let uname = self.resolve_unix_socket_username()?;
            return Ok(uname.into_bytes());
        }

        if user_plugin.is_empty() {
            if resp.auth_plugin != mysql::AuthNativePassword
                && resp.capability & mysql::ClientPluginAuth > 0
            {
                resp.auth_plugin = mysql::AuthNativePassword.to_owned();
                let auth_data = self.auth_switch_request(mysql::AuthNativePassword).await?;
                return Ok(auth_data);
            }
            return Ok(Vec::new());
        }

        if self.auth_plugin != user_plugin || self.auth_plugin != resp.auth_plugin {
            let target_plugin = if user_plugin == mysql::AuthTiDBAuthToken {
                mysql::AuthMySQLClearPassword
            } else {
                user_plugin.as_str()
            };
            if resp.capability & mysql::ClientPluginAuth > 0 {
                let auth_data = self.auth_switch_request(target_plugin).await?;
                resp.auth_plugin = target_plugin.to_owned();
                return Ok(auth_data);
            } else if target_plugin != mysql::AuthNativePassword {
                return Err(ErrNotSupportedAuthMode.clone());
            }
        }

        Ok(Vec::new())
    }

    /// Resolves and caches the peer `(host, port)`. On Unix domain sockets, sets `peer_host` and
    /// `server_host` to `"localhost"` (`DefHostname`).
    // go: clientConn.PeerHost L1
    pub fn peer_host(
        &mut self,
        has_password: &str,
        update: bool,
    ) -> Result<(String, String), Error> {
        if !self.peer_host.is_empty() && (!self.pp_enabled || !update) {
            return Ok((self.peer_host.clone(), self.peer_port.clone()));
        }
        if self.is_unix_socket {
            self.peer_host = DefHostname.to_owned();
            self.server_host = DefHostname.to_owned();
            return Ok((self.peer_host.clone(), String::new()));
        }
        let remote_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr().to_owned())
            .unwrap_or_default();
        let (host, port) = split_host_port(&remote_addr).map_err(|_| {
            ErrAccessDenied.gen_with_stack_by_args(go_args!(
                self.user.clone(),
                remote_addr.clone(),
                has_password.to_owned()
            ))
        })?;
        self.peer_host = host.to_owned();
        self.peer_port = port.to_owned();

        let local_addr = self
            .buf_read_conn
            .as_ref()
            .map(|c| c.local_addr().to_owned())
            .unwrap_or_default();
        let (server_host, _) = split_host_port(&local_addr).map_err(|_| {
            ErrAccessDenied.gen_with_stack_by_args(go_args!(
                self.user.clone(),
                remote_addr.clone(),
                has_password.to_owned()
            ))
        })?;
        self.server_host = server_host.to_owned();

        Ok((self.peer_host.clone(), self.peer_port.clone()))
    }

    /// Returns whether `init_connect` should be skipped (`CONNECTION_ADMIN` or `SUPER`).
    // go: clientConn.skipInitConnect L1
    pub fn skip_init_connect(&self) -> bool {
        self.ctx
            .as_ref()
            .is_some_and(|ctx| ctx.has_connection_admin_priv())
    }

    /// Initializes `rs_encoder` from `@@character_set_results` (empty if reading fails).
    // go: clientConn.initResultEncoder L1
    pub fn init_result_encoder(&mut self) {
        let chs = match self.ctx.as_deref_mut() {
            Some(ctx) => match ctx.get_character_set_results() {
                Ok(chs) => chs,
                Err(err) => {
                    tidb_base::log_warn!(
                        "get character_set_results system variable failed",
                        "error" => &err,
                    );
                    String::new()
                }
            },
            None => String::new(),
        };
        self.rs_encoder = Some(ResultEncoder::new(&chs));
    }

    /// Initializes `input_decoder` from `@@character_set_client` (empty if reading fails).
    // go: clientConn.initInputEncoder L1
    pub fn init_input_encoder(&mut self) {
        let chs = match self.ctx.as_deref_mut() {
            Some(ctx) => match ctx.get_character_set_client() {
                Ok(chs) => chs,
                Err(err) => {
                    tidb_base::log_warn!(
                        "get character_set_client system variable failed",
                        "error" => &err,
                    );
                    String::new()
                }
            },
            None => String::new(),
        };
        self.input_decoder = Some(InputDecoder::new(&chs));
    }

    /// Executes `@@global.init_connect` statements during handshake unless empty or skipped by
    /// `CONNECTION_ADMIN`, draining any returned result sets.
    // go: clientConn.initConnect L1
    pub async fn init_connect(&mut self) -> Result<(), Error> {
        let val = {
            let ctx = self
                .ctx
                .as_ref()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.get_global_system_var(InitConnect)?
        };
        if val.is_empty() || self.skip_init_connect() {
            return Ok(());
        }
        tidb_base::log_debug!("init_connect starting", "conn" => self.connection_id);
        let (stmts, _warns) = {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.parse(&val)?
        };
        for stmt in stmts {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            if let Some(mut rs) = ctx.execute_stmt(stmt).await? {
                let mut req = rs.new_chunk()?;
                loop {
                    rs.next(ctx, &mut req).await?;
                    if req.num_rows() == 0 {
                        break;
                    }
                }
                let _ = rs.close(ctx).await;
            }
        }
        tidb_base::log_debug!("init_connect complete", "conn" => self.connection_id);
        Ok(())
    }

    /// Switches the active database by parsing and executing `use \`<db>\``.
    // go: clientConn.useDB L1
    pub async fn use_db(&mut self, db: &str) -> Result<(), Error> {
        let sql = format!("use `{db}`");
        let (mut stmts, _warns) = {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            ctx.parse(&sql)?
        };
        let Some(stmt) = stmts.drain(..).next() else {
            return Err(mysql::ErrMalformPacket.clone());
        };
        {
            let ctx = self
                .ctx
                .as_deref_mut()
                .ok_or_else(|| errors::new("clientConn has no QueryCtx"))?;
            let _ = ctx.execute_stmt(stmt).await?;
        }
        self.dbname = db.to_owned();
        Ok(())
    }

    /// Flushes buffered outgoing packets, records `WriteSQLRespDuration`, and increments warning
    /// counters matching Go `clientConn.flush`.
    // go: clientConn.flush L1
    pub async fn flush(&mut self, stmt_detail: Option<&mut StmtExecDetails>) -> Result<(), Error> {
        let start_time = stmt_detail.as_ref().map(|_| Instant::now());
        let res = match self.pkt.as_mut() {
            Some(pkt) => pkt.flush().await,
            None => Ok(()),
        };
        if let (Some(detail), Some(start)) = (stmt_detail, start_time) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(start.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        if let Some(ctx) = self.ctx.as_ref()
            && ctx.warning_count() > 0
        {
            for warn in ctx.warnings() {
                let code = warn.err.code();
                if code > 0 && code <= u16::MAX as isize {
                    errno::increment_warning(code as u16, &self.user, &self.peer_host);
                }
            }
        }
        res
    }

    /// Writes a standard OK packet with current session status and flushes.
    // go: clientConn.writeOK L1
    pub async fn write_ok(
        &mut self,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        self.write_ok_with(mysql::OKHeader, true, status, stmt_detail)
            .await
    }

    /// Writes an OK (or EOF-as-OK when `ClientDeprecateEOF` is set) packet.
    // go: clientConn.writeOkWith L1
    pub async fn write_ok_with(
        &mut self,
        header: u8,
        flush: bool,
        status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let (msg, affected_rows, last_insert_id, warn_cnt) = match self.ctx.as_ref() {
            Some(ctx) => (
                ctx.last_message(),
                ctx.affected_rows(),
                ctx.last_insert_id(),
                ctx.warning_count(),
            ),
            None => (String::new(), 0, 0, 0),
        };

        let enclen = if !msg.is_empty() {
            length_encoded_int_size(msg.len() as u64) + msg.len()
        } else {
            0
        };

        let mut data = Vec::with_capacity(4 + 32 + enclen);
        data.extend_from_slice(&[0u8; 4]);
        data.push(header);
        dump::length_encoded_int(&mut data, affected_rows);
        dump::length_encoded_int(&mut data, last_insert_id);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, status);
            dump::uint16(&mut data, warn_cnt);
        }
        if enclen > 0 {
            // Although MySQL manual says the info message is string<EOF>,
            // it is actually string<lenenc>.
            dump::length_encoded_string(&mut data, msg.as_bytes());
        }

        self.write_packet(&mut data).await?;
        if flush {
            return self.flush(stmt_detail).await;
        }
        Ok(())
    }

    /// Writes a MySQL ERR packet, updates `last_code`, increments error statistics, and flushes.
    // go: clientConn.writeError L1
    pub async fn write_error(
        &mut self,
        e: &Error,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let m = if tidb_base::blocked::blocked_by(e).is_some() {
            mysql::new_errf(
                mysql::ErrNotSupportedYet,
                "%s",
                &[],
                vec![Arg::go_string(e.get_msg())],
            )
        } else if e.is_normalized() {
            terror::to_sql_error(e)
        } else {
            mysql::new_errf(
                mysql::ErrUnknown,
                "%s",
                &[],
                vec![Arg::go_string(e.error())],
            )
        };

        self.last_code = m.code;
        let code = m.code;
        let mut data = Vec::with_capacity(4 + 16 + m.message.len());
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::ErrHeader);
        data.push((m.code & 0xff) as u8);
        data.push((m.code >> 8) as u8);
        if self.capability & mysql::ClientProtocol41 > 0 {
            data.push(b'#');
            data.extend_from_slice(m.state.as_bytes());
        }
        data.extend_from_slice(&m.message);

        let write_res = self.write_packet(&mut data).await;
        let res = match write_res {
            Ok(()) => self.flush(stmt_detail).await,
            Err(err) => Err(err),
        };
        errno::increment_error(code, &self.user, &self.peer_host);
        res
    }

    /// Writes an EOF packet, or an OK-with-EOF-header packet when `ClientDeprecateEOF` is set.
    /// Does not flush the stream because more packets may follow.
    // go: clientConn.writeEOF L1
    pub async fn write_eof(
        &mut self,
        server_status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        if self.capability & mysql::ClientDeprecateEOF > 0 {
            return self
                .write_ok_with(mysql::EOFHeader, false, server_status, stmt_detail)
                .await;
        }

        let warn_cnt = self.ctx.as_ref().map_or(0, |c| c.warning_count());
        let mut data = Vec::with_capacity(4 + 9);
        data.extend_from_slice(&[0u8; 4]);
        data.push(mysql::EOFHeader);
        if self.capability & mysql::ClientProtocol41 > 0 {
            dump::uint16(&mut data, warn_cnt);
            dump::uint16(&mut data, server_status);
        }
        self.write_packet(&mut data).await
    }

    /// Installs a synchronous connection-liveness probe on the session's `SqlKiller` and returns
    /// an idempotent cleanup closure that removes the probe only if it is still the active one.
    // go: clientConn.setSQLKillerConnectionAlive L1
    pub fn set_sql_killer_connection_alive(&self) -> Box<dyn FnOnce() + Send> {
        let Some(ctx) = self.ctx.as_ref() else {
            return Box::new(|| {});
        };
        let killer = ctx.sql_killer();
        let probe = match self.buf_read_conn.as_ref() {
            Some(conn) => Arc::new(conn.is_alive_probe()),
            None => Arc::new(Box::new(|| true) as tidb_memory::sqlkiller::AliveFn),
        };
        killer.is_connection_alive.store(Some(Arc::clone(&probe)));
        Box::new(move || {
            let current = killer.is_connection_alive.load();
            if let Some(cur) = current.as_ref()
                && Arc::ptr_eq(cur, &probe)
            {
                killer.is_connection_alive.store(None);
            }
        })
    }

    /// Returns whether the underlying connection is still alive (treating unknown `-1` as alive).
    // go: clientConn.isConnectionAlive L1
    pub fn is_connection_alive(&self) -> bool {
        if let Some(conn) = self.buf_read_conn.as_ref() {
            return conn.is_alive() != 0;
        }
        true
    }

    /// Streams a result set directly into `PacketIO`, returning `(retryable, Result<(), Error>)`.
    ///
    /// Wraps execution in [`tidb_base::panic_guard::catch_unwind_future`] matching Go's
    /// `defer recover()`: catches only the 4 runtime kill/OOM codes (`1317`/`3024`/`8175`/`8176`),
    /// logs Go's exact `ERROR "write query result panic"`, and rethrows all other panics.
    // go: clientConn.writeResultSet L2 (cursor branch is a D03.1 Part 2d stub; catches 4 runtime codes via catch_unwind_future and logs Go panic line)
    pub async fn write_result_set(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        _fetch_size: usize,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        if mysql::has_cursor_exists_flag(server_status) {
            let err = tidb_base::blocked::blocked("D03.1", "cursor fetch (Part 2d)");
            return (false, Err(err));
        }

        self.init_result_encoder();

        let finish_tok = self
            .finish_cancel
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::new(ChildToken::new()));

        let _write_guard = self.ctx.as_ref().map(|ctx| {
            let killer = ctx.sql_killer();
            let finish_tok_for_killer = Arc::clone(&finish_tok);
            killer.set_finish_func(Box::new(move || finish_tok_for_killer.cancel()));
            killer.in_write_result_set.store(true, Ordering::SeqCst);
            let clear_alive = self.set_sql_killer_connection_alive();
            WriteResultGuard {
                killer,
                clear_alive: Some(clear_alive),
            }
        });

        let fut_res = tidb_base::panic_guard::catch_unwind_future(async {
            let (retryable, res) = self
                .write_chunks_with_cancel(
                    rs,
                    binary,
                    server_status,
                    stmt_detail.as_deref_mut(),
                    Some(&finish_tok),
                )
                .await;
            if let Err(err) = res {
                return (retryable, Err(err));
            }
            (false, self.flush(stmt_detail).await)
        })
        .await;

        let (err, bt) = match fut_res {
            Ok(res) => {
                if let Some(enc) = self.rs_encoder.as_mut() {
                    enc.clean();
                }
                return res;
            }
            Err((payload, bt)) => {
                if let Some(err) = payload.downcast_ref::<Error>()
                    && tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(err)
                {
                    (err.clone(), bt)
                } else {
                    if let Some(enc) = self.rs_encoder.as_mut() {
                        enc.clean();
                    }
                    drop(_write_guard);
                    std::panic::resume_unwind(payload);
                }
            }
        };

        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }
        let (conn_id, session_alias, last_sql) = self.write_result_panic_log_fields();
        let stack = bt.unwrap_or_else(|| {
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture())
        });
        tidb_base::log_error!(
            "write query result panic",
            "conn" => conn_id,
            "session_alias" => session_alias.as_str(),
            "lastSQL" => last_sql.as_str(),
            "stack" => stack.as_str(),
            "recover" => &err,
        );
        (false, Err(err))
    }

    /// Writes the column-count packet followed by one column-definition packet per column.
    // go: clientConn.writeColumnInfo L1
    pub async fn write_column_info(&mut self, columns: &[Info]) -> Result<(), Error> {
        let mut data = Vec::with_capacity(1024);
        data.extend_from_slice(&[0u8; 4]);
        dump::length_encoded_int(&mut data, columns.len() as u64);
        self.write_packet(&mut data).await?;
        for col in columns {
            data.truncate(4);
            col.dump(&mut data, self.rs_encoder.as_mut());
            self.write_packet(&mut data).await?;
        }
        Ok(())
    }

    /// Streams chunks from `rs` into `PacketIO`, returning `(first_next, Result<(), Error>)`.
    // go: clientConn.writeChunks L2 (checks kill/finish_cancel once per chunk boundary to avoid torn frames)
    pub async fn write_chunks(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        self.write_chunks_with_cancel(rs, binary, server_status, stmt_detail, None)
            .await
    }

    // glue: shared streaming body of write_result_set and write_chunks with chunk-boundary kill check
    async fn write_chunks_with_cancel(
        &mut self,
        rs: &mut dyn driver::ResultSet,
        binary: bool,
        server_status: u16,
        mut stmt_detail: Option<&mut StmtExecDetails>,
        finish_tok: Option<&ChildToken>,
    ) -> (bool, Result<(), Error>) {
        let mut data = Vec::with_capacity(1024);
        data.resize(4, 0);
        let mut req = match rs.new_chunk() {
            Ok(chunk) => chunk,
            Err(err) => return (false, Err(err)),
        };
        let mut got_column_info = false;
        let mut first_next = true;

        loop {
            if let Err(err) = self.check_kill_boundary(finish_tok) {
                return (first_next, Err(err));
            }

            {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    return (first_next, Err(errors::new("clientConn has no QueryCtx")));
                };
                if let Err(err) = rs.next(ctx, &mut req).await {
                    return (first_next, Err(err));
                }
            }

            if !got_column_info {
                // We need to call Next before we get columns.
                // Otherwise, we will get incorrect columns info.
                let start = stmt_detail.as_ref().map(|_| Instant::now());
                let cols_owned: Vec<Info> = {
                    let Some(ctx) = self.ctx.as_deref() else {
                        return (false, Err(errors::new("clientConn has no QueryCtx")));
                    };
                    match rs.columns(ctx) {
                        Ok(cols) => cols.to_vec(),
                        Err(err) => return (false, Err(err)),
                    }
                };
                if let Err(err) = self.write_column_info(&cols_owned).await {
                    return (false, Err(err));
                }
                if self.capability & mysql::ClientDeprecateEOF == 0 {
                    // Metadata only needs EOF marker for old clients without ClientDeprecateEOF.
                    if let Err(err) = self
                        .write_eof(server_status, stmt_detail.as_deref_mut())
                        .await
                    {
                        return (false, Err(err));
                    }
                }
                if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
                    detail.write_sql_resp_duration = detail
                        .write_sql_resp_duration
                        .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
                }
                got_column_info = true;
            }

            let row_count = req.num_rows();
            if row_count == 0 {
                break;
            }
            first_next = false;

            let start = stmt_detail.as_ref().map(|_| Instant::now());
            for i in 0..row_count {
                data.truncate(4);
                {
                    let Some(ctx) = self.ctx.as_deref() else {
                        return (false, Err(errors::new("clientConn has no QueryCtx")));
                    };
                    let columns = match rs.columns(ctx) {
                        Ok(cols) => cols,
                        Err(err) => return (false, Err(err)),
                    };
                    let row = req.get_row(i);
                    let enc = self.rs_encoder.as_mut();
                    let dump_res = if binary {
                        dump_binary_row(&mut data, columns, &row, enc)
                    } else {
                        dump_text_row(&mut data, columns, &row, enc)
                    };
                    if let Err(err) = dump_res {
                        return (false, Err(err));
                    }
                }
                if let Err(err) = self.write_packet(&mut data).await {
                    return (false, Err(err));
                }
            }
            if let (Some(detail), Some(s)) = (stmt_detail.as_deref_mut(), start) {
                detail.write_sql_resp_duration = detail
                    .write_sql_resp_duration
                    .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
            }
        }

        {
            let Some(ctx) = self.ctx.as_deref_mut() else {
                return (false, Err(errors::new("clientConn has no QueryCtx")));
            };
            if let Err(err) = rs.finish(ctx).await {
                return (false, Err(err));
            }
        }

        let start = stmt_detail.as_ref().map(|_| Instant::now());
        if let Err(err) = self
            .write_eof(server_status, stmt_detail.as_deref_mut())
            .await
        {
            return (false, Err(err));
        }
        if let (Some(detail), Some(s)) = (stmt_detail, start) {
            detail.write_sql_resp_duration = detail
                .write_sql_resp_duration
                .saturating_add(i64::try_from(s.elapsed().as_nanos()).unwrap_or(i64::MAX));
        }
        (false, Ok(()))
    }

    /// Binds (or replaces) the underlying [`BufferedReadConn`], creating `PacketIO` on first
    /// attach or preserving the packet sequence number when replacing it (e.g. TLS upgrade).
    // go: clientConn.setConn L1
    pub fn set_conn(&mut self, conn: Arc<BufferedReadConn>) {
        self.buf_read_conn = Some(Arc::clone(&conn));
        match self.pkt.as_mut() {
            None => {
                let mut pkt = PacketIO::new(conn);
                pkt.set_conn_shutdown(self.conn_shutdown.clone());
                self.pkt = Some(pkt);
            }
            Some(pkt) => {
                // Preserve current sequence number.
                pkt.set_buffered_read_conn(conn);
            }
        }
    }

    /// Upgrades the active connection in-place to TLS using `tls_cfg`, replaying any already
    /// buffered `ClientHello` bytes behind `SSLRequest` via [`RewindDuplex`], and recording
    /// the negotiated [`TlsConnectionState`].
    // go: clientConn.upgradeToTLS L1
    pub async fn upgrade_to_tls(&mut self, tls_cfg: Arc<TlsServerConfig>) -> Result<(), Error> {
        let pkt_conn = self.pkt.as_mut().and_then(|p| p.take_conn_for_upgrade());
        let conn = self
            .buf_read_conn
            .take()
            .or(pkt_conn)
            .ok_or_else(|| errors::new("clientConn has no BufferedReadConn for TLS upgrade"))?;

        let remote_addr = conn.remote_addr().to_owned();
        let local_addr = conn.local_addr().to_owned();
        let is_unix_socket = conn.is_unix_socket();
        let socket_cred_uid = conn.socket_cred_uid();

        let (buffered, reader, writer_opt) = conn
            .into_parts()
            .map_err(|_| errors::new("cannot upgrade to TLS while connection is shared"))?;
        let writer = writer_opt
            .ok_or_else(|| errors::new("BufferedReadConn missing write half for TLS upgrade"))?;

        let rewind = RewindDuplex::new(buffered, reader, writer);
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&tls_cfg.server_config));
        let tls_stream = acceptor
            .accept(rewind)
            .await
            .map_err(|e| errors::new(e.to_string()))?;

        let state = extract_tls_connection_state(tls_stream.get_ref().1, tls_cfg.has_client_ca);
        self.tls_state = Some(Arc::new(state));

        let (r, w) = tokio::io::split(tls_stream);
        let upgraded = BufferedReadConn::from_split_full(
            Box::new(r),
            Box::new(w),
            remote_addr,
            local_addr,
            is_unix_socket,
            socket_cred_uid,
        );
        self.set_conn(upgraded);
        Ok(())
    }

    /// Writes an `AuthMoreData` (`0x01`) packet (`conn.AuthConn` interface).
    // go: clientConn.WriteAuthMoreData L1
    pub async fn write_auth_more_data(&mut self, payload: &[u8]) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(5 + payload.len());
        buf.extend_from_slice(&[0u8; 4]);
        buf.push(0x01);
        buf.extend_from_slice(payload);
        self.write_packet(&mut buf).await
    }

    /// Reads one packet during authentication (`conn.AuthConn` interface).
    // go: clientConn.ReadPacket L1
    pub async fn read_packet_auth(&mut self) -> Result<Vec<u8>, Error> {
        self.read_packet().await
    }

    /// Flushes outgoing authentication packets (`conn.AuthConn` interface).
    // go: clientConn.Flush L1
    pub async fn flush_auth(&mut self) -> Result<(), Error> {
        self.flush(None).await
    }

    // glue: resolve OS username from Unix SO_PEERCRED uid (with optional test override)
    fn resolve_unix_socket_username(&self) -> Result<String, Error> {
        #[cfg(test)]
        if let Some(mock) = self.mock_os_user.as_ref() {
            return Ok(mock.clone());
        }
        let uid = self
            .socket_cred_uid
            .ok_or_else(|| errors::new("Unix socket peer credentials unavailable"))?;
        let user = nix::unistd::User::from_uid(nix::unistd::Uid::from_raw(uid))
            .map_err(|e| errors::new(format!("user: lookup userid {uid}: {e}")))?
            .ok_or_else(|| errors::new(format!("user: unknown userid {uid}")))?;
        Ok(user.name)
    }

    // glue: chunk-boundary kill / finish_cancel check
    fn check_kill_boundary(&self, finish_tok: Option<&ChildToken>) -> Result<(), Error> {
        let cancelled = finish_tok.is_some_and(|tok| tok.is_cancelled())
            || self
                .finish_cancel
                .as_ref()
                .is_some_and(|tok| tok.is_cancelled());
        if let Some(ctx) = self.ctx.as_ref() {
            let killer = ctx.sql_killer();
            killer.handle_signal()?;
            if cancelled {
                return Err(SqlKiller::signal_to_error(
                    QueryInterrupted,
                    ctx.connection_id(),
                ));
            }
        } else if cancelled {
            return Err(SqlKiller::signal_to_error(
                QueryInterrupted,
                self.connection_id,
            ));
        }
        Ok(())
    }

    // glue: gather conn_id, session_alias, and formatted lastSQL for writeResultSet panic log
    fn write_result_panic_log_fields(&self) -> (u64, String, String) {
        let conn_id = self
            .ctx
            .as_ref()
            .map_or(self.connection_id, |c| c.connection_id());
        let session_alias = self
            .ctx
            .as_ref()
            .map(|c| c.session_alias())
            .unwrap_or_default();
        let last_sql = GetLastStmtInConn::new(self).format();
        (conn_id, session_alias, last_sql)
    }

    /// Returns the connection ID.
    // glue: accessor
    pub fn connection_id(&self) -> u64 {
        self.connection_id
    }

    /// Returns the client capability bitmask.
    // glue: accessor
    pub fn capability(&self) -> u32 {
        self.capability
    }

    /// Sets the client capability bitmask.
    // glue: setter
    pub fn set_capability(&mut self, capability: u32) {
        self.capability = capability;
    }

    /// Sets the authenticated user name for metrics/logging.
    // glue: setter
    pub fn set_user(&mut self, user: impl Into<String>) {
        self.user = user.into();
    }

    /// Sets the peer host string for metrics/logging.
    // glue: setter
    pub fn set_peer_host(&mut self, host: impl Into<String>) {
        self.peer_host = host.into();
    }

    /// Sets the connection collation byte.
    // glue: setter
    pub fn set_collation_id(&mut self, collation: u8) {
        self.collation = collation;
    }

    /// Records the raw command packet currently being dispatched (for `GetLastStmtInConn`).
    // glue: setter
    pub fn set_last_packet(&mut self, packet: Vec<u8>) {
        self.last_packet = packet;
    }

    /// Returns the last MySQL error code written by `write_error`.
    // glue: accessor
    pub fn last_code(&self) -> u16 {
        self.last_code
    }

    /// Returns the default database name recorded for the connection.
    // glue: accessor
    pub fn dbname(&self) -> &str {
        &self.dbname
    }

    /// Sets the default database name recorded for the connection.
    // glue: setter
    pub fn set_dbname(&mut self, dbname: impl Into<String>) {
        self.dbname = dbname.into();
    }

    /// Returns the default authentication plugin name.
    // glue: accessor
    pub fn auth_plugin(&self) -> &str {
        &self.auth_plugin
    }

    /// Returns the timestamp when the connection was last active.
    // glue: accessor
    pub fn last_active(&self) -> Instant {
        self.last_active
    }

    /// Returns a mutable reference to `PacketIO`, if attached.
    // glue: PacketIO accessor
    pub fn pkt_mut(&mut self) -> Option<&mut PacketIO> {
        self.pkt.as_mut()
    }

    /// Returns a reference to `PacketIO`, if attached.
    // glue: PacketIO accessor
    pub fn pkt(&self) -> Option<&PacketIO> {
        self.pkt.as_ref()
    }

    /// Attaches a per-statement `finish_cancel` token checked at packet boundaries.
    // glue: binds ConnControl::finish_cancel
    pub fn set_finish_cancel(&mut self, token: Option<Arc<ChildToken>>) {
        self.finish_cancel = token;
    }

    /// Attaches a per-connection `conn_shutdown` token forwarded to `PacketIO`.
    // glue: binds ConnControl::conn_shutdown
    pub fn set_conn_shutdown(&mut self, token: Option<ChildToken>) {
        self.conn_shutdown = token.clone();
        if let Some(pkt) = self.pkt.as_mut() {
            pkt.set_conn_shutdown(token);
        }
    }

    /// Returns the current `InputDecoder`, if initialized.
    // glue: InputDecoder accessor
    pub fn input_decoder(&self) -> Option<&InputDecoder> {
        self.input_decoder.as_ref()
    }

    /// Returns a mutable reference to the current `ResultEncoder`, if initialized.
    // glue: ResultEncoder accessor
    pub fn rs_encoder_mut(&mut self) -> Option<&mut ResultEncoder> {
        self.rs_encoder.as_mut()
    }

    /// Returns the remote peer address string (empty if unavailable).
    // glue: remote address accessor
    pub fn remote_addr(&self) -> &str {
        self.buf_read_conn
            .as_ref()
            .map(|c| c.remote_addr())
            .unwrap_or("")
    }

    /// Returns the negotiated TLS connection state, if upgraded to TLS.
    // glue: TLS state accessor
    pub fn tls_state(&self) -> Option<&Arc<TlsConnectionState>> {
        self.tls_state.as_ref()
    }

    /// Returns the parsed `CLIENT_CONNECT_ATTRS` map from the handshake.
    // glue: connect attrs accessor
    pub fn attrs(&self) -> &HashMap<String, String> {
        &self.attrs
    }

    /// Returns the 20-byte handshake salt sent in the initial greeting.
    // glue: salt accessor
    pub fn salt(&self) -> &[u8; 20] {
        &self.salt
    }

    /// Overrides the handshake salt (deterministic tests).
    // glue: salt setter for tests
    pub fn set_salt(&mut self, salt: [u8; 20]) {
        self.salt = salt;
    }

    /// Overrides the OS username resolved for Unix `auth_socket` (Go `mockOSUserForAuthSocketTest`).
    // glue: auth_socket OS username override for tests
    #[cfg(test)]
    pub fn set_mock_os_user(&mut self, user: Option<String>) {
        self.mock_os_user = user;
    }
}

impl fmt::Display for ClientConn {
    // glue: Display delegating to ClientConn::conn_string
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.conn_string())
    }
}

/// Formatter wrapper mirroring Go `getLastStmtInConn` for structured panic/error logs.
pub struct GetLastStmtInConn<'a> {
    cc: &'a ClientConn,
}

impl<'a> GetLastStmtInConn<'a> {
    /// Wraps a [`ClientConn`] for last-statement formatting.
    // glue: constructor
    pub fn new(cc: &'a ClientConn) -> Self {
        Self { cc }
    }

    /// Formats the connection's last command packet for redacted logging.
    // go: getLastStmtInConn.String L2 (preparedStmt2String expands in Part 2d with TiDBStatement)
    pub fn format(&self) -> String {
        if self.cc.last_packet.is_empty() {
            return String::new();
        }
        let cmd = self.cc.last_packet[0];
        let data = &self.cc.last_packet[1..];
        match cmd {
            mysql::ComInitDB => format!("Use {}", String::from_utf8_lossy(data)),
            mysql::ComFieldList => format!("ListFields {}", String::from_utf8_lossy(data)),
            mysql::ComQuery | mysql::ComStmtPrepare => {
                let raw = String::from_utf8_lossy(data);
                let redact = self
                    .cc
                    .ctx
                    .as_ref()
                    .map(|c| c.enable_redact_log())
                    .unwrap_or_default();
                let normalized = tidb_parser::normalize(&raw, &redact);
                tidb_executor::adapter::format_sql(&normalized)
            }
            mysql::ComStmtExecute | mysql::ComStmtFetch if data.len() >= 4 => {
                let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let cmd_str = mysql::Command2Str.get(&cmd).copied().unwrap_or("Stmt");
                format!("{cmd_str} {stmt_id}")
            }
            mysql::ComStmtClose | mysql::ComStmtReset if data.len() >= 4 => {
                let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
                let cmd_str = mysql::Command2Str.get(&cmd).copied().unwrap_or("");
                format!("{cmd_str} {stmt_id}")
            }
            _ => {
                if let Some(&cmd_str) = mysql::Command2Str.get(&cmd) {
                    cmd_str.to_owned()
                } else {
                    String::from_utf8_lossy(data).into_owned()
                }
            }
        }
    }
}

impl fmt::Display for GetLastStmtInConn<'_> {
    // glue: Display delegating to GetLastStmtInConn::format
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format())
    }
}

// ---------------------------------------------------------------------------
// Legacy PoC compatibility helpers (--protocol-engine=poc, retired in Part 2g)
// ---------------------------------------------------------------------------

/// The payloads of a result set's packets, in order: one per column definition, then one
/// per row. Retained as coexistence glue for `--protocol-engine=poc` until Part 2g retires
/// `tidb-mysql-protocol`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResultPackets {
    pub columns: Vec<Vec<u8>>,
    pub rows: Vec<Vec<u8>>,
    /// The column definitions as sent (for the router's metadata checks).
    pub infos: Vec<Info>,
}

/// Coexistence helper building an [`InputDecoder`] directly from a [`Session`] for
/// `--protocol-engine=poc` (`crates/poc/session/src/router/newstack.rs`).
// glue: PoC coexistence bridge for init_input_encoder without ClientConn
pub fn init_input_encoder_for_session(se: &mut Session) -> InputDecoder {
    let chs = match se
        .vars_mut()
        .get_session_or_global_system_var("character_set_client")
    {
        Ok(chs) => chs,
        Err(err) => {
            tidb_base::log_warn!(
                "get character_set_client system variable failed",
                "error" => &err,
            );
            String::new()
        }
    };
    InputDecoder::new(&chs)
}

/// Coexistence helper encoding a [`TiDBResultSet`] into [`ResultPackets`] for
/// `--protocol-engine=poc` (`Response::Encoded`). Production `--protocol-engine=server`
/// uses streaming [`ClientConn::write_result_set`] directly.
// glue: PoC coexistence bridge encoding ResultSet into buffered ResultPackets
pub async fn write_result_set_buffered(
    se: &mut Session,
    rs: &mut TiDBResultSet,
    binary: bool,
    rs_encoder: &mut Option<ResultEncoder>,
    out: &mut ResultPackets,
) -> Result<bool, Error> {
    let chs = match se
        .vars_mut()
        .get_session_or_global_system_var("character_set_results")
    {
        Ok(chs) => chs,
        Err(err) => {
            tidb_base::log_warn!(
                "get character_set_results system variable failed",
                "error" => &err,
            );
            String::new()
        }
    };
    let enc = rs_encoder.insert(ResultEncoder::new(&chs));
    let mut req = rs.new_chunk()?;
    let mut got_column_info = false;
    let mut first_next = true;

    let res: Result<bool, Error> = async {
        loop {
            rs.next(se, &mut req).await?;
            if !got_column_info {
                let cols = rs.columns(se)?;
                for v in cols {
                    let mut data = Vec::with_capacity(128);
                    v.dump(&mut data, Some(enc));
                    out.columns.push(data);
                }
                got_column_info = true;
            }
            let row_count = req.num_rows();
            if row_count == 0 {
                break;
            }
            first_next = false;
            let columns = rs.columns(se)?;
            for i in 0..row_count {
                let mut data = Vec::with_capacity(64);
                if binary {
                    dump_binary_row(&mut data, columns, &req.get_row(i), Some(enc))?;
                } else {
                    dump_text_row(&mut data, columns, &req.get_row(i), Some(enc))?;
                }
                out.rows.push(data);
            }
        }
        out.infos = rs.take_columns();
        rs.finish(se).await?;
        Ok(first_next)
    }
    .await;

    enc.clean();
    res
}
