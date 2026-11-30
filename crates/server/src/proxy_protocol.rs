//! Pure-Rust HAProxy PROXY protocol v1 and v2 support for `tidb-server` (matching Go TiDB's
//! `github.com/blacktear23/go-proxyprotocol` `NewLazyListener` integration in `pkg/server/server.go`).
//!
//! Supports:
//! - CIDR / single-IP / comma-separated / `*` allowlist (`proxy-protocol.networks`)
//! - Non-allowlisted sources served as plain connections (never dropped regardless of `fallbackable`)
//! - Lazy header parsing on first read (so MySQL's server-first initial handshake never deadlocks
//!   direct clients under `fallbackable = true`, and `header-timeout` is not enforced in lazy mode)
//! - `proxy-protocol.fallbackable` (fallback to direct connection on non-PROXY payload from allowlisted sources)
//! - PROXY protocol v1 (`TCP4`, `TCP6`, `UNKNOWN`) and v2 (`PROXY`, `LOCAL`, `UNSPEC`, IPv4, IPv6, UNIX, TLVs).

use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use parking_lot::RwLock;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

use crate::buffered_read_conn::DynRead;

/// HAProxy PROXY protocol v1 ASCII prefix.
pub const V1_PREFIX: &[u8; 6] = b"PROXY ";
/// Maximum valid PROXY protocol v1 header length (including `\r\n`).
pub const V1_MAX_LEN: usize = 107;
/// HAProxy PROXY protocol v2 12-byte binary signature.
pub const V2_SIGNATURE: &[u8; 12] = b"\x0d\x0a\x0d\x0a\x00\x0d\x0a\x51\x55\x49\x54\x0a";
/// Minimum PROXY protocol v2 header length (12B signature + 1B ver/cmd + 1B fam/proto + 2B len).
pub const V2_MIN_HEADER_LEN: usize = 16;
/// Default PROXY protocol header read timeout when configured as `0` (5 seconds).
pub const DEFAULT_HEADER_TIMEOUT: Duration = Duration::from_secs(5);

/// Errors emitted during PROXY protocol network validation or header parsing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProxyProtocolError {
    InvalidNetworks(String),
    HeaderTimeout,
    InvalidHeader(String),
}

impl fmt::Display for ProxyProtocolError {
    // glue: Display for ProxyProtocolError
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNetworks(msg) => write!(f, "invalid proxy protocol networks: {msg}"),
            Self::HeaderTimeout => f.write_str("proxy protocol header read timeout"),
            Self::InvalidHeader(msg) => write!(f, "invalid proxy protocol header: {msg}"),
        }
    }
}

impl std::error::Error for ProxyProtocolError {}

/// Returns `true` if `err` wraps a [`ProxyProtocolError`], matching Go
/// `proxyprotocol.IsProxyProtocolError(err)`.
// glue: Go proxyprotocol.IsProxyProtocolError
pub fn is_proxy_protocol_io_error(err: &io::Error) -> bool {
    err.get_ref()
        .is_some_and(|inner| inner.is::<ProxyProtocolError>())
}

/// Shared mutable `(remote_addr, local_addr)` slot updated lazily when a PROXY header is parsed.
#[derive(Debug, Default)]
pub struct ProxyAddrSlot {
    addrs: RwLock<(String, String)>,
}

impl ProxyAddrSlot {
    /// Creates a slot initialized with the transport's `(remote_addr, local_addr)`.
    // glue: constructor for ProxyAddrSlot
    pub fn new(remote_addr: impl Into<String>, local_addr: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            addrs: RwLock::new((remote_addr.into(), local_addr.into())),
        })
    }

    /// Returns the current remote peer address string.
    // glue: remote address getter
    pub fn remote_addr(&self) -> String {
        self.addrs.read().0.clone()
    }

    /// Returns the current local server address string.
    // glue: local address getter
    pub fn local_addr(&self) -> String {
        self.addrs.read().1.clone()
    }

    /// Replaces the stored `remote_addr` if non-`None`, keeping `local_addr` at the socket's
    /// real local address (matching Go `go-proxyprotocol`, which only overrides `RemoteAddr()`).
    // glue: lazy PROXY protocol remote address updater
    pub fn update_remote(&self, remote_addr: Option<String>) {
        if let Some(r) = remote_addr {
            self.addrs.write().0 = r;
        }
    }
}

/// Canonicalizes IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to `IpAddr::V4`.
// glue: canonicalize IPv4-mapped IPv6 peer address for CIDR matching
fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

/// Formats an IPv6 address and port matching Go `net.TCPAddr.String()` (unmapping `::ffff:a.b.c.d`
/// to IPv4 dotted-quad `a.b.c.d:port`).
// glue: Go net.TCPAddr.String parity for IPv4-mapped IPv6 addresses
fn format_ipv6_host_port(ip: Ipv6Addr, port: u16) -> String {
    if let Some(v4) = ip.to_ipv4_mapped() {
        format!("{v4}:{port}")
    } else {
        format!("[{ip}]:{port}")
    }
}

/// Parsed IP/CIDR entry in `proxy-protocol.networks`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CidrEntry {
    V4 { network: u32, mask: u32 },
    V6 { network: u128, mask: u128 },
}

impl CidrEntry {
    // glue: checks whether canonicalized ip falls within this CIDR prefix without cross-family matching
    fn contains(&self, ip: IpAddr) -> bool {
        match (*self, canonicalize_ip(ip)) {
            (Self::V4 { network, mask }, IpAddr::V4(v4)) => (u32::from(v4) & mask) == network,
            (Self::V6 { network, mask }, IpAddr::V6(v6)) => (u128::from(v6) & mask) == network,
            _ => false,
        }
    }
}

/// Parsed `proxy-protocol.networks` authorization policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AllowedNetworks {
    allow_all: bool,
    entries: Vec<CidrEntry>,
}

impl AllowedNetworks {
    /// Parses a `proxy-protocol.networks` specification (`"*"` or comma-separated IPs/CIDRs).
    // glue: Go proxyprotocol.NewLazyListener allowlist parser
    pub fn parse(networks: &str) -> Result<Self, ProxyProtocolError> {
        if networks == "*" {
            return Ok(Self {
                allow_all: true,
                entries: Vec::new(),
            });
        }
        if networks.trim().is_empty() {
            return Err(ProxyProtocolError::InvalidNetworks(
                "empty networks list".to_owned(),
            ));
        }
        let mut entries = Vec::new();
        for raw_item in networks.split(',') {
            let item = raw_item.trim();
            if item.is_empty() {
                return Err(ProxyProtocolError::InvalidNetworks(
                    "empty network entry".to_owned(),
                ));
            }
            if item == "*" {
                return Err(ProxyProtocolError::InvalidNetworks(
                    "wildcard '*' must be the entire networks value".to_owned(),
                ));
            }
            if let Some((ip_str, prefix_str)) = item.split_once('/') {
                let ip: IpAddr = ip_str.parse().map_err(|_| {
                    ProxyProtocolError::InvalidNetworks(format!("invalid CIDR IP: {item}"))
                })?;
                let prefix: u8 = prefix_str.parse().map_err(|_| {
                    ProxyProtocolError::InvalidNetworks(format!("invalid CIDR prefix: {item}"))
                })?;
                match ip {
                    IpAddr::V4(v4) => {
                        if prefix > 32 {
                            return Err(ProxyProtocolError::InvalidNetworks(format!(
                                "IPv4 prefix out of range: {item}"
                            )));
                        }
                        let mask = if prefix == 0 {
                            0
                        } else {
                            u32::MAX << (32 - prefix)
                        };
                        entries.push(CidrEntry::V4 {
                            network: u32::from(v4) & mask,
                            mask,
                        });
                    }
                    IpAddr::V6(v6) => {
                        if prefix > 128 {
                            return Err(ProxyProtocolError::InvalidNetworks(format!(
                                "IPv6 prefix out of range: {item}"
                            )));
                        }
                        let mask = if prefix == 0 {
                            0
                        } else {
                            u128::MAX << (128 - prefix)
                        };
                        entries.push(CidrEntry::V6 {
                            network: u128::from(v6) & mask,
                            mask,
                        });
                    }
                }
            } else {
                let ip: IpAddr = item.parse().map_err(|_| {
                    ProxyProtocolError::InvalidNetworks(format!("invalid IP address: {item}"))
                })?;
                match ip {
                    IpAddr::V4(v4) => entries.push(CidrEntry::V4 {
                        network: u32::from(v4),
                        mask: u32::MAX,
                    }),
                    // Intentional divergence from Go go-proxyprotocol (go-exception: bare IPv6
                    // address without /prefix uses /128 host mask instead of Go's `saip + "/32"`
                    // quirk in proxy_protocol.go:101, which rejects bare IPv6 literals).
                    IpAddr::V6(v6) => entries.push(CidrEntry::V6 {
                        network: u128::from(v6),
                        mask: u128::MAX,
                    }),
                }
            }
        }
        Ok(Self {
            allow_all: false,
            entries,
        })
    }

    /// Returns `true` if `ip` is authorized to send PROXY protocol headers.
    // glue: allowlist membership check
    pub fn is_allowed(&self, ip: IpAddr) -> bool {
        self.allow_all || self.entries.iter().any(|e| e.contains(ip))
    }

    /// Returns `true` if `"*"` wildcard was configured.
    // glue: wildcard check for Unix socket proxy protocol
    pub fn is_allow_all(&self) -> bool {
        self.allow_all
    }
}

/// Validated PROXY protocol configuration attached to a server listener.
#[derive(Clone, Debug)]
pub struct ProxyProtocolPolicy {
    pub allowed: AllowedNetworks,
    pub header_timeout: Duration,
    pub fallbackable: bool,
}

impl ProxyProtocolPolicy {
    /// Builds a validated [`ProxyProtocolPolicy`] from `networks`, `header_timeout` (seconds;
    /// `0` defaults to 5s), and `fallbackable`.
    // glue: constructor from config.ProxyProtocol
    pub fn new(
        networks: &str,
        header_timeout_secs: usize,
        fallbackable: bool,
    ) -> Result<Self, ProxyProtocolError> {
        let allowed = AllowedNetworks::parse(networks)?;
        let header_timeout = if header_timeout_secs == 0 {
            DEFAULT_HEADER_TIMEOUT
        } else {
            Duration::from_secs(header_timeout_secs as u64)
        };
        Ok(Self {
            allowed,
            header_timeout,
            fallbackable,
        })
    }

    /// Overrides the header timeout (used by tests to verify timeout handling quickly).
    // glue: custom Duration header timeout builder
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.header_timeout = timeout;
        self
    }

    /// Returns `true` if `peer_ip` is in `proxy-protocol.networks` and should parse PROXY protocol
    /// headers, or `false` if the peer should be served as a plain connection without PROXY
    /// header parsing (matching Go `go-proxyprotocol` `acceptLoop` + `checkAllowed`).
    // glue: per-accept source network authorization check
    pub fn check_peer(&self, peer_ip: IpAddr) -> bool {
        self.allowed.is_allowed(peer_ip)
    }
}

/// Result of parsing a PROXY protocol v1 or v2 header from a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeaderOutcome {
    /// Valid PROXY v1 or v2 header parsed. `None` addresses mean `UNKNOWN`/`LOCAL`/`UNSPEC`
    /// (keep original transport addresses).
    Parsed {
        src_addr: Option<String>,
        dst_addr: Option<String>,
        leftover: Vec<u8>,
    },
    /// Stream did not start with a PROXY signature and `fallbackable == true`: replay `bytes`
    /// unchanged and keep original transport addresses.
    Fallback(Vec<u8>),
}

/// Parses a HAProxy PROXY protocol v1 ASCII header line (starting with `"PROXY "` and ending with
/// `\r\n`, already stripped of `\r\n`).
// glue: HAProxy PROXY protocol v1 parser
pub fn parse_v1_line(line: &[u8]) -> Result<(Option<String>, Option<String>), ProxyProtocolError> {
    let text = std::str::from_utf8(line)
        .map_err(|_| ProxyProtocolError::InvalidHeader("non-UTF8 v1 header".to_owned()))?;
    let rest = text
        .strip_prefix("PROXY ")
        .ok_or_else(|| ProxyProtocolError::InvalidHeader("missing PROXY v1 prefix".to_owned()))?;
    if rest == "UNKNOWN" {
        return Ok((None, None));
    }
    let parts: Vec<&str> = rest.split(' ').collect();
    if parts.len() != 5 {
        return Err(ProxyProtocolError::InvalidHeader(format!(
            "expected 5 fields in v1 header, got {}",
            parts.len()
        )));
    }
    let (proto, src_ip_str, dst_ip_str, src_port_str, dst_port_str) =
        (parts[0], parts[1], parts[2], parts[3], parts[4]);
    let src_port: u16 = src_port_str.parse().map_err(|_| {
        ProxyProtocolError::InvalidHeader(format!("invalid v1 src port: {src_port_str}"))
    })?;
    let dst_port: u16 = dst_port_str.parse().map_err(|_| {
        ProxyProtocolError::InvalidHeader(format!("invalid v1 dst port: {dst_port_str}"))
    })?;

    match proto {
        "TCP4" => {
            let src_ip: Ipv4Addr = src_ip_str.parse().map_err(|_| {
                ProxyProtocolError::InvalidHeader(format!("invalid v1 TCP4 src IP: {src_ip_str}"))
            })?;
            let dst_ip: Ipv4Addr = dst_ip_str.parse().map_err(|_| {
                ProxyProtocolError::InvalidHeader(format!("invalid v1 TCP4 dst IP: {dst_ip_str}"))
            })?;
            Ok((
                Some(format!("{src_ip}:{src_port}")),
                Some(format!("{dst_ip}:{dst_port}")),
            ))
        }
        "TCP6" => {
            let src_ip: Ipv6Addr = src_ip_str.parse().map_err(|_| {
                ProxyProtocolError::InvalidHeader(format!("invalid v1 TCP6 src IP: {src_ip_str}"))
            })?;
            let dst_ip: Ipv6Addr = dst_ip_str.parse().map_err(|_| {
                ProxyProtocolError::InvalidHeader(format!("invalid v1 TCP6 dst IP: {dst_ip_str}"))
            })?;
            Ok((
                Some(format_ipv6_host_port(src_ip, src_port)),
                Some(format_ipv6_host_port(dst_ip, dst_port)),
            ))
        }
        "UNKNOWN" => {
            let _: IpAddr = src_ip_str.parse().map_err(|_| {
                ProxyProtocolError::InvalidHeader(format!(
                    "invalid v1 UNKNOWN src IP: {src_ip_str}"
                ))
            })?;
            let _: IpAddr = dst_ip_str.parse().map_err(|_| {
                ProxyProtocolError::InvalidHeader(format!(
                    "invalid v1 UNKNOWN dst IP: {dst_ip_str}"
                ))
            })?;
            Ok((None, None))
        }
        other => Err(ProxyProtocolError::InvalidHeader(format!(
            "unsupported v1 protocol: {other}"
        ))),
    }
}

/// Parses a HAProxy PROXY protocol v2 binary header (exact 16 + `addr_len` bytes).
// glue: HAProxy PROXY protocol v2 parser
pub fn parse_v2_header(
    header: &[u8],
) -> Result<(Option<String>, Option<String>), ProxyProtocolError> {
    if header.len() < V2_MIN_HEADER_LEN || &header[..12] != V2_SIGNATURE {
        return Err(ProxyProtocolError::InvalidHeader(
            "invalid v2 signature".to_owned(),
        ));
    }
    let ver_cmd = header[12];
    let version = ver_cmd >> 4;
    let command = ver_cmd & 0x0f;
    if version != 2 {
        return Err(ProxyProtocolError::InvalidHeader(format!(
            "unsupported v2 version: {version}"
        )));
    }
    if command > 1 {
        return Err(ProxyProtocolError::InvalidHeader(format!(
            "unsupported v2 command: {command}"
        )));
    }
    let fam_proto = header[13];
    let family = fam_proto >> 4;
    let transport = fam_proto & 0x0f;
    if family > 3 || transport > 2 {
        return Err(ProxyProtocolError::InvalidHeader(format!(
            "invalid v2 family/transport: 0x{fam_proto:02x}"
        )));
    }
    let addr_len = u16::from_be_bytes([header[14], header[15]]) as usize;
    if header.len() < V2_MIN_HEADER_LEN + addr_len {
        return Err(ProxyProtocolError::InvalidHeader(
            "truncated v2 address payload".to_owned(),
        ));
    }
    let payload = &header[V2_MIN_HEADER_LEN..V2_MIN_HEADER_LEN + addr_len];
    // Command LOCAL (0) or UNSPEC family/transport (0): keep original connection addresses.
    if command == 0 || family == 0 || transport == 0 {
        return Ok((None, None));
    }
    match fam_proto {
        // AF_INET + STREAM (TCPv4): 4B src IP + 4B dst IP + 2B src port + 2B dst port (+ optional TLVs)
        0x11 => {
            if payload.len() < 12 {
                return Err(ProxyProtocolError::InvalidHeader(
                    "v2 IPv4 payload shorter than 12 bytes".to_owned(),
                ));
            }
            let src_ip = Ipv4Addr::new(payload[0], payload[1], payload[2], payload[3]);
            let dst_ip = Ipv4Addr::new(payload[4], payload[5], payload[6], payload[7]);
            let src_port = u16::from_be_bytes([payload[8], payload[9]]);
            let dst_port = u16::from_be_bytes([payload[10], payload[11]]);
            Ok((
                Some(format!("{src_ip}:{src_port}")),
                Some(format!("{dst_ip}:{dst_port}")),
            ))
        }
        // AF_INET6 + STREAM (TCPv6): 16B src IP + 16B dst IP + 2B src port + 2B dst port (+ optional TLVs)
        0x21 => {
            if payload.len() < 36 {
                return Err(ProxyProtocolError::InvalidHeader(
                    "v2 IPv6 payload shorter than 36 bytes".to_owned(),
                ));
            }
            let mut src_bytes = [0u8; 16];
            let mut dst_bytes = [0u8; 16];
            src_bytes.copy_from_slice(&payload[0..16]);
            dst_bytes.copy_from_slice(&payload[16..32]);
            let src_ip = Ipv6Addr::from(src_bytes);
            let dst_ip = Ipv6Addr::from(dst_bytes);
            let src_port = u16::from_be_bytes([payload[32], payload[33]]);
            let dst_port = u16::from_be_bytes([payload[34], payload[35]]);
            Ok((
                Some(format_ipv6_host_port(src_ip, src_port)),
                Some(format_ipv6_host_port(dst_ip, dst_port)),
            ))
        }
        // AF_INET + DGRAM (0x12) and AF_INET6 + DGRAM (0x22): keep original connection addresses
        // (matching Go go-proxyprotocol extraceClientIPV2 default branch).
        0x12 | 0x22 => Ok((None, None)),
        // AF_UNIX (0x31 / 0x32): 108B src + 108B dst (keep peer addresses)
        0x31 | 0x32 => {
            if payload.len() < 216 {
                return Err(ProxyProtocolError::InvalidHeader(
                    "v2 UNIX payload shorter than 216 bytes".to_owned(),
                ));
            }
            Ok((None, None))
        }
        _ => unreachable!(),
    }
}

/// Reads and parses a PROXY protocol v1/v2 header from `reader` within `timeout`.
// glue: async PROXY header reader with timeout and fallback support
pub async fn read_proxy_header<R: AsyncRead + Unpin>(
    reader: &mut R,
    timeout: Duration,
    fallbackable: bool,
) -> io::Result<HeaderOutcome> {
    match tokio::time::timeout(timeout, read_proxy_header_inner(reader, fallbackable)).await {
        Ok(res) => res,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            ProxyProtocolError::HeaderTimeout,
        )),
    }
}

// glue: inner PROXY v1/v2 incremental header reader
// Intentional divergence from Go go-proxyprotocol (go-exception: loops incrementally to reassemble
// split PROXY headers across multiple TCP reads instead of Go's single 108-byte Read in
// proxy_protocol.go:399, making fragmented/pipelined PROXY headers strictly more reliable).
async fn read_proxy_header_inner<R: AsyncRead + Unpin>(
    reader: &mut R,
    fallbackable: bool,
) -> io::Result<HeaderOutcome> {
    let mut buf = Vec::with_capacity(128);
    let mut tmp = [0u8; 128];

    loop {
        let could_be_v1 = (buf.len() < V1_PREFIX.len() && V1_PREFIX.starts_with(&buf))
            || buf.starts_with(V1_PREFIX);
        let could_be_v2 = (buf.len() < V2_SIGNATURE.len() && V2_SIGNATURE.starts_with(&buf))
            || buf.starts_with(V2_SIGNATURE);

        if !buf.is_empty() && !could_be_v1 && !could_be_v2 {
            if fallbackable {
                return Ok(HeaderOutcome::Fallback(buf));
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                ProxyProtocolError::InvalidHeader("unknown PROXY protocol signature".to_owned()),
            ));
        }

        if buf.starts_with(V1_PREFIX) {
            let search_end = buf.len().min(V1_MAX_LEN);
            if let Some(pos) = buf[..search_end].windows(2).position(|w| w == b"\r\n") {
                let (src_addr, dst_addr) = parse_v1_line(&buf[..pos])
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let leftover = buf[pos + 2..].to_vec();
                return Ok(HeaderOutcome::Parsed {
                    src_addr,
                    dst_addr,
                    leftover,
                });
            }
            if buf.len() >= V1_MAX_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    ProxyProtocolError::InvalidHeader(
                        "v1 header exceeds 107 bytes without CRLF".to_owned(),
                    ),
                ));
            }
        } else if buf.starts_with(V2_SIGNATURE) && buf.len() >= V2_MIN_HEADER_LEN {
            let addr_len = u16::from_be_bytes([buf[14], buf[15]]) as usize;
            let total_len = V2_MIN_HEADER_LEN + addr_len;
            if buf.len() >= total_len {
                let (src_addr, dst_addr) = parse_v2_header(&buf[..total_len])
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let leftover = buf[total_len..].to_vec();
                return Ok(HeaderOutcome::Parsed {
                    src_addr,
                    dst_addr,
                    leftover,
                });
            }
            // Read the exact remaining bytes of the v2 header payload so we don't over-read.
            let remaining = total_len - buf.len();
            let old_len = buf.len();
            buf.resize(old_len + remaining, 0);
            reader.read_exact(&mut buf[old_len..]).await?;
            let (src_addr, dst_addr) = parse_v2_header(&buf[..total_len])
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            return Ok(HeaderOutcome::Parsed {
                src_addr,
                dst_addr,
                leftover: Vec::new(),
            });
        }

        // Read incrementally until signature/header is complete.
        let read_cap = if buf.starts_with(V1_PREFIX) {
            (V1_MAX_LEN - buf.len()).min(tmp.len())
        } else if buf.starts_with(V2_SIGNATURE) {
            V2_MIN_HEADER_LEN - buf.len()
        } else {
            tmp.len()
        };
        let n = reader.read(&mut tmp[..read_cap]).await?;
        if n == 0 {
            if buf.is_empty() {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
            }
            if fallbackable && !buf.starts_with(V1_PREFIX) && !buf.starts_with(V2_SIGNATURE) {
                return Ok(HeaderOutcome::Fallback(buf));
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                ProxyProtocolError::InvalidHeader("unexpected EOF reading PROXY header".to_owned()),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

type HeaderFuture = Pin<Box<dyn Future<Output = io::Result<(DynRead, Vec<u8>)>> + Send>>;

enum LazyReadState {
    Pending {
        inner: Option<DynRead>,
        addr_slot: Arc<ProxyAddrSlot>,
        fallbackable: bool,
    },
    ReadingHeader(HeaderFuture),
    Ready {
        inner: DynRead,
        leftover: Vec<u8>,
        pos: usize,
    },
    Failed,
}

/// Lazy `AsyncRead` wrapper that parses a HAProxy PROXY protocol v1/v2 header on the first read,
/// updating the shared [`ProxyAddrSlot`] remote address before delivering the MySQL stream bytes.
///
/// Matches Go `go-proxyprotocol` `NewLazyListener` (`proxy_protocol.go:388-398, 415-418`): does
/// not apply `header-timeout` in lazy mode, and never overrides `local_addr`.
pub struct LazyProxyProtocolReader {
    state: LazyReadState,
}

impl LazyProxyProtocolReader {
    /// Wraps `inner` with lazy PROXY protocol v1/v2 parsing on first read.
    // glue: constructor for LazyProxyProtocolReader
    pub fn new(inner: DynRead, addr_slot: Arc<ProxyAddrSlot>, fallbackable: bool) -> Self {
        Self {
            state: LazyReadState::Pending {
                inner: Some(inner),
                addr_slot,
                fallbackable,
            },
        }
    }
}

impl AsyncRead for LazyProxyProtocolReader {
    // glue: AsyncRead impl performing lazy PROXY v1/v2 header parsing on first read
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            match &mut self.state {
                LazyReadState::Pending {
                    inner,
                    addr_slot,
                    fallbackable,
                } => {
                    let mut raw = inner.take().expect("inner present in Pending state");
                    let slot = Arc::clone(addr_slot);
                    let fallbackable = *fallbackable;
                    let fut: HeaderFuture = Box::pin(async move {
                        let outcome = read_proxy_header_inner(&mut raw, fallbackable).await?;
                        let leftover = match outcome {
                            HeaderOutcome::Parsed {
                                src_addr,
                                dst_addr: _,
                                leftover,
                            } => {
                                slot.update_remote(src_addr);
                                leftover
                            }
                            HeaderOutcome::Fallback(bytes) => bytes,
                        };
                        Ok((raw, leftover))
                    });
                    self.state = LazyReadState::ReadingHeader(fut);
                }
                LazyReadState::ReadingHeader(fut) => match fut.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok((inner, leftover))) => {
                        self.state = LazyReadState::Ready {
                            inner,
                            leftover,
                            pos: 0,
                        };
                    }
                    Poll::Ready(Err(err)) => {
                        self.state = LazyReadState::Failed;
                        return Poll::Ready(Err(err));
                    }
                },
                LazyReadState::Ready {
                    inner,
                    leftover,
                    pos,
                } => {
                    if *pos < leftover.len() {
                        let avail = &leftover[*pos..];
                        let n = avail.len().min(buf.remaining());
                        buf.put_slice(&avail[..n]);
                        *pos += n;
                        if *pos == leftover.len() {
                            leftover.clear();
                            *pos = 0;
                        }
                        return Poll::Ready(Ok(()));
                    }
                    return Pin::new(inner).poll_read(cx, buf);
                }
                LazyReadState::Failed => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        ProxyProtocolError::InvalidHeader(
                            "PROXY protocol header previously failed".to_owned(),
                        ),
                    )));
                }
            }
        }
    }
}

/// Builds a PROXY protocol v2 binary header for `TCP4` / `TCP6` / `LOCAL` (helper for tests).
// glue: PROXY v2 header builder
pub fn encode_v2_header_tcp4(
    src_ip: Ipv4Addr,
    src_port: u16,
    dst_ip: Ipv4Addr,
    dst_port: u16,
    tlvs: &[u8],
) -> Vec<u8> {
    let addr_len = (12 + tlvs.len()) as u16;
    let mut out = Vec::with_capacity(V2_MIN_HEADER_LEN + addr_len as usize);
    out.extend_from_slice(V2_SIGNATURE);
    out.push(0x21); // version 2, PROXY
    out.push(0x11); // AF_INET, STREAM
    out.extend_from_slice(&addr_len.to_be_bytes());
    out.extend_from_slice(&src_ip.octets());
    out.extend_from_slice(&dst_ip.octets());
    out.extend_from_slice(&src_port.to_be_bytes());
    out.extend_from_slice(&dst_port.to_be_bytes());
    out.extend_from_slice(tlvs);
    out
}

/// Builds a PROXY protocol v2 binary header for `TCP6` (helper for tests).
// glue: PROXY v2 IPv6 header builder
pub fn encode_v2_header_tcp6(
    src_ip: Ipv6Addr,
    src_port: u16,
    dst_ip: Ipv6Addr,
    dst_port: u16,
    tlvs: &[u8],
) -> Vec<u8> {
    let addr_len = (36 + tlvs.len()) as u16;
    let mut out = Vec::with_capacity(V2_MIN_HEADER_LEN + addr_len as usize);
    out.extend_from_slice(V2_SIGNATURE);
    out.push(0x21); // version 2, PROXY
    out.push(0x21); // AF_INET6, STREAM
    out.extend_from_slice(&addr_len.to_be_bytes());
    out.extend_from_slice(&src_ip.octets());
    out.extend_from_slice(&dst_ip.octets());
    out.extend_from_slice(&src_port.to_be_bytes());
    out.extend_from_slice(&dst_port.to_be_bytes());
    out.extend_from_slice(tlvs);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn allowed_networks_cidr_and_wildcard() {
        let star = AllowedNetworks::parse("*").unwrap();
        assert!(star.is_allowed("192.0.2.1".parse().unwrap()));
        assert!(star.is_allowed("::1".parse().unwrap()));

        let list = AllowedNetworks::parse("10.0.0.0/8, 192.168.1.5, ::1/128, 2001:db8::1").unwrap();
        assert!(list.is_allowed("10.255.0.1".parse().unwrap()));
        assert!(list.is_allowed("192.168.1.5".parse().unwrap()));
        assert!(!list.is_allowed("192.168.1.6".parse().unwrap()));
        assert!(list.is_allowed("::1".parse().unwrap()));
        assert!(list.is_allowed("2001:db8::1".parse().unwrap()));
        assert!(!list.is_allowed("2001:db8::2".parse().unwrap()));
        assert!(list.is_allowed("::ffff:10.1.2.3".parse().unwrap()));
        assert!(!list.is_allowed("172.16.0.1".parse().unwrap()));

        // Should #3: Go proxy_protocol.go:89-107 strict parsing & family separation.
        // 1. Only exact "*" means allow-all; "10.0.0.1, *" and " * " must fail.
        assert!(matches!(
            AllowedNetworks::parse("10.0.0.1, *"),
            Err(ProxyProtocolError::InvalidNetworks(_))
        ));
        assert!(matches!(
            AllowedNetworks::parse(" * "),
            Err(ProxyProtocolError::InvalidNetworks(_))
        ));
        // 2. Trailing comma or empty items must fail.
        assert!(matches!(
            AllowedNetworks::parse("10.0.0.1,"),
            Err(ProxyProtocolError::InvalidNetworks(_))
        ));
        assert!(matches!(
            AllowedNetworks::parse(",10.0.0.1"),
            Err(ProxyProtocolError::InvalidNetworks(_))
        ));
        assert!(matches!(
            AllowedNetworks::parse("10.0.0.1,,10.0.0.2"),
            Err(ProxyProtocolError::InvalidNetworks(_))
        ));
        // 3. IPv6 CIDR must NOT match IPv4 client (and vice versa).
        let v6_all = AllowedNetworks::parse("::/0").unwrap();
        assert!(v6_all.is_allowed("2001:db8::1".parse().unwrap()));
        assert!(!v6_all.is_allowed("1.2.3.4".parse().unwrap()));
        assert!(!v6_all.is_allowed("::ffff:1.2.3.4".parse().unwrap()));

        let v4_all = AllowedNetworks::parse("0.0.0.0/0").unwrap();
        assert!(v4_all.is_allowed("1.2.3.4".parse().unwrap()));
        assert!(v4_all.is_allowed("::ffff:1.2.3.4".parse().unwrap()));
        assert!(!v4_all.is_allowed("::1".parse().unwrap()));

        assert!(AllowedNetworks::parse("").is_err());
        assert!(AllowedNetworks::parse("not-an-ip").is_err());
        assert!(AllowedNetworks::parse("10.0.0.0/33").is_err());

        // Must #2: non-allowlisted peers return false regardless of fallbackable (never Err).
        let strict = ProxyProtocolPolicy::new("10.0.0.0/8", 5, false).unwrap();
        assert!(strict.check_peer("10.1.2.3".parse().unwrap()));
        assert!(!strict.check_peer("127.0.0.1".parse().unwrap()));
        let fallback = ProxyProtocolPolicy::new("10.0.0.0/8", 5, true).unwrap();
        assert!(!fallback.check_peer("127.0.0.1".parse().unwrap()));
    }

    #[tokio::test]
    async fn parse_v1_v2_fallback_and_timeout() {
        // v1 TCP4 + pipelined payload
        let (mut server, mut client) = tokio::io::duplex(256);
        client
            .write_all(b"PROXY TCP4 198.51.100.2 127.0.0.1 54321 4000\r\nhello")
            .await
            .unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Parsed {
                src_addr: Some("198.51.100.2:54321".to_owned()),
                dst_addr: Some("127.0.0.1:4000".to_owned()),
                leftover: b"hello".to_vec(),
            }
        );

        // v1 TCP6
        let (mut server, mut client) = tokio::io::duplex(256);
        client
            .write_all(b"PROXY TCP6 2001:db8::1 ::1 4444 4000\r\n")
            .await
            .unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Parsed {
                src_addr: Some("[2001:db8::1]:4444".to_owned()),
                dst_addr: Some("[::1]:4000".to_owned()),
                leftover: Vec::new(),
            }
        );

        // Must #3: v1 TCP6 IPv4-mapped IPv6 addresses normalize to dotted-quad IPv4:port.
        let (mut server, mut client) = tokio::io::duplex(256);
        client
            .write_all(b"PROXY TCP6 ::ffff:1.2.3.4 ::ffff:127.0.0.1 1000 4000\r\n")
            .await
            .unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Parsed {
                src_addr: Some("1.2.3.4:1000".to_owned()),
                dst_addr: Some("127.0.0.1:4000".to_owned()),
                leftover: Vec::new(),
            }
        );

        // Must #3: v2 AF_INET6 IPv4-mapped IPv6 addresses normalize to dotted-quad IPv4:port.
        let (mut server, mut client) = tokio::io::duplex(256);
        let mapped_src = Ipv4Addr::new(1, 2, 3, 4).to_ipv6_mapped();
        let mapped_dst = Ipv4Addr::new(127, 0, 0, 1).to_ipv6_mapped();
        let v2_mapped = encode_v2_header_tcp6(mapped_src, 1000, mapped_dst, 4000, &[]);
        client.write_all(&v2_mapped).await.unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Parsed {
                src_addr: Some("1.2.3.4:1000".to_owned()),
                dst_addr: Some("127.0.0.1:4000".to_owned()),
                leftover: Vec::new(),
            }
        );

        // v1 UNKNOWN (exact) & reject "PROXY UNKNOWN foo"
        let (mut server, mut client) = tokio::io::duplex(256);
        client.write_all(b"PROXY UNKNOWN\r\nabc").await.unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Parsed {
                src_addr: None,
                dst_addr: None,
                leftover: b"abc".to_vec(),
            }
        );
        let (mut server, mut client) = tokio::io::duplex(256);
        client.write_all(b"PROXY UNKNOWN foo\r\n").await.unwrap();
        let err = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap_err();
        assert!(is_proxy_protocol_io_error(&err));

        // v2 TCP4 with TLV + pipelined payload
        let (mut server, mut client) = tokio::io::duplex(256);
        let mut wire = encode_v2_header_tcp4(
            Ipv4Addr::new(192, 168, 1, 2),
            60055,
            Ipv4Addr::new(127, 0, 0, 1),
            4000,
            &[0x01, 0x00, 0x02, b'o', b'k'],
        );
        wire.extend_from_slice(b"mysql");
        client.write_all(&wire).await.unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Parsed {
                src_addr: Some("192.168.1.2:60055".to_owned()),
                dst_addr: Some("127.0.0.1:4000".to_owned()),
                leftover: b"mysql".to_vec(),
            }
        );

        // Nit: v2 UDP families (0x12 IPv4/UDP, 0x22 IPv6/UDP) keep original connection addresses.
        for fam_proto in [0x12u8, 0x22u8] {
            let mut udp_hdr = Vec::with_capacity(16);
            udp_hdr.extend_from_slice(V2_SIGNATURE);
            udp_hdr.push(0x21); // v2 PROXY
            udp_hdr.push(fam_proto);
            let addr_bytes = if fam_proto == 0x12 { 12usize } else { 36usize };
            udp_hdr.extend_from_slice(&(addr_bytes as u16).to_be_bytes());
            udp_hdr.resize(16 + addr_bytes, 1);
            assert_eq!(parse_v2_header(&udp_hdr).unwrap(), (None, None));
        }

        // Fallbackable direct client bytes
        let (mut server, mut client) = tokio::io::duplex(256);
        client
            .write_all(&[0x20, 0x00, 0x00, 0x01, 0x0f])
            .await
            .unwrap();
        let out = read_proxy_header(&mut server, Duration::from_secs(1), true)
            .await
            .unwrap();
        assert_eq!(
            out,
            HeaderOutcome::Fallback(vec![0x20, 0x00, 0x00, 0x01, 0x0f])
        );

        // Non-fallbackable direct client bytes -> ProxyProtocolError
        let (mut server, mut client) = tokio::io::duplex(256);
        client
            .write_all(&[0x20, 0x00, 0x00, 0x01, 0x0f])
            .await
            .unwrap();
        let err = read_proxy_header(&mut server, Duration::from_secs(1), false)
            .await
            .unwrap_err();
        assert!(is_proxy_protocol_io_error(&err));

        // Non-lazy read_proxy_header timeout -> ProxyProtocolError
        let (mut server, _client) = tokio::io::duplex(256);
        let err = read_proxy_header(&mut server, Duration::from_millis(30), false)
            .await
            .unwrap_err();
        assert!(is_proxy_protocol_io_error(&err));
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn lazy_mode_ignores_header_timeout_and_preserves_local_addr() {
        // Should #1: lazy mode does NOT enforce header_timeout even when configured short (50ms).
        let policy = ProxyProtocolPolicy::new("*", 1, true)
            .unwrap()
            .with_timeout(Duration::from_millis(50));
        assert_eq!(policy.header_timeout, Duration::from_millis(50));
        let (server, mut client) = tokio::io::duplex(256);
        let slot = ProxyAddrSlot::new("10.0.0.1:50000", "192.168.10.20:4000");
        let mut reader =
            LazyProxyProtocolReader::new(Box::new(server), Arc::clone(&slot), policy.fallbackable);

        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            client.write_all(b"direct-mysql-bytes").await.unwrap();
        });

        let mut buf = [0u8; 32];
        let n = reader.read(&mut buf).await.unwrap();
        writer.await.unwrap();
        assert_eq!(&buf[..n], b"direct-mysql-bytes");
        assert_eq!(slot.remote_addr(), "10.0.0.1:50000");
        assert_eq!(slot.local_addr(), "192.168.10.20:4000");

        // Should #2: PROXY v1 & v2 update remote_addr ONLY and keep local_addr at socket's real address.
        let (server_v1, mut client_v1) = tokio::io::duplex(256);
        let slot_v1 = ProxyAddrSlot::new("10.0.0.2:50001", "192.168.10.20:4000");
        let mut reader_v1 =
            LazyProxyProtocolReader::new(Box::new(server_v1), Arc::clone(&slot_v1), false);
        client_v1
            .write_all(b"PROXY TCP4 203.0.113.5 198.18.0.99 12345 9999\r\npayload")
            .await
            .unwrap();
        let mut out_v1 = [0u8; 16];
        let n1 = reader_v1.read(&mut out_v1).await.unwrap();
        assert_eq!(&out_v1[..n1], b"payload");
        assert_eq!(slot_v1.remote_addr(), "203.0.113.5:12345");
        assert_eq!(
            slot_v1.local_addr(),
            "192.168.10.20:4000",
            "local_addr must stay the real socket address after PROXY v1"
        );

        let (server_v2, mut client_v2) = tokio::io::duplex(256);
        let slot_v2 = ProxyAddrSlot::new("10.0.0.3:50002", "192.168.10.20:4000");
        let mut reader_v2 =
            LazyProxyProtocolReader::new(Box::new(server_v2), Arc::clone(&slot_v2), false);
        let mut v2 = encode_v2_header_tcp6(
            Ipv4Addr::new(203, 0, 113, 6).to_ipv6_mapped(),
            23456,
            Ipv4Addr::new(198, 18, 0, 99).to_ipv6_mapped(),
            9999,
            &[],
        );
        v2.extend_from_slice(b"v2ok");
        client_v2.write_all(&v2).await.unwrap();
        let mut out_v2 = [0u8; 16];
        let n2 = reader_v2.read(&mut out_v2).await.unwrap();
        assert_eq!(&out_v2[..n2], b"v2ok");
        assert_eq!(slot_v2.remote_addr(), "203.0.113.6:23456");
        assert_eq!(
            slot_v2.local_addr(),
            "192.168.10.20:4000",
            "local_addr must stay the real socket address after PROXY v2"
        );
    }
}
