//! Go `net.OpError`, `net.DNSError`, and network `syscall.Errno` error texts (Go 1.25.12)
//! for user-visible TCP/HTTP/gRPC dial and established-connection I/O failures (`#1491`).
//!
//! go-file: $GOROOT/src/net/net.go
//! go-file: $GOROOT/src/syscall/zerrors_linux_arm64.go

use std::io;
use std::net::SocketAddr;

/// Walks `err.source()` to find the first underlying [`io::Error`], if any.
// glue: unwrap std::io::Error from hyper / tonic / rustls error chains
pub fn find_io_error<'a>(mut err: &'a (dyn std::error::Error + 'static)) -> Option<&'a io::Error> {
    loop {
        if let Some(io_err) = err.downcast_ref::<io::Error>() {
            return Some(io_err);
        }
        err = err.source()?;
    }
}

/// Strips an optional `http://` or `https://` scheme prefix (and trailing `/`) from `addr`.
// glue: normalize authority string for Go `dial tcp <addr>` formatting
pub fn strip_url_scheme(addr: &str) -> &str {
    let without_scheme = addr
        .strip_prefix("http://")
        .or_else(|| addr.strip_prefix("https://"))
        .unwrap_or(addr);
    without_scheme.trim_end_matches('/')
}

/// Extracts the bare hostname from `host:port`, `[ipv6]:port`, or `http(s)://host:port` for
/// Go `dial tcp: lookup <host>: ...` messages.
// glue: extract hostname without port or IPv6 brackets for Go net.DNSError text
pub fn split_host_only(host_port: &str) -> &str {
    let authority = strip_url_scheme(host_port);
    if let Some(rest) = authority.strip_prefix('[') {
        rest.split_once(']').map(|(h, _)| h).unwrap_or(authority)
    } else if authority.matches(':').count() == 1 {
        authority
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(authority)
    } else {
        authority
    }
}

/// Formats getaddrinfo / DNS resolution [`io::Error`]s like Go `net.DNSError`:
/// `dial tcp: lookup <host>: no such host` (or `dial tcp: lookup <host>: <detail>`).
// go-std: net.DNSError.Error L2 (Rust getaddrinfo message -> Go lookup text; omits resolver IP)
pub fn dns_lookup_error(host_port: &str, io_err: &io::Error) -> Option<String> {
    let msg = io_err.to_string();
    let lower = msg.to_ascii_lowercase();
    if !lower.contains("failed to lookup address information")
        && !lower.contains("name or service not known")
        && !lower.contains("nodename nor servname")
        && !lower.contains("no address associated with hostname")
        && !lower.contains("temporary failure in name resolution")
    {
        return None;
    }
    let host = split_host_only(host_port);
    if lower.contains("name or service not known")
        || lower.contains("nodename nor servname")
        || lower.contains("no address associated with hostname")
    {
        Some(format!("dial tcp: lookup {host}: no such host"))
    } else {
        let detail = msg
            .split_once(": ")
            .map(|(_, tail)| tail.to_ascii_lowercase())
            .unwrap_or(lower);
        Some(format!("dial tcp: lookup {host}: {detail}"))
    }
}

/// Maps a network [`io::Error`] to Go's lowercase `syscall.Errno.Error()` string (Linux & Darwin),
/// delegating to [`super::os::errno_text`].
// glue: reuse single syscall.Errno.Error translation from gostd::os
pub fn syscall_errno_text(io_err: &io::Error) -> String {
    super::os::errno_text(io_err)
}

/// Formats the inner cause of a TCP dial failure after `dial tcp <addr>: `, matching Go's
/// `os.SyscallError{Syscall: "connect", Err: errno}` (`connect: <errno>`) or `i/o timeout`
/// for non-OS dial timeouts (while preserving kernel `ETIMEDOUT` as `connect: connection timed out`
/// on Linux / `connect: operation timed out` on Darwin).
// go-std: os.SyscallError.Error L2 (connect syscall + net.errTimeout)
pub fn dial_io_error_text(io_err: &io::Error) -> String {
    if io_err.kind() == io::ErrorKind::TimedOut && io_err.raw_os_error().is_none() {
        return "i/o timeout".to_owned();
    }
    format!("connect: {}", syscall_errno_text(io_err))
}

/// Formats a TCP dial failure identically to Go's `*net.OpError` (`dial tcp <addr>: ...` or
/// `dial tcp: lookup <host>: no such host`).
// glue: compose dns_lookup_error and dial_io_error_text into Go dial tcp wording
pub fn dial_tcp_error(addr: &str, io_err: &io::Error) -> String {
    let host_port = strip_url_scheme(addr);
    if let Some(dns) = dns_lookup_error(host_port, io_err) {
        return dns;
    }
    format!("dial tcp {host_port}: {}", dial_io_error_text(io_err))
}

/// Formats `net.OpError{Op: op, Net: "tcp", Source: local, Addr: remote, Err: err}`
/// (`$GOROOT/src/net/net.go:501-522`).
// go-std: net.OpError.Error L1
pub fn tcp_op_error(
    op: &str,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    err: &str,
) -> String {
    match (local, remote) {
        (Some(l), Some(r)) => format!("{op} tcp {l}->{r}: {err}"),
        (None, Some(r)) => format!("{op} tcp {r}: {err}"),
        (Some(l), None) => format!("{op} tcp {l}: {err}"),
        (None, None) => format!("{op} tcp: {err}"),
    }
}

// glue: distinguish OS/network socket io::Error from custom non-OS io::Error (e.g. rustls)
fn is_os_net_io_error(io_err: &io::Error) -> bool {
    use io::ErrorKind;
    io_err.raw_os_error().is_some()
        || matches!(
            io_err.kind(),
            ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::AddrInUse
                | ErrorKind::AddrNotAvailable
                | ErrorKind::PermissionDenied
                | ErrorKind::HostUnreachable
                | ErrorKind::NetworkUnreachable
                | ErrorKind::TimedOut
        )
}

/// Formats an established TCP connection read/write [`io::Error`] like Go's `*net.OpError`
/// (`read tcp <local>-><remote>: read: connection reset by peer`, `write tcp ...: write: broken pipe`,
/// `read tcp ...: i/o timeout`, or `unexpected EOF`), leaving non-OS wrapped errors (such as TLS
/// protocol/certificate errors) untouched.
// glue: format established TCP read/write io::Error via tcp_op_error + syscall_errno_text
pub fn conn_io_error(
    op: &str,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    io_err: &io::Error,
) -> String {
    if io_err.kind() == io::ErrorKind::TimedOut && io_err.raw_os_error().is_none() {
        return tcp_op_error(op, local, remote, "i/o timeout");
    }
    if io_err.kind() == io::ErrorKind::UnexpectedEof && io_err.raw_os_error().is_none() {
        return "unexpected EOF".to_owned();
    }
    if is_os_net_io_error(io_err) {
        let detail = format!("{op}: {}", syscall_errno_text(io_err));
        return tcp_op_error(op, local, remote, &detail);
    }
    io_err.to_string()
}

/// Formats a TLS handshake [`io::Error`] (from `tokio_rustls::TlsConnector::connect`) like Go's
/// `crypto/tls`: clean peer EOF -> `"EOF"`, OS socket error -> `read tcp <local>-><remote>: read: ...`,
/// rustls protocol/certificate error -> preserved verbatim.
// glue: map tokio-rustls handshake io::Error to Go crypto/tls / net.OpError wording
pub fn tls_handshake_io_error(
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    io_err: &io::Error,
) -> String {
    if io_err.kind() == io::ErrorKind::UnexpectedEof && io_err.raw_os_error().is_none() {
        return "EOF".to_owned();
    }
    conn_io_error("read", local, remote, io_err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    #[test]
    fn dial_tcp_error_matches_go_syscall_and_dns_wording() {
        let cases = [
            (
                io::Error::new(io::ErrorKind::ConnectionRefused, "Connection refused"),
                "dial tcp 127.0.0.1:9090: connect: connection refused",
            ),
            (
                io::Error::new(io::ErrorKind::TimedOut, "timed out"),
                "dial tcp 127.0.0.1:9090: i/o timeout",
            ),
            (
                io::Error::new(io::ErrorKind::ConnectionReset, "Connection reset by peer"),
                "dial tcp 127.0.0.1:9090: connect: connection reset by peer",
            ),
            (
                io::Error::new(io::ErrorKind::PermissionDenied, "Permission denied"),
                "dial tcp 127.0.0.1:9090: connect: permission denied",
            ),
            (
                io::Error::new(io::ErrorKind::HostUnreachable, "No route to host"),
                "dial tcp 127.0.0.1:9090: connect: no route to host",
            ),
            (
                io::Error::new(io::ErrorKind::NetworkUnreachable, "Network is unreachable"),
                "dial tcp 127.0.0.1:9090: connect: network is unreachable",
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(dial_tcp_error("127.0.0.1:9090", &err), expected);
        }

        let expected_addr_not_avail = if cfg!(target_os = "linux") {
            "dial tcp 127.0.0.1:9090: connect: cannot assign requested address"
        } else {
            "dial tcp 127.0.0.1:9090: connect: can't assign requested address"
        };
        assert_eq!(
            dial_tcp_error(
                "127.0.0.1:9090",
                &io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    "Cannot assign requested address",
                ),
            ),
            expected_addr_not_avail
        );

        let (raw_etimedout, expected_etimedout) = if cfg!(target_os = "linux") {
            (
                110,
                "dial tcp 127.0.0.1:9090: connect: connection timed out",
            )
        } else {
            (60, "dial tcp 127.0.0.1:9090: connect: operation timed out")
        };
        assert_eq!(
            dial_tcp_error(
                "127.0.0.1:9090",
                &io::Error::from_raw_os_error(raw_etimedout)
            ),
            expected_etimedout
        );

        let dns =
            io::Error::other("failed to lookup address information: Name or service not known");
        assert_eq!(
            dial_tcp_error("nohost-1491.invalid:9090", &dns),
            "dial tcp: lookup nohost-1491.invalid: no such host"
        );
        assert_eq!(
            dial_tcp_error(
                "http://[::1]:9090/",
                &io::Error::from(io::ErrorKind::ConnectionRefused)
            ),
            "dial tcp [::1]:9090: connect: connection refused"
        );
        assert_eq!(split_host_only("[::1]:9090"), "::1");
        assert_eq!(split_host_only("http://prom.test:9090/"), "prom.test");
    }

    #[test]
    fn conn_io_error_and_tls_handshake_error_match_go() {
        let local = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 51234);
        let remote = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9090);

        let rst = io::Error::new(io::ErrorKind::ConnectionReset, "Connection reset by peer");
        assert_eq!(
            conn_io_error("read", Some(local), Some(remote), &rst),
            "read tcp 127.0.0.1:51234->127.0.0.1:9090: read: connection reset by peer"
        );
        let pipe = io::Error::new(io::ErrorKind::BrokenPipe, "Broken pipe");
        assert_eq!(
            conn_io_error("write", Some(local), Some(remote), &pipe),
            "write tcp 127.0.0.1:51234->127.0.0.1:9090: write: broken pipe"
        );
        let timeout = io::Error::new(io::ErrorKind::TimedOut, "timed out");
        assert_eq!(
            conn_io_error("read", Some(local), Some(remote), &timeout),
            "read tcp 127.0.0.1:51234->127.0.0.1:9090: i/o timeout"
        );
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer");
        assert_eq!(
            conn_io_error("read", Some(local), Some(remote), &eof),
            "unexpected EOF"
        );
        assert_eq!(
            tls_handshake_io_error(Some(local), Some(remote), &eof),
            "EOF"
        );
        let tls_cert = io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid peer certificate: UnknownIssuer",
        );
        assert_eq!(
            tls_handshake_io_error(Some(local), Some(remote), &tls_cert),
            "invalid peer certificate: UnknownIssuer"
        );
    }
}
