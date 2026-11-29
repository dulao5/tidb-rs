//! TLS connection state, cipher-suite OpenSSL name mapping (`TLSCipher2String`), TLS version
//! formatting, and SAN parsing (`ParseAndCheckSAN`) placed in rank-0 `tidb-base` so
//! `tidb-sessionctx` (rank 7), `tidb-privilege` (rank 8), and `tidb-server` (rank 16) share
//! one definition with zero new external dependencies.

use std::collections::BTreeMap;

use crate::{Error, errors};

/// TLS 1.2 protocol version wire constant (RFC 5246 / Go `tls.VersionTLS12`).
pub const TLS_VERSION_12: u16 = 0x0303;
/// TLS 1.3 protocol version wire constant (RFC 8446 / Go `tls.VersionTLS13`).
pub const TLS_VERSION_13: u16 = 0x0304;

/// Pure-data TLS connection snapshot extracted from a negotiated `rustls::ServerConnection`
/// (analogous to Go `crypto/tls.ConnectionState`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsConnectionState {
    /// Whether the TLS handshake completed successfully.
    pub handshake_complete: bool,
    /// Negotiated TLS protocol version (`TLS_VERSION_12` or `TLS_VERSION_13`).
    pub version: u16,
    /// Negotiated IANA TLS cipher suite code point.
    pub cipher_suite: u16,
    /// Verified peer certificate chains in DER encoding.
    ///
    /// Populated only when client certificate verification was configured (`--ssl-ca` loaded)
    /// and the client presented a certificate chain verified against the configured CA pool.
    pub verified_chains_der: Vec<Vec<Vec<u8>>>,
}

/// Converts a TLS wire protocol version into the OpenSSL/MySQL `Ssl_version` string.
///
/// Matches Go `pkg/sessionctx/variable/statusvar.go` `tlsVersionString` (TLS 1.2 / 1.3 only;
/// unknown or pre-TLS 1.2 versions return `"unknown_tls_version"`).
// glue: Go statusvar.go tlsVersionString lookup
pub fn tls_version_to_string(version: u16) -> &'static str {
    match version {
        TLS_VERSION_12 => "TLSv1.2",
        TLS_VERSION_13 => "TLSv1.3",
        _ => "unknown_tls_version",
    }
}

/// The 9 TLS 1.2 (AEAD + ECDHE) and TLS 1.3 cipher suites supported by `rustls` (ruling `R38`),
/// in Go `statusvar.go` order, as IANA suite IDs.
pub const RUSTLS_SUPPORTED_CIPHER_IDS: &[u16] = &[
    0xc02f, // TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256
    0xc02b, // TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
    0xc030, // TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
    0xc02c, // TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
    0xcca8, // TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305
    0xcca9, // TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305
    0x1301, // TLS_AES_128_GCM_SHA256
    0x1302, // TLS_AES_256_GCM_SHA384
    0x1303, // TLS_CHACHA20_POLY1305_SHA256
];

/// Converts an IANA TLS cipher suite ID to its OpenSSL name, matching Go
/// `pkg/util/misc.go` `TLSCipher2String` (25-entry table).
// go: pkg/util/misc.go TLSCipher2String L1
pub fn tls_cipher_to_string(n: u16) -> &'static str {
    match n {
        0x0005 => "RC4-SHA",
        0x000a => "DES-CBC3-SHA",
        0x002f => "AES128-SHA",
        0x0035 => "AES256-SHA",
        0x003c => "AES128-SHA256",
        0x009c => "AES128-GCM-SHA256",
        0x009d => "AES256-GCM-SHA384",
        0xc007 => "ECDHE-ECDSA-RC4-SHA",
        0xc009 => "ECDHE-ECDSA-AES128-SHA",
        0xc00a => "ECDHE-ECDSA-AES256-SHA",
        0xc011 => "ECDHE-RSA-RC4-SHA",
        0xc012 => "ECDHE-RSA-DES-CBC3-SHA",
        0xc013 => "ECDHE-RSA-AES128-SHA",
        0xc014 => "ECDHE-RSA-AES256-SHA",
        0xc023 => "ECDHE-ECDSA-AES128-SHA256",
        0xc027 => "ECDHE-RSA-AES128-SHA256",
        0xc02f => "ECDHE-RSA-AES128-GCM-SHA256",
        0xc02b => "ECDHE-ECDSA-AES128-GCM-SHA256",
        0xc030 => "ECDHE-RSA-AES256-GCM-SHA384",
        0xc02c => "ECDHE-ECDSA-AES256-GCM-SHA384",
        0xcca8 => "ECDHE-RSA-CHACHA20-POLY1305",
        0xcca9 => "ECDHE-ECDSA-CHACHA20-POLY1305",
        // TLS 1.3 cipher suites, compatible with MySQL using '_'.
        0x1301 => "TLS_AES_128_GCM_SHA256",
        0x1302 => "TLS_AES_256_GCM_SHA384",
        0x1303 => "TLS_CHACHA20_POLY1305_SHA256",
        _ => "",
    }
}

/// Supported Subject Alternative Name (SAN) key types for `REQUIRE SAN` (Go `util.SANType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SanType {
    /// URI entry (`URI:...`).
    Uri,
    /// DNS name entry (`DNS:...`).
    Dns,
    /// IP address entry (`IP:...`).
    Ip,
}

impl SanType {
    /// Returns the canonical uppercase SAN key name (`"URI"`, `"DNS"`, `"IP"`).
    // glue: SANType string representation
    pub fn as_str(self) -> &'static str {
        match self {
            SanType::Uri => "URI",
            SanType::Dns => "DNS",
            SanType::Ip => "IP",
        }
    }
}

/// Parses and validates a MySQL/TiDB `REQUIRE SAN` string (comma-separated `<KEY>:<VALUE>` items)
/// into a map from [`SanType`] to allowed values (Go `pkg/util/misc.go` `ParseAndCheckSAN`).
// go: pkg/util/misc.go ParseAndCheckSAN L1
pub fn parse_and_check_san(san: &str) -> Result<BTreeMap<SanType, Vec<String>>, Error> {
    let mut san_map: BTreeMap<SanType, Vec<String>> = BTreeMap::new();
    for item in san.split(',') {
        let Some((raw_k, raw_v)) = item.split_once(':') else {
            return Err(errors::new(format!("invalid SAN value {item}")));
        };
        let k_upper = raw_k.trim().to_ascii_uppercase();
        let v = raw_v.trim().to_owned();
        let key = match k_upper.as_str() {
            "URI" => SanType::Uri,
            "DNS" => SanType::Dns,
            "IP" => SanType::Ip,
            _ => {
                return Err(errors::new(format!(
                    "unsupported SAN key {k_upper}, current only support map[DNS:{{}} IP:{{}} URI:{{}}]"
                )));
            }
        };
        san_map.entry(key).or_default().push(v);
    }
    Ok(san_map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_cipher_and_version_mapping() {
        assert_eq!(tls_version_to_string(TLS_VERSION_12), "TLSv1.2");
        assert_eq!(tls_version_to_string(TLS_VERSION_13), "TLSv1.3");
        assert_eq!(tls_version_to_string(0), "unknown_tls_version");
        assert_eq!(tls_version_to_string(0x0301), "unknown_tls_version");

        assert_eq!(tls_cipher_to_string(0x0005), "RC4-SHA");
        assert_eq!(tls_cipher_to_string(0xc02f), "ECDHE-RSA-AES128-GCM-SHA256");
        assert_eq!(
            tls_cipher_to_string(0xc02b),
            "ECDHE-ECDSA-AES128-GCM-SHA256"
        );
        assert_eq!(tls_cipher_to_string(0x1301), "TLS_AES_128_GCM_SHA256");
        assert_eq!(tls_cipher_to_string(0x1302), "TLS_AES_256_GCM_SHA384");
        assert_eq!(tls_cipher_to_string(0x1303), "TLS_CHACHA20_POLY1305_SHA256");
        assert_eq!(tls_cipher_to_string(0), "");
        assert_eq!(RUSTLS_SUPPORTED_CIPHER_IDS.len(), 9);
        for &id in RUSTLS_SUPPORTED_CIPHER_IDS {
            assert!(!tls_cipher_to_string(id).is_empty());
        }
    }

    #[test]
    fn parse_and_check_san_valid_and_invalid() {
        let parsed =
            parse_and_check_san("URI:spiffe://cluster.local/ns/default, DNS:a.example.com, dns:b.example.com, IP:127.0.0.1")
                .unwrap();
        assert_eq!(
            parsed.get(&SanType::Uri).unwrap(),
            &vec!["spiffe://cluster.local/ns/default".to_owned()]
        );
        assert_eq!(
            parsed.get(&SanType::Dns).unwrap(),
            &vec!["a.example.com".to_owned(), "b.example.com".to_owned()]
        );
        assert_eq!(
            parsed.get(&SanType::Ip).unwrap(),
            &vec!["127.0.0.1".to_owned()]
        );

        assert!(parse_and_check_san("invalid_without_colon").is_err());
        assert!(parse_and_check_san("EMAIL:foo@bar.com").is_err());
    }
}
