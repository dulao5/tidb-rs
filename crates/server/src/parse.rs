//! go-file: pkg/server/internal/parse/parse.go
//!
//! Handshake response header/body parsing and `CLIENT_CONNECT_ATTRS` decoding, truncation
//! policy, and metrics (`ConnectAttrsSize`, `ConnectAttrsLost`, `ConnectAttrsLongestSeen`).

use std::collections::HashMap;
use std::sync::atomic::Ordering;

use tidb_base::{Error, errors, mysql};
use tidb_sessionctx::variable::tidb_vars::{
    ConnectAttrsLongestSeen, ConnectAttrsLost, ConnectAttrsSize,
};

use crate::util::{parse_length_encoded_bytes, parse_length_encoded_int};

/// Response41 is the response message for a successful initial handshake
/// (`pkg/server/internal/handshake/handshake.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Response41 {
    pub attrs: HashMap<String, String>,
    pub user: String,
    pub db_name: String,
    pub auth_plugin: String,
    pub auth: Vec<u8>,
    pub zstd_level: i32,
    pub capability: u32,
    pub collation: u8,
}

/// Hard limit (1 MiB) on serialized `CLIENT_CONNECT_ATTRS` length.
const MAX_CONNECT_ATTRS_HARD_LIMIT: u64 = 1 << 20;
/// Autosizing cap (64 KiB) when `performance_schema_session_connect_attrs_size < 0`.
const MAX_AUTOSIZE_CONNECT_ATTRS: i64 = 65536;
/// Key injected by TiDB when connection attributes are truncated.
pub const RESERVED_CONN_ATTR_TRUNCATED: &str = "_truncated";

// glue: standard connection attribute keys exempt from deprecation warning
fn is_standard_conn_attr(key: &str) -> bool {
    matches!(
        key,
        "_client_name" | "_client_version" | "_os" | "_pid" | "_platform"
    )
}

struct ConnAttrKV {
    key: String,
    value: String,
}

struct DecodedConnAttrs {
    items: Vec<ConnAttrKV>,
    total_size: i64,
    has_deprecated_underscore_attr: bool,
}

/// Parses the common 32-byte header of `SSLRequest` and `HandshakeResponse41`.
// go: HandshakeResponseHeader L1
pub fn handshake_response_header(
    conn_id: u64,
    packet: &mut Response41,
    data: &[u8],
) -> Result<usize, Error> {
    if data.len() < 4 + 4 + 1 + 23 {
        tidb_base::log_warn!(
            "got malformed handshake response",
            "conn" => conn_id,
            "packetData" => data,
        );
        return Err(mysql::ErrMalformPacket.clone());
    }

    let mut offset = 0usize;
    let capability = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
    packet.capability = capability;
    offset += 4;
    // skip max packet size
    offset += 4;
    // charset / collation byte
    packet.collation = data[offset];
    offset += 1;
    // skip reserved 23[00]
    offset += 23;

    Ok(offset)
}

// glue: safe checked length-encoded integer helper avoiding out-of-bounds panics
fn try_parse_lenenc_int(b: &[u8]) -> Option<(u64, bool, usize)> {
    let first = *b.first()?;
    let need = match first {
        0xfb => 1,
        0xfc => 3,
        0xfd => 4,
        0xfe => 9,
        _ => 1,
    };
    if b.len() < need {
        return None;
    }
    Some(parse_length_encoded_int(b))
}

// glue: safe checked NUL-byte finder
fn find_nul(data: &[u8], offset: usize) -> Option<usize> {
    data.get(offset..)?.iter().position(|&b| b == 0)
}

/// Parses the body of `HandshakeResponse41` starting at `offset` (typically 32).
///
/// Out-of-bounds or truncated slices are caught cleanly without panicking, logging Go's
/// `ERROR "handshake panic"` `[packetData]` and returning `mysql::ErrMalformPacket`.
// go: HandshakeResponseBody L1
pub fn handshake_response_body(
    conn_id: u64,
    packet: &mut Response41,
    data: &[u8],
    offset: usize,
) -> Result<(), Error> {
    enum BodyError {
        OutOfBounds,
        Direct(Error),
    }

    let res: Result<(), BodyError> = (|| {
        let mut off = offset;

        // user name (NUL-terminated)
        let user_len = find_nul(data, off).ok_or(BodyError::OutOfBounds)?;
        packet.user = String::from_utf8_lossy(&data[off..off + user_len]).into_owned();
        off += user_len + 1;

        if packet.capability & mysql::ClientPluginAuthLenencClientData > 0 {
            let first = *data.get(off).ok_or(BodyError::OutOfBounds)?;
            if first == 0x01 {
                // No auth data (MySQL 5.7 client sends 0x01 0x00).
                if off + 2 > data.len() {
                    return Err(BodyError::OutOfBounds);
                }
                off += 2;
            } else {
                let (num, is_null, int_off) =
                    try_parse_lenenc_int(&data[off..]).ok_or(BodyError::OutOfBounds)?;
                off += int_off;
                if !is_null {
                    let num_usize = usize::try_from(num).map_err(|_| BodyError::OutOfBounds)?;
                    let end = off.checked_add(num_usize).ok_or(BodyError::OutOfBounds)?;
                    if end > data.len() {
                        return Err(BodyError::OutOfBounds);
                    }
                    packet.auth = data[off..end].to_vec();
                    off = end;
                }
            }
        } else if packet.capability & mysql::ClientSecureConnection > 0 {
            let auth_len = usize::from(*data.get(off).ok_or(BodyError::OutOfBounds)?);
            off += 1;
            let end = off.checked_add(auth_len).ok_or(BodyError::OutOfBounds)?;
            if end > data.len() {
                return Err(BodyError::OutOfBounds);
            }
            packet.auth = data[off..end].to_vec();
            off = end;
        } else {
            let auth_len = find_nul(data, off).ok_or(BodyError::OutOfBounds)?;
            packet.auth = data[off..off + auth_len].to_vec();
            off += auth_len + 1;
        }

        if packet.capability & mysql::ClientConnectWithDB > 0 && off < data.len() {
            let idx = find_nul(data, off).ok_or(BodyError::OutOfBounds)?;
            packet.db_name = String::from_utf8_lossy(&data[off..off + idx]).into_owned();
            off += idx + 1;
        }

        if packet.capability & mysql::ClientPluginAuth > 0 {
            let idx = find_nul(data, off).ok_or(BodyError::OutOfBounds)?;
            let s = off;
            let f = off + idx;
            if s < f {
                packet.auth_plugin = String::from_utf8_lossy(&data[s..f]).into_owned();
            }
            off += idx + 1;
        }

        if packet.capability & mysql::ClientConnectAtts > 0 {
            if off >= data.len() {
                // Defend some ill-formed packet; connection attributes are optional.
                return Ok(());
            }
            let (num, is_null, int_off) =
                try_parse_lenenc_int(&data[off..]).ok_or(BodyError::OutOfBounds)?;
            off += int_off;
            if !is_null {
                if num > MAX_CONNECT_ATTRS_HARD_LIMIT {
                    return Err(BodyError::Direct(errors::new(
                        "connection refused: session connection attributes exceed the 1 MiB hard limit",
                    )));
                }
                let num_usize = usize::try_from(num).map_err(|_| BodyError::OutOfBounds)?;
                let end = off.checked_add(num_usize).ok_or(BodyError::OutOfBounds)?;
                if end > data.len() {
                    tidb_base::log_error!(
                        "malformed connection attributes packet",
                        "conn" => conn_id,
                        "offset" => off as i64,
                        "attrLength" => num,
                        "dataLen" => data.len() as i64,
                    );
                    return Err(BodyError::Direct(mysql::ErrMalformPacket.clone()));
                }
                let row = &data[off..end];
                match parse_attrs(row) {
                    Ok((attrs, warnings_text)) => {
                        if !warnings_text.is_empty() {
                            tidb_base::log_debug!(warnings_text.as_str(), "conn" => conn_id);
                        }
                        packet.attrs = attrs;
                        off = end;
                    }
                    Err(err) => {
                        tidb_base::log_warn!(
                            "parse attrs failed",
                            "conn" => conn_id,
                            "error" => &err,
                        );
                        return Ok(());
                    }
                }
            }
        }

        if packet.capability & mysql::ClientZstdCompressionAlgorithm > 0 {
            let level = *data.get(off).ok_or(BodyError::OutOfBounds)?;
            packet.zstd_level = i32::from(level);
        }

        Ok(())
    })();

    match res {
        Ok(()) => Ok(()),
        Err(BodyError::OutOfBounds) => {
            tidb_base::log_error!(
                "handshake panic",
                "conn" => conn_id,
                "packetData" => data,
            );
            Err(mysql::ErrMalformPacket.clone())
        }
        Err(BodyError::Direct(err)) => Err(err),
    }
}

/// Decodes `CLIENT_CONNECT_ATTRS` and applies `performance_schema_session_connect_attrs_size`.
// go: parseAttrs L1
pub fn parse_attrs(data: &[u8]) -> Result<(HashMap<String, String>, String), Error> {
    let limit = ConnectAttrsSize.load(Ordering::SeqCst);
    if limit == 0 {
        return Ok((HashMap::new(), String::new()));
    }
    let decoded = decode_conn_attrs(data)?;
    Ok(apply_conn_attrs_policy_and_metrics(decoded, limit))
}

// go: decodeConnAttrs L1
fn decode_conn_attrs(data: &[u8]) -> Result<DecodedConnAttrs, Error> {
    let mut decoded = DecodedConnAttrs {
        items: Vec::new(),
        total_size: 0,
        has_deprecated_underscore_attr: false,
    };
    let mut pos = 0usize;

    while pos < data.len() {
        let Some((_, _, _)) = try_parse_lenenc_int(&data[pos..]) else {
            return Err(errors::new("EOF"));
        };
        let (key_opt, _, off, err) = parse_length_encoded_bytes(&data[pos..]);
        if err.is_err() {
            return Err(errors::new("EOF"));
        }
        pos += off;
        let key_bytes = key_opt.unwrap_or(&[]);

        let Some((_, _, _)) = try_parse_lenenc_int(&data[pos..]) else {
            return Err(errors::new("EOF"));
        };
        let (val_opt, _, off, err) = parse_length_encoded_bytes(&data[pos..]);
        if err.is_err() {
            return Err(errors::new("EOF"));
        }
        pos += off;
        let val_bytes = val_opt.unwrap_or(&[]);

        let key_str = String::from_utf8_lossy(key_bytes).into_owned();
        let val_str = String::from_utf8_lossy(val_bytes).into_owned();
        decoded.total_size += (key_bytes.len() as i64) + (val_bytes.len() as i64);
        if !decoded.has_deprecated_underscore_attr
            && key_str.starts_with('_')
            && !is_standard_conn_attr(&key_str)
        {
            decoded.has_deprecated_underscore_attr = true;
        }
        decoded.items.push(ConnAttrKV {
            key: key_str,
            value: val_str,
        });
    }

    Ok(decoded)
}

// go: applyConnAttrsPolicyAndMetrics L1
fn apply_conn_attrs_policy_and_metrics(
    decoded: DecodedConnAttrs,
    limit: i64,
) -> (HashMap<String, String>, String) {
    let mut attrs = HashMap::new();
    let effective_limit = normalize_connect_attrs_limit(limit);

    let mut total_size = 0i64;
    let mut accepted_size = 0i64;
    let mut truncated = false;

    for item in decoded.items {
        let kv_size = (item.key.len() as i64) + (item.value.len() as i64);
        total_size += kv_size;
        if total_size > effective_limit {
            if !truncated {
                truncated = true;
                ConnectAttrsLost.fetch_add(1, Ordering::SeqCst);
            }
            continue;
        }
        if !truncated {
            attrs.insert(item.key, item.value);
            accepted_size += kv_size;
        }
    }

    update_connect_attrs_longest_seen(decoded.total_size);

    let mut warnings = Vec::with_capacity(2);
    if decoded.has_deprecated_underscore_attr {
        warnings.push(
            "custom connection attributes with leading underscore are deprecated and will be rejected in a future release"
                .to_owned(),
        );
    }
    if truncated {
        let truncated_bytes = decoded.total_size - accepted_size;
        attrs.insert(
            RESERVED_CONN_ATTR_TRUNCATED.to_owned(),
            truncated_bytes.to_string(),
        );
        warnings.push(format!(
            "session connection attributes truncated: total size {} bytes exceeds performance_schema_session_connect_attrs_size ({}), {} bytes were discarded",
            decoded.total_size, effective_limit, truncated_bytes
        ));
    }

    (attrs, warnings.join("; "))
}

// go: normalizeConnectAttrsLimit L1
pub fn normalize_connect_attrs_limit(limit: i64) -> i64 {
    if limit < 0 {
        MAX_AUTOSIZE_CONNECT_ATTRS
    } else {
        limit
    }
}

// go: updateConnectAttrsLongestSeen L1
pub fn update_connect_attrs_longest_seen(total_size: i64) {
    if total_size >= MAX_AUTOSIZE_CONNECT_ATTRS {
        return;
    }
    loop {
        let old = ConnectAttrsLongestSeen.load(Ordering::SeqCst);
        if total_size <= old {
            break;
        }
        if ConnectAttrsLongestSeen
            .compare_exchange(old, total_size, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dump;
    use std::sync::Mutex;

    // Serialize tests mutating global ConnectAttrsSize / ConnectAttrsLost / ConnectAttrsLongestSeen.
    static ATTR_LOCK: Mutex<()> = Mutex::new(());

    fn encode_attrs(pairs: &[(&str, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (k, v) in pairs {
            dump::length_encoded_string(&mut out, k.as_bytes());
            dump::length_encoded_string(&mut out, v.as_bytes());
        }
        out
    }

    #[test]
    fn handshake_header_and_body_edge_cases() {
        let mut resp = Response41::default();
        assert!(handshake_response_header(1, &mut resp, &[0u8; 31]).is_err());

        let mut pkt = Vec::new();
        let cap = mysql::ClientProtocol41
            | mysql::ClientSecureConnection
            | mysql::ClientConnectWithDB
            | mysql::ClientPluginAuth
            | mysql::ClientConnectAtts
            | mysql::ClientZstdCompressionAlgorithm;
        pkt.extend_from_slice(&cap.to_le_bytes());
        pkt.extend_from_slice(&0u32.to_le_bytes());
        pkt.push(45); // utf8mb4
        pkt.extend_from_slice(&[0u8; 23]);
        pkt.extend_from_slice(b"alice\0");
        pkt.push(4);
        pkt.extend_from_slice(b"auth");
        pkt.extend_from_slice(b"testdb\0");
        pkt.extend_from_slice(b"mysql_native_password\0");
        let attrs_raw = encode_attrs(&[("_client_name", "tidb-test"), ("app", "unit")]);
        dump::length_encoded_int(&mut pkt, attrs_raw.len() as u64);
        pkt.extend_from_slice(&attrs_raw);
        pkt.push(5); // zstd level

        let _guard = ATTR_LOCK.lock().unwrap();
        ConnectAttrsSize.store(4096, Ordering::SeqCst);

        let pos = handshake_response_header(1, &mut resp, &pkt).unwrap();
        assert_eq!(pos, 32);
        handshake_response_body(1, &mut resp, &pkt, pos).unwrap();
        assert_eq!(resp.user, "alice");
        assert_eq!(resp.auth, b"auth");
        assert_eq!(resp.db_name, "testdb");
        assert_eq!(resp.auth_plugin, "mysql_native_password");
        assert_eq!(resp.collation, 45);
        assert_eq!(resp.zstd_level, 5);
        assert_eq!(resp.attrs.get("_client_name").unwrap(), "tidb-test");
        assert_eq!(resp.attrs.get("app").unwrap(), "unit");

        // Truncated body returns ErrMalformPacket cleanly without panicking.
        let mut bad = Response41 {
            capability: mysql::ClientProtocol41 | mysql::ClientSecureConnection,
            ..Default::default()
        };
        let err = handshake_response_body(2, &mut bad, b"unterminated", 0).unwrap_err();
        assert_eq!(err.error(), mysql::ErrMalformPacket.error());
    }

    #[test]
    fn connect_attrs_policies_size_zero_truncation_1mib_and_longest_seen() {
        let _guard = ATTR_LOCK.lock().unwrap();

        // size == 0 skips decoding completely.
        ConnectAttrsSize.store(0, Ordering::SeqCst);
        let raw = encode_attrs(&[("k1", "value1")]);
        let (attrs, warn) = parse_attrs(&raw).unwrap();
        assert!(attrs.is_empty());
        assert!(warn.is_empty());

        // Truncation injects `_truncated` and increments ConnectAttrsLost.
        let lost_before = ConnectAttrsLost.load(Ordering::SeqCst);
        ConnectAttrsSize.store(10, Ordering::SeqCst);
        let raw = encode_attrs(&[("k1", "12345"), ("k2", "6789012345")]);
        let (attrs, warn) = parse_attrs(&raw).unwrap();
        assert_eq!(attrs.get("k1").unwrap(), "12345");
        assert!(!attrs.contains_key("k2"));
        assert_eq!(attrs.get(RESERVED_CONN_ATTR_TRUNCATED).unwrap(), "12");
        assert!(warn.contains("truncated"));
        assert_eq!(ConnectAttrsLost.load(Ordering::SeqCst), lost_before + 1);

        // -1 normalizes to 64 KiB (65536).
        assert_eq!(normalize_connect_attrs_limit(-1), 65536);
        assert_eq!(normalize_connect_attrs_limit(1024), 1024);

        // LongestSeen ignores >= 64 KiB payloads.
        ConnectAttrsLongestSeen.store(0, Ordering::SeqCst);
        update_connect_attrs_longest_seen(100);
        assert_eq!(ConnectAttrsLongestSeen.load(Ordering::SeqCst), 100);
        update_connect_attrs_longest_seen(65536);
        assert_eq!(ConnectAttrsLongestSeen.load(Ordering::SeqCst), 100);

        // 1 MiB hard limit rejected directly in handshake_response_body.
        ConnectAttrsSize.store(4096, Ordering::SeqCst);
        let mut pkt = Vec::new();
        let cap =
            mysql::ClientProtocol41 | mysql::ClientSecureConnection | mysql::ClientConnectAtts;
        pkt.extend_from_slice(&cap.to_le_bytes());
        pkt.extend_from_slice(&0u32.to_le_bytes());
        pkt.push(45);
        pkt.extend_from_slice(&[0u8; 23]);
        pkt.extend_from_slice(b"u\0\0");
        dump::length_encoded_int(&mut pkt, (1 << 20) + 1);
        let mut resp = Response41::default();
        let pos = handshake_response_header(3, &mut resp, &pkt).unwrap();
        let err = handshake_response_body(3, &mut resp, &pkt, pos).unwrap_err();
        assert!(err.to_string().contains("1 MiB hard limit"));
    }
}
