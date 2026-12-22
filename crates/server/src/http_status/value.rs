//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! HTTP `GET /tables/{colID}/{colTp}/{colFlag}/{colLen}?rowBin=<base64>` decoder
//! (`ValueHandler.ServeHTTP`, `:242-311`) and `parseQuery` (`:1515-1554`, block `D03.2` S2a).

use std::collections::{BTreeMap, HashMap};

use base64::Engine as _;
use tidb_base::gostd::strconv::{parse_int_base0, parse_uint_go};
use tidb_base::{Error, errors};
use tidb_parser::types::FieldType;
use tidb_tablecodec::tablecodec::decode_row_to_datum_map;

use super::util::{HttpResponse, percent_decode_form, write_data, write_error};

/// Query parameter name for `ValueHandler` (`pkg/server/handler/const.go:25`).
pub const ROW_BIN_PARAM: &str = "rowBin";

/// Default decimal scale used by `ValueHandler.ServeHTTP` (`tikv_handler.go:292`).
const VALUE_HANDLER_DEFAULT_DECIMAL: isize = 6;

/// Go `url.Values` preserving the distinction between `?k` (`None` -> SQL `NULL` in
/// `TikvHandlerTool.formValue2DatumRow`) and `?k=` (`Some(vec![""])`).
pub type QueryValues = BTreeMap<String, Option<Vec<String>>>;

/// Go `parseQuery` (`pkg/server/handler/tikvhandler/tikv_handler.go:1515-1554`).
///
/// Splits `query` on `'&'` or `';'`. When `should_unescape` is `false` (used by `ValueHandler`),
/// raw values such as base64 `'+'` characters are preserved verbatim without query-unescaping.
/// A bare key `?a` records `None` only if the key is not already present; `?a=` appends `""`.
// go: parseQuery L1
pub fn parse_query(mut query: &str, should_unescape: bool) -> Result<QueryValues, Error> {
    let mut m: QueryValues = BTreeMap::new();
    while !query.is_empty() {
        let key_part = if let Some(idx) = query.find(['&', ';']) {
            let k = &query[..idx];
            query = &query[idx + 1..];
            k
        } else {
            let k = query;
            query = "";
            k
        };
        if key_part.is_empty() {
            continue;
        }
        if let Some(eq_idx) = key_part.find('=') {
            let raw_k = &key_part[..eq_idx];
            let raw_v = &key_part[eq_idx + 1..];
            let (k, v) = if should_unescape {
                let k = percent_decode_form(raw_k).map_err(errors::new)?;
                let v = percent_decode_form(raw_v).map_err(errors::new)?;
                (k, v)
            } else {
                (raw_k.to_owned(), raw_v.to_owned())
            };
            m.entry(k)
                .or_insert_with(|| Some(Vec::new()))
                .get_or_insert_with(Vec::new)
                .push(v);
        } else {
            let k = if should_unescape {
                percent_decode_form(key_part).map_err(errors::new)?
            } else {
                key_part.to_owned()
            };
            m.entry(k).or_insert(None);
        }
    }
    Ok(m)
}

/// Parses a base-0 signed 64-bit integer matching Go `strconv.ParseInt(s, 0, 64)` error text.
pub(crate) fn parse_int_base0_go(s: &str) -> Result<i64, String> {
    parse_int_base0(s).map_err(|is_range| {
        let kind = if is_range {
            "value out of range"
        } else {
            "invalid syntax"
        };
        format!("strconv.ParseInt: parsing {s:?}: {kind}")
    })
}

/// Parses a base-0 unsigned 64-bit integer matching Go `strconv.ParseUint(s, 0, 64)` error text.
pub(crate) fn parse_uint_base0_go(s: &str) -> Result<u64, String> {
    let (v, res) = parse_uint_go(s.as_bytes(), 0, 64);
    match res {
        Ok(()) => Ok(v),
        Err(ne) => Err(String::from_utf8_lossy(&ne.error()).into_owned()),
    }
}

/// Go `ValueHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:242-311`):
/// decodes a single column from a base64-encoded TiDB row payload (`rowBin`) in UTC with
/// `defaultDecimal = 6`, returning the `datum.ToString()` result as JSON via `WriteData`.
// go: ValueHandler.ServeHTTP L1
pub fn handle_value(
    col_id_str: &str,
    col_tp_str: &str,
    col_flag_str: &str,
    col_len_str: &str,
    raw_query: Option<&str>,
) -> HttpResponse {
    let col_id = match parse_int_base0_go(col_id_str) {
        Ok(v) => v,
        Err(e) => return write_error(&e),
    };
    let col_tp = match parse_int_base0_go(col_tp_str) {
        Ok(v) => v,
        Err(e) => return write_error(&e),
    };
    let col_flag = match parse_uint_base0_go(col_flag_str) {
        Ok(v) => v,
        Err(e) => return write_error(&e),
    };
    let col_len = match parse_int_base0_go(col_len_str) {
        Ok(v) => v,
        Err(e) => return write_error(&e),
    };

    let values = match parse_query(raw_query.unwrap_or(""), false) {
        Ok(v) => v,
        Err(e) => return write_error(&e.to_string()),
    };

    let row_bins: &[String] = values
        .get(ROW_BIN_PARAM)
        .and_then(|opt| opt.as_deref())
        .unwrap_or(&[]);
    if row_bins.len() != 1 {
        return write_error(&format!(
            "Invalid Query:[{}] bad request",
            row_bins.join(" ")
        ));
    }
    let bin = &row_bins[0];
    let val_data = match base64::engine::general_purpose::STANDARD.decode(bin) {
        Ok(data) => data,
        Err(e) => return write_error(&format_go_base64_error(bin, e)),
    };

    let mut ft = FieldType::default();
    ft.set_type(col_tp as u8);
    ft.set_flag(col_flag as usize);
    ft.set_flen(col_len as isize);
    ft.set_decimal(VALUE_HANDLER_DEFAULT_DECIMAL);

    let mut cols: HashMap<i64, FieldType> = HashMap::with_capacity(1);
    cols.insert(col_id, ft);
    if let Err(msg) = validate_row_v2_framing(&val_data) {
        return write_error(msg);
    }
    let utc = tidb_base::gostd::time::utc();
    let vals = match decode_row_to_datum_map(&val_data, &cols, Some(&utc)) {
        Ok(v) => v,
        Err(e) => return write_error(&e.to_string()),
    };

    let datum = vals.get(&col_id).cloned().unwrap_or_default();
    let s = match datum.to_string() {
        Ok(bytes) => go_utf8_lossy(&bytes),
        Err(e) => return write_error(&e.to_string()),
    };
    write_data(&s)
}

/// Decodes arbitrary bytes to a `String` matching Go `encoding/json`'s `utf8.DecodeRuneInString`:
/// each invalid UTF-8 byte advances by 1 and emits a single `U+FFFD` (rather than Rust's WHATWG
/// maximal-subpart coalescing).
fn go_utf8_lossy(mut bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    while !bytes.is_empty() {
        match std::str::from_utf8(bytes) {
            Ok(valid) => {
                out.push_str(valid);
                break;
            }
            Err(err) => {
                let valid_len = err.valid_up_to();
                if valid_len > 0 {
                    out.push_str(
                        std::str::from_utf8(&bytes[..valid_len]).expect("validated UTF-8 prefix"),
                    );
                }
                out.push('\u{FFFD}');
                bytes = &bytes[valid_len + 1..];
            }
        }
    }
    out
}

/// Validates rowcodec v2 framing before calling `decode_row_to_datum_map` so malformed untrusted
/// HTTP `rowBin` payloads return HTTP `400` instead of panicking inside `rowcodec::Row::from_bytes`
/// (Go `row.go:123` panics and drops the TCP connection).
fn validate_row_v2_framing(data: &[u8]) -> Result<(), &'static str> {
    if data.first() != Some(&0x80) {
        return Ok(());
    }
    if data.len() < 6 {
        return Err("invalid row format: truncated header");
    }
    let flags = data[1];
    let large = (flags & 1) != 0;
    let has_checksum = (flags & 2) != 0;
    let num_not_null = u16::from_le_bytes([data[2], data[3]]);
    let num_null = u16::from_le_bytes([data[4], data[5]]);
    let total_cols = num_not_null.wrapping_add(num_null) as usize;
    let col_ids_len = total_cols.saturating_mul(if large { 4 } else { 1 });
    let offsets_len = (num_not_null as usize).saturating_mul(if large { 4 } else { 2 });
    let offsets_start = 6usize
        .checked_add(col_ids_len)
        .ok_or("invalid row format: length overflow")?;
    let data_start = offsets_start
        .checked_add(offsets_len)
        .ok_or("invalid row format: length overflow")?;
    if data_start > data.len() {
        return Err("invalid row format: truncated metadata");
    }
    let mut prev = 0usize;
    for i in 0..(num_not_null as usize) {
        let end = if large {
            let off = offsets_start + i * 4;
            u32::from_le_bytes([data[off], data[off + 1], data[off + 2], data[off + 3]]) as usize
        } else {
            let off = offsets_start + i * 2;
            u16::from_le_bytes([data[off], data[off + 1]]) as usize
        };
        if end < prev {
            return Err("invalid row format: non-monotonic offsets");
        }
        prev = end;
    }
    let checksum_start = data_start
        .checked_add(prev)
        .ok_or("invalid row format: data length overflow")?;
    if checksum_start > data.len() {
        return Err("invalid row format: truncated data");
    }
    if has_checksum {
        if checksum_start >= data.len() {
            return Err("invalid row format: truncated checksum header");
        }
        let has_extra = (data[checksum_start] & 1) != 0;
        let need = 1 + if has_extra { 8 } else { 4 };
        if checksum_start.saturating_add(need) > data.len() {
            return Err("invalid row format: truncated checksum");
        }
    }
    Ok(())
}

/// Formats base64 decode errors matching Go `encoding/base64.CorruptInputError.Error()`.
fn format_go_base64_error(input: &str, err: base64::DecodeError) -> String {
    match err {
        base64::DecodeError::InvalidByte(pos, _) => {
            format!("illegal base64 data at input byte {pos}")
        }
        base64::DecodeError::InvalidLength(len) => {
            format!(
                "illegal base64 data at input byte {}",
                len.saturating_sub(1)
            )
        }
        base64::DecodeError::InvalidLastSymbol(pos, _) => {
            format!("illegal base64 data at input byte {pos}")
        }
        base64::DecodeError::InvalidPadding => {
            format!(
                "illegal base64 data at input byte {}",
                input.len().saturating_sub(1)
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql;
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;

    #[test]
    fn parse_query_distinguishes_null_empty_and_preserves_plus_without_unescape() {
        let q = parse_query("a&b=&c=foo+bar;d=1&d=2", false).unwrap();
        assert_eq!(q.get("a"), Some(&None));
        assert_eq!(q.get("b"), Some(&Some(vec![String::new()])));
        assert_eq!(q.get("c"), Some(&Some(vec!["foo+bar".to_owned()])));
        assert_eq!(
            q.get("d"),
            Some(&Some(vec!["1".to_owned(), "2".to_owned()]))
        );

        // `?a&a=1` upgrades None to Some(["1"]), while `?a=1&a` preserves Some(["1"]).
        let q2 = parse_query("a&a=1&b=2&b", true).unwrap();
        assert_eq!(q2.get("a"), Some(&Some(vec!["1".to_owned()])));
        assert_eq!(q2.get("b"), Some(&Some(vec!["2".to_owned()])));

        // `should_unescape = true` decodes `+` as space and `%XX`.
        let q3 = parse_query("k=hello+world%21", true).unwrap();
        assert_eq!(q3.get("k"), Some(&Some(vec!["hello world!".to_owned()])));
    }

    #[test]
    fn value_handler_decodes_row_types_and_preserves_base64_plus() {
        let utc = tidb_base::gostd::time::utc();
        let mut enc = RowEncoder::with_enable(true);
        // Encode a row with INT col 1 = 42, VARCHAR col 2 = bytes producing `+` in base64.
        let bytes_val = b"xx\xfb\xef\xbehello".to_vec();
        let row = enc
            .encode(
                Some(&utc),
                &[1, 2],
                &[
                    tidb_types::datum::new_int_datum(42),
                    tidb_types::datum::new_string_datum(bytes_val),
                ],
                None,
                Vec::new(),
            )
            .unwrap();
        let b64 = base64::engine::general_purpose::STANDARD.encode(&row);
        assert!(
            b64.contains('+'),
            "test payload must exercise raw '+' in base64: {b64}"
        );

        let r_int = handle_value(
            "1",
            &mysql::TypeLonglong.to_string(),
            "0",
            "20",
            Some(&format!("rowBin={b64}")),
        );
        assert_eq!(r_int.status, 200, "{}", r_int.body_str());
        assert_eq!(r_int.body_str(), "\"42\"");

        // Missing colID in row decodes as empty Datum -> "" (Go zero Datum.ToString() == "").
        let r_null = handle_value(
            "99",
            &mysql::TypeLonglong.to_string(),
            "0",
            "20",
            Some(&format!("rowBin={b64}")),
        );
        assert_eq!(r_null.status, 200, "{}", r_null.body_str());
        assert_eq!(r_null.body_str(), "\"\"");

        // Error paths match Go WriteError 400 (`errors.Annotatef(errBadRequest, "Invalid Query:%v", ...)`).
        let r_missing = handle_value("1", "8", "0", "20", Some(""));
        assert_eq!(r_missing.status, 400);
        assert_eq!(r_missing.body_str(), "Invalid Query:[] bad request");

        let r_dup = handle_value("1", "8", "0", "20", Some("rowBin=AA==&rowBin=BB=="));
        assert_eq!(r_dup.status, 400);
        assert_eq!(r_dup.body_str(), "Invalid Query:[AA== BB==] bad request");

        // Truncated row v2 header returns clean 400 instead of panicking.
        let r_trunc = handle_value("1", "3", "0", "11", Some("rowBin=gAA="));
        assert_eq!(r_trunc.status, 400);

        let r_bad_id = handle_value("notanint", "8", "0", "20", Some("rowBin=AA=="));
        assert_eq!(r_bad_id.status, 400);
        assert!(r_bad_id.body_str().contains("strconv.ParseInt"));

        let r_bad_b64 = handle_value("1", "8", "0", "20", Some("rowBin=***"));
        assert_eq!(r_bad_b64.status, 400);
        assert!(r_bad_b64.body_str().contains("illegal base64 data"));
    }
}
