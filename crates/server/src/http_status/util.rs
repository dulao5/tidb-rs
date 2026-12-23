//! go-file: pkg/server/handler/util.go
//!
//! Shared HTTP status-port response, JSON formatting, and query/form parsing helpers
//! (`pkg/server/handler/util.go`, block `D03.2`).

use serde::Serialize;

/// Standard `Content-Type` header name.
pub const HEADER_CONTENT_TYPE: &str = "Content-Type";
/// JSON `Content-Type` value (`pkg/server/handler/util.go:71`).
pub const CONTENT_TYPE_JSON: &str = "application/json";
/// Plain-text UTF-8 `Content-Type` value (Go `net/http` default sniff for text).
pub const CONTENT_TYPE_TEXT: &str = "text/plain; charset=utf-8";
/// HTML UTF-8 `Content-Type` value (Go `net/http` default sniff for HTML).
pub const CONTENT_TYPE_HTML: &str = "text/html; charset=utf-8";
/// ZIP `Content-Type` value (Go `net/http` default sniff for zip bytes).
pub const CONTENT_TYPE_ZIP: &str = "application/zip";

/// Transport-agnostic HTTP request representation consumed by `tidb_server::http_status`.
#[derive(Clone, Debug)]
pub struct HttpRequest<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub query: Option<&'a str>,
    pub content_type: Option<&'a str>,
    pub body: &'a [u8],
}

/// Transport-agnostic HTTP response produced by `tidb_server::http_status`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    /// Constructs an empty-body response with the given HTTP status code.
    // glue: lightweight empty HTTP response builder
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// Constructs a response with a `Content-Type` header and raw byte body.
    // glue: lightweight HTTP response builder with content type
    pub fn with_bytes(status: u16, content_type: &str, body: Vec<u8>) -> Self {
        Self {
            status,
            headers: vec![(HEADER_CONTENT_TYPE.to_owned(), content_type.to_owned())],
            body,
        }
    }

    /// Constructs a response with a `Content-Type` header and UTF-8 string body.
    // glue: lightweight HTTP response builder with text body
    pub fn with_text(status: u16, content_type: &str, body: impl Into<String>) -> Self {
        Self::with_bytes(status, content_type, body.into().into_bytes())
    }

    /// Sets or replaces a response header (case-insensitive name match).
    // glue: HTTP response header mutator
    pub fn set_header(&mut self, name: &str, value: impl Into<String>) {
        let value = value.into();
        if let Some((_, existing)) = self
            .headers
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
        {
            *existing = value;
        } else {
            self.headers.push((name.to_owned(), value));
        }
    }

    /// Returns the first header value matching `name` (case-insensitive).
    // glue: HTTP response header accessor
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Returns the response body decoded as UTF-8 (lossy).
    // glue: test/inspection helper for response body text
    pub fn body_str(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.body)
    }
}

/// Go `handler.WriteError` (`pkg/server/handler/util.go:77-81`): HTTP `400 Bad Request` with
/// plain-text error string and no trailing newline.
// go: WriteError L1
pub fn write_error(err: &str) -> HttpResponse {
    HttpResponse::with_text(400, CONTENT_TYPE_TEXT, err)
}

/// Go `handler.WriteData` (`pkg/server/handler/util.go:84-95`): HTTP `200 OK`,
/// `Content-Type: application/json`, formatted with `json.MarshalIndent(data, "", " ")` (1-space
/// indent + Go HTML escaping `<`, `>`, `&`, U+2028, U+2029).
// go: WriteData L1
pub fn write_data<T: Serialize>(data: &T) -> HttpResponse {
    match marshal_go_indent_1(data) {
        Ok(js) => HttpResponse::with_text(200, CONTENT_TYPE_JSON, js),
        Err(err) => write_error(&err),
    }
}

/// Formats an already-Go-encoded compact JSON document (such as `config::marshal_json`,
/// `DBInfo::marshal_json`, `TableInfo::marshal_json`, or `Job::marshal_json`) with Go's
/// 1-space `json.Indent(dst, src, "", " ")` and returns a `200 OK` `application/json` response.
// glue: WriteData adapter for pre-marshaled Go compact JSON
pub fn write_data_compact_json(compact_json: &str) -> HttpResponse {
    HttpResponse::with_text(200, CONTENT_TYPE_JSON, indent_go_json_1(compact_json))
}

/// Serializes `data` matching Go's `encoding/json.MarshalIndent(data, "", " ")`.
// glue: serde_json + Go HTML escaping + 1-space indent
pub fn marshal_go_indent_1<T: Serialize>(data: &T) -> Result<String, String> {
    let compact = serde_json::to_string(data).map_err(|e| e.to_string())?;
    let escaped = go_escape_json_html(&compact);
    Ok(indent_go_json_1(&escaped))
}

/// Applies Go `encoding/json`'s default HTML-safe string escaping (`<`, `>`, `&`, U+2028, U+2029).
///
/// Safe to run on valid compact JSON text because none of these characters can appear outside
/// JSON string literals.
// glue: Go encoding/json HTML escape pass over compact JSON
pub fn go_escape_json_html(compact: &str) -> String {
    if !compact.contains(['<', '>', '&', '\u{2028}', '\u{2029}']) {
        return compact.to_owned();
    }
    let mut out = String::with_capacity(compact.len() + 16);
    for ch in compact.chars() {
        match ch {
            '<' => out.push_str(r"\u003c"),
            '>' => out.push_str(r"\u003e"),
            '&' => out.push_str(r"\u0026"),
            '\u{2028}' => out.push_str(r"\u2028"),
            '\u{2029}' => out.push_str(r"\u2029"),
            _ => out.push(ch),
        }
    }
    out
}

/// Indents valid compact JSON matching Go's `encoding/json.Indent(dst, src, "", " ")`:
/// 1 space per nesting level, `: ` after object keys, and empty `{}` / `[]` kept compact.
// glue: Go encoding/json.Indent(dst, src, "", " ") over compact JSON preserving key order
pub fn indent_go_json_1(compact: &str) -> String {
    let bytes = compact.as_bytes();
    let mut out = String::with_capacity(compact.len() + compact.len() / 4);
    let mut depth: usize = 0;
    let mut in_string = false;
    let mut escaped = false;
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            // Preserve multi-byte UTF-8 characters intact by copying slice.
            if escaped {
                escaped = false;
                let ch_len = utf8_char_len(bytes[i]);
                out.push_str(&compact[i..i + ch_len]);
                i += ch_len;
                continue;
            }
            if b == b'\\' {
                escaped = true;
                out.push('\\');
                i += 1;
                continue;
            }
            if b == b'"' {
                in_string = false;
                out.push('"');
                i += 1;
                continue;
            }
            let ch_len = utf8_char_len(bytes[i]);
            out.push_str(&compact[i..i + ch_len]);
            i += ch_len;
            continue;
        }

        match b {
            b'"' => {
                in_string = true;
                out.push('"');
                i += 1;
            }
            b'{' | b'[' => {
                let closing = if b == b'{' { b'}' } else { b']' };
                let next_non_ws = skip_json_ws(bytes, i + 1);
                if next_non_ws < bytes.len() && bytes[next_non_ws] == closing {
                    out.push(b as char);
                    out.push(closing as char);
                    i = next_non_ws + 1;
                } else {
                    out.push(b as char);
                    depth += 1;
                    push_indent(&mut out, depth);
                    i += 1;
                }
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                push_indent(&mut out, depth);
                out.push(b as char);
                i += 1;
            }
            b',' => {
                out.push(',');
                push_indent(&mut out, depth);
                i += 1;
            }
            b':' => {
                out.push_str(": ");
                i += 1;
            }
            b' ' | b'\t' | b'\n' | b'\r' => {
                i += 1;
            }
            _ => {
                let ch_len = utf8_char_len(b);
                out.push_str(&compact[i..i + ch_len]);
                i += ch_len;
            }
        }
    }
    out
}

fn push_indent(out: &mut String, depth: usize) {
    out.push('\n');
    for _ in 0..depth {
        out.push(' ');
    }
}

fn skip_json_ws(bytes: &[u8], mut idx: usize) -> usize {
    while idx < bytes.len() && matches!(bytes[idx], b' ' | b'\t' | b'\n' | b'\r') {
        idx += 1;
    }
    idx
}

fn utf8_char_len(first_byte: u8) -> usize {
    if first_byte < 0x80 {
        1
    } else if first_byte < 0xE0 {
        2
    } else if first_byte < 0xF0 {
        3
    } else {
        4
    }
}

/// Go `handler.ExtractTableAndPartitionName` (`pkg/server/handler/util.go:98-110`):
/// extracts `(table, partition)` from `"table(partition)"`.
// go: ExtractTableAndPartitionName L1
pub fn extract_table_and_partition_name(s: &str) -> (&str, &str) {
    let Some(start) = s.find('(') else {
        return (s, "");
    };
    let Some(end) = s.find(')') else {
        return (s, "");
    };
    if end < start {
        return (s, "");
    }
    (&s[..start], &s[start + 1..end])
}

/// Go `net/http.cleanPath` (`net/http/server.go:2629-2648`): cleans `.`, `..`, and duplicate `/`
/// segments while preserving a trailing `/` when the cleaned path is not `"/"`.
// glue: Go net/http.ServeMux canonical path cleaner
pub fn clean_go_url_path(p: &str) -> String {
    if p.is_empty() {
        return "/".to_owned();
    }
    let has_trailing_slash = p.ends_with('/');
    let mut stack: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                stack.pop();
            }
            other => stack.push(other),
        }
    }
    if stack.is_empty() {
        return "/".to_owned();
    }
    let mut out = String::with_capacity(p.len());
    for seg in stack {
        out.push('/');
        out.push_str(seg);
    }
    if has_trailing_slash {
        out.push('/');
    }
    out
}

/// Percent-escapes bytes matching Go `net/url.shouldEscape(c, encodePath)` (`net/url/url.go:108-144`)
/// as invoked by `url.URL.String()` in `http.ServeMux` and `gorilla/mux` 301 redirects.
///
/// Only `A-Za-z0-9-_.~$&+,/:;=@` remain unescaped; everything else (including `%`, `(`, `)`, space,
/// `?`, `#`, non-ASCII) is `%XX`-encoded (matching Go's `%25` re-escaping of already-escaped paths).
fn escape_redirect_path(p: &str) -> String {
    let mut out = String::with_capacity(p.len());
    for b in p.bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_'
                    | b'.'
                    | b'~'
                    | b'$'
                    | b'&'
                    | b'+'
                    | b','
                    | b'/'
                    | b':'
                    | b';'
                    | b'='
                    | b'@'
            );
        if keep {
            out.push(b as char);
        } else {
            out.push('%');
            let hi = b >> 4;
            let lo = b & 0x0f;
            out.push(if hi < 10 { b'0' + hi } else { b'A' + (hi - 10) } as char);
            out.push(if lo < 10 { b'0' + lo } else { b'A' + (lo - 10) } as char);
        }
    }
    out
}

/// Go `net/http.htmlEscape` (`net/http/server.go:2458-2470`) used in `http.Redirect` HTML bodies.
fn html_escape_redirect(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }
    out
}

/// Mirrors Go `http.ServeMux` + `gorilla/mux` canonical path `301 Moved Permanently` redirect
/// (`net/http/server.go:2403-2456, 2695-2734`).
///
/// - Stage 1 (`net/http.ServeMux`): checks `clean_go_url_path(raw_path)` against `raw_path`
///   (`r.URL.EscapedPath()`). When different (`//status`, `/./status`, `//info/all`, `/a/../b`),
///   responds like `http.Redirect` (`301`, `Location`, plus `Content-Type: text/html; charset=utf-8`
///   and `<a href="...">Moved Permanently</a>.\n\n` on `GET`, empty `text/html` on `HEAD`, empty
///   without `Content-Type` on `POST`/other).
/// - Stage 2 (`gorilla/mux`): when `raw_path` itself is clean but the percent-decoded path
///   (`r.URL.Path`, e.g. `/optimize_trace/dump/..%2Fx`) is not, `gorilla/mux` writes only
///   `Location` + `301 Moved Permanently` with an empty body and no `Content-Type`.
///
/// `CONNECT` requests are not canonicalized, matching Go.
// glue: Go ServeMux + gorilla/mux non-clean path 301 redirect
pub fn canonical_path_redirect(
    method: &str,
    raw_path: &str,
    query: Option<&str>,
) -> Option<HttpResponse> {
    if method == "CONNECT" {
        return None;
    }

    let cleaned_raw = clean_go_url_path(raw_path);
    if cleaned_raw != raw_path {
        let mut location = escape_redirect_path(&cleaned_raw);
        if let Some(q) = query
            && !q.is_empty()
        {
            location.push('?');
            location.push_str(q);
        }
        let mut resp = match method {
            "GET" => HttpResponse::with_text(
                301,
                CONTENT_TYPE_HTML,
                format!(
                    "<a href=\"{}\">Moved Permanently</a>.\n\n",
                    html_escape_redirect(&location)
                ),
            ),
            "HEAD" => HttpResponse::with_text(301, CONTENT_TYPE_HTML, ""),
            _ => HttpResponse::empty(301),
        };
        resp.set_header("Location", location);
        return Some(resp);
    }

    let decoded = percent_decode_path_segment(raw_path)?;
    let cleaned_decoded = clean_go_url_path(&decoded);
    if cleaned_decoded != decoded {
        let mut location = escape_redirect_path(&cleaned_decoded);
        if let Some(q) = query
            && !q.is_empty()
        {
            location.push('?');
            location.push_str(q);
        }
        let mut resp = HttpResponse::empty(301);
        resp.set_header("Location", location);
        return Some(resp);
    }

    None
}

/// Percent-decodes a URL path segment (does NOT turn `+` into space).
// glue: path-segment percent decoder
pub fn percent_decode_path_segment(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Decodes a single `application/x-www-form-urlencoded` key or value (`+` -> space, `%XX` -> byte).
// glue: form-urlencoded component decoder
pub fn percent_decode_form(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    let bad = String::from_utf8_lossy(&bytes[i..]);
                    return Err(format!("invalid URL escape \"{bad}\""));
                }
                let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) else {
                    let bad = String::from_utf8_lossy(&bytes[i..i + 3]);
                    return Err(format!("invalid URL escape \"{bad}\""));
                };
                out.push((h << 4) | l);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Parses URL query + POST form body matching Go `(*http.Request).ParseForm()` / `url.ParseQuery()`:
/// POST body is parsed only when `Content-Type` has media type `application/x-www-form-urlencoded`
/// (case-insensitive, ignoring parameters such as `; charset=utf-8`); POST form entries come first
/// (taking precedence in `Form.Get(k)`), followed by URL query parameters.
///
/// Like Go `url.ParseQuery`, always returns all valid `(key, value)` pairs alongside the first
/// parse error (if any) so `FormValue` / `URL.Query()` callers keep valid parameters even when
/// another parameter has a malformed escape or semicolon.
// glue: Go http.Request.ParseForm partial-preserving core
pub fn parse_form_params_lossy(
    query: Option<&str>,
    content_type: Option<&str>,
    body: &[u8],
) -> (Vec<(String, String)>, Option<String>) {
    let mut out = Vec::new();
    let mut first_err: Option<String> = None;

    let mut parse_into = |raw: &str| {
        if raw.is_empty() {
            return;
        }
        for pair in raw.split('&') {
            if pair.is_empty() {
                continue;
            }
            if pair.contains(';') {
                if first_err.is_none() {
                    first_err = Some("invalid semicolon separator in query".to_owned());
                }
                continue;
            }
            let (raw_k, raw_v) = match pair.split_once('=') {
                Some((k, v)) => (k, v),
                None => (pair, ""),
            };
            let k = match percent_decode_form(raw_k) {
                Ok(v) => v,
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    continue;
                }
            };
            let v = match percent_decode_form(raw_v) {
                Ok(v) => v,
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                    continue;
                }
            };
            out.push((k, v));
        }
    };

    let is_form_body = content_type.is_some_and(|ct| {
        ct.split(';').next().is_some_and(|mt| {
            mt.trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        })
    });
    if is_form_body && !body.is_empty() {
        let body_str = String::from_utf8_lossy(body);
        parse_into(&body_str);
    }
    if let Some(q) = query {
        parse_into(q);
    }

    (out, first_err)
}

/// Strict `ParseForm()` wrapper returning `Err` on the first malformed pair (for callers that
/// check `err := req.ParseForm()`).
// glue: Go http.Request.ParseForm strict wrapper
pub fn parse_form_params(
    query: Option<&str>,
    content_type: Option<&str>,
    body: &[u8],
) -> Result<Vec<(String, String)>, String> {
    let (out, first_err) = parse_form_params_lossy(query, content_type, body);
    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(out)
}

/// Lossy `req.FormValue()` parser: keeps all valid form + query parameters while skipping
/// malformed pairs (matching Go `(*http.Request).FormValue` ignoring `ParseForm` error).
// glue: Go http.Request.FormValue helper
pub fn parse_form_values(
    query: Option<&str>,
    content_type: Option<&str>,
    body: &[u8],
) -> Vec<(String, String)> {
    parse_form_params_lossy(query, content_type, body).0
}

/// Lossy `req.URL.Query()` parser: keeps all valid query parameters while skipping malformed pairs.
// glue: Go url.URL.Query helper
pub fn parse_query_values(query: Option<&str>) -> Vec<(String, String)> {
    parse_form_params_lossy(query, None, &[]).0
}

/// Returns the first value for `key` in a parsed form list (matching Go `url.Values.Get`).
// glue: Go url.Values.Get helper
pub fn form_get<'a>(params: &'a [(String, String)], key: &str) -> &'a str {
    params
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .unwrap_or("")
}

/// Returns `true` if query parameter `key` is present with a non-empty value.
// glue: Go URL.Query().Get(key) != "" check
pub fn query_param_non_empty(query: Option<&str>, key: &str) -> bool {
    let Some(q) = query else {
        return false;
    };
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
        {
            return !v.is_empty();
        }
    }
    false
}

/// Exact Go `strconv.ParseBool` (`"1"`, `"t"`, `"T"`, `"true"`, `"TRUE"`, `"True"` /
/// `"0"`, `"f"`, `"F"`, `"false"`, `"FALSE"`, `"False"`).
// glue: Go strconv.ParseBool matcher
pub fn parse_go_bool(s: &str) -> Result<bool, &'static str> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err("illegal argument"),
    }
}

/// Formats `host` and `port` matching Go `net.JoinHostPort` (brackets IPv6 literals).
// glue: Go net.JoinHostPort equivalent
pub fn format_go_host_port(host: &str, port: u16) -> String {
    let bare = host.trim_matches(|c| c == '[' || c == ']');
    if bare.contains(':') {
        format!("[{bare}]:{port}")
    } else {
        format!("{bare}:{port}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_table_and_partition_matches_go() {
        assert_eq!(extract_table_and_partition_name("t1"), ("t1", ""));
        assert_eq!(extract_table_and_partition_name("t1(p0)"), ("t1", "p0"));
        assert_eq!(extract_table_and_partition_name("t1(p0"), ("t1(p0", ""));
        assert_eq!(extract_table_and_partition_name("t1)p0("), ("t1)p0(", ""));
    }

    #[test]
    fn write_data_and_indent_match_go_format() {
        let mut map = std::collections::BTreeMap::new();
        map.insert("a<b".to_owned(), "x&y>z".to_owned());
        map.insert("empty".to_owned(), String::new());
        let resp = write_data(&map);
        assert_eq!(resp.status, 200);
        assert_eq!(resp.header(HEADER_CONTENT_TYPE), Some(CONTENT_TYPE_JSON));
        assert_eq!(
            resp.body_str(),
            "{\n \"a\\u003cb\": \"x\\u0026y\\u003ez\",\n \"empty\": \"\"\n}"
        );

        assert_eq!(indent_go_json_1("{}"), "{}");
        assert_eq!(indent_go_json_1("[]"), "[]");
        assert_eq!(
            indent_go_json_1(r#"{"a":{},"b":[],"c":[1,{"k":"v"}]}"#),
            "{\n \"a\": {},\n \"b\": [],\n \"c\": [\n  1,\n  {\n   \"k\": \"v\"\n  }\n ]\n}"
        );

        // Genuine UTF-8 U+FFFD must remain literal UTF-8 (Go only emits `\ufffd` for invalid UTF-8 bytes).
        let fffd_resp = write_data(&"a\u{FFFD}b");
        assert_eq!(fffd_resp.status, 200);
        assert_eq!(fffd_resp.body_str(), "\"a\u{FFFD}b\"");
    }

    #[test]
    fn write_error_has_no_trailing_newline() {
        let resp = write_error("illegal argument");
        assert_eq!(resp.status, 400);
        assert_eq!(resp.header(HEADER_CONTENT_TYPE), Some(CONTENT_TYPE_TEXT));
        assert_eq!(resp.body_str(), "illegal argument");
    }

    #[test]
    fn parse_form_precedence_body_over_query() {
        let params = parse_form_params(
            Some("log_level=warn&a=1"),
            Some("application/x-www-form-urlencoded; charset=utf-8"),
            b"log_level=debug&b=hello+world",
        )
        .unwrap();
        assert_eq!(form_get(&params, "log_level"), "debug");
        assert_eq!(form_get(&params, "a"), "1");
        assert_eq!(form_get(&params, "b"), "hello world");

        // Non-form Content-Type leaves POST body unread (matching Go req.ParseForm).
        let json_params =
            parse_form_params(Some("a=1"), Some("application/json"), br#"{"pct":"100%"}"#).unwrap();
        assert_eq!(form_get(&json_params, "a"), "1");

        // Semicolon separator is rejected like Go url.ParseQuery.
        assert!(parse_form_params(Some("a=1;b=2"), None, b"").is_err());

        // Lossy helpers keep valid parameters even when another pair is malformed (`x=%zz` or `;`),
        // matching Go `req.FormValue` / `req.URL.Query()`.
        let partial = parse_query_values(Some("table_id=42&x=%zz&a;b&limit=5"));
        assert_eq!(form_get(&partial, "table_id"), "42");
        assert_eq!(form_get(&partial, "limit"), "5");
        assert_eq!(form_get(&partial, "x"), "");
        let partial_form = parse_form_values(
            Some("limit=1&x=%zz"),
            Some("application/x-www-form-urlencoded"),
            b"bad=%zz&k=ok",
        );
        assert_eq!(form_get(&partial_form, "k"), "ok");
        assert_eq!(form_get(&partial_form, "limit"), "1");
    }

    #[test]
    fn percent_decode_form_invalid_multibyte_escape_does_not_panic() {
        assert!(percent_decode_form("%中").is_err());
        assert!(percent_decode_form("%aé").is_err());
        assert!(percent_decode_form("%").is_err());
        assert!(percent_decode_form("%a").is_err());
    }

    #[test]
    fn canonical_path_redirect_matches_go_serve_mux() {
        // Canonical paths return None (no redirect).
        for clean in [
            "/",
            "/status",
            "/info/all",
            "/debug/pprof/",
            "/optimize_trace/dump/foo%20bar.zip",
        ] {
            assert!(
                canonical_path_redirect("GET", clean, None).is_none(),
                "{clean}"
            );
        }
        assert!(canonical_path_redirect("CONNECT", "//status", None).is_none());

        // GET non-canonical paths -> 301 + Location + text/html + Go HTML link body with \n\n.
        let r = canonical_path_redirect("GET", "//status", None).unwrap();
        assert_eq!(r.status, 301);
        assert_eq!(r.header("Location"), Some("/status"));
        assert_eq!(r.header(HEADER_CONTENT_TYPE), Some(CONTENT_TYPE_HTML));
        assert_eq!(
            r.body_str(),
            "<a href=\"/status\">Moved Permanently</a>.\n\n"
        );

        let r2 = canonical_path_redirect("GET", "/./status", Some("a=1&b=2")).unwrap();
        assert_eq!(r2.status, 301);
        assert_eq!(r2.header("Location"), Some("/status?a=1&b=2"));
        assert_eq!(
            r2.body_str(),
            "<a href=\"/status?a=1&amp;b=2\">Moved Permanently</a>.\n\n"
        );

        let r3 = canonical_path_redirect("GET", "/optimize_trace/dump/..%2Fx", None).unwrap();
        assert_eq!(r3.status, 301);
        assert_eq!(r3.header("Location"), Some("/optimize_trace/x"));
        assert_eq!(r3.header(HEADER_CONTENT_TYPE), None);
        assert!(r3.body.is_empty());

        // Go url.URL.String() re-escapes using encodePath (including `%` -> `%25` and `()` -> `%28`/`%29`).
        let r_pct = canonical_path_redirect("GET", "//t%20x", None).unwrap();
        assert_eq!(r_pct.status, 301);
        assert_eq!(r_pct.header("Location"), Some("/t%2520x"));
        assert_eq!(
            r_pct.body_str(),
            "<a href=\"/t%2520x\">Moved Permanently</a>.\n\n"
        );

        let r_paren = canonical_path_redirect("GET", "//t(x)", None).unwrap();
        assert_eq!(r_paren.status, 301);
        assert_eq!(r_paren.header("Location"), Some("/t%28x%29"));
        assert_eq!(
            r_paren.body_str(),
            "<a href=\"/t%28x%29\">Moved Permanently</a>.\n\n"
        );

        // POST -> 301 + Location + no Content-Type + empty body.
        let r_post = canonical_path_redirect("POST", "//upgrade/show", None).unwrap();
        assert_eq!(r_post.status, 301);
        assert_eq!(r_post.header("Location"), Some("/upgrade/show"));
        assert_eq!(r_post.header(HEADER_CONTENT_TYPE), None);
        assert!(r_post.body.is_empty());

        // HEAD -> 301 + Location + text/html + empty body.
        let r_head = canonical_path_redirect("HEAD", "//info/all", None).unwrap();
        assert_eq!(r_head.status, 301);
        assert_eq!(r_head.header("Location"), Some("/info/all"));
        assert_eq!(r_head.header(HEADER_CONTENT_TYPE), Some(CONTENT_TYPE_HTML));
        assert!(r_head.body.is_empty());
    }
}
