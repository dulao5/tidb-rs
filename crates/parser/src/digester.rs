//! go-file: pkg/parser/digester.go
//!
//! SQL normalization for log redaction (`Normalize`, `NormalizeKeepHint`) and the SQL / plan
//! digests (`Digest`, `NormalizeDigest`, `DigestNormalized`). The pooled `sqlDigester` is not
//! kept: its buffer and hasher are locals of each call.

// Pooled `sqlDigester` wrappers and `tokenDeque` ring-buffer methods are inlined into
// top-level functions and `Vec<NormTok>` (M-POOL), and single-token predicates are matched
// inline on `TokKind` inside `normalize_bytes_inner` / `reduce_lit`.
// go-exception: M-POOL sqlDigester.doDigest (inlined into digest_hash; no sync.Pool digester)
// go-exception: M-POOL sqlDigester.doDigestNormalized (inlined into digest_normalized; no sync.Pool digester)
// go-exception: M-POOL sqlDigester.doNormalize (inlined into normalize_bytes / normalize_keep_hint_bytes; no sync.Pool digester)
// go-exception: M-POOL sqlDigester.doNormalizeDigest (inlined into normalize_digest; no sync.Pool digester)
// go-exception: M-POOL sqlDigester.doNormalizeDigestForBinding (inlined into normalize_digest_for_binding; no sync.Pool digester)
// go-exception: M-POOL sqlDigester.doNormalizeForBinding (inlined into normalize_for_binding_bytes; no sync.Pool digester)
// go-exception: M-POOL tokenDeque.reset (replaced by Vec<NormTok> allocation/clear)
// go-exception: M-POOL tokenDeque.pushBack (replaced by Vec::push)
// go-exception: M-POOL tokenDeque.popBack (replaced by Vec::pop)
// go-exception: M-POOL tokenDeque.back (replaced by Vec::last / slice indexing)
// go-exception: D02.2-inline sqlDigester.isComma (matched inline on token lit ",")
// go-exception: D02.2-inline sqlDigester.isLeftParen (matched inline on token lit "(")
// go-exception: D02.2-inline sqlDigester.isRightParen (matched inline on token lit ")")
// go-exception: D02.2-inline sqlDigester.isInKeyword (matched inline on TokKind::Other && lit == "in")
// go-exception: D02.2-inline sqlDigester.isRowKeyword (matched inline on TokKind::Other && lit == "row")
// go-exception: D02.2-inline sqlDigester.isStarParam (matched inline on curr.lit == "*" after "(")
// go-exception: D02.2-inline sqlDigester.reduceOptimizerHint (inlined in normalize_bytes_inner !keep_hint branch)
// go-exception: D02.2-inline sqlDigester.replaceSingleLiteralWithInList (inlined in reduce_in_list_with_single_literal)

use sha2::{Digest as _, Sha256};

use crate::lexer::{Ids, Lexer, TokenTable};

/// Digest stores the fixed length hash value.
///
/// Go's `*Digest` is a pointer whose `nil` means "no digest"; here that is `Option<Digest>`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Digest {
    b: Vec<u8>,
    str: String,
}

/// NewDigest returns a new digest.
// go: NewDigest L1
pub fn new_digest(b: Vec<u8>) -> Digest {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut str = String::with_capacity(b.len() * 2);
    for x in &b {
        str.push(char::from(HEX[usize::from(x >> 4)]));
        str.push(char::from(HEX[usize::from(x & 0xf)]));
    }
    Digest { b, str }
}

impl Digest {
    /// String returns the digest hex string.
    // go: Digest.String L1
    pub fn string(&self) -> &str {
        &self.str
    }

    /// Bytes returns the digest byte slice.
    // go: Digest.Bytes L1
    pub fn bytes(&self) -> &[u8] {
        &self.b
    }
}

/// DigestHash generates the digest of a SQL statement (logically consistent with
/// [`normalize_digest`], returning only the digest).
// go: DigestHash L2 (no digester pool: doDigest is inlined)
pub fn digest_hash(sql: &str) -> Digest {
    digest_hash_bytes(sql.as_bytes())
}

/// Raw-byte entry point for [`digest_hash`], matching Go `parser.DigestHash(sql)` on arbitrary
/// wire bytes.
// glue: raw-byte entry point of DigestHash
pub fn digest_hash_bytes(sql: &[u8]) -> Digest {
    let normalized = normalize_bytes(sql, "ON", crate::token_table());
    new_digest(Sha256::digest(normalized.as_bytes()).to_vec())
}

/// DigestNormalized generates the digest of a normalized sql.
/// it will generate a hash on a normalized sql.
/// Normalize + DigestNormalized equals to NormalizeDigest.
// go: DigestNormalized L2 (no digester pool: doDigestNormalized is inlined)
pub fn digest_normalized(normalized: &str) -> Digest {
    new_digest(Sha256::digest(normalized.as_bytes()).to_vec())
}

/// NormalizeDigest combines Normalize and DigestNormalized into one method.
// go: NormalizeDigest L2 (no digester pool: doNormalizeDigest is inlined; normalize is normalize_bytes with redact ON)
pub fn normalize_digest(sql: &str) -> (String, Digest) {
    let normalized = normalize_bytes(sql.as_bytes(), "ON", crate::token_table());
    let digest = new_digest(Sha256::digest(normalized.as_bytes()).to_vec());
    (normalized, digest)
}

/// NormalizeDigestForBinding combines Normalize and DigestNormalized into one method with
/// additional SQL-binding rules (`IN (?)` -> `IN (...)`, `IN (ROW(...))` -> `IN (...)`).
// go: NormalizeDigestForBinding L2 (no digester pool: doNormalizeDigestForBinding is inlined)
pub fn normalize_digest_for_binding(sql: &str) -> (String, Digest) {
    let normalized = normalize_for_binding_bytes(sql.as_bytes(), false, crate::token_table());
    let digest = new_digest(Sha256::digest(normalized.as_bytes()).to_vec());
    (normalized, digest)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TokKind {
    GenericSymbol,
    GenericSymbolList,
    SingleAt,
    UnderscoreCs,
    Identifier,
    /// Go's `quotedIdentifier` (a backquoted name): the digester's raw `scan` keeps it apart
    /// from `identifier`, so `` `null` `` is not a literal.
    QuotedIdentifier,
    IntLit,
    OtherNumLit,
    StringLit,
    BitLit,
    ParamMarker,
    Null,
    HintComment,
    Other,
}

struct NormTok {
    kind: TokKind,
    lit: String,
}

/// Normalize raw SQL bytes for redacted logging (matching Go `parser.Normalize(sql, redact)`
/// on arbitrary non-UTF-8 wire bytes, using default UTF-8 tokenization).
///
/// - When `redact` is `""` or `"OFF"`, returns `sql` decoded via per-byte `U+FFFD` replacement.
/// - When `redact` is `"ON"`, lowercases keywords/identifiers, quotes identifiers in backticks,
///   replaces literals with `?` (and collapses lists to `...`), strips optimizer hints.
/// - When `redact` is `"MARKER"`, wraps literals in `‹...›` (doubling inner `‹`/`›`) instead of
///   replacing them with `?`.
// go: pkg/parser/digester.go Normalize L2 (raw-byte entry point)
pub fn normalize_bytes(sql: &[u8], redact: &str, tt: &TokenTable) -> String {
    if redact.is_empty() || redact == "OFF" {
        return match std::str::from_utf8(sql) {
            Ok(s) => s.to_owned(),
            Err(_) => crate::go_utf8_replace_per_byte(sql),
        };
    }
    normalize_bytes_inner(sql, redact, false, false, tt)
}

/// Normalize raw SQL bytes while keeping optimizer hints (`/*+ ... */`,
/// `FORCE/USE/IGNORE INDEX(...)`, `STRAIGHT_JOIN`), matching Go `parser.NormalizeKeepHint(sql)`
/// on arbitrary non-UTF-8 wire bytes.
// go: NormalizeKeepHint L2 (no digester pool: doNormalize is inlined; raw-byte entry point)
pub fn normalize_keep_hint_bytes(sql: &[u8], tt: &TokenTable) -> String {
    normalize_bytes_inner(sql, "ON", true, false, tt)
}

/// Normalize raw SQL bytes with SQL-binding rules (`IN (?)` -> `IN (...)`,
/// `IN (ROW(...))` -> `IN (...)`), matching Go `parser.NormalizeForBinding(sql, keepHint)`.
// go: NormalizeForBinding L2 (no digester pool: doNormalizeForBinding is inlined; raw-byte entry point)
pub fn normalize_for_binding_bytes(sql: &[u8], keep_hint: bool, tt: &TokenTable) -> String {
    normalize_bytes_inner(sql, "ON", keep_hint, true, tt)
}

// go: sqlDigester.normalize L2 (lexer-based normalize shared by Normalize / NormalizeKeepHint / NormalizeDigest / NormalizeDigestForBinding)
fn normalize_bytes_inner(
    sql: &[u8],
    redact: &str,
    keep_hint: bool,
    for_binding: bool,
    tt: &TokenTable,
) -> String {
    let ids = tt.ids();
    let mut lexer = Lexer::new_digester(tt, sql);
    lexer.set_keep_hint(keep_hint);
    let raw = lexer.tokenize_raw_lossy();
    let mut tokens: Vec<NormTok> = Vec::with_capacity(raw.len());

    let mut idx = 0;
    while idx < raw.len() {
        let tok = raw[idx];
        // Ignore a single trailing semicolon at the very end of the SQL (digester.go:230).
        if tok.start + 1 == sql.len() && &sql[tok.start..tok.end] == b";" {
            break;
        }
        let raw_bytes = &sql[tok.start..tok.end];
        let raw_slice = match std::str::from_utf8(raw_bytes) {
            Ok(s) => std::borrow::Cow::Borrowed(s),
            Err(_) => std::borrow::Cow::Owned(crate::go_utf8_replace_per_byte(raw_bytes)),
        };
        let mut kind = classify(tok.id, ids);
        let lit = if tok.id == ids.single_at || tok.id == ids.double_at {
            at_ident_lit(&raw_slice).to_lowercase()
        } else if kind == TokKind::Identifier
            && raw_slice.starts_with('`')
            && raw_slice.ends_with('`')
            && raw_slice.len() >= 2
        {
            kind = TokKind::QuotedIdentifier;
            raw_slice[1..raw_slice.len() - 1]
                .replace("``", "`")
                .to_lowercase()
        } else if kind == TokKind::StringLit {
            unquote_sql_string(&raw_slice).to_lowercase()
        } else {
            raw_slice.to_lowercase()
        };

        let mut curr = NormTok { kind, lit };

        // Strip optimizer hints only when !keep_hint (digester.go:235):
        // /*+ ... */, force/use/ignore index(...), straight_join -> join.
        if !keep_hint {
            if curr.kind == TokKind::HintComment {
                idx += 1;
                continue;
            }
            if curr.lit == "index"
                && let Some(prev) = tokens.last()
                && matches!(prev.lit.as_str(), "force" | "use" | "ignore")
            {
                let mut j = idx + 1;
                let mut found = false;
                while j < raw.len() {
                    if &sql[raw[j].start..raw[j].end] == b")" {
                        found = true;
                        break;
                    }
                    j += 1;
                }
                if found {
                    tokens.pop();
                    idx = j + 1;
                    continue;
                }
            }
            if curr.lit == "straight_join" {
                curr.lit = "join".to_owned();
            }
        }

        reduce_lit(&mut tokens, &mut curr, redact, for_binding);
        if for_binding {
            // Apply binding matching specific rules: IN (?) => IN (...), IN (ROW(...)) => IN (...).
            reduce_in_list_with_single_literal(&mut tokens, &curr);
            reduce_in_row_list_with_single_literal(&mut tokens, &curr);
        }
        tokens.push(curr);
        idx += 1;
    }

    let mut out = String::with_capacity(sql.len() + 16);
    for (i, t) in tokens.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        match t.kind {
            TokKind::SingleAt => {
                out.push('@');
                out.push_str(&t.lit);
            }
            TokKind::UnderscoreCs => out.push_str("(_charset)"),
            TokKind::Identifier | TokKind::QuotedIdentifier => {
                out.push('`');
                out.push_str(&t.lit);
                out.push('`');
            }
            _ => out.push_str(&t.lit),
        }
    }
    out
}

// go-part: Normalize (Go token kinds of the lexer-based Normalize, part of the lexer-based L2 Normalize)
fn classify(id: u32, ids: Ids) -> TokKind {
    if id == ids.identifier {
        TokKind::Identifier
    } else if id == ids.single_at {
        TokKind::SingleAt
    } else if id == ids.underscore_cs {
        TokKind::UnderscoreCs
    } else if id == ids.int_lit {
        TokKind::IntLit
    } else if id == ids.dec_lit || id == ids.float_lit || id == ids.hex_lit {
        TokKind::OtherNumLit
    } else if id == ids.string_lit {
        TokKind::StringLit
    } else if id == ids.bit_lit {
        TokKind::BitLit
    } else if id == ids.param_marker {
        TokKind::ParamMarker
    } else if id == ids.null {
        TokKind::Null
    } else if id == ids.hint_comment {
        TokKind::HintComment
    } else {
        TokKind::Other
    }
}

/// Strip outer SQL quotes `'...'` / `"..."` for MARKER mode (Go's scanner produces the unquoted
/// string literal text in `lit`).
// go-part: Normalize (Go the scanner's unquoted string literal, part of the lexer-based L2 Normalize)
/// The `lit` that Go's `startWithAt` (`pkg/parser/lexer.go:641-679`) gives a variable token,
/// which the digester writes: a quoted name is unquoted. For `@x` it is the name after the
/// `@` (the digester writes the `@` back); for `@@[global.|session.|local.]x` it is the raw
/// text, or `"@@" + prefix + name` when the name is quoted (`select @@global.'a'` normalizes to
/// `select @@global.a`).
fn at_ident_lit(raw: &str) -> String {
    let unquote = |name: &str| -> Option<String> {
        let b = name.as_bytes();
        if b.len() >= 2 && b[0] == b'`' && b[b.len() - 1] == b'`' {
            Some(name[1..name.len() - 1].replace("``", "`"))
        } else if matches!(b.first(), Some(b'\'' | b'"')) {
            Some(unquote_sql_string(name))
        } else {
            None
        }
    };
    if let Some(rest) = raw.strip_prefix("@@") {
        let prefix = ["global.", "session.", "local."]
            .into_iter()
            .find(|p| {
                rest.len() >= p.len()
                    && rest.as_bytes()[..p.len()].eq_ignore_ascii_case(p.as_bytes())
            })
            .unwrap_or("");
        return match unquote(&rest[prefix.len()..]) {
            Some(name) => format!("@@{prefix}{name}"),
            None => raw.to_owned(),
        };
    }
    let name = raw.strip_prefix('@').unwrap_or(raw);
    unquote(name).unwrap_or_else(|| name.to_owned())
}

fn unquote_sql_string(raw: &str) -> String {
    let bytes = raw.as_bytes();
    if bytes.len() < 2 {
        return raw.to_owned();
    }
    let quote = bytes[0];
    if (quote != b'\'' && quote != b'"') || bytes[bytes.len() - 1] != quote {
        return raw.to_owned();
    }
    let inner = &raw[1..raw.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == quote as char && chars.peek() == Some(&(quote as char)) {
            out.push(c);
            let _ = chars.next();
        } else if c == '\\' {
            if let Some(esc) = chars.next() {
                match esc {
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    '0' => out.push('\0'),
                    '\\' => out.push('\\'),
                    '\'' => out.push('\''),
                    '"' => out.push('"'),
                    other => out.push(other),
                }
            } else {
                out.push('\\');
            }
        } else {
            out.push(c);
        }
    }
    out
}

// go: sqlDigester.isNumLit L2 (TokKind predicate)
fn is_num_lit(k: TokKind) -> bool {
    matches!(k, TokKind::IntLit | TokKind::OtherNumLit)
}

// go: sqlDigester.isLit L2 (NormTok predicate)
fn is_lit(t: &NormTok) -> bool {
    is_num_lit(t.kind)
        || matches!(
            t.kind,
            TokKind::StringLit | TokKind::BitLit | TokKind::ParamMarker | TokKind::Null
        )
        || t.lit == "*"
        || (t.kind == TokKind::Identifier && t.lit == "null")
}

// go: sqlDigester.isGenericList L2 (operates on Vec<NormTok> slice)
fn is_generic_list(tokens: &[NormTok]) -> bool {
    let n = tokens.len();
    if n < 2 {
        return false;
    }
    tokens[n - 1].lit == ","
        && matches!(
            tokens[n - 2].kind,
            TokKind::GenericSymbol | TokKind::GenericSymbolList
        )
}

// go: sqlDigester.isGenericListWithCharset L2 (operates on Vec<NormTok> slice)
fn is_generic_list_with_charset(tokens: &[NormTok]) -> usize {
    let n = tokens.len();
    if n < 3 {
        return 0;
    }
    let slice = if n >= 4 {
        &tokens[n - 4..]
    } else {
        &tokens[n - 3..]
    };
    let (to_pop, tail) = if slice.len() == 4 {
        let extra = usize::from(slice[0].kind == TokKind::UnderscoreCs);
        (extra, &slice[1..])
    } else {
        (0, slice)
    };
    if tail[2].kind != TokKind::UnderscoreCs {
        return 0;
    }
    if tail[1].lit != ","
        || !matches!(
            tail[0].kind,
            TokKind::GenericSymbol | TokKind::GenericSymbolList
        )
    {
        return 0;
    }
    to_pop + 3
}

// go: sqlDigester.isGenericLists L2 (operates on Vec<NormTok> slice)
fn is_generic_lists(tokens: &[NormTok]) -> bool {
    let n = tokens.len();
    if n < 4 {
        return false;
    }
    let last4 = &tokens[n - 4..];
    matches!(
        last4[0].kind,
        TokKind::GenericSymbol | TokKind::GenericSymbolList
    ) && last4[1].lit == ")"
        && last4[2].lit == ","
        && last4[3].lit == "("
}

// go: sqlDigester.isPrefixByUnary L2 (operates on Vec<NormTok> slice)
fn is_prefix_by_unary(tokens: &[NormTok], curr_kind: TokKind) -> bool {
    if !is_num_lit(curr_kind) {
        return false;
    }
    let n = tokens.len();
    if n == 0 {
        return false;
    }
    if tokens[n - 1].lit != "-" && tokens[n - 1].lit != "+" {
        return false;
    }
    if n == 1 {
        return true;
    }
    matches!(
        tokens[n - 2].lit.as_str(),
        "(" | "," | "+" | "-" | ">=" | "is" | "<=" | "=" | "<" | ">" | "select"
    )
}

// go: sqlDigester.isOrderOrGroupBy L2 (operates on Vec<NormTok> slice)
fn is_order_or_group_by(tokens: &[NormTok]) -> bool {
    let mut back = 2usize;
    loop {
        if tokens.len() < back {
            return false;
        }
        let slice = &tokens[tokens.len() - back..];
        if slice[1].lit != "," {
            let pair = if slice[1].lit == "(" {
                if tokens.len() < back + 1 {
                    return false;
                }
                &tokens[tokens.len() - (back + 1)..]
            } else {
                slice
            };
            return (pair[0].lit == "order" || pair[0].lit == "group") && pair[1].lit == "by";
        }
        back += 2;
    }
}

// go: sqlDigester.isGenericRowListsWithIn L2 (operates on Vec<NormTok> slice)
fn is_generic_row_lists_with_in(tokens: &[NormTok]) -> bool {
    let n = tokens.len();
    if n < 9 {
        return false;
    }
    let last9 = &tokens[n - 9..];
    last9[0].kind == TokKind::Other
        && last9[0].lit == "in"
        && last9[1].lit == "("
        && last9[2].kind == TokKind::Other
        && last9[2].lit == "row"
        && last9[3].lit == "("
        && matches!(
            last9[4].kind,
            TokKind::GenericSymbol | TokKind::GenericSymbolList
        )
        && last9[5].lit == ")"
        && last9[6].lit == ","
        && last9[7].kind == TokKind::Other
        && last9[7].lit == "row"
        && last9[8].lit == "("
}

// go: sqlDigester.reduceInListWithSingleLiteral L2 (IN (?) => IN (...))
fn reduce_in_list_with_single_literal(tokens: &mut Vec<NormTok>, curr: &NormTok) {
    let n = tokens.len();
    if n < 3 || curr.lit != ")" {
        return;
    }
    let last3 = &tokens[n - 3..];
    if last3[0].kind == TokKind::Other
        && last3[0].lit == "in"
        && last3[1].lit == "("
        && last3[2].kind == TokKind::GenericSymbol
    {
        tokens.pop();
        tokens.push(NormTok {
            kind: TokKind::GenericSymbolList,
            lit: "...".to_owned(),
        });
    }
}

// go: sqlDigester.reduceInRowListWithSingleLiteral L2 (IN (ROW(...)) => IN (...))
fn reduce_in_row_list_with_single_literal(tokens: &mut Vec<NormTok>, curr: &NormTok) {
    let n = tokens.len();
    if n < 6 || curr.lit != ")" {
        return;
    }
    let last6 = &tokens[n - 6..];
    if last6[0].kind == TokKind::Other
        && last6[0].lit == "in"
        && last6[1].lit == "("
        && last6[2].kind == TokKind::Other
        && last6[2].lit == "row"
        && last6[3].lit == "("
        && matches!(
            last6[4].kind,
            TokKind::GenericSymbol | TokKind::GenericSymbolList
        )
        && last6[5].lit == ")"
    {
        tokens.truncate(n - 4);
        tokens.push(NormTok {
            kind: TokKind::GenericSymbolList,
            lit: "...".to_owned(),
        });
    }
}

// go: sqlDigester.reduceLit L2 (operates on Vec<NormTok>)
fn reduce_lit(tokens: &mut Vec<NormTok>, curr: &mut NormTok, redact: &str, for_binding: bool) {
    if !is_lit(curr) {
        return;
    }
    if redact == "MARKER" && !for_binding {
        if curr.lit == "?" || curr.lit == "*" {
            return;
        }
        let mut marked = String::with_capacity(curr.lit.len() + 6);
        marked.push('‹');
        for ch in curr.lit.chars() {
            if ch == '‹' || ch == '›' {
                marked.push(ch);
                marked.push(ch);
            } else {
                marked.push(ch);
            }
        }
        marked.push('›');
        curr.lit = marked;
        return;
    }

    // count(*) => count(?)
    if curr.lit == "*" {
        if tokens.last().is_some_and(|t| t.lit == "(") {
            curr.kind = TokKind::GenericSymbol;
            curr.lit = "?".to_owned();
        }
        return;
    }

    // -x / +x => x
    if is_prefix_by_unary(tokens, curr.kind) {
        tokens.pop();
    }

    // ?, ? => ...
    if is_generic_list(tokens) {
        tokens.truncate(tokens.len() - 2);
        curr.kind = TokKind::GenericSymbolList;
        curr.lit = "...".to_owned();
        return;
    }

    let to_pop = is_generic_list_with_charset(tokens);
    if to_pop != 0 {
        tokens.truncate(tokens.len() - to_pop);
        curr.kind = TokKind::GenericSymbolList;
        curr.lit = "...".to_owned();
        return;
    }

    if is_generic_lists(tokens) {
        tokens.truncate(tokens.len() - 4);
        curr.kind = TokKind::GenericSymbolList;
        curr.lit = "...".to_owned();
        return;
    }

    // IN (ROW(...), ROW(...)) => IN (ROW(...)) -> ultimately IN (...)
    if for_binding && is_generic_row_lists_with_in(tokens) {
        tokens.truncate(tokens.len() - 5);
        curr.kind = TokKind::GenericSymbolList;
        curr.lit = "...".to_owned();
        return;
    }

    // order by 1, 2 => keep integer
    if curr.kind == TokKind::IntLit && is_order_or_group_by(tokens) {
        return;
    }

    curr.kind = TokKind::GenericSymbol;
    curr.lit = "?".to_owned();
}
