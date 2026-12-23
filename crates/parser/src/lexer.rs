//! go-file: pkg/parser/lexer.go
//! go-file: pkg/parser/misc.go
//!
//! Hand-written lexer producing the token stream the LR driver consumes.
//!
//! Mirrors the token classification and per-token `character_set_client` conversion rules of TiDB
//! `pkg/parser/lexer.go` / `misc.go`:
//!   * operates directly on raw `&[u8]` SQL bytes (no whole-payload UTF-8 validation)
//!   * keywords from `tokenMap` (case-insensitive), not when adjacent to '.'
//!   * `btFuncTokenMap` keywords only when followed by '(' (allowing whitespace under `IGNORE_SPACE`)
//!   * `windowFuncTokenMap` keywords only when window functions are enabled
//!   * multi-token fusion: AS OF, MEMBER OF, TO TIMESTAMP <str>, TO TSO <int>,
//!     OPTIONALLY ENCLOSED BY
//!   * `||` -> pipes (under `PIPES_AS_CONCAT`) or pipesAsOr, `NOT` -> not2 (under
//!     `HIGH_NOT_PRECEDENCE`), `"..."` -> identifier (under `ANSI_QUOTES`), `\` in strings
//!     kept literal (under `NO_BACKSLASH_ESCAPES`), `_charset'str'` / N'str' -> underscoreCS
//!   * `/*! ... */`, `/*T![..] ... */` are transparent; `/*+ ... */` -> hintComment after
//!     SELECT/INSERT/REPLACE/UPDATE/DELETE/CREATE/PARTITION, otherwise a comment
//!   * @var / @@[global.|session.|local.]var, numbers (int/dec/float/hex/bit), strings, `quoted`
//!   * `skip_rune(client_enc)` inside quoted strings / identifiers / `@` variables so multi-byte
//!     trail bytes (e.g. GBK `0x5c`/`0x27`/`0x22`/`0x60`) are never misread as escapes or quotes
//!   * per-token `convert2_connection` (string literals) and `convert2_system` (identifiers)
//!     stored in a side-table [`TokenArena`] with lazy `t.invalid` strict `1300` tokens.
use std::collections::{HashMap, HashSet};

use tidb_base::mysql::SQLMode;

use crate::ParseOptions;
use crate::ctx::{Diagnostic, ScanPos};
use crate::gocharset::encoding::{Encoding, EncodingTpUTF8, OpDecodeReplace, OpReplaceNoErr};
use crate::keywords_gen::{BUILTIN_FUNCS, HINTED_TOKENS, KEYWORDS, WINDOW_FUNCS};
use crate::token_map::TOKEN_IDS;

/// Go `maxParenthesesDepth` (`pkg/parser/lexer.go`): the deepest nesting of parentheses the
/// scanner accepts, in SQL ([`Lexer::update_parentheses_depth`]) and in optimizer hints.
// glue: Go maxParenthesesDepth constant (pkg/parser/lexer.go)
pub(crate) const MAX_PARENTHESES_DEPTH: usize = 10000;

// Pre-marker clean-room Rust lexer (`D02.2` closed with 0 stubs): only functions with a
// direct 1:1 correspondence carry `// go:`; the remaining Go scanner/reader/token-map
// helpers of `pkg/parser/lexer.go` and `pkg/parser/misc.go` are superseded by the
// table-driven Rust lexer and `keywords_gen.rs`.
// go-exception: D02.2-cleanroom Scanner.Errors (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.reset (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.stmtText (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.Errorf (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.AppendError (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.AppendWarn (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.getNextToken (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.getNextTwoTokens (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.Lex (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.LexLiteral (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.SetSQLMode (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.GetSQLMode (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.EnableWindowFunc (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.InheritScanner (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom NewScanner (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.handleIdent (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scan (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithXx (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithNn (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithBb (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithSharp (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithDash (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithSlash (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithStar (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithAt (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom scanIdentifier (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom scanIdentifierOrString (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom scanQuotedIdent (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startString (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom lazyBuf.setUseBuf (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom lazyBuf.writeRune (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom lazyBuf.data (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanString (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.handleEscape (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithNumber (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom startWithDot (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanOct (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanHex (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanBit (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanFloat (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanDigits (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.scanVersionDigits (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom newParserDepthLimitError (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom parserDepthLimitError.Error (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom parserDepthLimitError.Cause (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom parserDepthLimitError.Unwrap (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isParserDepthLimitError (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.eof (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.peek (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.inc (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.incN (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.readByte (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.pos (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.updatePos (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.data (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.incAsLongAs (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom reader.skipRune (clean-room hand-written Rust lexer in lexer.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isLetter (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isDigit (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isIdentChar (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isIdentExtend (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isInCorrectIdentifierName (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom init (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isUserVarChar (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom initTokenByte (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom initTokenString (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom initTokenFunc (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom isInTokenMap (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)
// go-exception: D02.2-cleanroom Scanner.isTokenIdentifier (clean-room keyword/token tables in lexer.rs + keywords_gen.rs, D02.2 closed with 0 stubs)

#[derive(Debug, Clone)]
pub struct LexError {
    /// Start byte offset of the failing token (Go `Scanner.lastScanOffset` for `near "..."`).
    pub start: usize,
    /// End byte offset where lexing stopped (Go `Scanner.r.pos()` for `line`/`column`).
    pub pos: usize,
    pub msg: String,
    /// True for unterminated `/* ...` block comments, which Go formats via `mysql.ErrParse`
    /// (`near '<up to 80 bytes>' at line <line>`) instead of `Scanner.Errorf`.
    pub is_unterminated_comment: bool,
}

/// ParseErrorWith returns "You have a syntax error near..." error message compatible with mysql.
// go: pkg/parser/yy_parser.go ParseErrorWith L2 (the error is its message: `fmt.Errorf`)
fn parse_error_with(errstr: &[u8], lineno: usize) -> String {
    let limit = tidb_base::mysql::ErrTextLength as usize;
    let errstr = &errstr[..errstr.len().min(limit)];
    // `%-.80s`: at most 80 runes, a no-op after the 80-byte cut above.
    format!(
        "near '{}' at line {lineno}",
        crate::go_utf8_replace_per_byte(errstr)
    )
}

/// Converted token payload stored in [`TokenArena`] when a token cannot use the zero-copy
/// source slice fast path (`Tok::val_idx == u32::MAX`).
#[derive(Debug, Clone)]
pub(crate) enum TokenValue {
    /// Valid UTF-8 string after unquoting and `convert2_connection` / `convert2_system`.
    Str(String),
    /// Non-UTF-8 raw bytes preserved by `utf8mb4` client fast path or `latin1`/`binary` encoding.
    RawBytes(Vec<u8>),
    /// Strict-mode `1300` error attached to a `t.invalid` token; surfaced only if the LR driver
    /// actually inspects/fails on this token (matching Go's pull-based `Lexer.Lex()`).
    InvalidError(Diagnostic),
    /// Lexer error (e.g., unterminated string/comment or stray byte) deferred on a `t.invalid`
    /// token at its exact position so earlier strict `1300` or syntax errors take precedence,
    /// matching Go's pull-based `Scanner.Lex()`.
    LexError(LexError),
}

impl TokenValue {
    fn from_bytes(bytes: Vec<u8>) -> Self {
        match String::from_utf8(bytes) {
            Ok(s) => TokenValue::Str(s),
            Err(e) => TokenValue::RawBytes(e.into_bytes()),
        }
    }
}

/// Side table of converted token values produced during lexing.
#[derive(Debug, Default)]
pub(crate) struct TokenArena {
    values: Vec<TokenValue>,
    pub(crate) has_raw_bytes: bool,
}

impl TokenArena {
    pub(crate) fn push(&mut self, val: TokenValue) -> u32 {
        if matches!(val, TokenValue::RawBytes(_)) {
            self.has_raw_bytes = true;
        }
        let idx = self.values.len() as u32;
        self.values.push(val);
        idx
    }

    #[inline]
    pub(crate) fn get(&self, idx: u32) -> Option<&TokenValue> {
        if idx == u32::MAX {
            None
        } else {
            self.values.get(idx as usize)
        }
    }
}

/// Tokenized output of [`Lexer::tokenize`].
pub(crate) struct TokenStream {
    pub(crate) toks: Vec<Tok>,
    pub(crate) arena: TokenArena,
    pub(crate) warnings: Vec<Diagnostic>,
}

pub struct TokenTable {
    pub by_name: HashMap<&'static str, u32>,
    pub names: HashMap<u32, &'static str>,
    keywords: HashMap<&'static str, u32>,
    builtins: HashMap<&'static str, u32>,
    windows: HashMap<&'static str, u32>,
    hinted: HashSet<u32>,
    t: Ids,
}

/// Frequently used token ids.
#[derive(Clone, Copy)]
pub(crate) struct Ids {
    pub(crate) identifier: u32,
    pub(crate) string_lit: u32,
    pub(crate) int_lit: u32,
    pub(crate) dec_lit: u32,
    pub(crate) float_lit: u32,
    pub(crate) hex_lit: u32,
    pub(crate) bit_lit: u32,
    pub(crate) single_at: u32,
    pub(crate) double_at: u32,
    pub(crate) underscore_cs: u32,
    pub(crate) hint_comment: u32,
    pub(crate) invalid: u32,
    pub(crate) null: u32,
    pub(crate) not: u32,
    pub(crate) not2: u32,
    pub(crate) pipes: u32,
    pub(crate) pipes_as_or: u32,
    pub(crate) andand: u32,
    pub(crate) andnot: u32,
    pub(crate) assignment_eq: u32,
    pub(crate) eq: u32,
    pub(crate) ge: u32,
    pub(crate) le: u32,
    pub(crate) jss: u32,
    pub(crate) juss: u32,
    pub(crate) lsh: u32,
    pub(crate) rsh: u32,
    pub(crate) neq: u32,
    pub(crate) neq_synonym: u32,
    pub(crate) nulleq: u32,
    pub(crate) param_marker: u32,
    // fusion
    as_: u32,
    of: u32,
    member: u32,
    to: u32,
    timestamp_type: u32,
    tso_type: u32,
    optionally: u32,
    enclosed: u32,
    by: u32,
    asof: u32,
    memberof: u32,
    to_timestamp: u32,
    to_tso: u32,
    optionally_enclosed_by: u32,
    // optimizer hint position
    for_kwd: u32,
    binding: u32,
}

impl TokenTable {
    pub fn new() -> Self {
        let by_name: HashMap<&'static str, u32> = TOKEN_IDS.iter().copied().collect();
        let names = by_name.iter().map(|(k, v)| (*v, *k)).collect();
        let id = |n: &str| -> u32 {
            *by_name
                .get(n)
                .unwrap_or_else(|| by_name.get("invalid").expect("invalid token"))
        };
        let map = |tbl: &[(&'static str, &'static str)]| -> HashMap<&'static str, u32> {
            tbl.iter()
                .filter_map(|(k, v)| by_name.get(v).map(|id| (*k, *id)))
                .collect()
        };
        let t = Ids {
            identifier: id("identifier"),
            string_lit: id("stringLit"),
            int_lit: id("intLit"),
            dec_lit: id("decLit"),
            float_lit: id("floatLit"),
            hex_lit: id("hexLit"),
            bit_lit: id("bitLit"),
            single_at: id("singleAtIdentifier"),
            double_at: id("doubleAtIdentifier"),
            underscore_cs: id("underscoreCS"),
            hint_comment: id("hintComment"),
            invalid: id("invalid"),
            null: id("null"),
            not: id("not"),
            not2: id("not2"),
            pipes: id("pipes"),
            pipes_as_or: id("pipesAsOr"),
            andand: id("andand"),
            andnot: id("andnot"),
            assignment_eq: id("assignmentEq"),
            eq: id("eq"),
            ge: id("ge"),
            le: id("le"),
            jss: id("jss"),
            juss: id("juss"),
            lsh: id("lsh"),
            rsh: id("rsh"),
            neq: id("neq"),
            neq_synonym: id("neqSynonym"),
            nulleq: id("nulleq"),
            param_marker: id("paramMarker"),
            as_: id("as"),
            of: id("of"),
            member: id("member"),
            to: id("to"),
            timestamp_type: id("timestampType"),
            tso_type: id("tsoType"),
            optionally: id("optionally"),
            enclosed: id("enclosed"),
            by: id("by"),
            asof: id("asof"),
            memberof: id("memberof"),
            to_timestamp: id("toTimestamp"),
            to_tso: id("toTSO"),
            optionally_enclosed_by: id("optionallyEnclosedBy"),
            for_kwd: id("forKwd"),
            binding: id("binding"),
        };
        let hinted = HINTED_TOKENS
            .iter()
            .filter_map(|n| by_name.get(n).copied())
            .collect();
        TokenTable {
            keywords: map(KEYWORDS),
            builtins: map(BUILTIN_FUNCS),
            windows: map(WINDOW_FUNCS),
            hinted,
            by_name,
            names,
            t,
        }
    }

    pub fn name(&self, id: u32) -> &'static str {
        self.names.get(&id).copied().unwrap_or("?")
    }

    pub(crate) fn ids(&self) -> Ids {
        self.t
    }
}

impl Default for TokenTable {
    fn default() -> Self {
        Self::new()
    }
}

/// One token: grammar terminal id, byte range in the source, and optional [`TokenArena`] index.
#[derive(Clone, Copy, Debug)]
pub struct Tok {
    pub id: u32,
    pub start: usize,
    pub end: usize,
    /// Index into [`TokenArena`], or `u32::MAX` for the zero-copy source slice fast path.
    pub val_idx: u32,
}

fn is_ident_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80
}

/// Go `Scanner.scanFeatureIDs` (`pkg/parser/lexer.go:995-1037`) on the bytes after `/*T!`: the
/// feature IDs of a well-formed list `[id1,id2,...]` and the number of bytes the list takes,
/// or `None` for anything else (Go returns nil and puts the reader back after `/*T!`).
// go: pkg/parser/lexer.go Scanner.scanFeatureIDs L2 (a function of the remaining bytes, shared by the SQL and the hint scanner)
pub(crate) fn scan_feature_ids(s: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    const INIT: u8 = 0;
    const EXPECT_CHAR: u8 = 1;
    const OBTAIN_CHAR: u8 = 2;
    let mut state = INIT;
    let mut b = Vec::new();
    let mut feature_ids = Vec::new();
    for (i, &ch) in s.iter().enumerate() {
        match state {
            INIT if ch == b'[' => state = EXPECT_CHAR,
            EXPECT_CHAR if is_ident_char(ch) => {
                b.push(ch);
                state = OBTAIN_CHAR;
            }
            OBTAIN_CHAR if is_ident_char(ch) => b.push(ch),
            OBTAIN_CHAR if ch == b',' => {
                feature_ids.push(std::mem::take(&mut b));
                state = EXPECT_CHAR;
            }
            OBTAIN_CHAR if ch == b']' => {
                feature_ids.push(b);
                return Some((feature_ids, i + 1));
            }
            _ => return None,
        }
    }
    None
}

fn is_user_var_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c == b'.' || c >= 0x80
}

/// Go's `unicode.IsSpace(rune(b))` on one byte, as the lexer calls it in `Scanner.skipWhitespace`
/// (whitespace between tokens and, under `IGNORE_SPACE`, between a builtin function name and
/// `(` in `Scanner.isTokenIdentifier`) and after `--` in `startWithDash`. A byte converted to a rune
/// is at most U+00FF, so only `IsSpace`'s Latin-1 branch applies: `\t`, `\n`, `\v`, `\f`, `\r`,
/// `' '`, 0x85 (NEL) and 0xA0 (NBSP). The UTF-8 encodings of U+0085 / U+00A0 (`C2 85`, `C2 A0`)
/// are therefore not whitespace here, exactly as in Go. (The name predates 0x85 / 0xA0 and is kept
/// so the call sites stay unchanged.)
// go: pkg/parser/lexer.go Scanner.skipWhitespace L1
fn is_go_ascii_space(c: u8) -> bool {
    matches!(c, b'\t' | b'\n' | 0x0b | 0x0c | b'\r' | b' ' | 0x85 | 0xa0)
}

/// Unquote a quoted MySQL string literal (`'...'` / `"..."`) directly on raw bytes, using
/// `client_enc.mb_len` to protect multi-byte trail bytes (e.g. GBK `0x5c`/`0x27`/`0x22`) from
/// being misread as backslash escapes or closing quotes (Go `pkg/parser/lexer.go` `scanString`).
// go-part: pkg/parser/lexer.go Scanner.scanString L1
pub(crate) fn unquote_string_bytes(
    raw: &[u8],
    no_backslash_escapes: bool,
    client_enc: Encoding,
) -> Vec<u8> {
    if raw.len() < 2 {
        return raw.to_vec();
    }
    let q = raw[0];
    let body = &raw[1..raw.len() - 1];
    let mut out = Vec::with_capacity(body.len());
    let mut i = 0usize;
    while i < body.len() {
        let c = body[i];
        if c > 0x7f {
            let n = client_enc.mb_len(&body[i..]);
            if n > 0 {
                let end = (i + n as usize).min(body.len());
                out.extend_from_slice(&body[i..end]);
                i = end;
                continue;
            }
        }
        if c == b'\\' && !no_backslash_escapes {
            i += 1;
            if i < body.len() {
                match body[i] {
                    b'n' => out.push(b'\n'),
                    b't' => out.push(b'\t'),
                    b'r' => out.push(b'\r'),
                    b'0' => out.push(0),
                    b'b' => out.push(0x08),
                    b'Z' => out.push(0x1a),
                    b'%' => out.extend_from_slice(b"\\%"),
                    b'_' => out.extend_from_slice(b"\\_"),
                    other => out.push(other),
                }
                i += 1;
            }
        } else if c == q && body.get(i + 1) == Some(&q) {
            out.push(q);
            i += 2;
        } else {
            out.push(c);
            i += 1;
        }
    }
    out
}

/// Unquote a backtick-quoted identifier (`` `...` ``) directly on raw bytes, using
/// `client_enc.mb_len` to protect multi-byte trail bytes (e.g. GBK `0x60`) from being misread
/// as closing backticks (Go `pkg/parser/lexer.go` `scanQuotedIdent`).
// go-part: pkg/parser/lexer.go Scanner.scanQuotedIdent L1
pub(crate) fn unquote_ident_bytes(raw: &[u8], client_enc: Encoding) -> Vec<u8> {
    if raw.len() < 2 || raw[0] != b'`' {
        return raw.to_vec();
    }
    let body = &raw[1..raw.len() - 1];
    let mut out = Vec::with_capacity(body.len());
    let mut i = 0usize;
    while i < body.len() {
        let c = body[i];
        if c > 0x7f {
            let n = client_enc.mb_len(&body[i..]);
            if n > 0 {
                let end = (i + n as usize).min(body.len());
                out.extend_from_slice(&body[i..end]);
                i = end;
                continue;
            }
        }
        if c == b'`' && body.get(i + 1) == Some(&b'`') {
            out.push(b'`');
            i += 2;
        } else {
            out.push(c);
            i += 1;
        }
    }
    out
}

/// Unquote a token's raw bytes according to its leading delimiter (`` ` ``, `'`, `"`, or bare).
pub(crate) fn unquote_token_bytes(
    raw: &[u8],
    no_backslash_escapes: bool,
    client_enc: Encoding,
) -> Vec<u8> {
    if raw.len() >= 2 && raw[0] == b'`' {
        unquote_ident_bytes(raw, client_enc)
    } else if raw.len() >= 2 && (raw[0] == b'\'' || raw[0] == b'"') {
        unquote_string_bytes(raw, no_backslash_escapes, client_enc)
    } else {
        raw.to_vec()
    }
}

pub struct Lexer<'a> {
    tt: &'a TokenTable,
    s: &'a [u8],
    p: usize,
    in_bang: bool,
    keep_hint: bool,
    pub window_funcs: bool,
    sql_mode: SQLMode,
    client_enc: Encoding,
    conn_enc: Encoding,
    convert_tokens: bool,
    out: Vec<Tok>,
    arena: TokenArena,
    warnings: Vec<Diagnostic>,
    upper: String,
}

impl<'a> Lexer<'a> {
    pub fn new_bytes(tt: &'a TokenTable, s: &'a [u8], opts: &ParseOptions) -> Self {
        Lexer {
            tt,
            s,
            p: 0,
            in_bang: false,
            keep_hint: false,
            window_funcs: opts.window_functions,
            sql_mode: opts.sql_mode,
            client_enc: crate::resolve_parse_encoding(opts.charset_client),
            conn_enc: crate::resolve_parse_encoding(opts.charset_connection),
            convert_tokens: true,
            out: Vec::with_capacity(s.len() / 3),
            arena: TokenArena::default(),
            warnings: Vec::new(),
            upper: String::new(),
        }
    }

    /// The lexer of Go's `sqlDigester` (`pkg/parser/digester.go:143`, `NewScanner("")`): its
    /// `supportWindowFunc` is never set, so `windowFuncTokenMap` words (`over`, `rank`,
    /// `row_number`, `window`, ...) stay identifiers and are written back-quoted in the digest.
    pub fn new_digester(tt: &'a TokenTable, s: &'a [u8]) -> Self {
        Lexer {
            tt,
            s,
            p: 0,
            in_bang: false,
            keep_hint: false,
            window_funcs: false,
            sql_mode: SQLMode(0),
            client_enc: Encoding::UTF8,
            conn_enc: Encoding::UTF8,
            convert_tokens: false,
            out: Vec::with_capacity(s.len() / 3),
            arena: TokenArena::default(),
            warnings: Vec::new(),
            upper: String::new(),
        }
    }

    /// setKeepHint sets the `keepHint` flag when normalizing (`NormalizeKeepHint`).
    // go: pkg/parser/lexer.go Scanner.setKeepHint L1
    pub(crate) fn set_keep_hint(&mut self, val: bool) {
        self.keep_hint = val;
    }

    fn peek(&self) -> u8 {
        *self.s.get(self.p).unwrap_or(&0)
    }
    fn peek_at(&self, k: usize) -> u8 {
        *self.s.get(self.p + k).unwrap_or(&0)
    }
    fn push(&mut self, id: u32, start: usize) {
        self.out.push(Tok {
            id,
            start,
            end: self.p,
            val_idx: u32::MAX,
        });
    }
    fn push_val(&mut self, id: u32, start: usize, val: TokenValue) {
        let val_idx = self.arena.push(val);
        self.out.push(Tok {
            id,
            start,
            end: self.p,
            val_idx,
        });
    }
    fn err_at(&self, start: usize, msg: &str) -> LexError {
        LexError {
            start,
            pos: self.p,
            msg: msg.to_string(),
            is_unterminated_comment: false,
        }
    }

    pub(crate) fn tokenize(mut self) -> TokenStream {
        if let Err(e) = self.tokenize_inner() {
            let pos = e.pos;
            let val_idx = self.arena.push(TokenValue::LexError(e));
            self.out.push(Tok {
                id: self.tt.t.invalid,
                start: pos,
                end: pos,
                val_idx,
            });
        }
        let mut toks = self.fuse();
        self.update_parentheses_depth(&mut toks);
        let arena = std::mem::take(&mut self.arena);
        let warnings = std::mem::take(&mut self.warnings);
        TokenStream {
            toks,
            arena,
            warnings,
        }
    }

    /// Tokenize without multi-token fusion and stop cleanly on any lex error, returning all
    /// tokens scanned before the error (for `digester::normalize_bytes`, matching Go `sqlDigester`).
    ///
    /// On an unterminated block comment, Go's `startWithSlash` returns `(tok=0, pos=start, lit="")`
    /// rather than `invalid`, so `sqlDigester.normalize` appends one empty token before stopping
    /// at EOF; push a zero-length sentinel token so the output matches Go byte for byte.
    pub(crate) fn tokenize_raw_lossy(mut self) -> Vec<Tok> {
        if let Err(e) = self.tokenize_inner()
            && e.is_unterminated_comment
        {
            self.out.push(Tok {
                id: u32::MAX,
                start: e.start,
                end: e.start,
                val_idx: u32::MAX,
            });
        }
        self.out
    }

    /// Per-token `convert2Connection` (`pkg/parser/lexer.go:172-190`).
    // go: pkg/parser/lexer.go Scanner.convert2Connection L1
    fn push_string_lit(&mut self, start: usize) {
        let t = self.tt.t;
        let raw = &self.s[start..self.p];
        if !self.convert_tokens || raw.is_ascii() {
            // Pure-ASCII string literals are identical across UTF8/GBK/Latin1/Bin/ASCII.
            self.push(t.string_lit, start);
            return;
        }
        let unquoted = unquote_string_bytes(
            raw,
            self.sql_mode.has_no_backslash_escapes_mode(),
            self.client_enc,
        );
        // Step 1: UTF-8 client fast path (Go `mysql.IsUTF8Charset(s.client.Name())` -> no-op).
        if self.client_enc.tp() == EncodingTpUTF8 {
            self.push_val(t.string_lit, start, TokenValue::from_bytes(unquoted));
            return;
        }
        // Step 2: client decoding via OpDecodeReplace.
        let (decoded, res) = self.client_enc.transform(&unquoted, OpDecodeReplace);
        if let Err(e) = res {
            let sql_err = tidb_base::terror::to_sql_error(&e);
            let diag = Diagnostic {
                msg: String::from_utf8_lossy(&sql_err.message).into_owned(),
                pos: start,
                code: sql_err.code,
                scan: None,
                raw_msg: None,
                class: tidb_base::terror::ClassParser,
            };
            if self.sql_mode.has_strict_mode() && self.client_enc.tp() == self.conn_enc.tp() {
                // Lazy strict 1300: emit `t.invalid` with attached diagnostic; the LR driver
                // raises it only if parsing actually reaches this token.
                self.push_val(t.invalid, start, TokenValue::InvalidError(diag));
                return;
            }
            self.warnings.push(diag);
        }
        // Step 3: cross-charset connection replacement (OpReplaceNoErr, silent).
        let final_bytes: Vec<u8> = if self.client_enc.tp() != self.conn_enc.tp() {
            let (conn_bytes, _) = self.conn_enc.transform(&decoded, OpReplaceNoErr);
            conn_bytes.into_owned()
        } else {
            decoded.into_owned()
        };
        self.push_val(t.string_lit, start, TokenValue::from_bytes(final_bytes));
    }

    /// Per-token `convert2System` (`pkg/parser/lexer.go:162-169`), used for `identifier`,
    /// `quotedIdentifier`, and `ANSI_QUOTES` double-quoted identifiers.
    // go: pkg/parser/lexer.go Scanner.convert2System L1
    fn push_identifier(&mut self, start: usize, quoted: QuotedKind) {
        let t = self.tt.t;
        let raw = &self.s[start..self.p];
        if !self.convert_tokens || raw.is_ascii() {
            self.push(t.identifier, start);
            return;
        }
        let unquoted = match quoted {
            QuotedKind::Bare => raw.to_vec(),
            QuotedKind::Backtick => unquote_ident_bytes(raw, self.client_enc),
            QuotedKind::AnsiDoubleQuote => unquote_string_bytes(
                raw,
                self.sql_mode.has_no_backslash_escapes_mode(),
                self.client_enc,
            ),
        };
        let (decoded, res) = self.client_enc.transform(&unquoted, OpDecodeReplace);
        if let Err(e) = res {
            // `convert2System` ALWAYS appends a warning, never a hard error even in strict mode.
            let sql_err = tidb_base::terror::to_sql_error(&e);
            self.warnings.push(Diagnostic {
                msg: String::from_utf8_lossy(&sql_err.message).into_owned(),
                pos: start,
                code: sql_err.code,
                scan: None,
                raw_msg: None,
                class: tidb_base::terror::ClassParser,
            });
        }
        self.push_val(
            t.identifier,
            start,
            TokenValue::from_bytes(decoded.into_owned()),
        );
    }

    fn tokenize_inner(&mut self) -> Result<(), LexError> {
        let t = self.tt.t;
        loop {
            // whitespace (Go Scanner.skipWhitespace uses unicode.IsSpace, including 0x0b '\v')
            while self.p < self.s.len() && is_go_ascii_space(self.s[self.p]) {
                self.p += 1;
            }
            if self.p >= self.s.len() {
                break;
            }
            let start = self.p;
            let c = self.peek();
            match c {
                b'#' => self.skip_line(),
                b'-' if self.peek_at(1) == b'-'
                    && (self.p + 2 >= self.s.len() || is_go_ascii_space(self.peek_at(2))) =>
                {
                    self.skip_line()
                }
                b'-' if self.peek_at(1) == b'>' => {
                    if self.peek_at(2) == b'>' {
                        self.p += 3;
                        self.push(t.juss, start)
                    } else {
                        self.p += 2;
                        self.push(t.jss, start)
                    }
                }
                b'/' if self.peek_at(1) == b'*' => self.comment()?,
                b'*' if self.in_bang && self.peek_at(1) == b'/' => {
                    self.in_bang = false;
                    self.p += 2;
                }
                b'@' => self.at()?,
                b'\'' | b'"' => {
                    self.string(start)?;
                    // go-part: pkg/parser/lexer.go Scanner.Lex L1 (ANSI_QUOTES double-quoted identifier)
                    if c == b'"' && self.sql_mode.has_ansi_quotes_mode() {
                        self.push_identifier(start, QuotedKind::AnsiDoubleQuote);
                    } else {
                        self.push_string_lit(start);
                    }
                }
                b'`' => {
                    self.quoted_ident(start)?;
                    self.push_identifier(start, QuotedKind::Backtick);
                }
                b'0'..=b'9' => self.number()?,
                b'.' if self.peek_at(1).is_ascii_digit() && !self.ident_before_dot() => {
                    self.number()?
                }
                b'X' | b'x' if self.peek_at(1) == b'\'' => {
                    self.p += 2;
                    self.digits_then_quote(start, |c| c.is_ascii_hexdigit())?;
                    // `toHex`: `ParseHexStr` needs an even number of digits in x'..' (Go's
                    // digester calls `scan`, not `Lex`, and keeps the token).
                    let digits = self.p - start - 3;
                    if !digits.is_multiple_of(2) && self.convert_tokens {
                        self.push_lex_errorf(
                            start,
                            format!(
                                "hex literal: invalid hexadecimal format, must even numbers, but {digits}"
                            ),
                        );
                    } else {
                        self.push(t.hex_lit, start)
                    }
                }
                b'B' | b'b' if self.peek_at(1) == b'\'' => {
                    self.p += 2;
                    self.digits_then_quote(start, |c| c == b'0' || c == b'1')?;
                    self.push(t.bit_lit, start)
                }
                b'N' | b'n' if self.peek_at(1) == b'\'' => {
                    self.p += 1;
                    self.push(t.underscore_cs, start)
                }
                b'\\' if self.peek_at(1) == b'N' => {
                    self.p += 2;
                    self.push(t.null, start)
                }
                c if is_ident_char(c) => self.ident(),
                _ => self.operator()?,
            }
        }
        Ok(())
    }

    /// The `'+'` case of Go `startWithSlash` (`pkg/parser/lexer.go:575-593`): whether the
    /// `/*+` comment starting at `start` is an optimizer hint. Go's `lastKeyword`,
    /// `lastKeyword2` and `lastKeyword3` are the keyword ids of the last three tokens
    /// returned (`0` for a token that is not a keyword); here they are the last three tokens
    /// pushed, whose ids are keyword ids exactly when Go records them (`isTokenIdentifier`).
    /// When `keep_hint` is set (only by the digester for `NormalizeKeepHint`, where Go calls
    /// `scan()` directly and `lastKeyword*` stay `0`), every `/*+ ... */` comment is emitted
    /// as `hint_comment` without checking `lastKeyword2 == for_kwd` or emitting warnings.
    // go-part: pkg/parser/lexer.go startWithSlash (the '/*+' optimizer hint case) L1
    fn optimizer_hint_at(&mut self, start: usize) -> bool {
        if self.keep_hint {
            return true;
        }
        let n = self.out.len();
        let last_keyword = |k: usize| n.checked_sub(k).map(|i| self.out[i].id);
        if last_keyword(1).is_some_and(|id| self.tt.hinted.contains(&id)) {
            // only recognize optimizers hints directly followed by certain
            // keywords like SELECT, INSERT, etc., only a special case "FOR UPDATE" needs to be handled
            // we will report a warning in order to match MySQL's behavior, but the hint content will be ignored
            if last_keyword(2) == Some(self.tt.t.for_kwd) {
                if last_keyword(3) == Some(self.tt.t.binding) {
                    // special case of `create binding for update`
                    return true;
                }
                // `ParseErrorWith(s.r.data(&pos), s.r.p.Line)`: the text read so far is `/*+`.
                let line = 1 + self.s[..self.p].iter().filter(|&&c| c == b'\n').count();
                self.warnings.push(Diagnostic {
                    msg: parse_error_with(&self.s[start..self.p + 1], line),
                    pos: start,
                    code: 0,
                    scan: None,
                    raw_msg: None,
                    class: tidb_base::terror::ClassParser,
                });
                return false;
            }
            return true;
        }
        // s.AppendWarn(ErrWarnOptimizerHintWrongPos)
        self.warnings.push(Diagnostic {
            msg: crate::ctx::tidb_message(tidb_base::mysql::ErrWarnOptimizerHintWrongPos, vec![]),
            pos: start,
            code: tidb_base::mysql::ErrWarnOptimizerHintWrongPos,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        });
        false
    }

    fn skip_line(&mut self) {
        while self.p < self.s.len() && self.s[self.p] != b'\n' {
            self.p += 1;
        }
    }

    fn comment(&mut self) -> Result<(), LexError> {
        let start = self.p;
        self.p += 2;
        match self.peek() {
            b'!' => {
                // Go `Scanner.scanVersionDigits(5, 5)` (`pkg/parser/lexer.go:553-558, 980-993`):
                // consume version digits only when all 5 digits are present; otherwise rewind so
                // fewer than 5 digits are scanned as normal SQL tokens inside the bang comment.
                self.p += 1;
                let digits_start = self.p;
                let mut n = 0;
                while n < 5 && self.peek().is_ascii_digit() {
                    self.p += 1;
                    n += 1;
                }
                if n < 5 {
                    self.p = digits_start;
                }
                self.in_bang = true;
                return Ok(());
            }
            // go-part: pkg/parser/lexer.go startWithSlash (the '/*T!' case) L1
            b'T' if self.peek_at(1) == b'!' => {
                self.p += 2;
                // '/*T![feature1,feature2,...]': the body is SQL only if the parser can parse
                // every feature; a malformed list is no list (the reader stays after '/*T!').
                let features = match scan_feature_ids(&self.s[self.p..]) {
                    Some((features, n)) => {
                        self.p += n;
                        features
                    }
                    None => Vec::new(),
                };
                if crate::tidb_feature::can_parse_feature(&features) {
                    self.in_bang = true;
                    return Ok(());
                }
                // Otherwise a normal comment from after the list (Go breaks out of the
                // switch, so it is never an optimizer hint).
                return self.skip_comment(start, false);
            }
            _ => {}
        }
        let is_hint = self.peek() == b'+' && self.optimizer_hint_at(start);
        self.skip_comment(start, is_hint)
    }

    /// The rest of a C-like comment of `startWithSlash`: read until `*/`, which ends the
    /// comment (an optimizer hint when `is_hint`); without one, the comment is unterminated.
    fn skip_comment(&mut self, start: usize, is_hint: bool) -> Result<(), LexError> {
        match self.s[self.p..].windows(2).position(|w| w == b"*/") {
            Some(k) => self.p += k + 2,
            None => {
                // Go `Scanner.scanComment` advances to EOF before formatting `ErrParse` so
                // multiline unterminated comments report the final line number.
                self.p = self.s.len();
                return Err(LexError {
                    start,
                    pos: self.p,
                    msg: "unterminated comment".into(),
                    is_unterminated_comment: true,
                });
            }
        }
        if is_hint {
            self.push(self.tt.t.hint_comment, start);
        }
        Ok(())
    }

    /// Go `Scanner.scanString` with `skipRune(s.client)` (`pkg/parser/lexer.go:779-810, 1153-1160`).
    fn string(&mut self, start: usize) -> Result<(), LexError> {
        let q = self.peek();
        let backslash_escape = !self.sql_mode.has_no_backslash_escapes_mode();
        self.p += 1;
        while self.p < self.s.len() {
            let c = self.s[self.p];
            if c > 0x7f {
                let n = self.client_enc.mb_len(&self.s[self.p..]);
                if n > 0 {
                    self.p += n as usize;
                    continue;
                }
            }
            if c == b'\\' && backslash_escape {
                if self.p + 1 >= self.s.len() {
                    self.p = self.s.len();
                    break;
                }
                self.p += 2;
                continue;
            }
            self.p += 1;
            if c == q {
                if self.peek() == q {
                    self.p += 1;
                    continue;
                }
                return Ok(());
            }
        }
        Err(self.err_at(start, "unterminated string"))
    }

    /// Body of X'..' / B'..' literals: only valid digits, then the closing quote.
    fn digits_then_quote(&mut self, start: usize, ok: impl Fn(u8) -> bool) -> Result<(), LexError> {
        while ok(self.peek()) {
            self.p += 1;
        }
        if self.peek() != b'\'' {
            return Err(self.err_at(start, "invalid hex/bit literal"));
        }
        self.p += 1;
        Ok(())
    }

    /// Go `Scanner.scanQuotedIdent` with `skipRune(s.client)` (`pkg/parser/lexer.go:710-733`).
    fn quoted_ident(&mut self, start: usize) -> Result<(), LexError> {
        self.p += 1;
        while self.p < self.s.len() {
            let c = self.s[self.p];
            if c > 0x7f {
                let n = self.client_enc.mb_len(&self.s[self.p..]);
                if n > 0 {
                    self.p += n as usize;
                    continue;
                }
            }
            self.p += 1;
            if c == b'`' {
                if self.peek() == b'`' {
                    self.p += 1;
                    continue;
                }
                return Ok(());
            }
        }
        Err(self.err_at(start, "unterminated quoted identifier"))
    }

    fn at(&mut self) -> Result<(), LexError> {
        let t = self.tt.t;
        let start = self.p;
        self.p += 1;
        if self.peek() == b'@' {
            self.p += 1;
            for pre in [
                b"global.".as_slice(),
                b"session.".as_slice(),
                b"local.".as_slice(),
            ] {
                if self.s.len() >= self.p + pre.len()
                    && self.s[self.p..self.p + pre.len()].eq_ignore_ascii_case(pre)
                {
                    self.p += pre.len();
                    break;
                }
            }
            match self.peek() {
                b'\'' | b'"' => self.string(start)?,
                b'`' => self.quoted_ident(start)?,
                c if is_user_var_char(c) => {
                    while is_user_var_char(self.peek()) {
                        self.p += 1
                    }
                }
                // Go's digester calls `scan`, where `startWithAt` returns a character that
                // cannot start a name as the token (`tok = int(ch1)`, 0 at the end of the
                // input) without reading it, positioned at the '@@' and with an empty `lit`.
                // The digester writes that empty text (`select @@` normalizes to `select `,
                // `select @@+1` to `select  + ?`). The parser keeps the 1064 of ruling R45.
                c if !self.convert_tokens => {
                    let id = if self.p >= self.s.len() {
                        crate::actions::EOF
                    } else {
                        self.char_tok(c)
                    };
                    self.out.push(Tok {
                        id,
                        start,
                        end: start,
                        val_idx: u32::MAX,
                    });
                    return Ok(());
                }
                _ => return Err(self.err_at(start, "bad @@ variable")),
            }
            self.push(t.double_at, start);
            return Ok(());
        }
        match self.peek() {
            b'\'' | b'"' => self.string(start)?,
            b'`' => self.quoted_ident(start)?,
            c if is_user_var_char(c) => {
                while is_user_var_char(self.peek()) {
                    self.p += 1
                }
            }
            // TiDB: a bare '@' (followed by a non-variable char) is still a singleAtIdentifier
            _ => {}
        }
        self.push(t.single_at, start);
        Ok(())
    }

    /// TiDB's `identifierDot`: the previous token is '.' directly after an identifier. Only
    /// `Scanner.Lex` sets the flag (`pkg/parser/lexer.go:333`); the digester calls `scan`, so
    /// for it the flag is never set (`select t.1e1` normalizes to ``select `t` ?``).
    fn after_ident_dot(&self) -> bool {
        let n = self.out.len();
        self.convert_tokens
            && n >= 2
            && self.tt.name(self.out[n - 1].id) == "."
            && self.out[n - 2].id == self.tt.t.identifier
            && self.out[n - 2].end == self.out[n - 1].start
    }

    /// The '.' at the cursor directly follows an identifier (so it is a qualifier dot): Go's
    /// `identifierDot`, which only `Scanner.Lex` sets (see [`Lexer::after_ident_dot`]).
    fn ident_before_dot(&self) -> bool {
        self.convert_tokens
            && self
                .out
                .last()
                .is_some_and(|t| t.id == self.tt.t.identifier && t.end == self.p)
    }

    /// Go `startWithNumber` (`pkg/parser/lexer.go:842-899`), `startWithDot` (`:901-916`) and
    /// `scanFloat` (`:938-970`), with the literal checks `Scanner.Lex` makes when it converts
    /// the token (`toHex`, `toFloat`, `toInt` in `pkg/parser/yy_parser.go`). Not line by line:
    /// the scan is one pass here, and the conversions of `Lex` run only for the parser
    /// (`convert_tokens`), because the digester calls `scan` and not `Lex`. Go's `identifierDot`
    /// flag is the adjacency test [`Lexer::after_ident_dot`].
    // go-part: pkg/parser/lexer.go startWithNumber L2 (one pass; see the doc comment)
    fn number(&mut self) -> Result<(), LexError> {
        let t = self.tt.t;
        let start = self.p;
        if self.after_ident_dot() {
            while is_ident_char(self.peek()) {
                self.p += 1
            }
            self.push_identifier(start, QuotedKind::Bare);
            return Ok(());
        }
        // `0x` and `0X` start a hex literal, `0b` a bit literal (`0B...` is an identifier,
        // which the digit loop below gives).
        if self.peek() == b'0' && matches!(self.peek_at(1), b'x' | b'X' | b'b') {
            let hex = self.peek_at(1) != b'b';
            self.p += 2;
            let d0 = self.p;
            while if hex {
                self.peek().is_ascii_hexdigit()
            } else {
                matches!(self.peek(), b'0' | b'1')
            } {
                self.p += 1
            }
            // `0b1e5`: Go goes on to `scanDigits` and, at an 'e' or 'E', to `scanFloat` from
            // the start of the literal, as for the '.' below (a hex literal has read every
            // 'e' and 'E').
            if !hex && self.p != d0 && matches!(self.peek(), b'e' | b'E') {
                self.p = start + 1;
                self.push(t.dec_lit, start);
                return Ok(());
            }
            // 0x, 0x7fz3, 0b, 0b123, 0b1ab are identifiers.
            if self.p == d0 || is_ident_char(self.peek()) {
                while is_ident_char(self.peek()) {
                    self.p += 1
                }
                self.push_identifier(start, QuotedKind::Bare);
                return Ok(());
            }
            // Go goes on to `scanDigits` and, at a '.', to `scanFloat` from the start of the
            // literal, which reads the digit `0` only: the token is the decimal `0`, and the
            // `x...` / `b...` after it is scanned again (as an identifier).
            if self.peek() == b'.' {
                self.p = start + 1;
                self.push(t.dec_lit, start);
                return Ok(());
            }
            // `toHex`: `ParseHexStr` accepts only the prefix `0x`, so `0X...` is the error
            // `hex literal: invalid hexadecimal format 0X...`.
            if hex && self.s[start + 1] == b'X' && self.convert_tokens {
                let lit = String::from_utf8_lossy(&self.s[start..self.p]).into_owned();
                self.push_lex_errorf(
                    start,
                    format!("hex literal: invalid hexadecimal format {lit}"),
                );
                return Ok(());
            }
            self.push(if hex { t.hex_lit } else { t.bit_lit }, start);
            return Ok(());
        }
        while self.peek().is_ascii_digit() {
            self.p += 1
        }
        let mut tok = t.int_lit;
        if self.peek() == b'.' {
            self.p += 1;
            while self.peek().is_ascii_digit() {
                self.p += 1
            }
            tok = t.dec_lit;
        }
        if matches!(self.peek(), b'e' | b'E') {
            self.p += 1;
            if matches!(self.peek(), b'+' | b'-') {
                self.p += 1
            }
            if self.peek().is_ascii_digit() {
                while self.peek().is_ascii_digit() {
                    self.p += 1
                }
                tok = t.float_lit;
            } else {
                // `startWithDot`: a number that starts with '.' and that `scanFloat` turns into
                // an identifier (`.5e`, `.5ex`) is the token `invalid`; `scanFloat` left the
                // reader at the '.'.
                if self.s[start] == b'.' {
                    self.p = start;
                    return Err(self.err_at(start, "invalid number literal"));
                }
                // `scanFloat`: "D1 . D2 e XX when XX is not D3" is the identifier read from
                // the start of the literal, so `1.e` is `1` `.` `e` and `9est` is `9est`.
                self.p = start;
                while is_ident_char(self.peek()) {
                    self.p += 1
                }
                self.push_identifier(start, QuotedKind::Bare);
                return Ok(());
            }
        }
        if tok == t.int_lit && is_ident_char(self.peek()) {
            while is_ident_char(self.peek()) {
                self.p += 1
            }
            self.push_identifier(start, QuotedKind::Bare);
            return Ok(());
        }
        // `toFloat`: a float out of the range of a float64 (`strconv.ParseFloat` reports
        // `ErrRange`) is `ErrIllegalValueForType` ("double", the literal).
        if tok == t.float_lit && self.convert_tokens {
            let lit = std::str::from_utf8(&self.s[start..self.p]).unwrap_or("");
            if lit.parse::<f64>().is_ok_and(f64::is_infinite) {
                let diag = Diagnostic {
                    msg: crate::ctx::tidb_message(
                        tidb_base::mysql::ErrIllegalValueForType,
                        tidb_base::go_args!["double", lit.to_owned()],
                    ),
                    pos: start,
                    code: tidb_base::mysql::ErrIllegalValueForType,
                    scan: None,
                    raw_msg: None,
                    class: tidb_base::terror::ClassTypes,
                };
                self.push_val(t.invalid, start, TokenValue::InvalidError(diag));
                return Ok(());
            }
        }
        // Go's toInt: an integer beyond uint64 is a decimal literal.
        if tok == t.int_lit
            && std::str::from_utf8(&self.s[start..self.p])
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .is_none()
        {
            tok = t.dec_lit;
        }
        if tok == t.dec_lit {
            self.push_dec_lit(start);
        } else {
            self.push(tok, start);
        }
        Ok(())
    }

    /// toDecimal (`pkg/parser/yy_parser.go:319-331`) with the parser driver's `ast.NewDecimal`
    /// (`pkg/types/parser_driver/value_expr.go:47-54`, `MyDecimal.FromString`): a literal whose
    /// integer part has more digits than `MyDecimal` holds (9 words of 9 digits) is
    /// `ErrOverflow`, so `toDecimal` appends the warning `ErrTruncatedWrongValue` ("DECIMAL",
    /// the overflowed decimal) and the token's value is `mysql.DefaultDecimal`. The overflowed
    /// decimal keeps the last 81 integer digits and no fraction (`FromString` with the word
    /// counts of `fixWordCntError`), and `String()` drops its leading zeros. Any other
    /// literal `FromString` takes (it can only truncate the fraction, which `NewDecimal`
    /// ignores) keeps its text; the planner makes the `MyDecimal` from it.
    // go: pkg/parser/yy_parser.go toDecimal L2 (the parser crate has no MyDecimal: FromString's overflow test and the overflowed value are restated on the digits)
    fn push_dec_lit(&mut self, start: usize) {
        let t = self.tt.t;
        // types.wordBufLen * types.digitsPerWord.
        const MAX_INT_DIGITS: usize = 9 * 9;
        let lit = &self.s[start..self.p];
        let digits_int = lit.iter().take_while(|b| b.is_ascii_digit()).count();
        if !self.convert_tokens || digits_int <= MAX_INT_DIGITS {
            self.push(t.dec_lit, start);
            return;
        }
        let kept = &lit[digits_int - MAX_INT_DIGITS..digits_int];
        let kept = match kept.iter().position(|&b| b != b'0') {
            Some(i) => std::str::from_utf8(&kept[i..]).unwrap_or("0"),
            None => "0",
        };
        self.warnings.push(Diagnostic {
            msg: crate::ctx::tidb_message(
                tidb_base::mysql::ErrTruncatedWrongValue,
                tidb_base::go_args!["DECIMAL", kept.to_owned()],
            ),
            pos: start,
            code: tidb_base::mysql::ErrTruncatedWrongValue,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassTypes,
        });
        self.push_val(
            t.dec_lit,
            start,
            TokenValue::Str(tidb_base::mysql::DefaultDecimal.to_owned()),
        );
    }

    /// A `Scanner.Errorf` error that `Scanner.Lex` appends while it converts a literal, with
    /// the token `invalid` (`toHex`, `pkg/parser/yy_parser.go:350-358`): the parser reports it
    /// if it reads this token, as `line L column C near "<from the token>"<msg> `, with the
    /// line and column of the end of the token.
    // glue: the Errorf error of a literal conversion in Scanner.Lex, as an invalid token
    fn push_lex_errorf(&mut self, start: usize, msg: String) {
        let diag = Diagnostic {
            msg,
            pos: start,
            code: 0,
            scan: Some(ScanPos {
                last_scan_offset: start,
                offset: self.p,
            }),
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        };
        self.push_val(self.tt.t.invalid, start, TokenValue::InvalidError(diag));
    }

    /// Go `Scanner.updateParenthesesDepth` (`pkg/parser/lexer.go:342-353`), which `Lex` calls
    /// for every token it returns: past [`MAX_PARENTHESES_DEPTH`] open parentheses, the token
    /// is `invalid` with the error `ErrParse` "parentheses nesting depth exceeds maximum 10000"
    /// (`newParserDepthLimitError`). Here over the whole token stream, so the token becomes an
    /// `invalid` token that carries the error; the parser reports it only if it reads that far.
    // go: pkg/parser/lexer.go Scanner.updateParenthesesDepth L2 (over the token stream instead of per Lex call)
    fn update_parentheses_depth(&mut self, toks: &mut Vec<Tok>) {
        let (open, close) = (self.char_tok(b'('), self.char_tok(b')'));
        let mut depth = 0usize;
        for i in 0..toks.len() {
            let id = toks[i].id;
            if id == open {
                depth += 1;
                if depth > MAX_PARENTHESES_DEPTH {
                    let diag = Diagnostic {
                        msg: crate::ctx::go_sprintf(
                            "%s %s",
                            tidb_base::go_args![
                                "parentheses nesting depth exceeds maximum",
                                MAX_PARENTHESES_DEPTH.to_string()
                            ],
                        ),
                        pos: toks[i].start,
                        code: tidb_base::errno::ErrParse,
                        scan: None,
                        raw_msg: None,
                        class: tidb_base::terror::ClassParser,
                    };
                    toks[i].id = self.tt.t.invalid;
                    toks[i].val_idx = self.arena.push(TokenValue::InvalidError(diag));
                    toks.truncate(i + 1);
                    return;
                }
            } else if id == close && depth > 0 {
                depth -= 1;
            }
        }
    }

    fn ident(&mut self) {
        let t = self.tt.t;
        let start = self.p;
        while is_ident_char(self.peek()) {
            self.p += 1
        }
        let lit_bytes = &self.s[start..self.p];
        if !lit_bytes.is_ascii() {
            // Non-ASCII bare identifiers are never SQL keywords or charset introducers.
            self.push_identifier(start, QuotedKind::Bare);
            return;
        }
        // Safe: `lit_bytes.is_ascii()` guarantees valid UTF-8.
        let lit = std::str::from_utf8(lit_bytes).expect("ascii is valid utf-8");
        // _charset introducer (handleIdent: any charset GetCharsetInfo knows, even unsupported)
        if let Some(cs) = lit.strip_prefix('_')
            && crate::charset::introducer_charset(cs).is_some()
        {
            return self.push(t.underscore_cs, start);
        }
        // qualified name parts are never keywords (raw-byte check avoids &str slice over earlier tokens)
        let next_dot = self.peek() == b'.';
        let mut prev_pos = start;
        while prev_pos > 0 && self.s[prev_pos - 1] == b' ' {
            prev_pos -= 1;
        }
        let prev_dot = prev_pos > 0 && self.s[prev_pos - 1] == b'.';
        if next_dot || prev_dot {
            return self.push(t.identifier, start);
        }
        self.upper.clear();
        self.upper.push_str(lit);
        self.upper.make_ascii_uppercase();
        let up = self.upper.as_str();
        let mut check_bt_func = self.peek() == b'(';
        // go-part: pkg/parser/misc.go Scanner.isTokenIdentifier L1 (IGNORE_SPACE: skipWhitespace, then '(')
        if !check_bt_func && self.sql_mode.has_ignore_space_mode() {
            let mut q = self.p;
            while q < self.s.len() && is_go_ascii_space(self.s[q]) {
                q += 1;
            }
            check_bt_func = self.s.get(q) == Some(&b'(');
        }
        let mut id = None;
        if check_bt_func {
            id = self.tt.builtins.get(up).copied();
        }
        if id.is_none() {
            id = self.tt.keywords.get(up).copied();
        }
        if id.is_none() && self.window_funcs {
            id = self.tt.windows.get(up).copied();
        }
        let mut tok = id.unwrap_or(t.identifier);
        if tok == t.not && self.sql_mode.has_high_not_precedence_mode() {
            tok = t.not2;
        }
        self.push(tok, start)
    }

    fn char_tok(&self, c: u8) -> u32 {
        let s = [c];
        let s = std::str::from_utf8(&s).unwrap_or("?");
        self.tt.by_name.get(s).copied().unwrap_or(self.tt.t.invalid)
    }

    fn operator(&mut self) -> Result<(), LexError> {
        let t = self.tt.t;
        let start = self.p;
        let rest = &self.s[self.p..];
        let pipes_tok = if self.sql_mode.has_pipes_as_concat_mode() {
            t.pipes
        } else {
            t.pipes_as_or
        };
        let two: &[(&[u8], u32)] = &[
            (b"<=>", t.nulleq),
            (b"||", pipes_tok),
            (b"&&", t.andand),
            (b"&^", t.andnot),
            (b":=", t.assignment_eq),
            (b">=", t.ge),
            (b"<=", t.le),
            (b"!=", t.neq),
            (b"<>", t.neq_synonym),
            (b"<<", t.lsh),
            (b">>", t.rsh),
        ];
        for (pat, id) in two {
            if rest.starts_with(pat) {
                self.p += pat.len();
                self.push(*id, start);
                return Ok(());
            }
        }
        let c = rest[0];
        let id = match c {
            b'=' => t.eq,
            b'?' => t.param_marker,
            b'(' | b')' | b',' | b'.' | b'*' | b'+' | b'-' | b'/' | b'<' | b'>' | b'|' | b'&'
            | b'%' | b'^' | b'~' | b'!' | b'{' | b'}' | b';' | b':' | b'@' | b'[' | b']'
            | b'\\' => self.char_tok(c),
            _ => return Err(self.err_at(start, &format!("unexpected byte {:?}", c as char))),
        };
        self.p += 1;
        self.push(id, start);
        Ok(())
    }

    /// Multi-token fusion done by TiDB's `Lex()` with lookahead.
    fn fuse(&mut self) -> Vec<Tok> {
        let t = self.tt.t;
        let v = std::mem::take(&mut self.out);
        let mut o: Vec<Tok> = Vec::with_capacity(v.len());
        let mut i = 0;
        while i < v.len() {
            let a = v[i];
            let b = v.get(i + 1).map(|x| x.id);
            let c = v.get(i + 2).map(|x| x.id);
            let fused = if (a.id == t.as_ || a.id == t.member) && b == Some(t.of) {
                Some((if a.id == t.as_ { t.asof } else { t.memberof }, 2))
            } else if a.id == t.to && b == Some(t.timestamp_type) && c == Some(t.string_lit) {
                Some((t.to_timestamp, 2))
            } else if a.id == t.to && b == Some(t.tso_type) && c == Some(t.int_lit) {
                Some((t.to_tso, 2))
            } else if a.id == t.optionally && b == Some(t.enclosed) && c == Some(t.by) {
                Some((t.optionally_enclosed_by, 3))
            } else {
                None
            };
            match fused {
                Some((id, n)) => {
                    // Go moves `lastScanOffset` and `v.offset` to the last fused word.
                    o.push(Tok {
                        id,
                        start: v[i + n - 1].start,
                        end: v[i + n - 1].end,
                        val_idx: u32::MAX,
                    });
                    i += n;
                }
                None => {
                    o.push(a);
                    i += 1;
                }
            }
        }
        o
    }
}

#[derive(Clone, Copy)]
enum QuotedKind {
    Bare,
    Backtick,
    AnsiDoubleQuote,
}
