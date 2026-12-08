//! go-file: pkg/parser/hintparserimpl.go
//!
//! Optimizer hint scanner and parser, ported from Go TiDB v8.5.8 `pkg/parser/hintparserimpl.go`,
//! `pkg/parser/hintparser.y`, and `pkg/parser/misc.go` (`hintTokenMap`).

use tidb_base::go_args;
use tidb_base::mysql::{
    self, ErrParse, ErrWarnMemoryQuotaOverflow, ErrWarnOptimizerHintInvalidInteger,
    ErrWarnOptimizerHintInvalidToken, ErrWarnOptimizerHintUnsupportedHint, SQLMode,
};

use crate::actions_rt::{SrcText, Tok, tok_span};
use crate::ctx::{Ctx, Diagnostic, tidb_message};
use crate::hint_ast::{
    HintData, HintSetVar, HintTable, HintTimeRange, LeadingItem, LeadingList, TableOptimizerHint,
    flatten_leading_list,
};
use crate::model::CIStr;

/// Maximum parentheses nesting depth in optimizer hints (`pkg/parser/lexer.go:maxParenthesesDepth`).
const MAX_PARENTHESES_DEPTH: usize = 10000;

/// Go `parser.go` goyacc token IDs reported by `ErrWarnOptimizerHintInvalidToken`.
const GO_TOK_FLOAT_LIT: i64 = 58175;
const GO_TOK_DEC_LIT: i64 = 58176;
const GO_TOK_HEX_LIT: i64 = 58178;
const GO_TOK_BIT_LIT: i64 = 58179;
const GO_TOK_INVALID: i64 = 57356;

/// Source position passed to [`parse_hint`], mirroring Go `parser.Pos`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pos {
    /// 1-based line number.
    pub line: usize,
    /// 0-based column number.
    pub col: usize,
    /// 0-based byte offset.
    pub offset: usize,
}

/// Hint keyword tokens from Go `hintTokenMap` (`pkg/parser/misc.go:1011-1108`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HintKw {
    // MySQL 8.0 hint names
    JoinFixedOrder,
    JoinOrder,
    JoinPrefix,
    JoinSuffix,
    Bka,
    NoBka,
    Bnl,
    NoBnl,
    HashJoin,
    HashJoinBuild,
    HashJoinProbe,
    NoHashJoin,
    Merge,
    NoMerge,
    IndexMerge,
    NoIndexMerge,
    Mrr,
    NoMrr,
    NoIcp,
    NoRangeOptimization,
    SkipScan,
    NoSkipScan,
    Semijoin,
    NoSemijoin,
    MaxExecutionTime,
    SetVar,
    ResourceGroup,
    QbName,
    HypoIndex,

    // TiDB hint names
    AggToCop,
    LimitToCop,
    IgnorePlanCache,
    WriteSlowLog,
    HashAgg,
    Mpp1PhaseAgg,
    Mpp2PhaseAgg,
    IgnoreIndex,
    InlHashJoin,
    IndexHashJoin,
    NoIndexHashJoin,
    InlJoin,
    IndexJoin,
    NoIndexJoin,
    InlMergeJoin,
    IndexMergeJoin,
    NoIndexMergeJoin,
    MemoryQuota,
    NoSwapJoinInputs,
    QueryType,
    ReadConsistentReplica,
    ReadFromStorage,
    BcJoin,
    ShuffleJoin,
    SmJoin,
    NoSmJoin,
    StreamAgg,
    SwapJoinInputs,
    UseIndexMerge,
    UseIndex,
    OrderIndex,
    NoOrderIndex,
    IndexLookUpPushDown,
    NoIndexLookUpPushDown,
    UsePlanCache,
    UseToja,
    TimeRange,
    UseCascades,
    NthPlan,
    ForceIndex,
    StraightJoin,
    Leading,
    SemiJoinRewrite,
    NoDecorrelate,

    // Other keywords
    Olap,
    Oltp,
    Tikv,
    Tiflash,
    Partition,
    False,
    True,
    Mb,
    Gb,
    DupsWeedOut,
    FirstMatch,
    LooseScan,
    Materialization,
}

fn lookup_hint_keyword(upper: &str) -> Option<HintKw> {
    use HintKw::*;
    Some(match upper {
        // MySQL 8.0 hint names
        "JOIN_FIXED_ORDER" => JoinFixedOrder,
        "JOIN_ORDER" => JoinOrder,
        "JOIN_PREFIX" => JoinPrefix,
        "JOIN_SUFFIX" => JoinSuffix,
        "BKA" => Bka,
        "NO_BKA" => NoBka,
        "BNL" => Bnl,
        "NO_BNL" => NoBnl,
        "HASH_JOIN" | "TIDB_HJ" => HashJoin,
        "HASH_JOIN_BUILD" => HashJoinBuild,
        "HASH_JOIN_PROBE" => HashJoinProbe,
        "NO_HASH_JOIN" => NoHashJoin,
        "MERGE" => Merge,
        "NO_MERGE" => NoMerge,
        "INDEX_MERGE" => IndexMerge,
        "NO_INDEX_MERGE" => NoIndexMerge,
        "MRR" => Mrr,
        "NO_MRR" => NoMrr,
        "NO_ICP" => NoIcp,
        "NO_RANGE_OPTIMIZATION" => NoRangeOptimization,
        "SKIP_SCAN" => SkipScan,
        "NO_SKIP_SCAN" => NoSkipScan,
        "SEMIJOIN" => Semijoin,
        "NO_SEMIJOIN" => NoSemijoin,
        "MAX_EXECUTION_TIME" => MaxExecutionTime,
        "SET_VAR" => SetVar,
        "RESOURCE_GROUP" => ResourceGroup,
        "QB_NAME" => QbName,
        "HYPO_INDEX" => HypoIndex,

        // TiDB hint names
        "AGG_TO_COP" => AggToCop,
        "LIMIT_TO_COP" => LimitToCop,
        "IGNORE_PLAN_CACHE" => IgnorePlanCache,
        "WRITE_SLOW_LOG" => WriteSlowLog,
        "HASH_AGG" => HashAgg,
        "MPP_1PHASE_AGG" => Mpp1PhaseAgg,
        "MPP_2PHASE_AGG" => Mpp2PhaseAgg,
        "IGNORE_INDEX" => IgnoreIndex,
        "INL_HASH_JOIN" => InlHashJoin,
        "INDEX_HASH_JOIN" => IndexHashJoin,
        "NO_INDEX_HASH_JOIN" => NoIndexHashJoin,
        "INL_JOIN" | "TIDB_INLJ" => InlJoin,
        "INDEX_JOIN" => IndexJoin,
        "NO_INDEX_JOIN" => NoIndexJoin,
        "INL_MERGE_JOIN" => InlMergeJoin,
        "INDEX_MERGE_JOIN" => IndexMergeJoin,
        "NO_INDEX_MERGE_JOIN" => NoIndexMergeJoin,
        "MEMORY_QUOTA" => MemoryQuota,
        "NO_SWAP_JOIN_INPUTS" => NoSwapJoinInputs,
        "QUERY_TYPE" => QueryType,
        "READ_CONSISTENT_REPLICA" => ReadConsistentReplica,
        "READ_FROM_STORAGE" => ReadFromStorage,
        "BROADCAST_JOIN" => BcJoin,
        "SHUFFLE_JOIN" => ShuffleJoin,
        "MERGE_JOIN" | "TIDB_SMJ" => SmJoin,
        "NO_MERGE_JOIN" => NoSmJoin,
        "STREAM_AGG" => StreamAgg,
        "SWAP_JOIN_INPUTS" => SwapJoinInputs,
        "USE_INDEX_MERGE" => UseIndexMerge,
        "USE_INDEX" => UseIndex,
        "ORDER_INDEX" => OrderIndex,
        "NO_ORDER_INDEX" => NoOrderIndex,
        "INDEX_LOOKUP_PUSHDOWN" => IndexLookUpPushDown,
        "NO_INDEX_LOOKUP_PUSHDOWN" => NoIndexLookUpPushDown,
        "USE_PLAN_CACHE" => UsePlanCache,
        "USE_TOJA" => UseToja,
        "TIME_RANGE" => TimeRange,
        "USE_CASCADES" => UseCascades,
        "NTH_PLAN" => NthPlan,
        "FORCE_INDEX" => ForceIndex,
        "STRAIGHT_JOIN" => StraightJoin,
        "LEADING" => Leading,
        "SEMI_JOIN_REWRITE" => SemiJoinRewrite,
        "NO_DECORRELATE" => NoDecorrelate,

        // Other keywords
        "OLAP" => Olap,
        "OLTP" => Oltp,
        "TIKV" => Tikv,
        "TIFLASH" => Tiflash,
        "PARTITION" => Partition,
        "FALSE" => False,
        "TRUE" => True,
        "MB" => Mb,
        "GB" => Gb,
        "DUPSWEEDOUT" => DupsWeedOut,
        "FIRSTMATCH" => FirstMatch,
        "LOOSESCAN" => LooseScan,
        "MATERIALIZATION" => Materialization,
        _ => return None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HintTok {
    Eof,
    Invalid,
    IntLit(u64),
    Ident(String),
    SingleAtIdent(String),
    StringLit(String),
    Kw(HintKw, String),
    Char(u8),
}

impl HintTok {
    fn is_identifier(&self) -> bool {
        matches!(self, HintTok::Ident(_))
            || matches!(self, HintTok::Kw(k, _) if *k != HintKw::Partition)
    }

    fn take_identifier(self) -> Option<String> {
        match self {
            HintTok::Ident(s) => Some(s),
            HintTok::Kw(k, s) if k != HintKw::Partition => Some(s),
            _ => None,
        }
    }
}

/// Hint scanner implementing Go `hintScanner` (`pkg/parser/hintparserimpl.go`).
struct HintScanner<'a> {
    src: &'a str,
    bytes: &'a [u8],
    offset: usize,
    line: usize,
    col: usize,
    last_scan_offset: usize,
    in_bang_comment: bool,
    sql_mode: SQLMode,
    paren_depth: usize,
    base_pos: usize,
    warns: Vec<Diagnostic>,
    errs: Vec<Diagnostic>,
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b == b'$' || b >= 0x80
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn is_user_var_char(b: u8) -> bool {
    is_ident_char(b) || b == b'.'
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

impl<'a> HintScanner<'a> {
    fn new(src: &'a str, sql_mode: SQLMode, init_pos: Pos) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            offset: 0,
            line: init_pos.line,
            col: init_pos.col + 3,
            last_scan_offset: 0,
            in_bang_comment: true,
            sql_mode,
            paren_depth: 0,
            base_pos: init_pos.offset,
            warns: Vec::new(),
            errs: Vec::new(),
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.offset).copied()
    }

    fn peek_at(&self, delta: usize) -> Option<u8> {
        self.bytes.get(self.offset + delta).copied()
    }

    fn inc(&mut self) -> Option<u8> {
        let b = self.peek()?;
        if b == b'\n' {
            self.line += 1;
            self.col = 0;
        }
        self.offset += 1;
        self.col += 1;
        Some(b)
    }

    fn skip_whitespace(&mut self) {
        while let Some(b) = self.peek() {
            if is_space(b) {
                self.inc();
            } else {
                break;
            }
        }
    }

    fn append_error(&mut self, code: u16, msg: String) {
        self.errs.push(Diagnostic {
            msg,
            pos: self.base_pos,
            code,
            scan: None,
        });
    }

    fn append_warn(&mut self, code: u16, msg: String) {
        self.warns.push(Diagnostic {
            msg,
            pos: self.base_pos,
            code,
            scan: None,
        });
    }

    /// `hintScanner.Errorf` (`pkg/parser/hintparserimpl.go:42-45`).
    // go: hintScanner.Errorf L1
    fn errorf(&self, extra: &str) -> Diagnostic {
        let tail = &self.src[self.last_scan_offset..];
        let (val, len_str) = if tail.len() > 2048 {
            // Match Go byte slice truncation safely on UTF-8 boundary when possible.
            let mut end = 2048;
            while end > 0 && !tail.is_char_boundary(end) {
                end -= 1;
            }
            (&tail[..end], format!("(total length {})", tail.len()))
        } else {
            (tail, String::new())
        };
        let inner = format!(
            "line {} column {} near \"{val}\"{extra} {len_str}",
            self.line, self.col
        );
        let msg = tidb_message(ErrParse, go_args!["Optimizer hint syntax error at", inner]);
        Diagnostic {
            msg,
            pos: self.base_pos,
            code: ErrParse,
            scan: None,
        }
    }

    fn update_parentheses_depth(&mut self, ch: u8) -> bool {
        if ch == b'(' {
            self.paren_depth += 1;
            if self.paren_depth > MAX_PARENTHESES_DEPTH {
                self.append_error(
                    ErrParse,
                    format!("parentheses nesting depth exceeds maximum {MAX_PARENTHESES_DEPTH}"),
                );
                return false;
            }
        } else if ch == b')' && self.paren_depth > 0 {
            self.paren_depth -= 1;
        }
        true
    }

    fn scan_quoted_ident(&mut self) -> Option<String> {
        let quote = self.inc()?; // '`'
        let mut out = String::new();
        while let Some(b) = self.inc() {
            if b == quote {
                if self.peek() == Some(quote) {
                    self.inc();
                    out.push(quote as char);
                } else {
                    return Some(out);
                }
            } else {
                // Preserve UTF-8 characters.
                let start = self.offset - 1;
                if b < 0x80 {
                    out.push(b as char);
                } else {
                    while let Some(nb) = self.peek() {
                        if (nb & 0xc0) == 0x80 {
                            self.inc();
                        } else {
                            break;
                        }
                    }
                    out.push_str(&self.src[start..self.offset]);
                }
            }
        }
        None
    }

    fn scan_string(&mut self) -> Option<String> {
        let quote = self.inc()?;
        let backslash_escape = !self.sql_mode.has_no_backslash_escapes_mode();
        let mut out = String::new();
        while let Some(b) = self.inc() {
            if b == quote {
                if self.peek() == Some(quote) {
                    self.inc();
                    out.push(quote as char);
                } else {
                    return Some(out);
                }
            } else if b == b'\\' && backslash_escape {
                let next = self.inc()?;
                match next {
                    b'0' => out.push('\0'),
                    b'b' => out.push('\x08'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'Z' => out.push('\x1a'),
                    b'\\' | b'\'' | b'"' => out.push(next as char),
                    b'%' | b'_' => {
                        out.push('\\');
                        out.push(next as char);
                    }
                    _ if next < 0x80 => out.push(next as char),
                    _ => {
                        let start = self.offset - 1;
                        while let Some(nb) = self.peek() {
                            if (nb & 0xc0) == 0x80 {
                                self.inc();
                            } else {
                                break;
                            }
                        }
                        out.push_str(&self.src[start..self.offset]);
                    }
                }
            } else if b < 0x80 {
                out.push(b as char);
            } else {
                let start = self.offset - 1;
                while let Some(nb) = self.peek() {
                    if (nb & 0xc0) == 0x80 {
                        self.inc();
                    } else {
                        break;
                    }
                }
                out.push_str(&self.src[start..self.offset]);
            }
        }
        None
    }

    fn scan_ident_str(&mut self, start: usize) -> String {
        while let Some(b) = self.peek() {
            if is_ident_char(b) {
                self.inc();
            } else {
                break;
            }
        }
        self.src[start..self.offset].to_owned()
    }

    fn invalid_token(&mut self, err_type: &'static str, lit: &str, tok_id: i64) -> HintTok {
        let msg = tidb_message(
            ErrWarnOptimizerHintInvalidToken,
            go_args![err_type, lit.to_owned(), tok_id],
        );
        self.append_error(ErrWarnOptimizerHintInvalidToken, msg);
        HintTok::Invalid
    }

    /// `hintScanner.Lex` (`pkg/parser/hintparserimpl.go:47-118`).
    // go: hintScanner.Lex L1
    fn lex(&mut self) -> HintTok {
        loop {
            self.skip_whitespace();
            let start = self.offset;
            self.last_scan_offset = start;
            let Some(ch) = self.peek() else {
                return HintTok::Eof;
            };

            // Closing '*/' of the hint comment acts as EOF when in_bang_comment is true.
            if ch == b'*' && self.in_bang_comment && self.peek_at(1) == Some(b'/') {
                self.inc();
                self.inc();
                self.in_bang_comment = false;
                continue;
            }

            // Backtick-quoted identifier -> hintIdentifier (bypasses hintTokenMap).
            if ch == b'`' {
                return match self.scan_quoted_ident() {
                    Some(s) => HintTok::Ident(s),
                    None => self.invalid_token(
                        "unknown token",
                        &self.src[start..self.offset],
                        GO_TOK_INVALID,
                    ),
                };
            }

            // String literals ('...' or "..."). Under ANSI_QUOTES, "..." becomes hintIdentifier.
            if ch == b'\'' || ch == b'"' {
                return match self.scan_string() {
                    Some(s) => {
                        if ch == b'"' && self.sql_mode.has_ansi_quotes_mode() {
                            HintTok::Ident(s)
                        } else {
                            HintTok::StringLit(s)
                        }
                    }
                    None => self.invalid_token(
                        "unknown token",
                        &self.src[start..self.offset],
                        GO_TOK_INVALID,
                    ),
                };
            }

            // @identifier / @`quoted` / @'str' / @"str"
            if ch == b'@' {
                self.inc();
                match self.peek() {
                    Some(b'@') => {
                        self.inc();
                        while let Some(b) = self.peek() {
                            if is_user_var_char(b) {
                                self.inc();
                            } else {
                                break;
                            }
                        }
                        let lit = self.src[start..self.offset].to_owned();
                        return self.invalid_token("unknown token", &lit, GO_TOK_INVALID);
                    }
                    Some(b'`') => {
                        return match self.scan_quoted_ident() {
                            Some(s) => HintTok::SingleAtIdent(s),
                            None => self.invalid_token(
                                "unknown token",
                                &self.src[start..self.offset],
                                GO_TOK_INVALID,
                            ),
                        };
                    }
                    Some(b'\'' | b'"') => {
                        return match self.scan_string() {
                            Some(s) => HintTok::SingleAtIdent(s),
                            None => self.invalid_token(
                                "unknown token",
                                &self.src[start..self.offset],
                                GO_TOK_INVALID,
                            ),
                        };
                    }
                    _ => {
                        let id_start = self.offset;
                        while let Some(b) = self.peek() {
                            if is_user_var_char(b) {
                                self.inc();
                            } else {
                                break;
                            }
                        }
                        return HintTok::SingleAtIdent(self.src[id_start..self.offset].to_owned());
                    }
                }
            }

            // b'...' / B'...' (bit-value literal) and x'...' / X'...' (hexadecimal literal)
            if matches!(ch, b'b' | b'B') && self.peek_at(1) == Some(b'\'') {
                self.inc();
                if self.scan_string().is_some() {
                    let lit = self.src[start..self.offset].to_owned();
                    return self.invalid_token("bit-value literal", &lit, GO_TOK_BIT_LIT);
                }
                let lit = self.src[start..self.offset].to_owned();
                return self.invalid_token("unknown token", &lit, GO_TOK_INVALID);
            }
            if matches!(ch, b'x' | b'X') && self.peek_at(1) == Some(b'\'') {
                self.inc();
                if self.scan_string().is_some() {
                    let lit = self.src[start..self.offset].to_owned();
                    return self.invalid_token("hexadecimal literal", &lit, GO_TOK_HEX_LIT);
                }
                let lit = self.src[start..self.offset].to_owned();
                return self.invalid_token("unknown token", &lit, GO_TOK_INVALID);
            }

            // Numbers (including 0x..., 0b..., 16M identifiers, decimals, floats).
            if ch.is_ascii_digit()
                || (ch == b'.' && self.peek_at(1).is_some_and(|b| b.is_ascii_digit()))
            {
                return self.scan_number(start);
            }

            // Identifiers & hint keywords.
            if is_ident_start(ch) {
                let lit = self.scan_ident_str(start);
                let upper = lit.to_ascii_uppercase();
                if let Some(kw) = lookup_hint_keyword(&upper) {
                    return HintTok::Kw(kw, lit);
                }
                return HintTok::Ident(lit);
            }

            // Single-character punctuation/operators.
            self.inc();
            if (ch == b'(' || ch == b')') && !self.update_parentheses_depth(ch) {
                return HintTok::Invalid;
            }
            return HintTok::Char(ch);
        }
    }

    fn scan_number(&mut self, start: usize) -> HintTok {
        let ch0 = self.inc().unwrap();
        if ch0 == b'0' {
            match self.peek() {
                Some(b'x' | b'X') => {
                    self.inc();
                    let p1 = self.offset;
                    while let Some(b) = self.peek() {
                        if b.is_ascii_hexdigit() {
                            self.inc();
                        } else {
                            break;
                        }
                    }
                    let p2 = self.offset;
                    if p1 == p2 || self.peek().is_some_and(is_ident_char) {
                        let lit = self.scan_ident_str(start);
                        return HintTok::Ident(lit);
                    }
                    let lit = self.src[start..self.offset].to_owned();
                    if lit.starts_with("0x") {
                        return HintTok::Ident(lit);
                    }
                    return self.invalid_token("hexadecimal literal", &lit, GO_TOK_HEX_LIT);
                }
                Some(b'b') => {
                    self.inc();
                    let p1 = self.offset;
                    while let Some(b) = self.peek() {
                        if b == b'0' || b == b'1' {
                            self.inc();
                        } else {
                            break;
                        }
                    }
                    let p2 = self.offset;
                    if p1 == p2 || self.peek().is_some_and(is_ident_char) {
                        let lit = self.scan_ident_str(start);
                        return HintTok::Ident(lit);
                    }
                    let lit = self.src[start..self.offset].to_owned();
                    return HintTok::Ident(lit);
                }
                _ => {}
            }
        }

        let mut is_dec = ch0 == b'.';
        let mut is_float = false;

        while let Some(b) = self.peek() {
            if b.is_ascii_digit() {
                self.inc();
            } else {
                break;
            }
        }
        if !is_dec && self.peek() == Some(b'.') {
            is_dec = true;
            self.inc();
            while let Some(b) = self.peek() {
                if b.is_ascii_digit() {
                    self.inc();
                } else {
                    break;
                }
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            let mut look = 1;
            if matches!(self.peek_at(look), Some(b'+' | b'-')) {
                look += 1;
            }
            if self.peek_at(look).is_some_and(|b| b.is_ascii_digit()) {
                is_float = true;
                for _ in 0..=look {
                    self.inc();
                }
                while let Some(b) = self.peek() {
                    if b.is_ascii_digit() {
                        self.inc();
                    } else {
                        break;
                    }
                }
            } else if !is_dec {
                // Digits followed by 'e'/'E' without exponent digits (e.g., 16e -> identifier).
                let lit = self.scan_ident_str(start);
                return HintTok::Ident(lit);
            }
        } else if !is_dec && self.peek().is_some_and(is_ident_char) {
            // Digits followed by identifier char (e.g., 16M in SET_VAR(sbs = 16M)).
            let lit = self.scan_ident_str(start);
            return HintTok::Ident(lit);
        }

        let lit = self.src[start..self.offset].to_owned();
        if is_float {
            return self.invalid_token("floating point number", &lit, GO_TOK_FLOAT_LIT);
        }
        if is_dec {
            return self.invalid_token("decimal number", &lit, GO_TOK_DEC_LIT);
        }
        match lit.parse::<u64>() {
            Ok(n) => HintTok::IntLit(n),
            Err(_) => {
                let msg = tidb_message(ErrWarnOptimizerHintInvalidInteger, go_args![lit]);
                self.append_error(ErrWarnOptimizerHintInvalidInteger, msg);
                HintTok::Invalid
            }
        }
    }
}

/// Hint parser implementing Go `hintParser` (`pkg/parser/hintparserimpl.go` + `hintparser.y`).
struct HintParser<'a> {
    lexer: HintScanner<'a>,
    cur: HintTok,
    result: Vec<TableOptimizerHint>,
}

impl<'a> HintParser<'a> {
    // go: newHintParser L1
    fn new(input: &'a str, sql_mode: SQLMode, init_pos: Pos) -> Self {
        let body = input.get(3..).unwrap_or("");
        let mut lexer = HintScanner::new(body, sql_mode, init_pos);
        let cur = lexer.lex();
        Self {
            lexer,
            cur,
            result: Vec::new(),
        }
    }

    fn bump(&mut self) -> HintTok {
        let next = self.lexer.lex();
        std::mem::replace(&mut self.cur, next)
    }

    // go: hintParser.warnUnsupportedHint L1
    fn warn_unsupported_hint(&mut self, name: &str) {
        let msg = tidb_message(
            ErrWarnOptimizerHintUnsupportedHint,
            go_args![name.to_owned()],
        );
        self.lexer
            .append_warn(ErrWarnOptimizerHintUnsupportedHint, msg);
    }

    // go: hintParser.lastErrorAsWarn L1
    fn last_error_as_warn(&mut self) {
        if let Some(err) = self.lexer.errs.pop() {
            self.lexer.warns.push(err);
        }
    }

    fn syntax_error(&mut self) -> Result<(), ()> {
        let err = self.lexer.errorf("");
        self.lexer.errs.push(err);
        Err(())
    }

    fn expect_char(&mut self, ch: u8) -> Result<(), ()> {
        if self.cur == HintTok::Char(ch) {
            self.bump();
            Ok(())
        } else {
            self.syntax_error()
        }
    }

    fn expect_ident(&mut self) -> Result<String, ()> {
        if self.cur.is_identifier() {
            Ok(self.bump().take_identifier().unwrap())
        } else {
            self.syntax_error()?;
            unreachable!()
        }
    }

    fn expect_int(&mut self) -> Result<u64, ()> {
        if let HintTok::IntLit(n) = self.cur {
            self.bump();
            Ok(n)
        } else {
            self.syntax_error()?;
            unreachable!()
        }
    }

    fn expect_string(&mut self) -> Result<String, ()> {
        if matches!(self.cur, HintTok::StringLit(_)) {
            match self.bump() {
                HintTok::StringLit(s) => Ok(s),
                _ => unreachable!(),
            }
        } else {
            self.syntax_error()?;
            unreachable!()
        }
    }

    fn parse_qb_opt(&mut self) -> String {
        if matches!(self.cur, HintTok::SingleAtIdent(_)) {
            match self.bump() {
                HintTok::SingleAtIdent(s) => s,
                _ => unreachable!(),
            }
        } else {
            String::new()
        }
    }

    fn parse_comma_opt(&mut self) {
        if self.cur == HintTok::Char(b',') {
            self.bump();
        }
    }

    fn parse_partition_list(&mut self) -> Result<Vec<CIStr>, ()> {
        let mut out = vec![CIStr::new(&self.expect_ident()?)];
        loop {
            if self.cur == HintTok::Char(b',') {
                self.bump();
                out.push(CIStr::new(&self.expect_ident()?));
            } else if self.cur.is_identifier() {
                out.push(CIStr::new(&self.expect_ident()?));
            } else {
                break;
            }
        }
        Ok(out)
    }

    fn parse_partition_list_opt(&mut self) -> Result<Vec<CIStr>, ()> {
        if matches!(self.cur, HintTok::Kw(HintKw::Partition, _)) {
            self.bump();
            self.expect_char(b'(')?;
            let parts = self.parse_partition_list()?;
            self.expect_char(b')')?;
            Ok(parts)
        } else {
            Ok(Vec::new())
        }
    }

    fn parse_hint_table(&mut self) -> Result<HintTable, ()> {
        let first = self.expect_ident()?;
        if self.cur == HintTok::Char(b'.') {
            self.bump();
            let tbl = self.expect_ident()?;
            let qb = self.parse_qb_opt();
            let parts = self.parse_partition_list_opt()?;
            Ok(HintTable {
                db_name: CIStr::new(&first),
                table_name: CIStr::new(&tbl),
                qb_name: CIStr::new(&qb),
                partition_list: parts,
            })
        } else {
            let qb = self.parse_qb_opt();
            let parts = self.parse_partition_list_opt()?;
            Ok(HintTable {
                db_name: CIStr::default(),
                table_name: CIStr::new(&first),
                qb_name: CIStr::new(&qb),
                partition_list: parts,
            })
        }
    }

    fn parse_hint_table_list(&mut self) -> Result<TableOptimizerHint, ()> {
        let qb = self.parse_qb_opt();
        let first = self.parse_hint_table()?;
        let mut tables = vec![first];
        while self.cur == HintTok::Char(b',') {
            self.bump();
            tables.push(self.parse_hint_table()?);
        }
        Ok(TableOptimizerHint {
            qb_name: CIStr::new(&qb),
            tables,
            ..Default::default()
        })
    }

    fn parse_hint_table_list_opt(&mut self) -> Result<TableOptimizerHint, ()> {
        let qb = self.parse_qb_opt();
        if self.cur == HintTok::Char(b')') {
            return Ok(TableOptimizerHint {
                qb_name: CIStr::new(&qb),
                ..Default::default()
            });
        }
        let first = self.parse_hint_table()?;
        let mut tables = vec![first];
        while self.cur == HintTok::Char(b',') {
            self.bump();
            tables.push(self.parse_hint_table()?);
        }
        Ok(TableOptimizerHint {
            qb_name: CIStr::new(&qb),
            tables,
            ..Default::default()
        })
    }

    fn parse_hint_index_list(&mut self) -> Result<TableOptimizerHint, ()> {
        let qb = self.parse_qb_opt();
        let tbl = self.parse_hint_table()?;
        self.parse_comma_opt();
        let mut indexes = Vec::new();
        if self.cur.is_identifier() {
            indexes.push(CIStr::new(&self.expect_ident()?));
            while self.cur == HintTok::Char(b',') {
                self.bump();
                indexes.push(CIStr::new(&self.expect_ident()?));
            }
        }
        Ok(TableOptimizerHint {
            qb_name: CIStr::new(&qb),
            tables: vec![tbl],
            indexes,
            ..Default::default()
        })
    }

    fn parse_view_name(&mut self) -> Result<HintTable, ()> {
        if self.cur.is_identifier() {
            let tbl = self.expect_ident()?;
            let qb = self.parse_qb_opt();
            Ok(HintTable {
                db_name: CIStr::default(),
                table_name: CIStr::new(&tbl),
                qb_name: CIStr::new(&qb),
                partition_list: Vec::new(),
            })
        } else {
            let qb = self.parse_qb_opt();
            Ok(HintTable {
                db_name: CIStr::default(),
                table_name: CIStr::default(),
                qb_name: CIStr::new(&qb),
                partition_list: Vec::new(),
            })
        }
    }

    fn parse_view_name_list(&mut self) -> Result<Vec<HintTable>, ()> {
        let mut tables = vec![self.parse_view_name()?];
        while self.cur == HintTok::Char(b'.') {
            self.bump();
            tables.push(self.parse_view_name()?);
        }
        Ok(tables)
    }

    fn parse_subquery_strategies_opt(&mut self) -> Result<(), ()> {
        let is_strategy = |t: &HintTok| {
            matches!(
                t,
                HintTok::Kw(
                    HintKw::DupsWeedOut
                        | HintKw::FirstMatch
                        | HintKw::LooseScan
                        | HintKw::Materialization,
                    _
                )
            )
        };
        if is_strategy(&self.cur) {
            self.bump();
            while self.cur == HintTok::Char(b',') {
                self.bump();
                if is_strategy(&self.cur) {
                    self.bump();
                } else {
                    return self.syntax_error();
                }
            }
        }
        Ok(())
    }

    fn parse_value(&mut self) -> Result<String, ()> {
        match &self.cur {
            HintTok::StringLit(_) => self.expect_string(),
            t if t.is_identifier() => self.expect_ident(),
            HintTok::IntLit(n) => {
                let n = *n;
                self.bump();
                Ok(n.to_string())
            }
            HintTok::Char(b'+') => {
                self.bump();
                let n = self.expect_int()?;
                Ok(n.to_string())
            }
            HintTok::Char(b'-') => {
                self.bump();
                let n = self.expect_int()?;
                if n > 9223372036854775808 {
                    let err = self.lexer.errorf(
                        "the Signed Value should be at the range of [-9223372036854775808, 9223372036854775807].",
                    );
                    self.lexer.errs.push(err);
                    Err(())
                } else if n == 9223372036854775808 {
                    Ok(i64::MIN.to_string())
                } else {
                    Ok((-(n as i64)).to_string())
                }
            }
            _ => {
                self.syntax_error()?;
                unreachable!()
            }
        }
    }

    /// Iterative parser for `LeadingTableList` so deep parens (up to 10,000) never overflow stack.
    fn parse_leading_table_list(&mut self) -> Result<LeadingList, ()> {
        let mut stack: Vec<Vec<LeadingItem>> = vec![Vec::new()];
        loop {
            // Expect LeadingTableElement: either '(' LeadingTableList ')' or HintTable.
            while self.cur == HintTok::Char(b'(') {
                self.bump();
                stack.push(Vec::new());
            }
            let tbl = self.parse_hint_table()?;
            stack.last_mut().unwrap().push(LeadingItem::Table(tbl));

            loop {
                if self.cur == HintTok::Char(b',') {
                    self.bump();
                    break; // Parse next LeadingTableElement in current list.
                }
                if stack.len() > 1 {
                    self.expect_char(b')')?;
                    let finished = LeadingList {
                        items: stack.pop().unwrap(),
                    };
                    stack.last_mut().unwrap().push(LeadingItem::List(finished));
                    // Continue checking for ',' or outer ')'.
                } else {
                    return Ok(LeadingList {
                        items: stack.pop().unwrap(),
                    });
                }
            }
        }
    }

    fn parse_storage_hint(&mut self, name: String) -> Result<Vec<TableOptimizerHint>, ()> {
        self.expect_char(b'(')?;
        let qb = self.parse_qb_opt();
        let mut out = Vec::new();
        loop {
            let st_name = match &self.cur {
                HintTok::Kw(HintKw::Tikv | HintKw::Tiflash, _) => match self.bump() {
                    HintTok::Kw(_, s) => s,
                    _ => unreachable!(),
                },
                _ => {
                    self.syntax_error()?;
                    unreachable!()
                }
            };
            self.expect_char(b'[')?;
            let mut h = self.parse_hint_table_list()?;
            self.expect_char(b']')?;
            h.hint_name = CIStr::new(&name);
            h.qb_name = CIStr::new(&qb);
            h.hint_data = Some(HintData::ReadFromStorage(CIStr::new(&st_name)));
            out.push(h);
            if self.cur == HintTok::Char(b',') {
                self.bump();
            } else {
                break;
            }
        }
        self.expect_char(b')')?;
        Ok(out)
    }

    fn parse_pseudo_hint(&mut self, name: String) -> Result<(), ()> {
        self.expect_char(b'(')?;
        match &self.cur {
            HintTok::SingleAtIdent(_) => {
                self.bump();
                self.expect_int()?;
                self.expect_char(b')')?;
            }
            HintTok::IntLit(_) => {
                self.bump();
                self.expect_char(b')')?;
            }
            t if t.is_identifier() => {
                self.expect_ident()?;
                if self.cur == HintTok::Char(b'=') {
                    self.bump();
                    let _ = self.parse_value()?;
                    self.expect_char(b')')?;
                } else {
                    // PartitionList [CommaOpt hintIntLit]
                    loop {
                        if self.cur == HintTok::Char(b',') {
                            self.bump();
                            if matches!(self.cur, HintTok::IntLit(_)) {
                                self.bump();
                                break;
                            }
                            self.expect_ident()?;
                        } else if self.cur.is_identifier() {
                            self.expect_ident()?;
                        } else if matches!(self.cur, HintTok::IntLit(_)) {
                            self.bump();
                            break;
                        } else {
                            break;
                        }
                    }
                    self.expect_char(b')')?;
                }
            }
            _ => return self.syntax_error(),
        }
        self.warn_unsupported_hint(&name);
        Ok(())
    }

    fn parse_one_hint(&mut self, out: &mut Vec<TableOptimizerHint>) -> Result<(), ()> {
        use HintKw::*;
        let tok = self.bump();
        match tok {
            HintTok::Kw(JoinFixedOrder, name) => {
                self.expect_char(b'(')?;
                let _ = self.parse_qb_opt();
                self.expect_char(b')')?;
                self.warn_unsupported_hint(&name);
            }
            HintTok::Kw(JoinOrder | JoinPrefix | JoinSuffix, name) => {
                self.expect_char(b'(')?;
                let _ = self.parse_hint_table_list()?;
                self.expect_char(b')')?;
                self.warn_unsupported_hint(&name);
            }
            HintTok::Kw(Bka | NoBka | Bnl | NoBnl | NoMerge, name) => {
                self.expect_char(b'(')?;
                let _ = self.parse_hint_table_list_opt()?;
                self.expect_char(b')')?;
                self.warn_unsupported_hint(&name);
            }
            HintTok::Kw(
                SmJoin | NoSmJoin | BcJoin | ShuffleJoin | InlJoin | IndexJoin | NoIndexJoin
                | Merge | InlHashJoin | IndexHashJoin | NoIndexHashJoin | SwapJoinInputs
                | NoSwapJoinInputs | InlMergeJoin | IndexMergeJoin | NoIndexMergeJoin | HashJoin
                | NoHashJoin | HashJoinBuild | HashJoinProbe | HypoIndex,
                name,
            ) => {
                self.expect_char(b'(')?;
                let mut h = self.parse_hint_table_list_opt()?;
                self.expect_char(b')')?;
                h.hint_name = CIStr::new(&name);
                out.push(h);
            }
            HintTok::Kw(Leading, name) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                let list = self.parse_leading_table_list()?;
                self.expect_char(b')')?;
                let tables = flatten_leading_list(&list);
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    hint_data: Some(HintData::Leading(list)),
                    tables,
                    indexes: Vec::new(),
                });
            }
            HintTok::Kw(
                IndexMerge | Mrr | NoMrr | NoIcp | NoRangeOptimization | SkipScan | NoSkipScan,
                name,
            ) => {
                self.expect_char(b'(')?;
                let _ = self.parse_hint_index_list()?;
                self.expect_char(b')')?;
                self.warn_unsupported_hint(&name);
            }
            HintTok::Kw(
                UseIndex
                | IgnoreIndex
                | UseIndexMerge
                | ForceIndex
                | OrderIndex
                | NoOrderIndex
                | IndexLookUpPushDown
                | NoIndexLookUpPushDown,
                name,
            ) => {
                self.expect_char(b'(')?;
                let mut h = self.parse_hint_index_list()?;
                self.expect_char(b')')?;
                h.hint_name = CIStr::new(&name);
                out.push(h);
            }
            HintTok::Kw(Semijoin | NoSemijoin, name) => {
                self.expect_char(b'(')?;
                let _ = self.parse_qb_opt();
                self.parse_subquery_strategies_opt()?;
                self.expect_char(b')')?;
                self.warn_unsupported_hint(&name);
            }
            HintTok::Kw(MaxExecutionTime, name) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                let n = self.expect_int()?;
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    hint_data: Some(HintData::MaxExecutionTime(n)),
                    ..Default::default()
                });
            }
            HintTok::Kw(NthPlan, name) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                let n = self.expect_int()?;
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    hint_data: Some(HintData::NthPlan(n as i64)),
                    ..Default::default()
                });
            }
            HintTok::Kw(SetVar, name) => {
                self.expect_char(b'(')?;
                let var_name = self.expect_ident()?;
                self.expect_char(b'=')?;
                let value = self.parse_value()?;
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    hint_data: Some(HintData::SetVar(HintSetVar { var_name, value })),
                    ..Default::default()
                });
            }
            HintTok::Kw(ResourceGroup, name) => {
                self.expect_char(b'(')?;
                let rg = self.expect_ident()?;
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    hint_data: Some(HintData::ResourceGroup(rg)),
                    ..Default::default()
                });
            }
            HintTok::Kw(QbName, name) => {
                self.expect_char(b'(')?;
                let qb = self.expect_ident()?;
                let tables = if self.cur == HintTok::Char(b',') {
                    self.bump();
                    self.parse_view_name_list()?
                } else {
                    Vec::new()
                };
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    tables,
                    ..Default::default()
                });
            }
            HintTok::Kw(MemoryQuota, name) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                let n = self.expect_int()?;
                let unit: u64 = match self.cur {
                    HintTok::Kw(Mb, _) => {
                        self.bump();
                        1024 * 1024
                    }
                    HintTok::Kw(Gb, _) => {
                        self.bump();
                        1024 * 1024 * 1024
                    }
                    _ => {
                        self.syntax_error()?;
                        unreachable!()
                    }
                };
                self.expect_char(b')')?;
                let max_value = (i64::MAX as u64) / unit;
                if n <= max_value {
                    out.push(TableOptimizerHint {
                        hint_name: CIStr::new(&name),
                        qb_name: CIStr::new(&qb),
                        hint_data: Some(HintData::MemoryQuota((n * unit) as i64)),
                        ..Default::default()
                    });
                } else {
                    let msg = tidb_message(ErrWarnMemoryQuotaOverflow, go_args![i64::MAX]);
                    self.lexer.append_error(ErrWarnMemoryQuotaOverflow, msg);
                    self.last_error_as_warn();
                }
            }
            HintTok::Kw(TimeRange, name) => {
                self.expect_char(b'(')?;
                let from = self.expect_string()?;
                self.parse_comma_opt();
                let to = self.expect_string()?;
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    hint_data: Some(HintData::TimeRange(HintTimeRange { from, to })),
                    ..Default::default()
                });
            }
            HintTok::Kw(UseToja | UseCascades, name) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                let val = match self.cur {
                    HintTok::Kw(True, _) => {
                        self.bump();
                        true
                    }
                    HintTok::Kw(False, _) => {
                        self.bump();
                        false
                    }
                    _ => {
                        self.syntax_error()?;
                        unreachable!()
                    }
                };
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    hint_data: Some(HintData::Bool(val)),
                    ..Default::default()
                });
            }
            HintTok::Kw(
                UsePlanCache
                | HashAgg
                | Mpp1PhaseAgg
                | Mpp2PhaseAgg
                | StreamAgg
                | AggToCop
                | LimitToCop
                | NoIndexMerge
                | ReadConsistentReplica
                | IgnorePlanCache
                | StraightJoin
                | SemiJoinRewrite
                | NoDecorrelate,
                name,
            ) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    ..Default::default()
                });
            }
            HintTok::Kw(WriteSlowLog, name) => {
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    ..Default::default()
                });
            }
            HintTok::Kw(QueryType, name) => {
                self.expect_char(b'(')?;
                let qb = self.parse_qb_opt();
                let qt = match self.cur {
                    HintTok::Kw(Olap | Oltp, _) => match self.bump() {
                        HintTok::Kw(_, s) => s,
                        _ => unreachable!(),
                    },
                    _ => {
                        self.syntax_error()?;
                        unreachable!()
                    }
                };
                self.expect_char(b')')?;
                out.push(TableOptimizerHint {
                    hint_name: CIStr::new(&name),
                    qb_name: CIStr::new(&qb),
                    hint_data: Some(HintData::QueryType(CIStr::new(&qt))),
                    ..Default::default()
                });
            }
            HintTok::Kw(ReadFromStorage, name) => {
                let hs = self.parse_storage_hint(name)?;
                out.extend(hs);
            }
            HintTok::Ident(name) => {
                self.parse_pseudo_hint(name)?;
            }
            _ => {
                // Restore `self.cur` isn't needed because `self.lexer.last_scan_offset`
                // and `self.lexer.col` already reflect the token that triggered the error!
                // Wait: `self.bump()` already read the NEXT token, so for an unexpected
                // start-of-hint token we must NOT bump before reporting the error!
                // Handled below by checking `self.cur` before `self.bump()`.
                unreachable!("unexpected token checked before bump")
            }
        }
        Ok(())
    }

    fn can_start_hint(&self) -> bool {
        use HintKw::*;
        matches!(
            self.cur,
            HintTok::Ident(_)
                | HintTok::Kw(
                    JoinFixedOrder
                        | JoinOrder
                        | JoinPrefix
                        | JoinSuffix
                        | Bka
                        | NoBka
                        | Bnl
                        | NoBnl
                        | NoMerge
                        | SmJoin
                        | NoSmJoin
                        | BcJoin
                        | ShuffleJoin
                        | InlJoin
                        | IndexJoin
                        | NoIndexJoin
                        | Merge
                        | InlHashJoin
                        | IndexHashJoin
                        | NoIndexHashJoin
                        | SwapJoinInputs
                        | NoSwapJoinInputs
                        | InlMergeJoin
                        | IndexMergeJoin
                        | NoIndexMergeJoin
                        | HashJoin
                        | NoHashJoin
                        | HashJoinBuild
                        | HashJoinProbe
                        | HypoIndex
                        | Leading
                        | IndexMerge
                        | Mrr
                        | NoMrr
                        | NoIcp
                        | NoRangeOptimization
                        | SkipScan
                        | NoSkipScan
                        | UseIndex
                        | IgnoreIndex
                        | UseIndexMerge
                        | ForceIndex
                        | OrderIndex
                        | NoOrderIndex
                        | IndexLookUpPushDown
                        | NoIndexLookUpPushDown
                        | Semijoin
                        | NoSemijoin
                        | MaxExecutionTime
                        | NthPlan
                        | SetVar
                        | ResourceGroup
                        | QbName
                        | MemoryQuota
                        | TimeRange
                        | UseToja
                        | UseCascades
                        | UsePlanCache
                        | HashAgg
                        | Mpp1PhaseAgg
                        | Mpp2PhaseAgg
                        | StreamAgg
                        | AggToCop
                        | LimitToCop
                        | NoIndexMerge
                        | ReadConsistentReplica
                        | IgnorePlanCache
                        | StraightJoin
                        | SemiJoinRewrite
                        | NoDecorrelate
                        | WriteSlowLog
                        | QueryType
                        | ReadFromStorage,
                    _
                )
        )
    }

    // go: hintParser.parse L1
    fn parse(mut self) -> (Vec<TableOptimizerHint>, Vec<Diagnostic>) {
        let mut hints = Vec::new();
        let ok = (|| -> Result<(), ()> {
            if !self.can_start_hint() {
                return self.syntax_error();
            }
            self.parse_one_hint(&mut hints)?;
            while self.cur != HintTok::Eof {
                if self.cur == HintTok::Char(b',') {
                    self.bump();
                }
                if !self.can_start_hint() {
                    return self.syntax_error();
                }
                self.parse_one_hint(&mut hints)?;
            }
            Ok(())
        })()
        .is_ok();

        if ok {
            self.result = hints;
        }
        let warns = if self.lexer.errs.is_empty() {
            self.lexer.warns
        } else {
            self.lexer.errs
        };
        (self.result, warns)
    }
}

/// Parse an optimizer hint comment (`/*+ ... */`), matching Go `parser.ParseHint`.
// go: ParseHint L1
pub fn parse_hint(
    input: &str,
    sql_mode: SQLMode,
    init_pos: Pos,
) -> (Vec<TableOptimizerHint>, Vec<Diagnostic>) {
    let hp = HintParser::new(input, sql_mode, init_pos);
    hp.parse()
}

/// Grammar action helper for `TableOptimizerHints: hintComment` (`pkg/parser/parser.y:10309-10319`).
// go-part: pkg/parser/yy_parser.go Parser.parseHint L1
pub(crate) fn parse_hint_in_action<L: SrcText + ?Sized>(
    p: &Ctx,
    lexer: &L,
    tok: &Tok,
) -> Vec<TableOptimizerHint> {
    let span = tok_span(tok);
    let prefix = lexer.src_bytes(crate::span::Span::new(0, span.start()));
    let mut line = 1usize;
    let mut col = 0usize;
    for &b in prefix {
        if b == b'\n' {
            line += 1;
            col = 0;
        }
        col += 1;
    }
    let raw = lexer.src_bytes(span);
    let input = crate::go_utf8_replace_per_byte(raw);
    let (hints, warns) = parse_hint(
        &input,
        p.sql_mode,
        Pos {
            line,
            col,
            offset: span.start(),
        },
    );
    if !warns.is_empty() {
        p.warnings.borrow_mut().extend(warns);
    }
    hints
}

/// Format a [`Diagnostic`] using Go `terror.Error.Error()` (`[parser:<code>]<msg>` when `code != 0`).
#[allow(dead_code)]
pub(crate) fn format_parser_diagnostic(d: &Diagnostic) -> String {
    if d.code != 0 {
        format!("[parser:{}]{}", d.code, d.msg)
    } else {
        d.msg.clone()
    }
}

#[allow(dead_code)]
fn _unused_mysql_import() {
    let _ = mysql::ErrParse;
}
