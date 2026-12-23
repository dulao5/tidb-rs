//! go-file: pkg/parser/hintparserimpl.go
//!
//! Optimizer hint scanner and parser, ported from Go TiDB v8.5.8 `pkg/parser/hintparserimpl.go`,
//! `pkg/parser/hintparser.y`, and `pkg/parser/misc.go` (`hintTokenMap`).

use tidb_base::go_args;
use tidb_base::mysql::{
    ErrParse, ErrWarnMemoryQuotaOverflow, ErrWarnOptimizerHintInvalidInteger,
    ErrWarnOptimizerHintInvalidToken, ErrWarnOptimizerHintUnsupportedHint,
    ErrWarnOptimizerHintWrongPos, SQLMode,
};

use crate::actions_rt::{SrcText, Tok, tok_span};
use crate::ctx::{Ctx, Diagnostic, tidb_message};
use crate::hint_ast::{
    HintData, HintSetVar, HintTable, HintTimeRange, LeadingItem, LeadingList, TableOptimizerHint,
    flatten_leading_list,
};
use crate::lexer::MAX_PARENTHESES_DEPTH;
use crate::model::CIStr;

/// Maximum length of the snippet in `ParseErrorWith` (`pkg/parser/mysql/consts.go:ErrTextLength`).
const ERR_TEXT_LENGTH: usize = 80;

/// Go `parser.go` goyacc token IDs reported by `ErrWarnOptimizerHintInvalidToken`.
const GO_TOK_UNDERSCORE_CS: i64 = 57352;
const GO_TOK_DOUBLE_AT_IDENT: i64 = 57355;
const GO_TOK_INVALID: i64 = 57356;
const GO_TOK_ANDAND: i64 = 57358;
const GO_TOK_PIPES: i64 = 57359;
const GO_TOK_NULL: i64 = 57503;
const GO_TOK_FLOAT_LIT: i64 = 58175;
const GO_TOK_DEC_LIT: i64 = 58176;
const GO_TOK_HEX_LIT: i64 = 58178;
const GO_TOK_BIT_LIT: i64 = 58179;
const GO_TOK_ANDNOT: i64 = 58180;
const GO_TOK_ASSIGNMENT_EQ: i64 = 58181;
const GO_TOK_GE: i64 = 58183;
const GO_TOK_LE: i64 = 58184;
const GO_TOK_JSS: i64 = 58185;
const GO_TOK_JUSS: i64 = 58186;
const GO_TOK_LSH: i64 = 58187;
const GO_TOK_NEQ: i64 = 58188;
const GO_TOK_NEQ_SYNONYM: i64 = 58189;
const GO_TOK_NULLEQ: i64 = 58190;
const GO_TOK_PARAM_MARKER: i64 = 58191;
const GO_TOK_RSH: i64 = 58192;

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

/// Raw token produced by `HintScanner::scan_raw`, matching Go `Scanner.scan()` (`pkg/parser/lexer.go`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RawTok {
    Eof,
    IntLit,
    FloatLit,
    DecLit,
    HexLit,
    BitLit,
    Ident,
    QuotedIdent,
    StringLit,
    SingleAtIdent,
    DoubleAtIdent,
    UnderscoreCs,
    Eq,
    Char(u8),
    Other(i64),
}

/// Hint scanner implementing Go `hintScanner` (`pkg/parser/hintparserimpl.go` + embedded `Scanner`).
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

// glue: hint scanner copy of pkg/parser/misc.go isIdentChar (canonical go: in crates/parser/src/lexer.rs)
fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

// glue: hint scanner copy of pkg/parser/misc.go isUserVarChar (canonical go: in crates/parser/src/lexer.rs)
fn is_user_var_char(b: u8) -> bool {
    is_ident_char(b) || b == b'.'
}

/// Matches Go `unicode.IsSpace(rune(b))` for `b: byte`.
fn is_space(b: u8) -> bool {
    matches!(b, b'\t' | b'\n' | 0x0b | 0x0c | b'\r' | b' ' | 0x85 | 0xa0)
}

/// Matches Go `ParseErrorWith` (`pkg/parser/yy_parser.go:252-257`).
fn parse_error_with(errstr: &str, lineno: usize) -> String {
    let snippet = if errstr.len() > ERR_TEXT_LENGTH {
        let mut end = ERR_TEXT_LENGTH;
        while end > 0 && !errstr.is_char_boundary(end) {
            end -= 1;
        }
        &errstr[..end]
    } else {
        errstr
    };
    format!("near '{snippet}' at line {lineno}")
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

    // go: pkg/parser/lexer.go reader.pos L1
    fn pos(&self) -> Pos {
        Pos {
            line: self.line,
            col: self.col,
            offset: self.offset,
        }
    }

    // go: pkg/parser/lexer.go reader.updatePos L1
    fn update_pos(&mut self, p: Pos) {
        self.line = p.line;
        self.col = p.col;
        self.offset = p.offset;
    }

    // go: pkg/parser/lexer.go reader.peek L2 (returns Option<u8> instead of 0 sentinel)
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.offset).copied()
    }

    // go: pkg/parser/lexer.go reader.inc L1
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

    // go: pkg/parser/lexer.go reader.incN L1
    fn inc_n(&mut self, n: usize) {
        for _ in 0..n {
            self.inc();
        }
    }

    // go: pkg/parser/lexer.go reader.readByte L1
    fn read_byte(&mut self) -> u8 {
        self.inc().unwrap_or(0)
    }

    // go: pkg/parser/lexer.go reader.incAsLongAs L1
    fn inc_while<F: Fn(u8) -> bool>(&mut self, pred: F) -> u8 {
        while let Some(b) = self.peek() {
            if !pred(b) {
                return b;
            }
            self.inc();
        }
        0
    }

    // go: pkg/parser/lexer.go reader.data L1
    fn data(&self, from: Pos) -> &'a str {
        &self.src[from.offset..self.offset]
    }

    // glue: hint scanner copy of pkg/parser/lexer.go Scanner.skipWhitespace
    fn skip_whitespace(&mut self) {
        self.inc_while(is_space);
    }

    // go: pkg/parser/lexer.go Scanner.AppendError L2 (stores structured Diagnostic)
    fn append_error(&mut self, code: u16, msg: String) {
        self.errs.push(Diagnostic {
            msg,
            pos: self.base_pos,
            code,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        });
    }

    // go: pkg/parser/lexer.go Scanner.AppendWarn L2 (stores structured Diagnostic)
    fn append_warn(&mut self, code: u16, msg: String) {
        self.warns.push(Diagnostic {
            msg,
            pos: self.base_pos,
            code,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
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
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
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

    // go: pkg/parser/lexer.go scanQuotedIdent L1
    fn scan_quoted_ident(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        self.inc(); // '`'
        let mut out = String::new();
        while let Some(b) = self.inc() {
            if b == b'`' {
                if self.peek() == Some(b'`') {
                    self.inc();
                    out.push('`');
                } else {
                    return (RawTok::QuotedIdent, pos, out);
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
        (RawTok::Other(GO_TOK_INVALID), pos, String::new())
    }

    // go: pkg/parser/lexer.go Scanner.scanString L1
    fn scan_string(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        let quote = self.read_byte();
        let backslash_escape = !self.sql_mode.has_no_backslash_escapes_mode();
        let mut out = String::new();
        while let Some(b) = self.inc() {
            if b == quote {
                if self.peek() == Some(quote) {
                    self.inc();
                    out.push(quote as char);
                } else {
                    return (RawTok::StringLit, pos, out);
                }
            } else if b == b'\\' && backslash_escape {
                let Some(next) = self.inc() else {
                    break;
                };
                match next {
                    b'0' => out.push('\0'),
                    b'b' => out.push('\x08'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'Z' => out.push('\x1a'),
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
        (RawTok::Other(GO_TOK_INVALID), pos, String::new())
    }

    // go: pkg/parser/lexer.go scanIdentifier L1
    fn scan_identifier(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        self.inc_while(is_ident_char);
        (RawTok::Ident, pos, self.data(pos).to_owned())
    }

    // go: pkg/parser/lexer.go scanIdentifierOrString L1
    fn scan_ident_or_string(&mut self) -> (RawTok, String) {
        match self.peek() {
            Some(b'\'' | b'"') => {
                let (tok, _, lit) = self.scan_string();
                (tok, lit)
            }
            Some(b'`') => {
                let (tok, _, lit) = self.scan_quoted_ident();
                (tok, lit)
            }
            Some(ch1) if is_user_var_char(ch1) => {
                let pos = self.pos();
                self.inc_while(is_user_var_char);
                (RawTok::Ident, self.data(pos).to_owned())
            }
            Some(0) | None => (RawTok::Eof, String::new()),
            Some(ch1) => (RawTok::Char(ch1), String::new()),
        }
    }

    // go: pkg/parser/lexer.go Scanner.scanOct L1
    fn scan_oct(&mut self) {
        self.inc_while(|ch| matches!(ch, b'0'..=b'7'));
    }

    // go: pkg/parser/lexer.go Scanner.scanHex L1
    fn scan_hex(&mut self) {
        self.inc_while(|ch| ch.is_ascii_hexdigit());
    }

    // go: pkg/parser/lexer.go Scanner.scanBit L1
    fn scan_bit(&mut self) {
        self.inc_while(|ch| ch == b'0' || ch == b'1');
    }

    // go: pkg/parser/lexer.go Scanner.scanDigits L1
    fn scan_digits(&mut self) {
        self.inc_while(|ch| ch.is_ascii_digit());
    }

    // go: pkg/parser/lexer.go Scanner.scanVersionDigits L1
    fn scan_version_digits(&mut self, minv: usize, maxv: usize) {
        let pos = self.pos();
        for i in 0..maxv {
            if self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.inc();
            } else if i < minv {
                self.update_pos(pos);
                return;
            } else {
                break;
            }
        }
    }

    /// `Scanner.scanFeatureIDs` ([`crate::lexer::scan_feature_ids`]): the reader moves past
    /// a well-formed list, and stays for anything else (no features).
    // glue: the hint scanner's call of Scanner.scanFeatureIDs
    fn scan_feature_ids(&mut self) -> Vec<Vec<u8>> {
        match crate::lexer::scan_feature_ids(&self.bytes[self.offset..]) {
            Some((features, n)) => {
                self.inc_n(n);
                features
            }
            None => Vec::new(),
        }
    }

    // go: pkg/parser/lexer.go startWithXx L1
    fn start_with_xx(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        self.inc();
        if self.peek() == Some(b'\'') {
            self.inc();
            self.scan_hex();
            if self.peek() == Some(b'\'') {
                self.inc();
                return (RawTok::HexLit, pos, self.data(pos).to_owned());
            }
            return (RawTok::Other(GO_TOK_INVALID), pos, String::new());
        }
        self.update_pos(pos);
        self.scan_identifier()
    }

    // go: pkg/parser/lexer.go startWithNn L1
    fn start_with_nn(&mut self) -> (RawTok, Pos, String) {
        let (mut tok, pos, mut lit) = self.scan_identifier();
        if (lit == "N" || lit == "n") && self.peek() == Some(b'\'') {
            tok = RawTok::UnderscoreCs;
            lit = "utf8".to_owned();
        }
        (tok, pos, lit)
    }

    // go: pkg/parser/lexer.go startWithBb L1
    fn start_with_bb(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        self.inc();
        if self.peek() == Some(b'\'') {
            self.inc();
            self.scan_bit();
            if self.peek() == Some(b'\'') {
                self.inc();
                return (RawTok::BitLit, pos, self.data(pos).to_owned());
            }
            return (RawTok::Other(GO_TOK_INVALID), pos, String::new());
        }
        self.update_pos(pos);
        self.scan_identifier()
    }

    // go: pkg/parser/lexer.go startWithAt L1
    fn start_with_at(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        self.inc();

        let (mut tok, mut lit) = self.scan_ident_or_string();
        match tok {
            RawTok::Char(b'@') => {
                self.inc();
                let stream = &self.bytes[pos.offset + 2..];
                let mut prefix = "";
                for v in ["global.", "session.", "local."] {
                    if stream.len() >= v.len()
                        && stream[..v.len()].eq_ignore_ascii_case(v.as_bytes())
                    {
                        prefix = v;
                        self.inc_n(v.len());
                        break;
                    }
                }
                let (t2, l2) = self.scan_ident_or_string();
                match t2 {
                    RawTok::StringLit | RawTok::QuotedIdent => {
                        tok = RawTok::DoubleAtIdent;
                        lit = format!("@@{prefix}{l2}");
                    }
                    RawTok::Ident => {
                        tok = RawTok::DoubleAtIdent;
                        lit = self.data(pos).to_owned();
                    }
                    other => {
                        tok = other;
                        lit = l2;
                    }
                }
            }
            RawTok::Other(GO_TOK_INVALID) => {}
            _ => {
                tok = RawTok::SingleAtIdent;
            }
        }
        (tok, pos, lit)
    }

    // go: pkg/parser/lexer.go startWithNumber L1
    fn start_with_number(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        let mut tok = RawTok::IntLit;
        let ch0 = self.read_byte();
        if ch0 == b'0' {
            tok = RawTok::IntLit;
            match self.peek() {
                Some(b'0'..=b'7') => {
                    self.inc();
                    self.scan_oct();
                }
                Some(b'x' | b'X') => {
                    self.inc();
                    let p1 = self.offset;
                    self.scan_hex();
                    let p2 = self.offset;
                    if p1 == p2 || self.peek().is_some_and(|b| b.is_ascii_digit()) {
                        self.inc_while(is_ident_char);
                        return (RawTok::Ident, pos, self.data(pos).to_owned());
                    }
                    tok = RawTok::HexLit;
                }
                Some(b'b') => {
                    self.inc();
                    let p1 = self.offset;
                    self.scan_bit();
                    let p2 = self.offset;
                    if p1 == p2 || self.peek().is_some_and(|b| b.is_ascii_digit()) {
                        self.inc_while(is_ident_char);
                        return (RawTok::Ident, pos, self.data(pos).to_owned());
                    }
                    tok = RawTok::BitLit;
                }
                Some(b'.') => {
                    return self.scan_float(pos);
                }
                Some(b'B') => {
                    self.inc_while(is_ident_char);
                    return (RawTok::Ident, pos, self.data(pos).to_owned());
                }
                _ => {}
            }
        }

        self.scan_digits();
        let ch_next = self.peek();
        if matches!(ch_next, Some(b'.' | b'e' | b'E')) {
            return self.scan_float(pos);
        }

        if let Some(b) = ch_next
            && is_ident_char(b)
        {
            self.inc_while(is_ident_char);
            return (RawTok::Ident, pos, self.data(pos).to_owned());
        }
        (tok, pos, self.data(pos).to_owned())
    }

    // go: pkg/parser/lexer.go startWithDot L1
    fn start_with_dot(&mut self) -> (RawTok, Pos, String) {
        let pos = self.pos();
        self.inc();
        if self.peek().is_some_and(|b| b.is_ascii_digit()) {
            let (tok, p, l) = self.scan_float(pos);
            if matches!(tok, RawTok::Ident) {
                return (RawTok::Other(GO_TOK_INVALID), p, l);
            }
            return (tok, p, l);
        }
        (RawTok::Char(b'.'), pos, ".".to_owned())
    }

    // go: pkg/parser/lexer.go Scanner.scanFloat L1
    fn scan_float(&mut self, beg: Pos) -> (RawTok, Pos, String) {
        self.update_pos(beg);
        self.scan_digits();
        if self.peek() == Some(b'.') {
            self.inc();
            self.scan_digits();
        }
        let tok = if matches!(self.peek(), Some(b'e' | b'E')) {
            self.inc();
            if matches!(self.peek(), Some(b'-' | b'+')) {
                self.inc();
            }
            if self.peek().is_some_and(|b| b.is_ascii_digit()) {
                self.scan_digits();
                RawTok::FloatLit
            } else {
                self.update_pos(beg);
                self.inc_while(is_ident_char);
                RawTok::Ident
            }
        } else {
            RawTok::DecLit
        };
        (tok, beg, self.data(beg).to_owned())
    }

    /// Mirrors Go `Scanner.scan()` (`pkg/parser/lexer.go:424-640` + `misc.go:93-148`).
    // go: pkg/parser/lexer.go Scanner.scan L2 (hint scanner rule table and scan loop)
    fn scan_raw(&mut self) -> (RawTok, Pos, String) {
        loop {
            if self.peek().is_some_and(is_space) {
                self.skip_whitespace();
            }
            let pos = self.pos();
            let Some(ch0) = self.peek() else {
                return (RawTok::Eof, pos, String::new());
            };

            if ch0 >= 0x80 {
                return self.scan_identifier();
            }

            match ch0 {
                // '#' line comment (`startWithSharp`)
                b'#' => {
                    self.inc_while(|ch| ch != b'\n');
                    continue;
                }
                // '-' / '--' comment / '->' / '->>' (`startWithDash`)
                b'-' => {
                    let rest = &self.bytes[pos.offset..];
                    if rest.starts_with(b"--") && (rest.len() == 2 || is_space(rest[2])) {
                        self.inc_while(|ch| ch != b'\n');
                        continue;
                    }
                    if rest.starts_with(b"->>") {
                        self.inc_n(3);
                        return (RawTok::Other(GO_TOK_JUSS), pos, String::new());
                    }
                    if rest.starts_with(b"->") {
                        self.inc_n(2);
                        return (RawTok::Other(GO_TOK_JSS), pos, String::new());
                    }
                    self.inc();
                    return (RawTok::Char(b'-'), pos, "-".to_owned());
                }
                // '/' or '/* ... */' comment (`startWithSlash`)
                b'/' => {
                    self.inc();
                    if self.peek() != Some(b'*') {
                        return (RawTok::Char(b'/'), pos, "/".to_owned());
                    }
                    self.inc(); // seen '/*'
                    let mut current_char_is_star = false;
                    match self.read_byte() {
                        b'!' => {
                            self.scan_version_digits(5, 5);
                            self.in_bang_comment = true;
                            continue;
                        }
                        b'T' => {
                            if self.peek() == Some(b'!') {
                                self.inc();
                                let features = self.scan_feature_ids();
                                if crate::tidb_feature::can_parse_feature(&features) {
                                    self.in_bang_comment = true;
                                    continue;
                                }
                            }
                        }
                        b'M' => {}
                        b'+' => {
                            // Inside hintScanner, lastKeyword == 0 and keepHint == false,
                            // so nested '/*+' always emits ErrWarnOptimizerHintWrongPos.
                            let msg = tidb_message(ErrWarnOptimizerHintWrongPos, go_args![]);
                            self.append_warn(ErrWarnOptimizerHintWrongPos, msg);
                        }
                        b'*' => {
                            current_char_is_star = true;
                        }
                        _ => {}
                    }
                    let mut closed = false;
                    loop {
                        if current_char_is_star || self.inc_while(|ch| ch != b'*') == b'*' {
                            match self.read_byte() {
                                b'/' => {
                                    closed = true;
                                    break;
                                }
                                b'*' => {
                                    current_char_is_star = true;
                                    continue;
                                }
                                _ => {
                                    current_char_is_star = false;
                                    continue;
                                }
                            }
                        }
                        break;
                    }
                    if closed {
                        continue;
                    }
                    let msg = parse_error_with(self.data(pos), self.line);
                    self.append_error(0, msg);
                    return (RawTok::Eof, pos, String::new());
                }
                // '*' or closing '*/' of bang/hint comment (`startWithStar`)
                b'*' => {
                    self.inc();
                    if self.in_bang_comment && self.peek() == Some(b'/') {
                        self.in_bang_comment = false;
                        self.inc();
                        continue;
                    }
                    return (RawTok::Char(b'*'), pos, "*".to_owned());
                }
                b'@' => return self.start_with_at(),
                b'x' | b'X' => return self.start_with_xx(),
                b'n' | b'N' => return self.start_with_nn(),
                b'b' | b'B' => return self.start_with_bb(),
                b'.' => return self.start_with_dot(),
                b'0'..=b'9' => return self.start_with_number(),
                b'\'' | b'"' => return self.scan_string(),
                b'`' => return self.scan_quoted_ident(),
                b'_' | b'$' | b'a'..=b'z' | b'A'..=b'Z' => return self.scan_identifier(),
                // `ruleTable` operators & punctuation (`pkg/parser/misc.go:98-133`)
                b'=' => {
                    self.inc();
                    return (RawTok::Eq, pos, "=".to_owned());
                }
                b'?' => {
                    self.inc();
                    return (RawTok::Other(GO_TOK_PARAM_MARKER), pos, "?".to_owned());
                }
                b'|' => {
                    self.inc();
                    if self.peek() == Some(b'|') {
                        self.inc();
                        return (RawTok::Other(GO_TOK_PIPES), pos, "||".to_owned());
                    }
                    return (RawTok::Char(b'|'), pos, "|".to_owned());
                }
                b'&' => {
                    self.inc();
                    match self.peek() {
                        Some(b'&') => {
                            self.inc();
                            return (RawTok::Other(GO_TOK_ANDAND), pos, "&&".to_owned());
                        }
                        Some(b'^') => {
                            self.inc();
                            return (RawTok::Other(GO_TOK_ANDNOT), pos, "&^".to_owned());
                        }
                        _ => return (RawTok::Char(b'&'), pos, "&".to_owned()),
                    }
                }
                b':' => {
                    self.inc();
                    if self.peek() == Some(b'=') {
                        self.inc();
                        return (RawTok::Other(GO_TOK_ASSIGNMENT_EQ), pos, ":=".to_owned());
                    }
                    return (RawTok::Char(b':'), pos, ":".to_owned());
                }
                b'<' => {
                    self.inc();
                    match self.peek() {
                        Some(b'=') => {
                            self.inc();
                            if self.peek() == Some(b'>') {
                                self.inc();
                                return (RawTok::Other(GO_TOK_NULLEQ), pos, "<=>".to_owned());
                            }
                            return (RawTok::Other(GO_TOK_LE), pos, "<=".to_owned());
                        }
                        Some(b'>') => {
                            self.inc();
                            return (RawTok::Other(GO_TOK_NEQ_SYNONYM), pos, "<>".to_owned());
                        }
                        Some(b'<') => {
                            self.inc();
                            return (RawTok::Other(GO_TOK_LSH), pos, "<<".to_owned());
                        }
                        _ => return (RawTok::Char(b'<'), pos, "<".to_owned()),
                    }
                }
                b'>' => {
                    self.inc();
                    match self.peek() {
                        Some(b'=') => {
                            self.inc();
                            return (RawTok::Other(GO_TOK_GE), pos, ">=".to_owned());
                        }
                        Some(b'>') => {
                            self.inc();
                            return (RawTok::Other(GO_TOK_RSH), pos, ">>".to_owned());
                        }
                        _ => return (RawTok::Char(b'>'), pos, ">".to_owned()),
                    }
                }
                b'!' => {
                    self.inc();
                    if self.peek() == Some(b'=') {
                        self.inc();
                        return (RawTok::Other(GO_TOK_NEQ), pos, "!=".to_owned());
                    }
                    return (RawTok::Char(b'!'), pos, "!".to_owned());
                }
                b'\\' => {
                    self.inc();
                    if self.peek() == Some(b'N') {
                        self.inc();
                        return (RawTok::Other(GO_TOK_NULL), pos, "\\N".to_owned());
                    }
                    return (RawTok::Char(b'\\'), pos, "\\".to_owned());
                }
                b'+' | b'(' | b')' | b'[' | b']' | b';' | b',' | b'%' | b'^' | b'~' | b'{'
                | b'}' => {
                    self.inc();
                    return (RawTok::Char(ch0), pos, self.data(pos).to_owned());
                }
                _ => {
                    // Not in `ruleTable`: return `invalid` without advancing (matches Go trie root).
                    return (RawTok::Other(GO_TOK_INVALID), pos, String::new());
                }
            }
        }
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
        let (tok, pos, lit) = self.scan_raw();
        self.last_scan_offset = pos.offset;
        if let RawTok::Char(ch) = tok
            && !self.update_parentheses_depth(ch)
        {
            return HintTok::Invalid;
        }
        match tok {
            RawTok::Eof => HintTok::Eof,
            RawTok::IntLit => match lit.parse::<u64>() {
                Ok(n) => HintTok::IntLit(n),
                Err(_) => {
                    let msg = tidb_message(ErrWarnOptimizerHintInvalidInteger, go_args![lit]);
                    self.append_error(ErrWarnOptimizerHintInvalidInteger, msg);
                    HintTok::Invalid
                }
            },
            RawTok::SingleAtIdent => HintTok::SingleAtIdent(lit),
            RawTok::Ident => {
                let upper = lit.to_ascii_uppercase();
                if let Some(kw) = lookup_hint_keyword(&upper) {
                    HintTok::Kw(kw, lit)
                } else {
                    HintTok::Ident(lit)
                }
            }
            RawTok::StringLit => {
                if self.sql_mode.has_ansi_quotes_mode() && self.bytes.get(pos.offset) == Some(&b'"')
                {
                    HintTok::Ident(lit)
                } else {
                    HintTok::StringLit(lit)
                }
            }
            RawTok::BitLit => {
                if lit.starts_with("0b") {
                    HintTok::Ident(lit)
                } else {
                    self.invalid_token("bit-value literal", &lit, GO_TOK_BIT_LIT)
                }
            }
            RawTok::HexLit => {
                if lit.starts_with("0x") {
                    HintTok::Ident(lit)
                } else {
                    self.invalid_token("hexadecimal literal", &lit, GO_TOK_HEX_LIT)
                }
            }
            RawTok::QuotedIdent => HintTok::Ident(lit),
            RawTok::Eq => HintTok::Char(b'='),
            RawTok::FloatLit => self.invalid_token("floating point number", &lit, GO_TOK_FLOAT_LIT),
            RawTok::DecLit => self.invalid_token("decimal number", &lit, GO_TOK_DEC_LIT),
            RawTok::Char(ch) => HintTok::Char(ch),
            RawTok::DoubleAtIdent => {
                self.invalid_token("unknown token", &lit, GO_TOK_DOUBLE_AT_IDENT)
            }
            RawTok::UnderscoreCs => self.invalid_token("unknown token", &lit, GO_TOK_UNDERSCORE_CS),
            RawTok::Other(tok_id) => self.invalid_token("unknown token", &lit, tok_id),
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
// go: pkg/parser/yy_parser.go Parser.parseHint L1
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
