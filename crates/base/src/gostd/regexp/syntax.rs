//! L1 port of Go 1.25.12 `regexp/syntax` parser (`parse.go` and `regexp.go` AST types).
//!
//! go-file: $GOROOT/src/regexp/syntax/parse.go
//! go-file: $GOROOT/src/regexp/syntax/regexp.go

use std::fmt;

use crate::gostd::regexp::perl_groups::{CharGroup, perl_group, posix_group};
use crate::gostd::{Range16, RangeTable, simple_fold, unicode_regexp_tables as ut};

/// Maximum Unicode code point (`unicode.MaxRune`).
pub const MAX_RUNE: u32 = 0x0010_FFFF;
/// Replacement character (`utf8.RuneError`).
const RUNE_ERROR: u32 = 0xFFFD;
/// Minimum and maximum runes involved in Go `unicode.SimpleFold` (`parse.go:2005-2006`).
const MIN_FOLD: u32 = 0x0041;
const MAX_FOLD: u32 = 0x1E943;

/// An `ErrorCode` describes a failure to parse a regular expression (`syntax.ErrorCode`).
// go-std: regexp/syntax.ErrorCode L1
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    InternalError,
    InvalidCharClass,
    InvalidCharRange,
    InvalidEscape,
    InvalidNamedCapture,
    InvalidPerlOp,
    InvalidRepeatOp,
    InvalidRepeatSize,
    InvalidUTF8,
    MissingBracket,
    MissingParen,
    MissingRepeatArgument,
    TrailingBackslash,
    UnexpectedParen,
    NestingDepth,
    Large,
}

impl ErrorCode {
    /// Returns Go's exact `ErrorCode.String()` text.
    // go-std: regexp/syntax.ErrorCode.String L1
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InternalError => "regexp/syntax: internal error",
            Self::InvalidCharClass => "invalid character class",
            Self::InvalidCharRange => "invalid character class range",
            Self::InvalidEscape => "invalid escape sequence",
            Self::InvalidNamedCapture => "invalid named capture",
            Self::InvalidPerlOp => "invalid or unsupported Perl syntax",
            Self::InvalidRepeatOp => "invalid nested repetition operator",
            Self::InvalidRepeatSize => "invalid repeat count",
            Self::InvalidUTF8 => "invalid UTF-8",
            Self::MissingBracket => "missing closing ]",
            Self::MissingParen => "missing closing )",
            Self::MissingRepeatArgument => "missing argument to repetition operator",
            Self::TrailingBackslash => "trailing backslash at end of expression",
            Self::UnexpectedParen => "unexpected )",
            Self::NestingDepth => "expression nests too deeply",
            Self::Large => "expression too large",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An `Error` describes a failure to parse a regular expression and gives the offending expression.
// go-std: regexp/syntax.Error L1
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    pub code: ErrorCode,
    /// Raw Go string bytes of the offending sub-expression (may contain invalid UTF-8).
    pub expr: Vec<u8>,
}

impl Error {
    fn new(code: ErrorCode, expr: &[u8]) -> Self {
        Self {
            code,
            expr: expr.to_vec(),
        }
    }

    /// Formats Go's exact `(*Error).Error()` byte string:
    /// `"error parsing regexp: " + code + ": `" + expr + "`"`.
    // go-std: regexp/syntax.Error.Error L1
    pub fn to_bytes(&self) -> Vec<u8> {
        let code = self.code.as_str().as_bytes();
        let mut out = Vec::with_capacity(22 + code.len() + 3 + self.expr.len() + 1);
        out.extend_from_slice(b"error parsing regexp: ");
        out.extend_from_slice(code);
        out.extend_from_slice(b": `");
        out.extend_from_slice(&self.expr);
        out.push(b'`');
        out
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "error parsing regexp: {}: `{}`",
            self.code.as_str(),
            String::from_utf8_lossy(&self.expr)
        )
    }
}

impl std::error::Error for Error {}

/// `Flags` control the behavior of the parser and record information about regexp context.
// go-std: regexp/syntax.Flags L1
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flags(pub u16);

impl Flags {
    pub const FOLD_CASE: Self = Self(1 << 0);
    pub const LITERAL: Self = Self(1 << 1);
    pub const CLASS_NL: Self = Self(1 << 2);
    pub const DOT_NL: Self = Self(1 << 3);
    pub const ONE_LINE: Self = Self(1 << 4);
    pub const NON_GREEDY: Self = Self(1 << 5);
    pub const PERL_X: Self = Self(1 << 6);
    pub const UNICODE_GROUPS: Self = Self(1 << 7);
    pub const WAS_DOLLAR: Self = Self(1 << 8);
    pub const SIMPLE: Self = Self(1 << 9);

    pub const MATCH_NL: Self = Self(Self::CLASS_NL.0 | Self::DOT_NL.0);
    pub const PERL: Self =
        Self(Self::CLASS_NL.0 | Self::ONE_LINE.0 | Self::PERL_X.0 | Self::UNICODE_GROUPS.0);
    pub const POSIX: Self = Self(0);

    #[inline]
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }
}

impl std::ops::BitOr for Flags {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}
impl std::ops::BitOrAssign for Flags {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}
impl std::ops::BitAnd for Flags {
    type Output = Self;
    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}
impl std::ops::BitAndAssign for Flags {
    fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
    }
}
impl std::ops::BitXorAssign for Flags {
    fn bitxor_assign(&mut self, rhs: Self) {
        self.0 ^= rhs.0;
    }
}
impl std::ops::Not for Flags {
    type Output = Self;
    fn not(self) -> Self {
        Self(!self.0)
    }
}

/// Regular expression AST operator (`syntax.Op`).
// go-std: regexp/syntax.Op L1
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Op {
    NoMatch = 1,
    EmptyMatch = 2,
    Literal = 3,
    CharClass = 4,
    AnyCharNotNL = 5,
    AnyChar = 6,
    BeginLine = 7,
    EndLine = 8,
    BeginText = 9,
    EndText = 10,
    WordBoundary = 11,
    NoWordBoundary = 12,
    Capture = 13,
    Star = 14,
    Plus = 15,
    Quest = 16,
    Repeat = 17,
    Concat = 18,
    Alternate = 19,
    // Pseudo-ops for parsing stack (`opPseudo = 128`).
    LeftParen = 128,
    VerticalBar = 129,
}

impl Op {
    #[inline]
    fn is_pseudo(self) -> bool {
        (self as u8) >= 128
    }
}

/// A node in a Go `regexp/syntax` parse tree (`syntax.Regexp`).
// go-std: regexp/syntax.Regexp L1
#[derive(Clone, Debug)]
pub struct Regexp {
    pub op: Op,
    pub flags: Flags,
    pub sub: Vec<Regexp>,
    /// Matched Unicode code points (`Op::Literal`) or inclusive `[lo, hi]` pairs (`Op::CharClass`).
    pub rune: Vec<u32>,
    pub min: i32,
    pub max: i32,
    pub cap: usize,
    pub name: String,
    height: u32,
    size: i64,
}

impl Regexp {
    fn new(op: Op) -> Self {
        Self {
            op,
            flags: Flags(0),
            sub: Vec::new(),
            rune: Vec::new(),
            min: 0,
            max: 0,
            cap: 0,
            name: String::new(),
            height: 1,
            size: 1,
        }
    }

    /// Structural equality matching Go `(*Regexp).Equal` (`regexp.go:64-100`).
    // go-std: regexp/syntax.Regexp.Equal L1
    pub fn equal(&self, other: &Self) -> bool {
        if self.op != other.op {
            return false;
        }
        match self.op {
            Op::EndText => (self.flags & Flags::WAS_DOLLAR) == (other.flags & Flags::WAS_DOLLAR),
            Op::Literal | Op::CharClass => self.rune == other.rune,
            Op::Alternate | Op::Concat => {
                self.sub.len() == other.sub.len()
                    && self.sub.iter().zip(&other.sub).all(|(a, b)| a.equal(b))
            }
            Op::Star | Op::Plus | Op::Quest => {
                (self.flags & Flags::NON_GREEDY) == (other.flags & Flags::NON_GREEDY)
                    && self.sub[0].equal(&other.sub[0])
            }
            Op::Repeat => {
                (self.flags & Flags::NON_GREEDY) == (other.flags & Flags::NON_GREEDY)
                    && self.min == other.min
                    && self.max == other.max
                    && self.sub[0].equal(&other.sub[0])
            }
            Op::Capture => {
                self.cap == other.cap && self.name == other.name && self.sub[0].equal(&other.sub[0])
            }
            _ => true,
        }
    }

    /// Recomputes cached `height` and `size` matching Go `calcHeight` / `calcSize`.
    fn recompute_metrics(&mut self) {
        let mut h = 1u32;
        for s in &self.sub {
            h = h.max(1 + s.height);
        }
        self.height = h;
        let sz: i64 = match self.op {
            Op::Literal => self.rune.len() as i64,
            Op::Capture | Op::Star => 2 + self.sub[0].size,
            Op::Plus | Op::Quest => 1 + self.sub[0].size,
            Op::Concat => self.sub.iter().map(|s| s.size).sum(),
            Op::Alternate => {
                let mut sum: i64 = self.sub.iter().map(|s| s.size).sum();
                if self.sub.len() > 1 {
                    sum += (self.sub.len() as i64) - 1;
                }
                sum
            }
            Op::Repeat => {
                let sub = self.sub[0].size;
                if self.max == -1 {
                    if self.min == 0 {
                        2 + sub
                    } else {
                        1 + i64::from(self.min).saturating_mul(sub)
                    }
                } else {
                    i64::from(self.max)
                        .saturating_mul(sub)
                        .saturating_add(i64::from(self.max - self.min))
                }
            }
            _ => 1,
        };
        self.size = sz.max(1);
    }

    /// Returns the highest capturing group index in this tree (`(*Regexp).MaxCap`).
    // go-std: regexp/syntax.Regexp.MaxCap L1
    pub fn max_cap(&self) -> usize {
        let mut m = if self.op == Op::Capture { self.cap } else { 0 };
        for sub in &self.sub {
            m = m.max(sub.max_cap());
        }
        m
    }

    /// Returns capture group names indexed by capture number (`names[0] == ""`).
    // go-std: regexp/syntax.Regexp.CapNames L1
    pub fn cap_names(&self) -> Vec<String> {
        let mut names = vec![String::new(); self.max_cap() + 1];
        self.fill_cap_names(&mut names);
        names
    }

    fn fill_cap_names(&self, names: &mut [String]) {
        if self.op == Op::Capture && !self.name.is_empty() {
            names[self.cap] = self.name.clone();
        }
        for sub in &self.sub {
            sub.fill_cap_names(names);
        }
    }
}

// Limits matching Go `regexp/syntax/parse.go:94-125`.
const MAX_HEIGHT: u32 = 1000;
const INST_SIZE: i64 = 5 * 8;
const MAX_SIZE: i64 = (128 << 20) / INST_SIZE;
const MAX_RUNES: usize = (128 << 20) / 4;

struct Parser<'a> {
    flags: Flags,
    stack: Vec<Regexp>,
    num_cap: usize,
    whole_regexp: &'a [u8],
    tmp_class: Vec<u32>,
    num_regexp: usize,
    free_count: usize,
    num_runes: usize,
    repeats: i64,
    check_size_active: bool,
}

impl<'a> Parser<'a> {
    fn new(whole_regexp: &'a [u8], flags: Flags) -> Self {
        Self {
            flags,
            stack: Vec::new(),
            num_cap: 0,
            whole_regexp,
            tmp_class: Vec::new(),
            num_regexp: 0,
            free_count: 0,
            num_runes: 0,
            repeats: 1,
            check_size_active: false,
        }
    }

    // go-std: regexp/syntax.parser.newRegexp L1
    fn new_regexp(&mut self, op: Op) -> Regexp {
        if self.free_count > 0 {
            self.free_count -= 1;
        } else {
            self.num_regexp += 1;
        }
        Regexp::new(op)
    }

    // go-std: regexp/syntax.parser.reuse L1
    fn reuse(&mut self) {
        self.free_count += 1;
    }

    // go-std: regexp/syntax.parser.checkLimits L1
    fn check_limits(&mut self, re: &mut Regexp) -> Result<(), Error> {
        if self.num_runes > MAX_RUNES {
            return Err(Error::new(ErrorCode::Large, self.whole_regexp));
        }
        re.recompute_metrics();
        self.check_size(re)?;
        self.check_height(re)
    }

    // go-std: regexp/syntax.parser.checkSize L1
    fn check_size(&mut self, re: &Regexp) -> Result<(), Error> {
        if !self.check_size_active {
            if re.op == Op::Repeat {
                let mut n = re.max;
                if n == -1 {
                    n = re.min;
                }
                if n <= 0 {
                    n = 1;
                }
                let n64 = i64::from(n);
                if n64 > MAX_SIZE / self.repeats {
                    self.repeats = MAX_SIZE;
                } else {
                    self.repeats *= n64;
                }
            }
            if (self.num_regexp as i64) < MAX_SIZE / self.repeats {
                return Ok(());
            }
            self.check_size_active = true;
            for item in &self.stack {
                if item.size > MAX_SIZE {
                    return Err(Error::new(ErrorCode::Large, self.whole_regexp));
                }
            }
        }
        if re.size > MAX_SIZE {
            return Err(Error::new(ErrorCode::Large, self.whole_regexp));
        }
        Ok(())
    }

    // go-std: regexp/syntax.parser.checkHeight L1
    fn check_height(&self, re: &Regexp) -> Result<(), Error> {
        if self.num_regexp < MAX_HEIGHT as usize {
            return Ok(());
        }
        if re.height > MAX_HEIGHT {
            return Err(Error::new(ErrorCode::NestingDepth, self.whole_regexp));
        }
        Ok(())
    }

    // go-std: regexp/syntax.parser.push L1
    fn push(&mut self, mut re: Regexp) -> Result<(), Error> {
        self.num_runes += re.rune.len();
        if re.op == Op::CharClass && re.rune.len() == 2 && re.rune[0] == re.rune[1] {
            // Single rune.
            if self.maybe_concat(Some(re.rune[0]), self.flags & !Flags::FOLD_CASE) {
                return Ok(());
            }
            re.op = Op::Literal;
            re.rune.truncate(1);
            re.flags = self.flags & !Flags::FOLD_CASE;
        } else if (re.op == Op::CharClass
            && re.rune.len() == 4
            && re.rune[0] == re.rune[1]
            && re.rune[2] == re.rune[3]
            && simple_fold_u32(re.rune[0]) == re.rune[2]
            && simple_fold_u32(re.rune[2]) == re.rune[0])
            || (re.op == Op::CharClass
                && re.rune.len() == 2
                && re.rune[0] + 1 == re.rune[1]
                && simple_fold_u32(re.rune[0]) == re.rune[1]
                && simple_fold_u32(re.rune[1]) == re.rune[0])
        {
            // Case-insensitive rune like [Aa] or [Δδ].
            if self.maybe_concat(Some(re.rune[0]), self.flags | Flags::FOLD_CASE) {
                return Ok(());
            }
            re.op = Op::Literal;
            re.rune.truncate(1);
            re.flags = self.flags | Flags::FOLD_CASE;
        } else {
            self.maybe_concat(None, Flags(0));
        }
        self.check_limits(&mut re)?;
        self.stack.push(re);
        Ok(())
    }

    // go-std: regexp/syntax.parser.maybeConcat L1
    fn maybe_concat(&mut self, r: Option<u32>, flags: Flags) -> bool {
        let n = self.stack.len();
        if n < 2 {
            return false;
        }
        let ok = self.stack[n - 1].op == Op::Literal
            && self.stack[n - 2].op == Op::Literal
            && (self.stack[n - 1].flags & Flags::FOLD_CASE)
                == (self.stack[n - 2].flags & Flags::FOLD_CASE);
        if !ok {
            return false;
        }
        let mut re1 = self.stack.pop().unwrap();
        let re2 = self.stack.last_mut().unwrap();
        re2.rune.extend_from_slice(&re1.rune);
        re2.recompute_metrics();
        if let Some(ch) = r {
            re1.rune.clear();
            re1.rune.push(ch);
            re1.flags = flags;
            re1.recompute_metrics();
            self.stack.push(re1);
            return true;
        }
        self.reuse();
        false
    }

    // go-std: regexp/syntax.parser.literal L1
    fn literal(&mut self, mut r: u32) -> Result<(), Error> {
        let mut re = self.new_regexp(Op::Literal);
        re.flags = self.flags;
        if self.flags.contains(Flags::FOLD_CASE) {
            r = min_fold_rune(r);
        }
        re.rune.push(r);
        self.push(re)
    }

    // go-std: regexp/syntax.parser.op L1
    fn op(&mut self, op: Op) -> Result<&mut Regexp, Error> {
        let mut re = self.new_regexp(op);
        re.flags = self.flags;
        self.push(re)?;
        Ok(self.stack.last_mut().unwrap())
    }

    // go-std: regexp/syntax.parser.repeat L1
    fn repeat(
        &mut self,
        op: Op,
        min: i32,
        max: i32,
        before: &'a [u8],
        mut after: &'a [u8],
        last_repeat: &'a [u8],
    ) -> Result<&'a [u8], Error> {
        let mut flags = self.flags;
        if self.flags.contains(Flags::PERL_X) {
            if after.first() == Some(&b'?') {
                after = &after[1..];
                flags ^= Flags::NON_GREEDY;
            }
            if !last_repeat.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidRepeatOp,
                    &last_repeat[..last_repeat.len() - after.len()],
                ));
            }
        }
        if self.stack.is_empty() || self.stack.last().unwrap().op.is_pseudo() {
            return Err(Error::new(
                ErrorCode::MissingRepeatArgument,
                &before[..before.len() - after.len()],
            ));
        }
        let sub = self.stack.pop().unwrap();
        let mut re = self.new_regexp(op);
        re.min = min;
        re.max = max;
        re.flags = flags;
        re.sub.push(sub);
        self.check_limits(&mut re)?;
        if op == Op::Repeat && (min >= 2 || max >= 2) && !repeat_is_valid(&re, 1000) {
            return Err(Error::new(
                ErrorCode::InvalidRepeatSize,
                &before[..before.len() - after.len()],
            ));
        }
        self.stack.push(re);
        Ok(after)
    }

    // go-std: regexp/syntax.parser.concat L1
    fn concat(&mut self) -> Result<(), Error> {
        self.maybe_concat(None, Flags(0));
        let mut i = self.stack.len();
        while i > 0 && !self.stack[i - 1].op.is_pseudo() {
            i -= 1;
        }
        let subs: Vec<Regexp> = self.stack.drain(i..).collect();
        if subs.is_empty() {
            let re = self.new_regexp(Op::EmptyMatch);
            return self.push(re);
        }
        let re = self.collapse(subs, Op::Concat)?;
        self.push(re)
    }

    // go-std: regexp/syntax.parser.alternate L1
    fn alternate(&mut self) -> Result<(), Error> {
        let mut i = self.stack.len();
        while i > 0 && !self.stack[i - 1].op.is_pseudo() {
            i -= 1;
        }
        let mut subs: Vec<Regexp> = self.stack.drain(i..).collect();
        if let Some(last) = subs.last_mut() {
            clean_alt(last);
        }
        if subs.is_empty() {
            let re = self.new_regexp(Op::NoMatch);
            return self.push(re);
        }
        let re = self.collapse(subs, Op::Alternate)?;
        self.push(re)
    }

    // go-std: regexp/syntax.parser.collapse L1
    fn collapse(&mut self, subs: Vec<Regexp>, op: Op) -> Result<Regexp, Error> {
        if subs.len() == 1 {
            return Ok(subs.into_iter().next().unwrap());
        }
        let mut re = self.new_regexp(op);
        for sub in subs {
            if sub.op == op {
                re.sub.extend(sub.sub);
                self.reuse();
            } else {
                re.sub.push(sub);
            }
        }
        if op == Op::Alternate {
            re.sub = self.factor(re.sub)?;
            if re.sub.len() == 1 {
                self.reuse();
                return Ok(re.sub.pop().unwrap());
            }
        }
        re.recompute_metrics();
        Ok(re)
    }

    // go-std: regexp/syntax.parser.factor L1
    fn factor(&mut self, mut sub: Vec<Regexp>) -> Result<Vec<Regexp>, Error> {
        if sub.len() < 2 {
            return Ok(sub);
        }

        // Round 1: Factor out common literal prefixes.
        let mut str_runes: Vec<u32> = Vec::new();
        let mut str_flags = Flags(0);
        let mut start = 0usize;
        let mut out: Vec<Regexp> = Vec::with_capacity(sub.len());
        let len = sub.len();
        let mut i = 0usize;
        while i <= len {
            let mut istr: Option<(Vec<u32>, Flags)> = None;
            if i < len
                && let Some((r, fl)) = leading_string(&sub[i])
            {
                if fl == str_flags {
                    let same = str_runes
                        .iter()
                        .zip(r.iter())
                        .take_while(|(a, b)| a == b)
                        .count();
                    if same > 0 {
                        str_runes.truncate(same);
                        i += 1;
                        continue;
                    }
                }
                istr = Some((r.to_vec(), fl));
            }
            if i == start {
                // empty run
            } else if i == start + 1 {
                out.push(std::mem::replace(
                    &mut sub[start],
                    Regexp::new(Op::EmptyMatch),
                ));
            } else {
                let mut prefix = self.new_regexp(Op::Literal);
                prefix.flags = str_flags;
                prefix.rune = str_runes.clone();
                prefix.recompute_metrics();
                let mut group = Vec::with_capacity(i - start);
                for item in &mut sub[start..i] {
                    let owned = std::mem::replace(item, Regexp::new(Op::EmptyMatch));
                    let mut stripped = self.remove_leading_string(owned, str_runes.len());
                    self.check_limits(&mut stripped)?;
                    group.push(stripped);
                }
                let suffix = self.collapse(group, Op::Alternate)?;
                let mut re = self.new_regexp(Op::Concat);
                re.sub.push(prefix);
                re.sub.push(suffix);
                re.recompute_metrics();
                out.push(re);
            }
            start = i;
            if let Some((r, fl)) = istr {
                str_runes = r;
                str_flags = fl;
            } else {
                str_runes.clear();
                str_flags = Flags(0);
            }
            i += 1;
        }
        sub = out;

        // Round 2: Factor out common simple prefixes (char class or fixed repeat of char class).
        let mut start = 0usize;
        let mut out: Vec<Regexp> = Vec::with_capacity(sub.len());
        let len = sub.len();
        let mut has_first = false;
        let mut i = 0usize;
        while i <= len {
            let matches_first = if i < len && has_first {
                if let (Some(first), Some(ifirst)) =
                    (leading_regexp(&sub[start]), leading_regexp(&sub[i]))
                {
                    first.equal(ifirst)
                        && (is_char_class(first)
                            || (first.op == Op::Repeat
                                && first.min == first.max
                                && is_char_class(&first.sub[0])))
                } else {
                    false
                }
            } else {
                false
            };
            if matches_first {
                i += 1;
                continue;
            }
            if i == start {
                // empty run
            } else if i == start + 1 {
                out.push(std::mem::replace(
                    &mut sub[start],
                    Regexp::new(Op::EmptyMatch),
                ));
            } else {
                let first_item = std::mem::replace(&mut sub[start], Regexp::new(Op::EmptyMatch));
                let (prefix, mut stripped_first) = self.split_leading_regexp(first_item, false);
                self.check_limits(&mut stripped_first)?;
                let mut group = Vec::with_capacity(i - start);
                group.push(stripped_first);
                for item in &mut sub[start + 1..i] {
                    let owned = std::mem::replace(item, Regexp::new(Op::EmptyMatch));
                    let (_, mut stripped) = self.split_leading_regexp(owned, true);
                    self.check_limits(&mut stripped)?;
                    group.push(stripped);
                }
                let suffix = self.collapse(group, Op::Alternate)?;
                let mut re = self.new_regexp(Op::Concat);
                re.sub.push(prefix);
                re.sub.push(suffix);
                re.recompute_metrics();
                out.push(re);
            }
            start = i;
            has_first = i < len && leading_regexp(&sub[i]).is_some();
            i += 1;
        }
        sub = out;

        // Round 3: Collapse runs of single literals / char classes into one char class.
        let mut start = 0usize;
        let mut out: Vec<Regexp> = Vec::with_capacity(sub.len());
        let len = sub.len();
        let mut i = 0usize;
        while i <= len {
            if i < len && is_char_class(&sub[i]) {
                i += 1;
                continue;
            }
            if i == start {
                // empty run
            } else if i == start + 1 {
                out.push(std::mem::replace(
                    &mut sub[start],
                    Regexp::new(Op::EmptyMatch),
                ));
            } else {
                let mut max_idx = start;
                for j in start + 1..i {
                    if sub[max_idx].op < sub[j].op
                        || (sub[max_idx].op == sub[j].op
                            && sub[max_idx].rune.len() < sub[j].rune.len())
                    {
                        max_idx = j;
                    }
                }
                sub.swap(start, max_idx);
                let mut dst = std::mem::replace(&mut sub[start], Regexp::new(Op::EmptyMatch));
                for item in &sub[start + 1..i] {
                    merge_char_class(&mut dst, item);
                    self.reuse();
                }
                clean_alt(&mut dst);
                dst.recompute_metrics();
                out.push(dst);
            }
            if i < len {
                out.push(std::mem::replace(&mut sub[i], Regexp::new(Op::EmptyMatch)));
            }
            start = i + 1;
            i += 1;
        }
        sub = out;

        // Round 4: Collapse runs of empty matches into a single empty match.
        let mut out: Vec<Regexp> = Vec::with_capacity(sub.len());
        for item in sub {
            if item.op == Op::EmptyMatch && out.last().is_some_and(|prev| prev.op == Op::EmptyMatch)
            {
                continue;
            }
            out.push(item);
        }
        Ok(out)
    }

    // go-std: regexp/syntax.parser.removeLeadingString L1
    fn remove_leading_string(&mut self, mut re: Regexp, n: usize) -> Regexp {
        if re.op == Op::Concat && !re.sub.is_empty() {
            let first = std::mem::replace(&mut re.sub[0], Regexp::new(Op::EmptyMatch));
            let stripped = self.remove_leading_string(first, n);
            if stripped.op == Op::EmptyMatch {
                self.reuse();
                match re.sub.len() {
                    0 | 1 => {
                        re.op = Op::EmptyMatch;
                        re.sub.clear();
                    }
                    2 => {
                        self.reuse();
                        return re.sub.pop().unwrap();
                    }
                    _ => {
                        re.sub.remove(0);
                    }
                }
            } else {
                re.sub[0] = stripped;
            }
            re.recompute_metrics();
            return re;
        }
        if re.op == Op::Literal {
            re.rune.drain(..n);
            if re.rune.is_empty() {
                re.op = Op::EmptyMatch;
            }
            re.recompute_metrics();
        }
        re
    }

    // go-std: regexp/syntax.parser.removeLeadingRegexp L1
    fn split_leading_regexp(&mut self, mut re: Regexp, reuse_removed: bool) -> (Regexp, Regexp) {
        if re.op == Op::Concat && !re.sub.is_empty() {
            let prefix = re.sub.remove(0);
            if reuse_removed {
                self.reuse();
            }
            match re.sub.len() {
                0 => {
                    re.op = Op::EmptyMatch;
                    re.recompute_metrics();
                    (prefix, re)
                }
                1 => {
                    self.reuse();
                    (prefix, re.sub.pop().unwrap())
                }
                _ => {
                    re.recompute_metrics();
                    (prefix, re)
                }
            }
        } else {
            if reuse_removed {
                self.reuse();
            }
            let empty = self.new_regexp(Op::EmptyMatch);
            (re, empty)
        }
    }

    // go-std: regexp/syntax.parser.parseVerticalBar L1
    fn parse_vertical_bar(&mut self) -> Result<(), Error> {
        self.concat()?;
        if !self.swap_vertical_bar() {
            self.op(Op::VerticalBar)?;
        }
        Ok(())
    }

    // go-std: regexp/syntax.parser.swapVerticalBar L1
    fn swap_vertical_bar(&mut self) -> bool {
        let n = self.stack.len();
        if n >= 3
            && self.stack[n - 2].op == Op::VerticalBar
            && is_char_class(&self.stack[n - 1])
            && is_char_class(&self.stack[n - 3])
        {
            if self.stack[n - 1].op > self.stack[n - 3].op {
                self.stack.swap(n - 1, n - 3);
            }
            let re1 = self.stack.pop().unwrap();
            let re3 = &mut self.stack[n - 3];
            merge_char_class(re3, &re1);
            re3.recompute_metrics();
            self.reuse();
            return true;
        }
        if n >= 2 && self.stack[n - 2].op == Op::VerticalBar {
            if n >= 3 {
                clean_alt(&mut self.stack[n - 3]);
                self.stack[n - 3].recompute_metrics();
            }
            self.stack.swap(n - 1, n - 2);
            return true;
        }
        false
    }

    // go-std: regexp/syntax.parser.parseRightParen L1
    fn parse_right_paren(&mut self) -> Result<(), Error> {
        self.concat()?;
        if self.swap_vertical_bar() {
            self.stack.pop();
        }
        self.alternate()?;

        if self.stack.len() < 2 {
            return Err(Error::new(ErrorCode::UnexpectedParen, self.whole_regexp));
        }
        let re1 = self.stack.pop().unwrap();
        let mut re2 = self.stack.pop().unwrap();
        if re2.op != Op::LeftParen {
            return Err(Error::new(ErrorCode::UnexpectedParen, self.whole_regexp));
        }
        self.flags = re2.flags;
        if re2.cap == 0 {
            self.push(re1)
        } else {
            re2.op = Op::Capture;
            re2.sub.push(re1);
            self.push(re2)
        }
    }

    // go-std: regexp/syntax.parser.parseRepeat L1
    fn parse_repeat(&self, mut s: &'a [u8]) -> Option<(i32, i32, &'a [u8])> {
        if s.first() != Some(&b'{') {
            return None;
        }
        s = &s[1..];
        let (mut min, rest) = self.parse_int(s)?;
        s = rest;
        if s.is_empty() {
            return None;
        }
        let max;
        if s[0] != b',' {
            max = min;
        } else {
            s = &s[1..];
            if s.is_empty() {
                return None;
            }
            if s[0] == b'}' {
                max = -1;
            } else {
                let (m, rest2) = self.parse_int(s)?;
                s = rest2;
                max = m;
                if max < 0 {
                    min = -1;
                }
            }
        }
        if s.first() != Some(&b'}') {
            return None;
        }
        Some((min, max, &s[1..]))
    }

    // go-std: regexp/syntax.parser.parseInt L1
    fn parse_int(&self, mut s: &'a [u8]) -> Option<(i32, &'a [u8])> {
        if s.is_empty() || !s[0].is_ascii_digit() {
            return None;
        }
        // Disallow leading zeros.
        if s.len() >= 2 && s[0] == b'0' && s[1].is_ascii_digit() {
            return None;
        }
        let start = s;
        while let Some(&b) = s.first() {
            if b.is_ascii_digit() {
                s = &s[1..];
            } else {
                break;
            }
        }
        let digits = &start[..start.len() - s.len()];
        let mut n: i32 = 0;
        for &b in digits {
            if n >= 100_000_000 {
                n = -1;
                break;
            }
            n = n * 10 + i32::from(b - b'0');
        }
        Some((n, s))
    }

    // go-std: regexp/syntax.parser.parsePerlFlags L1
    fn parse_perl_flags(&mut self, s: &'a [u8]) -> Result<&'a [u8], Error> {
        let mut t = s;
        let starts_with_p = t.len() > 4 && t[2] == b'P' && t[3] == b'<';
        let starts_with_name = t.len() > 3 && t[2] == b'<';

        if starts_with_p || starts_with_name {
            let expr_start_pos = if starts_with_name { 3 } else { 4 };
            let Some(end) = t.iter().position(|&b| b == b'>') else {
                check_utf8(t)?;
                return Err(Error::new(ErrorCode::InvalidNamedCapture, s));
            };
            let capture = &t[..=end];
            let name_bytes = &t[expr_start_pos..end];
            check_utf8(name_bytes)?;
            let name = std::str::from_utf8(name_bytes).unwrap();
            if !is_valid_capture_name(name) {
                return Err(Error::new(ErrorCode::InvalidNamedCapture, capture));
            }
            self.num_cap += 1;
            let cap = self.num_cap;
            let re = self.op(Op::LeftParen)?;
            re.cap = cap;
            re.name = name.to_owned();
            return Ok(&t[end + 1..]);
        }

        t = &t[2..]; // skip (?
        let mut flags = self.flags;
        let mut sign = 1i8;
        let mut saw_flag = false;
        while !t.is_empty() {
            let (c, rest) = next_rune(t)?;
            t = rest;
            match c {
                0x69 /* 'i' */ => {
                    flags |= Flags::FOLD_CASE;
                    saw_flag = true;
                }
                0x6D /* 'm' */ => {
                    flags &= !Flags::ONE_LINE;
                    saw_flag = true;
                }
                0x73 /* 's' */ => {
                    flags |= Flags::DOT_NL;
                    saw_flag = true;
                }
                0x55 /* 'U' */ => {
                    flags |= Flags::NON_GREEDY;
                    saw_flag = true;
                }
                0x2D /* '-' */ => {
                    if sign < 0 {
                        break;
                    }
                    sign = -1;
                    flags = !flags;
                    saw_flag = false;
                }
                0x3A /* ':' */ | 0x29 /* ')' */ => {
                    if sign < 0 {
                        if !saw_flag {
                            break;
                        }
                        flags = !flags;
                    }
                    if c == 0x3A {
                        self.op(Op::LeftParen)?;
                    }
                    self.flags = flags;
                    return Ok(t);
                }
                _ => break,
            }
        }
        Err(Error::new(
            ErrorCode::InvalidPerlOp,
            &s[..s.len() - t.len()],
        ))
    }

    // go-std: regexp/syntax.parser.parseEscape L1
    fn parse_escape(&self, s: &'a [u8]) -> Result<(u32, &'a [u8]), Error> {
        let mut t = &s[1..];
        if t.is_empty() {
            return Err(Error::new(ErrorCode::TrailingBackslash, b""));
        }
        let (c, rest) = next_rune(t)?;
        t = rest;
        match c {
            0x31..=0x37 => {
                // Single non-zero digit is a backreference; not supported.
                if t.first().is_some_and(|&b| (b'0'..=b'7').contains(&b)) {
                    let mut r = c - u32::from(b'0');
                    for _ in 1..3 {
                        if let Some(&b) = t.first()
                            && (b'0'..=b'7').contains(&b)
                        {
                            r = r * 8 + u32::from(b - b'0');
                            t = &t[1..];
                            continue;
                        }
                        break;
                    }
                    return Ok((r, t));
                }
            }
            0x30 => {
                let mut r = 0u32;
                for _ in 1..3 {
                    if let Some(&b) = t.first()
                        && (b'0'..=b'7').contains(&b)
                    {
                        r = r * 8 + u32::from(b - b'0');
                        t = &t[1..];
                        continue;
                    }
                    break;
                }
                return Ok((r, t));
            }
            0x78 /* 'x' */ => {
                if !t.is_empty() {
                    let (c2, rest2) = next_rune(t)?;
                    t = rest2;
                    if c2 == u32::from(b'{') {
                        let mut nhex = 0usize;
                        let mut r = 0u32;
                        let mut ok = false;
                        while !t.is_empty() {
                            let (ch, rest3) = next_rune(t)?;
                            t = rest3;
                            if ch == u32::from(b'}') {
                                ok = nhex > 0;
                                break;
                            }
                            let Some(v) = unhex(ch) else {
                                break;
                            };
                            r = r * 16 + v;
                            if r > MAX_RUNE {
                                break;
                            }
                            nhex += 1;
                        }
                        if ok {
                            return Ok((r, t));
                        }
                    } else {
                        let x = unhex(c2);
                        let (c3, rest3) = next_rune(t)?;
                        t = rest3;
                        let y = unhex(c3);
                        if let (Some(xv), Some(yv)) = (x, y) {
                            return Ok((xv * 16 + yv, t));
                        }
                    }
                }
            }
            0x61 /* 'a' */ => return Ok((0x07, t)),
            0x66 /* 'f' */ => return Ok((0x0C, t)),
            0x6E /* 'n' */ => return Ok((0x0A, t)),
            0x72 /* 'r' */ => return Ok((0x0D, t)),
            0x74 /* 't' */ => return Ok((0x09, t)),
            0x76 /* 'v' */ => return Ok((0x0B, t)),
            _ => {
                if c < 0x80 && !isalnum(c) {
                    return Ok((c, t));
                }
            }
        }
        Err(Error::new(
            ErrorCode::InvalidEscape,
            &s[..s.len() - t.len()],
        ))
    }

    // go-std: regexp/syntax.parser.parseClassChar L1
    fn parse_class_char(
        &self,
        s: &'a [u8],
        whole_class: &'a [u8],
    ) -> Result<(u32, &'a [u8]), Error> {
        if s.is_empty() {
            return Err(Error::new(ErrorCode::MissingBracket, whole_class));
        }
        if s[0] == b'\\' {
            return self.parse_escape(s);
        }
        next_rune(s)
    }

    // go-std: regexp/syntax.parser.parsePerlClassEscape L1
    fn parse_perl_class_escape(&mut self, s: &'a [u8], r: &mut Vec<u32>) -> Option<&'a [u8]> {
        if !self.flags.contains(Flags::PERL_X) || s.len() < 2 || s[0] != b'\\' {
            return None;
        }
        let g = perl_group(&s[..2])?;
        self.append_group(r, g);
        Some(&s[2..])
    }

    // go-std: regexp/syntax.parser.parseNamedClass L1
    fn parse_named_class(
        &mut self,
        s: &'a [u8],
        r: &mut Vec<u32>,
    ) -> Result<Option<&'a [u8]>, Error> {
        if s.len() < 2 || s[0] != b'[' || s[1] != b':' {
            return Ok(None);
        }
        let Some(pos) = find_bytes(&s[2..], b":]") else {
            return Ok(None);
        };
        let i = pos + 2;
        let name = &s[..i + 2];
        let rest = &s[i + 2..];
        let Some(g) = posix_group(name) else {
            return Err(Error::new(ErrorCode::InvalidCharRange, name));
        };
        self.append_group(r, g);
        Ok(Some(rest))
    }

    // go-std: regexp/syntax.parser.appendGroup L1
    fn append_group(&mut self, r: &mut Vec<u32>, g: CharGroup) {
        if !self.flags.contains(Flags::FOLD_CASE) {
            if g.sign < 0 {
                append_negated_class(r, g.class);
            } else {
                append_class(r, g.class);
            }
        } else {
            let mut tmp = std::mem::take(&mut self.tmp_class);
            tmp.clear();
            append_folded_class(&mut tmp, g.class);
            clean_class(&mut tmp);
            if g.sign < 0 {
                append_negated_class(r, &tmp);
            } else {
                append_class(r, &tmp);
            }
            self.tmp_class = tmp;
        }
    }

    // go-std: regexp/syntax.parser.parseUnicodeClass L1
    fn parse_unicode_class(
        &mut self,
        s: &'a [u8],
        r: &mut Vec<u32>,
    ) -> Result<Option<&'a [u8]>, Error> {
        if !self.flags.contains(Flags::UNICODE_GROUPS)
            || s.len() < 2
            || s[0] != b'\\'
            || (s[1] != b'p' && s[1] != b'P')
        {
            return Ok(None);
        }
        let mut sign: i8 = if s[1] == b'P' { -1 } else { 1 };
        let t = &s[2..];
        let (c, rest_after_c) = next_rune(t)?;
        let (seq, mut name_bytes, rest) = if c != u32::from(b'{') {
            let seq = &s[..s.len() - rest_after_c.len()];
            (seq, &seq[2..], rest_after_c)
        } else {
            let Some(end) = s.iter().position(|&b| b == b'}') else {
                check_utf8(s)?;
                return Err(Error::new(ErrorCode::InvalidCharRange, s));
            };
            let name_bytes = &s[3..end];
            check_utf8(name_bytes)?;
            (&s[..=end], name_bytes, &s[end + 1..])
        };

        if name_bytes.first() == Some(&b'^') {
            sign = -sign;
            name_bytes = &name_bytes[1..];
        }
        let name = std::str::from_utf8(name_bytes).unwrap_or("");
        let Some((tab, fold, tsign)) = unicode_table(name) else {
            return Err(Error::new(ErrorCode::InvalidCharRange, seq));
        };
        if tsign < 0 {
            sign = -sign;
        }
        if let Some(fold_tab) = fold
            && self.flags.contains(Flags::FOLD_CASE)
        {
            let mut tmp = std::mem::take(&mut self.tmp_class);
            tmp.clear();
            append_table(&mut tmp, tab);
            append_table(&mut tmp, fold_tab);
            clean_class(&mut tmp);
            if sign > 0 {
                append_class(r, &tmp);
            } else {
                append_negated_class(r, &tmp);
            }
            self.tmp_class = tmp;
        } else if sign > 0 {
            append_table(r, tab);
        } else {
            append_negated_table(r, tab);
        }
        Ok(Some(rest))
    }

    // go-std: regexp/syntax.parser.parseClass L1
    fn parse_class(&mut self, s: &'a [u8]) -> Result<&'a [u8], Error> {
        let mut t = &s[1..];
        let mut re = self.new_regexp(Op::CharClass);
        re.flags = self.flags;
        let mut sign: i8 = 1;
        if t.first() == Some(&b'^') {
            sign = -1;
            t = &t[1..];
            if !self.flags.contains(Flags::CLASS_NL) {
                re.rune.push(u32::from(b'\n'));
                re.rune.push(u32::from(b'\n'));
            }
        }

        let mut class = std::mem::take(&mut re.rune);
        let mut first = true;
        while t.is_empty() || t[0] != b']' || first {
            if !t.is_empty()
                && t[0] == b'-'
                && !self.flags.contains(Flags::PERL_X)
                && !first
                && (t.len() == 1 || t[1] != b']')
            {
                let (_, size) = decode_utf8_rune(&t[1..]);
                return Err(Error::new(ErrorCode::InvalidCharRange, &t[..1 + size]));
            }
            first = false;

            if t.len() > 2
                && t[0] == b'['
                && t[1] == b':'
                && let Some(nt) = self.parse_named_class(t, &mut class)?
            {
                t = nt;
                continue;
            }
            if let Some(nt) = self.parse_unicode_class(t, &mut class)? {
                t = nt;
                continue;
            }
            if let Some(nt) = self.parse_perl_class_escape(t, &mut class) {
                t = nt;
                continue;
            }

            let rng = t;
            let (lo, rest) = self.parse_class_char(t, s)?;
            t = rest;
            let mut hi = lo;
            if t.len() >= 2 && t[0] == b'-' && t[1] != b']' {
                t = &t[1..];
                let (h, rest2) = self.parse_class_char(t, s)?;
                t = rest2;
                hi = h;
                if hi < lo {
                    return Err(Error::new(
                        ErrorCode::InvalidCharRange,
                        &rng[..rng.len() - t.len()],
                    ));
                }
            }
            if !self.flags.contains(Flags::FOLD_CASE) {
                append_range(&mut class, lo, hi);
            } else {
                append_folded_range(&mut class, lo, hi);
            }
        }
        t = &t[1..]; // chop ']'

        clean_class(&mut class);
        if sign < 0 {
            negate_class(&mut class);
        }
        re.rune = class;
        self.push(re)?;
        Ok(t)
    }
}

/// Parses a regular expression byte string `s` using Go `regexp/syntax.Parse` semantics.
// go-std: regexp/syntax.Parse L1
pub fn parse(s: &[u8], flags: Flags) -> Result<Regexp, Error> {
    if flags.contains(Flags::LITERAL) {
        check_utf8(s)?;
        let mut re = Regexp::new(Op::Literal);
        re.flags = flags;
        for ch in std::str::from_utf8(s).unwrap().chars() {
            re.rune.push(ch as u32);
        }
        re.recompute_metrics();
        return Ok(re);
    }

    let mut p = Parser::new(s, flags);
    let mut t = s;
    let mut last_repeat: &[u8] = b"";

    while !t.is_empty() {
        let mut repeat: &[u8] = b"";
        match t[0] {
            b'(' => {
                if p.flags.contains(Flags::PERL_X) && t.len() >= 2 && t[1] == b'?' {
                    t = p.parse_perl_flags(t)?;
                } else {
                    p.num_cap += 1;
                    let cap = p.num_cap;
                    p.op(Op::LeftParen)?.cap = cap;
                    t = &t[1..];
                }
            }
            b'|' => {
                p.parse_vertical_bar()?;
                t = &t[1..];
            }
            b')' => {
                p.parse_right_paren()?;
                t = &t[1..];
            }
            b'^' => {
                if p.flags.contains(Flags::ONE_LINE) {
                    p.op(Op::BeginText)?;
                } else {
                    p.op(Op::BeginLine)?;
                }
                t = &t[1..];
            }
            b'$' => {
                if p.flags.contains(Flags::ONE_LINE) {
                    p.op(Op::EndText)?.flags |= Flags::WAS_DOLLAR;
                } else {
                    p.op(Op::EndLine)?;
                }
                t = &t[1..];
            }
            b'.' => {
                if p.flags.contains(Flags::DOT_NL) {
                    p.op(Op::AnyChar)?;
                } else {
                    p.op(Op::AnyCharNotNL)?;
                }
                t = &t[1..];
            }
            b'[' => {
                t = p.parse_class(t)?;
            }
            b'*' | b'+' | b'?' => {
                let before = t;
                let op = match t[0] {
                    b'*' => Op::Star,
                    b'+' => Op::Plus,
                    _ => Op::Quest,
                };
                let after = p.repeat(op, 0, 0, before, &t[1..], last_repeat)?;
                repeat = before;
                t = after;
            }
            b'{' => {
                let before = t;
                if let Some((min, max, after)) = p.parse_repeat(t) {
                    if !(0..=1000).contains(&min) || max > 1000 || (max >= 0 && min > max) {
                        return Err(Error::new(
                            ErrorCode::InvalidRepeatSize,
                            &before[..before.len() - after.len()],
                        ));
                    }
                    let after = p.repeat(Op::Repeat, min, max, before, after, last_repeat)?;
                    repeat = before;
                    t = after;
                } else {
                    p.literal(u32::from(b'{'))?;
                    t = &t[1..];
                }
            }
            b'\\' => {
                let mut handled = false;
                if p.flags.contains(Flags::PERL_X) && t.len() >= 2 {
                    match t[1] {
                        b'A' => {
                            p.op(Op::BeginText)?;
                            t = &t[2..];
                            handled = true;
                        }
                        b'b' => {
                            p.op(Op::WordBoundary)?;
                            t = &t[2..];
                            handled = true;
                        }
                        b'B' => {
                            p.op(Op::NoWordBoundary)?;
                            t = &t[2..];
                            handled = true;
                        }
                        b'C' => {
                            return Err(Error::new(ErrorCode::InvalidEscape, &t[..2]));
                        }
                        b'Q' => {
                            let rest_after_q = &t[2..];
                            let (mut lit, next_t) = match find_bytes(rest_after_q, br"\E") {
                                Some(pos) => (&rest_after_q[..pos], &rest_after_q[pos + 2..]),
                                None => (rest_after_q, &b""[..]),
                            };
                            while !lit.is_empty() {
                                let (c, rem) = next_rune(lit)?;
                                p.literal(c)?;
                                lit = rem;
                            }
                            t = next_t;
                            handled = true;
                        }
                        b'z' => {
                            p.op(Op::EndText)?;
                            t = &t[2..];
                            handled = true;
                        }
                        _ => {}
                    }
                }
                if !handled {
                    let mut class_buf = Vec::new();
                    if t.len() >= 2
                        && (t[1] == b'p' || t[1] == b'P')
                        && let Some(rest) = p.parse_unicode_class(t, &mut class_buf)?
                    {
                        let mut re = p.new_regexp(Op::CharClass);
                        re.flags = p.flags;
                        re.rune = std::mem::take(&mut class_buf);
                        t = rest;
                        p.push(re)?;
                        handled = true;
                    }
                    if !handled && let Some(rest) = p.parse_perl_class_escape(t, &mut class_buf) {
                        let mut re = p.new_regexp(Op::CharClass);
                        re.flags = p.flags;
                        re.rune = std::mem::take(&mut class_buf);
                        t = rest;
                        p.push(re)?;
                        handled = true;
                    }
                    if !handled {
                        let (c, rest) = p.parse_escape(t)?;
                        p.literal(c)?;
                        t = rest;
                    }
                }
            }
            _ => {
                let (c, rest) = next_rune(t)?;
                p.literal(c)?;
                t = rest;
            }
        }
        last_repeat = repeat;
    }

    p.concat()?;
    if p.swap_vertical_bar() {
        p.stack.pop();
    }
    p.alternate()?;

    if p.stack.len() != 1 {
        return Err(Error::new(ErrorCode::MissingParen, s));
    }
    Ok(p.stack.pop().unwrap())
}

// ---- Helpers ported from Go `regexp/syntax/parse.go` ----

#[inline]
pub(super) fn simple_fold_u32(r: u32) -> u32 {
    match char::from_u32(r) {
        Some(ch) => simple_fold(ch) as u32,
        None => r,
    }
}

// go-std: regexp/syntax.minFoldRune L1
fn min_fold_rune(r: u32) -> u32 {
    if !(MIN_FOLD..=MAX_FOLD).contains(&r) {
        return r;
    }
    let mut m = r;
    let r0 = r;
    let mut cur = simple_fold_u32(r);
    while cur != r0 {
        m = m.min(cur);
        cur = simple_fold_u32(cur);
    }
    m
}

// go-std: regexp/syntax.repeatIsValid L1
fn repeat_is_valid(re: &Regexp, mut n: i32) -> bool {
    if re.op == Op::Repeat {
        let mut m = re.max;
        if m == 0 {
            return true;
        }
        if m < 0 {
            m = re.min;
        }
        if m > n {
            return false;
        }
        if m > 0 {
            n /= m;
        }
    }
    re.sub.iter().all(|sub| repeat_is_valid(sub, n))
}

// go-std: regexp/syntax.cleanAlt L1
fn clean_alt(re: &mut Regexp) {
    if re.op == Op::CharClass {
        clean_class(&mut re.rune);
        if re.rune.len() == 2 && re.rune[0] == 0 && re.rune[1] == MAX_RUNE {
            re.rune.clear();
            re.op = Op::AnyChar;
            return;
        }
        if re.rune.len() == 4
            && re.rune[0] == 0
            && re.rune[1] == u32::from(b'\n') - 1
            && re.rune[2] == u32::from(b'\n') + 1
            && re.rune[3] == MAX_RUNE
        {
            re.rune.clear();
            re.op = Op::AnyCharNotNL;
        }
    }
}

// go-std: regexp/syntax.leadingString L1
fn leading_string(re: &Regexp) -> Option<(&[u32], Flags)> {
    let target = if re.op == Op::Concat && !re.sub.is_empty() {
        &re.sub[0]
    } else {
        re
    };
    if target.op != Op::Literal {
        return None;
    }
    Some((&target.rune, target.flags & Flags::FOLD_CASE))
}

// go-std: regexp/syntax.leadingRegexp L1
fn leading_regexp(re: &Regexp) -> Option<&Regexp> {
    if re.op == Op::EmptyMatch {
        return None;
    }
    if re.op == Op::Concat && !re.sub.is_empty() {
        let sub = &re.sub[0];
        if sub.op == Op::EmptyMatch {
            return None;
        }
        return Some(sub);
    }
    Some(re)
}

// go-std: regexp/syntax.isCharClass L1
fn is_char_class(re: &Regexp) -> bool {
    (re.op == Op::Literal && re.rune.len() == 1)
        || re.op == Op::CharClass
        || re.op == Op::AnyCharNotNL
        || re.op == Op::AnyChar
}

// go-std: regexp/syntax.matchRune L1
fn match_rune(re: &Regexp, r: u32) -> bool {
    match re.op {
        Op::Literal => re.rune.len() == 1 && re.rune[0] == r,
        Op::CharClass => re
            .rune
            .as_chunks::<2>()
            .0
            .iter()
            .any(|&[lo, hi]| lo <= r && r <= hi),
        Op::AnyCharNotNL => r != u32::from(b'\n'),
        Op::AnyChar => true,
        _ => false,
    }
}

// go-std: regexp/syntax.mergeCharClass L1
fn merge_char_class(dst: &mut Regexp, src: &Regexp) {
    match dst.op {
        Op::AnyChar => {}
        Op::AnyCharNotNL => {
            if match_rune(src, u32::from(b'\n')) {
                dst.op = Op::AnyChar;
            }
        }
        Op::CharClass => {
            if src.op == Op::Literal {
                append_literal(&mut dst.rune, src.rune[0], src.flags);
            } else {
                append_class(&mut dst.rune, &src.rune);
            }
        }
        Op::Literal => {
            if src.rune[0] == dst.rune[0] && src.flags == dst.flags {
                return;
            }
            let d0 = dst.rune[0];
            let dflags = dst.flags;
            dst.op = Op::CharClass;
            dst.rune.clear();
            append_literal(&mut dst.rune, d0, dflags);
            append_literal(&mut dst.rune, src.rune[0], src.flags);
        }
        _ => {}
    }
}

// go-std: regexp/syntax.isValidCaptureName L1
fn is_valid_capture_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c == '_' || isalnum(c as u32))
}

static ANY_TABLE: RangeTable = RangeTable {
    r16: &[Range16 {
        lo: 0,
        hi: 0xFFFF,
        stride: 1,
    }],
    r32: &[crate::gostd::Range32 {
        lo: 0x1_0000,
        hi: MAX_RUNE,
        stride: 1,
    }],
    latin_offset: 0,
};

static ASCII_TABLE: RangeTable = RangeTable {
    r16: &[Range16 {
        lo: 0,
        hi: 0x7F,
        stride: 1,
    }],
    r32: &[],
    latin_offset: 0,
};

static ASCII_FOLD_TABLE: RangeTable = RangeTable {
    r16: &[
        Range16 {
            lo: 0,
            hi: 0x7F,
            stride: 1,
        },
        Range16 {
            lo: 0x017F,
            hi: 0x017F,
            stride: 1,
        },
        Range16 {
            lo: 0x212A,
            hi: 0x212A,
            stride: 1,
        },
    ],
    r32: &[],
    latin_offset: 0,
};

// go-std: regexp/syntax.canonicalName L1
fn canonical_name(name: &str) -> String {
    let mut b = Vec::with_capacity(name.len());
    let mut first = true;
    for byte in name.bytes() {
        match byte {
            b'_' | b'-' | b' ' => continue,
            c if first => {
                b.push(if c.is_ascii_lowercase() {
                    c - (b'a' - b'A')
                } else {
                    c
                });
                first = false;
            }
            c => {
                b.push(if c.is_ascii_uppercase() {
                    c + (b'a' - b'A')
                } else {
                    c
                });
            }
        }
    }
    String::from_utf8(b).unwrap_or_default()
}

fn lookup_table(
    slice: &'static [(&'static str, &'static RangeTable)],
    key: &str,
) -> Option<&'static RangeTable> {
    slice
        .binary_search_by_key(&key, |&(k, _)| k)
        .ok()
        .map(|i| slice[i].1)
}

// go-std: regexp/syntax.unicodeTable L1
fn unicode_table(name: &str) -> Option<(&'static RangeTable, Option<&'static RangeTable>, i8)> {
    let canon = canonical_name(name);
    match canon.as_str() {
        "Any" => return Some((&ANY_TABLE, Some(&ANY_TABLE), 1)),
        "Assigned" => {
            let cn = lookup_table(ut::CATEGORIES, "Cn")?;
            return Some((cn, Some(cn), -1));
        }
        "Ascii" => return Some((&ASCII_TABLE, Some(&ASCII_FOLD_TABLE), 1)),
        "Lc" => {
            return Some((
                lookup_table(ut::CATEGORIES, "LC")?,
                lookup_table(ut::FOLD_CATEGORY, "LC"),
                1,
            ));
        }
        _ => {}
    }
    if let Some(t) = lookup_table(ut::CATEGORIES, &canon) {
        return Some((t, lookup_table(ut::FOLD_CATEGORY, &canon), 1));
    }
    if let Some(t) = lookup_table(ut::SCRIPTS, &canon) {
        return Some((t, lookup_table(ut::FOLD_SCRIPT, &canon), 1));
    }
    if let Ok(i) = ut::CATEGORY_ALIASES.binary_search_by_key(&canon.as_str(), |&(k, _)| k) {
        let actual = ut::CATEGORY_ALIASES[i].1;
        if let Some(t) = lookup_table(ut::CATEGORIES, actual) {
            return Some((t, lookup_table(ut::FOLD_CATEGORY, actual), 1));
        }
    }
    None
}

// go-std: regexp/syntax.cleanClass L1
fn clean_class(r: &mut Vec<u32>) {
    if r.len() < 2 {
        return;
    }
    let mut pairs: Vec<(u32, u32)> = r
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&[lo, hi]| (lo, hi))
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    r.clear();
    let (mut cur_lo, mut cur_hi) = pairs[0];
    for (lo, hi) in pairs.into_iter().skip(1) {
        if lo <= cur_hi.saturating_add(1) {
            if hi > cur_hi {
                cur_hi = hi;
            }
        } else {
            r.push(cur_lo);
            r.push(cur_hi);
            cur_lo = lo;
            cur_hi = hi;
        }
    }
    r.push(cur_lo);
    r.push(cur_hi);
}

// go-std: regexp/syntax.appendLiteral L1
fn append_literal(r: &mut Vec<u32>, x: u32, flags: Flags) {
    if flags.contains(Flags::FOLD_CASE) {
        append_folded_range(r, x, x);
    } else {
        append_range(r, x, x);
    }
}

// go-std: regexp/syntax.appendRange L1
fn append_range(r: &mut Vec<u32>, lo: u32, hi: u32) {
    let n = r.len();
    for back in [2usize, 4] {
        if n >= back {
            let rlo = r[n - back];
            let rhi = r[n - back + 1];
            if lo <= rhi.saturating_add(1) && rlo <= hi.saturating_add(1) {
                if lo < rlo {
                    r[n - back] = lo;
                }
                if hi > rhi {
                    r[n - back + 1] = hi;
                }
                return;
            }
        }
    }
    r.push(lo);
    r.push(hi);
}

// go-std: regexp/syntax.appendFoldedRange L1
fn append_folded_range(r: &mut Vec<u32>, mut lo: u32, mut hi: u32) {
    if lo <= MIN_FOLD && hi >= MAX_FOLD {
        append_range(r, lo, hi);
        return;
    }
    if hi < MIN_FOLD || lo > MAX_FOLD {
        append_range(r, lo, hi);
        return;
    }
    if lo < MIN_FOLD {
        append_range(r, lo, MIN_FOLD - 1);
        lo = MIN_FOLD;
    }
    if hi > MAX_FOLD {
        append_range(r, MAX_FOLD + 1, hi);
        hi = MAX_FOLD;
    }
    for c in lo..=hi {
        append_range(r, c, c);
        let mut f = simple_fold_u32(c);
        while f != c {
            append_range(r, f, f);
            f = simple_fold_u32(f);
        }
    }
}

// go-std: regexp/syntax.appendClass L1
fn append_class(r: &mut Vec<u32>, x: &[u32]) {
    for &[lo, hi] in x.as_chunks::<2>().0 {
        append_range(r, lo, hi);
    }
}

// go-std: regexp/syntax.appendFoldedClass L1
fn append_folded_class(r: &mut Vec<u32>, x: &[u32]) {
    for &[lo, hi] in x.as_chunks::<2>().0 {
        append_folded_range(r, lo, hi);
    }
}

// go-std: regexp/syntax.appendNegatedClass L1
fn append_negated_class(r: &mut Vec<u32>, x: &[u32]) {
    let mut next_lo: u32 = 0;
    for &[lo, hi] in x.as_chunks::<2>().0 {
        if next_lo < lo {
            append_range(r, next_lo, lo - 1);
        }
        next_lo = hi.saturating_add(1);
    }
    if next_lo <= MAX_RUNE {
        append_range(r, next_lo, MAX_RUNE);
    }
}

// go-std: regexp/syntax.appendTable L1
fn append_table(r: &mut Vec<u32>, x: &RangeTable) {
    for xr in x.r16 {
        let (lo, hi, stride) = (u32::from(xr.lo), u32::from(xr.hi), u32::from(xr.stride));
        if stride == 1 {
            append_range(r, lo, hi);
            continue;
        }
        let mut c = lo;
        while c <= hi {
            append_range(r, c, c);
            c += stride;
        }
    }
    for xr in x.r32 {
        let (lo, hi, stride) = (xr.lo, xr.hi, xr.stride);
        if stride == 1 {
            append_range(r, lo, hi);
            continue;
        }
        let mut c = lo;
        while c <= hi {
            append_range(r, c, c);
            c += stride;
        }
    }
}

// go-std: regexp/syntax.appendNegatedTable L1
fn append_negated_table(r: &mut Vec<u32>, x: &RangeTable) {
    let mut next_lo: u32 = 0;
    for xr in x.r16 {
        let (lo, hi, stride) = (u32::from(xr.lo), u32::from(xr.hi), u32::from(xr.stride));
        if stride == 1 {
            if next_lo < lo {
                append_range(r, next_lo, lo - 1);
            }
            next_lo = hi + 1;
            continue;
        }
        let mut c = lo;
        while c <= hi {
            if next_lo < c {
                append_range(r, next_lo, c - 1);
            }
            next_lo = c + 1;
            c += stride;
        }
    }
    for xr in x.r32 {
        let (lo, hi, stride) = (xr.lo, xr.hi, xr.stride);
        if stride == 1 {
            if next_lo < lo {
                append_range(r, next_lo, lo - 1);
            }
            next_lo = hi + 1;
            continue;
        }
        let mut c = lo;
        while c <= hi {
            if next_lo < c {
                append_range(r, next_lo, c - 1);
            }
            next_lo = c + 1;
            c += stride;
        }
    }
    if next_lo <= MAX_RUNE {
        append_range(r, next_lo, MAX_RUNE);
    }
}

// go-std: regexp/syntax.negateClass L1
fn negate_class(r: &mut Vec<u32>) {
    let mut next_lo: u32 = 0;
    let mut w = 0usize;
    for i in (0..r.len()).step_by(2) {
        let (lo, hi) = (r[i], r[i + 1]);
        if next_lo < lo {
            r[w] = next_lo;
            r[w + 1] = lo - 1;
            w += 2;
        }
        next_lo = hi.saturating_add(1);
    }
    r.truncate(w);
    if next_lo <= MAX_RUNE {
        r.push(next_lo);
        r.push(MAX_RUNE);
    }
}

/// Decodes one UTF-8 rune matching Go `utf8.DecodeRune`:
/// returns `(RUNE_ERROR, 0)` on empty input, `(ch as u32, len)` on valid leading UTF-8,
/// and `(RUNE_ERROR, 1)` on an invalid UTF-8 byte sequence.
pub(super) fn decode_utf8_rune(s: &[u8]) -> (u32, usize) {
    if s.is_empty() {
        return (RUNE_ERROR, 0);
    }
    if s[0] < 0x80 {
        return (u32::from(s[0]), 1);
    }
    let slice = &s[..s.len().min(4)];
    match std::str::from_utf8(slice) {
        Ok(valid) => {
            let ch = valid.chars().next().unwrap();
            (ch as u32, ch.len_utf8())
        }
        Err(e) => {
            if e.valid_up_to() > 0 {
                let valid = std::str::from_utf8(&slice[..e.valid_up_to()]).unwrap();
                let ch = valid.chars().next().unwrap();
                (ch as u32, ch.len_utf8())
            } else {
                (RUNE_ERROR, 1)
            }
        }
    }
}

// go-std: regexp/syntax.checkUTF8 L1
fn check_utf8(mut s: &[u8]) -> Result<(), Error> {
    while !s.is_empty() {
        let (r, size) = decode_utf8_rune(s);
        if r == RUNE_ERROR && size == 1 {
            return Err(Error::new(ErrorCode::InvalidUTF8, s));
        }
        s = &s[size..];
    }
    Ok(())
}

// go-std: regexp/syntax.nextRune L1
fn next_rune(s: &[u8]) -> Result<(u32, &[u8]), Error> {
    let (r, size) = decode_utf8_rune(s);
    if r == RUNE_ERROR && size == 1 {
        return Err(Error::new(ErrorCode::InvalidUTF8, s));
    }
    Ok((r, &s[size..]))
}

// go-std: regexp/syntax.isalnum L1
#[inline]
fn isalnum(c: u32) -> bool {
    (u32::from(b'0')..=u32::from(b'9')).contains(&c)
        || (u32::from(b'A')..=u32::from(b'Z')).contains(&c)
        || (u32::from(b'a')..=u32::from(b'z')).contains(&c)
}

// go-std: regexp/syntax.unhex L1
#[inline]
fn unhex(c: u32) -> Option<u32> {
    if (u32::from(b'0')..=u32::from(b'9')).contains(&c) {
        Some(c - u32::from(b'0'))
    } else if (u32::from(b'a')..=u32::from(b'f')).contains(&c) {
        Some(c - u32::from(b'a') + 10)
    } else if (u32::from(b'A')..=u32::from(b'F')).contains(&c) {
        Some(c - u32::from(b'A') + 10)
    } else {
        None
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}
