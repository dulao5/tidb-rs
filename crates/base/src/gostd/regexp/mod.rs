//! Go 1.25.12 `regexp` compatibility engine (`D08.6` spec §6.6 Option B):
//!
//! - Parsing (`syntax.rs`, `perl_groups.rs`) is an L1 port of Go's `regexp/syntax` backed by
//!   `rsgen`-generated Go 1.25.12 Unicode tables (`unicode_regexp_tables.rs` and `simple_fold`),
//!   preserving Go's exact accepted/rejected syntax, ASCII Perl/POSIX classes, Unicode fold orbits,
//!   and `error parsing regexp: ...` error messages.
//! - Execution (`mod.rs`, L2 glue) lowers Go's `syntax::Regexp` AST into explicit
//!   `regex_syntax::hir::Hir` (never consulting `regex-syntax`'s own Unicode tables) and compiles
//!   it with `regex_automata::meta::Regex` using leftmost-first (`MatchKind::LeftmostFirst`)
//!   semantics.

pub mod perl_groups;
pub mod syntax;

use regex_automata::MatchKind;
use regex_automata::meta::{Builder as MetaBuilder, Config as MetaConfig, Regex as MetaRegex};
use regex_syntax::hir::{Capture, Class, ClassUnicode, ClassUnicodeRange, Hir, Look, Repetition};

use self::syntax::{
    Error as SyntaxError, ErrorCode, Flags, MAX_RUNE, Op, Regexp as SyntaxRegexp, decode_utf8_rune,
    simple_fold_u32,
};

/// Returns whether ASCII byte `b` is a Go `regexp` metacharacter (`\.+*?()|[]{}^$`).
// go-std: regexp.special L1
fn is_special_meta(b: u8) -> bool {
    matches!(
        b,
        b'\\'
            | b'.'
            | b'+'
            | b'*'
            | b'?'
            | b'('
            | b')'
            | b'|'
            | b'['
            | b']'
            | b'{'
            | b'}'
            | b'^'
            | b'$'
    )
}

/// Escapes all regular expression metacharacters inside `s` (`regexp.QuoteMeta`), preserving
/// arbitrary raw bytes (including non-UTF-8 sequences) verbatim like Go strings.
// go-std: regexp.QuoteMeta L1
pub fn quote_meta(s: &[u8]) -> Vec<u8> {
    let Some(first) = s.iter().position(|&b| is_special_meta(b)) else {
        return s.to_vec();
    };
    let mut out = Vec::with_capacity(2 * s.len() - first);
    out.extend_from_slice(&s[..first]);
    for &b in &s[first..] {
        if is_special_meta(b) {
            out.push(b'\\');
        }
        out.push(b);
    }
    out
}

/// Compiled Go-compatible regular expression (`regexp.Regexp`).
#[derive(Clone, Debug)]
pub struct Regexp {
    inner: MetaRegex,
    num_subexp: usize,
    subexp_names: Vec<String>,
    /// Maps each Go capture index `0..=num_subexp` to its HIR capture index (`None` when
    /// statically unreachable, e.g. inside `{0}`), skipping synthetic alternation shield groups.
    cap_map: Vec<Option<usize>>,
}

impl Regexp {
    /// Compiles a regular expression using Go `regexp.Compile` (`syntax.Perl`, leftmost-first).
    // go-std: regexp.Compile L2 (Go syntax.Parse L1 -> explicit HIR -> regex_automata::meta::Regex)
    pub fn compile(expr: &[u8]) -> Result<Self, SyntaxError> {
        let ast = syntax::parse(expr, Flags::PERL)?;
        let num_subexp = ast.max_cap();
        let subexp_names = ast.cap_names();
        let (hir, cap_map) = lower_to_hir(&ast, num_subexp);
        // Go's parser already enforces Go's exact MAX_RUNES / MAX_SIZE / MAX_HEIGHT /
        // repeat_is_valid limits; disable regex-automata's default 10 MiB NFA cap so valid
        // Go Unicode-class repetitions such as `\pL{1000}` do not fail spuriously.
        let cfg = MetaConfig::new()
            .match_kind(MatchKind::LeftmostFirst)
            .utf8_empty(true)
            .nfa_size_limit(None);
        let inner = MetaBuilder::new()
            .configure(cfg)
            .build_from_hir(&hir)
            .map_err(|_| SyntaxError {
                code: ErrorCode::Large,
                expr: expr.to_vec(),
            })?;
        Ok(Self {
            inner,
            num_subexp,
            subexp_names,
            cap_map,
        })
    }

    /// Returns the number of parenthesized subexpressions (`(*Regexp).NumSubexp`).
    // go-std: regexp.Regexp.NumSubexp L1
    pub fn num_subexp(&self) -> usize {
        self.num_subexp
    }

    /// Returns the names of parenthesized subexpressions (`(*Regexp).SubexpNames`).
    // go-std: regexp.Regexp.SubexpNames L1
    pub fn subexp_names(&self) -> &[String] {
        &self.subexp_names
    }

    /// Reports whether `b` contains any match (`(*Regexp).Match` / `MatchString`).
    // go-std: regexp.Regexp.Match L2 (backed by regex_automata::meta::Regex)
    pub fn is_match(&self, b: &[u8]) -> bool {
        match normalize_haystack(b) {
            Haystack::Borrowed(s) => self.inner.is_match(s),
            Haystack::Owned(norm, _) => self.inner.is_match(norm.as_bytes()),
        }
    }

    /// Returns the `(start, end)` byte indices of the leftmost match (`(*Regexp).FindIndex`).
    // go-std: regexp.Regexp.FindIndex L2 (backed by regex_automata::meta::Regex)
    pub fn find_index(&self, b: &[u8]) -> Option<(usize, usize)> {
        match normalize_haystack(b) {
            Haystack::Borrowed(s) => self.inner.find(s).map(|m| (m.start(), m.end())),
            Haystack::Owned(norm, map) => self
                .inner
                .find(norm.as_bytes())
                .map(|m| (map[m.start()], map[m.end()])),
        }
    }

    /// Returns up to `n` successive non-overlapping matches (`n < 0` means all), matching Go's
    /// `(*Regexp).FindAllIndex` / `FindAllStringIndex`.
    // go-std: regexp.Regexp.FindAllIndex L2 (backed by regex_automata::meta::Regex)
    pub fn find_all_index(&self, b: &[u8], n: isize) -> Vec<(usize, usize)> {
        if n == 0 {
            return Vec::new();
        }
        let limit = if n < 0 { usize::MAX } else { n as usize };
        match normalize_haystack(b) {
            Haystack::Borrowed(s) => self
                .inner
                .find_iter(s)
                .take(limit)
                .map(|m| (m.start(), m.end()))
                .collect(),
            Haystack::Owned(norm, map) => self
                .inner
                .find_iter(norm.as_bytes())
                .take(limit)
                .map(|m| (map[m.start()], map[m.end()]))
                .collect(),
        }
    }

    /// Returns `2 * (1 + num_subexp)` byte indices for the leftmost match and its capture groups
    /// (`-1` for unmatched groups), matching Go's `(*Regexp).FindSubmatchIndex`.
    // go-std: regexp.Regexp.FindSubmatchIndex L2 (backed by regex_automata::meta::Regex)
    pub fn find_submatch_index(&self, b: &[u8]) -> Option<Vec<isize>> {
        let mut caps = self.inner.create_captures();
        match normalize_haystack(b) {
            Haystack::Borrowed(s) => {
                self.inner.captures(s, &mut caps);
                if !caps.is_match() {
                    return None;
                }
                Some(extract_slots(&caps, &self.cap_map, None))
            }
            Haystack::Owned(norm, map) => {
                self.inner.captures(norm.as_bytes(), &mut caps);
                if !caps.is_match() {
                    return None;
                }
                Some(extract_slots(&caps, &self.cap_map, Some(&map)))
            }
        }
    }

    /// Returns up to `n` successive non-overlapping submatch index slices (`n < 0` means all),
    /// matching Go's `(*Regexp).FindAllSubmatchIndex`.
    // go-std: regexp.Regexp.FindAllSubmatchIndex L2 (backed by regex_automata::meta::Regex)
    pub fn find_all_submatch_index(&self, b: &[u8], n: isize) -> Vec<Vec<isize>> {
        if n == 0 {
            return Vec::new();
        }
        let limit = if n < 0 { usize::MAX } else { n as usize };
        match normalize_haystack(b) {
            Haystack::Borrowed(s) => self
                .inner
                .captures_iter(s)
                .take(limit)
                .map(|caps| extract_slots(&caps, &self.cap_map, None))
                .collect(),
            Haystack::Owned(norm, map) => self
                .inner
                .captures_iter(norm.as_bytes())
                .take(limit)
                .map(|caps| extract_slots(&caps, &self.cap_map, Some(&map)))
                .collect(),
        }
    }
}

fn extract_slots(
    caps: &regex_automata::util::captures::Captures,
    cap_map: &[Option<usize>],
    map: Option<&[usize]>,
) -> Vec<isize> {
    let mut out = Vec::with_capacity(cap_map.len() * 2);
    for &hir_idx in cap_map {
        match hir_idx.and_then(|idx| caps.get_group(idx)) {
            Some(span) => {
                let (s, e) = match map {
                    Some(m) => (m[span.start], m[span.end]),
                    None => (span.start, span.end),
                };
                out.push(s as isize);
                out.push(e as isize);
            }
            None => {
                out.push(-1);
                out.push(-1);
            }
        }
    }
    out
}

enum Haystack<'a> {
    Borrowed(&'a [u8]),
    /// Valid UTF-8 string produced by replacing every invalid UTF-8 byte with `U+FFFD`,
    /// paired with `norm_byte_offset -> orig_byte_offset` defined at every UTF-8 boundary.
    Owned(String, Vec<usize>),
}

/// Fast-path borrows valid UTF-8 unchanged; on invalid UTF-8, decodes per Go `utf8.DecodeRune`
/// (each invalid byte becomes `U+FFFD` with width 1 in the original byte slice) while recording
/// exact boundary mappings back to `b`.
fn normalize_haystack(b: &[u8]) -> Haystack<'_> {
    if std::str::from_utf8(b).is_ok() {
        return Haystack::Borrowed(b);
    }
    let mut norm = String::with_capacity(b.len());
    let mut map = Vec::with_capacity(b.len() + 1);
    let mut pos = 0usize;
    while pos < b.len() {
        let (r, size) = decode_utf8_rune(&b[pos..]);
        let ch = char::from_u32(r).unwrap_or('\u{FFFD}');
        let start_norm = norm.len();
        norm.push(ch);
        let end_norm = norm.len();
        if map.len() <= start_norm {
            map.resize(start_norm + 1, pos);
        }
        map[start_norm] = pos;
        map.resize(end_norm + 1, pos + size);
        pos += size;
    }
    if map.len() <= norm.len() {
        map.resize(norm.len() + 1, b.len());
    }
    map[norm.len()] = b.len();
    Haystack::Owned(norm, map)
}

/// Lowers a parsed Go `syntax::Regexp` AST into an explicit `regex_syntax::hir::Hir`.
///
/// L2 glue: expands Go `FoldCase` literals using Go's `gostd::simple_fold` and emits explicit
/// Unicode range classes and ASCII word boundaries (`Look::WordAscii` / `Look::WordAsciiNegate`),
/// never relying on `regex-syntax`'s built-in Unicode tables.
///
/// Each branch of a multi-way `Op::Alternate` is wrapped in a synthetic capture group allocated
/// in pre-order so `regex_syntax::hir::Hir::alternation` cannot run `lift_common_prefix` across
/// quantified prefixes (which would change leftmost-first match spans vs Go, e.g. `a.*?c|a.*?b`
/// on `abc` gives `[0, 3]` in Go but `[0, 2]` if lifted to `a.*?(?:c|b)`). Go's parser already
/// performed Go's safe literal/char-class factoring in `syntax::factor`.
// go-std: regexp/syntax.Compile L2 (lower Go syntax.Regexp AST to explicit regex_syntax::hir::Hir)
fn lower_to_hir(re: &SyntaxRegexp, num_subexp: usize) -> (Hir, Vec<Option<usize>>) {
    let mut lowerer = HirLowerer {
        next_cap: 1,
        cap_map: vec![None; num_subexp + 1],
    };
    lowerer.cap_map[0] = Some(0);
    let hir = lowerer.lower(re);
    (hir, lowerer.cap_map)
}

struct HirLowerer {
    next_cap: u32,
    cap_map: Vec<Option<usize>>,
}

impl HirLowerer {
    fn alloc_cap(&mut self) -> u32 {
        let idx = self.next_cap;
        self.next_cap += 1;
        idx
    }

    fn lower(&mut self, re: &SyntaxRegexp) -> Hir {
        match re.op {
            Op::NoMatch => Hir::fail(),
            Op::EmptyMatch => Hir::empty(),
            Op::Literal => lower_literal(&re.rune, re.flags.contains(Flags::FOLD_CASE)),
            Op::CharClass => lower_char_class(&re.rune),
            Op::AnyCharNotNL => {
                lower_char_class(&[0, u32::from(b'\n') - 1, u32::from(b'\n') + 1, MAX_RUNE])
            }
            Op::AnyChar => lower_char_class(&[0, MAX_RUNE]),
            Op::BeginLine => Hir::look(Look::StartLF),
            Op::EndLine => Hir::look(Look::EndLF),
            Op::BeginText => Hir::look(Look::Start),
            Op::EndText => Hir::look(Look::End),
            Op::WordBoundary => Hir::look(Look::WordAscii),
            Op::NoWordBoundary => Hir::look(Look::WordAsciiNegate),
            Op::Capture => {
                let hir_idx = self.alloc_cap();
                if re.cap < self.cap_map.len() {
                    self.cap_map[re.cap] = Some(hir_idx as usize);
                }
                Hir::capture(Capture {
                    index: hir_idx,
                    // Deliberately omit `name` in HIR: Go allows duplicate named captures
                    // (e.g. `(?P<a>x)(?P<a>y)`), which `regex_automata::GroupInfo` rejects.
                    // Names are stored on `gostd::regexp::Regexp::subexp_names` directly.
                    name: None,
                    sub: Box::new(self.lower(&re.sub[0])),
                })
            }
            Op::Star => Hir::repetition(Repetition {
                min: 0,
                max: None,
                greedy: !re.flags.contains(Flags::NON_GREEDY),
                sub: Box::new(self.lower(&re.sub[0])),
            }),
            Op::Plus => Hir::repetition(Repetition {
                min: 1,
                max: None,
                greedy: !re.flags.contains(Flags::NON_GREEDY),
                sub: Box::new(self.lower(&re.sub[0])),
            }),
            Op::Quest => Hir::repetition(Repetition {
                min: 0,
                max: Some(1),
                greedy: !re.flags.contains(Flags::NON_GREEDY),
                sub: Box::new(self.lower(&re.sub[0])),
            }),
            Op::Repeat => {
                if re.min == 0 && re.max == 0 {
                    // Dead subtree: leave any inner Go captures unmapped (`None` -> `[-1, -1]`).
                    return Hir::empty();
                }
                Hir::repetition(Repetition {
                    min: re.min.max(0) as u32,
                    max: if re.max < 0 {
                        None
                    } else {
                        Some(re.max as u32)
                    },
                    greedy: !re.flags.contains(Flags::NON_GREEDY),
                    sub: Box::new(self.lower(&re.sub[0])),
                })
            }
            Op::Concat => {
                let subs: Vec<Hir> = re.sub.iter().map(|s| self.lower(s)).collect();
                Hir::concat(subs)
            }
            Op::Alternate => {
                if re.sub.len() <= 1 {
                    let subs: Vec<Hir> = re.sub.iter().map(|s| self.lower(s)).collect();
                    return Hir::alternation(subs);
                }
                // Wrap each branch in a distinct synthetic capture group so `Hir::alternation`
                // never runs `lift_common_prefix` over non-literal/quantified prefixes.
                let subs: Vec<Hir> = re
                    .sub
                    .iter()
                    .map(|s| {
                        let synth = self.alloc_cap();
                        let sub = self.lower(s);
                        Hir::capture(Capture {
                            index: synth,
                            name: None,
                            sub: Box::new(sub),
                        })
                    })
                    .collect();
                Hir::alternation(subs)
            }
            Op::LeftParen | Op::VerticalBar => Hir::fail(),
        }
    }
}

fn lower_literal(runes: &[u32], fold_case: bool) -> Hir {
    if !fold_case {
        let mut bytes = Vec::with_capacity(runes.len());
        let mut buf = [0u8; 4];
        for &r in runes {
            let Some(ch) = char::from_u32(r) else {
                // Surrogate code points (0xD800..=0xDFFF) never appear in UTF-8 decoded runes.
                return Hir::fail();
            };
            bytes.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
        }
        return Hir::literal(bytes);
    }

    let mut parts = Vec::with_capacity(runes.len());
    let mut plain = Vec::new();
    let mut buf = [0u8; 4];
    for &r in runes {
        let Some(ch) = char::from_u32(r) else {
            return Hir::fail();
        };
        let next = simple_fold_u32(r);
        if next == r {
            plain.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        if !plain.is_empty() {
            parts.push(Hir::literal(std::mem::take(&mut plain)));
        }
        let mut ranges = vec![ClassUnicodeRange::new(ch, ch)];
        let mut cur = next;
        while cur != r {
            if let Some(fch) = char::from_u32(cur) {
                ranges.push(ClassUnicodeRange::new(fch, fch));
            }
            cur = simple_fold_u32(cur);
        }
        parts.push(Hir::class(Class::Unicode(ClassUnicode::new(ranges))));
    }
    if !plain.is_empty() {
        parts.push(Hir::literal(plain));
    }
    Hir::concat(parts)
}

fn lower_char_class(pairs: &[u32]) -> Hir {
    let mut ranges = Vec::with_capacity(pairs.len() / 2);
    for &[raw_lo, raw_hi] in pairs.as_chunks::<2>().0 {
        let (lo, hi) = (raw_lo, raw_hi.min(MAX_RUNE));
        if lo > hi {
            continue;
        }
        // Split around UTF-16 surrogate gap 0xD800..=0xDFFF (cannot occur in UTF-8 decoded runes).
        if hi < 0xD800 || lo > 0xDFFF {
            if let (Some(a), Some(b)) = (char::from_u32(lo), char::from_u32(hi)) {
                ranges.push(ClassUnicodeRange::new(a, b));
            }
        } else {
            if lo < 0xD800 {
                ranges.push(ClassUnicodeRange::new(
                    char::from_u32(lo).unwrap(),
                    char::from_u32(0xD7FF).unwrap(),
                ));
            }
            if hi > 0xDFFF {
                ranges.push(ClassUnicodeRange::new(
                    char::from_u32(0xE000).unwrap(),
                    char::from_u32(hi).unwrap(),
                ));
            }
        }
    }
    if ranges.is_empty() {
        return Hir::fail();
    }
    Hir::class(Class::Unicode(ClassUnicode::new(ranges)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn find_all_n_limits_and_nesting_depth() {
        let re = Regexp::compile(b"(a+)").unwrap();
        assert_eq!(re.find_all_index(b"a aa aaa", 0), vec![]);
        assert_eq!(re.find_all_index(b"a aa aaa", 1), vec![(0, 1)]);
        assert_eq!(re.find_all_index(b"a aa aaa", 2), vec![(0, 1), (2, 4)]);
        assert_eq!(
            re.find_all_submatch_index(b"a aa aaa", 0),
            Vec::<Vec<isize>>::new()
        );
        assert_eq!(
            re.find_all_submatch_index(b"a aa aaa", 1),
            vec![vec![0, 1, 0, 1]]
        );

        // Exceeding Go's maxHeight (1000) returns ErrNestingDepth with Go's exact error text.
        let deep = format!("{}a{}", "(".repeat(1001), ")".repeat(1001));
        let err = Regexp::compile(deep.as_bytes()).unwrap_err();
        assert_eq!(err.code, ErrorCode::NestingDepth);
        assert!(
            String::from_utf8_lossy(&err.to_bytes())
                .starts_with("error parsing regexp: expression nests too deeply: `(((")
        );
    }

    #[test]
    fn unicode_class_repeat_and_parser_reuse_limits() {
        // Valid Go Unicode-class repeat that exceeds regex-automata's default 10 MiB NFA limit.
        let re = Regexp::compile(br"\pL{1000}").unwrap();
        let ok = "a".repeat(1000);
        let short = "a".repeat(999);
        assert!(re.is_match(ok.as_bytes()));
        assert!(!re.is_match(short.as_bytes()));

        // Merged char alternations reuse parser nodes just like Go's p.reuse, so a large
        // literal under MAX_RUNES alongside a {1000} repeat does not prematurely trip ErrLarge.
        let mut pat = String::with_capacity(4_020_000);
        pat.push('(');
        for i in 0..3500 {
            if i > 0 {
                pat.push('|');
            }
            pat.push(char::from(b'a' + (i % 26) as u8));
        }
        pat.push_str(")x{1000}");
        pat.push_str(&"y".repeat(4_000_000));
        assert!(syntax::parse(pat.as_bytes(), Flags::PERL).is_ok());

        // Partial literal factoring updates child Op::Literal size metrics rather than
        // double-counting the drained prefix runes.
        let prefix = "a".repeat(2_000_000);
        let factored = format!("({prefix}b)(p)|({prefix}c)(q)");
        assert!(syntax::parse(factored.as_bytes(), Flags::PERL).is_ok());
    }

    #[test]
    fn alternation_quantified_prefix_preserves_leftmost_first() {
        let re1 = Regexp::compile(br"a.*?c|a.*?b").unwrap();
        assert_eq!(re1.find_index(b"abc"), Some((0, 3)));

        let re2 = Regexp::compile(br".*?c|.*?b").unwrap();
        assert_eq!(re2.find_index(b"abc"), Some((0, 3)));
        assert_eq!(re2.find_all_index(b"abc", -1), vec![(0, 3)]);

        let re3 = Regexp::compile(br"a(?:.*c|.*b)").unwrap();
        assert_eq!(re3.find_index(b"abcb"), Some((0, 3)));

        let re4 = Regexp::compile(br"(a)(.*?c)|(a)(.*?b)").unwrap();
        assert_eq!(re4.num_subexp(), 4);
        assert_eq!(
            re4.find_submatch_index(b"abc"),
            Some(vec![0, 3, 0, 1, 1, 3, -1, -1, -1, -1])
        );

        let re5 = Regexp::compile(br"(a.*?c|a.*?b)(d)").unwrap();
        assert_eq!(re5.num_subexp(), 2);
        assert_eq!(
            re5.find_submatch_index(b"abcd"),
            Some(vec![0, 4, 0, 3, 3, 4])
        );
    }

    #[test]
    fn quote_meta_matches_go_stdlib() {
        assert_eq!(quote_meta(b""), b"");
        assert_eq!(quote_meta(b"abc_123"), b"abc_123");
        assert_eq!(
            quote_meta(br"\.+*?()|[]{}^$"),
            br"\\\.\+\*\?\(\)\|\[\]\{\}\^\$"
        );
        assert_eq!(
            quote_meta("表_a.b(1)".as_bytes()),
            r"表_a\.b\(1\)".as_bytes()
        );
        // Non-UTF-8 bytes are preserved verbatim (not replaced with U+FFFD), so `Regexp::compile`
        // rejects them with an invalid-UTF-8 error just like Go `regexp.Compile`.
        assert_eq!(quote_meta(b"\xff.a"), b"\xff\\.a");
        assert!(Regexp::compile(b"(?i)^\xff$").is_err());
        // Verify ASCII \w differs from Unicode \w (Go parity).
        let re = Regexp::compile(br"(?i)^\w+$").unwrap();
        assert!(re.is_match(b"abc_123"));
        assert!(!re.is_match("表1".as_bytes()));
    }
}
