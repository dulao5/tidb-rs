//! Go `regexp/syntax` Perl and POSIX ASCII character groups (Go 1.25.12).
//!
//! go-file: $GOROOT/src/regexp/syntax/perl_groups.go

/// A named character group: `sign` is `+1` (positive) or `-1` (negated), and `class` is a flat
/// list of inclusive `[lo, hi]` Unicode code-point pairs.
#[derive(Clone, Copy, Debug)]
pub(super) struct CharGroup {
    pub sign: i8,
    pub class: &'static [u32],
}

// \d
const CODE1: &[u32] = &[0x30, 0x39];
// \s
const CODE2: &[u32] = &[0x9, 0xa, 0xc, 0xd, 0x20, 0x20];
// \w
const CODE3: &[u32] = &[0x30, 0x39, 0x41, 0x5a, 0x5f, 0x5f, 0x61, 0x7a];
// [:alnum:]
const CODE4: &[u32] = &[0x30, 0x39, 0x41, 0x5a, 0x61, 0x7a];
// [:alpha:]
const CODE5: &[u32] = &[0x41, 0x5a, 0x61, 0x7a];
// [:ascii:]
const CODE6: &[u32] = &[0x0, 0x7f];
// [:blank:]
const CODE7: &[u32] = &[0x9, 0x9, 0x20, 0x20];
// [:cntrl:]
const CODE8: &[u32] = &[0x0, 0x1f, 0x7f, 0x7f];
// [:digit:]
const CODE9: &[u32] = &[0x30, 0x39];
// [:graph:]
const CODE10: &[u32] = &[0x21, 0x7e];
// [:lower:]
const CODE11: &[u32] = &[0x61, 0x7a];
// [:print:]
const CODE12: &[u32] = &[0x20, 0x7e];
// [:punct:]
const CODE13: &[u32] = &[0x21, 0x2f, 0x3a, 0x40, 0x5b, 0x60, 0x7b, 0x7e];
// [:space:]
const CODE14: &[u32] = &[0x9, 0xd, 0x20, 0x20];
// [:upper:]
const CODE15: &[u32] = &[0x41, 0x5a];
// [:word:]
const CODE16: &[u32] = &[0x30, 0x39, 0x41, 0x5a, 0x5f, 0x5f, 0x61, 0x7a];
// [:xdigit:]
const CODE17: &[u32] = &[0x30, 0x39, 0x41, 0x46, 0x61, 0x66];

/// Lookup table for Go `syntax.perlGroup` (`\d`, `\D`, `\s`, `\S`, `\w`, `\W`).
// go-std: regexp/syntax.perlGroup L1
pub(super) fn perl_group(name: &[u8]) -> Option<CharGroup> {
    match name {
        br"\d" => Some(CharGroup {
            sign: 1,
            class: CODE1,
        }),
        br"\D" => Some(CharGroup {
            sign: -1,
            class: CODE1,
        }),
        br"\s" => Some(CharGroup {
            sign: 1,
            class: CODE2,
        }),
        br"\S" => Some(CharGroup {
            sign: -1,
            class: CODE2,
        }),
        br"\w" => Some(CharGroup {
            sign: 1,
            class: CODE3,
        }),
        br"\W" => Some(CharGroup {
            sign: -1,
            class: CODE3,
        }),
        _ => None,
    }
}

/// Lookup table for Go `syntax.posixGroup` (`[:alnum:]`..`[:^xdigit:]`).
// go-std: regexp/syntax.posixGroup L1
pub(super) fn posix_group(name: &[u8]) -> Option<CharGroup> {
    match name {
        b"[:alnum:]" => Some(CharGroup {
            sign: 1,
            class: CODE4,
        }),
        b"[:^alnum:]" => Some(CharGroup {
            sign: -1,
            class: CODE4,
        }),
        b"[:alpha:]" => Some(CharGroup {
            sign: 1,
            class: CODE5,
        }),
        b"[:^alpha:]" => Some(CharGroup {
            sign: -1,
            class: CODE5,
        }),
        b"[:ascii:]" => Some(CharGroup {
            sign: 1,
            class: CODE6,
        }),
        b"[:^ascii:]" => Some(CharGroup {
            sign: -1,
            class: CODE6,
        }),
        b"[:blank:]" => Some(CharGroup {
            sign: 1,
            class: CODE7,
        }),
        b"[:^blank:]" => Some(CharGroup {
            sign: -1,
            class: CODE7,
        }),
        b"[:cntrl:]" => Some(CharGroup {
            sign: 1,
            class: CODE8,
        }),
        b"[:^cntrl:]" => Some(CharGroup {
            sign: -1,
            class: CODE8,
        }),
        b"[:digit:]" => Some(CharGroup {
            sign: 1,
            class: CODE9,
        }),
        b"[:^digit:]" => Some(CharGroup {
            sign: -1,
            class: CODE9,
        }),
        b"[:graph:]" => Some(CharGroup {
            sign: 1,
            class: CODE10,
        }),
        b"[:^graph:]" => Some(CharGroup {
            sign: -1,
            class: CODE10,
        }),
        b"[:lower:]" => Some(CharGroup {
            sign: 1,
            class: CODE11,
        }),
        b"[:^lower:]" => Some(CharGroup {
            sign: -1,
            class: CODE11,
        }),
        b"[:print:]" => Some(CharGroup {
            sign: 1,
            class: CODE12,
        }),
        b"[:^print:]" => Some(CharGroup {
            sign: -1,
            class: CODE12,
        }),
        b"[:punct:]" => Some(CharGroup {
            sign: 1,
            class: CODE13,
        }),
        b"[:^punct:]" => Some(CharGroup {
            sign: -1,
            class: CODE13,
        }),
        b"[:space:]" => Some(CharGroup {
            sign: 1,
            class: CODE14,
        }),
        b"[:^space:]" => Some(CharGroup {
            sign: -1,
            class: CODE14,
        }),
        b"[:upper:]" => Some(CharGroup {
            sign: 1,
            class: CODE15,
        }),
        b"[:^upper:]" => Some(CharGroup {
            sign: -1,
            class: CODE15,
        }),
        b"[:word:]" => Some(CharGroup {
            sign: 1,
            class: CODE16,
        }),
        b"[:^word:]" => Some(CharGroup {
            sign: -1,
            class: CODE16,
        }),
        b"[:xdigit:]" => Some(CharGroup {
            sign: 1,
            class: CODE17,
        }),
        b"[:^xdigit:]" => Some(CharGroup {
            sign: -1,
            class: CODE17,
        }),
        _ => None,
    }
}
