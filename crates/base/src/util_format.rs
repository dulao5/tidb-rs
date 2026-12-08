//! go-file: pkg/util/format/format.go
//!
//! `format.OutputFormat` (`D00.3`): escapes `\0`, `'`, `\n`, `\r`, and `\` (unlike
//! `pkg/parser/format.OutputFormat`, which leaves `\` unescaped).

/// OutputFormat output escape character with backslash.
// go: OutputFormat L1
pub fn output_format(s: &[u8]) -> String {
    let mut buf = String::new();
    for r in crate::gostd::runes(s) {
        match r {
            '\0' => buf.push_str("\\0"),
            '\'' => buf.push_str("''"),
            '\n' => buf.push_str("\\n"),
            '\r' => buf.push_str("\\r"),
            '\\' => buf.push_str("\\\\"),
            r => buf.push(r),
        }
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn util_output_format_escapes_backslash_and_control_runes() {
        assert_eq!(output_format(b"\\"), "\\\\");
        assert_eq!(output_format(b"a\\b'c\n\r\0"), "a\\\\b''c\\n\\r\\0");
        assert_eq!(output_format(b"\xff\\"), "\u{FFFD}\\\\");
    }
}
