//! go-file: pkg/executor/show.go
//!
//! Helpers of the SHOW executors that other executors use.

use tidb_base::mysql;
use tidb_parser::gocharset;

// go: getDefaultCollate L1
pub fn get_default_collate(charset_name: &str) -> String {
    let (ch, err) = gocharset::get_charset_info(charset_name);
    match (ch, err) {
        (Some(ch), Ok(())) => ch.default_collation(),
        // The charset is invalid, return server default.
        _ => mysql::DefaultCollationName.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_collate_of_known_and_unknown_charsets() {
        assert_eq!(get_default_collate("utf8"), "utf8_bin");
        assert_eq!(get_default_collate("latin1"), "latin1_bin");
        assert_eq!(get_default_collate("no_such_charset"), "utf8mb4_bin");
    }
}
