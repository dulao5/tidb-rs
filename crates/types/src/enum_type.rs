//! go-file: pkg/types/enum.go
//!
//! Mapping: Go `string` names may hold any byte (`Vec<u8>`). `errors.Wrap(ErrTruncated,
//! msg)` attaches `msg` via `Error::annotate` so `err.error()` matches Go's wrapped text
//! while `ErrTruncated.equal(&err)` stays true.

use crate::collate;
use crate::errors::{ErrTruncated, Error};
use crate::gostd::parse_uint_base0;
use crate::stringutil;

/// Formats Go's `fmt.Sprintf("convert to MySQL enum failed: item %s is not in enum %v", name, elems)`.
// glue: Go fmt.Sprintf("%v", []string) + errors.Wrap(ErrTruncated, errMsg)
fn enum_item_not_found_err(name: &[u8], elems: &[Vec<u8>]) -> Error {
    let mut msg = b"convert to MySQL enum failed: item ".to_vec();
    msg.extend_from_slice(name);
    msg.extend_from_slice(b" is not in enum [");
    for (i, elem) in elems.iter().enumerate() {
        if i > 0 {
            msg.push(b' ');
        }
        msg.extend_from_slice(elem);
    }
    msg.push(b']');
    ErrTruncated.clone().annotate(msg)
}

/// Enum is for MySQL enum type.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Enum {
    pub name: Vec<u8>,
    pub value: u64,
}

impl Enum {
    /// Copy deep copy an Enum.
    // go: Enum.Copy L1
    pub fn copy(&self) -> Enum {
        Enum {
            name: stringutil::copy(&self.name),
            value: self.value,
        }
    }

    /// String implements fmt.Stringer interface.
    // go: Enum.String L1
    pub fn string(&self) -> Vec<u8> {
        self.name.clone()
    }

    /// ToNumber changes enum index to float64 for numeric operation.
    // go: Enum.ToNumber L1
    pub fn to_number(&self) -> f64 {
        self.value as f64
    }
}

/// ParseEnum creates a Enum with item name or value.
// go: ParseEnum L1
pub fn parse_enum(elems: &[Vec<u8>], name: &[u8], collation: &str) -> Result<Enum, Error> {
    if let Ok(enum_name) = parse_enum_name(elems, name, collation) {
        return Ok(enum_name);
    }
    // name doesn't exist, maybe an integer?
    if let Some(num) = parse_uint_base0(name) {
        return parse_enum_value(elems, num);
    }
    Err(enum_item_not_found_err(name, elems))
}

/// ParseEnumName creates a Enum with item name.
// go: ParseEnumName L1
pub fn parse_enum_name(elems: &[Vec<u8>], name: &[u8], collation: &str) -> Result<Enum, Error> {
    let ctor = collate::get_collator(collation);
    for (i, n) in elems.iter().enumerate() {
        if ctor.compare(n, name) == 0 {
            return Ok(Enum {
                name: n.clone(),
                value: i as u64 + 1,
            });
        }
    }
    Err(enum_item_not_found_err(name, elems))
}

/// ParseEnumValue creates a Enum with special number.
// go: ParseEnumValue L1
pub fn parse_enum_value(elems: &[Vec<u8>], number: u64) -> Result<Enum, Error> {
    if number == 0 || number > elems.len() as u64 {
        let msg = format!(
            "convert to MySQL enum failed: number {number} overflow enum boundary [1, {}]",
            elems.len()
        );
        return Err(ErrTruncated.clone().annotate(msg));
    }
    Ok(Enum {
        name: elems[(number - 1) as usize].clone(),
        value: number,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_enum_error_messages_match_go() {
        let elems = vec![b"a".to_vec(), b"b".to_vec()];

        let err = parse_enum(&elems, b"z", "utf8mb4_bin").unwrap_err();
        assert!(ErrTruncated.equal(&err));
        assert_eq!(
            String::from_utf8_lossy(&err.error()),
            "convert to MySQL enum failed: item z is not in enum [a b]: [types:1265]Data truncated for column '%s' at row %d"
        );

        let err = parse_enum_name(&elems, b"z", "utf8mb4_bin").unwrap_err();
        assert!(ErrTruncated.equal(&err));
        assert_eq!(
            String::from_utf8_lossy(&err.error()),
            "convert to MySQL enum failed: item z is not in enum [a b]: [types:1265]Data truncated for column '%s' at row %d"
        );

        let err = parse_enum_value(&elems, 3).unwrap_err();
        assert!(ErrTruncated.equal(&err));
        assert_eq!(
            String::from_utf8_lossy(&err.error()),
            "convert to MySQL enum failed: number 3 overflow enum boundary [1, 2]: [types:1265]Data truncated for column '%s' at row %d"
        );

        let err = parse_enum_value(&elems, 0).unwrap_err();
        assert!(ErrTruncated.equal(&err));
        assert_eq!(
            String::from_utf8_lossy(&err.error()),
            "convert to MySQL enum failed: number 0 overflow enum boundary [1, 2]: [types:1265]Data truncated for column '%s' at row %d"
        );

        let mut ft = tidb_parser::types::FieldType::new(tidb_base::mysql::TypeEnum);
        ft.set_elems(Some(elems));
        ft.set_collate("utf8mb4_bin");
        let ctx = &*crate::context::DefaultStmtNoWarningContext;

        let (_, err) = crate::datum::new_string_datum(b"z".to_vec()).convert_to(ctx, &ft);
        let err = err.unwrap_err();
        assert!(ErrTruncated.equal(&err));
        assert_eq!(
            String::from_utf8_lossy(&err.error()),
            "convert to MySQL enum failed: item z is not in enum [a b]: [types:1265]Data truncated for column '%s' at row %d"
        );

        let (_, err) = crate::datum::new_int_datum(-1).convert_to(ctx, &ft);
        let err = err.unwrap_err();
        assert!(ErrTruncated.equal(&err));
        let err_bytes = err.error();
        let msg = String::from_utf8_lossy(&err_bytes);
        assert!(
            msg.starts_with("convert to MySQL enum failed: ")
                && msg.ends_with(": [types:1265]Data truncated for column '%s' at row %d"),
            "unexpected error: {msg}"
        );
    }

    #[test]
    fn handle_truncate_strips_enum_wrap_in_warnings_and_errors() {
        use std::sync::Arc;
        use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};

        let mut ft = tidb_parser::types::FieldType::new(tidb_base::mysql::TypeEnum);
        ft.set_elems(Some(vec![b"a".to_vec(), b"b".to_vec()]));
        ft.set_collate("utf8mb4_bin");
        let bare = "[types:1265]Data truncated for column '%s' at row %d";

        // Non-strict mode (FlagTruncateAsWarning): HandleTruncate records the unwrapped cause
        // as a warning (matching Go pkg/types/truncate.go:30 `err = errors.Cause(err)`).
        let warns = Arc::new(new_static_warn_handler(4));
        let warn_ctx = crate::context::new_context(
            crate::context::FlagTruncateAsWarning,
            crate::context::DefaultStmtNoWarningContext.location(),
            warns.clone(),
        );
        let (_, conv_err) =
            crate::datum::new_string_datum(b"z".to_vec()).convert_to(&warn_ctx, &ft);
        assert!(warn_ctx.handle_truncate(conv_err).is_ok());
        let recorded = warns.truncate_warnings(0);
        assert_eq!(recorded.len(), 1);
        assert_eq!(String::from_utf8_lossy(&recorded[0].err.error()), bare);

        // Strict mode: HandleTruncate returns the unwrapped cause as the error.
        let strict_ctx = &*crate::context::DefaultStmtNoWarningContext;
        let (_, conv_err) =
            crate::datum::new_string_datum(b"z".to_vec()).convert_to(strict_ctx, &ft);
        let err = strict_ctx.handle_truncate(conv_err).unwrap_err();
        assert_eq!(String::from_utf8_lossy(&err.error()), bare);
    }
}
