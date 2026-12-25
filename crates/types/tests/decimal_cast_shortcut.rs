//! `dec_fits_specified_tp` may only say yes when `produce_dec_with_specified_tp` returns the same
//! decimal without an error or a warning.

use std::sync::{Arc, Mutex};
use tidb_base::Error;
use tidb_base::contextutil::WarnAppender;
use tidb_base::gostd::time::utc;
use tidb_base::mysql::{TypeNewDecimal, UnsignedFlag};
use tidb_parser::types::FieldType;
use tidb_types::context::{DefaultStmtFlags, new_context};
use tidb_types::datum::{dec_fits_specified_tp, produce_dec_with_specified_tp};
use tidb_types::field_type::new_field_type;
use tidb_types::mydecimal::{
    MyDecimal, new_dec_from_int, new_dec_from_string_for_test, new_dec_from_uint,
};

fn decimal_type(flen: isize, decimal: isize, unsigned: bool) -> FieldType {
    let mut tp = new_field_type(TypeNewDecimal);
    tp.set_flen(flen);
    tp.set_decimal(decimal);
    if unsigned {
        tp.add_flag(UnsignedFlag);
    }
    tp
}

#[test]
fn shortcut_only_skips_casts_that_change_nothing() {
    let mut values: Vec<MyDecimal> = Vec::new();
    // 1, 10, ... with their neighbours: every number of digits and of words.
    for p in 0..19 {
        for d in [-1i64, 0, 1] {
            let v = 10i64.pow(p) + d;
            values.extend([new_dec_from_int(v), new_dec_from_int(-v)]);
        }
    }
    values.extend([i64::MIN, i64::MAX].map(new_dec_from_int));
    values.extend([0, u64::MAX].map(new_dec_from_uint));
    for s in [
        "0.0",
        "-0.0",
        "0.5",
        "-0.5",
        "9.99",
        "-9.99",
        "000123.40",
        "99999.99",
        "12345678901.123456789",
        "-12345678901234567890.1234567890",
        "0.000000000000000000000000000001",
    ] {
        values.push(new_dec_from_string_for_test(s));
    }

    let warns = Arc::new(Mutex::new(0));
    let ctx = new_context(
        DefaultStmtFlags,
        utc(),
        Arc::new(CountWarnings(warns.clone())),
    );
    let (mut skipped, mut checked) = (0, 0);
    for flen in -1..=65 {
        for decimal in -1..=30 {
            for unsigned in [false, true] {
                let tp = decimal_type(flen, decimal, unsigned);
                for v in &values {
                    if !dec_fits_specified_tp(v, &tp) {
                        checked += 1;
                        continue;
                    }
                    skipped += 1;
                    let (res, err) = produce_dec_with_specified_tp(&ctx, *v, &tp);
                    assert!(err.is_ok(), "{v:?} {tp:?}");
                    assert_eq!(res, Some(*v), "{tp:?}");
                }
            }
        }
    }
    assert_eq!(*warns.lock().unwrap(), 0);
    assert!(skipped > 10_000 && checked > 10_000, "{skipped} {checked}");

    // What SUM(bigint) casts to: every value below 10^18 takes the shortcut.
    let sum_arg = decimal_type(20, 0, false);
    for v in [0, 1, -1, 999_999_999, 999_999_999_999_999_999] {
        assert!(dec_fits_specified_tp(&new_dec_from_int(v), &sum_arg), "{v}");
    }
}

struct CountWarnings(Arc<Mutex<usize>>);

impl WarnAppender for CountWarnings {
    fn append_warning(&self, _err: Error) {
        *self.0.lock().unwrap() += 1;
    }
    fn append_note(&self, _msg: Error) {
        *self.0.lock().unwrap() += 1;
    }
}
