//! go-file: pkg/planner/util/fixcontrol/get.go
//!
//! `fixcontrol` (block D09.13): the lookups of the optimizer fix control map. Only the fix
//! numbers that ported code reads are defined; `ParseToMap` (`set.go`) is in the session
//! variables (`tidb_sessionctx::variable::session_state::parse_to_map`), which parse the
//! variable.

// Go constant names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashMap;

/// Fix44262 controls whether dynamic partition pruning can be enabled without global stats.
pub const Fix44262: u64 = 44262;
/// Fix44389 controls whether to consider non-point ranges of some CNF item when building ranges.
pub const Fix44389: u64 = 44389;
/// Fix54337 controls whether to apply or not range intersection for index access.
pub const Fix54337: u64 = 54337;
/// Fix52592 controls whether to disallow fast path for Get and BatchGet (the point get fast
/// path, D10.8).
pub const Fix52592: u64 = 52592;
/// Fix44830 controls whether to allow to cache Batch/PointGet from some complex scenarios.
pub const Fix44830: u64 = 44830;
/// Fix44855 controls whether to use a more accurate upper bound when estimating row count of index
/// range scan under inner side of index join.
pub const Fix44855: u64 = 44855;
/// Fix45132 controls whether to use access range row count to determine access path on the Skyline pruning.
pub const Fix45132: u64 = 45132;
/// Fix46177 controls whether to explore enforced plans for DataSource if it has already found an unenforced plan.
pub const Fix46177: u64 = 46177;
/// Fix52869 controls whether to disable the limitation that index merge path won't be generated automatically when
/// there exist other single-index access paths that do range scan.
pub const Fix52869: u64 = 52869;
/// Fix33031 controls whether to disallow plan cache for partitioned
/// tables (both prepared statments and non-prepared statements)
pub const Fix33031: u64 = 33031;
/// Fix44823 controls the maximum number of parameters for a query that can be cached in the Plan Cache.
pub const Fix44823: u64 = 44823;
/// Fix45798 controls whether to cache plans that access generated columns.
pub const Fix45798: u64 = 45798;
/// Fix49736 controls whether to force the optimizer to use plan cache even if there is risky optimization.
/// This fix-control is test-only.
pub const Fix49736: u64 = 49736;
/// Fix47400 controls whether cardinality estimation may return 0 rows instead of clamping to 1.
pub const Fix47400: u64 = 47400;
/// Fix45822 controls whether to eliminate Apply when the right-side columns are unused.
pub const Fix45822: u64 = 45822;
/// Fix43817 controls whether evaluating non-correlated subqueries during optimization is disallowed.
pub const Fix43817: u64 = 43817;

/// GetStr fetches the given key from the fix control map as a string type.
///
/// Go's nil map is an empty map here (both have no keys).
// go: GetStr L1
pub fn get_str(fix_control_map: &HashMap<u64, String>, key: u64) -> (String, bool) {
    let Some(raw_value) = fix_control_map.get(&key) else {
        return (String::new(), false);
    };
    (raw_value.clone(), true)
}

/// GetStrWithDefault fetches the given key from the fix control map as a string type,
/// and a default value would be returned when fail to fetch the expected key.
// go: GetStrWithDefault L1
pub fn get_str_with_default(
    fix_control_map: &HashMap<u64, String>,
    key: u64,
    default_val: &str,
) -> String {
    let (value, exists) = get_str(fix_control_map, key);
    if !exists {
        return default_val.to_owned();
    }
    value
}

/// GetBool fetches the given key from the fix control map as a boolean type.
///
/// Go's nil map is an empty map here (both have no keys).
// go: GetBool L1
pub fn get_bool(fix_control_map: &HashMap<u64, String>, key: u64) -> (bool, bool) {
    let Some(raw_value) = fix_control_map.get(&key) else {
        return (false, false);
    };
    // The same as TiDBOptOn in sessionctx/variable.
    let value = raw_value.eq_ignore_ascii_case("ON") || raw_value == "1";
    (value, true)
}

/// GetBoolWithDefault fetches the given key from the fix control map as a boolean type,
/// and a default value would be returned when fail to fetch the expected key.
// go: GetBoolWithDefault L1
pub fn get_bool_with_default(
    fix_control_map: &HashMap<u64, String>,
    key: u64,
    default_val: bool,
) -> bool {
    let (value, exists) = get_bool(fix_control_map, key);
    if !exists {
        return default_val;
    }
    value
}

/// GetInt fetches the given key from the fix control map as an int64 type: the value, whether
/// the key exists and the parse error (Go's `strconv.ParseInt(rawValue, 10, 64)`).
// go: GetInt L1
pub fn get_int(fix_control_map: &HashMap<u64, String>, key: u64) -> (i64, bool, bool) {
    let Some(raw_value) = fix_control_map.get(&key) else {
        return (0, false, false);
    };
    // The same as TidbOptInt64 in sessionctx/variable.
    let (value, parse_err) = tidb_base::gostd::strconv::parse_int(raw_value.as_bytes(), "ParseInt");
    (value, true, parse_err.is_err())
}

/// GetIntWithDefault fetches the given key from the fix control map as an int64 type,
/// and a default value would be returned when fail to fetch the expected key.
// go: GetIntWithDefault L1
pub fn get_int_with_default(
    fix_control_map: &HashMap<u64, String>,
    key: u64,
    default_val: i64,
) -> i64 {
    let (value, exists, parse_err) = get_int(fix_control_map, key);
    if !exists || parse_err {
        return default_val;
    }
    value
}

/// GetFloat fetches the given key from the fix control map as a float64 type: the value,
/// whether the key exists and whether `strconv.ParseFloat(rawValue, 64)` failed (on a range
/// error Go's value is ±Inf, as here).
// go: GetFloat L1
pub fn get_float(fix_control_map: &HashMap<u64, String>, key: u64) -> (f64, bool, bool) {
    let Some(raw_value) = fix_control_map.get(&key) else {
        return (0.0, false, false);
    };
    // The same as tidbOptFloat64 in sessionctx/variable.
    match tidb_base::gostd::strconv::parse_float(raw_value) {
        Ok(v) => (v, true, false),
        Err(true) => {
            let v = if raw_value.starts_with('-') {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
            (v, true, true)
        }
        Err(false) => (0.0, true, true),
    }
}

/// GetFloatWithDefault fetches the given key from the fix control map as a float64 type,
/// // and a default value would be returned when fail to fetch the expected key.
// go: GetFloatWithDefault L1
pub fn get_float_with_default(
    fix_control_map: &HashMap<u64, String>,
    key: u64,
    default_val: f64,
) -> f64 {
    let (value, exists, parse_err) = get_float(fix_control_map, key);
    if !exists || parse_err {
        return default_val;
    }
    value
}
