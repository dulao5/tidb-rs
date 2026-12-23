//! go-file: pkg/expression/builtin_registry.go
//! go-file: pkg/expression/builtin.go
//!
//! The `funcs` table of `builtin.go`: function name → function class. Each entry carries the
//! class's `baseFunctionClass` (name for errors, argument counts) and the display name of
//! the two classes with `getDisplayName`; the entries are generated from the Go source
//! (`tools/expr-gen/gen_registry.py`, [`crate::builtin_registry_gen`]).
//!
//! A class's `getFunction` (choosing the signature) belongs to its function family's block
//! (D08.4–D08.9) and is added to the entry as that family is ported; `NewFunction*`
//! (`scalar_function.go`, D08.1) comes with the first family (spec §3.2).
//!
//! tidb-rs has no function extensions (`pkg/extension`), so the extension functions Go adds
//! to `GetBuiltinList` are none (spec §4).

use std::collections::HashMap;
use std::sync::LazyLock;

use tidb_base::Error;

use crate::ast_funcs as ast;
use crate::builtin::BaseFunctionClass;
use crate::builtin_registry_gen::FUNCS;

/// An entry of `funcs`.
#[derive(Debug)]
pub struct FuncClassEntry {
    /// The map key (`ast.Xxx`).
    pub name: &'static str,
    /// The Go type of the function class, e.g. `coalesceFunctionClass`.
    pub class: &'static str,
    /// The class's `baseFunctionClass`.
    pub base: BaseFunctionClass,
    /// `getDisplayName()` of the classes implementing `functionClassWithName`.
    pub display_name: Option<&'static str>,
}

/// `funcs` by name.
static FUNCS_BY_NAME: LazyLock<HashMap<&'static str, &'static FuncClassEntry>> =
    LazyLock::new(|| FUNCS.iter().map(|e| (e.name, e)).collect());

/// `funcs[name]`.
// glue: map lookup in funcs
pub fn lookup(name: &str) -> Option<&'static FuncClassEntry> {
    FUNCS_BY_NAME.get(name).copied()
}

/// RegisteredBuiltinFunctionNames returns a sorted snapshot of builtin function names.
// go: RegisteredBuiltinFunctionNames L1
pub fn registered_builtin_function_names() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = FUNCS.iter().map(|e| e.name).collect();
    names.sort_unstable();
    names
}

/// VerifyArgsWrapper verifies a function by its name and the count of the arguments.
/// Note that this function assumes that the function is supported.
// go: pkg/expression/builtin.go VerifyArgsWrapper L1
pub fn verify_args_wrapper(name: &str, l: usize) -> Result<(), Error> {
    match lookup(name) {
        None => Ok(()),
        Some(f) => f.base.verify_args_by_count(l),
    }
}

/// IsFunctionSupported check if given function name is a builtin sql function.
// go: pkg/expression/builtin.go IsFunctionSupported L1
pub fn is_function_supported(name: &str) -> bool {
    lookup(name).is_some()
}

/// GetDisplayName translate a function name to its display name
// go: pkg/expression/builtin.go GetDisplayName L1
pub fn get_display_name(name: &str) -> &str {
    if let Some(f) = lookup(name)
        && let Some(d) = f.display_name
    {
        return d;
    }
    name
}

/// GetBuiltinList returns a list of builtin functions. Go appends the registered extension
/// functions; tidb-rs has none.
// go: pkg/expression/builtin.go GetBuiltinList L2 (no extension functions)
pub fn get_builtin_list() -> Vec<&'static str> {
    let not_implemented_functions = [ast::RowFunc, ast::IsTruthWithNull];
    let mut res = Vec::with_capacity(FUNCS.len());
    for e in FUNCS {
        let func_name = e.name;
        // Skip not implemented functions
        let mut skip_func = not_implemented_functions.contains(&func_name);
        // Skip literal functions
        // (their names are not readable: 'tidb`.(dateliteral, for example)
        // See: https://github.com/pingcap/parser/pull/591
        if func_name.starts_with("'tidb`.(") {
            skip_func = true;
        }
        if skip_func {
            continue;
        }
        res.push(func_name);
    }
    res.sort_unstable();
    res
}

/// `functionClass.getFunction` of the classes in `funcs`: builds the signature for the
/// arguments.
// glue: Go interface functionClass (the getFunction method; verifyArgs is BaseFunctionClass)
pub trait FunctionClass: Sync {
    /// `getFunction`.
    // glue: method of the functionClass interface (each class's getFunction is annotated where it is ported)
    fn get_function(
        &self,
        ctx: &dyn crate::context::BuildContext,
        args: Vec<crate::expression::ExprRef>,
    ) -> Result<crate::eval::BuiltinFunc, Error>;
}

/// The ported `getFunction` of `funcs[name]`, `None` while the function family is not
/// ported (D08.3–D08.9; the classes are added to this table as their families land).
/// CAST, `from_binary`, `to_binary` and `getvar` are not in `funcs`: `newFunctionImpl`
/// builds them directly.
// glue: dispatch of funcs[name].getFunction over the ported classes
pub fn function_class(name: &str) -> Option<&'static dyn FunctionClass> {
    PORTED_FUNCTION_CLASSES
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, c)| *c)
}

/// The ported classes of `funcs`, by function name. Every `impl FunctionClass for` in this
/// crate must have an entry (test `function_class_registry`; Lucky, review of #95).
// glue: the ported part of Go's funcs map
pub static PORTED_FUNCTION_CLASSES: &[(&str, &(dyn FunctionClass + 'static))] = &[
    (ast::LT, &crate::builtin_compare::LT_CLASS),
    (ast::Coalesce, &crate::builtin_compare::COALESCE_CLASS),
    (ast::Greatest, &crate::builtin_compare::GREATEST_CLASS),
    (ast::Least, &crate::builtin_compare::LEAST_CLASS),
    (ast::Interval, &crate::builtin_compare::INTERVAL_CLASS),
    (ast::Like, &crate::builtin_like::LIKE_CLASS),
    (ast::Ilike, &crate::builtin_ilike::ILIKE_CLASS),
    (ast::Regexp, &crate::builtin_regexp::REGEXP_CLASS),
    (ast::RegexpLike, &crate::builtin_regexp::REGEXP_LIKE_CLASS),
    (
        ast::RegexpSubstr,
        &crate::builtin_regexp::REGEXP_SUBSTR_CLASS,
    ),
    (ast::RegexpInStr, &crate::builtin_regexp::REGEXP_INSTR_CLASS),
    (
        ast::RegexpReplace,
        &crate::builtin_regexp::REGEXP_REPLACE_CLASS,
    ),
    (ast::Concat, &crate::builtin_string::CONCAT_CLASS),
    (ast::ConcatWS, &crate::builtin_string::CONCAT_WS_CLASS),
    (ast::Left, &crate::builtin_string::LEFT_CLASS),
    (ast::Right, &crate::builtin_string::RIGHT_CLASS),
    (ast::Lpad, &crate::builtin_string::LPAD_CLASS),
    (ast::Rpad, &crate::builtin_string::RPAD_CLASS),
    (ast::Reverse, &crate::builtin_string::REVERSE_CLASS),
    (ast::Trim, &crate::builtin_string::TRIM_CLASS),
    (ast::LTrim, &crate::builtin_string::LTRIM_CLASS),
    (ast::RTrim, &crate::builtin_string::RTRIM_CLASS),
    (ast::Quote, &crate::builtin_string::QUOTE_CLASS),
    (ast::FromBase64, &crate::builtin_string::FROM_BASE64_CLASS),
    (ast::ToBase64, &crate::builtin_string::TO_BASE64_CLASS),
    (ast::FindInSet, &crate::builtin_string::FIND_IN_SET_CLASS),
    (ast::Field, &crate::builtin_string::FIELD_CLASS),
    (ast::Elt, &crate::builtin_string::ELT_CLASS),
    (ast::Format, &crate::builtin_string::FORMAT_CLASS),
    (
        ast::WeightString,
        &crate::builtin_string::WEIGHT_STRING_CLASS,
    ),
    (ast::Substring, &crate::builtin_string::SUBSTRING_CLASS),
    (ast::Substr, &crate::builtin_string::SUBSTR_CLASS),
    (ast::Mid, &crate::builtin_string::MID_CLASS),
    (ast::Length, &crate::builtin_string::LENGTH_CLASS),
    (ast::OctetLength, &crate::builtin_string::OCTET_LENGTH_CLASS),
    (ast::BitLength, &crate::builtin_string::BIT_LENGTH_CLASS),
    (ast::CharLength, &crate::builtin_string::CHAR_LENGTH_CLASS),
    (
        ast::CharacterLength,
        &crate::builtin_string::CHARACTER_LENGTH_CLASS,
    ),
    (ast::Hex, &crate::builtin_string::HEX_CLASS),
    (ast::Unhex, &crate::builtin_string::UNHEX_CLASS),
    (ast::Lower, &crate::builtin_string::LOWER_CLASS),
    (ast::Lcase, &crate::builtin_string::LCASE_CLASS),
    (ast::Upper, &crate::builtin_string::UPPER_CLASS),
    (ast::Ucase, &crate::builtin_string::UCASE_CLASS),
    (ast::Locate, &crate::builtin_string::LOCATE_CLASS),
    (ast::Position, &crate::builtin_string::POSITION_CLASS),
    (ast::Instr, &crate::builtin_string::INSTR_CLASS),
    (ast::ASCII, &crate::builtin_string_basics::ASCII_CLASS),
    (ast::Ord, &crate::builtin_string_basics::ORD_CLASS),
    (ast::Bin, &crate::builtin_string_basics::BIN_CLASS),
    (ast::Oct, &crate::builtin_string_basics::OCT_CLASS),
    (ast::CharFunc, &crate::builtin_string_basics::CHAR_CLASS),
    (ast::Space, &crate::builtin_string_basics::SPACE_CLASS),
    (ast::Repeat, &crate::builtin_string_basics::REPEAT_CLASS),
    (ast::Replace, &crate::builtin_string_basics::REPLACE_CLASS),
    (
        ast::SubstringIndex,
        &crate::builtin_string_basics::SUBSTRING_INDEX_CLASS,
    ),
    (ast::InsertFunc, &crate::builtin_string_ops::INSERT_CLASS),
    (ast::ExportSet, &crate::builtin_string_ops::EXPORT_SET_CLASS),
    (ast::MakeSet, &crate::builtin_string_ops::MAKE_SET_CLASS),
    (ast::Strcmp, &crate::builtin_string_ops::STRCMP_CLASS),
    (ast::Translate, &crate::builtin_string_ops::TRANSLATE_CLASS),
    (ast::Convert, &crate::builtin_string_ops::CONVERT_CLASS),
    (ast::LoadFile, &crate::builtin_string_ops::LOAD_FILE_CLASS),
    (ast::In, &crate::builtin_other::IN_CLASS),
    (ast::RowFunc, &crate::builtin_other::ROW_CLASS),
    (ast::BitCount, &crate::builtin_other::BIT_COUNT_CLASS),
    (ast::GetParam, &crate::builtin_other::GET_PARAM_CLASS),
    (ast::Grouping, &crate::builtin_grouping::GROUPING_CLASS),
    (ast::Case, &crate::builtin_control::CASE_WHEN_CLASS),
    (ast::If, &crate::builtin_control::IF_CLASS),
    (ast::Ifnull, &crate::builtin_control::IF_NULL_CLASS),
    (ast::Charset, &crate::builtin_info::CHARSET_CLASS),
    (ast::Coercibility, &crate::builtin_info::COERCIBILITY_CLASS),
    (ast::Collation, &crate::builtin_info::COLLATION_CLASS),
    (ast::Database, &crate::builtin_info::DATABASE_CLASS),
    (ast::Schema, &crate::builtin_info::SCHEMA_CLASS),
    (ast::FoundRows, &crate::builtin_info::FOUND_ROWS_CLASS),
    (ast::CurrentUser, &crate::builtin_info::CURRENT_USER_CLASS),
    (ast::CurrentRole, &crate::builtin_info::CURRENT_ROLE_CLASS),
    (
        ast::CurrentResourceGroup,
        &crate::builtin_info::CURRENT_RESOURCE_GROUP_CLASS,
    ),
    (ast::User, &crate::builtin_info::USER_CLASS),
    (ast::SessionUser, &crate::builtin_info::SESSION_USER_CLASS),
    (ast::SystemUser, &crate::builtin_info::SYSTEM_USER_CLASS),
    (ast::ConnectionID, &crate::builtin_info::CONNECTION_ID_CLASS),
    (
        ast::LastInsertId,
        &crate::builtin_info::LAST_INSERT_ID_CLASS,
    ),
    (ast::Version, &crate::builtin_info::VERSION_CLASS),
    (ast::TiDBVersion, &crate::builtin_info::TIDB_VERSION_CLASS),
    (
        ast::TiDBIsDDLOwner,
        &crate::builtin_info::TIDB_IS_DDL_OWNER_CLASS,
    ),
    (ast::RowCount, &crate::builtin_info::ROW_COUNT_CLASS),
    (ast::FormatBytes, &crate::builtin_info::FORMAT_BYTES_CLASS),
    (
        ast::FormatNanoTime,
        &crate::builtin_info::FORMAT_NANO_TIME_CLASS,
    ),
    (ast::Benchmark, &crate::builtin_info::BENCHMARK_CLASS),
    (
        ast::TiDBEncodeSQLDigest,
        &crate::builtin_info::TIDB_ENCODE_SQL_DIGEST_CLASS,
    ),
    (
        ast::TiDBDecodeSQLDigests,
        &crate::builtin_info::TIDB_DECODE_SQL_DIGESTS_CLASS,
    ),
    (
        ast::TiDBDecodeKey,
        &crate::builtin_info::TIDB_DECODE_KEY_CLASS,
    ),
    (
        ast::TiDBEncodeRecordKey,
        &crate::builtin_info::TIDB_ENCODE_RECORD_KEY_CLASS,
    ),
    (
        ast::TiDBEncodeIndexKey,
        &crate::builtin_info::TIDB_ENCODE_INDEX_KEY_CLASS,
    ),
    (ast::LastVal, &crate::builtin_info::LAST_VAL_CLASS),
    (
        ast::TiDBDecodePlan,
        &crate::builtin_info::TIDB_DECODE_PLAN_CLASS,
    ),
    (
        ast::TiDBDecodeBinaryPlan,
        &crate::builtin_info::TIDB_DECODE_BINARY_PLAN_CLASS,
    ),
    (
        ast::TiDBMVCCInfo,
        &crate::builtin_info::TIDB_MVCC_INFO_CLASS,
    ),
    (ast::Extract, &crate::builtin_time::EXTRACT_CLASS),
    (ast::AddDate, &crate::builtin_time::ADDDATE_CLASS),
    (ast::DateAdd, &crate::builtin_time::DATE_ADD_CLASS),
    (ast::SubDate, &crate::builtin_time::SUBDATE_CLASS),
    (ast::DateSub, &crate::builtin_time::DATE_SUB_CLASS),
    (
        ast::DateLiteral,
        &crate::builtin_time_literals::DATE_LITERAL_CLASS,
    ),
    (
        ast::TimeLiteral,
        &crate::builtin_time_literals::TIME_LITERAL_CLASS,
    ),
    (
        ast::TimestampLiteral,
        &crate::builtin_time_literals::TIMESTAMP_LITERAL_CLASS,
    ),
    (
        ast::DateFormat,
        &crate::builtin_time_format::DATE_FORMAT_CLASS,
    ),
    (
        ast::GetFormat,
        &crate::builtin_time_format::GET_FORMAT_CLASS,
    ),
    (
        ast::StrToDate,
        &crate::builtin_time_format::STR_TO_DATE_CLASS,
    ),
    (
        ast::TimeFormat,
        &crate::builtin_time_format::TIME_FORMAT_CLASS,
    ),
    (ast::Date, &crate::builtin_time_parts::DATE_CLASS),
    (ast::Hour, &crate::builtin_time_parts::HOUR_CLASS),
    (ast::Minute, &crate::builtin_time_parts::MINUTE_CLASS),
    (ast::Second, &crate::builtin_time_parts::SECOND_CLASS),
    (
        ast::MicroSecond,
        &crate::builtin_time_parts::MICRO_SECOND_CLASS,
    ),
    (ast::Month, &crate::builtin_time_parts::MONTH_CLASS),
    (ast::MonthName, &crate::builtin_time_parts::MONTH_NAME_CLASS),
    (ast::DayName, &crate::builtin_time_parts::DAY_NAME_CLASS),
    (ast::Day, &crate::builtin_time_parts::DAY_CLASS),
    (
        ast::DayOfMonth,
        &crate::builtin_time_parts::DAY_OF_MONTH_CLASS,
    ),
    (
        ast::DayOfWeek,
        &crate::builtin_time_parts::DAY_OF_WEEK_CLASS,
    ),
    (
        ast::DayOfYear,
        &crate::builtin_time_parts::DAY_OF_YEAR_CLASS,
    ),
    (ast::Weekday, &crate::builtin_time_parts::WEEK_DAY_CLASS),
    (
        ast::WeekOfYear,
        &crate::builtin_time_parts::WEEK_OF_YEAR_CLASS,
    ),
    (ast::Year, &crate::builtin_time_parts::YEAR_CLASS),
    (ast::Time, &crate::builtin_time_parts::TIME_CLASS),
    (ast::Quarter, &crate::builtin_time_parts::QUARTER_CLASS),
    (
        ast::UnixTimestamp,
        &crate::builtin_time_tz::UNIX_TIMESTAMP_CLASS,
    ),
    (
        ast::FromUnixTime,
        &crate::builtin_time_tz::FROM_UNIX_TIME_CLASS,
    ),
    (ast::ConvertTz, &crate::builtin_time_tz::CONVERT_TZ_CLASS),
    (
        ast::TimestampAdd,
        &crate::builtin_time_arith::TIMESTAMP_ADD_CLASS,
    ),
    (
        ast::TimestampDiff,
        &crate::builtin_time_arith::TIMESTAMP_DIFF_CLASS,
    ),
    (ast::Timestamp, &crate::builtin_time_arith::TIMESTAMP_CLASS),
    (ast::DateDiff, &crate::builtin_time_arith::DATE_DIFF_CLASS),
    (ast::FromDays, &crate::builtin_time_arith::FROM_DAYS_CLASS),
    (ast::ToDays, &crate::builtin_time_arith::TO_DAYS_CLASS),
    (ast::ToSeconds, &crate::builtin_time_arith::TO_SECONDS_CLASS),
    (ast::LastDay, &crate::builtin_time_arith::LAST_DAY_CLASS),
    (ast::AddTime, &crate::builtin_time_addsub::ADD_TIME_CLASS),
    (ast::SubTime, &crate::builtin_time_addsub::SUB_TIME_CLASS),
    (ast::TimeDiff, &crate::builtin_time_addsub::TIME_DIFF_CLASS),
    (ast::MakeDate, &crate::builtin_time_week::MAKE_DATE_CLASS),
    (ast::MakeTime, &crate::builtin_time_week::MAKE_TIME_CLASS),
    (ast::PeriodAdd, &crate::builtin_time_week::PERIOD_ADD_CLASS),
    (
        ast::PeriodDiff,
        &crate::builtin_time_week::PERIOD_DIFF_CLASS,
    ),
    (ast::SecToTime, &crate::builtin_time_week::SEC_TO_TIME_CLASS),
    (ast::TimeToSec, &crate::builtin_time_week::TIME_TO_SEC_CLASS),
    (ast::Week, &crate::builtin_time_week::WEEK_CLASS),
    (ast::YearWeek, &crate::builtin_time_week::YEAR_WEEK_CLASS),
    (ast::Now, &crate::builtin_time_clock::NOW_CLASS),
    (
        ast::CurrentTimestamp,
        &crate::builtin_time_clock::CURRENT_TIMESTAMP_CLASS,
    ),
    (ast::LocalTime, &crate::builtin_time_clock::LOCALTIME_CLASS),
    (
        ast::LocalTimestamp,
        &crate::builtin_time_clock::LOCALTIMESTAMP_CLASS,
    ),
    (ast::Curdate, &crate::builtin_time_clock::CURDATE_CLASS),
    (
        ast::CurrentDate,
        &crate::builtin_time_clock::CURRENT_DATE_CLASS,
    ),
    (ast::Curtime, &crate::builtin_time_clock::CURTIME_CLASS),
    (
        ast::CurrentTime,
        &crate::builtin_time_clock::CURRENT_TIME_CLASS,
    ),
    (ast::UTCDate, &crate::builtin_time_clock::UTC_DATE_CLASS),
    (ast::UTCTime, &crate::builtin_time_clock::UTC_TIME_CLASS),
    (
        ast::UTCTimestamp,
        &crate::builtin_time_clock::UTC_TIMESTAMP_CLASS,
    ),
    (ast::Sysdate, &crate::builtin_time_clock::SYS_DATE_CLASS),
    (
        ast::TiDBParseTso,
        &crate::builtin_time_clock::TIDB_PARSE_TSO_CLASS,
    ),
    (
        ast::TiDBParseTsoLogical,
        &crate::builtin_time_clock::TIDB_PARSE_TSO_LOGICAL_CLASS,
    ),
    (
        ast::TiDBBoundedStaleness,
        &crate::builtin_time_clock::TIDB_BOUNDED_STALENESS_CLASS,
    ),
    (
        ast::TiDBCurrentTso,
        &crate::builtin_time_clock::TIDB_CURRENT_TSO_CLASS,
    ),
    (ast::JSONExtract, &crate::builtin_json::JSON_EXTRACT_CLASS),
    (ast::JSONArray, &crate::builtin_json::JSON_ARRAY_CLASS),
    (
        ast::JSONMemberOf,
        &crate::builtin_json::JSON_MEMBER_OF_CLASS,
    ),
    (ast::JSONContains, &crate::builtin_json::JSON_CONTAINS_CLASS),
    (ast::JSONOverlaps, &crate::builtin_json::JSON_OVERLAPS_CLASS),
    (ast::JSONType, &crate::builtin_json::JSON_TYPE_CLASS),
    (ast::JSONUnquote, &crate::builtin_json::JSON_UNQUOTE_CLASS),
    (ast::JSONObject, &crate::builtin_json::JSON_OBJECT_CLASS),
    (ast::JSONValid, &crate::builtin_json::JSON_VALID_CLASS),
    (ast::JSONPretty, &crate::builtin_json::JSON_PRETTY_CLASS),
    (ast::JSONQuote, &crate::builtin_json::JSON_QUOTE_CLASS),
    (
        ast::JSONStorageFree,
        &crate::builtin_json::JSON_STORAGE_FREE_CLASS,
    ),
    (
        ast::JSONStorageSize,
        &crate::builtin_json::JSON_STORAGE_SIZE_CLASS,
    ),
    (ast::JSONDepth, &crate::builtin_json::JSON_DEPTH_CLASS),
    (ast::JSONMerge, &crate::builtin_json::JSON_MERGE_CLASS),
    (
        ast::JSONMergePreserve,
        &crate::builtin_json::JSON_MERGE_PRESERVE_CLASS,
    ),
    (
        ast::JSONMergePatch,
        &crate::builtin_json::JSON_MERGE_PATCH_CLASS,
    ),
    (
        ast::JSONContainsPath,
        &crate::builtin_json::JSON_CONTAINS_PATH_CLASS,
    ),
    (ast::JSONSearch, &crate::builtin_json::JSON_SEARCH_CLASS),
    (ast::JSONKeys, &crate::builtin_json::JSON_KEYS_CLASS),
    (ast::JSONLength, &crate::builtin_json::JSON_LENGTH_CLASS),
    (ast::JSONSet, &crate::builtin_json::JSON_SET_CLASS),
    (ast::JSONInsert, &crate::builtin_json::JSON_INSERT_CLASS),
    (ast::JSONReplace, &crate::builtin_json::JSON_REPLACE_CLASS),
    (ast::JSONRemove, &crate::builtin_json::JSON_REMOVE_CLASS),
    (
        ast::JSONArrayAppend,
        &crate::builtin_json::JSON_ARRAY_APPEND_CLASS,
    ),
    (
        ast::JSONSchemaValid,
        &crate::builtin_json::JSON_SCHEMA_VALID_CLASS,
    ),
    (
        ast::AnyValue,
        &crate::builtin_miscellaneous::ANY_VALUE_CLASS,
    ),
    (
        ast::InetAton,
        &crate::builtin_miscellaneous::INET_ATON_CLASS,
    ),
    (
        ast::InetNtoa,
        &crate::builtin_miscellaneous::INET_NTOA_CLASS,
    ),
    (
        ast::Inet6Aton,
        &crate::builtin_miscellaneous::INET6_ATON_CLASS,
    ),
    (
        ast::Inet6Ntoa,
        &crate::builtin_miscellaneous::INET6_NTOA_CLASS,
    ),
    (ast::IsIPv4, &crate::builtin_miscellaneous::IS_IPV4_CLASS),
    (
        ast::IsIPv4Compat,
        &crate::builtin_miscellaneous::IS_IPV4_COMPAT_CLASS,
    ),
    (
        ast::IsIPv4Mapped,
        &crate::builtin_miscellaneous::IS_IPV4_MAPPED_CLASS,
    ),
    (ast::IsIPv6, &crate::builtin_miscellaneous::IS_IPV6_CLASS),
    (ast::Sleep, &crate::builtin_miscellaneous::SLEEP_CLASS),
    (ast::GetLock, &crate::builtin_miscellaneous::LOCK_CLASS),
    (
        ast::ReleaseLock,
        &crate::builtin_miscellaneous::RELEASE_LOCK_CLASS,
    ),
    (
        ast::IsFreeLock,
        &crate::builtin_miscellaneous::IS_FREE_LOCK_CLASS,
    ),
    (
        ast::IsUsedLock,
        &crate::builtin_miscellaneous::IS_USED_LOCK_CLASS,
    ),
    (
        ast::ReleaseAllLocks,
        &crate::builtin_miscellaneous::RELEASE_ALL_LOCKS_CLASS,
    ),
    (ast::UUID, &crate::builtin_miscellaneous::UUID_CLASS),
    (ast::IsUUID, &crate::builtin_miscellaneous::IS_UUID_CLASS),
    (
        ast::UUIDToBin,
        &crate::builtin_miscellaneous::UUID_TO_BIN_CLASS,
    ),
    (
        ast::BinToUUID,
        &crate::builtin_miscellaneous::BIN_TO_UUID_CLASS,
    ),
    (
        ast::UUIDShort,
        &crate::builtin_miscellaneous::UUID_SHORT_CLASS,
    ),
    (
        ast::NameConst,
        &crate::builtin_miscellaneous::NAME_CONST_CLASS,
    ),
    (
        ast::VitessHash,
        &crate::builtin_miscellaneous::VITESS_HASH_CLASS,
    ),
    (
        ast::TiDBShard,
        &crate::builtin_miscellaneous::TIDB_SHARD_CLASS,
    ),
    (
        ast::DefaultFunc,
        &crate::builtin_miscellaneous::DEFAULT_CLASS,
    ),
    (
        ast::MasterPosWait,
        &crate::builtin_miscellaneous::MASTER_POS_WAIT_CLASS,
    ),
    (
        ast::TiDBRowChecksum,
        &crate::builtin_miscellaneous::TIDB_ROW_CHECKSUM_CLASS,
    ),
    (
        ast::AesDecrypt,
        &crate::builtin_encryption::AES_DECRYPT_CLASS,
    ),
    (
        ast::AesEncrypt,
        &crate::builtin_encryption::AES_ENCRYPT_CLASS,
    ),
    (ast::Compress, &crate::builtin_encryption::COMPRESS_CLASS),
    (ast::Decode, &crate::builtin_encryption::DECODE_CLASS),
    (
        ast::DesDecrypt,
        &crate::builtin_encryption::DES_DECRYPT_CLASS,
    ),
    (
        ast::DesEncrypt,
        &crate::builtin_encryption::DES_ENCRYPT_CLASS,
    ),
    (ast::Encode, &crate::builtin_encryption::ENCODE_CLASS),
    (ast::Encrypt, &crate::builtin_encryption::ENCRYPT_CLASS),
    (
        ast::OldPassword,
        &crate::builtin_encryption::OLD_PASSWORD_CLASS,
    ),
    (
        ast::PasswordFunc,
        &crate::builtin_encryption::PASSWORD_CLASS,
    ),
    (
        ast::RandomBytes,
        &crate::builtin_encryption::RANDOM_BYTES_CLASS,
    ),
    (ast::MD5, &crate::builtin_encryption::MD5_CLASS),
    (ast::SHA1, &crate::builtin_encryption::SHA1_CLASS),
    (ast::SHA, &crate::builtin_encryption::SHA_CLASS),
    (ast::SHA2, &crate::builtin_encryption::SHA2_CLASS),
    (ast::SM3, &crate::builtin_encryption::SM3_CLASS),
    (
        ast::Uncompress,
        &crate::builtin_encryption::UNCOMPRESS_CLASS,
    ),
    (
        ast::UncompressedLength,
        &crate::builtin_encryption::UNCOMPRESSED_LENGTH_CLASS,
    ),
    (
        ast::ValidatePasswordStrength,
        &crate::builtin_encryption::VALIDATE_PASSWORD_STRENGTH_CLASS,
    ),
    (
        ast::JSONArrayInsert,
        &crate::builtin_json::JSON_ARRAY_INSERT_CLASS,
    ),
    (ast::LE, &crate::builtin_compare::LE_CLASS),
    (ast::GT, &crate::builtin_compare::GT_CLASS),
    (ast::GE, &crate::builtin_compare::GE_CLASS),
    (ast::EQ, &crate::builtin_compare::EQ_CLASS),
    (ast::NE, &crate::builtin_compare::NE_CLASS),
    (ast::NullEQ, &crate::builtin_compare::NULL_EQ_CLASS),
    (ast::Plus, &crate::builtin_arithmetic::PLUS_CLASS),
    (ast::Minus, &crate::builtin_arithmetic::MINUS_CLASS),
    (ast::Mul, &crate::builtin_arithmetic::MULTIPLY_CLASS),
    (ast::Div, &crate::builtin_arithmetic::DIVIDE_CLASS),
    (ast::IntDiv, &crate::builtin_arithmetic::INT_DIVIDE_CLASS),
    (ast::Mod, &crate::builtin_arithmetic::MOD_CLASS),
    (ast::Ceil, &crate::builtin_math::CEIL_CLASS),
    (ast::Ceiling, &crate::builtin_math::CEILING_CLASS),
    (ast::Floor, &crate::builtin_math::FLOOR_CLASS),
    (ast::Abs, &crate::builtin_math::ABS_CLASS),
    (ast::Round, &crate::builtin_math::ROUND_CLASS),
    (ast::Truncate, &crate::builtin_math::TRUNCATE_CLASS),
    (ast::Ln, &crate::builtin_math::LN_CLASS),
    (ast::Log, &crate::builtin_math::LOG_CLASS),
    (ast::Log2, &crate::builtin_math::LOG2_CLASS),
    (ast::Log10, &crate::builtin_math::LOG10_CLASS),
    (ast::Rand, &crate::builtin_math::RAND_CLASS),
    (ast::Pow, &crate::builtin_math::POW_CLASS),
    (ast::Power, &crate::builtin_math::POWER_CLASS),
    (ast::Sign, &crate::builtin_math::SIGN_CLASS),
    (ast::Sqrt, &crate::builtin_math::SQRT_CLASS),
    (ast::Acos, &crate::builtin_math::ACOS_CLASS),
    (ast::Asin, &crate::builtin_math::ASIN_CLASS),
    (ast::Atan, &crate::builtin_math::ATAN_CLASS),
    (ast::Atan2, &crate::builtin_math::ATAN2_CLASS),
    (ast::Cos, &crate::builtin_math::COS_CLASS),
    (ast::Cot, &crate::builtin_math::COT_CLASS),
    (ast::Degrees, &crate::builtin_math::DEGREES_CLASS),
    (ast::Exp, &crate::builtin_math::EXP_CLASS),
    (ast::Conv, &crate::builtin_math::CONV_CLASS),
    (ast::CRC32, &crate::builtin_math::CRC32_CLASS),
    (ast::PI, &crate::builtin_math::PI_CLASS),
    (ast::Radians, &crate::builtin_math::RADIANS_CLASS),
    (ast::Sin, &crate::builtin_math::SIN_CLASS),
    (ast::Tan, &crate::builtin_math::TAN_CLASS),
    (ast::LogicAnd, &crate::builtin_op::LOGIC_AND_CLASS),
    (ast::LogicOr, &crate::builtin_op::LOGIC_OR_CLASS),
    (ast::LogicXor, &crate::builtin_op::LOGIC_XOR_CLASS),
    (ast::UnaryNot, &crate::builtin_op::UNARY_NOT_CLASS),
    (ast::IsNull, &crate::builtin_op::IS_NULL_CLASS),
    (ast::UnaryMinus, &crate::builtin_op::UNARY_MINUS_CLASS),
    (
        ast::IsTruthWithoutNull,
        &crate::builtin_op::IS_TRUTH_WITHOUT_NULL_CLASS,
    ),
    (
        ast::IsTruthWithNull,
        &crate::builtin_op::IS_TRUTH_WITH_NULL_CLASS,
    ),
    (ast::IsFalsity, &crate::builtin_op::IS_FALSITY_CLASS),
    (ast::VecDims, &crate::builtin_vec::VEC_DIMS_CLASS),
    (
        ast::VecL1Distance,
        &crate::builtin_vec::VEC_L1_DISTANCE_CLASS,
    ),
    (
        ast::VecL2Distance,
        &crate::builtin_vec::VEC_L2_DISTANCE_CLASS,
    ),
    (
        ast::VecNegativeInnerProduct,
        &crate::builtin_vec::VEC_NEGATIVE_INNER_PRODUCT_CLASS,
    ),
    (
        ast::VecCosineDistance,
        &crate::builtin_vec::VEC_COSINE_DISTANCE_CLASS,
    ),
    (ast::VecL2Norm, &crate::builtin_vec::VEC_L2_NORM_CLASS),
    (ast::VecFromText, &crate::builtin_vec::VEC_FROM_TEXT_CLASS),
    (ast::VecAsText, &crate::builtin_vec::VEC_AS_TEXT_CLASS),
    (ast::And, &crate::builtin_op::BIT_AND_CLASS),
    (ast::Or, &crate::builtin_op::BIT_OR_CLASS),
    (ast::Xor, &crate::builtin_op::BIT_XOR_CLASS),
    (ast::LeftShift, &crate::builtin_op::LEFT_SHIFT_CLASS),
    (ast::RightShift, &crate::builtin_op::RIGHT_SHIFT_CLASS),
    (ast::BitNeg, &crate::builtin_op::BIT_NEG_CLASS),
    (ast::SetVar, &crate::builtin_other::SET_VAR_CLASS),
];
