//! go-file: pkg/executor/reload_expr_pushdown_blacklist.go
//!
//! `mysql.expr_pushdown_blacklist`: the functions and types that must not be pushed down.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::kv::{TiDB, TiFlash, TiKV};
use tidb_chunk::chunk::Chunk;
use tidb_expr_pushdown::infer_pushdown::{
    DefaultExprPushDownBlacklist, ExprPushDownBlackListReloadTimeStamp,
};
use tidb_parser::ast::funcs as ast;
use tidb_sessionctx::expropt::{RestrictedSqlOptions, SQLExecutorRef};
use tidb_types::datum::Datum;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// ReloadExprPushdownBlacklistExec indicates ReloadExprPushdownBlacklist executor.
pub struct ReloadExprPushdownBlacklistExec {
    base: BaseExecutorV2,
    exec: Option<SQLExecutorRef>,
}

impl ReloadExprPushdownBlacklistExec {
    // glue: Go composite literal &ReloadExprPushdownBlacklistExec{base}
    pub fn new(base: BaseExecutorV2, exec: Option<SQLExecutorRef>) -> Self {
        Self { base, exec }
    }
}

#[async_trait]
impl Executor for ReloadExprPushdownBlacklistExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ReloadExprPushdownBlacklistExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // glue: M-IFACE (non-DML no-delay executor classification in ExecStmt::handle_no_delay)
    fn is_reload_blacklist(&self) -> bool {
        true
    }

    /// Next implements the Executor Next interface.
    // go: ReloadExprPushdownBlacklistExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, _req: &mut Chunk) -> Result<(), Error> {
        load_expr_pushdown_blacklist(require_executor(self.exec.as_ref())?).await
    }
}

// glue: Go's sctx.GetRestrictedSQLExecutor() is never nil
pub(crate) fn require_executor(exec: Option<&SQLExecutorRef>) -> Result<&SQLExecutorRef, Error> {
    exec.ok_or_else(|| tidb_base::errors::new("restricted SQL executor is not available"))
}

/// The options of Go's `ExecRestrictedSQL(ctx, nil, ..)` with the internal source `source`.
// glue: kv.WithInternalSourceType + ExecRestrictedSQL without options
pub(crate) fn internal_options(source: &'static str) -> RestrictedSqlOptions {
    RestrictedSqlOptions {
        internal_request_source: Some(source),
        ignore_warning: true,
        inspection_table_cache: None,
    }
}

// glue: chunk.Row.GetString (NULL reads as the empty string)
pub(crate) fn string_at(row: &[Datum], idx: usize) -> String {
    match row.get(idx) {
        Some(d) if !d.is_null() => String::from_utf8_lossy(d.get_string()).into_owned(),
        _ => String::new(),
    }
}

/// LoadExprPushdownBlacklist loads the latest data from table mysql.expr_pushdown_blacklist.
// go: LoadExprPushdownBlacklist L1
pub async fn load_expr_pushdown_blacklist(exec: &SQLExecutorRef) -> Result<(), Error> {
    let res = exec
        .exec_restricted_sql_async(
            "select HIGH_PRIORITY name, store_type from mysql.expr_pushdown_blacklist",
            &[],
            internal_options(tidb_kv::option::InternalTxnSysVar),
        )
        .await?;
    let new_blocklist = blocklist_from_rows(
        res.rows
            .iter()
            .map(|row| (string_at(row, 0), string_at(row, 1))),
    );
    if is_same_expr_push_down_black_list(&new_blocklist, &DefaultExprPushDownBlacklist.load()) {
        return Ok(());
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i64);
    ExprPushDownBlackListReloadTimeStamp.store(now, Ordering::SeqCst);
    DefaultExprPushDownBlacklist.store(Arc::new(new_blocklist));
    Ok(())
}

/// The loop over the rows (`name`, `store_type`) of [`load_expr_pushdown_blacklist`].
// glue: the row loop of LoadExprPushdownBlacklist, apart for the tests
fn blocklist_from_rows(rows: impl Iterator<Item = (String, String)>) -> HashMap<String, u32> {
    let mut new_blocklist: HashMap<String, u32> = HashMap::new();
    for (name, store_type) in rows {
        let mut name = name.to_lowercase();
        if let Some(alias) = func_name_alias(&name) {
            name = alias.to_owned();
        }
        let value = new_blocklist.entry(name).or_insert(0);
        for type_string in store_type.to_lowercase().split(',') {
            for tp in [TiDB, TiFlash, TiKV] {
                if type_string == tp.name() {
                    *value |= 1 << tp.0;
                }
            }
        }
    }
    new_blocklist
}

/// isSameExprPushDownBlackList checks whether two exprPushDownBlacklist are the same.
// go: isSameExprPushDownBlackList L1
fn is_same_expr_push_down_black_list(l1: &HashMap<String, u32>, l2: &HashMap<String, u32>) -> bool {
    l1 == l2
}

/// `funcName2Alias` indicates map of the origin function name to the name used in TiDB.
// glue: the Go map variable funcName2Alias (`&&` and `||` are the bit operators there)
#[rustfmt::skip]
fn func_name_alias(name: &str) -> Option<&'static str> {
    Some(match name {
        "and" => ast::LogicAnd,
        "cast" => ast::Cast,
        "<<" => ast::LeftShift,
        ">>" => ast::RightShift,
        "or" => ast::LogicOr,
        ">=" => ast::GE,
        "<=" => ast::LE,
        "=" => ast::EQ,
        "!=" => ast::NE,
        "<>" => ast::NE,
        "<" => ast::LT,
        ">" => ast::GT,
        "+" => ast::Plus,
        "-" => ast::Minus,
        "&&" => ast::And,
        "||" => ast::Or,
        "%" => ast::Mod,
        "xor_bit" => ast::Xor,
        "/" => ast::Div,
        "*" => ast::Mul,
        "!" => ast::UnaryNot,
        "~" => ast::BitNeg,
        "div" => ast::IntDiv,
        "xor_logic" => ast::LogicXor,
        "<=>" => ast::NullEQ,
        "+_unary" => ast::UnaryPlus,
        "-_unary" => ast::UnaryMinus,
        "in" => ast::In,
        "like" => ast::Like,
        "case" => ast::Case,
        "regexp" => ast::Regexp,
        "is null" => ast::IsNull,
        "is true" => ast::IsTruthWithoutNull,
        "is false" => ast::IsFalsity,
        "values" => ast::Values,
        "bit_count" => ast::BitCount,
        "coalesce" => ast::Coalesce,
        "greatest" => ast::Greatest,
        "least" => ast::Least,
        "interval" => ast::Interval,
        "abs" => ast::Abs,
        "acos" => ast::Acos,
        "asin" => ast::Asin,
        "atan" => ast::Atan,
        "atan2" => ast::Atan2,
        "ceil" => ast::Ceil,
        "ceiling" => ast::Ceiling,
        "conv" => ast::Conv,
        "cos" => ast::Cos,
        "cot" => ast::Cot,
        "crc32" => ast::CRC32,
        "degrees" => ast::Degrees,
        "exp" => ast::Exp,
        "floor" => ast::Floor,
        "ln" => ast::Ln,
        "log" => ast::Log,
        "log2" => ast::Log2,
        "log10" => ast::Log10,
        "pi" => ast::PI,
        "pow" => ast::Pow,
        "power" => ast::Power,
        "radians" => ast::Radians,
        "rand" => ast::Rand,
        "round" => ast::Round,
        "sign" => ast::Sign,
        "sin" => ast::Sin,
        "sqrt" => ast::Sqrt,
        "tan" => ast::Tan,
        "truncate" => ast::Truncate,
        "adddate" => ast::AddDate,
        "addtime" => ast::AddTime,
        "convert_tz" => ast::ConvertTz,
        "curdate" => ast::Curdate,
        "current_date" => ast::CurrentDate,
        "current_time" => ast::CurrentTime,
        "current_timestamp" => ast::CurrentTimestamp,
        "curtime" => ast::Curtime,
        "date" => ast::Date,
        "date_add" => ast::DateAdd,
        "date_format" => ast::DateFormat,
        "date_sub" => ast::DateSub,
        "datediff" => ast::DateDiff,
        "day" => ast::Day,
        "dayname" => ast::DayName,
        "dayofmonth" => ast::DayOfMonth,
        "dayofweek" => ast::DayOfWeek,
        "dayofyear" => ast::DayOfYear,
        "extract" => ast::Extract,
        "from_days" => ast::FromDays,
        "from_unixtime" => ast::FromUnixTime,
        "get_format" => ast::GetFormat,
        "hour" => ast::Hour,
        "localtime" => ast::LocalTime,
        "localtimestamp" => ast::LocalTimestamp,
        "makedate" => ast::MakeDate,
        "maketime" => ast::MakeTime,
        "microsecond" => ast::MicroSecond,
        "minute" => ast::Minute,
        "month" => ast::Month,
        "monthname" => ast::MonthName,
        "now" => ast::Now,
        "period_add" => ast::PeriodAdd,
        "period_diff" => ast::PeriodDiff,
        "quarter" => ast::Quarter,
        "sec_to_time" => ast::SecToTime,
        "second" => ast::Second,
        "str_to_date" => ast::StrToDate,
        "subdate" => ast::SubDate,
        "subtime" => ast::SubTime,
        "sysdate" => ast::Sysdate,
        "time" => ast::Time,
        "time_format" => ast::TimeFormat,
        "time_to_sec" => ast::TimeToSec,
        "timediff" => ast::TimeDiff,
        "timestamp" => ast::Timestamp,
        "timestampadd" => ast::TimestampAdd,
        "timestampdiff" => ast::TimestampDiff,
        "to_days" => ast::ToDays,
        "to_seconds" => ast::ToSeconds,
        "unix_timestamp" => ast::UnixTimestamp,
        "utc_date" => ast::UTCDate,
        "utc_time" => ast::UTCTime,
        "utc_timestamp" => ast::UTCTimestamp,
        "week" => ast::Week,
        "weekday" => ast::Weekday,
        "weekofyear" => ast::WeekOfYear,
        "year" => ast::Year,
        "yearweek" => ast::YearWeek,
        "last_day" => ast::LastDay,
        "ascii" => ast::ASCII,
        "bin" => ast::Bin,
        "concat" => ast::Concat,
        "concat_ws" => ast::ConcatWS,
        "convert" => ast::Convert,
        "elt" => ast::Elt,
        "export_set" => ast::ExportSet,
        "field" => ast::Field,
        "format" => ast::Format,
        "from_base64" => ast::FromBase64,
        "insert_func" => ast::InsertFunc,
        "instr" => ast::Instr,
        "lcase" => ast::Lcase,
        "left" => ast::Left,
        "length" => ast::Length,
        "load_file" => ast::LoadFile,
        "locate" => ast::Locate,
        "lower" => ast::Lower,
        "lpad" => ast::Lpad,
        "ltrim" => ast::LTrim,
        "make_set" => ast::MakeSet,
        "mid" => ast::Mid,
        "oct" => ast::Oct,
        "octet_length" => ast::OctetLength,
        "ord" => ast::Ord,
        "position" => ast::Position,
        "quote" => ast::Quote,
        "repeat" => ast::Repeat,
        "replace" => ast::Replace,
        "reverse" => ast::Reverse,
        "right" => ast::Right,
        "rtrim" => ast::RTrim,
        "space" => ast::Space,
        "strcmp" => ast::Strcmp,
        "substring" => ast::Substring,
        "substr" => ast::Substr,
        "substring_index" => ast::SubstringIndex,
        "to_base64" => ast::ToBase64,
        "trim" => ast::Trim,
        "upper" => ast::Upper,
        "ucase" => ast::Ucase,
        "hex" => ast::Hex,
        "unhex" => ast::Unhex,
        "rpad" => ast::Rpad,
        "bit_length" => ast::BitLength,
        "char_func" => ast::CharFunc,
        "char_length" => ast::CharLength,
        "character_length" => ast::CharacterLength,
        "find_in_set" => ast::FindInSet,
        "benchmark" => ast::Benchmark,
        "charset" => ast::Charset,
        "coercibility" => ast::Coercibility,
        "collation" => ast::Collation,
        "connection_id" => ast::ConnectionID,
        "current_user" => ast::CurrentUser,
        "current_resource_group" => ast::CurrentResourceGroup,
        "current_role" => ast::CurrentRole,
        "database" => ast::Database,
        "found_rows" => ast::FoundRows,
        "last_insert_id" => ast::LastInsertId,
        "row_count" => ast::RowCount,
        "schema" => ast::Schema,
        "session_user" => ast::SessionUser,
        "system_user" => ast::SystemUser,
        "user" => ast::User,
        "if" => ast::If,
        "ifnull" => ast::Ifnull,
        "nullif" => ast::Nullif,
        "any_value" => ast::AnyValue,
        "default_func" => ast::DefaultFunc,
        "inet_aton" => ast::InetAton,
        "inet_ntoa" => ast::InetNtoa,
        "inet6_aton" => ast::Inet6Aton,
        "inet6_ntoa" => ast::Inet6Ntoa,
        "is_free_lock" => ast::IsFreeLock,
        "is_ipv4" => ast::IsIPv4,
        "is_ipv4_compat" => ast::IsIPv4Compat,
        "is_ipv4_mapped" => ast::IsIPv4Mapped,
        "is_ipv6" => ast::IsIPv6,
        "is_used_lock" => ast::IsUsedLock,
        "master_pos_wait" => ast::MasterPosWait,
        "name_const" => ast::NameConst,
        "release_all_locks" => ast::ReleaseAllLocks,
        "sleep" => ast::Sleep,
        "uuid" => ast::UUID,
        "uuid_short" => ast::UUIDShort,
        "get_lock" => ast::GetLock,
        "release_lock" => ast::ReleaseLock,
        "aes_decrypt" => ast::AesDecrypt,
        "aes_encrypt" => ast::AesEncrypt,
        "compress" => ast::Compress,
        "decode" => ast::Decode,
        "des_decrypt" => ast::DesDecrypt,
        "des_encrypt" => ast::DesEncrypt,
        "encode" => ast::Encode,
        "encrypt" => ast::Encrypt,
        "md5" => ast::MD5,
        "old_password" => ast::OldPassword,
        "password_func" => ast::PasswordFunc,
        "random_bytes" => ast::RandomBytes,
        "sha1" => ast::SHA1,
        "sha" => ast::SHA,
        "sha2" => ast::SHA2,
        "sm3" => ast::SM3,
        "uncompress" => ast::Uncompress,
        "uncompressed_length" => ast::UncompressedLength,
        "validate_password_strength" => ast::ValidatePasswordStrength,
        "json_type" => ast::JSONType,
        "json_extract" => ast::JSONExtract,
        "json_unquote" => ast::JSONUnquote,
        "json_array" => ast::JSONArray,
        "json_object" => ast::JSONObject,
        "json_merge" => ast::JSONMerge,
        "json_set" => ast::JSONSet,
        "json_insert" => ast::JSONInsert,
        "json_replace" => ast::JSONReplace,
        "json_remove" => ast::JSONRemove,
        "json_contains" => ast::JSONContains,
        "json_contains_path" => ast::JSONContainsPath,
        "json_valid" => ast::JSONValid,
        "json_array_append" => ast::JSONArrayAppend,
        "json_array_insert" => ast::JSONArrayInsert,
        "json_merge_patch" => ast::JSONMergePatch,
        "json_merge_preserve" => ast::JSONMergePreserve,
        "json_pretty" => ast::JSONPretty,
        "json_quote" => ast::JSONQuote,
        "json_schema_valid" => ast::JSONSchemaValid,
        "json_search" => ast::JSONSearch,
        "json_storage_size" => ast::JSONStorageSize,
        "json_depth" => ast::JSONDepth,
        "json_keys" => ast::JSONKeys,
        "json_length" => ast::JSONLength,
        "vec_dims" => ast::VecDims,
        "vec_l1_distance" => ast::VecL1Distance,
        "vec_l2_distance" => ast::VecL2Distance,
        "vec_negative_inner_product" => ast::VecNegativeInnerProduct,
        "vec_cosine_distance" => ast::VecCosineDistance,
        "vec_l2_norm" => ast::VecL2Norm,
        "vec_from_text" => ast::VecFromText,
        "vec_as_text" => ast::VecAsText,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(rows: &[(&str, &str)]) -> HashMap<String, u32> {
        blocklist_from_rows(rows.iter().map(|(n, s)| ((*n).to_owned(), (*s).to_owned())))
    }

    #[test]
    fn rows_become_store_masks_under_the_names_tidb_uses() {
        let kv = 1 << TiKV.0;
        let flash = 1 << TiFlash.0;
        let db = 1 << TiDB.0;
        let got = rows(&[
            ("<", "tikv,tiflash,tidb"),
            ("MOD", "TiKV"),
            ("%", "tiflash"),
            ("enum", "tikv, tidb"),
            ("&&", "unknown"),
        ]);
        let want: HashMap<String, u32> = [
            ("lt", kv | flash | db),
            // `mod` and `%` are one function: the masks are joined.
            ("mod", kv | flash),
            // No spaces are trimmed, as in Go.
            ("enum", kv),
            ("bitand", 0),
        ]
        .into_iter()
        .map(|(n, v)| (n.to_owned(), v))
        .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn lists_are_the_same_only_with_equal_names_and_masks() {
        let a = rows(&[("mod", "tikv")]);
        assert!(is_same_expr_push_down_black_list(&a, &a.clone()));
        assert!(!is_same_expr_push_down_black_list(
            &a,
            &rows(&[("mod", "tidb")])
        ));
        assert!(!is_same_expr_push_down_black_list(&a, &rows(&[])));
    }
}
