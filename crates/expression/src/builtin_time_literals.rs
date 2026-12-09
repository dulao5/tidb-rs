//! go-file: pkg/expression/builtin_time.go
//! go-file: pkg/expression/builtin_time_vec.go
//!
//! Temporal typed literals (`DATE '...'`, `TIME '...'`, `TIMESTAMP '...'`, block D08.7,
//! slice `TIME1` of `specs/D08.7-time-funcs/spec.md` §13):
//!
//! - `dateLiteralFunctionClass` / `builtinDateLiteralSig`
//! - `timeLiteralFunctionClass` / `builtinTimeLiteralSig`
//! - `timestampLiteralFunctionClass` / `builtinTimestampLiteralSig`
#![allow(non_upper_case_globals)]

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::decode_rune;
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::types::{ETDatetime, ETDuration};
use tidb_types::errors::{DateStr, DateTimeStr, ErrWrongValue, TimeStr};
use tidb_types::time::{Duration, Time, get_fsp, parse_date, parse_duration, parse_time};
use zerocopy::little_endian::U64;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_time::{consume_zero_padded_digits, is_duration, is_re2_space};
use crate::context::{BuildContext, EvalContext, sql_mode};
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigExtra, SigView};
use crate::expression::{EvalState, Expr, ExprRef};
use tidb_expression_macros::eval_fn;

// ---------------------------------------------------------------- RE2 pattern matchers

/// Consume one non-ASCII-digit UTF-8 rune (matching RE2 `[^\d]`).
// glue: RE2 `[^\d]` single-rune matcher for datePattern / timestampPattern
fn consume_non_digit_rune(s: &[u8]) -> Option<&[u8]> {
    if s.is_empty() {
        return None;
    }
    let (r, w) = decode_rune(s);
    if r.is_ascii_digit() {
        return None;
    }
    Some(&s[w..])
}

/// Match `0*\d{1,4}([^\d]0*\d{1,2}){2}` at the start of `s`.
// glue: helper for RE2 datePattern / timestampPattern date prefix
fn consume_delimited_date(s: &[u8]) -> Option<&[u8]> {
    let s = consume_zero_padded_digits(s, 1, 4)?;
    let s = consume_non_digit_rune(s)?;
    let s = consume_zero_padded_digits(s, 1, 2)?;
    let s = consume_non_digit_rune(s)?;
    consume_zero_padded_digits(s, 1, 2)
}

/// Match `(\.\d*)?$` against all of `s`.
// glue: helper for RE2 timestampPattern optional fractional seconds
fn is_optional_frac(s: &[u8]) -> bool {
    if s.is_empty() {
        return true;
    }
    matches!(s.strip_prefix(b"."), Some(rest) if rest.iter().all(u8::is_ascii_digit))
}

/// Exact matcher for Go `datePattern`:
/// `^\s*((0*\d{1,4}([^\d]0*\d{1,2}){2})|(\d{2,4}(\d{2}){2}))\s*$`.
// glue: fixed RE2 matcher for datePattern (pkg/expression/builtin_time.go:73)
pub(crate) fn match_date_pattern(s: &[u8]) -> bool {
    let mut s = s;
    while let Some(&first) = s.first() {
        if is_re2_space(first) {
            s = &s[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = s.last() {
        if is_re2_space(last) {
            s = &s[..s.len() - 1];
        } else {
            break;
        }
    }
    if (6..=8).contains(&s.len()) && s.iter().all(u8::is_ascii_digit) {
        return true;
    }
    matches!(consume_delimited_date(s), Some(rest) if rest.is_empty())
}

/// Match `(0*\d{0,2}([^\d]0*\d{1,2}){2})?(\.\d*)?$` against `rem` (trailing `\s*` already trimmed).
// glue: helper for RE2 timestampPattern time+frac tail
fn match_timestamp_tail(rem: &[u8]) -> bool {
    if is_optional_frac(rem) {
        return true;
    }
    let Some(r) = consume_zero_padded_digits(rem, 0, 2) else {
        return false;
    };
    let Some(r) = consume_non_digit_rune(r) else {
        return false;
    };
    let Some(r) = consume_zero_padded_digits(r, 1, 2) else {
        return false;
    };
    let Some(r) = consume_non_digit_rune(r) else {
        return false;
    };
    let Some(r) = consume_zero_padded_digits(r, 1, 2) else {
        return false;
    };
    is_optional_frac(r)
}

// glue: helper for match_timestamp_pattern (strips trailing RE2 `\s*`).
fn trim_re2_tail(mut t: &[u8]) -> &[u8] {
    while let Some(&last) = t.last() {
        if is_re2_space(last) {
            t = &t[..t.len() - 1];
        } else {
            break;
        }
    }
    t
}

/// Exact matcher for Go `timestampPattern`:
/// `^\s*0*\d{1,4}([^\d]0*\d{1,2}){2}\s+(0*\d{0,2}([^\d]0*\d{1,2}){2})?(\.\d*)?\s*$`.
// glue: fixed RE2 matcher for timestampPattern (pkg/expression/builtin_time.go:70)
pub(crate) fn match_timestamp_pattern(s: &[u8]) -> bool {
    let mut s = s;
    while let Some(&first) = s.first() {
        if is_re2_space(first) {
            s = &s[1..];
        } else {
            break;
        }
    }
    let Some(after_date) = consume_delimited_date(s) else {
        return false;
    };
    let ws_count = after_date.iter().take_while(|&&b| is_re2_space(b)).count();
    if ws_count == 0 {
        return false;
    }
    if match_timestamp_tail(trim_re2_tail(&after_date[ws_count..])) {
        return true;
    }
    // When ws_count >= 2, the last space can match the first `[^\d]` with empty `0*\d{0,2}`.
    if ws_count >= 2 && match_timestamp_tail(trim_re2_tail(&after_date[ws_count - 1..])) {
        return true;
    }
    false
}

// ---------------------------------------------------------------- DATE '...'

/// `dateLiteralFunctionClass`.
#[derive(Debug)]
pub struct DateLiteralFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `DATE '...'` (`ast::DateLiteral`).
pub static DATE_LITERAL_CLASS: DateLiteralFunctionClass = DateLiteralFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::DateLiteral,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for DateLiteralFunctionClass {
    // go: dateLiteralFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let Expr::Constant(con) = args[0].as_ref() else {
            panic!("Unexpected parameter for date literal");
        };
        let dt = con.eval(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())?;
        let s = dt.get_string();
        if !match_date_pattern(s) {
            return Err(ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(DateStr), Arg::Bytes(s.to_vec())]));
        }
        let (tm, err) = parse_date(&ctx.get_eval_ctx().type_ctx(), s);
        err?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, Vec::new(), ETDatetime, &[])?;
        bf.set_decimal_and_flen_for_date();
        let mut bf = bf.with_sig(&builtinDateLiteralSig);
        bf.extra = SigExtra::TimeLiteral(tm);
        Ok(bf)
    }
}

// glue: SigExtra::TimeLiteral accessor for builtinDateLiteralSig / builtinTimestampLiteralSig
#[inline]
fn time_literal_val(b: &BuiltinFunc) -> Time {
    match b.extra {
        SigExtra::TimeLiteral(t) => t,
        _ => unreachable!("expected SigExtra::TimeLiteral"),
    }
}

/// evalTime evals DATE 'stringLit'.
// go: builtinDateLiteralSig.evalTime L1 [M-ERRVAL]
// go: builtinDateLiteralSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::TimeLiteral)
// go: pkg/expression/builtin_time_vec.go builtinDateLiteralSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy)]
pub fn date_literal(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    let literal = time_literal_val(f);
    let mode = sql_mode(ctx);
    if mode.has_no_zero_date_mode() && literal.is_zero() {
        return Err(ErrWrongValue
            .gen_with_stack_by_args(vec![Arg::from(DateStr), Arg::Bytes(literal.string())]));
    }
    if mode.has_no_zero_in_date_mode() && (literal.invalid_zero() && !literal.is_zero()) {
        return Err(ErrWrongValue
            .gen_with_stack_by_args(vec![Arg::from(DateStr), Arg::Bytes(literal.string())]));
    }
    Ok(Some(literal))
}

/// Vectorized version (`ArgsFallback::OwnArgs`): checks `NO_ZERO_DATE` / `NO_ZERO_IN_DATE`
/// before resizing `result`, so even a 0-row chunk returns the error as in Go.
// go: pkg/expression/builtin_time_vec.go builtinDateLiteralSig.vecEvalTime L1
fn date_literal_vec(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let literal = time_literal_val(b);
    let mode = sql_mode(ctx);
    if mode.has_no_zero_date_mode() && literal.is_zero() {
        return Err(ErrWrongValue
            .gen_with_stack_by_args(vec![Arg::from(DateStr), Arg::Bytes(literal.string())]));
    }
    if mode.has_no_zero_in_date_mode() && (literal.invalid_zero() && !literal.is_zero()) {
        return Err(ErrWrongValue
            .gen_with_stack_by_args(vec![Arg::from(DateStr), Arg::Bytes(literal.string())]));
    }

    result.resize_time(n, false);
    let raw = U64::new(literal.raw().0);
    for slot in result.times_mut() {
        *slot = raw;
    }
    Ok(())
}

/// `builtinDateLiteralSig`.
pub static builtinDateLiteralSig: SigDesc = SigDesc {
    name: "builtinDateLiteralSig",
    pb_code: 0,
    vectorized: true,
    drivers: DATE_LITERAL,
    args_fallback: ArgsFallback::OwnArgs(date_literal_vec),
};

// ---------------------------------------------------------------- TIME '...'

/// `timeLiteralFunctionClass`.
#[derive(Debug)]
pub struct TimeLiteralFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `TIME '...'` (`ast::TimeLiteral`).
pub static TIME_LITERAL_CLASS: TimeLiteralFunctionClass = TimeLiteralFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimeLiteral,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for TimeLiteralFunctionClass {
    // go: timeLiteralFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let Expr::Constant(con) = args[0].as_ref() else {
            panic!("Unexpected parameter for time literal");
        };
        let dt = con.eval(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())?;
        let s = dt.get_string();
        if !is_duration(s) {
            return Err(ErrWrongValue
                .gen_with_stack_by_args(vec![Arg::from(TimeStr), Arg::Bytes(s.to_vec())]));
        }
        let (duration, _, err) = parse_duration(&ctx.get_eval_ctx().type_ctx(), s, get_fsp(s));
        err?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, Vec::new(), ETDuration, &[])?;
        bf.set_decimal_and_flen_for_time(duration.fsp as i32);
        let mut bf = bf.with_sig(&builtinTimeLiteralSig);
        bf.extra = SigExtra::DurationLiteral(duration);
        Ok(bf)
    }
}

// glue: SigExtra::DurationLiteral accessor for builtinTimeLiteralSig
#[inline]
fn duration_literal_val(b: &BuiltinFunc) -> Duration {
    match b.extra {
        SigExtra::DurationLiteral(d) => d,
        _ => unreachable!("expected SigExtra::DurationLiteral"),
    }
}

/// evalDuration evals TIME 'stringLit'.
// go: builtinTimeLiteralSig.evalDuration L1 [M-ERRVAL]
// go: builtinTimeLiteralSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::DurationLiteral)
// go: pkg/expression/builtin_time_vec.go builtinTimeLiteralSig.vecEvalDuration L2 (the vector driver of this body, M-EVAL)
// go: pkg/expression/builtin_time_vec.go builtinTimeLiteralSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Duration, lazy)]
pub fn time_literal(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<Duration>, Error> {
    Ok(Some(duration_literal_val(f)))
}

/// `builtinTimeLiteralSig`.
pub static builtinTimeLiteralSig: SigDesc = SigDesc {
    name: "builtinTimeLiteralSig",
    pb_code: 0,
    vectorized: true,
    drivers: TIME_LITERAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIMESTAMP '...'

/// `timestampLiteralFunctionClass`.
#[derive(Debug)]
pub struct TimestampLiteralFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `TIMESTAMP '...'` (`ast::TimestampLiteral`).
pub static TIMESTAMP_LITERAL_CLASS: TimestampLiteralFunctionClass = TimestampLiteralFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TimestampLiteral,
        min_args: 1,
        max_args: 2,
    },
};

impl FunctionClass for TimestampLiteralFunctionClass {
    // go: timestampLiteralFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let Expr::Constant(con) = args[0].as_ref() else {
            panic!("Unexpected parameter for timestamp literal");
        };
        let dt = con.eval(&*ctx.get_eval_ctx(), &EvalState::new(), Row::default())?;
        let s = dt.to_string()?;
        if !match_timestamp_pattern(&s) {
            return Err(
                ErrWrongValue.gen_with_stack_by_args(vec![Arg::from(DateTimeStr), Arg::Bytes(s)])
            );
        }
        let (tm, err) = parse_time(
            &ctx.get_eval_ctx().type_ctx(),
            &s,
            mysql::TypeDatetime,
            get_fsp(&s),
        );
        err?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, Vec::new(), ETDatetime, &[])?;
        bf.set_decimal_and_flen_for_datetime(tm.fsp() as i32);
        let mut bf = bf.with_sig(&builtinTimestampLiteralSig);
        bf.extra = SigExtra::TimeLiteral(tm);
        Ok(bf)
    }
}

/// evalTime evals TIMESTAMP 'stringLit'.
// go: builtinTimestampLiteralSig.evalTime L1 [M-ERRVAL]
// go: builtinTimestampLiteralSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::TimeLiteral)
// go: pkg/expression/builtin_time_vec.go builtinTimestampLiteralSig.vecEvalTime L2 (the vector driver of this body, M-EVAL)
// go: pkg/expression/builtin_time_vec.go builtinTimestampLiteralSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Time, lazy)]
pub fn timestamp_literal(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<Time>, Error> {
    Ok(Some(time_literal_val(f)))
}

/// `builtinTimestampLiteralSig`.
pub static builtinTimestampLiteralSig: SigDesc = SigDesc {
    name: "builtinTimestampLiteralSig",
    pb_code: 0,
    vectorized: true,
    drivers: TIMESTAMP_LITERAL,
    args_fallback: ArgsFallback::None,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::new_string_datum;
    use tidb_types::field_type::new_field_type;

    use crate::constant::Constant;
    use crate::eval::rt;
    use crate::scalar_function::new_function;

    fn str_const(s: &str) -> ExprRef {
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(s.as_bytes().to_vec()),
            new_field_type(mysql::TypeVarString),
        )))
    }

    #[test]
    fn re2_pattern_matchers_cover_edge_cases() {
        // durationPattern
        assert!(is_duration(b""));
        assert!(is_duration(b"   "));
        assert!(is_duration(b"-"));
        assert!(is_duration(b".5"));
        assert!(is_duration(b"-."));
        assert!(is_duration(b"12 .5"));
        assert!(is_duration(b"12  .5"));
        assert!(!is_duration(b"123 .5"));
        assert!(is_duration(b"12:34:56.789"));
        assert!(is_duration(b"3 12:34:56"));
        assert!(is_duration(b"1234567"));
        assert!(!is_duration(b"12345678"));
        assert!(!is_duration(b"12..5"));
        assert!(!is_duration(b"12:34:56:78"));

        // datePattern
        assert!(match_date_pattern(b"2020-01-02"));
        assert!(match_date_pattern(b"  002020/001/002  "));
        assert!(match_date_pattern(b"20200102"));
        assert!(match_date_pattern(b"200102"));
        assert!(!match_date_pattern(b"202001020"));
        assert!(match_date_pattern("2020年01月02".as_bytes()));
        assert!(!match_date_pattern(b"2020-01-02 12:34:56"));

        // timestampPattern
        assert!(match_timestamp_pattern(b"2020-01-02 03:04:05"));
        assert!(match_timestamp_pattern(b"2020-01-02 03:04:05.123456"));
        assert!(match_timestamp_pattern(b"2020-01-02 "));
        assert!(!match_timestamp_pattern(b"2020-01-02"));
        assert!(match_timestamp_pattern(b"2020-01-02 .5"));
        assert!(match_timestamp_pattern(b"2020-01-02  12:34"));
        assert!(match_timestamp_pattern("2020年01月02 03:04:05".as_bytes()));
    }

    #[test]
    fn date_literal_zero_date_mode_checks_on_empty_chunk() {
        let bctx = es::new_expr_context(vec![]);
        let expr = new_function(
            &*bctx,
            ast::DateLiteral,
            new_field_type(mysql::TypeDate),
            vec![str_const("0000-00-00")],
        )
        .expect("date literal builds under default sql_mode");
        let Expr::ScalarFunction(sf) = expr.as_ref() else {
            panic!("expected scalar function");
        };
        assert!(sf.function.args.is_empty());

        let ectx = es::new_eval_context(vec![es::with_sql_mode(mysql::ModeNoZeroDate)]);
        let empty = new_chunk_with_capacity::<tidb_parser::types::FieldType>(&[], 0);
        let mut col = rt::empty_column();
        let mut rpn = crate::eval::RpnState::default();
        let err = crate::expression::eval_expr(
            &*ectx,
            &EvalState::new(),
            &mut rpn,
            true,
            &expr,
            ETDatetime,
            &empty,
            &mut col,
        )
        .unwrap_err();
        assert!(err.to_string().contains("Incorrect date value"), "{err}");

        let row_err = expr
            .eval_time(&*ectx, &EvalState::new(), Row::default())
            .unwrap_err();
        assert!(
            row_err.to_string().contains("Incorrect date value"),
            "{row_err}"
        );
    }

    #[test]
    fn time_and_timestamp_literals_clone_and_eval() {
        let bctx = es::new_expr_context(vec![]);
        let t_expr = new_function(
            &*bctx,
            ast::TimeLiteral,
            new_field_type(mysql::TypeDuration),
            vec![str_const("12:34:56.78")],
        )
        .unwrap();
        let ts_expr = new_function(
            &*bctx,
            ast::TimestampLiteral,
            new_field_type(mysql::TypeDatetime),
            vec![str_const("2020-01-02 03:04:05.123456")],
        )
        .unwrap();
        let ectx = es::new_eval_context(vec![]);
        let st = EvalState::new();
        let d = t_expr
            .eval_duration(&*ectx, &st, Row::default())
            .unwrap()
            .unwrap();
        assert_eq!(d.string(), b"12:34:56.78");
        let t = ts_expr
            .eval_time(&*ectx, &st, Row::default())
            .unwrap()
            .unwrap();
        assert_eq!(t.string(), b"2020-01-02 03:04:05.123456");

        let cloned = Arc::new((*ts_expr).clone());
        assert_eq!(
            cloned
                .eval_time(&*ectx, &st, Row::default())
                .unwrap()
                .unwrap(),
            t
        );
    }
}
