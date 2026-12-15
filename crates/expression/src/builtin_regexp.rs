//! go-file: pkg/expression/builtin_func_param.go
//! go-file: pkg/expression/builtin_regexp_util.go
//! go-file: pkg/expression/builtin_regexp.go
//!
//! `REGEXP` / `REGEXP_LIKE`, `REGEXP_SUBSTR`, `REGEXP_INSTR`, `REGEXP_REPLACE` (D08.6
//! `STR6a` & `STR6b`, `specs/D08.6-string-funcs/spec.md` §6.6 Option B), plus the inherited
//! D08.2 helpers `builtin_func_param.go` (`P1-1`) and `builtin_regexp_util.go`.
//!
//! Backed by `tidb_base::gostd::regexp::Regexp` (L1 Go 1.25.12 `regexp/syntax` parser +
//! explicit HIR lowering to `regex_automata::meta::Regex`) so pattern syntax, ASCII
//! `\w\d\s\b`/POSIX classes, Unicode fold tables, leftmost-first match positions, and
//! `ErrRegexp` (`1139`) messages match Go TiDB v8.5.8 byte-for-byte.
//!
//! - Ruling `R80` (#1136): both `evalInt` and `vecEvalInt` of `builtinRegexpInStrFuncSig` use
//!   `check_out_range_pos(expr.len(), pos)` on out-of-range `pos`, unifying with `REGEXP_SUBSTR`,
//!   MySQL 8.0, and TiKV (`impl_regexp.rs:224-233`) while keeping Go's exact `1139` error text.
//! - Ruling `R82` (#1141): `ReplaceInstruction::get_capture_group_str` returns `ErrRegexp(1139)`
//!   (`Substitution number is out of range`) when an optional/alternation capture group did not
//!   participate in the match (`start < 0 || end < 0`), preventing Go v8.5.8's `str[-1:-1]`
//!   slice-bounds panic and matching TiKV `impl_regexp.rs:402-409` (intentional divergence from
//!   MySQL 8.0's `""` to keep TiDB root evaluation and TiKV pushdown identical).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::gostd::decode_rune;
use tidb_base::gostd::regexp::Regexp as GoRegexp;
use tidb_base::{Error, go_args, mysql};
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::gocharset::{CharsetBin, CollationBin};
use tidb_parser::types::{ETInt, ETString};
use tidb_types::collate;
use tidb_types::stringutil;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, BuiltinFuncCache, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::builtin_string::own_args_string_vec_unreachable;
use crate::context::{BuildContext, EvalContext};
use crate::errors::ErrRegexp;
use crate::eval::{ArgColumnFn, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigExtra, rt};
use crate::expression::{ConstOnlyInContext, EvalState, ExprRef};

const PATTERN_IDX: usize = 1;
const REPLACEMENT_IDX: usize = 2;
const REGEXP_LIKE_MATCH_TYPE_IDX: usize = 2;
const REGEXP_SUBSTR_MATCH_TYPE_IDX: usize = 4;
const REGEXP_INSTR_MATCH_TYPE_IDX: usize = 5;
const REGEXP_REPLACE_MATCH_TYPE_IDX: usize = 5;

const INVALID_MATCH_TYPE: &str = "Invalid match type";
const INVALID_INDEX: &str = "Index out of bounds in regular expression search";
const INVALID_RETURN_OPTION: &str =
    "Incorrect arguments to regexp_instr: return_option must be 1 or 0";
const INVALID_SUBSTITUTION: &str = "Substitution number is out of range";
const BINARY_COLLATE_ERR: &str = "Not support binary collation so far";
const EMPTY_PATTERN_ERR: &str = "Empty pattern is invalid";

/// Placeholder `SigDrivers::Int.vec` slot for `ArgsFallback::OwnArgs` int signatures.
// glue: SigDrivers::Int requires a VecFn; OwnArgs signatures dispatch via ArgsFallback::OwnArgs
pub(crate) fn own_args_int_vec_unreachable(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    unreachable!("OwnArgs signature {} dispatched via vec slot", b.sig.name)
}

/// Counts runes in `bytes` matching Go `utf8.RuneCountInString` (each invalid UTF-8 byte = 1 rune).
// glue: Go utf8.RuneCountInString over arbitrary byte slices
fn go_rune_count(bytes: &[u8]) -> usize {
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.chars().count();
    }
    let mut count = 0;
    let mut rem = bytes;
    while !rem.is_empty() {
        let (_, width) = decode_rune(rem);
        rem = &rem[width.max(1)..];
        count += 1;
    }
    count
}

// ---------------------------------------------------------------- funcParam (P1-1, builtin_func_param.go)

/// Vectorized argument holder (`pkg/expression/builtin_func_param.go:funcParam`).
///
/// When an argument is omitted or has `ConstLevel() >= ConstOnlyInContext`, `col` is `None`
/// and `default_str_val` / `default_int_val` holds its constant value.
#[derive(Default)]
pub(crate) struct FuncParam {
    default_str_val: Vec<u8>,
    default_int_val: i64,
    col: Option<Column>,
}

impl FuncParam {
    // go: pkg/expression/builtin_func_param.go funcParam.setStrVal L1
    pub(crate) fn set_str_val(&mut self, val: Vec<u8>) {
        self.default_str_val = val;
    }

    // go: pkg/expression/builtin_func_param.go funcParam.setIntVal L1
    pub(crate) fn set_int_val(&mut self, val: i64) {
        self.default_int_val = val;
    }

    // go: pkg/expression/builtin_func_param.go funcParam.setCol L1
    pub(crate) fn set_col(&mut self, new_col: Column) {
        self.col = Some(new_col);
    }

    // go: pkg/expression/builtin_func_param.go funcParam.getCol L1
    pub(crate) fn get_col(&self) -> Option<&Column> {
        self.col.as_ref()
    }

    // go: pkg/expression/builtin_func_param.go funcParam.getStringVal L1
    pub(crate) fn get_string_val(&self, id: usize) -> &[u8] {
        match &self.col {
            None => &self.default_str_val,
            Some(col) => col.get_bytes(id),
        }
    }

    // go: pkg/expression/builtin_func_param.go funcParam.getIntVal L1
    pub(crate) fn get_int_val(&self, id: usize) -> i64 {
        match &self.col {
            None => self.default_int_val,
            Some(col) => col.get_int64(id),
        }
    }
}

/// Evaluates string argument `idx` as a constant (`ConstOnlyInContext+`) or a column.
/// Returns `(param, is_const_null)` matching Go `buildStringParam`.
// go: pkg/expression/builtin_func_param.go buildStringParam L2 (allocates via rt::empty_column and eval_arg instead of Go's bufAllocator pool)
pub(crate) fn build_string_param(
    ctx: &dyn EvalContext,
    st: &EvalState,
    bf: &BuiltinFunc,
    eval_arg: &mut ArgColumnFn<'_>,
    idx: usize,
    not_provided: bool,
) -> Result<(FuncParam, bool), Error> {
    let mut pa = FuncParam::default();
    if not_provided {
        return Ok((pa, false));
    }
    if bf.args[idx].const_level() >= ConstOnlyInContext {
        match bf.args[idx].eval_string(ctx, st, Row::default())? {
            None => return Ok((pa, true)),
            Some(v) => {
                pa.set_str_val(v);
                return Ok((pa, false));
            }
        }
    }
    let mut col = rt::empty_column();
    eval_arg(idx, &mut col)?;
    pa.set_col(col);
    Ok((pa, false))
}

/// Evaluates integer argument `idx` as a constant (`ConstOnlyInContext+`) or a column.
/// Returns `(param, is_const_null)` matching Go `buildIntParam`.
// go: pkg/expression/builtin_func_param.go buildIntParam L2 (allocates via rt::empty_column and eval_arg instead of Go's bufAllocator pool)
pub(crate) fn build_int_param(
    ctx: &dyn EvalContext,
    st: &EvalState,
    bf: &BuiltinFunc,
    eval_arg: &mut ArgColumnFn<'_>,
    idx: usize,
    not_provided: bool,
    default_int_val: i64,
) -> Result<(FuncParam, bool), Error> {
    let mut pa = FuncParam::default();
    if not_provided {
        pa.set_int_val(default_int_val);
        return Ok((pa, false));
    }
    if bf.args[idx].const_level() >= ConstOnlyInContext {
        match bf.args[idx].eval_int(ctx, st, Row::default())? {
            None => return Ok((pa, true)),
            Some(v) => {
                pa.set_int_val(v);
                return Ok((pa, false));
            }
        }
    }
    let mut col = rt::empty_column();
    eval_arg(idx, &mut col)?;
    pa.set_col(col);
    Ok((pa, false))
}

// ---------------------------------------------------------------- builtin_regexp_util.go

/// Cached compiled regexp (or compile error) for constant pattern & match_type.
#[derive(Clone, Debug, Default)]
pub struct RegexpMemorizedSig {
    /// Compiled Go-compatible regexp (`memorizedRegexp`).
    pub memorized_regexp: Option<Arc<GoRegexp>>,
    /// Cached compile error (`memorizedErr`).
    pub memorized_err: Option<Error>,
}

impl RegexpMemorizedSig {
    // go: pkg/expression/builtin_regexp_util.go regexpMemorizedSig.isMemorizedRegexpInitialized L1
    pub fn is_memorized_regexp_initialized(&self) -> bool {
        !(self.memorized_regexp.is_none() && self.memorized_err.is_none())
    }

    // go: pkg/expression/builtin_regexp_util.go regexpMemorizedSig.memorize L1
    pub fn memorize(
        &mut self,
        compile: impl FnOnce(&[u8]) -> Result<Arc<GoRegexp>, Error>,
        pat: &[u8],
    ) {
        match compile(pat) {
            Ok(re) => {
                self.memorized_regexp = Some(re);
                self.memorized_err = None;
            }
            Err(err) => {
                self.memorized_regexp = None;
                self.memorized_err = Some(err);
            }
        }
    }
}

// go: pkg/expression/builtin_regexp_util.go releaseBuffers L2 (Rust RAII drops FuncParam columns when params goes out of scope)
pub(crate) fn release_buffers(_params: Vec<FuncParam>) {}

// go: pkg/expression/builtin_regexp_util.go getBuffers L1
pub(crate) fn get_buffers(params: &[FuncParam]) -> Vec<&Column> {
    let mut buffers = Vec::with_capacity(6);
    for pa in params {
        if let Some(col) = pa.get_col() {
            buffers.push(col);
        }
    }
    buffers
}

// go: pkg/expression/builtin_regexp_util.go isResultNull L1
pub(crate) fn is_result_null(columns: &[&Column], i: usize) -> bool {
    columns.iter().any(|col| col.is_null(i))
}

// go: pkg/expression/builtin_regexp_util.go fillNullStringIntoResult L1
pub(crate) fn fill_null_string_into_result(result: &mut Column, num: usize) {
    result.reserve_string(num);
    for _ in 0..num {
        result.append_null();
    }
}

/// Checks whether an out-of-range `pos` is an error (`true` when `str_len != 0 || pos != 1`).
// go: pkg/expression/builtin_regexp_util.go checkOutRangePos L1
pub(crate) fn check_out_range_pos(str_len: usize, pos: i64) -> bool {
    str_len != 0 || pos != 1
}

// ---------------------------------------------------------------- regexpBaseFuncSig helpers

// go: pkg/expression/builtin_regexp.go regexpBaseFuncSig.isBinaryCollation L1
fn is_binary_collation(b: &BuiltinFunc) -> bool {
    b.collation_info.collation == CollationBin && b.collation_info.charset == CharsetBin
}

// go: pkg/expression/builtin_regexp.go regexpBaseFuncSig.canMemorizeRegexp L1
fn can_memorize_regexp(b: &BuiltinFunc, match_type_idx: usize) -> bool {
    b.args[PATTERN_IDX].const_level() >= ConstOnlyInContext
        && (b.args.len() <= match_type_idx
            || b.args[match_type_idx].const_level() >= ConstOnlyInContext)
}

/// Validates and merges `match_type` flags with `collation` (rightmost `'c'`/`'i'` wins).
// go: pkg/expression/builtin_regexp.go getRegexpMatchType L1
fn get_regexp_match_type(user_input: &[u8], collation: &str) -> Result<String, Error> {
    let mut has_i = collate::is_ci_collation(collation);
    let mut has_m = false;
    let mut has_s = false;

    for &b in user_input {
        match b {
            b'i' => has_i = true,
            b'c' => has_i = false,
            b'm' => has_m = true,
            b's' => has_s = true,
            _ => return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_MATCH_TYPE])),
        }
    }

    let mut flag = String::with_capacity(3);
    if has_i {
        flag.push('i');
    }
    if has_m {
        flag.push('m');
    }
    if has_s {
        flag.push('s');
    }
    Ok(flag)
}

/// Compiles `pattern` with `match_type` and `b.collation` via `tidb_base::gostd::regexp::Regexp`.
// go: pkg/expression/builtin_regexp.go regexpBaseFuncSig.buildRegexp L1
fn build_regexp(
    b: &BuiltinFunc,
    pattern: &[u8],
    match_type: &[u8],
) -> Result<Arc<GoRegexp>, Error> {
    if pattern.is_empty() {
        return Err(ErrRegexp.gen_with_stack_by_args(go_args![EMPTY_PATTERN_ERR]));
    }
    let flags = get_regexp_match_type(match_type, &b.collation_info.collation)?;
    let compiled = if flags.is_empty() {
        GoRegexp::compile(pattern)
    } else {
        let mut full = Vec::with_capacity(flags.len() + 3 + pattern.len());
        full.extend_from_slice(b"(?");
        full.extend_from_slice(flags.as_bytes());
        full.push(b')');
        full.extend_from_slice(pattern);
        GoRegexp::compile(&full)
    };
    match compiled {
        Ok(reg) => Ok(Arc::new(reg)),
        Err(err) => Err(
            ErrRegexp.gen_with_stack_by_args(vec![tidb_base::gofmt::Arg::Stringer(
                err.to_bytes(),
                "*syntax.Error",
            )]),
        ),
    }
}

/// Returns a compiled regexp, caching in `SigExtra::RegexpCache` when `can_memorize_regexp`.
// go: pkg/expression/builtin_regexp.go regexpBaseFuncSig.getRegexp L1
// go: pkg/expression/builtin_regexp.go regexpBaseFuncSig.clone L2 (BuiltinFunc::clone_from_base resets BuiltinFuncCache via Clone)
fn get_regexp(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    pattern: &[u8],
    match_type: &[u8],
    match_type_idx: usize,
) -> Result<Arc<GoRegexp>, Error> {
    if !can_memorize_regexp(b, match_type_idx) {
        return build_regexp(b, pattern, match_type);
    }
    let cache = match &b.extra {
        SigExtra::RegexpCache(cache) | SigExtra::RegexpReplaceCache { regexp: cache, .. } => cache,
        _ => return build_regexp(b, pattern, match_type),
    };
    let sig = cache.get_or_init_cache(ctx, || {
        let mut ret = RegexpMemorizedSig::default();
        match build_regexp(b, pattern, match_type) {
            Ok(re) => ret.memorized_regexp = Some(re),
            Err(e) => ret.memorized_err = Some(e),
        }
        Ok(ret)
    })?;
    if let Some(err) = sig.memorized_err {
        return Err(err);
    }
    Ok(sig
        .memorized_regexp
        .expect("cached regexp must hold Ok or Err"))
}

// go: pkg/expression/builtin_regexp.go regexpBaseFuncSig.tryVecMemorizedRegexp L1
fn try_vec_memorized_regexp(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    params: &[FuncParam],
    match_type_idx: usize,
    n_rows: usize,
) -> Result<Option<Arc<GoRegexp>>, Error> {
    if n_rows == 0 || !can_memorize_regexp(b, match_type_idx) {
        return Ok(None);
    }
    let pattern = params[PATTERN_IDX].get_string_val(0);
    if pattern.is_empty() {
        return Err(ErrRegexp.gen_with_stack_by_args(go_args![EMPTY_PATTERN_ERR]));
    }
    let match_type = params[match_type_idx].get_string_val(0);
    let reg = get_regexp(b, ctx, pattern, match_type, match_type_idx)?;
    Ok(Some(reg))
}

// ---------------------------------------------------------------- REGEXP / REGEXP_LIKE

/// `regexpLikeFunctionClass` (shared by `REGEXP` / `RLIKE` and `REGEXP_LIKE`).
#[derive(Debug)]
pub struct RegexpLikeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `regexp` (`RLIKE` / `REGEXP`, 2 args).
pub static REGEXP_CLASS: RegexpLikeFunctionClass = RegexpLikeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Regexp,
        min_args: 2,
        max_args: 2,
    },
};

/// The function class of `regexp_like` (2 or 3 args).
pub static REGEXP_LIKE_CLASS: RegexpLikeFunctionClass = RegexpLikeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RegexpLike,
        min_args: 2,
        max_args: 3,
    },
};

impl FunctionClass for RegexpLikeFunctionClass {
    // go: pkg/expression/builtin_regexp.go regexpLikeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp: &[tidb_parser::types::EvalType] = if args.len() == 3 {
            &[ETString, ETString, ETString]
        } else {
            &[ETString, ETString]
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tp)?;
        Arc::make_mut(&mut bf.tp).set_flen(1);
        bf.extra = SigExtra::RegexpCache(BuiltinFuncCache::new());
        Ok(bf.with_sig(&builtinRegexpLikeFuncSig))
    }
}

// go: pkg/expression/builtin_regexp.go builtinRegexpLikeFuncSig.evalInt L1
// go: pkg/expression/builtin_regexp.go builtinRegexpLikeFuncSig.Clone L2 (BuiltinFunc::clone_from_base resets BuiltinFuncCache)
// go: pkg/expression/builtin_regexp.go builtinRegexpLikeFuncSig.vectorized L2 (SigDesc.vectorized)
fn regexp_like_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let Some(expr) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(pat) = b.args[1].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    if pat.is_empty() {
        return Err(ErrRegexp.gen_with_stack_by_args(go_args![EMPTY_PATTERN_ERR]));
    }
    let match_type = if b.args.len() == 3 {
        match b.args[2].eval_string(ctx, st, row)? {
            Some(v) => v,
            None => return Ok(None),
        }
    } else {
        Vec::new()
    };
    let reg = get_regexp(b, ctx, &pat, &match_type, REGEXP_LIKE_MATCH_TYPE_IDX)?;
    Ok(Some(i64::from(reg.is_match(&expr))))
}

// go: pkg/expression/builtin_regexp.go builtinRegexpLikeFuncSig.vecEvalInt L1
fn regexp_like_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut params = Vec::with_capacity(3);
    for i in 0..2 {
        let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, i, false)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        if is_const_null {
            result.resize_int64(n, true);
            release_buffers(params);
            return Ok(());
        }
        params.push(param);
    }

    let has_match_type = b.args.len() == 3;
    let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, 2, !has_match_type)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        result.resize_int64(n, true);
        release_buffers(params);
        return Ok(());
    }

    let memorized = try_vec_memorized_regexp(b, ctx, &params, REGEXP_LIKE_MATCH_TYPE_IDX, n)?;

    result.resize_int64(n, false);
    {
        let bufs = get_buffers(&params);
        result.merge_nulls(&bufs);
    }
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let reg = match &memorized {
            Some(r) => Arc::clone(r),
            None => build_regexp(b, params[1].get_string_val(i), params[2].get_string_val(i))?,
        };
        let matched = reg.is_match(params[0].get_string_val(i));
        result.int64s_mut()[i] = i64::from(matched).into();
    }
    release_buffers(params);
    Ok(())
}

/// `builtinRegexpLikeFuncSig` (go-tipb `ScalarFuncSig_RegexpLikeSig` = 4313; also decodes
/// legacy `RegexpSig` = 4311 and `RegexpUTF8Sig` = 4312 via `distsql_builtin`).
pub static builtinRegexpLikeFuncSig: SigDesc = SigDesc {
    name: "builtinRegexpLikeFuncSig",
    pb_code: 4313,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: regexp_like_eval_int,
        vec: own_args_int_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(regexp_like_vec_eval_int),
};

// ---------------------------------------------------------------- REGEXP_SUBSTR

/// `regexpSubstrFunctionClass`.
#[derive(Debug)]
pub struct RegexpSubstrFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `regexp_substr`.
pub static REGEXP_SUBSTR_CLASS: RegexpSubstrFunctionClass = RegexpSubstrFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RegexpSubstr,
        min_args: 2,
        max_args: 5,
    },
};

impl FunctionClass for RegexpSubstrFunctionClass {
    // go: pkg/expression/builtin_regexp.go regexpSubstrFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp: &[tidb_parser::types::EvalType] = match args.len() {
            3 => &[ETString, ETString, ETInt],
            4 => &[ETString, ETString, ETInt, ETInt],
            5 => &[ETString, ETString, ETInt, ETInt, ETString],
            _ => &[ETString, ETString],
        };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, arg_tp)?;
        let flen = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        Arc::make_mut(&mut bf.tp).set_flen(flen);
        bf.extra = SigExtra::RegexpCache(BuiltinFuncCache::new());
        let sig = bf.with_sig(&builtinRegexpSubstrFuncSig);
        if is_binary_collation(&sig) {
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![BINARY_COLLATE_ERR]));
        }
        Ok(sig)
    }
}

// go: pkg/expression/builtin_regexp.go builtinRegexpSubstrFuncSig.findString L1
fn find_string(reg: &GoRegexp, expr: &[u8], occurrence: i64) -> Option<Vec<u8>> {
    let matches = reg.find_all_index(expr, -1);
    let len = matches.len() as i64;
    if len == 0 || occurrence > len {
        return None;
    }
    let (s, e) = matches[(occurrence - 1) as usize];
    Some(expr[s..e].to_vec())
}

// go: pkg/expression/builtin_regexp.go builtinRegexpSubstrFuncSig.findBinString L1
fn find_bin_string(reg: &GoRegexp, bexpr: &[u8], occurrence: i64) -> Option<Vec<u8>> {
    let matches = reg.find_all_index(bexpr, -1);
    let len = matches.len() as i64;
    if len == 0 || occurrence > len {
        return None;
    }
    let (s, e) = matches[(occurrence - 1) as usize];
    let slice = &bexpr[s..e];
    let mut out = Vec::with_capacity(2 + slice.len() * 2);
    out.extend_from_slice(b"0x");
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in slice {
        out.push(HEX[(byte >> 4) as usize]);
        out.push(HEX[(byte & 0x0f) as usize]);
    }
    Some(out)
}

// go: pkg/expression/builtin_regexp.go builtinRegexpSubstrFuncSig.evalString L1
// go: pkg/expression/builtin_regexp.go builtinRegexpSubstrFuncSig.Clone L2 (BuiltinFunc::clone_from_base resets BuiltinFuncCache)
// go: pkg/expression/builtin_regexp.go builtinRegexpSubstrFuncSig.vectorized L2 (SigDesc.vectorized)
fn regexp_substr_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(expr_buf) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(pat) = b.args[1].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    if pat.is_empty() {
        return Err(ErrRegexp.gen_with_stack_by_args(go_args![EMPTY_PATTERN_ERR]));
    }

    let mut occurrence = 1i64;
    let mut match_type = Vec::new();
    let arg_num = b.args.len();
    let is_bin = is_binary_collation(b);
    let mut expr: &[u8] = &expr_buf;

    if arg_num >= 3 {
        let Some(pos) = b.args[2].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        if is_bin {
            if (pos < 1 || pos > expr.len() as i64) && check_out_range_pos(expr.len(), pos) {
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            expr = &expr[(pos - 1) as usize..];
        } else {
            if (pos < 1 || pos > go_rune_count(expr) as i64) && check_out_range_pos(expr.len(), pos)
            {
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            stringutil::trim_utf8_string(&mut expr, pos - 1);
        }
    }

    if arg_num >= 4 {
        let Some(occ) = b.args[3].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        occurrence = occ.max(1);
    }

    if arg_num == 5 {
        match b.args[4].eval_string(ctx, st, row)? {
            Some(v) => match_type = v,
            None => return Ok(None),
        }
    }

    let reg = get_regexp(b, ctx, &pat, &match_type, REGEXP_SUBSTR_MATCH_TYPE_IDX)?;
    if is_bin {
        Ok(find_bin_string(&reg, expr, occurrence))
    } else {
        Ok(find_string(&reg, expr, occurrence))
    }
}

// go: pkg/expression/builtin_regexp.go builtinRegexpSubstrFuncSig.vecEvalString L1
fn regexp_substr_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut params = Vec::with_capacity(5);
    for i in 0..2 {
        // Note: Go returns raw `err` for args 0 and 1 in REGEXP_SUBSTR vecEvalString (line 490).
        let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, i, false)?;
        if is_const_null {
            fill_null_string_into_result(result, n);
            release_buffers(params);
            return Ok(());
        }
        params.push(param);
    }

    let param_len = b.args.len();

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 2, param_len < 3, 1)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 3, param_len < 4, 1)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, 4, param_len != 5)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let memorized = try_vec_memorized_regexp(b, ctx, &params, REGEXP_SUBSTR_MATCH_TYPE_IDX, n)?;

    result.reserve_string(n);
    let is_bin = is_binary_collation(b);
    let buffers = get_buffers(&params);

    for i in 0..n {
        if is_result_null(&buffers, i) {
            result.append_null();
            continue;
        }
        let mut expr = params[0].get_string_val(i);
        let pos = params[2].get_int_val(i);
        if is_bin {
            if (pos < 1 || pos > expr.len() as i64) && check_out_range_pos(expr.len(), pos) {
                release_buffers(params);
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            expr = &expr[(pos - 1) as usize..];
        } else {
            if (pos < 1 || pos > go_rune_count(expr) as i64) && check_out_range_pos(expr.len(), pos)
            {
                release_buffers(params);
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            stringutil::trim_utf8_string(&mut expr, pos - 1);
        }

        let occurrence = params[3].get_int_val(i).max(1);
        let reg = match &memorized {
            Some(r) => Arc::clone(r),
            None => build_regexp(b, params[1].get_string_val(i), params[4].get_string_val(i))?,
        };

        let found = if is_bin {
            find_bin_string(&reg, expr, occurrence)
        } else {
            find_string(&reg, expr, occurrence)
        };
        match found {
            Some(bytes) => result.append_bytes(&bytes),
            None => result.append_null(),
        }
    }
    release_buffers(params);
    Ok(())
}

/// `builtinRegexpSubstrFuncSig` (go-tipb `ScalarFuncSig_RegexpSubstrSig` = 4319).
pub static builtinRegexpSubstrFuncSig: SigDesc = SigDesc {
    name: "builtinRegexpSubstrFuncSig",
    pb_code: 4319,
    vectorized: true,
    drivers: SigDrivers::String {
        row: regexp_substr_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(regexp_substr_vec_eval_string),
};

// ---------------------------------------------------------------- REGEXP_INSTR

/// `regexpInStrFunctionClass`.
#[derive(Debug)]
pub struct RegexpInStrFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `regexp_instr`.
pub static REGEXP_INSTR_CLASS: RegexpInStrFunctionClass = RegexpInStrFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RegexpInStr,
        min_args: 2,
        max_args: 6,
    },
};

impl FunctionClass for RegexpInStrFunctionClass {
    // go: pkg/expression/builtin_regexp.go regexpInStrFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base
            .verify_args(&args)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        let arg_tp: &[tidb_parser::types::EvalType] = match args.len() {
            3 => &[ETString, ETString, ETInt],
            4 => &[ETString, ETString, ETInt, ETInt],
            5 => &[ETString, ETString, ETInt, ETInt, ETInt],
            6 => &[ETString, ETString, ETInt, ETInt, ETInt, ETString],
            _ => &[ETString, ETString],
        };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tp)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        Arc::make_mut(&mut bf.tp).set_flen(mysql::MaxIntWidth);
        bf.extra = SigExtra::RegexpCache(BuiltinFuncCache::new());
        let sig = bf.with_sig(&builtinRegexpInStrFuncSig);
        if is_binary_collation(&sig) {
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![BINARY_COLLATE_ERR]));
        }
        Ok(sig)
    }
}

// go: pkg/expression/builtin_regexp.go builtinRegexpInStrFuncSig.findBinIndex L1
fn find_bin_index(
    reg: &GoRegexp,
    bexpr: &[u8],
    pos: i64,
    occurrence: i64,
    return_option: i64,
) -> i64 {
    let matches = reg.find_all_index(bexpr, -1);
    let len = matches.len() as i64;
    if len == 0 || occurrence > len {
        return 0;
    }
    let (s, e) = matches[(occurrence - 1) as usize];
    if return_option == 0 {
        s as i64 + pos
    } else {
        e as i64 + pos
    }
}

// go: pkg/expression/builtin_regexp.go builtinRegexpInStrFuncSig.findIndex L1
fn find_index(reg: &GoRegexp, expr: &[u8], pos: i64, occurrence: i64, return_option: i64) -> i64 {
    let matches = reg.find_all_index(expr, -1);
    let len = matches.len() as i64;
    if len == 0 || occurrence > len {
        return 0;
    }
    let (s, e) = matches[(occurrence - 1) as usize];
    let byte_off = if return_option == 0 {
        s as i64
    } else {
        e as i64
    };
    stringutil::convert_pos_in_utf8(expr, byte_off) + pos - 1
}

// go: pkg/expression/builtin_regexp.go builtinRegexpInStrFuncSig.evalInt L2 (ruling R80 #1136: uses check_out_range_pos instead of Go's precedence bug `pos < 1 || pos > runeCount && exprLen != 0`)
// go: pkg/expression/builtin_regexp.go builtinRegexpInStrFuncSig.Clone L2 (BuiltinFunc::clone_from_base resets BuiltinFuncCache)
// go: pkg/expression/builtin_regexp.go builtinRegexpInStrFuncSig.vectorized L2 (SigDesc.vectorized)
fn regexp_instr_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let Some(expr_buf) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(pat) = b.args[1].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    if pat.is_empty() {
        return Err(ErrRegexp.gen_with_stack_by_args(go_args![EMPTY_PATTERN_ERR]));
    }

    let mut pos = 1i64;
    let mut occurrence = 1i64;
    let mut return_option = 0i64;
    let mut match_type = Vec::new();
    let arg_num = b.args.len();
    let is_bin = is_binary_collation(b);
    let mut expr: &[u8] = &expr_buf;

    if arg_num >= 3 {
        let Some(p) = b.args[2].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        pos = p;
        // Ruling R80 (#1136): use `check_out_range_pos` consistently for empty strings.
        if is_bin {
            if (pos < 1 || pos > expr.len() as i64) && check_out_range_pos(expr.len(), pos) {
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            if !expr.is_empty() {
                expr = &expr[(pos - 1) as usize..];
            }
        } else {
            if (pos < 1 || pos > go_rune_count(expr) as i64) && check_out_range_pos(expr.len(), pos)
            {
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            if !expr.is_empty() {
                stringutil::trim_utf8_string(&mut expr, pos - 1);
            }
        }
    }

    if arg_num >= 4 {
        let Some(occ) = b.args[3].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        occurrence = occ.max(1);
    }

    if arg_num >= 5 {
        let Some(opt) = b.args[4].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        return_option = opt;
        if return_option != 0 && return_option != 1 {
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_RETURN_OPTION]));
        }
    }

    if arg_num == 6 {
        match b.args[5].eval_string(ctx, st, row)? {
            Some(v) => match_type = v,
            None => return Ok(None),
        }
    }

    let reg = get_regexp(b, ctx, &pat, &match_type, REGEXP_INSTR_MATCH_TYPE_IDX)?;
    let idx = if is_bin {
        find_bin_index(&reg, expr, pos, occurrence, return_option)
    } else {
        find_index(&reg, expr, pos, occurrence, return_option)
    };
    Ok(Some(idx))
}

// go: pkg/expression/builtin_regexp.go builtinRegexpInStrFuncSig.vecEvalInt L2 (ruling R80 #1136: uses check_out_range_pos so empty string with pos=1 succeeds)
fn regexp_instr_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut params = Vec::with_capacity(6);
    for i in 0..2 {
        let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, i, false)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        if is_const_null {
            result.resize_int64(n, true);
            release_buffers(params);
            return Ok(());
        }
        params.push(param);
    }

    let param_len = b.args.len();

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 2, param_len < 3, 1)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        result.resize_int64(n, true);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 3, param_len < 4, 1)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        result.resize_int64(n, true);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 4, param_len < 5, 0)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        result.resize_int64(n, true);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, 5, param_len != 6)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        result.resize_int64(n, true);
        release_buffers(params);
        return Ok(());
    }

    let memorized = try_vec_memorized_regexp(b, ctx, &params, REGEXP_INSTR_MATCH_TYPE_IDX, n)?;

    result.resize_int64(n, false);
    {
        let bufs = get_buffers(&params);
        result.merge_nulls(&bufs);
    }
    let is_bin = is_binary_collation(b);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        let mut expr = params[0].get_string_val(i);
        let pos = params[2].get_int_val(i);
        // Ruling R80 (#1136): use `check_out_range_pos` consistently for empty strings.
        if is_bin {
            if (pos < 1 || pos > expr.len() as i64) && check_out_range_pos(expr.len(), pos) {
                release_buffers(params);
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            if !expr.is_empty() {
                expr = &expr[(pos - 1) as usize..];
            }
        } else {
            if (pos < 1 || pos > go_rune_count(expr) as i64) && check_out_range_pos(expr.len(), pos)
            {
                release_buffers(params);
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            if !expr.is_empty() {
                stringutil::trim_utf8_string(&mut expr, pos - 1);
            }
        }

        let occurrence = params[3].get_int_val(i).max(1);
        let return_option = params[4].get_int_val(i);
        if return_option != 0 && return_option != 1 {
            release_buffers(params);
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_RETURN_OPTION]));
        }

        let reg = match &memorized {
            Some(r) => Arc::clone(r),
            None => build_regexp(b, params[1].get_string_val(i), params[5].get_string_val(i))?,
        };
        let idx = if is_bin {
            find_bin_index(&reg, expr, pos, occurrence, return_option)
        } else {
            find_index(&reg, expr, pos, occurrence, return_option)
        };
        result.int64s_mut()[i] = idx.into();
    }
    release_buffers(params);
    Ok(())
}

/// `builtinRegexpInStrFuncSig` (go-tipb `ScalarFuncSig_RegexpInStrSig` = 4315).
pub static builtinRegexpInStrFuncSig: SigDesc = SigDesc {
    name: "builtinRegexpInStrFuncSig",
    pb_code: 4315,
    vectorized: true,
    drivers: SigDrivers::Int {
        row: regexp_instr_eval_int,
        vec: own_args_int_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(regexp_instr_vec_eval_int),
};

// ---------------------------------------------------------------- REGEXP_REPLACE

/// `regexpReplaceFunctionClass` (`REGEXP_REPLACE`, 3..=6 args).
#[derive(Debug)]
pub struct RegexpReplaceFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `regexp_replace` (3..=6 args).
pub static REGEXP_REPLACE_CLASS: RegexpReplaceFunctionClass = RegexpReplaceFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RegexpReplace,
        min_args: 3,
        max_args: 6,
    },
};

impl FunctionClass for RegexpReplaceFunctionClass {
    // go: pkg/expression/builtin_regexp.go regexpReplaceFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base
            .verify_args(&args)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        let arg_tp: &[tidb_parser::types::EvalType] = match args.len() {
            3 => &[ETString, ETString, ETString],
            4 => &[ETString, ETString, ETString, ETInt],
            5 => &[ETString, ETString, ETString, ETInt, ETInt],
            6 => &[ETString, ETString, ETString, ETInt, ETInt, ETString],
            _ => &[ETString, ETString],
        };
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, arg_tp)
                .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        let flen = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        Arc::make_mut(&mut bf.tp).set_flen(flen);
        bf.extra = SigExtra::RegexpReplaceCache {
            regexp: BuiltinFuncCache::new(),
            inst: BuiltinFuncCache::new(),
        };
        let sig = bf.with_sig(&builtinRegexpReplaceFuncSig);
        if is_binary_collation(&sig) {
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![BINARY_COLLATE_ERR]));
        }
        Ok(sig)
    }
}

/// A single parsed replacement instruction (`Instruction` in `builtin_regexp.go`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaceInstruction {
    /// If non-negative, substitute the n-th capture group; otherwise paste `literal` verbatim.
    pub substitution_num: isize,
    /// Literal bytes when `substitution_num == -1`.
    pub literal: Vec<u8>,
}

impl ReplaceInstruction {
    // go: pkg/expression/builtin_regexp.go Instruction.getCaptureGroupStr L2 (ruling R82 #1141: guard unmatched optional capture group indices start < 0 || end < 0 -> ErrRegexp(1139) matching TiKV impl_regexp.rs:402-409 instead of Go's str[-1:-1] slice-bounds panic)
    fn get_capture_group_str<'a>(
        &self,
        s: &'a [u8],
        matched_res: &[isize],
    ) -> Result<&'a [u8], Error> {
        let sub = self.substitution_num;
        if sub < 0 || (sub as usize) * 2 >= matched_res.len().saturating_sub(1) {
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_SUBSTITUTION]));
        }
        let start = matched_res[(sub as usize) * 2];
        let end = matched_res[(sub as usize) * 2 + 1];
        // Ruling R82 (#1141): unmatched optional capture group returns (-1, -1) in Go's
        // FindAllSubmatchIndex; return ErrRegexp(1139) matching TiKV impl_regexp.rs:402-409
        // instead of panicking on `str[-1:-1]`.
        if start < 0 || end < 0 {
            return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_SUBSTITUTION]));
        }
        Ok(&s[start as usize..end as usize])
    }
}

// glue: uppercase hex helper for fmt.Sprintf("0x%s", strings.ToUpper(hex.EncodeToString(...)))
fn format_0x_upper_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("0x");
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.copyReplacement L1
fn copy_replacement(
    replaced_bstr: &mut Vec<u8>,
    matched_bexpr: &[u8],
    res: &[isize],
    instructions: &[ReplaceInstruction],
) -> Result<(), Error> {
    for instruction in instructions {
        if instruction.substitution_num != -1 {
            let captured = instruction.get_capture_group_str(matched_bexpr, res)?;
            replaced_bstr.extend_from_slice(captured);
        } else {
            replaced_bstr.extend_from_slice(&instruction.literal);
        }
    }
    Ok(())
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.replaceAllMatchedBinStr L1
fn replace_all_matched_bin_str(
    reg: &GoRegexp,
    bexpr: &[u8],
    trimmed_bexpr: &[u8],
    instructions: &[ReplaceInstruction],
    pos: i64,
) -> Result<Vec<u8>, Error> {
    let mut replaced_bstr = Vec::new();
    let all_results = reg.find_all_submatch_index(trimmed_bexpr, -1);
    let mut first_not_copied_pos = 0usize;
    for res in &all_results {
        let start = res[0] as usize;
        let end = res[1] as usize;
        if first_not_copied_pos < start {
            replaced_bstr.extend_from_slice(&trimmed_bexpr[first_not_copied_pos..start]);
        }
        copy_replacement(&mut replaced_bstr, trimmed_bexpr, res, instructions)?;
        first_not_copied_pos = end;
    }
    replaced_bstr.extend_from_slice(&trimmed_bexpr[first_not_copied_pos..]);
    let prefix_len = (pos - 1) as usize;
    let mut out = Vec::with_capacity(prefix_len + replaced_bstr.len());
    out.extend_from_slice(&bexpr[..prefix_len]);
    out.extend_from_slice(&replaced_bstr);
    Ok(out)
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.replaceOneMatchedBinStr L1
fn replace_one_matched_bin_str(
    reg: &GoRegexp,
    bexpr: &[u8],
    trimmed_bexpr: &[u8],
    instructions: &[ReplaceInstruction],
    pos: i64,
    occurrence: i64,
) -> Result<Vec<u8>, Error> {
    let occ_isize = isize::try_from(occurrence).unwrap_or(isize::MAX);
    let all_results = reg.find_all_submatch_index(trimmed_bexpr, occ_isize);
    let replaced_bstr = if occurrence as usize > all_results.len() {
        trimmed_bexpr.to_vec()
    } else {
        let res = &all_results[(occurrence - 1) as usize];
        let start = res[0] as usize;
        let end = res[1] as usize;
        let mut buf = Vec::new();
        buf.extend_from_slice(&trimmed_bexpr[..start]);
        copy_replacement(&mut buf, trimmed_bexpr, res, instructions)?;
        buf.extend_from_slice(&trimmed_bexpr[end..]);
        buf
    };
    let prefix_len = (pos - 1) as usize;
    let mut out = Vec::with_capacity(prefix_len + replaced_bstr.len());
    out.extend_from_slice(&bexpr[..prefix_len]);
    out.extend_from_slice(&replaced_bstr);
    Ok(out)
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.replaceAllMatchedStr L1
fn replace_all_matched_str(
    reg: &GoRegexp,
    expr: &[u8],
    trimmed_expr: &[u8],
    instructions: &[ReplaceInstruction],
    pos: i64,
) -> Result<Vec<u8>, Error> {
    replace_all_matched_bin_str(reg, expr, trimmed_expr, instructions, pos)
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.replaceOneMatchedStr L1
fn replace_one_matched_str(
    reg: &GoRegexp,
    expr: &[u8],
    trimmed_expr: &[u8],
    instructions: &[ReplaceInstruction],
    pos: i64,
    occurrence: i64,
) -> Result<Vec<u8>, Error> {
    replace_one_matched_bin_str(reg, expr, trimmed_expr, instructions, pos, occurrence)
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.getReplacedBinStr L1
fn get_replaced_bin_str(
    reg: &GoRegexp,
    bexpr: &[u8],
    trimmed_bexpr: &[u8],
    instructions: &[ReplaceInstruction],
    pos: i64,
    occurrence: i64,
) -> Result<Vec<u8>, Error> {
    let replaced = if occurrence == 0 {
        replace_all_matched_bin_str(reg, bexpr, trimmed_bexpr, instructions, pos)?
    } else {
        replace_one_matched_bin_str(reg, bexpr, trimmed_bexpr, instructions, pos, occurrence)?
    };
    Ok(format_0x_upper_hex(&replaced).into_bytes())
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.getReplacedStr L1
fn get_replaced_str(
    reg: &GoRegexp,
    expr: &[u8],
    trimmed_expr: &[u8],
    instructions: &[ReplaceInstruction],
    pos: i64,
    occurrence: i64,
) -> Result<Vec<u8>, Error> {
    if occurrence == 0 {
        replace_all_matched_str(reg, expr, trimmed_expr, instructions, pos)
    } else {
        replace_one_matched_str(reg, expr, trimmed_expr, instructions, pos, occurrence)
    }
}

// go: pkg/expression/builtin_regexp.go getInstructions L1
fn parse_instructions(repl: &[u8]) -> Vec<ReplaceInstruction> {
    let mut instructions = Vec::new();
    let mut literals = Vec::new();
    let repl_len = repl.len();
    let mut i = 0usize;
    while i < repl_len {
        if repl[i] == b'\\' {
            if i + 1 >= repl_len {
                // Trailing backslash is ignored.
                break;
            }
            if stringutil::is_numeric_ascii(repl[i + 1]) {
                if !literals.is_empty() {
                    instructions.push(ReplaceInstruction {
                        substitution_num: -1,
                        literal: std::mem::take(&mut literals),
                    });
                }
                instructions.push(ReplaceInstruction {
                    substitution_num: isize::from(repl[i + 1] - b'0'),
                    literal: Vec::new(),
                });
            } else {
                literals.push(repl[i + 1]);
            }
            i += 2;
        } else {
            literals.push(repl[i]);
            i += 1;
        }
    }
    if !literals.is_empty() {
        instructions.push(ReplaceInstruction {
            substitution_num: -1,
            literal: literals,
        });
    }
    instructions
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.canInstructionsMemorized L1
fn can_instructions_memorized(b: &BuiltinFunc) -> bool {
    b.args[REPLACEMENT_IDX].const_level() >= ConstOnlyInContext
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.getInstructions L1
fn get_instructions_cached(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    repl: &[u8],
) -> Result<Vec<ReplaceInstruction>, Error> {
    if !can_instructions_memorized(b) {
        return Ok(parse_instructions(repl));
    }
    let SigExtra::RegexpReplaceCache { inst, .. } = &b.extra else {
        return Ok(parse_instructions(repl));
    };
    inst.get_or_init_cache(ctx, || Ok(parse_instructions(repl)))
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.evalString L1
// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.Clone L2 (BuiltinFunc::clone_from_base resets both regexp and inst caches)
// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.vectorized L2 (SigDesc.vectorized)
fn regexp_replace_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(expr) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let Some(pat) = b.args[1].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    if pat.is_empty() {
        return Err(ErrRegexp.gen_with_stack_by_args(go_args![EMPTY_PATTERN_ERR]));
    }
    let Some(repl) = b.args[2].eval_string(ctx, st, row)? else {
        return Ok(None);
    };

    let mut pos = 1i64;
    let mut occurrence = 0i64;
    let mut match_type = Vec::new();
    let arg_num = b.args.len();
    let is_bin = is_binary_collation(b);
    let mut trimmed_expr: &[u8] = &expr;
    let mut trimmed_len = 0i64;

    if arg_num >= 4 {
        let Some(p) = b.args[3].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        pos = p;
        if is_bin {
            if (pos < 1 || pos > trimmed_expr.len() as i64)
                && check_out_range_pos(trimmed_expr.len(), pos)
            {
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            if !trimmed_expr.is_empty() {
                trimmed_expr = &expr[(pos - 1) as usize..];
            }
        } else {
            if (pos < 1 || pos > go_rune_count(trimmed_expr) as i64)
                && check_out_range_pos(trimmed_expr.len(), pos)
            {
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            trimmed_len = stringutil::trim_utf8_string(&mut trimmed_expr, pos - 1);
        }
    }

    if arg_num >= 5 {
        let Some(occ) = b.args[4].eval_int(ctx, st, row)? else {
            return Ok(None);
        };
        occurrence = if occ < 0 { 1 } else { occ };
    }

    if arg_num == 6 {
        let Some(mt) = b.args[5].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        match_type = mt;
    }

    let reg = get_regexp(b, ctx, &pat, &match_type, REGEXP_REPLACE_MATCH_TYPE_IDX)?;
    let instructions = get_instructions_cached(b, ctx, &repl)?;
    let out = if is_bin {
        get_replaced_bin_str(&reg, &expr, trimmed_expr, &instructions, pos, occurrence)?
    } else {
        get_replaced_str(
            &reg,
            &expr,
            trimmed_expr,
            &instructions,
            trimmed_len + 1,
            occurrence,
        )?
    };
    Ok(Some(out))
}

// go: pkg/expression/builtin_regexp.go builtinRegexpReplaceFuncSig.vecEvalString L1
fn regexp_replace_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut params = Vec::with_capacity(6);

    for i in 0..2 {
        let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, i, false)
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
        if is_const_null {
            fill_null_string_into_result(result, n);
            release_buffers(params);
            return Ok(());
        }
        params.push(param);
    }

    let param_len = b.args.len();

    let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, 2, param_len < 3)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 3, param_len < 4, 1)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_int_param(ctx, st, b, eval_arg, 4, param_len < 5, 0)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let (param, is_const_null) = build_string_param(ctx, st, b, eval_arg, 5, param_len != 6)
        .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
    params.push(param);
    if is_const_null {
        fill_null_string_into_result(result, n);
        release_buffers(params);
        return Ok(());
    }

    let memorized = try_vec_memorized_regexp(b, ctx, &params, REGEXP_REPLACE_MATCH_TYPE_IDX, n)?;

    result.reserve_string(n);
    let can_memorize_repl = can_instructions_memorized(b) && n > 0;
    let memorized_inst = if can_memorize_repl {
        Some(get_instructions_cached(
            b,
            ctx,
            params[REPLACEMENT_IDX].get_string_val(0),
        )?)
    } else {
        None
    };

    let bufs = get_buffers(&params);
    let is_bin = is_binary_collation(b);
    for i in 0..n {
        if is_result_null(&bufs, i) {
            result.append_null();
            continue;
        }
        let expr = params[0].get_string_val(i);
        let mut trimmed_expr = expr;
        let repl = params[2].get_string_val(i);
        let pos = params[3].get_int_val(i);
        let mut trimmed_len = 0i64;

        if is_bin {
            if (pos < 1 || pos > trimmed_expr.len() as i64)
                && check_out_range_pos(trimmed_expr.len(), pos)
            {
                release_buffers(params);
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            if !trimmed_expr.is_empty() {
                trimmed_expr = &expr[(pos - 1) as usize..];
            }
        } else {
            if (pos < 1 || pos > go_rune_count(trimmed_expr) as i64)
                && check_out_range_pos(trimmed_expr.len(), pos)
            {
                release_buffers(params);
                return Err(ErrRegexp.gen_with_stack_by_args(go_args![INVALID_INDEX]));
            }
            trimmed_len = stringutil::trim_utf8_string(&mut trimmed_expr, pos - 1);
        }

        let occ_raw = params[4].get_int_val(i);
        let occurrence = if occ_raw < 0 { 1 } else { occ_raw };

        let reg = match &memorized {
            Some(r) => Arc::clone(r),
            None => build_regexp(b, params[1].get_string_val(i), params[5].get_string_val(i))?,
        };
        let owned_inst;
        let instructions: &[ReplaceInstruction] = match &memorized_inst {
            Some(inst) => inst.as_slice(),
            None => {
                owned_inst = parse_instructions(repl);
                owned_inst.as_slice()
            }
        };

        if is_bin {
            let replaced_bstr =
                get_replaced_bin_str(&reg, expr, trimmed_expr, instructions, pos, occurrence)
                    .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
            result.append_bytes(format_0x_upper_hex(&replaced_bstr).as_bytes());
        } else {
            let replaced_str = get_replaced_str(
                &reg,
                expr,
                trimmed_expr,
                instructions,
                trimmed_len + 1,
                occurrence,
            )
            .map_err(|err| ErrRegexp.gen_with_stack_by_args(go_args![err]))?;
            result.append_bytes(&replaced_str);
        }
    }
    release_buffers(params);
    Ok(())
}

/// `builtinRegexpReplaceFuncSig` (go-tipb `ScalarFuncSig_RegexpReplaceSig` = 4317).
pub static builtinRegexpReplaceFuncSig: SigDesc = SigDesc {
    name: "builtinRegexpReplaceFuncSig",
    pb_code: 4317,
    vectorized: true,
    drivers: SigDrivers::String {
        row: regexp_replace_eval_string,
        vec: own_args_string_vec_unreachable,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(regexp_replace_vec_eval_string),
};
