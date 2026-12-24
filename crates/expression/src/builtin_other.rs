//! go-file: pkg/expression/builtin_other.go
//! go-file: pkg/expression/builtin_other_vec.go
//! go-file: pkg/expression/builtin_other_vec_generated.go
//!
//! All function classes of `builtin_other.go` / `builtin_other_vec.go` /
//! `builtin_other_vec_generated.go` (block D08.9, specs/D08.9-misc-funcs/spec.md):
//! - `inFunctionClass` and all eight `builtinIn*Sig` signatures (`Int`/`String`/`Real`/
//!   `Decimal`/`Time`/`Duration` with constant hash set; `JSON` vectorized; `VectorFloat32` novec);
//! - `rowFunctionClass` and `builtinRowSig` (#882, spec §8);
//! - user variables `setVarFunctionClass` / `get*VarFunctionClass` / `BuildGetVarFunction` (PREPARE1);
//! - `valuesFunctionClass` and all eight `builtinValues*Sig` signatures (`MISC4`);
//! - `bitCountFunctionClass` / `builtinBitCountSig` and `getParamFunctionClass` /
//!   `builtinGetParamStringSig` (`MISC4`).
#![allow(non_upper_case_globals)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::cmp::compare;
use tidb_base::mysql::{self, has_unsigned_flag};
use tidb_chunk::{Chunk, Column, Row};
use tidb_kv::set::Float64Key;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, EvalType,
};
use tidb_sessionctx::expropt::SessionVarsPropReader;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::collate;
use tidb_types::compare::compare_string;
use tidb_types::datum::KindInt64;
use tidb_types::errors::ErrOverflow;
use tidb_types::etc::FieldType;
use tidb_types::json::compare_binary_json;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::constant_fold::maybe_over_optimized4_plan_cache;
use crate::context::{BuildContext, EvalContext};
use crate::eval::{ArgColumnFn, Args, BuiltinFunc, SigDesc, SigExtra, SigView, rt};
use crate::expression::{ConstStrict, EvalState, Expr, ExprRef};
use crate::scalar_function::ScalarFunction;
use crate::util::disable_parse_json_flag4_expr;
use tidb_expression_macros::eval_fn;

// ---------------------------------------------------------------- the hash set

/// The `hashSet` field of a `builtinIn*Sig`: the keys of its constant arguments.
/// Go's `Clone` shares the map (`newSig.hashSet = b.hashSet`), so it is kept behind an `Arc`
/// in [`SigExtra::In`] and never changed after the signature is built.
#[derive(Debug, PartialEq, Eq)]
pub enum InHashSet {
    /// `builtinInIntSig.hashSet map[int64]bool`: whether the constant is unsigned.
    Int(HashMap<i64, bool>),
    /// `builtinInStringSig.hashSet set.StringSet`: `collator.Key(val)`.
    String(HashSet<Vec<u8>>),
    /// `builtinInRealSig.hashSet set.Float64Set` (tidb-kv `Float64Set` is the same map; each
    /// inserted NaN is an entry of its own, which `len` counts).
    Real(HashSet<Float64Key>),
    /// `builtinInDecimalSig.hashSet set.StringSet`: `val.ToHashKey()`.
    Decimal(HashSet<Vec<u8>>),
    /// `builtinInTimeSig.hashSet map[types.CoreTime]struct{}`.
    Time(HashSet<u64>),
    /// `builtinInDurationSig.hashSet map[time.Duration]struct{}`.
    Duration(HashSet<i64>),
}

impl InHashSet {
    /// `len(b.hashSet)`.
    // glue: len() of the Go map behind each builtinIn*Sig.hashSet
    pub fn len(&self) -> usize {
        match self {
            InHashSet::Int(m) => m.len(),
            InHashSet::String(s) | InHashSet::Decimal(s) => s.len(),
            InHashSet::Real(s) => s.len(),
            InHashSet::Time(s) => s.len(),
            InHashSet::Duration(s) => s.len(),
        }
    }

    /// `len(b.hashSet) == 0`.
    // glue: len() of the Go map behind each builtinIn*Sig.hashSet
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Owned heap bytes of the backing hash table and its key/value buffers.
    // glue: A3 (recursive Expr heap accounting for SigExtra::In)
    pub fn heap_size(&self) -> usize {
        use std::mem::size_of;
        // SwissTable (`hashbrown`) allocates `buckets * (size_of::<Entry>() + 1) + 16` bytes
        // when `cap > 0`, where `buckets = ((cap * 8) / 7).next_power_of_two().max(4)`.
        fn raw_table_bytes<T>(cap: usize) -> usize {
            if cap == 0 {
                return 0;
            }
            let buckets = (cap * 8 / 7).next_power_of_two().max(4);
            buckets * (size_of::<T>() + 1) + 16
        }
        match self {
            InHashSet::Int(m) => raw_table_bytes::<(i64, bool)>(m.capacity()),
            InHashSet::String(s) | InHashSet::Decimal(s) => {
                raw_table_bytes::<Vec<u8>>(s.capacity())
                    + s.iter().map(Vec::capacity).sum::<usize>()
            }
            InHashSet::Real(s) => raw_table_bytes::<Float64Key>(s.capacity()),
            InHashSet::Time(s) => raw_table_bytes::<u64>(s.capacity()),
            InHashSet::Duration(s) => raw_table_bytes::<i64>(s.capacity()),
        }
    }
}

/// A lookup in a `set.Float64Set` (`Float64Set.Exist`): Go's map keys float64s by `==`, so
/// `+0` and `-0` are one key and a NaN is never found (tidb-kv `Float64Key`).
// glue: Float64Set.Exist over the Rust map of tidb-kv's Float64Key
fn float64_set_exist(s: &HashSet<Float64Key>, v: f64) -> bool {
    Float64Key::for_lookup(v).is_some_and(|k| s.contains(&k))
}

/// `baseInSig` (`nonConstArgsIdx`, `hasNull`) and the `hashSet` of a `builtinIn*Sig`, or the
/// zero values of a signature built without them (`getSignatureByPB` builds the struct
/// literal `builtinIn*Sig{baseInSig: baseInSig{baseBuiltinFunc: base}}` with a nil map).
struct InFields<'a> {
    non_const_args_idx: &'a [usize],
    has_null: bool,
    hash_set: Option<&'a InHashSet>,
}

// glue: field reads of SigExtra::In (D08.1 spec §3.5 (a)); zero values without it
fn in_fields(f: &BuiltinFunc) -> InFields<'_> {
    match &f.extra {
        SigExtra::In {
            non_const_args_idx,
            has_null,
            hash_set,
        } => InFields {
            non_const_args_idx,
            has_null: *has_null,
            hash_set: Some(hash_set),
        },
        _ => InFields {
            non_const_args_idx: &[],
            has_null: false,
            hash_set: None,
        },
    }
}

impl InFields<'_> {
    /// `len(b.hashSet) != 0`.
    // glue: len(b.hashSet) != 0 (a nil map is empty)
    fn has_hash_set(&self) -> bool {
        self.hash_set.is_some_and(|s| !s.is_empty())
    }
}

// ---------------------------------------------------------------- inFunctionClass

/// `inFunctionClass`.
#[derive(Debug)]
pub struct InFunctionClass {
    /// The embedded baseFunctionClass.
    pub base: BaseFunctionClass,
}

/// The function class of `in`.
pub static IN_CLASS: InFunctionClass = InFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::In,
        min_args: 2,
        max_args: -1,
    },
};

impl InFunctionClass {
    /// Drops the negative integer constants compared with a BIT column (they can never be
    /// equal to it) before the count check.
    // go: inFunctionClass.verifyArgs L1
    fn verify_args(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let column_type = args[0].get_type(&*ctx.get_eval_ctx()).into_owned();
        let mut validated_args = Vec::with_capacity(args.len());
        for arg in &args {
            if let Expr::Constant(constant) = &**arg
                && column_type.get_type() == mysql::TypeBit
                && constant.value.kind() == KindInt64
                && constant.value.get_int64() < 0
            {
                if maybe_over_optimized4_plan_cache(ctx, &args) {
                    ctx.set_skip_plan_cache(&format!(
                        "Bit Column in ({})",
                        constant.value.get_int64()
                    ));
                }
                continue;
            }
            validated_args.push(Arc::clone(arg));
        }
        self.base.verify_args(&validated_args)?;
        Ok(validated_args)
    }
}

impl FunctionClass for InFunctionClass {
    /// Go returns the half-built signature next to a `buildHashMapForConstArgs` error; every
    /// caller only reads the error.
    // go: inFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        let args = self.verify_args(ctx, args)?;
        let et0 = args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        let arg_tps = vec![et0; args.len()];
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &arg_tps)?;
        {
            let ectx = ctx.get_eval_ctx();
            for i in 1..bf.args.len() {
                disable_parse_json_flag4_expr(&*ectx, &mut bf.args[i]);
            }
        }
        Arc::make_mut(&mut bf.tp).set_flen(1);
        let et0 = bf.args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        let (sig, use_hash_set): (&'static SigDesc, bool) = match et0 {
            ETInt => (&builtinInIntSig, true),
            ETString => (&builtinInStringSig, true),
            ETReal => (&builtinInRealSig, true),
            ETDecimal => (&builtinInDecimalSig, true),
            ETDatetime | ETTimestamp => (&builtinInTimeSig, true),
            ETDuration => (&builtinInDurationSig, true),
            ETJson => (&builtinInJSONSig, false),
            ETVectorFloat32 => (&builtinInVectorFloat32Sig, false),
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for IN()",
                    other.to_string()
                )));
            }
        };
        let mut bf = bf.with_sig(sig);
        if use_hash_set {
            build_hash_map_for_const_args(&mut bf, ctx, et0)?;
        }
        Ok(bf)
    }
}

/// `buildHashMapForConstArgs` of the six signatures: the strict constants among `args[1:]`
/// go into the hash set (a duplicate value is dropped from `args`, so is every NULL but the
/// first, which sets `hasNull`); the other arguments stay, and their indices (in the
/// truncated `args`) are `nonConstArgsIdx`. The six Go methods differ only in how they
/// evaluate the constant and make its key.
// go: builtinInIntSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference)
// go: builtinInStringSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference)
// go: builtinInRealSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference)
// go: builtinInDecimalSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference)
// go: builtinInTimeSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference)
// go: builtinInDurationSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference)
fn build_hash_map_for_const_args(
    b: &mut BuiltinFunc,
    ctx: &dyn BuildContext,
    et0: EvalType,
) -> Result<(), Error> {
    let ectx = ctx.get_eval_ctx();
    let ectx = &*ectx;
    let st = EvalState::new();
    let mut non_const_args_idx: Vec<usize> = Vec::new();
    let mut has_null = false;
    let collation = b.collation_info.charset_and_collation().1.to_owned();
    let collator = collate::get_collator(&collation);
    let mut hash_set = match et0 {
        ETInt => InHashSet::Int(HashMap::with_capacity(b.args.len() - 1)),
        ETString => InHashSet::String(HashSet::new()),
        ETReal => InHashSet::Real(HashSet::new()),
        ETDecimal => InHashSet::Decimal(HashSet::new()),
        ETDatetime | ETTimestamp => InHashSet::Time(HashSet::with_capacity(b.args.len() - 1)),
        _ => InHashSet::Duration(HashSet::with_capacity(b.args.len() - 1)),
    };

    // Keep track of unique args count for in-place modification
    let mut unique_arg_count = 1; // Start with 1 for the first arg (value to check)

    // TODO: ConstOnlyInContext and default branch should also prune duplicate ones after expression are managed by memo.
    for i in 1..b.args.len() {
        let arg = Arc::clone(&b.args[i]);
        if arg.const_level() != ConstStrict {
            b.args[unique_arg_count] = arg;
            non_const_args_idx.push(unique_arg_count);
            unique_arg_count += 1;
            continue;
        }
        let row = Row::default();
        // Whether the constant is new; `None` when it is NULL.
        let fresh: Option<bool> = match &mut hash_set {
            InHashSet::Int(m) => arg.eval_int(ectx, &st, row)?.map(|val| {
                if let std::collections::hash_map::Entry::Vacant(e) = m.entry(val) {
                    e.insert(has_unsigned_flag(arg.get_type(ectx).get_flag()));
                    true
                } else {
                    false
                }
            }),
            InHashSet::String(s) => match arg.eval_string(ectx, &st, row)? {
                None => None,
                Some(val) => {
                    let key = collator.key(&val); // should do memory copy here
                    Some(s.insert(key))
                }
            },
            InHashSet::Real(s) => arg.eval_real(ectx, &st, row)?.map(|val| {
                if float64_set_exist(s, val) {
                    false
                } else {
                    s.insert(Float64Key::for_insert(val));
                    true
                }
            }),
            InHashSet::Decimal(s) => match arg.eval_decimal(ectx, &st, row)? {
                None => None,
                Some(val) => {
                    let (key, err) = val.to_hash_key();
                    err?;
                    Some(s.insert(key))
                }
            },
            InHashSet::Time(s) => arg
                .eval_time(ectx, &st, row)?
                .map(|val| s.insert(val.core_time().0)),
            InHashSet::Duration(s) => arg
                .eval_duration(ectx, &st, row)?
                .map(|val| s.insert(val.duration)),
        };
        match fresh {
            None => {
                // Only keep one NULL value
                if !has_null {
                    has_null = true;
                    b.args[unique_arg_count] = arg;
                    unique_arg_count += 1;
                }
            }
            // Only keep this arg if value wasn't seen before
            Some(true) => {
                b.args[unique_arg_count] = arg;
                unique_arg_count += 1;
            }
            Some(false) => {}
        }
    }

    // Truncate args to only include unique values
    b.args.truncate(unique_arg_count);
    b.extra = SigExtra::In {
        non_const_args_idx,
        has_null,
        hash_set: Arc::new(hash_set),
    };
    Ok(())
}

/// The arguments the row versions compare with: `args[1:]`, or `nonConstArgsIdx` when the
/// hash set is not empty (the caller has looked the value up first).
// glue: the `args` slice of the builtinIn*Sig.evalInt bodies (b.args[1:] or the nonConstArgsIdx subset)
fn row_args(f: &InFields<'_>, nargs: usize) -> Vec<usize> {
    if f.has_hash_set() {
        f.non_const_args_idx.to_vec()
    } else {
        (1..nargs).collect()
    }
}

// ---------------------------------------------------------------- row versions

/// `IN` over integers: the hash set keeps whether each constant is unsigned; an unsigned and
/// a signed value are equal when they are the same non-negative number.
// go: builtinInIntSig.evalInt L1
// go: builtinInIntSig.Clone L2 (BuiltinFunc::clone_from_base: nonConstArgsIdx and hasNull copied, the hash set shared through its Arc)
// go: builtinInIntSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn in_int(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.int(ctx, 0)? else {
        return Ok(None);
    };
    let is_unsigned0 = has_unsigned_flag(f.arg_type(0).get_flag());
    let fields = in_fields(f);
    if fields.has_hash_set()
        && let Some(InHashSet::Int(m)) = fields.hash_set
        && let Some(&is_unsigned) = m.get(&arg0)
    {
        if (is_unsigned0 && is_unsigned) || (!is_unsigned0 && !is_unsigned) {
            return Ok(Some(1));
        }
        if arg0 >= 0 {
            return Ok(Some(1));
        }
    }
    let mut has_null = fields.has_null;
    for i in row_args(&fields, f.args.len()) {
        let Some(evaled_arg) = args.int(ctx, i)? else {
            has_null = true;
            continue;
        };
        let is_unsigned = has_unsigned_flag(f.arg_type(i).get_flag());
        // Go's four branches (both unsigned, both signed, signed value with an unsigned
        // argument, unsigned value with a signed argument) as one match.
        let equal = match (is_unsigned0, is_unsigned) {
            (true, true) | (false, false) => evaled_arg == arg0,
            (false, true) => arg0 >= 0 && evaled_arg == arg0,
            (true, false) => evaled_arg >= 0 && evaled_arg == arg0,
        };
        if equal {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over strings, compared with the signature's collation (the hash set holds the
/// collation keys).
// go: builtinInStringSig.evalInt L1
// go: builtinInStringSig.Clone L2 (BuiltinFunc::clone_from_base: nonConstArgsIdx and hasNull copied, the hash set shared through its Arc)
// go: builtinInStringSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn in_string(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let arg0 = arg0.into_owned();
    let collation = f.collation_info.charset_and_collation().1;
    let collator = collate::get_collator(collation);
    let fields = in_fields(f);
    if fields.has_hash_set()
        && let Some(InHashSet::String(s)) = fields.hash_set
        && s.contains(&collator.key(&arg0))
    {
        return Ok(Some(1));
    }
    let mut has_null = fields.has_null;
    for i in row_args(&fields, f.args.len()) {
        let Some(evaled_arg) = args.string(ctx, i)? else {
            has_null = true;
            continue;
        };
        if compare_string(&arg0, &evaled_arg, collation) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over reals.
// go: builtinInRealSig.evalInt L1
// go: builtinInRealSig.Clone L2 (BuiltinFunc::clone_from_base: nonConstArgsIdx and hasNull copied, the hash set shared through its Arc)
// go: builtinInRealSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn in_real(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.real(ctx, 0)? else {
        return Ok(None);
    };
    let fields = in_fields(f);
    if fields.has_hash_set()
        && let Some(InHashSet::Real(s)) = fields.hash_set
        && float64_set_exist(s, arg0)
    {
        return Ok(Some(1));
    }
    let mut has_null = fields.has_null;
    for i in row_args(&fields, f.args.len()) {
        let Some(evaled_arg) = args.real(ctx, i)? else {
            has_null = true;
            continue;
        };
        if arg0 == evaled_arg {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over decimals: the hash key of the value is computed (and its error returned) before
/// the lookup, also when the hash set is empty.
// go: builtinInDecimalSig.evalInt L1
// go: builtinInDecimalSig.Clone L2 (BuiltinFunc::clone_from_base: nonConstArgsIdx and hasNull copied, the hash set shared through its Arc)
// go: builtinInDecimalSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn in_decimal(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.decimal(ctx, 0)? else {
        return Ok(None);
    };
    let (key, err) = arg0.to_hash_key();
    err?;
    let fields = in_fields(f);
    if fields.has_hash_set()
        && let Some(InHashSet::Decimal(s)) = fields.hash_set
        && s.contains(&key)
    {
        return Ok(Some(1));
    }
    let mut has_null = fields.has_null;
    for i in row_args(&fields, f.args.len()) {
        let Some(evaled_arg) = args.decimal(ctx, i)? else {
            has_null = true;
            continue;
        };
        if arg0.compare(&evaled_arg) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over DATETIME / DATE / TIMESTAMP: the hash set holds the core time (without type and
/// fsp), the comparison is `Time.Compare`.
// go: builtinInTimeSig.evalInt L1
// go: builtinInTimeSig.Clone L2 (BuiltinFunc::clone_from_base: nonConstArgsIdx and hasNull copied, the hash set shared through its Arc)
// go: builtinInTimeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn in_time(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.time(ctx, 0)? else {
        return Ok(None);
    };
    let fields = in_fields(f);
    if fields.has_hash_set()
        && let Some(InHashSet::Time(s)) = fields.hash_set
        && s.contains(&arg0.core_time().0)
    {
        return Ok(Some(1));
    }
    let mut has_null = fields.has_null;
    for i in row_args(&fields, f.args.len()) {
        let Some(evaled_arg) = args.time(ctx, i)? else {
            has_null = true;
            continue;
        };
        if arg0.compare(&evaled_arg) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over TIME: the hash set holds the nanoseconds.
// go: builtinInDurationSig.evalInt L1
// go: builtinInDurationSig.Clone L2 (BuiltinFunc::clone_from_base: nonConstArgsIdx and hasNull copied, the hash set shared through its Arc)
// go: builtinInDurationSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn in_duration(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.duration(ctx, 0)? else {
        return Ok(None);
    };
    let fields = in_fields(f);
    if fields.has_hash_set()
        && let Some(InHashSet::Duration(s)) = fields.hash_set
        && s.contains(&arg0.duration)
    {
        return Ok(Some(1));
    }
    let mut has_null = fields.has_null;
    for i in row_args(&fields, f.args.len()) {
        let Some(evaled_arg) = args.duration(ctx, i)? else {
            has_null = true;
            continue;
        };
        if arg0.compare(evaled_arg) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over JSON: linear scan via `CompareBinaryJSON` (no constant hash set in Go).
// go: builtinInJSONSig.evalInt L1
// go: builtinInJSONSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinInJSONSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(Json))]
pub fn in_json(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.json(ctx, 0)?.map(|j| j.into_owned()) else {
        return Ok(None);
    };
    let mut has_null = false;
    for i in 1..f.args.len() {
        let Some(evaled_arg) = args.json(ctx, i)? else {
            has_null = true;
            continue;
        };
        if compare_binary_json(evaled_arg.as_ref(), arg0.as_ref()) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

/// `IN` over `VECTOR(FLOAT32)`: linear scan via `VectorFloat32::compare` (`novec`, `pbCode = 0`).
// go: builtinInVectorFloat32Sig.evalInt L1
// go: builtinInVectorFloat32Sig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
#[eval_fn(Int, lazy, novec)]
pub fn in_vector_float32(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(arg0) = args.vector_float32(ctx, 0)?.map(|v| v.clone()) else {
        return Ok(None);
    };
    let mut has_null = false;
    for i in 1..f.args.len() {
        let Some(evaled_arg) = args.vector_float32(ctx, i)? else {
            has_null = true;
            continue;
        };
        if arg0.compare(&evaled_arg) == 0 {
            return Ok(Some(1));
        }
    }
    Ok(if has_null { None } else { Some(0) })
}

// ---------------------------------------------------------------- vector versions

/// The evaluation type of the arguments of an IN signature (each `builtinIn*Sig` type has its
/// own `vecEvalInt`; here they share one function).
// glue: dispatch of the seven vectorized builtinIn*Sig.vecEvalInt methods
fn in_sig_arg_type(sig: &SigDesc) -> EvalType {
    if std::ptr::eq(sig, &builtinInIntSig) {
        ETInt
    } else if std::ptr::eq(sig, &builtinInStringSig) {
        ETString
    } else if std::ptr::eq(sig, &builtinInRealSig) {
        ETReal
    } else if std::ptr::eq(sig, &builtinInDecimalSig) {
        ETDecimal
    } else if std::ptr::eq(sig, &builtinInTimeSig) {
        ETDatetime
    } else if std::ptr::eq(sig, &builtinInDurationSig) {
        ETDuration
    } else if std::ptr::eq(sig, &builtinInJSONSig) {
        ETJson
    } else {
        // Only the seven vectorized IN descriptors name `in_vec_eval_int`.
        unreachable!("{} is not a vectorized IN signature", sig.name)
    }
}

/// The vector versions of the seven vectorized IN signatures (`ArgsFallback::OwnArgs`), as Go's
/// generated `vecEvalInt`: `args[0]` is evaluated as a column; when the hash set is not empty each
/// non-NULL row is looked up in it first, and only the non-constant arguments are evaluated
/// afterwards, else every argument of `args[1:]`; each of them is evaluated as a whole column
/// (an error of any row is returned, also for rows already decided), and compared on the rows
/// not decided yet. A row stays NULL when it is not found and `args[0]`, one of the compared
/// arguments, or a kept NULL constant (`hasNull`) is NULL on it.
///
/// Where Go's vector version differs from its row version (D08.1 spec §3.4 (c); spec §3):
/// it evaluates every compared argument on every row (the row version stops at the first
/// match), the decimal version computes the hash key of `args[0]` only when the hash set is
/// not empty, and the real version compares with `cmp.Compare` (a NaN equals a NaN).
// go: builtinInIntSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
// go: builtinInStringSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
// go: builtinInRealSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
// go: builtinInDecimalSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
// go: builtinInTimeSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
// go: builtinInDurationSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
// go: builtinInJSONSig.vecEvalInt L2 (OwnArgs: the arguments are RPN sub-programs evaluated as Go's vector version evaluates them)
fn in_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf0 = rt::empty_column();
    eval_arg(0, &mut buf0)?;
    let mut buf1 = rt::empty_column();

    let mut r64s = vec![0i64; n];
    // result.ResizeInt64(n, true): every row starts NULL.
    let mut nulls = vec![true; n];
    let fields = in_fields(b);
    let mut has_null = vec![fields.has_null; n];
    let et0 = in_sig_arg_type(b.sig);
    let is_unsigned0 = has_unsigned_flag(b.args[0].get_type(ctx).get_flag());
    let collation = b.collation_info.charset_and_collation().1;
    let collator = collate::get_collator(collation);
    let args: Vec<usize> = if fields.has_hash_set() {
        let set = fields.hash_set.expect("non-empty hash set");
        for i in 0..n {
            if buf0.is_null(i) {
                has_null[i] = true;
                continue;
            }
            let found = match set {
                InHashSet::Int(m) => {
                    let arg0 = buf0.get_int64(i);
                    match m.get(&arg0) {
                        Some(&is_unsigned) => {
                            (is_unsigned0 && is_unsigned)
                                || (!is_unsigned0 && !is_unsigned)
                                || arg0 >= 0
                        }
                        None => false,
                    }
                }
                InHashSet::String(s) => s.contains(&collator.key(buf0.get_string(i))),
                InHashSet::Real(s) => float64_set_exist(s, buf0.get_float64(i)),
                InHashSet::Decimal(s) => {
                    let (key, err) = buf0.get_decimal(i).to_hash_key();
                    err?;
                    s.contains(&key)
                }
                InHashSet::Time(s) => s.contains(&buf0.get_time(i).core_time().0),
                InHashSet::Duration(s) => s.contains(&buf0.get_duration(i, 0).duration),
            };
            if found {
                r64s[i] = 1;
                nulls[i] = false;
            }
        }
        fields.non_const_args_idx.to_vec()
    } else {
        (1..b.args.len()).collect()
    };

    for j in args {
        eval_arg(j, &mut buf1)?;
        let is_unsigned = has_unsigned_flag(b.args[j].get_type(ctx).get_flag());
        for i in 0..n {
            if r64s[i] != 0 {
                continue;
            }
            // buf1.MergeNulls(buf0) (the string version tests both columns).
            if buf1.is_null(i) || buf0.is_null(i) {
                has_null[i] = true;
                continue;
            }
            let equal = match et0 {
                ETInt => {
                    let (arg0, arg1) = (buf0.get_int64(i), buf1.get_int64(i));
                    match (is_unsigned0, is_unsigned) {
                        (true, true) | (false, false) => arg1 == arg0,
                        (false, true) => arg0 >= 0 && arg1 == arg0,
                        (true, false) => arg1 >= 0 && arg1 == arg0,
                    }
                }
                ETString => compare_string(buf0.get_string(i), buf1.get_string(i), collation) == 0,
                ETReal => compare(buf0.get_float64(i), buf1.get_float64(i)) == 0,
                ETDecimal => buf0.get_decimal(i).compare(&buf1.get_decimal(i)) == 0,
                ETDatetime => buf0.get_time(i).compare(&buf1.get_time(i)) == 0,
                ETJson => compare_binary_json(buf0.get_json(i), buf1.get_json(i)) == 0,
                _ => {
                    let (a, c) = (buf0.get_duration(i, 0), buf1.get_duration(i, 0));
                    a.duration.cmp(&c.duration) == std::cmp::Ordering::Equal
                }
            };
            if equal {
                nulls[i] = false;
                r64s[i] = 1;
            }
        }
    }
    let mut out = rt::IntOut::new(result, n, &[]);
    for i in 0..n {
        // if result.IsNull(i) { result.SetNull(i, hasNull[i]) }
        if nulls[i] && has_null[i] {
            out.set_null(i);
        } else {
            out.set(i, r64s[i]);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- signature descriptors

macro_rules! in_sig {
    ($name:ident, $pb:expr, $drivers:ident) => {
        #[doc = concat!("`", stringify!($name), "`.")]
        pub static $name: SigDesc = SigDesc {
            name: stringify!($name),
            pb_code: $pb,
            vectorized: true,
            drivers: $drivers,
            args_fallback: crate::eval::ArgsFallback::OwnArgs(in_vec_eval_int),
        };
    };
}

// go-tipb ScalarFuncSig_In*.
in_sig!(builtinInIntSig, 4001, IN_INT);
in_sig!(builtinInRealSig, 4002, IN_REAL);
in_sig!(builtinInDecimalSig, 4003, IN_DECIMAL);
in_sig!(builtinInStringSig, 4004, IN_STRING);
in_sig!(builtinInTimeSig, 4005, IN_TIME);
in_sig!(builtinInDurationSig, 4006, IN_DURATION);
in_sig!(builtinInJSONSig, 4007, IN_JSON);

/// `builtinInVectorFloat32Sig` (`pbCode = 0`, `novec`).
pub static builtinInVectorFloat32Sig: SigDesc = SigDesc {
    name: "builtinInVectorFloat32Sig",
    pb_code: 0,
    vectorized: false,
    drivers: IN_VECTOR_FLOAT32,
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------- rowFunctionClass (#882)

/// `rowFunctionClass` (`ast.RowFunc`, minArgs = 2, maxArgs = -1).
pub struct RowFunctionClass {
    base: BaseFunctionClass,
}

/// `funcs[ast.RowFunc]`.
pub static ROW_CLASS: RowFunctionClass = RowFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RowFunc,
        min_args: 2,
        max_args: -1,
    },
};

impl FunctionClass for RowFunctionClass {
    // go: rowFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let ectx = ctx.get_eval_ctx();
        let arg_tps: Vec<EvalType> = args
            .iter()
            .map(|a| a.get_type(&*ectx).eval_type())
            .collect();
        drop(ectx);
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        Ok(bf.with_sig(&builtinRowSig))
    }
}

/// evalString rowFunc should always be flattened in expression rewrite phrase.
// go: builtinRowSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinRowSig.evalString L1
// go: builtinRowSig.vectorized L2 (SigDesc.vectorized)
fn row_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    panic!("builtinRowSig.evalString() should never be called.");
}

/// `SigDrivers::String.vec` slot; vector evaluation goes through
/// `ArgsFallback::OwnArgs(row_vec_eval_string)` so child arguments are never pre-evaluated.
// glue: SigDrivers::String requires a VecFn; builtinRowSig dispatches via OwnArgs
fn row_vec_unreachable(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    panic!("builtinRowSig.vecEvalString() should never be called.");
}

/// `builtinRowSig.vecEvalString`: panics immediately without evaluating children or
/// checking row count (including on 0-row chunks), matching Go's `EvalExpr`.
// go: builtinRowSig.vecEvalString L2 (OwnArgs: skips RPN child pre-evaluation, matching Go)
fn row_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    _input: &Chunk,
    _result: &mut Column,
) -> Result<(), Error> {
    panic!("builtinRowSig.vecEvalString() should never be called.");
}

/// `builtinRowSig`.
pub static builtinRowSig: SigDesc = SigDesc {
    name: "builtinRowSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::String {
        row: row_eval_string,
        vec: row_vec_unreachable,
        args: &[],
    },
    args_fallback: crate::eval::ArgsFallback::OwnArgs(row_vec_eval_string),
};

// ---------------------------------------------------------------- setVarFunctionClass (user variables, D08.9)

/// `setVarFunctionClass` (`ast.SetVar`, minArgs = 2, maxArgs = 2).
pub struct SetVarFunctionClass {
    base: BaseFunctionClass,
}

/// `funcs[ast.SetVar]`.
pub static SET_VAR_CLASS: SetVarFunctionClass = SetVarFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SetVar,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for SetVarFunctionClass {
    // go: setVarFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let ectx = ctx.get_eval_ctx();
        let arg1_tp = args[1].get_type(&*ectx);
        let mut arg_tp = arg1_tp.eval_type();
        let arg1_flen = arg1_tp.get_flen();
        drop(ectx);
        if matches!(arg_tp, ETTimestamp | ETDuration | ETJson) {
            arg_tp = ETString;
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            arg_tp,
            &[ETString, arg_tp],
        )?;
        Arc::make_mut(&mut bf.tp).set_flen_under_limit(arg1_flen);
        let sig: &'static SigDesc = match arg_tp {
            ETString => &builtinSetStringVarSig,
            ETReal => &builtinSetRealVarSig,
            ETDecimal => &builtinSetDecimalVarSig,
            ETInt => &builtinSetIntVarSig,
            ETDatetime => &builtinSetTimeVarSig,
            _ => {
                return Err(tidb_base::errors::new(format!(
                    "unexpected types.EvalType {arg_tp:?}"
                )));
            }
        };
        Ok(bf.with_sig(sig))
    }
}

// glue: helper converting raw variable name bytes to Go strings.ToLower
#[inline]
fn lower_var_name(raw: &[u8]) -> String {
    tidb_base::gostd::to_lower(&String::from_utf8_lossy(raw))
}

// go: builtinSetStringVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinSetStringVarSig.evalString L1
fn set_string_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let datum = b.args[1].eval(ctx, st, row)?;
    if datum.is_null() {
        return Ok(None);
    }
    let res = datum.to_string()?;
    let var_name = String::from_utf8_lossy(&var_name_bytes);
    session_vars.set_string_user_var(&var_name, &res, datum.collation());
    Ok(Some(res))
}

// go: builtinSetStringVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinSetStringVarSig.vecEvalString L1
fn set_string_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let (buf0, buf1) = (args[0], args[1]);
    result.reserve_string(n);
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let (_, collation) = session_vars.get_charset_info();
    let user_vars = session_vars.user_vars();
    for i in 0..n {
        if buf0.is_null(i) || buf1.is_null(i) {
            result.append_null();
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        let res = buf1.get_string(i);
        user_vars.set_user_var_val(
            &var_name,
            tidb_types::datum::new_collation_string_datum(res.to_vec(), collation.clone()),
        );
        result.append_string(res);
    }
    Ok(())
}

/// `builtinSetStringVarSig`.
pub static builtinSetStringVarSig: SigDesc = SigDesc {
    name: "builtinSetStringVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::String {
        row: set_string_var_eval,
        vec: set_string_var_vec,
        args: &[ETString, ETString],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinSetRealVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinSetRealVarSig.evalReal L1
fn set_real_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<f64>, Error> {
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let datum = b.args[1].eval(ctx, st, row)?;
    if datum.is_null() {
        return Ok(None);
    }
    let res = datum.get_float64();
    let var_name = lower_var_name(&var_name_bytes);
    session_vars.user_vars().set_user_var_val(&var_name, datum);
    Ok(Some(res))
}

// go: builtinSetRealVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinSetRealVarSig.vecEvalReal L1
fn set_real_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let (buf0, buf1) = (args[0], args[1]);
    result.resize_float64(n, false);
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let user_vars = session_vars.user_vars();
    let mut out = rt::RealOut::new(result, n, &[]);
    for i in 0..n {
        if buf0.is_null(i) || buf1.is_null(i) {
            out.set_null(i);
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        let res = buf1.get_float64(i);
        user_vars.set_user_var_val(&var_name, tidb_types::datum::new_float64_datum(res));
        out.set(i, res);
    }
    Ok(())
}

/// `builtinSetRealVarSig`.
pub static builtinSetRealVarSig: SigDesc = SigDesc {
    name: "builtinSetRealVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::Real {
        row: set_real_var_eval,
        vec: set_real_var_vec,
        args: &[ETString, ETReal],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinSetDecimalVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinSetDecimalVarSig.evalDecimal L1
fn set_decimal_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<tidb_types::mydecimal::MyDecimal>, Error> {
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let datum = b.args[1].eval(ctx, st, row)?;
    if datum.is_null() {
        return Ok(None);
    }
    let res = *datum.get_mysql_decimal();
    let var_name = lower_var_name(&var_name_bytes);
    session_vars.user_vars().set_user_var_val(&var_name, datum);
    Ok(Some(res))
}

// go: builtinSetDecimalVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinSetDecimalVarSig.vecEvalDecimal L1
fn set_decimal_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let (buf0, buf1) = (args[0], args[1]);
    result.resize_decimal(n, false);
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let user_vars = session_vars.user_vars();
    let mut out = rt::DecimalOut::new(result, n, &[]);
    for i in 0..n {
        if buf0.is_null(i) || buf1.is_null(i) {
            out.set_null(i);
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        let res = buf1.get_decimal(i);
        user_vars.set_user_var_val(&var_name, tidb_types::datum::new_decimal_datum(res));
        out.set(i, res);
    }
    Ok(())
}

/// `builtinSetDecimalVarSig`.
pub static builtinSetDecimalVarSig: SigDesc = SigDesc {
    name: "builtinSetDecimalVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::Decimal {
        row: set_decimal_var_eval,
        vec: set_decimal_var_vec,
        args: &[ETString, ETDecimal],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinSetIntVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinSetIntVarSig.evalInt L1
fn set_int_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let datum = b.args[1].eval(ctx, st, row)?;
    if datum.is_null() {
        return Ok(None);
    }
    let res = datum.get_int64();
    let var_name = lower_var_name(&var_name_bytes);
    session_vars.user_vars().set_user_var_val(&var_name, datum);
    Ok(Some(res))
}

// go: builtinSetIntVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinSetIntVarSig.vecEvalInt L1
fn set_int_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let (buf0, buf1) = (args[0], args[1]);
    result.resize_int64(n, false);
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let user_vars = session_vars.user_vars();
    let mut out = rt::IntOut::new(result, n, &[]);
    for i in 0..n {
        if buf0.is_null(i) || buf1.is_null(i) {
            out.set_null(i);
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        let res = buf1.get_int64(i);
        user_vars.set_user_var_val(&var_name, tidb_types::datum::new_int_datum(res));
        out.set(i, res);
    }
    Ok(())
}

/// `builtinSetIntVarSig`.
pub static builtinSetIntVarSig: SigDesc = SigDesc {
    name: "builtinSetIntVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::Int {
        row: set_int_var_eval,
        vec: set_int_var_vec,
        args: &[ETString, ETInt],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinSetTimeVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinSetTimeVarSig.evalTime L1
fn set_time_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<tidb_types::time::Time>, Error> {
    let session_vars = tidb_sessionctx::expropt::SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let datum = match b.args[1].eval(ctx, st, row) {
        Ok(d) => d,
        Err(err) => {
            crate::errors::handle_invalid_time_error(ctx, err)?;
            return Ok(None);
        }
    };
    if datum.is_null() {
        return Ok(None);
    }
    let res = datum.get_mysql_time();
    let var_name = lower_var_name(&var_name_bytes);
    session_vars.user_vars().set_user_var_val(&var_name, datum);
    Ok(Some(res))
}

// glue: unused vec slot for non-vectorized Time user-var signatures (Go vectorized() == false)
fn time_var_vec_unimplemented(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _result: &mut Column,
) -> Result<(), Error> {
    Err(crate::eval::base_vec_eval_error(ETDatetime))
}

/// `builtinSetTimeVarSig` (not vectorized in Go).
pub static builtinSetTimeVarSig: SigDesc = SigDesc {
    name: "builtinSetTimeVarSig",
    pb_code: 0,
    vectorized: false,
    drivers: crate::eval::SigDrivers::Time {
        row: set_time_var_eval,
        vec: time_var_vec_unimplemented,
        args: &[ETString, ETDatetime],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------- GetVar family (user variables, D08.9)

struct GetVarFunctionClass {
    base: BaseFunctionClass,
    tp: tidb_types::etc::FieldType,
}

impl GetVarFunctionClass {
    // glue: constructor of embedded getVarFunctionClass
    fn new(tp: tidb_types::etc::FieldType) -> Self {
        Self {
            base: BaseFunctionClass {
                func_name: ast::GetVar,
                min_args: 1,
                max_args: 1,
            },
            tp,
        }
    }
}

/// `getStringVarFunctionClass`.
struct GetStringVarFunctionClass(GetVarFunctionClass);

impl GetStringVarFunctionClass {
    // go: getStringVarFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.base.func_name, args, ETString, &[ETString])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(self.0.tp.get_flen());
        if !self.0.tp.get_charset().is_empty() {
            tp.set_charset(self.0.tp.get_charset());
            tp.set_collate(self.0.tp.get_collate());
        }
        Ok(bf.with_sig(&builtinGetStringVarSig))
    }
}

/// `getIntVarFunctionClass`.
struct GetIntVarFunctionClass(GetVarFunctionClass);

impl GetIntVarFunctionClass {
    // go: getIntVarFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.base.func_name, args, ETInt, &[ETString])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(self.0.tp.get_flen());
        tp.set_flag(self.0.tp.get_flag());
        Ok(bf.with_sig(&builtinGetIntVarSig))
    }
}

/// `getRealVarFunctionClass`.
struct GetRealVarFunctionClass(GetVarFunctionClass);

impl GetRealVarFunctionClass {
    // go: getRealVarFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.base.func_name, args, ETReal, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(self.0.tp.get_flen());
        Ok(bf.with_sig(&builtinGetRealVarSig))
    }
}

/// `getDecimalVarFunctionClass`.
struct GetDecimalVarFunctionClass(GetVarFunctionClass);

impl GetDecimalVarFunctionClass {
    // go: getDecimalVarFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.0.base.func_name,
            args,
            ETDecimal,
            &[ETString],
        )?;
        Arc::make_mut(&mut bf.tp).set_flen_under_limit(self.0.tp.get_flen());
        Ok(bf.with_sig(&builtinGetDecimalVarSig))
    }
}

/// `getTimeVarFunctionClass`.
struct GetTimeVarFunctionClass(GetVarFunctionClass);

impl GetTimeVarFunctionClass {
    // go: getTimeVarFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.0.base.func_name,
            args,
            ETDatetime,
            &[ETString],
        )?;
        if self.0.tp.get_type() == mysql::TypeDatetime {
            let mut fsp = self.0.tp.get_flen() - mysql::MaxDatetimeWidthNoFsp;
            if fsp > 0 {
                fsp -= 1;
            }
            bf.set_decimal_and_flen_for_datetime(fsp as i32);
        } else {
            bf.set_decimal_and_flen_for_date();
        }
        Ok(bf.with_sig(&builtinGetTimeVarSig))
    }
}

/// BuildGetVarFunction builds a GetVar ScalarFunction from the Expression.
// go: BuildGetVarFunction L1
pub fn build_get_var_function(
    ctx: &dyn BuildContext,
    expr: ExprRef,
    mut ret_type: tidb_types::etc::FieldType,
) -> Result<ExprRef, Error> {
    let args = vec![expr];
    let mut f = match ret_type.eval_type() {
        ETInt => GetIntVarFunctionClass(GetVarFunctionClass::new(ret_type.clone()))
            .get_function(ctx, args)?,
        ETDecimal => GetDecimalVarFunctionClass(GetVarFunctionClass::new(ret_type.clone()))
            .get_function(ctx, args)?,
        ETReal => GetRealVarFunctionClass(GetVarFunctionClass::new(ret_type.clone()))
            .get_function(ctx, args)?,
        ETDatetime => GetTimeVarFunctionClass(GetVarFunctionClass::new(ret_type.clone()))
            .get_function(ctx, args)?,
        _ => GetStringVarFunctionClass(GetVarFunctionClass::new(ret_type.clone()))
            .get_function(ctx, args)?,
    };
    let builtin_ret_tp = f.get_ret_tp();
    if builtin_ret_tp.get_type() != mysql::TypeUnspecified
        || ret_type.get_type() == mysql::TypeUnspecified
    {
        ret_type = builtin_ret_tp.clone();
    }
    let sf = crate::scalar_function::ScalarFunction::new(ast::GetVar, ret_type, f);
    Ok(convert_readonly_var_to_const(ctx, sf))
}

/// convertReadonlyVarToConst tries to convert the readonly user variables to constants.
// go: convertReadonlyVarToConst L1
fn convert_readonly_var_to_const(
    ctx: &dyn BuildContext,
    get_var: crate::scalar_function::ScalarFunction,
) -> ExprRef {
    let Some(Expr::Constant(arg0)) = get_var.get_args().first().map(|e| e.as_ref()) else {
        return Arc::new(Expr::ScalarFunction(get_var));
    };
    if arg0.deferred_expr.is_some() {
        return Arc::new(Expr::ScalarFunction(get_var));
    }
    let var_name = String::from_utf8_lossy(arg0.value.get_bytes()).into_owned();
    if !ctx.is_readonly_user_var(&var_name) {
        return Arc::new(Expr::ScalarFunction(get_var));
    }
    let ret_type = get_var.ret_type().clone();
    let sf_expr: ExprRef = Arc::new(Expr::ScalarFunction(get_var));
    let ectx = ctx.get_eval_ctx();
    let mut v = match sf_expr.eval(&*ectx, &EvalState::default(), Row::default()) {
        Ok(v) => v,
        Err(_) => return sf_expr,
    };
    if let Some(d) = ectx.get_user_vars_reader().get_user_var_val(&var_name)
        && d.kind() == tidb_types::datum::KindBinaryLiteral
    {
        let bytes = v.get_bytes().to_vec();
        v.set_binary_literal(tidb_types::binary_literal::BinaryLiteral(bytes));
    }
    Arc::new(Expr::Constant(crate::constant::Constant::new(v, ret_type)))
}

// go: builtinGetStringVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinGetStringVarSig.evalString L1
fn get_string_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let var_name = lower_var_name(&var_name_bytes);
    if let Some(v) = ctx.get_user_vars_reader().get_user_var_val(&var_name) {
        let res = v.to_string()?;
        return Ok(Some(res));
    }
    Ok(None)
}

// go: builtinGetStringVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinGetStringVarSig.vecEvalString L1
fn get_string_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let buf0 = args[0];
    result.reserve_string(n);
    let user_vars = ctx.get_user_vars_reader();
    for i in 0..n {
        if buf0.is_null(i) {
            result.append_null();
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        if let Some(v) = user_vars.get_user_var_val(&var_name) {
            let res = v.to_string()?;
            result.append_string(&res);
            continue;
        }
        result.append_null();
    }
    Ok(())
}

/// `builtinGetStringVarSig`.
pub static builtinGetStringVarSig: SigDesc = SigDesc {
    name: "builtinGetStringVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::String {
        row: get_string_var_eval,
        vec: get_string_var_vec,
        args: &[ETString],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinGetIntVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinGetIntVarSig.evalInt L1
fn get_int_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let var_name = lower_var_name(&var_name_bytes);
    if let Some(v) = ctx.get_user_vars_reader().get_user_var_val(&var_name) {
        return Ok(Some(v.get_int64()));
    }
    Ok(None)
}

// go: builtinGetIntVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinGetIntVarSig.vecEvalInt L1
fn get_int_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let buf0 = args[0];
    let user_vars = ctx.get_user_vars_reader();
    let mut out = rt::IntOut::new(result, n, &[buf0]);
    for i in 0..n {
        if out.is_null(i) {
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        if let Some(v) = user_vars.get_user_var_val(&var_name) {
            out.set(i, v.get_int64());
            continue;
        }
        out.set_null(i);
    }
    Ok(())
}

/// `builtinGetIntVarSig`.
pub static builtinGetIntVarSig: SigDesc = SigDesc {
    name: "builtinGetIntVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::Int {
        row: get_int_var_eval,
        vec: get_int_var_vec,
        args: &[ETString],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinGetRealVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinGetRealVarSig.evalReal L1
fn get_real_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<f64>, Error> {
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let var_name = lower_var_name(&var_name_bytes);
    if let Some(v) = ctx.get_user_vars_reader().get_user_var_val(&var_name) {
        let (d, err) = v.to_float64(&ctx.type_ctx());
        err?;
        return Ok(Some(d));
    }
    Ok(None)
}

// go: builtinGetRealVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinGetRealVarSig.vecEvalReal L1
fn get_real_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let buf0 = args[0];
    let user_vars = ctx.get_user_vars_reader();
    let tc = ctx.type_ctx();
    let mut out = rt::RealOut::new(result, n, &[buf0]);
    for i in 0..n {
        if out.is_null(i) {
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        if let Some(v) = user_vars.get_user_var_val(&var_name) {
            let (d, err) = v.to_float64(&tc);
            err?;
            out.set(i, d);
            continue;
        }
        out.set_null(i);
    }
    Ok(())
}

/// `builtinGetRealVarSig`.
pub static builtinGetRealVarSig: SigDesc = SigDesc {
    name: "builtinGetRealVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::Real {
        row: get_real_var_eval,
        vec: get_real_var_vec,
        args: &[ETString],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinGetDecimalVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinGetDecimalVarSig.evalDecimal L1
fn get_decimal_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<tidb_types::mydecimal::MyDecimal>, Error> {
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let var_name = lower_var_name(&var_name_bytes);
    if let Some(v) = ctx.get_user_vars_reader().get_user_var_val(&var_name) {
        let (d, err) = v.to_decimal(&ctx.type_ctx());
        err?;
        return Ok(Some(d));
    }
    Ok(None)
}

// go: builtinGetDecimalVarSig.vectorized L2 (SigDesc.vectorized)
// go: builtinGetDecimalVarSig.vecEvalDecimal L1
fn get_decimal_var_vec(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    result: &mut Column,
) -> Result<(), Error> {
    let buf0 = args[0];
    let user_vars = ctx.get_user_vars_reader();
    let tc = ctx.type_ctx();
    let mut out = rt::DecimalOut::new(result, n, &[buf0]);
    for i in 0..n {
        if out.is_null(i) {
            continue;
        }
        let var_name = lower_var_name(buf0.get_string(i));
        if let Some(v) = user_vars.get_user_var_val(&var_name) {
            let (d, err) = v.to_decimal(&tc);
            err?;
            out.set(i, d);
            continue;
        }
        out.set_null(i);
    }
    Ok(())
}

/// `builtinGetDecimalVarSig`.
pub static builtinGetDecimalVarSig: SigDesc = SigDesc {
    name: "builtinGetDecimalVarSig",
    pb_code: 0,
    vectorized: true,
    drivers: crate::eval::SigDrivers::Decimal {
        row: get_decimal_var_eval,
        vec: get_decimal_var_vec,
        args: &[ETString],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// go: builtinGetTimeVarSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinGetTimeVarSig.evalTime L1
fn get_time_var_eval(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<tidb_types::time::Time>, Error> {
    let Some(var_name_bytes) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let var_name = lower_var_name(&var_name_bytes);
    if let Some(v) = ctx.get_user_vars_reader().get_user_var_val(&var_name) {
        return Ok(Some(v.get_mysql_time()));
    }
    Ok(None)
}

/// `builtinGetTimeVarSig` (not vectorized in Go).
pub static builtinGetTimeVarSig: SigDesc = SigDesc {
    name: "builtinGetTimeVarSig",
    pb_code: 0,
    vectorized: false,
    drivers: crate::eval::SigDrivers::Time {
        row: get_time_var_eval,
        vec: time_var_vec_unimplemented,
        args: &[ETString],
    },
    args_fallback: crate::eval::ArgsFallback::None,
};

// ---------------------------------------------------------------- valuesFunctionClass (MISC4)

/// `valuesFunctionClass` (`ast.Values`, minArgs = 0, maxArgs = 0; instantiated per column offset
/// via [`new_values_func`], not registered in `funcs`).
#[derive(Debug)]
pub struct ValuesFunctionClass {
    /// Embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
    /// Column offset into `SessionVars.CurrInsertValues`.
    pub offset: usize,
    /// Target column field type.
    pub tp: FieldType,
}

impl FunctionClass for ValuesFunctionClass {
    // go: valuesFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func(ctx, self.base.func_name, args, self.tp.clone())?;
        let sig: &'static SigDesc = match self.tp.eval_type() {
            ETInt => &builtinValuesIntSig,
            ETReal => &builtinValuesRealSig,
            ETDecimal => &builtinValuesDecimalSig,
            ETString => &builtinValuesStringSig,
            ETDatetime | ETTimestamp => &builtinValuesTimeSig,
            ETDuration => &builtinValuesDurationSig,
            ETJson => &builtinValuesJSONSig,
            ETVectorFloat32 => &builtinValuesVectorFloat32Sig,
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for VALUES()",
                    other.to_string()
                )));
            }
        };
        let mut bf = bf.with_sig(sig);
        bf.extra = SigExtra::Values {
            offset: self.offset,
        };
        Ok(bf)
    }
}

/// Builds a `VALUES(col)` `ScalarFunction` at column `offset` with return type `ret_tp`
/// (Go's `NewValuesFunc`, `expression.go:1128`).
// go: pkg/expression/expression.go NewValuesFunc L1
pub fn new_values_func(
    ctx: &dyn BuildContext,
    offset: usize,
    ret_tp: FieldType,
) -> Result<ScalarFunction, Error> {
    let fc = ValuesFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::Values,
            min_args: 0,
            max_args: 0,
        },
        offset,
        tp: ret_tp.clone(),
    };
    let bt = fc.get_function(ctx, Vec::new())?;
    Ok(ScalarFunction::new(ast::Values, ret_tp, bt))
}

// glue: extract column offset from SigExtra::Values
fn values_offset(f: &BuiltinFunc) -> usize {
    match f.extra {
        SigExtra::Values { offset } => offset,
        _ => unreachable!("values_offset called on non-VALUES signature"),
    }
}

// glue: shared CurrInsertValues lookup and bounds check for the eight builtinValues*Sig evals
fn check_curr_insert_row<'a>(
    row: Option<Row<'a>>,
    offset: usize,
) -> Result<Option<Row<'a>>, Error> {
    let Some(row) = row else {
        return Ok(None);
    };
    if row.is_empty() {
        return Ok(None);
    }
    if offset >= row.len() {
        return Err(Error::plain(format!(
            "Session current insert values len {} and column's offset {} don't match",
            row.len(),
            offset
        )));
    }
    if row.is_null(offset) {
        return Ok(None);
    }
    Ok(Some(row))
}

// go: builtinValuesIntSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesIntSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesIntSig.evalInt L1
// go: builtinValuesIntSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesIntSig.vecEvalInt L2 (novec: EvalExpr never calls vecEvalInt when vectorized() is false)
#[eval_fn(Int, lazy, novec)]
pub fn values_int(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    // For BinaryLiteral, see issue #15310
    let val = row.get_raw(offset);
    if val.len() > 8 {
        return Err(Error::plain("Session current insert values is too long"));
    }
    if val.len() < 8 {
        let binary = BinaryLiteral(val.to_vec());
        let (v, err) = binary.to_int(&ctx.type_ctx());
        err?;
        return Ok(Some(v as i64));
    }
    Ok(Some(row.get_int64(offset)))
}

// go: builtinValuesRealSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesRealSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesRealSig.evalReal L1
// go: builtinValuesRealSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesRealSig.vecEvalReal L2 (novec: EvalExpr never calls vecEvalReal when vectorized() is false)
#[eval_fn(Real, lazy, novec)]
pub fn values_real(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<f64>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    if f.tp.get_type() == mysql::TypeFloat {
        return Ok(Some(f64::from(row.get_float32(offset))));
    }
    Ok(Some(row.get_float64(offset)))
}

// go: builtinValuesDecimalSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesDecimalSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesDecimalSig.evalDecimal L1
// go: builtinValuesDecimalSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesDecimalSig.vecEvalDecimal L2 (novec: EvalExpr never calls vecEvalDecimal when vectorized() is false)
#[eval_fn(Decimal, lazy, novec)]
pub fn values_decimal(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<tidb_types::MyDecimal>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    Ok(Some(row.get_my_decimal(offset)))
}

// go: builtinValuesStringSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesStringSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesStringSig.evalString L1
// go: builtinValuesStringSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesStringSig.vecEvalString L2 (novec: EvalExpr never calls vecEvalString when vectorized() is false)
#[eval_fn(String, lazy, novec)]
pub fn values_string(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    // Specially handle the ENUM/SET/BIT input value.
    let ret_tp = &*f.tp;
    if ret_tp.hybrid() {
        let val = row.get_datum(offset, ret_tp);
        out.extend_from_slice(&val.to_string()?);
        return Ok(Some(()));
    }
    out.extend_from_slice(row.get_string(offset));
    Ok(Some(()))
}

// go: builtinValuesTimeSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesTimeSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesTimeSig.evalTime L1
// go: builtinValuesTimeSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesTimeSig.vecEvalTime L2 (novec: EvalExpr never calls vecEvalTime when vectorized() is false)
#[eval_fn(Time, lazy, novec)]
pub fn values_time(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<tidb_types::time::Time>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    Ok(Some(row.get_time(offset)))
}

// go: builtinValuesDurationSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesDurationSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesDurationSig.evalDuration L1
// go: builtinValuesDurationSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesDurationSig.vecEvalDuration L2 (novec: EvalExpr never calls vecEvalDuration when vectorized() is false)
#[eval_fn(Duration, lazy, novec)]
pub fn values_duration(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<tidb_types::time::Duration>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    Ok(Some(row.get_duration(offset, f.tp.get_decimal())))
}

// go: builtinValuesJSONSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesJSONSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesJSONSig.evalJSON L1
// go: builtinValuesJSONSig.vectorized L2 (SigDesc.vectorized = false)
// go: builtinValuesJSONSig.vecEvalJSON L2 (novec: EvalExpr never calls vecEvalJSON when vectorized() is false)
#[eval_fn(Json, lazy, novec)]
pub fn values_json(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<tidb_types::json::BinaryJSON<'static>>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    Ok(Some(row.get_json(offset).into_owned()))
}

// go: builtinValuesVectorFloat32Sig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Values { offset })
// go: builtinValuesVectorFloat32Sig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: builtinValuesVectorFloat32Sig.evalVectorFloat32 L1
#[eval_fn(VectorFloat32, lazy, novec)]
pub fn values_vector_float32(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<tidb_types::vector::VectorFloat32<'static>>, Error> {
    let session_vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let offset = values_offset(f);
    let Some(row) = check_curr_insert_row(session_vars.curr_insert_values(), offset)? else {
        return Ok(None);
    };
    Ok(Some(row.get_vector_float32(offset).clone()))
}

macro_rules! values_sig {
    ($name:ident, $drivers:ident) => {
        #[doc = concat!("`", stringify!($name), "` (`pbCode = 0`, `novec`, `OptPropSessionVars`).")]
        pub static $name: SigDesc = SigDesc {
            name: stringify!($name),
            pb_code: 0,
            vectorized: false,
            drivers: $drivers,
            args_fallback: crate::eval::ArgsFallback::None,
        };
    };
}

values_sig!(builtinValuesIntSig, VALUES_INT);
values_sig!(builtinValuesRealSig, VALUES_REAL);
values_sig!(builtinValuesDecimalSig, VALUES_DECIMAL);
values_sig!(builtinValuesStringSig, VALUES_STRING);
values_sig!(builtinValuesTimeSig, VALUES_TIME);
values_sig!(builtinValuesDurationSig, VALUES_DURATION);
values_sig!(builtinValuesJSONSig, VALUES_JSON);
values_sig!(builtinValuesVectorFloat32Sig, VALUES_VECTOR_FLOAT32);

// ---------------------------------------------------------------- bitCountFunctionClass (MISC4)

/// `bitCountFunctionClass` (`ast.BitCount`, minArgs = 1, maxArgs = 1).
#[derive(Debug)]
pub struct BitCountFunctionClass {
    /// Embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `funcs[ast.BitCount]`.
pub static BIT_COUNT_CLASS: BitCountFunctionClass = BitCountFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::BitCount,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for BitCountFunctionClass {
    // go: bitCountFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETInt])?;
        Arc::make_mut(&mut bf.tp).set_flen(2);
        Ok(bf.with_sig(&builtinBitCountSig))
    }
}

/// Returns the number of bits that are set in `value`.
// go: bitCount L1
#[inline]
pub fn bit_count(value: i64) -> i64 {
    (value as u64).count_ones() as i64
}

/// `BIT_COUNT(N)`: catches `types.ErrOverflow` from argument evaluation and returns `64`.
// go: builtinBitCountSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinBitCountSig.evalInt L1
// go: builtinBitCountSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy)]
pub fn bit_count_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    match args.int(ctx, 0) {
        Ok(Some(n)) => Ok(Some(bit_count(n))),
        Ok(None) => Ok(None),
        Err(err) => {
            if ErrOverflow.equal(&err) {
                Ok(Some(64))
            } else {
                Err(err)
            }
        }
    }
}

/// Vectorized `BIT_COUNT(N)`: evaluates `args[0]` as an integer column, falling back to
/// row-by-row `evalInt` when `args[0]` returns `types.ErrOverflow` (matching Go).
// go: builtinBitCountSig.vecEvalInt L2 (OwnArgs: catches ErrOverflow from args[0] and falls back row-by-row)
fn bit_count_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    if let Err(err) = eval_arg(0, &mut buf) {
        if ErrOverflow.equal(&err) {
            let mut out = rt::IntOut::new(result, n, &[]);
            for i in 0..n {
                match b.eval_int(ctx, st, input.get_row(i))? {
                    Some(res) => out.set(i, res),
                    None => out.set_null(i),
                }
            }
            return Ok(());
        }
        return Err(err);
    }
    let mut out = rt::IntOut::new(result, n, &[&buf]);
    for i in 0..n {
        if out.is_null(i) {
            continue;
        }
        out.set(i, bit_count(buf.get_int64(i)));
    }
    Ok(())
}

/// `builtinBitCountSig` (`getFunction` leaves `pbCode = 0`; `distsql_builtin` maps `BitCount`).
pub static builtinBitCountSig: SigDesc = SigDesc {
    name: "builtinBitCountSig",
    pb_code: 0,
    vectorized: true,
    drivers: BIT_COUNT_EVAL,
    args_fallback: crate::eval::ArgsFallback::OwnArgs(bit_count_vec_eval_int),
};

// ---------------------------------------------------------------- getParamFunctionClass (MISC4)

/// `getParamFunctionClass` (`ast.GetParam`, minArgs = 1, maxArgs = 1).
#[derive(Debug)]
pub struct GetParamFunctionClass {
    /// Embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `funcs[ast.GetParam]`.
pub static GET_PARAM_CLASS: GetParamFunctionClass = GetParamFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::GetParam,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for GetParamFunctionClass {
    // go: getParamFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETInt])?;
        Arc::make_mut(&mut bf.tp).set_flen(mysql::MaxFieldVarCharLength);
        Ok(bf.with_sig(&builtinGetParamStringSig))
    }
}

/// `GETPARAM(idx)`: fetches prepared-statement parameter `idx` and converts it to string
/// (`ToString` errors yield `NULL` without error, matching Go).
// go: builtinGetParamStringSig.Clone L2 (BuiltinFunc::clone_from_base: no extra signature state)
// go: builtinGetParamStringSig.evalString L1
// go: builtinGetParamStringSig.vectorized L2 (SigDesc.vectorized)
// go: builtinGetParamStringSig.vecEvalString L2 (generated vector driver over ETInt arg column)
#[eval_fn(String)]
pub fn get_param_string(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    idx: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let v = ctx.get_param_value(idx)?;
    match v.to_string() {
        Ok(s) => {
            out.extend_from_slice(&s);
            Ok(Some(()))
        }
        Err(_) => Ok(None),
    }
}

/// `builtinGetParamStringSig` (`getFunction` leaves `pbCode = 0`; `distsql_builtin` maps `GetParamString`).
pub static builtinGetParamStringSig: SigDesc = SigDesc {
    name: "builtinGetParamStringSig",
    pb_code: 0,
    vectorized: true,
    drivers: GET_PARAM_STRING,
    args_fallback: crate::eval::ArgsFallback::None,
};
