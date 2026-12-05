//! go-file: pkg/expression/builtin_other.go
//! go-file: pkg/expression/builtin_other_vec_generated.go
//!
//! The `in` function class (block D08.9; work item "LIKE and IN expression functions",
//! specs/D08.9-misc-funcs/spec.md): `inFunctionClass` and the six signatures
//! `builtinIn{Int,String,Real,Decimal,Time,Duration}Sig`, with the hash set of their constant
//! arguments (`buildHashMapForConstArgs`) and their vector versions. IN over JSON and over
//! VECTOR (`builtinInJSONSig`, `builtinInVectorFloat32Sig`) is a boundary stub; the rest of
//! `builtin_other.go` (ROW, user variables, VALUES, BIT_COUNT, GET_LOCK, ...) is a later part
//! of D08.9.
#![allow(non_upper_case_globals)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::gostd::cmp::compare;
use tidb_base::mysql::{self, has_unsigned_flag};
use tidb_chunk::{Chunk, Column, Row};
use tidb_kv::set::Float64Key;
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, EvalType,
};
use tidb_types::collate;
use tidb_types::compare::compare_string;
use tidb_types::datum::KindInt64;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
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
        let sig: &'static SigDesc = match et0 {
            ETInt => &builtinInIntSig,
            ETString => &builtinInStringSig,
            ETReal => &builtinInRealSig,
            ETDecimal => &builtinInDecimalSig,
            ETDatetime | ETTimestamp => &builtinInTimeSig,
            ETDuration => &builtinInDurationSig,
            ETJson => return Err(builtin_in_json_sig()),
            ETVectorFloat32 => return Err(builtin_in_vector_float32_sig()),
            other => {
                return Err(Error::plain(format!(
                    "{} is not supported for IN()",
                    other.to_string()
                )));
            }
        };
        let mut bf = bf.with_sig(sig);
        build_hash_map_for_const_args(&mut bf, ctx, et0)?;
        Ok(bf)
    }
}

/// `builtinInJSONSig`: IN over JSON is not ported (the work item covers the six other
/// signatures; the JSON functions are block D08.10).
// glue: stub of builtinInJSONSig.evalInt, blocked-by:D08.9 (IN over JSON: the signature and its vector version are not ported)
fn builtin_in_json_sig() -> Error {
    blocked("D08.9", "IN over JSON values")
}

/// `builtinInVectorFloat32Sig`: IN over VECTOR is not ported.
// glue: stub of builtinInVectorFloat32Sig.evalInt, blocked-by:D08.9 (IN over VECTOR(FLOAT32): the signature is not ported)
fn builtin_in_vector_float32_sig() -> Error {
    blocked("D08.9", "IN over VECTOR values")
}

/// `buildHashMapForConstArgs` of the six signatures: the strict constants among `args[1:]`
/// go into the hash set (a duplicate value is dropped from `args`, so is every NULL but the
/// first, which sets `hasNull`); the other arguments stay, and their indices (in the
/// truncated `args`) are `nonConstArgsIdx`. The six Go methods differ only in how they
/// evaluate the constant and make its key. One deliberate difference from Go (ruling R53,
/// #765): an INT constant whose bits equal an earlier constant of the other signedness and
/// whose signed value is negative is a different number ([`in_int_constants_collide`]), so it
/// is kept as a compared argument instead of being pruned (spec §4 item 7).
// go: builtinInIntSig.buildHashMapForConstArgs L2 (one body for the six types; the key is the difference; ruling R53 keeps a different-signedness collision, #765)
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

    // The INT keys kept as compared arguments under ruling R53 (see below).
    let mut collided: HashSet<i64> = HashSet::new();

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
            InHashSet::Int(m) => match arg.eval_int(ectx, &st, row)? {
                None => None,
                Some(val) => {
                    let is_unsigned = has_unsigned_flag(arg.get_type(ectx).get_flag());
                    match m.entry(val) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert(is_unsigned);
                            Some(true)
                        }
                        // Ruling R53 (#765, the owner's decision): the same int64 bits with the
                        // other signedness and a negative signed value (-1 and
                        // 18446744073709551615) are two different numbers. Go prunes the
                        // second one as a duplicate, and its lookup then rejects it on the
                        // signedness check (wrong rows). It stays in `args` as a compared
                        // argument (`nonConstArgsIdx`) instead, once per value; every other
                        // duplicate is pruned as in Go. Such a list is never pushed down
                        // (`in_int_refuses_pushdown`): TiKV keys its set the same way.
                        std::collections::hash_map::Entry::Occupied(e)
                            if in_int_constants_collide(val, *e.get(), is_unsigned) =>
                        {
                            if collided.insert(val) {
                                b.args[unique_arg_count] = arg;
                                non_const_args_idx.push(unique_arg_count);
                                unique_arg_count += 1;
                            }
                            continue;
                        }
                        std::collections::hash_map::Entry::Occupied(_) => Some(false),
                    }
                }
            },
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

/// Ruling R53 (#765, the owner's decision), the shared part: two INT constants of an IN list
/// with the same int64 bits `bits` are different numbers when their signedness differs and the
/// signed reading is negative (-1 and 18446744073709551615). Go v8.5.8 and TiKV key their
/// constant sets by the bits alone and treat them as one; tidb-rs keeps both (pruning in
/// [`build_hash_map_for_const_args`]) and never pushes such a list down
/// ([`in_int_refuses_pushdown`]).
// glue: predicate of ruling R53, no Go counterpart (Go prunes on the bits alone, builtin_other.go:229)
pub fn in_int_constants_collide(bits: i64, a_unsigned: bool, b_unsigned: bool) -> bool {
    a_unsigned != b_unsigned && bits < 0
}

/// Ruling R53 (#765, the owner's decision): whether `IN` over INT (`builtinInIntSig`) must stay
/// in TiDB for every store type, because the store's own evaluation would give a wrong answer.
/// TiKV keys its constant set by the int64 bits as Go does (`impl_compare_in.rs`: the first
/// constant of a bit pattern wins, and the lookup then rejects a value of the other
/// signedness), so a pushed list of colliding constants misses rows. Two parts:
///
/// 1. Two strict constants among `args[1..]` collide ([`in_int_constants_collide`]): the same
///    predicate the hash set uses to keep the second one. A constant whose evaluation fails
///    counts as colliding, so the error surfaces in TiDB.
/// 2. Pushdown only: the list holds a parameter marker, and its constants and parameter
///    markers include both signed and unsigned INT types. The decision then depends only on
///    the types, which the plan cache matches (unsigned flag included), never on the values,
///    so a cached plan is right for every execution: `IN (?, ?)` with 5 and 3 and then with
///    18446744073709551615 and -1 (or the reverse) share the plan, and it evaluates in TiDB.
///
/// Every other `IN` list is pushed down exactly as in Go.
// glue: pushdown refusal of ruling R53, no Go counterpart (Go pushes builtinInIntSig to TiKV and TiFlash, infer_pushdown.go)
pub fn in_int_refuses_pushdown(ctx: &dyn EvalContext, sf: &ScalarFunction) -> bool {
    if !std::ptr::eq(sf.function.sig, &builtinInIntSig) {
        return false;
    }
    let list = &sf.get_args()[1..];
    let st = EvalState::new();
    let mut seen: HashMap<i64, bool> = HashMap::with_capacity(list.len());
    let (mut has_param, mut has_signed, mut has_unsigned) = (false, false, false);
    for arg in list {
        let Some(c) = arg.as_constant() else {
            continue;
        };
        let is_unsigned = has_unsigned_flag(arg.get_type(ctx).get_flag());
        has_param |= c.param_marker.is_some();
        has_unsigned |= is_unsigned;
        has_signed |= !is_unsigned;
        if arg.const_level() != ConstStrict {
            continue;
        }
        match arg.eval_int(ctx, &st, Row::default()) {
            Err(_) => return true,
            Ok(None) => {}
            Ok(Some(val)) => match seen.get(&val) {
                Some(&first) if in_int_constants_collide(val, first, is_unsigned) => return true,
                Some(_) => {}
                None => {
                    seen.insert(val, is_unsigned);
                }
            },
        }
    }
    has_param && has_signed && has_unsigned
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

// ---------------------------------------------------------------- vector versions

/// The evaluation type of the arguments of an IN signature (each `builtinIn*Sig` type has its
/// own `vecEvalInt`; here they share one function).
// glue: dispatch of the six generated builtinIn*Sig.vecEvalInt methods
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
    } else {
        // Only the six IN descriptors name `in_vec_eval_int` (built from the class or from pb).
        unreachable!("{} is not an IN signature", sig.name)
    }
}

/// The vector versions of the six signatures (`ArgsFallback::OwnArgs`), as Go's generated
/// `vecEvalInt`: `args[0]` is evaluated as a column; when the hash set is not empty each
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
