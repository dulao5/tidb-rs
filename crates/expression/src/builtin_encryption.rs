//! go-file: pkg/expression/builtin_encryption.go
//! go-file: pkg/expression/builtin_encryption_vec.go
//!
//! D08.9 encryption & hash built-in functions (`MISC3a`):
//! `DES_DECRYPT`, `DES_ENCRYPT`, `ENCRYPT`, `OLD_PASSWORD`, `PASSWORD`, `RANDOM_BYTES`,
//! `MD5`, `SHA1` / `SHA`, `SHA2`, `SM3`, and `VALIDATE_PASSWORD_STRENGTH`.
//!
//! Constitution Art. 9.3 rulings implemented here:
//! - `R85` (`#1150`): `builtinPasswordSig.vecEvalString` returns `NULL` (not empty string `""`)
//!   for `NULL` input, matching Go's own scalar `evalString`, constant folding, and MySQL.
//! - `R86` (`#1151`): `builtinValidatePasswordStrengthSig.vecEvalInt` enforces the
//!   `len([]rune(str)) < 4` guard and returns `0` (not `25`) when `validate_password.enable = ON`,
//!   matching Go's own scalar `evalInt`, constant folding, and MySQL.

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use md5::Md5;
use rand::RngCore as _;
use rand::rngs::OsRng;
use sha1::Sha1;
use sha2::{Digest as _, Sha224, Sha256, Sha384, Sha512};
use sm3::Sm3;
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd;
use tidb_base::mysql::PWDHashLen;
use tidb_chunk::{Chunk, Column};
use tidb_expression_macros::eval_fn;
use tidb_parser::ast::funcs as ast;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::{ETInt, ETString};
use tidb_sessionctx::expropt::{CurrentUserPropReader, SessionVarsPropReader};
use tidb_sessionctx::password_validation::{
    validate_dictionary_password, validate_password_low_policy, validate_password_medium_policy,
    validate_user_name_in_password,
};
use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
use tidb_sessionctx::variable::names::ValidatePasswordEnable;
use tidb_sessionctx::variable::varsutil::tidb_opt_on;
use tidb_types::errors::ErrOverflow;
use tidb_types::field_type::set_bin_chs_cln_flag;

use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::errors::{ErrFunctionNotExists, errDeprecatedSyntaxNoReplacement};
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigView, rt};
use crate::expression::{EvalState, ExprRef};

// Supported hash lengths of the SHA-2 family.
const SHA0: i64 = 0;
const SHA224: i64 = 224;
const SHA256: i64 = 256;
const SHA384: i64 = 384;
const SHA512: i64 = 512;

// glue: lowercase hex encoding helper for MD5/SHA1/SHA2/SM3 digests
fn write_hex_lower(bytes: &[u8], out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
}

/// MySQL 4.1+ `PASSWORD()` digest: `"*" + UPPER_HEX(SHA1(SHA1(pass)))` (`auth.EncodePasswordBytes`).
// glue: MySQL 4.1+ double-SHA1 password encoding helper (auth.EncodePasswordBytes; rank-8 sibling tidb-privilege cannot be imported)
fn write_mysql_password_bytes(pass: &[u8], out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let stage1 = Sha1::digest(pass);
    let stage2 = Sha1::digest(stage1);
    out.reserve(1 + stage2.len() * 2);
    out.push(b'*');
    for &b in stage2.as_slice() {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
}

// ---------------------------------------------------------------- DES_DECRYPT / DES_ENCRYPT / ENCRYPT / OLD_PASSWORD

/// `desDecryptFunctionClass`.
pub struct DesDecryptFunctionClass(pub BaseFunctionClass);

/// Static instance of `desDecryptFunctionClass`.
pub static DES_DECRYPT_CLASS: DesDecryptFunctionClass =
    DesDecryptFunctionClass(BaseFunctionClass {
        func_name: ast::DesDecrypt,
        min_args: 1,
        max_args: 2,
    });

impl FunctionClass for DesDecryptFunctionClass {
    // go: desDecryptFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("DES_DECRYPT")]))
    }
}

/// `desEncryptFunctionClass`.
pub struct DesEncryptFunctionClass(pub BaseFunctionClass);

/// Static instance of `desEncryptFunctionClass`.
pub static DES_ENCRYPT_CLASS: DesEncryptFunctionClass =
    DesEncryptFunctionClass(BaseFunctionClass {
        func_name: ast::DesEncrypt,
        min_args: 1,
        max_args: 2,
    });

impl FunctionClass for DesEncryptFunctionClass {
    // go: desEncryptFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("DES_ENCRYPT")]))
    }
}

/// `encryptFunctionClass`.
pub struct EncryptFunctionClass(pub BaseFunctionClass);

/// Static instance of `encryptFunctionClass`.
pub static ENCRYPT_CLASS: EncryptFunctionClass = EncryptFunctionClass(BaseFunctionClass {
    func_name: ast::Encrypt,
    min_args: 1,
    max_args: 2,
});

impl FunctionClass for EncryptFunctionClass {
    // go: encryptFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("ENCRYPT")]))
    }
}

/// `oldPasswordFunctionClass`.
pub struct OldPasswordFunctionClass(pub BaseFunctionClass);

/// Static instance of `oldPasswordFunctionClass`.
pub static OLD_PASSWORD_CLASS: OldPasswordFunctionClass =
    OldPasswordFunctionClass(BaseFunctionClass {
        func_name: ast::OldPassword,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for OldPasswordFunctionClass {
    // go: oldPasswordFunctionClass.getFunction L1
    fn get_function(
        &self,
        _ctx: &dyn BuildContext,
        _args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        Err(ErrFunctionNotExists
            .gen_with_stack_by_args(vec![Arg::from("FUNCTION"), Arg::from("OLD_PASSWORD")]))
    }
}

// ---------------------------------------------------------------- PASSWORD

/// `passwordFunctionClass`.
pub struct PasswordFunctionClass(pub BaseFunctionClass);

/// Static instance of `passwordFunctionClass`.
pub static PASSWORD_CLASS: PasswordFunctionClass = PasswordFunctionClass(BaseFunctionClass {
    func_name: ast::PasswordFunc,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for PasswordFunctionClass {
    // go: passwordFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(PWDHashLen + 1);
        Ok(bf.with_sig(&builtinPasswordSig))
    }
}

/// `builtinPasswordSig` (`ScalarFuncSig_Password` = 4505).
///
/// Ruling `R85` (`#1150`): returns `NULL` for `NULL` input in both scalar and vectorized
/// evaluation (Go v8.5.8 `vecEvalString` mistakenly calls `result.AppendString("")` on `NULL`,
/// diverging from Go's own scalar `evalString`, constant folding, and MySQL).
// go: builtinPasswordSig.evalString L1
// go: pkg/expression/builtin_encryption_vec.go builtinPasswordSig.vecEvalString L2 (R85 / #1150 fixes Go vec NULL->"" bug)
// go: builtinPasswordSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinPasswordSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn password_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    pass: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if pass.is_empty() {
        return Ok(Some(()));
    }
    let tc = type_ctx(ctx);
    tc.append_warning(
        errDeprecatedSyntaxNoReplacement
            .fast_gen_by_args(vec![Arg::from("PASSWORD"), Arg::from("")]),
    );
    write_mysql_password_bytes(pass, out);
    Ok(Some(()))
}

pub static builtinPasswordSig: SigDesc = SigDesc {
    name: "builtinPasswordSig",
    pb_code: 4505,
    vectorized: true,
    drivers: PASSWORD_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- RANDOM_BYTES

/// `randomBytesFunctionClass`.
pub struct RandomBytesFunctionClass(pub BaseFunctionClass);

/// Static instance of `randomBytesFunctionClass`.
pub static RANDOM_BYTES_CLASS: RandomBytesFunctionClass =
    RandomBytesFunctionClass(BaseFunctionClass {
        func_name: ast::RandomBytes,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for RandomBytesFunctionClass {
    // go: randomBytesFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETInt])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(1024);
        set_bin_chs_cln_flag(tp);
        Ok(bf.with_sig(&builtinRandomBytesSig))
    }
}

/// `builtinRandomBytesSig` (`ScalarFuncSig_RandomBytes` = 4506 via `distsql_builtin`,
/// `pb_code = 0` from `getFunction`).
// go: builtinRandomBytesSig.evalString L1
// go: pkg/expression/builtin_encryption_vec.go builtinRandomBytesSig.vecEvalString L1
// go: builtinRandomBytesSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinRandomBytesSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn random_bytes_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if !(1..=1024).contains(&val) {
        return Err(ErrOverflow
            .gen_with_stack_by_args(vec![Arg::from("length"), Arg::from("random_bytes")]));
    }
    let start = out.len();
    out.resize(start + val as usize, 0);
    OsRng
        .try_fill_bytes(&mut out[start..])
        .map_err(|_| Error::plain("fail to generate random bytes"))?;
    Ok(Some(()))
}

pub static builtinRandomBytesSig: SigDesc = SigDesc {
    name: "builtinRandomBytesSig",
    pb_code: 0,
    vectorized: true,
    drivers: RANDOM_BYTES_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- MD5

/// `md5FunctionClass`.
pub struct Md5FunctionClass(pub BaseFunctionClass);

/// Static instance of `md5FunctionClass`.
pub static MD5_CLASS: Md5FunctionClass = Md5FunctionClass(BaseFunctionClass {
    func_name: ast::MD5,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for Md5FunctionClass {
    // go: md5FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        let (charset, collate) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&charset);
        tp.set_collate(&collate);
        tp.set_flen(32);
        Ok(bf.with_sig(&builtinMD5Sig))
    }
}

/// `builtinMD5Sig` (`ScalarFuncSig_MD5` = 4504).
// go: builtinMD5Sig.evalString L1
// go: pkg/expression/builtin_encryption_vec.go builtinMD5Sig.vecEvalString L1
// go: builtinMD5Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinMD5Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn md5_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    arg: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let sum = Md5::digest(arg);
    write_hex_lower(sum.as_slice(), out);
    Ok(Some(()))
}

pub static builtinMD5Sig: SigDesc = SigDesc {
    name: "builtinMD5Sig",
    pb_code: 4504,
    vectorized: true,
    drivers: MD5_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SHA1 / SHA

/// `sha1FunctionClass` (registered for both `ast::SHA1` and `ast::SHA`).
pub struct Sha1FunctionClass(pub BaseFunctionClass);

/// Static instance for `SHA1`.
pub static SHA1_CLASS: Sha1FunctionClass = Sha1FunctionClass(BaseFunctionClass {
    func_name: ast::SHA1,
    min_args: 1,
    max_args: 1,
});

/// Static instance for `SHA` (preserves `func_name = ast::SHA` for ASCII repertoire in `collation.rs`).
pub static SHA_CLASS: Sha1FunctionClass = Sha1FunctionClass(BaseFunctionClass {
    func_name: ast::SHA,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for Sha1FunctionClass {
    // go: sha1FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        let (charset, collate) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&charset);
        tp.set_collate(&collate);
        tp.set_flen(40);
        Ok(bf.with_sig(&builtinSHA1Sig))
    }
}

/// `builtinSHA1Sig` (`ScalarFuncSig_SHA1` = 4507).
// go: builtinSHA1Sig.evalString L1
// go: pkg/expression/builtin_encryption_vec.go builtinSHA1Sig.vecEvalString L1
// go: builtinSHA1Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinSHA1Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn sha1_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    arg: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let sum = Sha1::digest(arg);
    write_hex_lower(sum.as_slice(), out);
    Ok(Some(()))
}

pub static builtinSHA1Sig: SigDesc = SigDesc {
    name: "builtinSHA1Sig",
    pb_code: 4507,
    vectorized: true,
    drivers: SHA1_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SHA2

/// `sha2FunctionClass`.
pub struct Sha2FunctionClass(pub BaseFunctionClass);

/// Static instance of `sha2FunctionClass`.
pub static SHA2_CLASS: Sha2FunctionClass = Sha2FunctionClass(BaseFunctionClass {
    func_name: ast::SHA2,
    min_args: 2,
    max_args: 2,
});

impl FunctionClass for Sha2FunctionClass {
    // go: sha2FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.0.func_name,
            args,
            ETString,
            &[ETString, ETInt],
        )?;
        let (charset, collate) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&charset);
        tp.set_collate(&collate);
        tp.set_flen(128);
        Ok(bf.with_sig(&builtinSHA2Sig))
    }
}

/// `builtinSHA2Sig` (`ScalarFuncSig_SHA2` = 4508).
// go: builtinSHA2Sig.evalString L1
// go: pkg/expression/builtin_encryption_vec.go builtinSHA2Sig.vecEvalString L1
// go: builtinSHA2Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinSHA2Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn sha2_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    arg: &[u8],
    hash_length: i64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    match hash_length {
        SHA0 | SHA256 => write_hex_lower(Sha256::digest(arg).as_slice(), out),
        SHA224 => write_hex_lower(Sha224::digest(arg).as_slice(), out),
        SHA384 => write_hex_lower(Sha384::digest(arg).as_slice(), out),
        SHA512 => write_hex_lower(Sha512::digest(arg).as_slice(), out),
        _ => return Ok(None),
    }
    Ok(Some(()))
}

pub static builtinSHA2Sig: SigDesc = SigDesc {
    name: "builtinSHA2Sig",
    pb_code: 4508,
    vectorized: true,
    drivers: SHA2_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- SM3

/// `sm3FunctionClass`.
pub struct Sm3FunctionClass(pub BaseFunctionClass);

/// Static instance of `sm3FunctionClass`.
pub static SM3_CLASS: Sm3FunctionClass = Sm3FunctionClass(BaseFunctionClass {
    func_name: ast::SM3,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for Sm3FunctionClass {
    // go: sm3FunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        let (charset, collate) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&charset);
        tp.set_collate(&collate);
        // Matches Go builtin_encryption.go:738 (flen=40).
        tp.set_flen(40);
        Ok(bf.with_sig(&builtinSM3Sig))
    }
}

/// `builtinSM3Sig` (`pb_code = 0` from `getFunction`).
// go: builtinSM3Sig.evalString L1
// go: pkg/expression/builtin_encryption_vec.go builtinSM3Sig.vecEvalString L1
// go: builtinSM3Sig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinSM3Sig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn sm3_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    arg: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let sum = Sm3::digest(arg);
    write_hex_lower(sum.as_slice(), out);
    Ok(Some(()))
}

pub static builtinSM3Sig: SigDesc = SigDesc {
    name: "builtinSM3Sig",
    pb_code: 0,
    vectorized: true,
    drivers: SM3_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- VALIDATE_PASSWORD_STRENGTH

/// `validatePasswordStrengthFunctionClass`.
pub struct ValidatePasswordStrengthFunctionClass(pub BaseFunctionClass);

/// Static instance of `validatePasswordStrengthFunctionClass`.
pub static VALIDATE_PASSWORD_STRENGTH_CLASS: ValidatePasswordStrengthFunctionClass =
    ValidatePasswordStrengthFunctionClass(BaseFunctionClass {
        func_name: ast::ValidatePasswordStrength,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for ValidatePasswordStrengthFunctionClass {
    // go: validatePasswordStrengthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(21);
        Ok(bf.with_sig(&builtinValidatePasswordStrengthSig))
    }
}

/// `builtinValidatePasswordStrengthSig.validateStr`.
// go: builtinValidatePasswordStrengthSig.validateStr L1
fn validate_password_str(
    pwd: &[u8],
    user: Option<&UserIdentity>,
    vars: &dyn ExprSessionVars,
) -> Result<Option<i64>, Error> {
    let get_global = |name: &str| vars.get_global_sys_var(name);
    if !validate_user_name_in_password(pwd, user, get_global)?.is_empty() {
        return Ok(Some(0));
    }
    if !validate_password_low_policy(pwd, get_global)?.is_empty() {
        return Ok(Some(25));
    }
    if !validate_password_medium_policy(pwd, get_global)?.is_empty() {
        return Ok(Some(50));
    }
    if !validate_dictionary_password(pwd, get_global)? {
        return Ok(Some(75));
    }
    Ok(Some(100))
}

/// `builtinValidatePasswordStrengthSig` (`pb_code = 0`).
// go: builtinValidatePasswordStrengthSig.evalInt L1
// go: builtinValidatePasswordStrengthSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinValidatePasswordStrengthSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: pkg/expression/builtin_encryption_vec.go builtinValidatePasswordStrengthSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(Int, lazy, args(String))]
pub fn validate_password_strength_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let user = CurrentUserPropReader.current_user(ctx)?;
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(s) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    if gostd::rune_count(&s) < 4 {
        return Ok(Some(0));
    }
    let validation = vars.get_global_sys_var(ValidatePasswordEnable)?;
    if !tidb_opt_on(&validation) {
        return Ok(Some(0));
    }
    validate_password_str(&s, user.as_ref(), vars.as_ref())
}

/// Vectorized `VALIDATE_PASSWORD_STRENGTH`.
///
/// Ruling `R86` (`#1151`): enforces `gostd::rune_count(s) < 4 => 0` when
/// `validate_password.enable = ON` (Go v8.5.8 `vecEvalInt` omits this guard and returns `25`,
/// diverging from Go's own scalar `evalInt`, constant folding, and MySQL).
// go: pkg/expression/builtin_encryption_vec.go builtinValidatePasswordStrengthSig.vecEvalInt L2 (R86 / #1151 fixes Go vec missing <4 rune guard)
fn validate_password_strength_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let user = CurrentUserPropReader.current_user(ctx)?;
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;
    result.resize_int64(n, false);
    result.merge_nulls(&[&buf]);
    let validation = vars.get_global_sys_var(ValidatePasswordEnable)?;
    let enable_validation = tidb_opt_on(&validation);
    for i in 0..n {
        if result.is_null(i) {
            continue;
        }
        if !enable_validation {
            result.int64s_mut()[i] = 0i64.into();
            continue;
        }
        let s = buf.get_bytes(i);
        // R86 / #1151: match scalar evalInt and MySQL (strings with < 4 runes score 0).
        if gostd::rune_count(s) < 4 {
            result.int64s_mut()[i] = 0i64.into();
            continue;
        }
        match validate_password_str(s, user.as_ref(), vars.as_ref())? {
            Some(score) => result.int64s_mut()[i] = score.into(),
            None => result.set_null(i, true),
        }
    }
    Ok(())
}

pub static builtinValidatePasswordStrengthSig: SigDesc = SigDesc {
    name: "builtinValidatePasswordStrengthSig",
    pb_code: 0,
    vectorized: true,
    drivers: VALIDATE_PASSWORD_STRENGTH_EVAL,
    args_fallback: ArgsFallback::OwnArgs(validate_password_strength_vec_eval_int),
};
