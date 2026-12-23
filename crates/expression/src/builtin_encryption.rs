//! go-file: pkg/expression/builtin_encryption.go
//! go-file: pkg/expression/builtin_encryption_vec.go
//!
//! D08.9 encryption, hash, and compression built-in functions (`MISC3a` + `MISC3b`):
//! `AES_DECRYPT`, `AES_ENCRYPT`, `DECODE`, `DES_DECRYPT`, `DES_ENCRYPT`, `ENCODE`,
//! `ENCRYPT`, `OLD_PASSWORD`, `PASSWORD`, `RANDOM_BYTES`, `MD5`, `SHA1` / `SHA`, `SHA2`,
//! `SM3`, `COMPRESS`, `UNCOMPRESS`, `UNCOMPRESSED_LENGTH`, and `VALIDATE_PASSWORD_STRENGTH`.
//!
//! Rulings implemented here:
//! - `R85` (`#1150`): `builtinPasswordSig.vecEvalString` returns `NULL` (not empty string `""`)
//!   for `NULL` input, matching Go's own scalar `evalString`, constant folding, and MySQL.
//! - `R86` (`#1151`): `builtinValidatePasswordStrengthSig.vecEvalInt` enforces the
//!   `len([]rune(str)) < 4` guard and returns `0` (not `25`) when `validate_password.enable = ON`,
//!   matching Go's own scalar `evalInt`, constant folding, and MySQL.
//! - `R87` (Constitution Art. 9.1(a), `pending-owner`): `COMPRESS()` uses `flate2` C `zlib`
//!   (`Compression::default()`), matching MySQL 8.0 and TiKV `impl_encryption.rs` byte-for-byte
//!   and interoperating 100% with Go `UNCOMPRESS()` / `UNCOMPRESSED_LENGTH()`.

#![allow(non_upper_case_globals)]

use std::io::{self, Write as _};
use std::sync::Arc;

use flate2::write::ZlibEncoder;
use flate2::{Compression, Decompress, FlushDecompress, Status};
use md5::Md5;
use rand::RngCore as _;
use rand::rngs::OsRng;
use sha1::Sha1;
use sha2::{Digest as _, Sha224, Sha256, Sha384, Sha512};
use sm3::Sm3;
use tidb_base::gofmt::Arg;
use tidb_base::gostd;
use tidb_base::mysql::{MaxBlobWidth, PWDHashLen};
use tidb_base::{Error, errors};
use tidb_chunk::{Chunk, Column};
use tidb_expression_macros::eval_fn;
use tidb_memory::Tracker;
use tidb_parser::ast::funcs as ast;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::{ETInt, ETString};
use tidb_sessionctx::exprctx::OptPropSessionVars;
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
use crate::encrypt::aes::{
    AES_BLOCK_SIZE, aes_decrypt_with_cbc, aes_decrypt_with_cfb, aes_decrypt_with_ecb,
    aes_decrypt_with_ofb, aes_encrypt_with_cbc, aes_encrypt_with_cfb, aes_encrypt_with_ecb,
    aes_encrypt_with_ofb, derive_key_mysql,
};
use crate::encrypt::crypt::{sql_decode, sql_encode};
use crate::errors::{
    ErrFunctionNotExists, ErrIncorrectParameterCount, errDeprecatedSyntaxNoReplacement,
    errIncorrectArgs, errWarnOptionIgnored, errZlibZBuf, errZlibZData,
};
use crate::eval::{ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigView, rt};
use crate::expression::{ConstOnlyInContext, EvalState, ExprRef};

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

/// MySQL 4.1+ `PASSWORD()` digest: `"*" + UPPER_HEX(SHA1(SHA1(pass)))` (`auth.EncodePassword` / `auth.EncodePasswordBytes`).
// go: pkg/parser/auth/mysql_native_password.go EncodePassword L2 (PASSWORD() production port writing into caller scratch Vec<u8>; rank-8 sibling tidb-privilege cannot be imported)
// go: pkg/parser/auth/mysql_native_password.go EncodePasswordBytes L2 (writes into caller scratch Vec<u8> instead of allocating a String; rank-8 sibling tidb-privilege cannot be imported)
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

// ---------------------------------------------------------------- AES_DECRYPT / AES_ENCRYPT

/// `aesModeAttr` (`builtin_encryption.go:87`): key length and IV attribute for a specific
/// `block_encryption_mode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AesModeAttr {
    /// Mode name (`"ecb"`, `"cbc"`, `"ofb"`, `"cfb"`).
    pub mode_name: &'static str,
    /// AES key length in bytes (`16`, `24`, or `32`).
    pub key_size: usize,
    /// Whether an initialization vector argument is required.
    pub iv_required: bool,
}

/// Lookup table matching Go's `aesModes` (`builtin_encryption.go:93-107`).
// glue: Go var aesModes map[string]*aesModeAttr
fn lookup_aes_mode(block_mode: &str) -> Option<AesModeAttr> {
    let lower = gostd::to_lower(block_mode);
    match lower.as_str() {
        "aes-128-ecb" => Some(AesModeAttr {
            mode_name: "ecb",
            key_size: 16,
            iv_required: false,
        }),
        "aes-192-ecb" => Some(AesModeAttr {
            mode_name: "ecb",
            key_size: 24,
            iv_required: false,
        }),
        "aes-256-ecb" => Some(AesModeAttr {
            mode_name: "ecb",
            key_size: 32,
            iv_required: false,
        }),
        "aes-128-cbc" => Some(AesModeAttr {
            mode_name: "cbc",
            key_size: 16,
            iv_required: true,
        }),
        "aes-192-cbc" => Some(AesModeAttr {
            mode_name: "cbc",
            key_size: 24,
            iv_required: true,
        }),
        "aes-256-cbc" => Some(AesModeAttr {
            mode_name: "cbc",
            key_size: 32,
            iv_required: true,
        }),
        "aes-128-ofb" => Some(AesModeAttr {
            mode_name: "ofb",
            key_size: 16,
            iv_required: true,
        }),
        "aes-192-ofb" => Some(AesModeAttr {
            mode_name: "ofb",
            key_size: 24,
            iv_required: true,
        }),
        "aes-256-ofb" => Some(AesModeAttr {
            mode_name: "ofb",
            key_size: 32,
            iv_required: true,
        }),
        "aes-128-cfb" => Some(AesModeAttr {
            mode_name: "cfb",
            key_size: 16,
            iv_required: true,
        }),
        "aes-192-cfb" => Some(AesModeAttr {
            mode_name: "cfb",
            key_size: 24,
            iv_required: true,
        }),
        "aes-256-cfb" => Some(AesModeAttr {
            mode_name: "cfb",
            key_size: 32,
            iv_required: true,
        }),
        _ => None,
    }
}

/// `aesDecryptFunctionClass`.
pub struct AesDecryptFunctionClass(pub BaseFunctionClass);

/// Static instance of `aesDecryptFunctionClass`.
pub static AES_DECRYPT_CLASS: AesDecryptFunctionClass =
    AesDecryptFunctionClass(BaseFunctionClass {
        func_name: ast::AesDecrypt,
        min_args: 2,
        max_args: 3,
    });

impl FunctionClass for AesDecryptFunctionClass {
    // go: aesDecryptFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps = vec![ETString; arg_len];
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &arg_tps)?;
        let arg0_flen = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(arg0_flen);
        set_bin_chs_cln_flag(tp);

        let block_mode = ctx.get_block_encryption_mode();
        let Some(mode) = lookup_aes_mode(&block_mode) else {
            return Err(errors::new(format!(
                "unsupported block encryption mode - {block_mode}"
            )));
        };
        if mode.iv_required {
            if arg_len != 3 {
                return Err(ErrIncorrectParameterCount
                    .gen_with_stack_by_args(vec![Arg::from("aes_decrypt")]));
            }
            return Ok(bf.with_sig(&builtinAesDecryptIVSig).with_aes_mode(mode));
        }
        Ok(bf.with_sig(&builtinAesDecryptSig).with_aes_mode(mode))
    }
}

/// `builtinAesDecryptSig` (`pb_code = 4501`, ECB mode; ignores optional 3rd arg with warning).
// go: builtinAesDecryptSig.evalString L1
// go: builtinAesDecryptSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Aes)
// go: pkg/expression/builtin_encryption_vec.go builtinAesDecryptSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn aes_decrypt_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(crypt_str) = args.string(ctx, 0)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(key_str) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let Some(mode) = f.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    if !mode.iv_required && f.args.len() == 3 {
        let tc = type_ctx(ctx);
        tc.append_warning(errWarnOptionIgnored.fast_gen_by_args(vec![Arg::from("IV")]));
    }
    let key = derive_key_mysql(&key_str, mode.key_size);
    let plain_text = match mode.mode_name {
        "ecb" => aes_decrypt_with_ecb(&crypt_str, &key),
        other => {
            return Err(errors::new(format!(
                "unsupported block encryption mode - {other}"
            )));
        }
    };
    match plain_text {
        Ok(pt) => {
            out.extend_from_slice(&pt);
            Ok(Some(()))
        }
        Err(_) => Ok(None),
    }
}

/// Vectorized `AES_DECRYPT` (ECB mode; never evaluates `args[2]`).
// go: pkg/expression/builtin_encryption_vec.go builtinAesDecryptSig.vecEvalString L1
fn aes_decrypt_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    if n == 0 {
        result.reset_for(ETString);
        return Ok(());
    }
    let mut str_buf = rt::empty_column();
    eval_arg(0, &mut str_buf)?;
    let mut key_buf = rt::empty_column();
    eval_arg(1, &mut key_buf)?;

    let Some(mode) = b.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    if mode.mode_name != "ecb" {
        return Err(errors::new(format!(
            "unsupported block encryption mode - {}",
            mode.mode_name
        )));
    }
    let is_warning = !mode.iv_required && b.args.len() == 3;
    let is_const_key = b.args[1].const_level() >= ConstOnlyInContext;
    let mut key = if is_const_key && !key_buf.is_null(0) {
        derive_key_mysql(key_buf.get_bytes(0), mode.key_size)
    } else {
        Vec::new()
    };

    result.reserve_string(n);
    let tc = type_ctx(ctx);
    for i in 0..n {
        if str_buf.is_null(i) || key_buf.is_null(i) {
            result.append_null();
            continue;
        }
        if is_warning {
            tc.append_warning(errWarnOptionIgnored.fast_gen_by_args(vec![Arg::from("IV")]));
        }
        if !is_const_key {
            key = derive_key_mysql(key_buf.get_bytes(i), mode.key_size);
        }
        match aes_decrypt_with_ecb(str_buf.get_bytes(i), &key) {
            Ok(plain_text) => result.append_bytes(&plain_text),
            Err(_) => result.append_null(),
        }
    }
    Ok(())
}

pub static builtinAesDecryptSig: SigDesc = SigDesc {
    name: "builtinAesDecryptSig",
    pb_code: 4501,
    vectorized: true,
    drivers: AES_DECRYPT_EVAL,
    args_fallback: ArgsFallback::OwnArgs(aes_decrypt_vec_eval_string),
};

/// `builtinAesDecryptIVSig` (`pb_code = 4511`, CBC / OFB / CFB modes).
// go: builtinAesDecryptIVSig.evalString L1
// go: builtinAesDecryptIVSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Aes)
// go: pkg/expression/builtin_encryption_vec.go builtinAesDecryptIVSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String, String))]
pub fn aes_decrypt_iv_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(crypt_str) = args.string(ctx, 0)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(key_str) = args.string(ctx, 1)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(iv) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    if iv.len() < AES_BLOCK_SIZE {
        return Err(errIncorrectArgs.gen_with_stack(
            "The initialization vector supplied to aes_decrypt is too short. Must be at least %d bytes long",
            vec![Arg::from(AES_BLOCK_SIZE as i64)],
        ));
    }
    let iv = &iv[..AES_BLOCK_SIZE];
    let Some(mode) = f.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    let key = derive_key_mysql(&key_str, mode.key_size);
    let plain_text = match mode.mode_name {
        "cbc" => aes_decrypt_with_cbc(&crypt_str, &key, iv),
        "ofb" => aes_decrypt_with_ofb(&crypt_str, &key, iv),
        "cfb" => aes_decrypt_with_cfb(&crypt_str, &key, iv),
        other => {
            return Err(errors::new(format!(
                "unsupported block encryption mode - {other}"
            )));
        }
    };
    match plain_text {
        Ok(pt) => {
            out.extend_from_slice(&pt);
            Ok(Some(()))
        }
        Err(_) => Ok(None),
    }
}

/// Vectorized `AES_DECRYPT` with IV (CBC / OFB / CFB modes).
// go: pkg/expression/builtin_encryption_vec.go builtinAesDecryptIVSig.vecEvalString L1
fn aes_decrypt_iv_vec_eval_string(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut str_buf = rt::empty_column();
    eval_arg(0, &mut str_buf)?;
    let mut key_buf = rt::empty_column();
    eval_arg(1, &mut key_buf)?;
    let mut iv_buf = rt::empty_column();
    eval_arg(2, &mut iv_buf)?;

    let Some(mode) = b.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    if !matches!(mode.mode_name, "cbc" | "ofb" | "cfb") {
        return Err(errors::new(format!(
            "unsupported block encryption mode - {}",
            mode.mode_name
        )));
    }
    if n == 0 {
        result.reset_for(ETString);
        return Ok(());
    }
    let is_const = b.args[1].const_level() >= ConstOnlyInContext;
    let mut key = if is_const && !key_buf.is_null(0) {
        derive_key_mysql(key_buf.get_bytes(0), mode.key_size)
    } else {
        Vec::new()
    };

    result.reserve_string(n);
    for i in 0..n {
        if str_buf.is_null(i) || key_buf.is_null(i) || iv_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let iv = iv_buf.get_bytes(i);
        if iv.len() < AES_BLOCK_SIZE {
            return Err(errIncorrectArgs.gen_with_stack(
                "The initialization vector supplied to aes_decrypt is too short. Must be at least %d bytes long",
                vec![Arg::from(AES_BLOCK_SIZE as i64)],
            ));
        }
        let iv = &iv[..AES_BLOCK_SIZE];
        if !is_const {
            key = derive_key_mysql(key_buf.get_bytes(i), mode.key_size);
        }
        let plain_text = match mode.mode_name {
            "cbc" => aes_decrypt_with_cbc(str_buf.get_bytes(i), &key, iv),
            "ofb" => aes_decrypt_with_ofb(str_buf.get_bytes(i), &key, iv),
            "cfb" => aes_decrypt_with_cfb(str_buf.get_bytes(i), &key, iv),
            _ => unreachable!(),
        };
        match plain_text {
            Ok(pt) => result.append_bytes(&pt),
            Err(_) => result.append_null(),
        }
    }
    Ok(())
}

pub static builtinAesDecryptIVSig: SigDesc = SigDesc {
    name: "builtinAesDecryptIVSig",
    pb_code: 4511,
    vectorized: true,
    drivers: AES_DECRYPT_IV_EVAL,
    args_fallback: ArgsFallback::OwnArgs(aes_decrypt_iv_vec_eval_string),
};

/// `aesEncryptFunctionClass`.
pub struct AesEncryptFunctionClass(pub BaseFunctionClass);

/// Static instance of `aesEncryptFunctionClass`.
pub static AES_ENCRYPT_CLASS: AesEncryptFunctionClass =
    AesEncryptFunctionClass(BaseFunctionClass {
        func_name: ast::AesEncrypt,
        min_args: 2,
        max_args: 3,
    });

impl FunctionClass for AesEncryptFunctionClass {
    // go: aesEncryptFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let arg_len = args.len();
        let arg_tps = vec![ETString; arg_len];
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &arg_tps)?;
        let arg0_flen = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        let tp = Arc::make_mut(&mut bf.tp);
        let bs = AES_BLOCK_SIZE as isize;
        tp.set_flen(bs.wrapping_mul((arg0_flen / bs).wrapping_add(1)));
        set_bin_chs_cln_flag(tp);

        let block_mode = ctx.get_block_encryption_mode();
        let Some(mode) = lookup_aes_mode(&block_mode) else {
            return Err(errors::new(format!(
                "unsupported block encryption mode - {block_mode}"
            )));
        };
        if mode.iv_required {
            if arg_len != 3 {
                return Err(ErrIncorrectParameterCount
                    .gen_with_stack_by_args(vec![Arg::from("aes_encrypt")]));
            }
            return Ok(bf.with_sig(&builtinAesEncryptIVSig).with_aes_mode(mode));
        }
        Ok(bf.with_sig(&builtinAesEncryptSig).with_aes_mode(mode))
    }
}

/// `builtinAesEncryptSig` (`pb_code = 4502`, ECB mode; ignores optional 3rd arg with warning).
// go: builtinAesEncryptSig.evalString L1
// go: builtinAesEncryptSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Aes)
// go: pkg/expression/builtin_encryption_vec.go builtinAesEncryptSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn aes_encrypt_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(plain) = args.string(ctx, 0)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(key_str) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let Some(mode) = f.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    if !mode.iv_required && f.args.len() == 3 {
        let tc = type_ctx(ctx);
        tc.append_warning(errWarnOptionIgnored.fast_gen_by_args(vec![Arg::from("IV")]));
    }
    let key = derive_key_mysql(&key_str, mode.key_size);
    let cipher_text = match mode.mode_name {
        "ecb" => aes_encrypt_with_ecb(&plain, &key),
        other => {
            return Err(errors::new(format!(
                "unsupported block encryption mode - {other}"
            )));
        }
    };
    match cipher_text {
        Ok(ct) => {
            out.extend_from_slice(&ct);
            Ok(Some(()))
        }
        Err(_) => Ok(None),
    }
}

/// Vectorized `AES_ENCRYPT` (ECB mode; never evaluates `args[2]`).
// go: pkg/expression/builtin_encryption_vec.go builtinAesEncryptSig.vecEvalString L1
fn aes_encrypt_vec_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut str_buf = rt::empty_column();
    eval_arg(0, &mut str_buf)?;
    let mut key_buf = rt::empty_column();
    eval_arg(1, &mut key_buf)?;

    let Some(mode) = b.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    if mode.mode_name != "ecb" {
        return Err(errors::new(format!(
            "unsupported block encryption mode - {}",
            mode.mode_name
        )));
    }
    if n == 0 {
        result.reset_for(ETString);
        return Ok(());
    }
    let is_warning = !mode.iv_required && b.args.len() == 3;
    let is_const = b.args[1].const_level() >= ConstOnlyInContext;
    let mut key = if is_const && !key_buf.is_null(0) {
        derive_key_mysql(key_buf.get_bytes(0), mode.key_size)
    } else {
        Vec::new()
    };

    let tc = type_ctx(ctx);
    result.reserve_string(n);
    for i in 0..n {
        if str_buf.is_null(i) || key_buf.is_null(i) {
            result.append_null();
            continue;
        }
        if is_warning {
            tc.append_warning(errWarnOptionIgnored.fast_gen_by_args(vec![Arg::from("IV")]));
        }
        if !is_const {
            key = derive_key_mysql(key_buf.get_bytes(i), mode.key_size);
        }
        match aes_encrypt_with_ecb(str_buf.get_bytes(i), &key) {
            Ok(cipher_text) => result.append_bytes(&cipher_text),
            Err(_) => result.append_null(),
        }
    }
    Ok(())
}

pub static builtinAesEncryptSig: SigDesc = SigDesc {
    name: "builtinAesEncryptSig",
    pb_code: 4502,
    vectorized: true,
    drivers: AES_ENCRYPT_EVAL,
    args_fallback: ArgsFallback::OwnArgs(aes_encrypt_vec_eval_string),
};

/// `builtinAesEncryptIVSig` (`pb_code = 4512`, CBC / OFB / CFB modes).
// go: builtinAesEncryptIVSig.evalString L1
// go: builtinAesEncryptIVSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Aes)
// go: pkg/expression/builtin_encryption_vec.go builtinAesEncryptIVSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String, String))]
pub fn aes_encrypt_iv_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(plain) = args.string(ctx, 0)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(key_str) = args.string(ctx, 1)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(iv) = args.string(ctx, 2)? else {
        return Ok(None);
    };
    if iv.len() < AES_BLOCK_SIZE {
        return Err(errIncorrectArgs.gen_with_stack(
            "The initialization vector supplied to aes_encrypt is too short. Must be at least %d bytes long",
            vec![Arg::from(AES_BLOCK_SIZE as i64)],
        ));
    }
    let iv = &iv[..AES_BLOCK_SIZE];
    let Some(mode) = f.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    let key = derive_key_mysql(&key_str, mode.key_size);
    let cipher_text = match mode.mode_name {
        "cbc" => aes_encrypt_with_cbc(&plain, &key, iv),
        "ofb" => aes_encrypt_with_ofb(&plain, &key, iv),
        "cfb" => aes_encrypt_with_cfb(&plain, &key, iv),
        other => {
            return Err(errors::new(format!(
                "unsupported block encryption mode - {other}"
            )));
        }
    };
    match cipher_text {
        Ok(ct) => {
            out.extend_from_slice(&ct);
            Ok(Some(()))
        }
        Err(_) => Ok(None),
    }
}

/// Vectorized `AES_ENCRYPT` with IV (CBC / OFB / CFB modes).
// go: pkg/expression/builtin_encryption_vec.go builtinAesEncryptIVSig.vecEvalString L1
fn aes_encrypt_iv_vec_eval_string(
    b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut str_buf = rt::empty_column();
    eval_arg(0, &mut str_buf)?;
    let mut key_buf = rt::empty_column();
    eval_arg(1, &mut key_buf)?;
    let mut iv_buf = rt::empty_column();
    eval_arg(2, &mut iv_buf)?;

    let Some(mode) = b.aes_mode() else {
        return Err(errors::new("unsupported block encryption mode - "));
    };
    if !matches!(mode.mode_name, "cbc" | "ofb" | "cfb") {
        return Err(errors::new(format!(
            "unsupported block encryption mode - {}",
            mode.mode_name
        )));
    }
    if n == 0 {
        result.reset_for(ETString);
        return Ok(());
    }
    let is_const = b.args[1].const_level() >= ConstOnlyInContext;
    let mut key = if is_const && !key_buf.is_null(0) {
        derive_key_mysql(key_buf.get_bytes(0), mode.key_size)
    } else {
        Vec::new()
    };

    result.reserve_string(n);
    for i in 0..n {
        if str_buf.is_null(i) || key_buf.is_null(i) || iv_buf.is_null(i) {
            result.append_null();
            continue;
        }
        let iv = iv_buf.get_bytes(i);
        if iv.len() < AES_BLOCK_SIZE {
            return Err(errIncorrectArgs.gen_with_stack(
                "The initialization vector supplied to aes_encrypt is too short. Must be at least %d bytes long",
                vec![Arg::from(AES_BLOCK_SIZE as i64)],
            ));
        }
        let iv = &iv[..AES_BLOCK_SIZE];
        if !is_const {
            key = derive_key_mysql(key_buf.get_bytes(i), mode.key_size);
        }
        let cipher_text = match mode.mode_name {
            "cbc" => aes_encrypt_with_cbc(str_buf.get_bytes(i), &key, iv),
            "ofb" => aes_encrypt_with_ofb(str_buf.get_bytes(i), &key, iv),
            "cfb" => aes_encrypt_with_cfb(str_buf.get_bytes(i), &key, iv),
            _ => unreachable!(),
        };
        match cipher_text {
            Ok(ct) => result.append_bytes(&ct),
            Err(_) => result.append_null(),
        }
    }
    Ok(())
}

pub static builtinAesEncryptIVSig: SigDesc = SigDesc {
    name: "builtinAesEncryptIVSig",
    pb_code: 4512,
    vectorized: true,
    drivers: AES_ENCRYPT_IV_EVAL,
    args_fallback: ArgsFallback::OwnArgs(aes_encrypt_iv_vec_eval_string),
};

// ---------------------------------------------------------------- DECODE / ENCODE

/// `decodeFunctionClass`.
pub struct DecodeFunctionClass(pub BaseFunctionClass);

/// Static instance of `decodeFunctionClass`.
pub static DECODE_CLASS: DecodeFunctionClass = DecodeFunctionClass(BaseFunctionClass {
    func_name: ast::Decode,
    min_args: 2,
    max_args: 2,
});

impl FunctionClass for DecodeFunctionClass {
    // go: decodeFunctionClass.getFunction L1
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
            &[ETString, ETString],
        )?;
        let arg0_flen = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        Arc::make_mut(&mut bf.tp).set_flen(arg0_flen);
        Ok(bf.with_sig(&builtinDecodeSig))
    }
}

/// `builtinDecodeSig` (`pb_code = 4514`).
// go: builtinDecodeSig.evalString L1
// go: builtinDecodeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinDecodeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String))]
pub fn decode_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(data_str) = args.string(ctx, 0)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(password_str) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let decoded = sql_decode(&data_str, &password_str)?;
    out.extend_from_slice(&decoded);
    Ok(Some(()))
}

/// Vectorized `DECODE`.
// go: pkg/expression/builtin_encryption_vec.go builtinDecodeSig.vecEvalString L1
fn decode_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;
    let mut buf1 = rt::empty_column();
    eval_arg(1, &mut buf1)?;

    result.reserve_string(n);
    for i in 0..n {
        if buf.is_null(i) || buf1.is_null(i) {
            result.append_null();
            continue;
        }
        let decoded = sql_decode(buf.get_bytes(i), buf1.get_bytes(i))?;
        result.append_bytes(&decoded);
    }
    Ok(())
}

pub static builtinDecodeSig: SigDesc = SigDesc {
    name: "builtinDecodeSig",
    pb_code: 4514,
    vectorized: true,
    drivers: DECODE_EVAL,
    args_fallback: ArgsFallback::OwnArgs(decode_vec_eval_string),
};

/// `encodeFunctionClass`.
pub struct EncodeFunctionClass(pub BaseFunctionClass);

/// Static instance of `encodeFunctionClass`.
pub static ENCODE_CLASS: EncodeFunctionClass = EncodeFunctionClass(BaseFunctionClass {
    func_name: ast::Encode,
    min_args: 2,
    max_args: 2,
});

impl FunctionClass for EncodeFunctionClass {
    // go: encodeFunctionClass.getFunction L1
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
            &[ETString, ETString],
        )?;
        let arg0_flen = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        Arc::make_mut(&mut bf.tp).set_flen(arg0_flen);
        Ok(bf.with_sig(&builtinEncodeSig))
    }
}

/// `builtinEncodeSig` (`pb_code = 4513`).
// go: builtinEncodeSig.evalString L1
// go: builtinEncodeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinEncodeSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String, String))]
pub fn encode_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(decode_str) = args.string(ctx, 0)?.map(std::borrow::Cow::into_owned) else {
        return Ok(None);
    };
    let Some(password_str) = args.string(ctx, 1)? else {
        return Ok(None);
    };
    let encoded = sql_encode(&decode_str, &password_str)?;
    out.extend_from_slice(&encoded);
    Ok(Some(()))
}

/// Vectorized `ENCODE`.
// go: pkg/expression/builtin_encryption_vec.go builtinEncodeSig.vecEvalString L1
fn encode_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;
    let mut buf1 = rt::empty_column();
    eval_arg(1, &mut buf1)?;

    result.reserve_string(n);
    for i in 0..n {
        if buf.is_null(i) || buf1.is_null(i) {
            result.append_null();
            continue;
        }
        let encoded = sql_encode(buf.get_bytes(i), buf1.get_bytes(i))?;
        result.append_bytes(&encoded);
    }
    Ok(())
}

pub static builtinEncodeSig: SigDesc = SigDesc {
    name: "builtinEncodeSig",
    pb_code: 4513,
    vectorized: true,
    drivers: ENCODE_EVAL,
    args_fallback: ArgsFallback::OwnArgs(encode_vec_eval_string),
};

// ---------------------------------------------------------------- COMPRESS / UNCOMPRESS / UNCOMPRESSED_LENGTH

/// Compresses `data` into an RFC 1950 zlib stream using C `zlib` (`flate2`, default level 6).
///
/// Ruling `R87` (Constitution Art. 9.1(a), `pending-owner`): matches MySQL 8.0 and TiKV
/// `impl_encryption.rs` byte-for-byte; interoperates identically with Go `UNCOMPRESS()` /
/// `UNCOMPRESSED_LENGTH()`.
// go: deflate L2 (R87: uses flate2 C zlib matching MySQL/TiKV rather than Go compress/zlib)
fn deflate(data: &[u8]) -> io::Result<Vec<u8>> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data)?;
    encoder.finish()
}

/// Sentinel error returned by `LimitedBuffer::write` when inflated bytes exceed `declaredLength`.
// glue: distinguishes errZlibZBuf from io::Error during io::copy
#[derive(Debug)]
struct ZBufExceeded;

impl std::fmt::Display for ZBufExceeded {
    // glue: Display impl for io::Error::other
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ZLIB: Not enough room in the output buffer")
    }
}

impl std::error::Error for ZBufExceeded {}

/// Bounded writer matching Go's `limitedBuffer` (`builtin_encryption.go:824-835`).
struct LimitedBuffer<'a> {
    buf: &'a mut Vec<u8>,
    limit: i64,
}

impl io::Write for LimitedBuffer<'_> {
    // go: limitedBuffer.Write L1
    fn write(&mut self, p: &[u8]) -> io::Result<usize> {
        if (p.len() as i64) > self.limit - (self.buf.len() as i64) {
            return Err(io::Error::other(ZBufExceeded));
        }
        self.buf.extend_from_slice(p);
        Ok(p.len())
    }

    // glue: io::Write::flush no-op for Vec buffer
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Outcome error of `inflate`, separating memory-tracker errors from zlib warning conditions.
// glue: separates MemTracker quota errors from ZBuf/ZData warnings
enum InflateError {
    MemQuota(Error),
    ZBuf,
    ZData,
}

/// RAII guard that releases `bytes` from `tracker` on drop (`defer tracker.Consume(-limit)`).
// glue: RAII guard for Go `defer tracker.Consume(-limit)`
struct MemTrackerGuard<'a> {
    tracker: &'a Arc<Tracker>,
    bytes: i64,
}

impl Drop for MemTrackerGuard<'_> {
    // glue: Drop impl releasing consumed bytes
    fn drop(&mut self) {
        let _ = self.tracker.consume(-self.bytes);
    }
}

/// Validates the 2-byte RFC 1950 zlib header up front, matching Go `compress/zlib.NewReader`
/// (which rejects invalid headers and preset-dictionary streams before `tracker.Consume(limit)`).
// glue: eager RFC 1950 header check matching Go zlib.NewReader before tracker.Consume
fn is_valid_zlib_header(data: &[u8]) -> bool {
    if data.len() < 2 {
        return false;
    }
    let cmf = data[0];
    let flg = data[1];
    // Compression method must be 8 (DEFLATE) and window size CINFO <= 7 (32 KiB).
    if (cmf & 0x0f) != 8 || (cmf >> 4) > 7 {
        return false;
    }
    // Header checksum: (CMF*256 + FLG) % 31 == 0.
    let header = (u16::from(cmf) << 8) | u16::from(flg);
    if !header.is_multiple_of(31) {
        return false;
    }
    // Preset dictionary (FDICT) is rejected by Go zlib.NewReader (ErrDictionary).
    (flg & 0x20) == 0
}

/// Inflates a zlib payload with a hard output limit (`declared_length`) and optional memory tracking.
// go: inflate L1
fn inflate(
    compress_str: &[u8],
    declared_length: u32,
    tracker: Option<&Arc<Tracker>>,
    out: &mut Vec<u8>,
) -> Result<(), InflateError> {
    if !is_valid_zlib_header(compress_str) {
        return Err(InflateError::ZData);
    }
    out.clear();
    let limit = i64::from(declared_length);
    let _guard = if let Some(t) = tracker
        && limit > 0
    {
        if let Err(e) = t.consume(limit) {
            let _ = t.consume(-limit);
            return Err(InflateError::MemQuota(e));
        }
        Some(MemTrackerGuard {
            tracker: t,
            bytes: limit,
        })
    } else {
        None
    };

    // Drive flate2::Decompress directly and insist on Status::StreamEnd so truncated
    // DEFLATE payloads and truncated Adler-32 trailers are rejected as ZData (matching
    // Go compress/zlib returning io.ErrUnexpectedEOF -> NULL + warning 1259).
    let mut decomp = Decompress::new(true);
    let mut limited_out = LimitedBuffer { buf: out, limit };
    let mut in_pos = 0usize;
    let mut scratch = [0u8; 4096];
    loop {
        let before_in = decomp.total_in();
        let before_out = decomp.total_out();
        let status = decomp
            .decompress(&compress_str[in_pos..], &mut scratch, FlushDecompress::None)
            .map_err(|_| InflateError::ZData)?;
        let consumed = (decomp.total_in() - before_in) as usize;
        let produced = (decomp.total_out() - before_out) as usize;
        in_pos += consumed;
        if produced > 0
            && let Err(err) = limited_out.write_all(&scratch[..produced])
        {
            if err
                .get_ref()
                .is_some_and(|inner| inner.is::<ZBufExceeded>())
            {
                return Err(InflateError::ZBuf);
            }
            return Err(InflateError::ZData);
        }
        match status {
            Status::StreamEnd => return Ok(()),
            Status::Ok | Status::BufError => {
                if consumed == 0 && produced == 0 {
                    return Err(InflateError::ZData);
                }
            }
        }
    }
}

/// `compressFunctionClass`.
pub struct CompressFunctionClass(pub BaseFunctionClass);

/// Static instance of `compressFunctionClass`.
pub static COMPRESS_CLASS: CompressFunctionClass = CompressFunctionClass(BaseFunctionClass {
    func_name: ast::Compress,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for CompressFunctionClass {
    // go: compressFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        let src_len = bf.args[0].get_type(&*ctx.get_eval_ctx()).get_flen();
        let mut compress_bound = src_len
            .wrapping_add(src_len >> 12)
            .wrapping_add(src_len >> 14)
            .wrapping_add(src_len >> 25)
            .wrapping_add(13);
        if compress_bound > MaxBlobWidth {
            compress_bound = MaxBlobWidth;
        }
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(compress_bound);
        set_bin_chs_cln_flag(tp);
        Ok(bf.with_sig(&builtinCompressSig))
    }
}

/// `builtinCompressSig` (`pb_code = 4503`).
// go: builtinCompressSig.evalString L1
// go: builtinCompressSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinCompressSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String)]
pub fn compress_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    s: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    if s.is_empty() {
        return Ok(Some(()));
    }
    let Ok(compressed) = deflate(s) else {
        return Ok(None);
    };
    let should_append_suffix = compressed.last() == Some(&b' ');
    out.reserve(4 + compressed.len() + usize::from(should_append_suffix));
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(&compressed);
    if should_append_suffix {
        out.push(b'.');
    }
    Ok(Some(()))
}

/// Vectorized `COMPRESS`, reusing a scratch `Vec<u8>` buffer across rows.
// go: pkg/expression/builtin_encryption_vec.go builtinCompressSig.vecEvalString L1
// go: pkg/expression/builtin_encryption_vec.go allocByteSlice L2 (reusable Vec<u8> scratch buffer in vecEvalString)
// go: pkg/expression/builtin_encryption_vec.go deallocateByteSlice L2 (reusable Vec<u8> scratch buffer dropped on exit)
fn compress_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;

    result.reserve_string(n);
    let mut scratch = Vec::with_capacity(1024);
    for i in 0..n {
        if buf.is_null(i) {
            result.append_null();
            continue;
        }
        let str_bytes = buf.get_bytes(i);
        if str_bytes.is_empty() {
            result.append_bytes(b"");
            continue;
        }
        let Ok(compressed) = deflate(str_bytes) else {
            result.append_null();
            continue;
        };
        let should_append_suffix = compressed.last() == Some(&b' ');
        scratch.clear();
        scratch.extend_from_slice(&(str_bytes.len() as u32).to_le_bytes());
        scratch.extend_from_slice(&compressed);
        if should_append_suffix {
            scratch.push(b'.');
        }
        result.append_bytes(&scratch);
    }
    Ok(())
}

pub static builtinCompressSig: SigDesc = SigDesc {
    name: "builtinCompressSig",
    pb_code: 4503,
    vectorized: true,
    drivers: COMPRESS_EVAL,
    args_fallback: ArgsFallback::OwnArgs(compress_vec_eval_string),
};

/// `uncompressFunctionClass`.
pub struct UncompressFunctionClass(pub BaseFunctionClass);

/// Static instance of `uncompressFunctionClass`.
pub static UNCOMPRESS_CLASS: UncompressFunctionClass = UncompressFunctionClass(BaseFunctionClass {
    func_name: ast::Uncompress,
    min_args: 1,
    max_args: 1,
});

impl FunctionClass for UncompressFunctionClass {
    // go: uncompressFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETString, &[ETString])?;
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_flen(MaxBlobWidth);
        set_bin_chs_cln_flag(tp);
        Ok(bf.with_sig(&builtinUncompressSig))
    }
}

/// `builtinUncompressSig.getMemTracker`.
// go: builtinUncompressSig.getMemTracker L1
fn uncompress_get_mem_tracker(ctx: &dyn EvalContext) -> Result<Option<Arc<Tracker>>, Error> {
    if !ctx.get_optional_prop_set().contains(OptPropSessionVars) {
        return Ok(None);
    }
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    Ok(vars.mem_tracker())
}

/// `builtinUncompressSig` (`pb_code = 4509`).
// go: builtinUncompressSig.evalString L1
// go: builtinUncompressSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinUncompressSig.RequiredOptionalEvalProps L2 (BuiltinFunc::required_optional_eval_props)
// go: pkg/expression/builtin_encryption_vec.go builtinUncompressSig.vectorized L2 (SigDesc.vectorized)
#[eval_fn(String, lazy, args(String))]
pub fn uncompress_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let tc = type_ctx(ctx);
    let Some(payload) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    if payload.is_empty() {
        return Ok(Some(()));
    }
    if payload.len() <= 4 {
        tc.append_warning(errZlibZData.clone());
        return Ok(None);
    }
    let length = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let tracker = uncompress_get_mem_tracker(ctx)?;
    match inflate(&payload[4..], length, tracker.as_ref(), out) {
        Ok(()) => {}
        Err(InflateError::MemQuota(e)) => return Err(e),
        Err(InflateError::ZBuf) => {
            tc.append_warning(errZlibZBuf.clone());
            return Ok(None);
        }
        Err(InflateError::ZData) => {
            tc.append_warning(errZlibZData.clone());
            return Ok(None);
        }
    }
    if (length as usize) < out.len() {
        tc.append_warning(errZlibZBuf.clone());
        return Ok(None);
    }
    Ok(Some(()))
}

/// Vectorized `UNCOMPRESS`.
// go: pkg/expression/builtin_encryption_vec.go builtinUncompressSig.vecEvalString L1
fn uncompress_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let mut buf = rt::empty_column();
    eval_arg(0, &mut buf)?;

    result.reserve_string(n);
    let tc = type_ctx(ctx);
    let tracker = uncompress_get_mem_tracker(ctx)?;
    let mut out = Vec::new();
    for i in 0..n {
        if buf.is_null(i) {
            result.append_null();
            continue;
        }
        let payload = buf.get_bytes(i);
        if payload.is_empty() {
            result.append_bytes(b"");
            continue;
        }
        if payload.len() <= 4 {
            tc.append_warning(errZlibZData.clone());
            result.append_null();
            continue;
        }
        let length = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
        match inflate(&payload[4..], length, tracker.as_ref(), &mut out) {
            Ok(()) => {}
            Err(InflateError::MemQuota(e)) => return Err(e),
            Err(InflateError::ZBuf) => {
                tc.append_warning(errZlibZBuf.clone());
                result.append_null();
                continue;
            }
            Err(InflateError::ZData) => {
                tc.append_warning(errZlibZData.clone());
                result.append_null();
                continue;
            }
        }
        if (length as usize) < out.len() {
            tc.append_warning(errZlibZBuf.clone());
            result.append_null();
            continue;
        }
        result.append_bytes(&out);
    }
    Ok(())
}

pub static builtinUncompressSig: SigDesc = SigDesc {
    name: "builtinUncompressSig",
    pb_code: 4509,
    vectorized: true,
    drivers: UNCOMPRESS_EVAL,
    args_fallback: ArgsFallback::OwnArgs(uncompress_vec_eval_string),
};

/// `uncompressedLengthFunctionClass`.
pub struct UncompressedLengthFunctionClass(pub BaseFunctionClass);

/// Static instance of `uncompressedLengthFunctionClass`.
pub static UNCOMPRESSED_LENGTH_CLASS: UncompressedLengthFunctionClass =
    UncompressedLengthFunctionClass(BaseFunctionClass {
        func_name: ast::UncompressedLength,
        min_args: 1,
        max_args: 1,
    });

impl FunctionClass for UncompressedLengthFunctionClass {
    // go: uncompressedLengthFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.0.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.0.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(10);
        Ok(bf.with_sig(&builtinUncompressedLengthSig))
    }
}

/// `builtinUncompressedLengthSig` (`pb_code = 4510`, pushable to TiKV).
// go: builtinUncompressedLengthSig.evalInt L1
// go: builtinUncompressedLengthSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: pkg/expression/builtin_encryption_vec.go builtinUncompressedLengthSig.vectorized L2 (SigDesc.vectorized)
// go: pkg/expression/builtin_encryption_vec.go builtinUncompressedLengthSig.vecEvalInt L2 (same body, vector driver)
#[eval_fn(Int)]
pub fn uncompressed_length_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    payload: &[u8],
) -> Result<Option<i64>, Error> {
    let tc = type_ctx(ctx);
    if payload.is_empty() {
        return Ok(Some(0));
    }
    if payload.len() <= 4 {
        tc.append_warning(errZlibZData.clone());
        return Ok(Some(0));
    }
    Ok(Some(i64::from(u32::from_le_bytes([
        payload[0], payload[1], payload[2], payload[3],
    ]))))
}

pub static builtinUncompressedLengthSig: SigDesc = SigDesc {
    name: "builtinUncompressedLengthSig",
    pb_code: 4510,
    vectorized: true,
    drivers: UNCOMPRESSED_LENGTH_EVAL,
    args_fallback: ArgsFallback::None,
};
