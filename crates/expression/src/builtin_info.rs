//! go-file: pkg/expression/builtin_info.go
//! go-file: pkg/expression/builtin_info_vec.go
//!
//! Information functions (`pkg/expression/builtin_info.go`, `pkg/expression/builtin_info_vec.go`,
//! block D08.9, `specs/D08.9-misc-funcs/spec.md` §9.1 `MISC1a` & §15.1 `MISC5a` / §15.2 `MISC5b`):
//! - `MISC1a`: `CHARSET`, `COERCIBILITY`, `COLLATION`
//! - `MISC5a`: `DATABASE`/`SCHEMA`, `FOUND_ROWS`, `CURRENT_USER`, `CURRENT_ROLE`,
//!   `CURRENT_RESOURCE_GROUP`, `USER`/`SESSION_USER`/`SYSTEM_USER`, `CONNECTION_ID`,
//!   `LAST_INSERT_ID` (0/1-arg), `VERSION`, `TIDB_VERSION`, `TIDB_IS_DDL_OWNER`, `ROW_COUNT`,
//!   `FORMAT_BYTES`, `FORMAT_NANO_TIME`, `BENCHMARK`, `TIDB_ENCODE_SQL_DIGEST`,
//!   `TIDB_DECODE_SQL_DIGESTS`
//! - `MISC5b-1`: `TIDB_DECODE_KEY`, `TIDB_ENCODE_RECORD_KEY`, `TIDB_ENCODE_INDEX_KEY`, `LASTVAL`
//! - `MISC5b-2`: `TIDB_DECODE_PLAN`, `TIDB_DECODE_BINARY_PLAN`, `TIDB_MVCC_INFO`, plus
//!   `go-exception: X` for write-path `NEXTVAL`/`SETVAL` (closes D08.9 679/679)
#![allow(non_upper_case_globals)]

use std::future::Future;
use std::sync::{Arc, RwLock};
use std::task::{Context as TaskContext, Poll};

use tidb_base::Error;
use tidb_base::dbterror::plannererrors;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::json as gojson;
use tidb_base::mysql::{ProcessPriv, SelectPriv, SuperPriv, UnsignedFlag};
use tidb_chunk::{Chunk, Column, Row};
use tidb_kv::kv::{
    MvccGetByKeyResponse, MvccInfoDetail, MvccLockDetail, MvccValueDetail, MvccWriteDetail,
};
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
};
use tidb_sessionctx::expropt::{
    CurrentUserPropReader, DDLOwnerPropReader, InfoSchemaPropReader, KVStorePropReader,
    MetaOnlyInfoSchemaRef, PrivilegeChecker, PrivilegeCheckerPropReader, SQLExecutorPropReader,
    SequenceOperatorPropReader, SessionVarsPropReader,
};
use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::KindInt64;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::errors::{
    errIncorrectArgs, errSequenceAccessDenied, errSpecificAccessDenied, errUnknown,
};
use crate::eval::{
    ArgColumnFn, Args, ArgsFallback, BuiltinFunc, SigDesc, SigDrivers, SigExtra, SigView, rt,
};
use crate::expression::{EvalState, Expr, ExprRef};
use crate::util::{SQLDigestTextRetriever, get_format_bytes, get_format_nano_time};
use tidb_expression_macros::eval_fn;

/// `charsetFunctionClass`.
#[derive(Debug)]
pub struct CharsetFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `charset`.
pub static CHARSET_CLASS: CharsetFunctionClass = CharsetFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Charset,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CharsetFunctionClass {
    // go: charsetFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tps: Vec<_> = args
            .iter()
            .map(|arg| arg.get_type(&*eval_ctx).eval_type())
            .collect();
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        tp.set_flen(64);
        Ok(bf.with_sig(&builtinCharsetSig))
    }
}

/// `evalString` evaluates `CHARSET(expr)` from `args[0]`'s static type without evaluating `args[0]`.
// go: builtinCharsetSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCharsetSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn charset_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(f.arg_type(0).get_charset().as_bytes());
    Ok(Some(()))
}

/// `builtinCharsetSig` (`pbCode = 0`, non-vectorized).
pub static builtinCharsetSig: SigDesc = SigDesc {
    name: "builtinCharsetSig",
    pb_code: 0,
    vectorized: false,
    drivers: CHARSET_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `coercibilityFunctionClass`.
#[derive(Debug)]
pub struct CoercibilityFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `coercibility`.
pub static COERCIBILITY_CLASS: CoercibilityFunctionClass = CoercibilityFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Coercibility,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CoercibilityFunctionClass {
    // go: coercibilityFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let arg_tp = args[0].get_type(&*ctx.get_eval_ctx()).eval_type();
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[arg_tp])?;
        Ok(bf.with_sig(&builtinCoercibilitySig))
    }
}

/// `evalInt` evaluates `COERCIBILITY(expr)` from `args[0]`'s static coercibility without evaluating `args[0]`.
// go: builtinCoercibilitySig.evalInt L1
// go: builtinCoercibilitySig.Clone L2 (BuiltinFunc::clone_from_base)
#[eval_fn(Int, lazy, novec)]
pub fn coercibility_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    Ok(Some(i64::from(f.args[0].coercibility().0)))
}

/// `builtinCoercibilitySig` (`pbCode = 0`, non-vectorized).
pub static builtinCoercibilitySig: SigDesc = SigDesc {
    name: "builtinCoercibilitySig",
    pb_code: 0,
    vectorized: false,
    drivers: COERCIBILITY_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

/// `collationFunctionClass`.
#[derive(Debug)]
pub struct CollationFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `collation`.
pub static COLLATION_CLASS: CollationFunctionClass = CollationFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Collation,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for CollationFunctionClass {
    // go: collationFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let arg_tps: Vec<_> = args
            .iter()
            .map(|arg| arg.get_type(&*eval_ctx).eval_type())
            .collect();
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &arg_tps)?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        tp.set_flen(64);
        Ok(bf.with_sig(&builtinCollationSig))
    }
}

/// `evalString` evaluates `COLLATION(expr)` from `args[0]`'s static type without evaluating `args[0]`.
// go: builtinCollationSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCollationSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn collation_eval(
    _ctx: &dyn EvalContext,
    f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(f.arg_type(0).get_collate().as_bytes());
    Ok(Some(()))
}

/// `builtinCollationSig` (`pbCode = 0`, non-vectorized).
pub static builtinCollationSig: SigDesc = SigDesc {
    name: "builtinCollationSig",
    pb_code: 0,
    vectorized: false,
    drivers: COLLATION_EVAL,
    args_fallback: crate::eval::ArgsFallback::None,
};

// =========================================================================
// MISC5a: Session/environment info, formatting, BENCHMARK, SQL digest funcs
// =========================================================================

// glue: resolves ServerVersion per R35, guarding against the pre-init placeholder string
fn resolved_server_version() -> String {
    let v = tidb_base::mysql::ServerVersion.read().clone();
    if v.ends_with("v8.4.0-this-is-a-placeholder") {
        tidb_log::default_server_version()
    } else {
        v
    }
}

// ---------------------------------------------------------------- DATABASE / SCHEMA

/// `databaseFunctionClass`.
#[derive(Debug)]
pub struct DatabaseFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `database`.
pub static DATABASE_CLASS: DatabaseFunctionClass = DatabaseFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Database,
        min_args: 0,
        max_args: 0,
    },
};

/// The function class of `schema` (alias of `database`).
pub static SCHEMA_CLASS: DatabaseFunctionClass = DatabaseFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Schema,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for DatabaseFunctionClass {
    // go: databaseFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(64);
        Ok(bf.with_sig(&builtinDatabaseSig))
    }
}

// go: builtinDatabaseSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinDatabaseSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn database_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let current_db = ctx.current_db();
    if current_db.is_empty() {
        return Ok(None);
    }
    out.extend_from_slice(current_db.as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinDatabaseSig.vecEvalString L1
fn database_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let current_db = ctx.current_db();
    result.reserve_string(n);
    if current_db.is_empty() {
        for _ in 0..n {
            result.append_null();
        }
    } else {
        for _ in 0..n {
            result.append_string(current_db.as_bytes());
        }
    }
    Ok(())
}

/// `builtinDatabaseSig` (`pbCode = 0` in `getFunction`; PB `Database = 4521` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinDatabaseSig.vectorized L2 (SigDesc.vectorized)
pub static builtinDatabaseSig: SigDesc = SigDesc {
    name: "builtinDatabaseSig",
    pb_code: 0,
    vectorized: true,
    drivers: DATABASE_EVAL,
    args_fallback: ArgsFallback::OwnArgs(database_vec_eval_string),
};

// ---------------------------------------------------------------- FOUND_ROWS

/// `foundRowsFunctionClass`.
#[derive(Debug)]
pub struct FoundRowsFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `found_rows`.
pub static FOUND_ROWS_CLASS: FoundRowsFunctionClass = FoundRowsFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FoundRows,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for FoundRowsFunctionClass {
    // go: foundRowsFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[])?;
        Arc::make_mut(&mut bf.tp).add_flag(UnsignedFlag);
        Ok(bf.with_sig(&builtinFoundRowsSig))
    }
}

// go: builtinFoundRowsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFoundRowsSig.evalInt L1
#[eval_fn(Int, lazy, novec)]
pub fn found_rows_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let data = SessionVarsPropReader.get_session_vars(ctx)?;
    Ok(Some(data.last_found_rows() as i64))
}

// go: pkg/expression/builtin_info_vec.go builtinFoundRowsSig.vecEvalInt L1
fn found_rows_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let data = SessionVarsPropReader.get_session_vars(ctx)?;
    let last_found_rows = data.last_found_rows() as i64;
    let n = input.num_rows();
    result.resize_int64(n, false);
    for slot in result.int64s_mut() {
        *slot = last_found_rows.into();
    }
    Ok(())
}

/// `builtinFoundRowsSig` (`pbCode = 0` in `getFunction`; PB `FoundRows = 4522` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinFoundRowsSig.vectorized L2 (SigDesc.vectorized)
pub static builtinFoundRowsSig: SigDesc = SigDesc {
    name: "builtinFoundRowsSig",
    pb_code: 0,
    vectorized: true,
    drivers: FOUND_ROWS_EVAL,
    args_fallback: ArgsFallback::OwnArgs(found_rows_vec_eval_int),
};

// ---------------------------------------------------------------- CURRENT_USER

/// `currentUserFunctionClass`.
#[derive(Debug)]
pub struct CurrentUserFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `current_user`.
pub static CURRENT_USER_CLASS: CurrentUserFunctionClass = CurrentUserFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CurrentUser,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for CurrentUserFunctionClass {
    // go: currentUserFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(64);
        Ok(bf.with_sig(&builtinCurrentUserSig))
    }
}

// go: builtinCurrentUserSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCurrentUserSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn current_user_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(user) = CurrentUserPropReader.current_user(ctx)? else {
        return Err(Error::plain("Missing session variable when eval builtin"));
    };
    out.extend_from_slice(user.to_string().as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinCurrentUserSig.vecEvalString L1
fn current_user_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let user = CurrentUserPropReader.current_user(ctx)?;
    result.reserve_string(n);
    let Some(user) = user else {
        return Err(Error::plain("Missing session variable when eval builtin"));
    };
    let s = user.to_string();
    for _ in 0..n {
        result.append_string(s.as_bytes());
    }
    Ok(())
}

/// `builtinCurrentUserSig` (`pbCode = 0` in `getFunction`; PB `CurrentUser = 4523` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinCurrentUserSig.vectorized L2 (SigDesc.vectorized)
pub static builtinCurrentUserSig: SigDesc = SigDesc {
    name: "builtinCurrentUserSig",
    pb_code: 0,
    vectorized: true,
    drivers: CURRENT_USER_EVAL,
    args_fallback: ArgsFallback::OwnArgs(current_user_vec_eval_string),
};

// ---------------------------------------------------------------- CURRENT_ROLE

/// `currentRoleFunctionClass`.
#[derive(Debug)]
pub struct CurrentRoleFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `current_role`.
pub static CURRENT_ROLE_CLASS: CurrentRoleFunctionClass = CurrentRoleFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::CurrentRole,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for CurrentRoleFunctionClass {
    // go: currentRoleFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(64);
        Ok(bf.with_sig(&builtinCurrentRoleSig))
    }
}

// glue: shared formatting for CURRENT_ROLE()
fn format_active_roles(roles: &[tidb_parser::auth::RoleIdentity]) -> String {
    if roles.is_empty() {
        return "NONE".to_owned();
    }
    let mut sorted_res: Vec<String> = roles.iter().map(|r| r.to_string()).collect();
    sorted_res.sort();
    sorted_res.join(",")
}

// go: builtinCurrentRoleSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCurrentRoleSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn current_role_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let roles = CurrentUserPropReader.active_roles(ctx)?;
    out.extend_from_slice(format_active_roles(&roles).as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinCurrentRoleSig.vecEvalString L1
fn current_role_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let roles = CurrentUserPropReader.active_roles(ctx)?;
    result.reserve_string(n);
    let res = format_active_roles(&roles);
    for _ in 0..n {
        result.append_string(res.as_bytes());
    }
    Ok(())
}

/// `builtinCurrentRoleSig` (`pbCode = 0`, vectorized).
// go: pkg/expression/builtin_info_vec.go builtinCurrentRoleSig.vectorized L2 (SigDesc.vectorized)
pub static builtinCurrentRoleSig: SigDesc = SigDesc {
    name: "builtinCurrentRoleSig",
    pb_code: 0,
    vectorized: true,
    drivers: CURRENT_ROLE_EVAL,
    args_fallback: ArgsFallback::OwnArgs(current_role_vec_eval_string),
};

// ---------------------------------------------------------------- CURRENT_RESOURCE_GROUP

/// `currentResourceGroupFunctionClass`.
#[derive(Debug)]
pub struct CurrentResourceGroupFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `current_resource_group`.
pub static CURRENT_RESOURCE_GROUP_CLASS: CurrentResourceGroupFunctionClass =
    CurrentResourceGroupFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::CurrentResourceGroup,
            min_args: 0,
            max_args: 0,
        },
    };

impl FunctionClass for CurrentResourceGroupFunctionClass {
    // go: currentResourceGroupFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(64);
        Ok(bf.with_sig(&builtinCurrentResourceGroupSig))
    }
}

/// `getHintResourceGroupName`: returns `StmtCtx.StmtHints.ResourceGroup` when `HasResourceGroup`
/// is set, else `StmtCtx.ResourceGroupName`.
// go: getHintResourceGroupName L2 (reads hint-aware value via ExprSessionVars::hint_resource_group_name)
fn get_hint_resource_group_name(vars: &dyn ExprSessionVars) -> String {
    vars.hint_resource_group_name()
}

// go: builtinCurrentResourceGroupSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinCurrentResourceGroupSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn current_resource_group_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let data = SessionVarsPropReader.get_session_vars(ctx)?;
    out.extend_from_slice(get_hint_resource_group_name(data.as_ref()).as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinCurrentResourceGroupSig.vecEvalString L1
fn current_resource_group_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let data = SessionVarsPropReader.get_session_vars(ctx)?;
    let n = input.num_rows();
    result.reserve_string(n);
    let group_name = get_hint_resource_group_name(data.as_ref());
    for _ in 0..n {
        result.append_string(group_name.as_bytes());
    }
    Ok(())
}

/// `builtinCurrentResourceGroupSig` (`pbCode = 0`, vectorized).
// go: pkg/expression/builtin_info_vec.go builtinCurrentResourceGroupSig.vectorized L2 (SigDesc.vectorized)
pub static builtinCurrentResourceGroupSig: SigDesc = SigDesc {
    name: "builtinCurrentResourceGroupSig",
    pb_code: 0,
    vectorized: true,
    drivers: CURRENT_RESOURCE_GROUP_EVAL,
    args_fallback: ArgsFallback::OwnArgs(current_resource_group_vec_eval_string),
};

// ---------------------------------------------------------------- USER / SESSION_USER / SYSTEM_USER

/// `userFunctionClass`.
#[derive(Debug)]
pub struct UserFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `user`.
pub static USER_CLASS: UserFunctionClass = UserFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::User,
        min_args: 0,
        max_args: 0,
    },
};

/// The function class of `session_user`.
pub static SESSION_USER_CLASS: UserFunctionClass = UserFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SessionUser,
        min_args: 0,
        max_args: 0,
    },
};

/// The function class of `system_user`.
pub static SYSTEM_USER_CLASS: UserFunctionClass = UserFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::SystemUser,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for UserFunctionClass {
    // go: userFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(64);
        Ok(bf.with_sig(&builtinUserSig))
    }
}

// go: builtinUserSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinUserSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn user_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(user) = CurrentUserPropReader.current_user(ctx)? else {
        return Err(Error::plain("Missing session variable when eval builtin"));
    };
    out.extend_from_slice(user.login_string().as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinUserSig.vecEvalString L1
fn user_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let Some(user) = CurrentUserPropReader.current_user(ctx)? else {
        return Err(Error::plain("Missing session variable when eval builtin"));
    };
    result.reserve_string(n);
    let s = user.login_string();
    for _ in 0..n {
        result.append_string(s.as_bytes());
    }
    Ok(())
}

/// `builtinUserSig` (`pbCode = 0` in `getFunction`; PB `User = 4524` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinUserSig.vectorized L2 (SigDesc.vectorized)
pub static builtinUserSig: SigDesc = SigDesc {
    name: "builtinUserSig",
    pb_code: 0,
    vectorized: true,
    drivers: USER_EVAL,
    args_fallback: ArgsFallback::OwnArgs(user_vec_eval_string),
};

// ---------------------------------------------------------------- CONNECTION_ID

/// `connectionIDFunctionClass`.
#[derive(Debug)]
pub struct ConnectionIDFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `connection_id`.
pub static CONNECTION_ID_CLASS: ConnectionIDFunctionClass = ConnectionIDFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::ConnectionID,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for ConnectionIDFunctionClass {
    // go: connectionIDFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[])?;
        Arc::make_mut(&mut bf.tp).add_flag(UnsignedFlag);
        Ok(bf.with_sig(&builtinConnectionIDSig))
    }
}

// go: builtinConnectionIDSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinConnectionIDSig.evalInt L1
#[eval_fn(Int, lazy, novec)]
pub fn connection_id_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let data = SessionVarsPropReader.get_session_vars(ctx)?;
    Ok(Some(data.connection_id() as i64))
}

// go: pkg/expression/builtin_info_vec.go builtinConnectionIDSig.vecEvalInt L1
fn connection_id_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let data = SessionVarsPropReader.get_session_vars(ctx)?;
    let n = input.num_rows();
    let conn_id = data.connection_id() as i64;
    result.resize_int64(n, false);
    for slot in result.int64s_mut() {
        *slot = conn_id.into();
    }
    Ok(())
}

/// `builtinConnectionIDSig` (`pbCode = 0` in `getFunction`; PB `ConnectionID = 4525` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinConnectionIDSig.vectorized L2 (SigDesc.vectorized)
pub static builtinConnectionIDSig: SigDesc = SigDesc {
    name: "builtinConnectionIDSig",
    pb_code: 0,
    vectorized: true,
    drivers: CONNECTION_ID_EVAL,
    args_fallback: ArgsFallback::OwnArgs(connection_id_vec_eval_int),
};

// ---------------------------------------------------------------- LAST_INSERT_ID

/// `lastInsertIDFunctionClass`.
#[derive(Debug)]
pub struct LastInsertIDFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `last_insert_id`.
pub static LAST_INSERT_ID_CLASS: LastInsertIDFunctionClass = LastInsertIDFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LastInsertId,
        min_args: 0,
        max_args: 1,
    },
};

impl FunctionClass for LastInsertIDFunctionClass {
    // go: lastInsertIDFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let has_arg = args.len() == 1;
        let arg_tps: &[tidb_parser::types::EvalType] = if has_arg { &[ETInt] } else { &[] };
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, arg_tps)?;
        Arc::make_mut(&mut bf.tp).add_flag(UnsignedFlag);
        if has_arg {
            Ok(bf.with_sig(&builtinLastInsertIDWithIDSig))
        } else {
            Ok(bf.with_sig(&builtinLastInsertIDSig))
        }
    }
}

// go: builtinLastInsertIDSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLastInsertIDSig.evalInt L1
#[eval_fn(Int, lazy, novec)]
pub fn last_insert_id_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    Ok(Some(vars.prev_last_insert_id() as i64))
}

// go: pkg/expression/builtin_info_vec.go builtinLastInsertIDSig.vecEvalInt L1
fn last_insert_id_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let n = input.num_rows();
    let res = vars.prev_last_insert_id() as i64;
    result.resize_int64(n, false);
    for slot in result.int64s_mut() {
        *slot = res.into();
    }
    Ok(())
}

/// `builtinLastInsertIDSig` (`ScalarFuncSig_LastInsertID` = 4526).
// go: pkg/expression/builtin_info_vec.go builtinLastInsertIDSig.vectorized L2 (SigDesc.vectorized)
pub static builtinLastInsertIDSig: SigDesc = SigDesc {
    name: "builtinLastInsertIDSig",
    pb_code: 4526,
    vectorized: true,
    drivers: LAST_INSERT_ID_EVAL,
    args_fallback: ArgsFallback::OwnArgs(last_insert_id_vec_eval_int),
};

// go: builtinLastInsertIDWithIDSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLastInsertIDWithIDSig.evalInt L1
#[eval_fn(Int, lazy, novec, args(Int))]
pub fn last_insert_id_with_id_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let Some(res) = args.int(ctx, 0)? else {
        return Ok(None);
    };
    vars.set_last_insert_id(res as u64);
    Ok(Some(res))
}

// go: pkg/expression/builtin_info_vec.go builtinLastInsertIDWithIDSig.vecEvalInt L1
fn last_insert_id_with_id_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    _input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    eval_arg(0, result)?;
    let i64s = result.int64s();
    for i in (0..i64s.len()).rev() {
        if !result.is_null(i) {
            vars.set_last_insert_id(i64s[i].get() as u64);
            break;
        }
    }
    Ok(())
}

/// `builtinLastInsertIDWithIDSig` (`ScalarFuncSig_LastInsertIDWithID` = 4527).
// go: pkg/expression/builtin_info_vec.go builtinLastInsertIDWithIDSig.vectorized L2 (SigDesc.vectorized)
pub static builtinLastInsertIDWithIDSig: SigDesc = SigDesc {
    name: "builtinLastInsertIDWithIDSig",
    pb_code: 4527,
    vectorized: true,
    drivers: LAST_INSERT_ID_WITH_ID_EVAL,
    args_fallback: ArgsFallback::OwnArgs(last_insert_id_with_id_vec_eval_int),
};

// ---------------------------------------------------------------- VERSION / TIDB_VERSION

/// `versionFunctionClass`.
#[derive(Debug)]
pub struct VersionFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `version`.
pub static VERSION_CLASS: VersionFunctionClass = VersionFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Version,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for VersionFunctionClass {
    // go: versionFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        Arc::make_mut(&mut bf.tp).set_flen(64);
        Ok(bf.with_sig(&builtinVersionSig))
    }
}

// go: builtinVersionSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinVersionSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn version_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(resolved_server_version().as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinVersionSig.vecEvalString L1
fn version_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let ver = resolved_server_version();
    result.reserve_string(n);
    for _ in 0..n {
        result.append_string(ver.as_bytes());
    }
    Ok(())
}

/// `builtinVersionSig` (`pbCode = 0` in `getFunction`; PB `Version = 4528` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinVersionSig.vectorized L2 (SigDesc.vectorized)
pub static builtinVersionSig: SigDesc = SigDesc {
    name: "builtinVersionSig",
    pb_code: 0,
    vectorized: true,
    drivers: VERSION_EVAL,
    args_fallback: ArgsFallback::OwnArgs(version_vec_eval_string),
};

/// `tidbVersionFunctionClass`.
#[derive(Debug)]
pub struct TiDBVersionFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_version`.
pub static TIDB_VERSION_CLASS: TiDBVersionFunctionClass = TiDBVersionFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBVersion,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for TiDBVersionFunctionClass {
    // go: tidbVersionFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[])?;
        let info = tidb_log::get_tidb_info(&tidb_base::config::get_global_config());
        Arc::make_mut(&mut bf.tp).set_flen(info.len() as isize);
        Ok(bf.with_sig(&builtinTiDBVersionSig))
    }
}

// go: builtinTiDBVersionSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBVersionSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn tidb_version_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let info = tidb_log::get_tidb_info(&tidb_base::config::get_global_config());
    out.extend_from_slice(info.as_bytes());
    Ok(Some(()))
}

// go: pkg/expression/builtin_info_vec.go builtinTiDBVersionSig.vecEvalString L1
fn tidb_version_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    result.reserve_string(n);
    let info = tidb_log::get_tidb_info(&tidb_base::config::get_global_config());
    for _ in 0..n {
        result.append_string(info.as_bytes());
    }
    Ok(())
}

/// `builtinTiDBVersionSig` (`pbCode = 0` in `getFunction`; PB `TiDBVersion = 4529` via `distsql_builtin`).
// go: pkg/expression/builtin_info_vec.go builtinTiDBVersionSig.vectorized L2 (SigDesc.vectorized)
pub static builtinTiDBVersionSig: SigDesc = SigDesc {
    name: "builtinTiDBVersionSig",
    pb_code: 0,
    vectorized: true,
    drivers: TIDB_VERSION_EVAL,
    args_fallback: ArgsFallback::OwnArgs(tidb_version_vec_eval_string),
};

// ---------------------------------------------------------------- TIDB_IS_DDL_OWNER

/// `tidbIsDDLOwnerFunctionClass`.
#[derive(Debug)]
pub struct TiDBIsDDLOwnerFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_is_ddl_owner`.
pub static TIDB_IS_DDL_OWNER_CLASS: TiDBIsDDLOwnerFunctionClass = TiDBIsDDLOwnerFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBIsDDLOwner,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for TiDBIsDDLOwnerFunctionClass {
    // go: tidbIsDDLOwnerFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[])?;
        Ok(bf.with_sig(&builtinTiDBIsDDLOwnerSig))
    }
}

// go: builtinTiDBIsDDLOwnerSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBIsDDLOwnerSig.evalInt L1
#[eval_fn(Int, lazy, novec)]
pub fn tidb_is_ddl_owner_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let is_owner = DDLOwnerPropReader.is_ddl_owner(ctx)?;
    Ok(Some(i64::from(is_owner)))
}

// go: pkg/expression/builtin_info_vec.go builtinTiDBIsDDLOwnerSig.vecEvalInt L1
fn tidb_is_ddl_owner_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let is_owner = DDLOwnerPropReader.is_ddl_owner(ctx)?;
    let res = i64::from(is_owner);
    result.resize_int64(n, false);
    for slot in result.int64s_mut() {
        *slot = res.into();
    }
    Ok(())
}

/// `builtinTiDBIsDDLOwnerSig` (`pbCode = 0`, vectorized).
// go: pkg/expression/builtin_info_vec.go builtinTiDBIsDDLOwnerSig.vectorized L2 (SigDesc.vectorized)
pub static builtinTiDBIsDDLOwnerSig: SigDesc = SigDesc {
    name: "builtinTiDBIsDDLOwnerSig",
    pb_code: 0,
    vectorized: true,
    drivers: TIDB_IS_DDL_OWNER_EVAL,
    args_fallback: ArgsFallback::OwnArgs(tidb_is_ddl_owner_vec_eval_int),
};

// ---------------------------------------------------------------- ROW_COUNT

/// `rowCountFunctionClass`.
#[derive(Debug)]
pub struct RowCountFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `row_count`.
pub static ROW_COUNT_CLASS: RowCountFunctionClass = RowCountFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::RowCount,
        min_args: 0,
        max_args: 0,
    },
};

impl FunctionClass for RowCountFunctionClass {
    // go: rowCountFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[])?;
        Ok(bf.with_sig(&builtinRowCountSig))
    }
}

// go: builtinRowCountSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinRowCountSig.evalInt L1
#[eval_fn(Int, lazy, novec)]
pub fn row_count_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    _args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    Ok(Some(vars.prev_affected_rows()))
}

// go: pkg/expression/builtin_info_vec.go builtinRowCountSig.vecEvalInt L1
fn row_count_vec_eval_int(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    _eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let n = input.num_rows();
    let res = vars.prev_affected_rows();
    result.resize_int64(n, false);
    for slot in result.int64s_mut() {
        *slot = res.into();
    }
    Ok(())
}

/// `builtinRowCountSig` (`ScalarFuncSig_RowCount` = 4530).
// go: pkg/expression/builtin_info_vec.go builtinRowCountSig.vectorized L2 (SigDesc.vectorized)
pub static builtinRowCountSig: SigDesc = SigDesc {
    name: "builtinRowCountSig",
    pb_code: 4530,
    vectorized: true,
    drivers: ROW_COUNT_EVAL,
    args_fallback: ArgsFallback::OwnArgs(row_count_vec_eval_int),
};

// ---------------------------------------------------------------- FORMAT_BYTES / FORMAT_NANO_TIME

/// `formatBytesFunctionClass`.
#[derive(Debug)]
pub struct FormatBytesFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `format_bytes`.
pub static FORMAT_BYTES_CLASS: FormatBytesFunctionClass = FormatBytesFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FormatBytes,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for FormatBytesFunctionClass {
    // go: formatBytesFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETReal])?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        Ok(bf.with_sig(&builtinFormatBytesSig))
    }
}

// go: builtinFormatBytesSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFormatBytesSig.evalString L1
#[eval_fn(String, novec)]
pub fn format_bytes_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: f64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(get_format_bytes(val).as_bytes());
    Ok(Some(()))
}

/// `builtinFormatBytesSig` (`pbCode = 0`, non-vectorized).
pub static builtinFormatBytesSig: SigDesc = SigDesc {
    name: "builtinFormatBytesSig",
    pb_code: 0,
    vectorized: false,
    drivers: FORMAT_BYTES_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `formatNanoTimeFunctionClass`.
#[derive(Debug)]
pub struct FormatNanoTimeFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `format_nano_time`.
pub static FORMAT_NANO_TIME_CLASS: FormatNanoTimeFunctionClass = FormatNanoTimeFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::FormatNanoTime,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for FormatNanoTimeFunctionClass {
    // go: formatNanoTimeFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETReal])?;
        let (chs, coll) = ctx.get_charset_info();
        let tp = Arc::make_mut(&mut bf.tp);
        tp.set_charset(&chs);
        tp.set_collate(&coll);
        Ok(bf.with_sig(&builtinFormatNanoTimeSig))
    }
}

// go: builtinFormatNanoTimeSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinFormatNanoTimeSig.evalString L1
#[eval_fn(String, novec)]
pub fn format_nano_time_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    val: f64,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    out.extend_from_slice(get_format_nano_time(val).as_bytes());
    Ok(Some(()))
}

/// `builtinFormatNanoTimeSig` (`pbCode = 0`, non-vectorized).
pub static builtinFormatNanoTimeSig: SigDesc = SigDesc {
    name: "builtinFormatNanoTimeSig",
    pb_code: 0,
    vectorized: false,
    drivers: FORMAT_NANO_TIME_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- BENCHMARK

/// `benchmarkFunctionClass`.
#[derive(Debug)]
pub struct BenchmarkFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `benchmark`.
pub static BENCHMARK_CLASS: BenchmarkFunctionClass = BenchmarkFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Benchmark,
        min_args: 2,
        max_args: 2,
    },
};

impl FunctionClass for BenchmarkFunctionClass {
    // go: benchmarkFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let same_eval_type = args[1].get_type(&*eval_ctx).eval_type();
        let mut const_loop_count = 0i64;
        if let Expr::Constant(con) = &*args[0]
            && con.value.kind() == KindInt64
        {
            let st = EvalState::new();
            if let Ok(Some(lc)) = args[0].eval_int(&*eval_ctx, &st, Row::default()) {
                const_loop_count = lc;
            }
        }
        let bf = new_base_builtin_func_with_tp(
            ctx,
            self.base.func_name,
            args,
            ETInt,
            &[ETInt, same_eval_type],
        )?;
        let mut bf = bf.with_sig(&builtinBenchmarkSig);
        bf.extra = SigExtra::Benchmark { const_loop_count };
        Ok(bf)
    }
}

// glue: extract constLoopCount from SigExtra::Benchmark
fn benchmark_const_loop_count(b: &BuiltinFunc) -> i64 {
    match b.extra {
        SigExtra::Benchmark { const_loop_count } => const_loop_count,
        _ => unreachable!("benchmark called on non-BENCHMARK signature"),
    }
}

// go: builtinBenchmarkSig.Clone L2 (BuiltinFunc::clone_from_base copies SigExtra::Benchmark)
// go: builtinBenchmarkSig.evalInt L1
fn benchmark_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<i64>, Error> {
    let const_loop_count = benchmark_const_loop_count(b);
    let loop_count = if const_loop_count > 0 {
        const_loop_count
    } else {
        match b.args[0].eval_int(ctx, st, row)? {
            Some(lc) => lc,
            None => return Ok(None),
        }
    };
    if loop_count < 0 {
        return Ok(None);
    }

    let arg = &b.args[1];
    let eval_type = arg.get_type(ctx).eval_type();
    match eval_type {
        ETInt => {
            for _ in 0..loop_count {
                let _ = arg.eval_int(ctx, st, row)?;
            }
        }
        ETReal => {
            for _ in 0..loop_count {
                let _ = arg.eval_real(ctx, st, row)?;
            }
        }
        ETDecimal => {
            for _ in 0..loop_count {
                let _ = arg.eval_decimal(ctx, st, row)?;
            }
        }
        ETString => {
            for _ in 0..loop_count {
                let _ = arg.eval_string(ctx, st, row)?;
            }
        }
        ETDatetime | ETTimestamp => {
            for _ in 0..loop_count {
                let _ = arg.eval_time(ctx, st, row)?;
            }
        }
        ETDuration => {
            for _ in 0..loop_count {
                let _ = arg.eval_duration(ctx, st, row)?;
            }
        }
        ETJson => {
            for _ in 0..loop_count {
                let _ = arg.eval_json(ctx, st, row)?;
            }
        }
        other => {
            return Err(Error::plain(format!(
                "{} is not supported for BENCHMARK()",
                other.to_string()
            )));
        }
    }

    Ok(Some(0))
}

// glue: unreachable vec stub for SigDrivers::Int (vectorized BENCHMARK runs via OwnArgs)
fn benchmark_vec_stub(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _out: &mut Column,
) -> Result<(), Error> {
    Err(Error::plain("not implemented"))
}

// go: pkg/expression/builtin_info_vec.go builtinBenchmarkSig.vecEvalInt L1
fn benchmark_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    _st: &EvalState,
    eval_arg: &mut ArgColumnFn<'_>,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let n = input.num_rows();
    let loop_count = benchmark_const_loop_count(b);
    let eval_type = b.args[1].get_type(ctx).eval_type();
    match eval_type {
        ETInt | ETReal | ETDecimal | ETString | ETDatetime | ETTimestamp | ETDuration | ETJson => {}
        other => {
            return Err(Error::plain(format!(
                "{} is not supported for BENCHMARK()",
                other.to_string()
            )));
        }
    }
    let mut buf = rt::empty_column();
    for _ in 0..loop_count {
        eval_arg(1, &mut buf)?;
    }
    result.resize_int64(n, false);
    Ok(())
}

/// `builtinBenchmarkSig` (`pbCode = 0`, dynamically vectorized via `BuiltinFunc::vectorized`).
pub static builtinBenchmarkSig: SigDesc = SigDesc {
    name: "builtinBenchmarkSig",
    pb_code: 0,
    vectorized: false,
    drivers: SigDrivers::Int {
        row: benchmark_eval_int,
        vec: benchmark_vec_stub,
        args: &[],
    },
    args_fallback: ArgsFallback::OwnArgs(benchmark_vec_eval_int),
};

// ---------------------------------------------------------------- TIDB_ENCODE_SQL_DIGEST

/// `tidbEncodeSQLDigestFunctionClass`.
#[derive(Debug)]
pub struct TiDBEncodeSQLDigestFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_encode_sql_digest`.
pub static TIDB_ENCODE_SQL_DIGEST_CLASS: TiDBEncodeSQLDigestFunctionClass =
    TiDBEncodeSQLDigestFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::TiDBEncodeSQLDigest,
            min_args: 1,
            max_args: 1,
        },
    };

impl FunctionClass for TiDBEncodeSQLDigestFunctionClass {
    // go: tidbEncodeSQLDigestFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        Ok(bf.with_sig(&builtinTiDBEncodeSQLDigestSig))
    }
}

// go: builtinTiDBEncodeSQLDigestSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBEncodeSQLDigestSig.evalString L1
#[eval_fn(String, novec)]
pub fn tidb_encode_sql_digest_eval(
    _ctx: &dyn EvalContext,
    _f: &impl SigView,
    org_sql: &[u8],
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let digest = tidb_parser::digest_hash_bytes(org_sql);
    out.extend_from_slice(digest.string().as_bytes());
    Ok(Some(()))
}

/// `builtinTiDBEncodeSQLDigestSig` (`pbCode = 0`, non-vectorized).
pub static builtinTiDBEncodeSQLDigestSig: SigDesc = SigDesc {
    name: "builtinTiDBEncodeSQLDigestSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_ENCODE_SQL_DIGEST_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------- TIDB_DECODE_SQL_DIGESTS

/// `tidbDecodeSQLDigestsFunctionClass`.
#[derive(Debug)]
pub struct TiDBDecodeSQLDigestsFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_decode_sql_digests`.
pub static TIDB_DECODE_SQL_DIGESTS_CLASS: TiDBDecodeSQLDigestsFunctionClass =
    TiDBDecodeSQLDigestsFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::TiDBDecodeSQLDigests,
            min_args: 1,
            max_args: 2,
        },
    };

impl FunctionClass for TiDBDecodeSQLDigestsFunctionClass {
    // go: tidbDecodeSQLDigestsFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let priv_checker = PrivilegeCheckerPropReader.get_privilege_checker(&*eval_ctx)?;
        if !priv_checker.request_verification("", "", "", ProcessPriv) {
            return Err(errSpecificAccessDenied.gen_with_stack_by_args(vec![Arg::from("PROCESS")]));
        }
        let arg_tps: &[tidb_parser::types::EvalType] = if args.len() > 1 {
            &[ETString, ETInt]
        } else {
            &[ETString]
        };
        let bf = new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, arg_tps)?;
        Ok(bf.with_sig(&builtinTiDBDecodeSQLDigestsSig))
    }
}

// go: builtinTiDBDecodeSQLDigestsSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBDecodeSQLDigestsSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn tidb_decode_sql_digests_eval(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let priv_checker = PrivilegeCheckerPropReader.get_privilege_checker(ctx)?;
    if !priv_checker.request_verification("", "", "", ProcessPriv) {
        return Err(errSpecificAccessDenied.gen_with_stack_by_args(vec![Arg::from("PROCESS")]));
    }

    let Some(digests_bytes) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let digests_bytes = digests_bytes.into_owned();

    let mut stmt_truncate_length = 0i64;
    if f.args.len() > 1
        && let Some(v) = args.int(ctx, 1)?
    {
        stmt_truncate_length = v;
    }

    // Go: `var digests []any; err = json.Unmarshal([]byte(digestsStr), &digests)`
    // Note: Go accepts `null` into `[]any` (leaving a nil/empty slice -> marshals to `[]`).
    let digests: Vec<gojson::Value> = match gojson::unmarshal(&digests_bytes) {
        Ok(gojson::Value::Array(ref mut arr)) => std::mem::take(arr),
        Ok(gojson::Value::Null) => Vec::new(),
        _ => {
            const ERR_MSG_MAX_LENGTH: usize = 32;
            let preview = if digests_bytes.len() > ERR_MSG_MAX_LENGTH {
                let mut v = digests_bytes[..ERR_MSG_MAX_LENGTH].to_vec();
                v.extend_from_slice(b"...");
                v
            } else {
                digests_bytes
            };
            let tc = type_ctx(ctx);
            tc.append_warning(errIncorrectArgs.fast_gen(
                "The argument can't be unmarshalled as JSON array: '%s'",
                vec![Arg::go_string(preview)],
            ));
            return Ok(None);
        }
    };

    let mut retriever = SQLDigestTextRetriever::new();
    for item in &digests {
        if let gojson::Value::String(digest) = item {
            retriever
                .sql_digests_map
                .insert(digest.clone(), String::new());
        }
    }

    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    // Go clamps `timeout = min(max_execution_time, 20s)` (default 20s when 0) and creates a
    // `context.WithTimeout` for `RetrieveGlobal`; `SQLExecutor::exec_restricted_sql` does not yet
    // carry a deadline context (waits for `D00.3` `GetRestrictedSQLExecutor`).
    let _timeout_ms = match vars.max_execution_time() {
        0 => 20_000,
        ms if ms > 20_000 => 20_000,
        ms => ms,
    };

    let exec = SQLExecutorPropReader.get_sql_executor(ctx)?;
    if let Err(err) = retriever.retrieve_global(Some(exec.as_ref())) {
        if tidb_sessionctx::expropt::is_sql_digests_need_fetch(&err) {
            return Err(err);
        }
        let raw_msg = err.error();
        if raw_msg == b"context deadline exceeded" || raw_msg == b"context canceled" {
            return Err(errUnknown.gen_with_stack(
                "Retrieving cancelled internally with error: %v",
                vec![Arg::go_string(raw_msg)],
            ));
        }
        let tc = type_ctx(ctx);
        tc.append_warning(errUnknown.fast_gen(
            "Retrieving statements information failed with error: %v",
            vec![Arg::go_string(raw_msg)],
        ));
        return Ok(None);
    }

    // Marshal the result array with Go `encoding/json.Marshal` semantics: HTML-escape
    // `<`/`>`/`&`, and emit `\ufffd` for each invalid UTF-8 byte produced by raw byte-slice
    // truncation (`stmt[:stmtTruncateLength] + "..."`).
    let mut encoded = String::with_capacity(digests.len() * 16 + 2);
    encoded.push('[');
    for (idx, item) in digests.iter().enumerate() {
        if idx > 0 {
            encoded.push(',');
        }
        if let gojson::Value::String(digest) = item
            && let Some(stmt) = retriever.sql_digests_map.get(digest)
            && !stmt.is_empty()
        {
            if stmt_truncate_length > 0 && (stmt.len() as i64) > stmt_truncate_length {
                let mut trunc = stmt.as_bytes()[..stmt_truncate_length as usize].to_vec();
                trunc.extend_from_slice(b"...");
                gojson::append_go_string(&mut encoded, &trunc);
            } else {
                gojson::append_go_string(&mut encoded, stmt.as_bytes());
            }
        } else {
            encoded.push_str("null");
        }
    }
    encoded.push(']');
    out.extend_from_slice(encoded.as_bytes());
    Ok(Some(()))
}

/// `builtinTiDBDecodeSQLDigestsSig` (`pbCode = 0`, non-vectorized).
pub static builtinTiDBDecodeSQLDigestsSig: SigDesc = SigDesc {
    name: "builtinTiDBDecodeSQLDigestsSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_DECODE_SQL_DIGESTS_EVAL,
    args_fallback: ArgsFallback::None,
};

// ============================================================================
// MISC5b-1: Key Codec (`TIDB_DECODE_KEY`, `TIDB_ENCODE_RECORD_KEY`,
// `TIDB_ENCODE_INDEX_KEY`) + `LASTVAL` / `getSchemaAndSequence`
// ============================================================================

/// Hook signature for Go's `expression.DecodeKeyFromString` (`pkg/planner/core/expression_codec_fn.go`).
pub type DecodeKeyFromStringFn =
    dyn Fn(&TypeContext, Option<&MetaOnlyInfoSchemaRef>, &[u8]) -> Vec<u8> + Send + Sync;

/// Hook signature for Go's `expression.EncodeRecordKeyFromRow` (`pkg/planner/core/expression_codec_fn.go`).
pub type EncodeRecordKeyFromRowFn = dyn Fn(
        &dyn EvalContext,
        &EvalState,
        &dyn PrivilegeChecker,
        Option<&MetaOnlyInfoSchemaRef>,
        &[ExprRef],
        Row<'_>,
    ) -> Result<Option<Vec<u8>>, Error>
    + Send
    + Sync;

/// Hook signature for Go's `expression.EncodeIndexKeyFromRow` (`pkg/planner/core/expression_codec_fn.go`).
pub type EncodeIndexKeyFromRowFn = dyn Fn(
        &dyn EvalContext,
        &EvalState,
        &dyn PrivilegeChecker,
        Option<&MetaOnlyInfoSchemaRef>,
        &[ExprRef],
        Row<'_>,
    ) -> Result<Option<Vec<u8>>, Error>
    + Send
    + Sync;

static DECODE_KEY_FROM_STRING: RwLock<Option<Arc<DecodeKeyFromStringFn>>> = RwLock::new(None);
static ENCODE_RECORD_KEY_FROM_ROW: RwLock<Option<Arc<EncodeRecordKeyFromRowFn>>> =
    RwLock::new(None);
static ENCODE_INDEX_KEY_FROM_ROW: RwLock<Option<Arc<EncodeIndexKeyFromRowFn>>> = RwLock::new(None);

/// Registers the planner's `DecodeKeyFromString` hook (idempotent; Go `core_init.go:83`).
// glue: Go package-level expression.DecodeKeyFromString hook registration
pub fn register_decode_key_from_string(f: Arc<DecodeKeyFromStringFn>) {
    let mut slot = DECODE_KEY_FROM_STRING
        .write()
        .unwrap_or_else(|e| e.into_inner());
    if slot.is_none() {
        *slot = Some(f);
    }
}

/// Registers the planner's `EncodeRecordKeyFromRow` hook (idempotent; Go `core_init.go:84`).
// glue: Go package-level expression.EncodeRecordKeyFromRow hook registration
pub fn register_encode_record_key_from_row(f: Arc<EncodeRecordKeyFromRowFn>) {
    let mut slot = ENCODE_RECORD_KEY_FROM_ROW
        .write()
        .unwrap_or_else(|e| e.into_inner());
    if slot.is_none() {
        *slot = Some(f);
    }
}

/// Registers the planner's `EncodeIndexKeyFromRow` hook (idempotent; Go `core_init.go:85`).
// glue: Go package-level expression.EncodeIndexKeyFromRow hook registration
pub fn register_encode_index_key_from_row(f: Arc<EncodeIndexKeyFromRowFn>) {
    let mut slot = ENCODE_INDEX_KEY_FROM_ROW
        .write()
        .unwrap_or_else(|e| e.into_inner());
    if slot.is_none() {
        *slot = Some(f);
    }
}

/// Replaces `DecodeKeyFromString` and returns the previous hook (for unit/govec tests).
// glue: test hook swapper for expression.DecodeKeyFromString
pub fn swap_decode_key_from_string(
    f: Option<Arc<DecodeKeyFromStringFn>>,
) -> Option<Arc<DecodeKeyFromStringFn>> {
    let mut slot = DECODE_KEY_FROM_STRING
        .write()
        .unwrap_or_else(|e| e.into_inner());
    std::mem::replace(&mut *slot, f)
}

/// Replaces `EncodeRecordKeyFromRow` and returns the previous hook (for unit/govec tests).
// glue: test hook swapper for expression.EncodeRecordKeyFromRow
pub fn swap_encode_record_key_from_row(
    f: Option<Arc<EncodeRecordKeyFromRowFn>>,
) -> Option<Arc<EncodeRecordKeyFromRowFn>> {
    let mut slot = ENCODE_RECORD_KEY_FROM_ROW
        .write()
        .unwrap_or_else(|e| e.into_inner());
    std::mem::replace(&mut *slot, f)
}

/// Replaces `EncodeIndexKeyFromRow` and returns the previous hook (for unit/govec tests).
// glue: test hook swapper for expression.EncodeIndexKeyFromRow
pub fn swap_encode_index_key_from_row(
    f: Option<Arc<EncodeIndexKeyFromRowFn>>,
) -> Option<Arc<EncodeIndexKeyFromRowFn>> {
    let mut slot = ENCODE_INDEX_KEY_FROM_ROW
        .write()
        .unwrap_or_else(|e| e.into_inner());
    std::mem::replace(&mut *slot, f)
}

// glue: lowercase hex encoding matching Go encoding/hex.EncodeToString
fn hex_encode_lower(bytes: &[u8]) -> Vec<u8> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    out
}

/// `tidbEncodeRecordKeyClass`.
#[derive(Debug)]
pub struct TiDBEncodeRecordKeyClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_encode_record_key`.
pub static TIDB_ENCODE_RECORD_KEY_CLASS: TiDBEncodeRecordKeyClass = TiDBEncodeRecordKeyClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBEncodeRecordKey,
        min_args: 3,
        max_args: -1,
    },
};

impl FunctionClass for TiDBEncodeRecordKeyClass {
    // go: tidbEncodeRecordKeyClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let mut eval_tps = Vec::with_capacity(args.len());
        eval_tps.push(ETString);
        eval_tps.push(ETString);
        for arg in &args[2..] {
            eval_tps.push(arg.get_type(&*eval_ctx).eval_type());
        }
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &eval_tps)?;
        Ok(bf.with_sig(&builtinTiDBEncodeRecordKeySig))
    }
}

// go: builtinTiDBEncodeRecordKeySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBEncodeRecordKeySig.evalString L1
fn tidb_encode_record_key_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let is = InfoSchemaPropReader.get_domain_info_schema(ctx)?;
    let hook = ENCODE_RECORD_KEY_FROM_ROW
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let Some(hook) = hook else {
        return Err(Error::plain("EncodeRecordKeyFromRow is not initialized"));
    };
    let priv_checker = PrivilegeCheckerPropReader.get_privilege_checker(ctx)?;
    match hook(ctx, st, priv_checker.as_ref(), is.as_ref(), &b.args, row) {
        Ok(Some(record_key)) => Ok(Some(hex_encode_lower(&record_key))),
        Ok(None) => Ok(None),
        Err(err) => {
            if plannererrors::ErrSpecificAccessDenied.equal(&err) {
                let Ok(sv) = SessionVarsPropReader.get_session_vars(ctx) else {
                    return Err(err);
                };
                let tbl_name = match b.args[1].eval_string(ctx, st, row) {
                    Ok(Some(name)) => name,
                    Ok(None) | Err(_) => return Err(err),
                };
                let (auth_user, auth_host) = sv
                    .user()
                    .map(|u| (u.auth_username, u.auth_hostname))
                    .unwrap_or_default();
                return Err(plannererrors::ErrTableaccessDenied.fast_gen_by_args(vec![
                    Arg::from("SELECT"),
                    Arg::from(auth_user),
                    Arg::from(auth_host),
                    Arg::go_string(tbl_name),
                ]));
            }
            Err(err)
        }
    }
}

// go: pkg/expression/builtin_info_vec.go builtinTiDBEncodeRecordKeySig.vecEvalString L1
fn tidb_encode_record_key_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _out: &mut Column,
) -> Result<(), Error> {
    Err(Error::plain("not implemented"))
}

/// `builtinTiDBEncodeRecordKeySig` (`pbCode = 0`, non-vectorized).
// go: pkg/expression/builtin_info_vec.go builtinTiDBEncodeRecordKeySig.vectorized L1
pub static builtinTiDBEncodeRecordKeySig: SigDesc = SigDesc {
    name: "builtinTiDBEncodeRecordKeySig",
    pb_code: 0,
    vectorized: false,
    drivers: SigDrivers::String {
        args: &[],
        row: tidb_encode_record_key_eval_string,
        vec: tidb_encode_record_key_vec_eval_string,
    },
    args_fallback: ArgsFallback::None,
};

/// `tidbEncodeIndexKeyClass`.
#[derive(Debug)]
pub struct TiDBEncodeIndexKeyClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_encode_index_key`.
pub static TIDB_ENCODE_INDEX_KEY_CLASS: TiDBEncodeIndexKeyClass = TiDBEncodeIndexKeyClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBEncodeIndexKey,
        min_args: 4,
        max_args: -1,
    },
};

impl FunctionClass for TiDBEncodeIndexKeyClass {
    // go: tidbEncodeIndexKeyClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let eval_ctx = ctx.get_eval_ctx();
        let mut eval_tps = Vec::with_capacity(args.len());
        eval_tps.push(ETString);
        eval_tps.push(ETString);
        eval_tps.push(ETString);
        for arg in &args[3..] {
            eval_tps.push(arg.get_type(&*eval_ctx).eval_type());
        }
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &eval_tps)?;
        Ok(bf.with_sig(&builtinTiDBEncodeIndexKeySig))
    }
}

// go: builtinTiDBEncodeIndexKeySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBEncodeIndexKeySig.evalString L1
fn tidb_encode_index_key_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let is = InfoSchemaPropReader.get_domain_info_schema(ctx)?;
    let hook = ENCODE_INDEX_KEY_FROM_ROW
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let Some(hook) = hook else {
        return Err(Error::plain("EncodeIndexKeyFromRow is not initialized"));
    };
    let priv_checker = PrivilegeCheckerPropReader.get_privilege_checker(ctx)?;
    match hook(ctx, st, priv_checker.as_ref(), is.as_ref(), &b.args, row) {
        Ok(Some(idx_key)) => Ok(Some(hex_encode_lower(&idx_key))),
        Ok(None) => Ok(None),
        Err(err) => {
            if plannererrors::ErrSpecificAccessDenied.equal(&err) {
                let Ok(sv) = SessionVarsPropReader.get_session_vars(ctx) else {
                    return Err(err);
                };
                let tbl_name = match b.args[1].eval_string(ctx, st, row) {
                    Ok(Some(name)) => name,
                    Ok(None) | Err(_) => return Err(err),
                };
                let (auth_user, auth_host) = sv
                    .user()
                    .map(|u| (u.auth_username, u.auth_hostname))
                    .unwrap_or_default();
                return Err(plannererrors::ErrTableaccessDenied.fast_gen_by_args(vec![
                    Arg::from("SELECT"),
                    Arg::from(auth_user),
                    Arg::from(auth_host),
                    Arg::go_string(tbl_name),
                ]));
            }
            Err(err)
        }
    }
}

// go: pkg/expression/builtin_info_vec.go builtinTiDBEncodeIndexKeySig.vecEvalString L1
fn tidb_encode_index_key_vec_eval_string(
    _b: &BuiltinFunc,
    _ctx: &dyn EvalContext,
    _n: usize,
    _args: &[&Column],
    _out: &mut Column,
) -> Result<(), Error> {
    Err(Error::plain("not implemented"))
}

/// `builtinTiDBEncodeIndexKeySig` (`pbCode = 0`, non-vectorized).
// go: pkg/expression/builtin_info_vec.go builtinTiDBEncodeIndexKeySig.vectorized L1
pub static builtinTiDBEncodeIndexKeySig: SigDesc = SigDesc {
    name: "builtinTiDBEncodeIndexKeySig",
    pb_code: 0,
    vectorized: false,
    drivers: SigDrivers::String {
        args: &[],
        row: tidb_encode_index_key_eval_string,
        vec: tidb_encode_index_key_vec_eval_string,
    },
    args_fallback: ArgsFallback::None,
};

/// `tidbDecodeKeyFunctionClass`.
#[derive(Debug)]
pub struct TiDBDecodeKeyFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_decode_key`.
pub static TIDB_DECODE_KEY_CLASS: TiDBDecodeKeyFunctionClass = TiDBDecodeKeyFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBDecodeKey,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for TiDBDecodeKeyFunctionClass {
    // go: tidbDecodeKeyFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        Ok(bf.with_sig(&builtinTiDBDecodeKeySig))
    }
}

// go: builtinTiDBDecodeKeySig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBDecodeKeySig.evalString L1
fn tidb_decode_key_eval_string(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    row: Row<'_>,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(mut s) = b.args[0].eval_string(ctx, st, row)? else {
        return Ok(None);
    };
    let is = InfoSchemaPropReader.get_domain_info_schema(ctx)?;
    let hook = DECODE_KEY_FROM_STRING
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    if let Some(decode) = hook {
        let tc = type_ctx(ctx);
        s = decode(&tc, is.as_ref(), &s);
    }
    Ok(Some(s))
}

// go: pkg/expression/builtin_info_vec.go builtinTiDBDecodeKeySig.vecEvalString L1
fn tidb_decode_key_vec_eval_string(
    _b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    n: usize,
    args: &[&Column],
    out: &mut Column,
) -> Result<(), Error> {
    let is = InfoSchemaPropReader.get_domain_info_schema(ctx)?;
    let hook = DECODE_KEY_FROM_STRING
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let tc = type_ctx(ctx);
    let arg0 = args[0];
    out.reserve_string(n);
    for i in 0..n {
        if arg0.is_null(i) {
            out.append_null();
            continue;
        }
        let raw = arg0.get_bytes(i);
        if let Some(decode) = &hook {
            let decoded = decode(&tc, is.as_ref(), raw);
            out.append_bytes(&decoded);
        } else {
            out.append_bytes(raw);
        }
    }
    Ok(())
}

/// `builtinTiDBDecodeKeySig` (`pbCode = 0`, vectorized).
// go: pkg/expression/builtin_info_vec.go builtinTiDBDecodeKeySig.vectorized L1
pub static builtinTiDBDecodeKeySig: SigDesc = SigDesc {
    name: "builtinTiDBDecodeKeySig",
    pb_code: 0,
    vectorized: true,
    drivers: SigDrivers::String {
        args: &[ETString],
        row: tidb_decode_key_eval_string,
        vec: tidb_decode_key_vec_eval_string,
    },
    args_fallback: ArgsFallback::None,
};

/// `getSchemaAndSequence` splits `sequenceName` on `.` taking the first two segments
/// (`"a.b.c"` -> `("a", "b")`, matching Go `strings.Split(sequenceName, ".")`).
// go: getSchemaAndSequence L1
fn get_schema_and_sequence(sequence_name: &str) -> (&str, &str) {
    let mut parts = sequence_name.split('.');
    let first = parts.next().unwrap_or("");
    match parts.next() {
        None => ("", first),
        Some(second) => (first, second),
    }
}

/// `lastValFunctionClass`.
#[derive(Debug)]
pub struct LastValFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `lastval`.
pub static LAST_VAL_CLASS: LastValFunctionClass = LastValFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::LastVal,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for LastValFunctionClass {
    // go: lastValFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETString])?;
        Arc::make_mut(&mut bf.tp).set_flen(10);
        Ok(bf.with_sig(&builtinLastValSig))
    }
}

// go: builtinLastValSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinLastValSig.evalInt L1
#[eval_fn(Int, lazy, novec)]
pub fn last_val_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(seq_bytes) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let seq_str = String::from_utf8_lossy(&seq_bytes);
    let (db_part, seq) = get_schema_and_sequence(&seq_str);
    let db = if db_part.is_empty() {
        ctx.current_db()
    } else {
        db_part.to_owned()
    };
    let sequence = SequenceOperatorPropReader.get_sequence_operator(ctx, &db, seq)?;
    let vars = SessionVarsPropReader.get_session_vars(ctx)?;
    let priv_checker = PrivilegeCheckerPropReader.get_privilege_checker(ctx)?;
    if !priv_checker.request_verification(&db, seq, "", SelectPriv) {
        let (auth_user, auth_host) = vars
            .user()
            .map(|u| (u.auth_username, u.auth_hostname))
            .unwrap_or_default();
        return Err(errSequenceAccessDenied.gen_with_stack_by_args(vec![
            Arg::from("SELECT"),
            Arg::from(auth_user),
            Arg::from(auth_host),
            Arg::from(seq.to_owned()),
        ]));
    }
    let (val, is_null, err) = vars
        .sequence_state()
        .get_last_value(sequence.get_sequence_id());
    err?;
    if is_null { Ok(None) } else { Ok(Some(val)) }
}

/// `builtinLastValSig` (`pbCode = 0`, non-vectorized).
pub static builtinLastValSig: SigDesc = SigDesc {
    name: "builtinLastValSig",
    pb_code: 0,
    vectorized: false,
    drivers: LAST_VAL_EVAL,
    args_fallback: ArgsFallback::None,
};

// ---------------------------------------------------------------------------
// MISC5b-2: Plan Decode (`TIDB_DECODE_PLAN`, `TIDB_DECODE_BINARY_PLAN`),
//           `TIDB_MVCC_INFO`, and `NEXTVAL`/`SETVAL` (`go-exception: X`)
// ---------------------------------------------------------------------------

/// Hook type for `plancodec.DecodePlan`, registered by `tidb-planner::core::expression_rewriter::register_expression_hooks`
/// to respect N0 layering (`tidb-expression` rank 8 < `tidb-observe` rank 10).
pub type DecodePlanFn = Arc<dyn Fn(&str) -> Result<Vec<u8>, Error> + Send + Sync>;

/// Hook type for `plancodec.DecodeBinaryPlan`, registered by `tidb-planner::core::expression_rewriter::register_expression_hooks`.
pub type DecodeBinaryPlanFn = Arc<dyn Fn(&str) -> Result<String, Error> + Send + Sync>;

static DECODE_PLAN_HOOK: RwLock<Option<DecodePlanFn>> = RwLock::new(None);
static DECODE_BINARY_PLAN_HOOK: RwLock<Option<DecodeBinaryPlanFn>> = RwLock::new(None);

/// Registers the `TIDB_DECODE_PLAN` implementation (idempotent; first registration wins unless
/// overridden via [`swap_decode_plan_hook`]).
// glue: N0 dependency inversion for plancodec.DecodePlan (registered by tidb-planner)
pub fn register_decode_plan_hook(f: DecodePlanFn) {
    let mut slot = DECODE_PLAN_HOOK.write().unwrap_or_else(|e| e.into_inner());
    if slot.is_none() {
        *slot = Some(f);
    }
}

/// Replaces the `TIDB_DECODE_PLAN` hook and returns the previous one (for tests/govec).
// glue: test/govec hook swapper for TIDB_DECODE_PLAN
pub fn swap_decode_plan_hook(f: Option<DecodePlanFn>) -> Option<DecodePlanFn> {
    std::mem::replace(
        &mut *DECODE_PLAN_HOOK.write().unwrap_or_else(|e| e.into_inner()),
        f,
    )
}

/// Registers the `TIDB_DECODE_BINARY_PLAN` implementation (idempotent; first registration wins
/// unless overridden via [`swap_decode_binary_plan_hook`]).
// glue: N0 dependency inversion for plancodec.DecodeBinaryPlan (registered by tidb-planner)
pub fn register_decode_binary_plan_hook(f: DecodeBinaryPlanFn) {
    let mut slot = DECODE_BINARY_PLAN_HOOK
        .write()
        .unwrap_or_else(|e| e.into_inner());
    if slot.is_none() {
        *slot = Some(f);
    }
}

/// Replaces the `TIDB_DECODE_BINARY_PLAN` hook and returns the previous one (for tests/govec).
// glue: test/govec hook swapper for TIDB_DECODE_BINARY_PLAN
pub fn swap_decode_binary_plan_hook(f: Option<DecodeBinaryPlanFn>) -> Option<DecodeBinaryPlanFn> {
    std::mem::replace(
        &mut *DECODE_BINARY_PLAN_HOOK
            .write()
            .unwrap_or_else(|e| e.into_inner()),
        f,
    )
}

/// `tidbDecodePlanFunctionClass`.
#[derive(Debug)]
pub struct TidbDecodePlanFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_decode_plan`.
pub static TIDB_DECODE_PLAN_CLASS: TidbDecodePlanFunctionClass = TidbDecodePlanFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBDecodePlan,
        min_args: 1,
        max_args: 1,
    },
};

/// The function class of `tidb_decode_binary_plan`.
pub static TIDB_DECODE_BINARY_PLAN_CLASS: TidbDecodePlanFunctionClass =
    TidbDecodePlanFunctionClass {
        base: BaseFunctionClass {
            func_name: ast::TiDBDecodeBinaryPlan,
            min_args: 1,
            max_args: 1,
        },
    };

impl FunctionClass for TidbDecodePlanFunctionClass {
    // go: tidbDecodePlanFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        if self.base.func_name == ast::TiDBDecodePlan {
            return Ok(bf.with_sig(&builtinTiDBDecodePlanSig));
        } else if self.base.func_name == ast::TiDBDecodeBinaryPlan {
            return Ok(bf.with_sig(&builtinTiDBDecodeBinaryPlanSig));
        }
        Err(errors::new("unknown decode plan function"))
    }
}

// go: builtinTiDBDecodePlanSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBDecodePlanSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn tidb_decode_plan_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(plan_bytes) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let Ok(plan_str) = std::str::from_utf8(&plan_bytes) else {
        out.extend_from_slice(&plan_bytes);
        return Ok(Some(()));
    };
    let hook = DECODE_PLAN_HOOK.read().unwrap().clone();
    let decoded = match hook {
        Some(f) => f(plan_str),
        None if plan_str.is_empty() => Ok(Vec::new()),
        None => Err(errors::new("decode_plan hook not registered")),
    };
    match decoded {
        Ok(plan_tree) => out.extend_from_slice(&plan_tree),
        Err(_) => out.extend_from_slice(&plan_bytes),
    }
    Ok(Some(()))
}

/// `builtinTiDBDecodePlanSig` (`pbCode = 0`, non-vectorized).
pub static builtinTiDBDecodePlanSig: SigDesc = SigDesc {
    name: "builtinTiDBDecodePlanSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_DECODE_PLAN_EVAL,
    args_fallback: ArgsFallback::None,
};

// go: builtinTiDBDecodeBinaryPlanSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBDecodeBinaryPlanSig.evalString L1
#[eval_fn(String, lazy, novec)]
pub fn tidb_decode_binary_plan_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let Some(plan_bytes) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let hook = DECODE_BINARY_PLAN_HOOK.read().unwrap().clone();
    let decoded = match std::str::from_utf8(&plan_bytes) {
        Ok(plan_str) => match hook {
            Some(f) => f(plan_str),
            None => Err(errors::new("decode_binary_plan hook not registered")),
        },
        Err(_) => match gojson::base64_std_decode(&plan_bytes) {
            Err(pos) => Err(errors::new(format!(
                "illegal base64 data at input byte {pos}"
            ))),
            Ok(_) => Err(errors::new("snappy: corrupt input")),
        },
    };
    match decoded {
        Ok(plan_tree) => out.extend_from_slice(plan_tree.as_bytes()),
        Err(err) => {
            type_ctx(ctx).append_warning(err);
        }
    }
    Ok(Some(()))
}

/// `builtinTiDBDecodeBinaryPlanSig` (`pbCode = 0`, non-vectorized).
pub static builtinTiDBDecodeBinaryPlanSig: SigDesc = SigDesc {
    name: "builtinTiDBDecodeBinaryPlanSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_DECODE_BINARY_PLAN_EVAL,
    args_fallback: ArgsFallback::None,
};

/// `tidbMVCCInfoFunctionClass`.
#[derive(Debug)]
pub struct TidbMvccInfoFunctionClass {
    /// The embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// The function class of `tidb_mvcc_info`.
pub static TIDB_MVCC_INFO_CLASS: TidbMvccInfoFunctionClass = TidbMvccInfoFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::TiDBMVCCInfo,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for TidbMvccInfoFunctionClass {
    // go: tidbMVCCInfoFunctionClass.getFunction L2 (keeps verify_args to return ErrIncorrectParameterCount instead of Go's unguarded panic in newBaseBuiltinFuncWithTp; see #1177)
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETString, &[ETString])?;
        Ok(bf.with_sig(&builtinTiDBMVCCInfoSig))
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "Handle::block_on runs inside block_in_place on a multi-thread runtime"
)]
/// N3-safe sync bridge for `MvccStorage::get_mvcc_by_encoded_key` called from sync `evalString`.
// glue: N3 sync bridge for MvccStorage::get_mvcc_by_encoded_key
fn run_mvcc_sync<F>(fut: F) -> Result<MvccGetByKeyResponse, Error>
where
    F: Future<Output = Result<MvccGetByKeyResponse, Error>>,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tidb_runtime::block_in_place("mvcc_info", || handle.block_on(fut))
        }
        Ok(_) => {
            // CurrentThread (e.g. Topology::NoSteal or #[tokio::test]): poll once for ready
            // test doubles without deadlocking the single runtime thread.
            let waker = futures::task::noop_waker();
            let mut cx = TaskContext::from_waker(&waker);
            let mut fut = std::pin::pin!(fut);
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(res) => res,
                Poll::Pending => Err(errors::new(
                    "TIDB_MVCC_INFO cannot block on a current_thread tokio runtime",
                )),
            }
        }
        Err(_) => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| errors::new(format!("failed to create tokio runtime: {e}")))?;
            rt.block_on(fut)
        }
    }
}

/// Serializes `[]*mvccInfoResult` matching Go `encoding/json.Marshal` of `kvrpcpb.MvccGetByKeyResponse`
/// (`omitempty` on every protobuf field, integer `Op`, base64 `[]byte`, HTML escaping on strings).
// glue: Go encoding/json.Marshal parity for []*mvccInfoResult (kvrpcpb.pb.go struct tags)
fn marshal_mvcc_info_results(results: &[(&[u8], &MvccGetByKeyResponse)]) -> String {
    // glue: Go omitempty u64 field writer
    fn write_u64_field(out: &mut String, first: &mut bool, name: &str, v: u64) {
        if v == 0 {
            return;
        }
        if !*first {
            out.push(',');
        }
        *first = false;
        out.push('"');
        out.push_str(name);
        out.push_str("\":");
        out.push_str(&v.to_string());
    }
    // glue: Go omitempty i32 field writer
    fn write_i32_field(out: &mut String, first: &mut bool, name: &str, v: i32) {
        if v == 0 {
            return;
        }
        if !*first {
            out.push(',');
        }
        *first = false;
        out.push('"');
        out.push_str(name);
        out.push_str("\":");
        out.push_str(&v.to_string());
    }
    // glue: Go omitempty bool field writer
    fn write_bool_field(out: &mut String, first: &mut bool, name: &str, v: bool) {
        if !v {
            return;
        }
        if !*first {
            out.push(',');
        }
        *first = false;
        out.push('"');
        out.push_str(name);
        out.push_str("\":true");
    }
    // glue: Go omitempty base64 []byte field writer
    fn write_bytes_field(out: &mut String, first: &mut bool, name: &str, v: &[u8]) {
        if v.is_empty() {
            return;
        }
        if !*first {
            out.push(',');
        }
        *first = false;
        out.push('"');
        out.push_str(name);
        out.push_str("\":\"");
        out.push_str(&gojson::base64_std_encode(v));
        out.push('"');
    }
    // glue: Go MvccLock JSON encoder
    fn write_lock(out: &mut String, l: &MvccLockDetail) {
        out.push('{');
        let mut first = true;
        write_i32_field(out, &mut first, "type", l.op);
        write_u64_field(out, &mut first, "start_ts", l.start_ts);
        write_bytes_field(out, &mut first, "primary", &l.primary);
        write_bytes_field(out, &mut first, "short_value", &l.short_value);
        write_u64_field(out, &mut first, "ttl", l.ttl);
        write_u64_field(out, &mut first, "for_update_ts", l.for_update_ts);
        write_u64_field(out, &mut first, "txn_size", l.txn_size);
        write_bool_field(out, &mut first, "use_async_commit", l.use_async_commit);
        if !l.secondaries.is_empty() {
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str("\"secondaries\":[");
            for (i, sec) in l.secondaries.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push('"');
                out.push_str(&gojson::base64_std_encode(sec));
                out.push('"');
            }
            out.push(']');
        }
        if !l.rollback_ts.is_empty() {
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str("\"rollback_ts\":[");
            for (i, ts) in l.rollback_ts.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&ts.to_string());
            }
            out.push(']');
        }
        write_u64_field(out, &mut first, "last_change_ts", l.last_change_ts);
        write_u64_field(
            out,
            &mut first,
            "versions_to_last_change",
            l.versions_to_last_change,
        );
        out.push('}');
    }
    // glue: Go MvccWrite JSON encoder
    fn write_write(out: &mut String, w: &MvccWriteDetail) {
        out.push('{');
        let mut first = true;
        write_i32_field(out, &mut first, "type", w.op);
        write_u64_field(out, &mut first, "start_ts", w.start_ts);
        write_u64_field(out, &mut first, "commit_ts", w.commit_ts);
        write_bytes_field(out, &mut first, "short_value", &w.short_value);
        write_bool_field(
            out,
            &mut first,
            "has_overlapped_rollback",
            w.has_overlapped_rollback,
        );
        write_bool_field(out, &mut first, "has_gc_fence", w.has_gc_fence);
        write_u64_field(out, &mut first, "gc_fence", w.gc_fence);
        write_u64_field(out, &mut first, "last_change_ts", w.last_change_ts);
        write_u64_field(
            out,
            &mut first,
            "versions_to_last_change",
            w.versions_to_last_change,
        );
        out.push('}');
    }
    // glue: Go MvccValue JSON encoder
    fn write_value(out: &mut String, v: &MvccValueDetail) {
        out.push('{');
        let mut first = true;
        write_u64_field(out, &mut first, "start_ts", v.start_ts);
        write_bytes_field(out, &mut first, "value", &v.value);
        out.push('}');
    }
    // glue: Go MvccInfo JSON encoder
    fn write_info(out: &mut String, info: &MvccInfoDetail) {
        out.push('{');
        let mut first = true;
        if let Some(lock) = &info.lock {
            first = false;
            out.push_str("\"lock\":");
            write_lock(out, lock);
        }
        if !info.writes.is_empty() {
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str("\"writes\":[");
            for (i, w) in info.writes.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_write(out, w);
            }
            out.push(']');
        }
        if !info.values.is_empty() {
            if !first {
                out.push(',');
            }
            out.push_str("\"values\":[");
            for (i, v) in info.values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, v);
            }
            out.push(']');
        }
        out.push('}');
    }

    let mut out = String::from("[");
    for (idx, (key, resp)) in results.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"key\":");
        gojson::append_go_string(&mut out, key);
        out.push_str(",\"mvcc\":{");
        let mut first = true;
        if !resp.error.is_empty() {
            first = false;
            out.push_str("\"error\":");
            gojson::append_go_string(&mut out, resp.error.as_bytes());
        }
        if let Some(info) = &resp.info {
            if !first {
                out.push(',');
            }
            out.push_str("\"info\":");
            write_info(&mut out, info);
        }
        out.push_str("}}");
    }
    out.push(']');
    out
}

// go: builtinTiDBMVCCInfoSig.Clone L2 (BuiltinFunc::clone_from_base)
// go: builtinTiDBMVCCInfoSig.evalString L1
// go: pkg/expression/builtin_info_vec.go builtinTiDBMVCCInfoSig.vectorized L1
// go: pkg/expression/builtin_info_vec.go builtinTiDBMVCCInfoSig.vecEvalString L2 (Go returns not implemented; non-vectorized)
#[eval_fn(String, lazy, novec)]
pub fn tidb_mvcc_info_eval(
    ctx: &dyn EvalContext,
    _f: &impl SigView,
    args: &mut impl Args,
    out: &mut Vec<u8>,
) -> Result<Option<()>, Error> {
    let priv_checker = PrivilegeCheckerPropReader.get_privilege_checker(ctx)?;
    if !priv_checker.request_verification("", "", "", SuperPriv) {
        return Err(
            plannererrors::ErrSpecificAccessDenied.gen_with_stack_by_args(vec![Arg::from("SUPER")])
        );
    }
    let Some(s_bytes) = args.string(ctx, 0)? else {
        return Ok(None);
    };
    let mut encoded_key = tidb_types::binary_literal::hex_decode_string(&s_bytes)?;
    let store = KVStorePropReader.get_kv_store(ctx)?;
    let Some(mvcc_store) = store.mvcc_storage() else {
        return Err(errors::new("storage is not a helper.Storage"));
    };
    let resp = run_mvcc_sync(mvcc_store.get_mvcc_by_encoded_key(&encoded_key))?;
    let mut entries: Vec<(Vec<u8>, MvccGetByKeyResponse)> = vec![(s_bytes.into_owned(), resp)];
    // Guard encoded_key.len() >= 19: Go's IsTempIndexKey slices [11:19] and panics on 12..=18-byte index keys (#1177).
    if tidb_tablecodec::is_index_key(&encoded_key)
        && encoded_key.len() >= 19
        && !tidb_tablecodec::is_temp_index_key(&encoded_key)
    {
        tidb_tablecodec::index_key2_temp_index_key(&mut encoded_key);
        let hex_bytes = hex_encode_lower(&encoded_key);
        let res = run_mvcc_sync(mvcc_store.get_mvcc_by_encoded_key(&encoded_key))?;
        if let Some(info) = &res.info
            && (!info.writes.is_empty() || !info.values.is_empty() || info.lock.is_some())
        {
            entries.push((hex_bytes, res));
        }
    }
    let refs: Vec<(&[u8], &MvccGetByKeyResponse)> =
        entries.iter().map(|(k, r)| (k.as_slice(), r)).collect();
    out.extend_from_slice(marshal_mvcc_info_results(&refs).as_bytes());
    Ok(Some(()))
}

/// `builtinTiDBMVCCInfoSig` (`pbCode = 0`, non-vectorized).
pub static builtinTiDBMVCCInfoSig: SigDesc = SigDesc {
    name: "builtinTiDBMVCCInfoSig",
    pb_code: 0,
    vectorized: false,
    drivers: TIDB_MVCC_INFO_EVAL,
    args_fallback: ArgsFallback::None,
};

// go-exception: X nextValFunctionClass.getFunction (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X builtinNextValSig.RequiredOptionalEvalProps (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X builtinNextValSig.Clone (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X builtinNextValSig.evalInt (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X setValFunctionClass.getFunction (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X builtinSetValSig.RequiredOptionalEvalProps (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X builtinSetValSig.Clone (write path: mutates TiKV sequence allocator, excluded from read-only stage)
// go-exception: X builtinSetValSig.evalInt (write path: mutates TiKV sequence allocator, excluded from read-only stage)
