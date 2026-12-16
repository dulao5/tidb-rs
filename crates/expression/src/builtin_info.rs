//! go-file: pkg/expression/builtin_info.go
//!
//! Information functions (`pkg/expression/builtin_info.go`, `pkg/expression/builtin_info_vec.go`,
//! block D08.9, `specs/D08.9-misc-funcs/spec.md` §9.1 `MISC1a` & §15.1 `MISC5a`):
//! - `MISC1a`: `CHARSET`, `COERCIBILITY`, `COLLATION`
//! - `MISC5a`: `DATABASE`/`SCHEMA`, `FOUND_ROWS`, `CURRENT_USER`, `CURRENT_ROLE`,
//!   `CURRENT_RESOURCE_GROUP`, `USER`/`SESSION_USER`/`SYSTEM_USER`, `CONNECTION_ID`,
//!   `LAST_INSERT_ID` (0/1-arg), `VERSION`, `TIDB_VERSION`, `TIDB_IS_DDL_OWNER`, `ROW_COUNT`,
//!   `FORMAT_BYTES`, `FORMAT_NANO_TIME`, `BENCHMARK`, `TIDB_ENCODE_SQL_DIGEST`,
//!   `TIDB_DECODE_SQL_DIGESTS`
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::json as gojson;
use tidb_base::mysql::{ProcessPriv, UnsignedFlag};
use tidb_chunk::{Chunk, Column, Row};
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
};
use tidb_sessionctx::expropt::{
    CurrentUserPropReader, DDLOwnerPropReader, PrivilegeCheckerPropReader, SQLExecutorPropReader,
    SessionVarsPropReader,
};
use tidb_sessionctx::variable::expr_vars::ExprSessionVars;
use tidb_types::datum::KindInt64;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext, type_ctx};
use crate::errors::{errIncorrectArgs, errSpecificAccessDenied, errUnknown};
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
