//! go-file: pkg/expression/expropt/sessionvars.go
//!
//! The session variables optional evaluation property provider (block D00.1).
//!
//! Mapping (N2): Go's `SessionVarsPropProvider` holds `variable.SessionVarsProvider` and
//! `GetSessionVars` returns `*variable.SessionVars`. Under N2, `EvalContext` is `Send + Sync`
//! and shared with executor workers, so `SessionVarsPropProvider` holds an
//! `Arc<dyn ExprSessionVars>` (internally synchronized `Arc<UserVars>` + `AtomicU64` +
//! immutable snapshots) and `GetSessionVars` returns `Arc<dyn ExprSessionVars>`.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tidb_base::Error;

use super::optional::{RequireOptionalEvalProps, get_prop_provider};
use crate::exprctx::{
    EvalContext, OptPropSessionVars, OptionalEvalPropDesc, OptionalEvalPropKeySet,
    OptionalEvalPropProvider,
};
use crate::variable::expr_vars::ExprSessionVars;
use crate::variable::uservars::{UserVars, new_user_vars};

/// Shared handle to the narrow N2 view of `SessionVars`.
pub type ExprSessionVarsRef = Arc<dyn ExprSessionVars + Send + Sync>;

/// SessionVarsPropProvider is a provider to get the session variables
#[derive(Clone)]
pub struct SessionVarsPropProvider {
    vars: ExprSessionVarsRef,
}

/// NewSessionVarsProvider returns a new SessionVarsPropProvider
// go: NewSessionVarsProvider L2 (holds N2 narrow ExprSessionVars instead of variable.SessionVarsProvider)
pub fn new_session_vars_provider(vars: ExprSessionVarsRef) -> SessionVarsPropProvider {
    SessionVarsPropProvider { vars }
}

impl OptionalEvalPropProvider for SessionVarsPropProvider {
    /// Desc implements the OptionalEvalPropProvider interface.
    // go: SessionVarsPropProvider.Desc L1
    fn desc(&self) -> &'static OptionalEvalPropDesc {
        OptPropSessionVars.desc()
    }

    // glue: Go type assertion on an interface value
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// SessionVarsPropReader is used by expression to read property context.OptPropSessionVars
#[derive(Clone, Copy, Debug, Default)]
pub struct SessionVarsPropReader;

impl RequireOptionalEvalProps for SessionVarsPropReader {
    /// RequiredOptionalEvalProps implements the RequireOptionalEvalProps interface.
    // go: SessionVarsPropReader.RequiredOptionalEvalProps L1
    fn required_optional_eval_props(&self) -> OptionalEvalPropKeySet {
        OptPropSessionVars.as_prop_key_set()
    }
}

impl SessionVarsPropReader {
    /// GetSessionVars returns the session vars from the context
    // go: SessionVarsPropReader.GetSessionVars L2 (returns N2 narrow ExprSessionVars; intest location assertion omitted)
    pub fn get_session_vars(&self, ctx: &dyn EvalContext) -> Result<ExprSessionVarsRef, Error> {
        let p = get_prop_provider::<SessionVarsPropProvider>(ctx, OptPropSessionVars)?;
        Ok(Arc::clone(&p.vars))
    }
}

/// Lightweight standalone [`ExprSessionVars`] backed by a shared [`UserVars`] table and
/// connection charset/collation (for `exprstatic::EvalContext` tests and `govec` harnesses).
// glue: standalone ExprSessionVars implementation for static eval contexts and tests (N2)
pub struct StaticExprSessionVars {
    user_vars: Arc<UserVars>,
    charset: String,
    collation: String,
    last_insert_id: AtomicU64,
}

impl StaticExprSessionVars {
    /// Creates a standalone `ExprSessionVars` sharing `user_vars` with the given charset/collation.
    // glue: constructor of StaticExprSessionVars
    pub fn new(
        user_vars: Arc<UserVars>,
        charset: impl Into<String>,
        collation: impl Into<String>,
    ) -> Self {
        Self {
            user_vars,
            charset: charset.into(),
            collation: collation.into(),
            last_insert_id: AtomicU64::new(0),
        }
    }

    /// Creates a standalone `ExprSessionVars` with fresh empty `UserVars` and default utf8mb4 charset/collation.
    // glue: default constructor of StaticExprSessionVars
    pub fn with_defaults() -> Self {
        Self::new(
            new_user_vars(),
            tidb_base::mysql::DefaultCharset,
            tidb_base::mysql::DefaultCollationName,
        )
    }
}

impl ExprSessionVars for StaticExprSessionVars {
    // glue: N2 narrow interface
    fn prev_last_insert_id(&self) -> u64 {
        0
    }

    // glue: N2 narrow interface
    fn prev_affected_rows(&self) -> i64 {
        0
    }

    // glue: N2 narrow interface
    fn set_last_insert_id(&self, insert_id: u64) {
        self.last_insert_id.store(insert_id, Ordering::SeqCst);
    }

    // glue: N2 narrow interface
    fn user_vars(&self) -> Arc<UserVars> {
        Arc::clone(&self.user_vars)
    }

    // glue: N2 narrow interface
    fn get_system_var(&self, _name: &str) -> (String, bool) {
        (String::new(), false)
    }

    // glue: N2 narrow interface
    fn get_charset_info(&self) -> (String, String) {
        (self.charset.clone(), self.collation.clone())
    }
}
