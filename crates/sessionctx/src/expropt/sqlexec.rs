//! go-file: pkg/expression/expropt/sqlexec.go
//!
//! Mapping: Go's function type `SQLExecutorPropProvider` is a struct holding the closure.
//! `SQLExecutor.ExecRestrictedSQL` returns `[]chunk.Row` and `[]*resolve.ResultField`; the
//! restricted SQL executor (`util/sqlexec`, D00.3) and `resolve.ResultField` (P3) are not ported,
//! so the interface has no methods yet (its one method comes with the executor).

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::contextutil::SQLWarn;
use tidb_types::datum::Datum;

use super::optional::{RequireOptionalEvalProps, get_prop_provider};
use crate::exprctx::{
    EvalContext, OptPropSQLExecutor, OptionalEvalPropDesc, OptionalEvalPropKeySet,
    OptionalEvalPropProvider,
};

/// Options for [`SQLExecutor::exec_restricted_sql_async`], mirroring Go `sqlexec.ExecOption`
/// (`pkg/util/sqlexec/restricted_sql_executor.go`).
// glue: options for internal-session restricted SQL execution (D12.15 P0)
#[derive(Clone, Debug, Default)]
pub struct RestrictedSqlOptions {
    /// Internal request source label (`kv.InternalTxnOthers`, `kv.InternalTxnMeta`, etc.).
    pub internal_request_source: Option<&'static str>,
    /// Suppresses copying internal session warnings back to the caller's `StatementContext`
    /// (`sqlexec.ExecOptionIgnoreWarning`).
    pub ignore_warning: bool,
    /// Inherits the caller session's `current_db` when `true`; otherwise uses empty `current_db`.
    pub use_current_db: bool,
}

/// Result rows, column names, and warnings returned by [`SQLExecutor::exec_restricted_sql_async`].
// glue: result DTO for internal-session restricted SQL execution (D12.15 P0)
#[derive(Clone, Debug, Default)]
pub struct RestrictedSqlResult {
    /// Output column names (original casing from `ResultField`).
    pub columns: Vec<String>,
    /// Materialized rows as [`Datum`] values.
    pub rows: Vec<Vec<Datum>>,
    /// Warnings generated on the internal session's `StatementContext` (empty when
    /// `ignore_warning` is set).
    pub warnings: Vec<SQLWarn>,
}

/// SQLExecutor is the interface for SQL executing in expression and internal restricted SQL.
/// We do not expose the full `sqlexec.SQLExecutor` to limit callers to specified methods only.
// glue: stand-in: D00.3, expropt.SQLExecutor (converged async restricted SQL bridge, D12.15 P0)
pub trait SQLExecutor: Send + Sync {
    /// Restricted SQL execution bridge for `SQLDigestTextRetriever` (returns string rows until
    /// `util/sqlexec` ports full `([]chunk.Row, []*resolve.ResultField)` in D00.3).
    // glue: stand-in method for SQLExecutor.ExecRestrictedSQL
    fn exec_restricted_sql(&self, _sql: &str, _args: &[String]) -> Result<Vec<Vec<String>>, Error> {
        Err(Error::plain("ExecRestrictedSQL not implemented"))
    }

    /// Executes `sql` asynchronously on an isolated internal session (`User == nil`, internal
    /// default `time_zone`/`sql_mode`/`StatementContext`, `in_restricted_sql = true`, matching
    /// Go `pkg/session/session.go:1880-1943` `getInternalSession`).
    // glue: async restricted SQL bridge converged on expropt::SQLExecutor (D12.15 P0)
    fn exec_restricted_sql_async<'a>(
        &'a self,
        _sql: &'a str,
        _opts: RestrictedSqlOptions,
    ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
        Box::pin(async { Err(Error::plain("ExecRestrictedSQL not implemented")) })
    }
}

/// A shared `expropt.SQLExecutor` interface value.
pub type SQLExecutorRef = Arc<dyn SQLExecutor>;

/// SQLExecutorPropProvider provides the SQLExecutor
#[derive(Clone)]
pub struct SQLExecutorPropProvider(
    pub Arc<dyn Fn() -> Result<SQLExecutorRef, Error> + Send + Sync>,
);

impl OptionalEvalPropProvider for SQLExecutorPropProvider {
    /// Desc returns the description for the property key.
    // go: SQLExecutorPropProvider.Desc L1
    fn desc(&self) -> &'static OptionalEvalPropDesc {
        OptPropSQLExecutor.desc()
    }

    // glue: Go type assertion on an interface value
    fn as_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

/// SQLExecutorPropReader is used by expression to get sql executor
#[derive(Clone, Copy, Debug, Default)]
pub struct SQLExecutorPropReader;

impl RequireOptionalEvalProps for SQLExecutorPropReader {
    /// RequiredOptionalEvalProps implements the RequireOptionalEvalProps interface.
    // go: SQLExecutorPropReader.RequiredOptionalEvalProps L1
    fn required_optional_eval_props(&self) -> OptionalEvalPropKeySet {
        OptPropSQLExecutor.as_prop_key_set()
    }
}

impl SQLExecutorPropReader {
    /// GetSQLExecutor returns a SQLExecutor.
    // go: SQLExecutorPropReader.GetSQLExecutor L1
    pub fn get_sql_executor(&self, ctx: &dyn EvalContext) -> Result<SQLExecutorRef, Error> {
        let p = get_prop_provider::<SQLExecutorPropProvider>(ctx, OptPropSQLExecutor)?;
        (p.0)()
    }
}
