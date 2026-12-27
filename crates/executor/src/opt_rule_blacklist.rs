//! go-file: pkg/executor/opt_rule_blacklist.go
//!
//! `mysql.opt_rule_blacklist`: the logical optimizer rules that are switched off.

use std::collections::HashSet;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_planner::core::optimizer::DEFAULT_DISABLED_LOGICAL_RULES_LIST;
use tidb_sessionctx::expropt::SQLExecutorRef;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};
use crate::reload_expr_pushdown_blacklist::{internal_options, require_executor, string_at};

/// ReloadOptRuleBlacklistExec indicates ReloadOptRuleBlacklist executor.
pub struct ReloadOptRuleBlacklistExec {
    base: BaseExecutorV2,
    exec: Option<SQLExecutorRef>,
}

impl ReloadOptRuleBlacklistExec {
    // glue: Go composite literal &ReloadOptRuleBlacklistExec{BaseExecutor: base}
    pub fn new(base: BaseExecutorV2, exec: Option<SQLExecutorRef>) -> Self {
        Self { base, exec }
    }
}

#[async_trait]
impl Executor for ReloadOptRuleBlacklistExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ReloadOptRuleBlacklistExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // glue: M-IFACE (non-DML no-delay executor classification in ExecStmt::handle_no_delay)
    fn is_reload_blacklist(&self) -> bool {
        true
    }

    /// Next implements the Executor Next interface.
    // go: ReloadOptRuleBlacklistExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, _req: &mut Chunk) -> Result<(), Error> {
        load_opt_rule_blacklist(require_executor(self.exec.as_ref())?).await
    }
}

/// LoadOptRuleBlacklist loads the latest data from table mysql.opt_rule_blacklist.
// go: LoadOptRuleBlacklist L1
pub async fn load_opt_rule_blacklist(exec: &SQLExecutorRef) -> Result<(), Error> {
    let res = exec
        .exec_restricted_sql_async(
            "select HIGH_PRIORITY name from mysql.opt_rule_blacklist",
            &[],
            internal_options(tidb_kv::option::InternalTxnPrivilege),
        )
        .await?;
    let new_disabled_logical_rules: HashSet<String> =
        res.rows.iter().map(|row| string_at(row, 0)).collect();
    *DEFAULT_DISABLED_LOGICAL_RULES_LIST.write() = new_disabled_logical_rules;
    Ok(())
}
