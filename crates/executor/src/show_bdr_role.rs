//! go-file: pkg/executor/show_bdr_role.go
//!
//! `AdminShowBDRRoleExec` (`ADMIN SHOW BDR ROLE`, D12.12 Slice 4).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::meta;
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// AdminShowBDRRoleExec represents a show BDR role executor.
pub struct AdminShowBDRRoleExec {
    pub base: BaseExecutorV2,
    pub store: Option<Arc<dyn Storage>>,
    done: bool,
}

impl AdminShowBDRRoleExec {
    // glue: Go composite literal &AdminShowBDRRoleExec{...}
    pub fn new(base: BaseExecutorV2, store: Option<Arc<dyn Storage>>) -> Self {
        Self {
            base,
            store,
            done: false,
        }
    }
}

#[async_trait]
impl Executor for AdminShowBDRRoleExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.AdminShowBDRRoleExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Next implements the Executor Next interface.
    // go: AdminShowBDRRoleExec.Next L2 (reads Mutator.GetBDRRole over a fresh-TSO internal read snapshot instead of RunInNewTxn, N2)
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        let role = if let Some(store) = &self.store {
            let ver = store.current_version(GlobalTxnScope).await?;
            let snap: Arc<dyn Snapshot> = store.get_snapshot(ver);
            snap.set_option(tidb_kv::option::RequestSourceInternal, Box::new(true));
            snap.set_option(
                tidb_kv::option::RequestSourceType,
                Box::new(tidb_kv::option::InternalTxnAdmin.to_owned()),
            );
            meta::new_reader(snap).get_bdr_role().await?
        } else {
            Vec::new()
        };
        req.append_string(0, &role);
        self.done = true;
        Ok(())
    }
}
