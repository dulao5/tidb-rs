//! go-file: pkg/executor/show_ddl.go
//!
//! `ShowDDLExec` (`ADMIN SHOW DDL`, D12.12 Slice 4) and `IsAutoRandomColumnID`
//! (`pkg/ddl/executor.go`, used by `SHOW CREATE TABLE`).

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::tables::find_primary_index;
use tidb_model::{Job, TableInfo};

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// ShowDDLExec represents a show DDL executor (`pkg/executor/show_ddl.go:28`).
pub struct ShowDDLExec {
    pub base: BaseExecutorV2,
    pub schema_ver: i64,
    pub ddl_owner_id: String,
    pub owner_address: String,
    pub jobs: Vec<Job>,
    pub self_id: String,
    done: bool,
}

impl ShowDDLExec {
    // glue: Go composite literal &ShowDDLExec{...}
    pub fn new(
        base: BaseExecutorV2,
        schema_ver: i64,
        ddl_owner_id: String,
        owner_address: String,
        jobs: Vec<Job>,
        self_id: String,
    ) -> Self {
        Self {
            base,
            schema_ver,
            ddl_owner_id,
            owner_address,
            jobs,
            self_id,
            done: false,
        }
    }
}

#[async_trait]
impl Executor for ShowDDLExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShowDDLExec"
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
    // go: ShowDDLExec.Next L2 (resolves owner_address during buildShowDDL via Domain::fetch_ddl_owner_info, N2)
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        let mut ddl_jobs = String::new();
        let mut query = String::new();
        let len = self.jobs.len();
        for (i, job) in self.jobs.iter().enumerate() {
            ddl_jobs.push_str(&job.to_string());
            query.push_str(&job.query);
            if i + 1 != len {
                ddl_jobs.push('\n');
                query.push('\n');
            }
        }
        req.append_int64(0, self.schema_ver);
        req.append_string(1, self.ddl_owner_id.as_bytes());
        req.append_string(2, self.owner_address.as_bytes());
        req.append_string(3, ddl_jobs.as_bytes());
        req.append_string(4, self.self_id.as_bytes());
        req.append_string(5, query.as_bytes());
        self.done = true;
        Ok(())
    }
}

/// IsAutoRandomColumnID returns true if the given column ID belongs to an auto_random column.
// go: pkg/ddl/executor.go IsAutoRandomColumnID L1
pub fn is_auto_random_column_id(tbl_info: &TableInfo, col_id: i64) -> bool {
    if !tbl_info.contains_auto_random_bits() {
        return false;
    }
    if tbl_info.pk_is_handle {
        return tbl_info.get_pk_col_info().is_some_and(|c| c.id == col_id);
    } else if tbl_info.is_common_handle {
        let Some(pk) = find_primary_index(tbl_info) else {
            return false;
        };
        let Some(cols) = pk.columns.as_deref() else {
            return false;
        };
        let Some(first) = cols.first() else {
            return false;
        };
        let Some(tbl_cols) = tbl_info.columns.as_deref() else {
            return false;
        };
        return tbl_cols
            .get(first.offset as usize)
            .is_some_and(|c| c.id == col_id);
    }
    false
}
