//! go-file: pkg/executor/show_ddl_job_queries.go
//!
//! `ShowDDLJobQueriesExec` and `ShowDDLJobQueriesWithRangeExec`
//! (`ADMIN SHOW DDL JOB QUERIES ...`, D12.12 Slice 4).

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::meta;
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::Job;

use crate::exec::ExecCtx;
use crate::glue::InfoSchemaRef;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};
use crate::show_ddl_jobs::{DEF_NUM_HISTORY_JOBS, load_running_ddl_jobs};

/// Loads deduplicated running DDL jobs followed by up to `history_limit` recent history jobs
/// over a single fresh-TSO internal snapshot (replacing Go `GetSysSession` + `ddl.GetAllDDLJobs`
/// + `ddl.GetLastNHistoryDDLJobs`).
// glue: shared fresh-TSO snapshot loader for ShowDDLJobQueriesExec / ShowDDLJobQueriesWithRangeExec
async fn load_running_and_history_jobs(
    store: Option<&Arc<dyn Storage>>,
    is: Option<&InfoSchemaRef>,
    history_limit: usize,
) -> Result<Vec<Job>, Error> {
    let Some(store) = store else {
        return Ok(Vec::new());
    };
    let ver = store.current_version(GlobalTxnScope).await?;
    let snap: Arc<dyn Snapshot> = store.get_snapshot(ver);
    snap.set_option(tidb_kv::option::RequestSourceInternal, Box::new(true));
    snap.set_option(
        tidb_kv::option::RequestSourceType,
        Box::new(tidb_kv::option::InternalTxnDDL.to_owned()),
    );

    let running = if let Some(is) = is {
        load_running_ddl_jobs(snap.as_ref(), is.as_ref()).await?
    } else {
        Vec::new()
    };
    let history = if history_limit > 0 {
        let m = meta::new_reader(snap);
        let mut iter =
            m.owned_last_history_ddl_jobs_iterator_with_filter(HashSet::new(), HashSet::new());
        iter.get_last_jobs(history_limit).await?
    } else {
        Vec::new()
    };

    let mut seen: HashSet<i64> = HashSet::with_capacity(running.len() + history.len());
    let mut out = Vec::with_capacity(running.len() + history.len());
    for job in running {
        if seen.insert(job.id) {
            out.push(job);
        }
    }
    for job in history {
        if seen.insert(job.id) {
            out.push(job);
        }
    }
    Ok(out)
}

/// ShowDDLJobQueriesExec represents a show DDL job queries executor.
pub struct ShowDDLJobQueriesExec {
    pub base: BaseExecutorV2,
    pub store: Option<Arc<dyn Storage>>,
    pub is: Option<InfoSchemaRef>,
    cursor: usize,
    jobs: Vec<Job>,
    pub job_ids: Vec<i64>,
}

impl ShowDDLJobQueriesExec {
    // glue: Go composite literal &ShowDDLJobQueriesExec{...}
    pub fn new(
        base: BaseExecutorV2,
        store: Option<Arc<dyn Storage>>,
        is: Option<InfoSchemaRef>,
        job_ids: Vec<i64>,
    ) -> Self {
        Self {
            base,
            store,
            is,
            cursor: 0,
            jobs: Vec::new(),
            job_ids,
        }
    }
}

#[async_trait]
impl Executor for ShowDDLJobQueriesExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShowDDLJobQueriesExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface.
    // go: ShowDDLJobQueriesExec.Open L2 (uses fresh-TSO internal KV snapshot instead of GetSysSession, N2)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.cursor = 0;
        self.jobs = load_running_and_history_jobs(
            self.store.as_ref(),
            self.is.as_ref(),
            DEF_NUM_HISTORY_JOBS,
        )
        .await?;
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: ShowDDLJobQueriesExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if self.cursor >= self.jobs.len() {
            return Ok(());
        }
        // Go TiDB v8.5.8 (`pkg/executor/show_ddl_job_queries.go:104`, tracked in tidb-rs#1331):
        // returns 0 rows when `len(e.jobIDs) >= len(e.jobs)`.
        if self.job_ids.len() >= self.jobs.len() {
            return Ok(());
        }
        let num_cur_batch = req.capacity().min(self.jobs.len() - self.cursor);
        for &id in &self.job_ids {
            for job in &self.jobs[self.cursor..self.cursor + num_cur_batch] {
                if id == job.id {
                    req.append_string(0, job.query.as_bytes());
                }
            }
        }
        self.cursor += num_cur_batch;
        Ok(())
    }
}

/// ShowDDLJobQueriesWithRangeExec represents a show DDL job queries with range executor.
pub struct ShowDDLJobQueriesWithRangeExec {
    pub base: BaseExecutorV2,
    pub store: Option<Arc<dyn Storage>>,
    pub is: Option<InfoSchemaRef>,
    cursor: usize,
    jobs: Vec<Job>,
    pub offset: u64,
    pub limit: u64,
}

impl ShowDDLJobQueriesWithRangeExec {
    // glue: Go composite literal &ShowDDLJobQueriesWithRangeExec{...}
    pub fn new(
        base: BaseExecutorV2,
        store: Option<Arc<dyn Storage>>,
        is: Option<InfoSchemaRef>,
        offset: u64,
        limit: u64,
    ) -> Self {
        Self {
            base,
            store,
            is,
            cursor: 0,
            jobs: Vec::new(),
            offset,
            limit,
        }
    }
}

#[async_trait]
impl Executor for ShowDDLJobQueriesWithRangeExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShowDDLJobQueriesWithRangeExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface.
    // go: ShowDDLJobQueriesWithRangeExec.Open L2 (uses fresh-TSO internal KV snapshot instead of GetSysSession, N2)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        let total = usize::try_from(self.offset.saturating_add(self.limit)).unwrap_or(usize::MAX);
        self.jobs =
            load_running_and_history_jobs(self.store.as_ref(), self.is.as_ref(), total).await?;
        self.cursor = usize::try_from(self.offset).unwrap_or(usize::MAX);
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: ShowDDLJobQueriesWithRangeExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        let offset = usize::try_from(self.offset).unwrap_or(usize::MAX);
        let end_bound =
            usize::try_from(self.offset.saturating_add(self.limit)).unwrap_or(usize::MAX);
        if self.cursor >= self.jobs.len() || offset > self.jobs.len() {
            return Ok(());
        }
        let num_cur_batch = req.capacity().min(self.jobs.len() - self.cursor);
        for i in self.cursor..self.cursor + num_cur_batch {
            if i >= end_bound {
                break;
            }
            req.append_string(0, self.jobs[i].id.to_string().as_bytes());
            req.append_string(1, self.jobs[i].query.as_bytes());
        }
        self.cursor += num_cur_batch;
        Ok(())
    }
}
