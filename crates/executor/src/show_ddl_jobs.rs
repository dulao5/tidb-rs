//! go-file: pkg/executor/show_ddl_jobs.go
//!
//! `DDLJobRetriever` (`INFORMATION_SCHEMA.DDL_JOBS`, `D12.13 RL5`) and `ShowDDLJobsExec`
//! (`ADMIN SHOW DDL JOBS`, `D12.12 Slice 4`). Running DDL jobs are scanned
//! directly from `mysql.tidb_ddl_job` over a fresh-TSO snapshot using `tidb-tablecodec`, and
//! history DDL jobs are streamed in descending job-ID order from `mDDLJobHistoryKey` via
//! [`tidb_infoschema::meta::OwnedHLastJobIterator`].

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::gostd::time as gotime;
use tidb_base::mysql;
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::error::ErrTableNotExists;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::meta::{self, OwnedHLastJobIterator};
use tidb_kv::kv::{Snapshot, Storage};
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::{
    ActionAddIndex, ActionAddPrimaryKey, ActionMultiSchemaChange, AnalyzeStateFailed,
    AnalyzeStateRunning, AnalyzeStateTimeout, Job, ReorgTypeIngest, ReorgTypeNone, ReorgTypeTxn,
    ReorgTypeTxnMerge, SubJob, ts_convert2_time,
};
use tidb_parser::auth::RoleIdentity;
use tidb_parser::model::CIStr;
use tidb_planner::core::memtable_infoschema_extractor::InfoSchemaDDLExtractor;
use tidb_planner::core::memtable_predicate_extractor::MemTablePredicateExtractor;
use tidb_privilege::PrivilegeManager;
use tidb_sessionctx::variable::tidb_defs::DefTiDBDDLReorgMaxWriteSpeed;
use tidb_sessionctx::variable::tidb_vars::{DefTiDBDDLReorgBatchSize, DefTiDBDDLReorgWorkerCount};
use tidb_tablecodec as tc;
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{Time, from_go_time, new_time};

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// Default number of history DDL jobs shown when no count is specified (`ddl.DefNumHistoryJobs`).
pub(crate) const DEF_NUM_HISTORY_JOBS: usize = 10;

/// ShowDDLJobsExec represents a show DDL jobs executor (`pkg/executor/show_ddl_jobs.go:44`).
pub struct ShowDDLJobsExec {
    pub base: BaseExecutorV2,
    pub retriever: DDLJobRetriever,
    pub job_number: usize,
    pub is: Option<Arc<InfoSchemaV2>>,
    pub store: Option<Arc<dyn Storage>>,
}

impl ShowDDLJobsExec {
    // glue: Go composite literal &ShowDDLJobsExec{...}
    pub fn new(
        base: BaseExecutorV2,
        job_number: i64,
        is: Option<Arc<InfoSchemaV2>>,
        store: Option<Arc<dyn Storage>>,
        tz_loc: Arc<gotime::Location>,
    ) -> Self {
        Self {
            base,
            retriever: DDLJobRetriever::new(tz_loc, None),
            job_number: usize::try_from(job_number).unwrap_or(0),
            is,
            store,
        }
    }
}

#[async_trait]
impl Executor for ShowDDLJobsExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShowDDLJobsExec"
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
    // go: ShowDDLJobsExec.Open L2 (uses fresh-TSO internal KV snapshot via DDLJobRetriever.initial instead of GetSysSession, N2)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.retriever.is = self.is.clone();
        if self.job_number == 0 {
            self.job_number = DEF_NUM_HISTORY_JOBS;
        }
        self.retriever.initial(self.store.as_ref()).await
    }

    /// Next implements the Executor Next interface.
    // go: ShowDDLJobsExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        let running_len = self.retriever.running_jobs.len();
        if self.retriever.cursor.saturating_sub(running_len) >= self.job_number {
            return Ok(());
        }
        let mut count = 0usize;

        // Append running ddl jobs.
        if self.retriever.cursor < running_len {
            let num_cur_batch = req.capacity().min(running_len - self.retriever.cursor);
            let start = self.retriever.cursor;
            let end = start + num_cur_batch;
            for i in start..end {
                let job = &self.retriever.running_jobs[i];
                self.retriever
                    .append_job_to_chunk(req, job, None, true)
                    .await;
            }
            self.retriever.cursor += num_cur_batch;
            count += num_cur_batch;
        }

        // Append history ddl jobs.
        if count < req.capacity() {
            let num = req.capacity() - count;
            let remain_num = self
                .job_number
                .saturating_sub(self.retriever.cursor.saturating_sub(running_len));
            let fetch_num = num.min(remain_num);
            if fetch_num > 0
                && let Some(iter) = self.retriever.history_job_iter.as_mut()
            {
                let history_jobs = iter.get_last_jobs(fetch_num).await?;
                for job in &history_jobs {
                    self.retriever
                        .append_job_to_chunk(req, job, None, true)
                        .await;
                }
                self.retriever.cursor += history_jobs.len();
            }
        }
        Ok(())
    }

    /// Close implements the Executor Close interface.
    // go: ShowDDLJobsExec.Close L2 (drops history_job_iter without GetSysSession/ReleaseSysSession)
    async fn close(&mut self) -> Result<(), Error> {
        self.retriever.history_job_iter = None;
        self.retriever.running_jobs.clear();
        Ok(())
    }
}

/// `DDLJobRetriever` retrieves running and history DDL jobs (`pkg/executor/show_ddl_jobs.go:126`).
pub struct DDLJobRetriever {
    pub(crate) running_jobs: Vec<Job>,
    pub(crate) history_job_iter: Option<OwnedHLastJobIterator>,
    pub(crate) cursor: usize,
    pub(crate) is: Option<Arc<InfoSchemaV2>>,
    pub(crate) active_roles: Vec<RoleIdentity>,
    pub(crate) tz_loc: Arc<gotime::Location>,
    pub(crate) extractor: Option<Box<dyn MemTablePredicateExtractor>>,
}

impl DDLJobRetriever {
    /// Creates a new `DDLJobRetriever` for a given timezone and optional extractor.
    // glue: struct literal constructor for DDLJobRetriever
    pub fn new(
        tz_loc: Arc<gotime::Location>,
        extractor: Option<Box<dyn MemTablePredicateExtractor>>,
    ) -> Self {
        Self {
            running_jobs: Vec::new(),
            history_job_iter: None,
            cursor: 0,
            is: None,
            active_roles: Vec::new(),
            tz_loc,
            extractor,
        }
    }

    /// Initializes running jobs and history job iterator using predicate pushdown hints from
    /// [`InfoSchemaDDLExtractor`].
    // go: DDLJobRetriever.initial L2 (fresh-TSO snapshot KV scan of mysql.tidb_ddl_job and mDDLJobHistoryKey instead of internal SQL session)
    pub async fn initial(&mut self, store: Option<&Arc<dyn Storage>>) -> Result<(), Error> {
        let mut skip_running_jobs = false;
        let mut skip_history_jobs = false;
        let mut schema_names: HashSet<String> = HashSet::new();
        let mut table_names: HashSet<String> = HashSet::new();

        if let Some(ex) = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaDDLExtractor>())
        {
            if let Some(states) = ex.base.col_predicates.get("state")
                && !states.is_empty()
            {
                skip_history_jobs = true;
                skip_running_jobs = true;
                for s in states {
                    let ss = s.to_lowercase();
                    if ss == "cancelled" || ss == "synced" {
                        skip_history_jobs = false;
                    } else {
                        skip_running_jobs = false;
                    }
                }
            }
            if let Some(dbs) = ex.base.col_predicates.get("db_name") {
                schema_names = dbs.iter().cloned().collect();
            }
            if let Some(tbls) = ex.base.col_predicates.get("table_name") {
                table_names = tbls.iter().cloned().collect();
            }
        }

        if (!skip_running_jobs || !skip_history_jobs)
            && let Some(store) = store
        {
            let ver = store.current_version(GlobalTxnScope).await?;
            let snap: Arc<dyn Snapshot> = store.get_snapshot(ver);
            snap.set_option(tidb_kv::option::RequestSourceInternal, Box::new(true));
            snap.set_option(
                tidb_kv::option::RequestSourceType,
                Box::new(tidb_kv::option::InternalTxnDDL.to_owned()),
            );

            if !skip_running_jobs && let Some(is) = &self.is {
                self.running_jobs = load_running_ddl_jobs(snap.as_ref(), is.as_ref()).await?;
            }
            if !skip_history_jobs {
                let m = meta::new_reader(snap);
                self.history_job_iter = Some(
                    m.owned_last_history_ddl_jobs_iterator_with_filter(schema_names, table_names),
                );
            }
        }

        self.cursor = 0;
        Ok(())
    }

    /// Appends one DDL job (plus its subjobs when `job.type_ == ActionMultiSchemaChange`) to `req`,
    /// skipping jobs for which `checker` denies `AllPrivMask`.
    // go: DDLJobRetriever.appendJobToChunk L1
    pub async fn append_job_to_chunk(
        &self,
        req: &mut Chunk,
        job: &Job,
        checker: Option<&dyn PrivilegeManager>,
        in_show_stmt: bool,
    ) {
        let mut schema_name = job.schema_name.clone();
        let mut table_name = String::new();
        let mut finish_ts: u64 = 0;

        if let Some(binlog) = job.binlog_info.as_deref() {
            finish_ts = binlog.finished_ts;
            if let Some(ti) = binlog.table_info.as_deref() {
                table_name = ti.name.l.clone();
            }
            if let Some(multi) = binlog.multiple_table_infos.as_deref() {
                let mut names = String::new();
                for (i, affect) in multi.iter().enumerate() {
                    if i > 0 {
                        names.push(',');
                    }
                    names.push_str(&affect.name.l);
                }
                table_name = names;
            }
            if schema_name.is_empty()
                && let Some(db) = binlog.db_info.as_deref()
            {
                schema_name = db.name.l.clone();
            }
        }
        if table_name.is_empty() {
            table_name = job.table_name.clone();
        }
        if schema_name.is_empty()
            && let Some(is) = &self.is
        {
            schema_name = get_schema_name(is.as_ref(), job.schema_id);
        }
        if table_name.is_empty()
            && let Some(is) = &self.is
        {
            table_name = get_table_name(is.as_ref(), job.table_id).await;
        }

        let create_time = ts2_time(job.start_ts, &self.tz_loc);
        let start_time = ts2_time(job.real_start_ts, &self.tz_loc);
        let finish_time = ts2_time(finish_ts, &self.tz_loc);

        if let Some(checker) = checker
            && !checker.request_verification(
                &self.active_roles,
                &schema_name.to_lowercase(),
                &table_name.to_lowercase(),
                "",
                mysql::AllPrivMask,
            )
        {
            return;
        }

        req.append_int64(0, job.id);
        req.append_string(1, schema_name.as_bytes());
        req.append_string(2, table_name.as_bytes());
        req.append_string(3, job.type_.to_string().as_bytes());
        req.append_string(4, job.schema_state.to_string().as_bytes());
        req.append_int64(5, job.schema_id);
        req.append_int64(6, job.table_id);
        req.append_int64(7, job.row_count);
        req.append_time(8, create_time);
        if job.real_start_ts > 0 {
            req.append_time(9, start_time);
        } else {
            req.append_null(9);
        }
        if finish_ts > 0 {
            req.append_time(10, finish_time);
        } else {
            req.append_null(10);
        }
        req.append_string(11, job.state.to_string().as_bytes());

        if job.type_ == ActionMultiSchemaChange {
            let (use_dxf, is_cloud) = match job.reorg_meta.as_deref() {
                Some(rm) => (rm.is_dist_reorg, rm.use_cloud_storage),
                None => (false, false),
            };
            if let Some(msi) = job.multi_schema_info.as_deref() {
                for sub_job in msi.sub_jobs.as_deref().unwrap_or(&[]) {
                    req.append_int64(0, job.id);
                    req.append_string(1, schema_name.as_bytes());
                    req.append_string(2, table_name.as_bytes());
                    req.append_string(
                        3,
                        format!("{} /* subjob */", sub_job.type_.to_string()).as_bytes(),
                    );
                    req.append_string(4, sub_job.schema_state.to_string().as_bytes());
                    req.append_int64(5, job.schema_id);
                    req.append_int64(6, job.table_id);
                    req.append_int64(7, sub_job.row_count);
                    req.append_time(8, create_time);
                    if sub_job.real_start_ts > 0 {
                        let real_start_ts = ts2_time(sub_job.real_start_ts, &self.tz_loc);
                        req.append_time(9, real_start_ts);
                    } else {
                        req.append_null(9);
                    }
                    if finish_ts > 0 {
                        req.append_time(10, finish_time);
                    } else {
                        req.append_null(10);
                    }
                    req.append_string(11, sub_job.state.to_string().as_bytes());
                    if in_show_stmt {
                        req.append_string(
                            12,
                            show_comments_from_subjob(sub_job, use_dxf, is_cloud).as_bytes(),
                        );
                    } else {
                        req.append_string(12, job.query.as_bytes());
                    }
                }
            }
        }
        if in_show_stmt {
            req.append_string(12, show_comments_from_job(job).as_bytes());
        } else {
            req.append_string(12, job.query.as_bytes());
        }
    }
}

/// Scans `mysql.tidb_ddl_job` over `snap` and decodes running jobs ordered by `job_id` ascending
/// (replacing Go `ddl.GetAllDDLJobs`).
// glue: read-only KV scan of mysql.tidb_ddl_job replacing ddl.GetAllDDLJobs (D12.13 RL5)
pub(crate) async fn load_running_ddl_jobs(
    snap: &dyn Snapshot,
    is: &InfoSchemaV2,
) -> Result<Vec<Job>, Error> {
    let tbl_ref = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("tidb_ddl_job"),
        )
        .await
    {
        Ok(t) => t,
        Err(e) if ErrTableNotExists.equal(&e) => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let tbl = tbl_ref.meta();
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let Some(job_meta_col) = cols.iter().find(|c| c.name.l == "job_meta") else {
        return Ok(Vec::new());
    };
    let mut cols_map = HashMap::with_capacity(1);
    cols_map.insert(job_meta_col.id, job_meta_col.field_type.clone());

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut jobs = Vec::new();
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let row = tc::decode_row_to_datum_map(it.value(), &cols_map, None)?;
            if let Some(d) = row.get(&job_meta_col.id)
                && !d.is_null()
            {
                let mut job = Job::default();
                job.decode(d.get_bytes())?;
                jobs.push(job);
            }
        }
        it.next().await?;
    }
    it.close();
    jobs.sort_by_key(|j| j.id);
    Ok(jobs)
}

/// Loads up to two running DDL jobs (first non-reorg job + first reorg job ordered by `job_id`),
/// matching Go `ddl.get2JobsFromTable` (`pkg/ddl/ddl.go:1385`) for `ADMIN SHOW DDL`.
// glue: read-only KV scan of mysql.tidb_ddl_job replacing ddl.get2JobsFromTable
pub(crate) async fn load_ddl_info_jobs(
    snap: &dyn Snapshot,
    is: &InfoSchemaV2,
) -> Result<Vec<Job>, Error> {
    let tbl_ref = match is
        .table_by_name(
            Ctx::background(),
            &CIStr::new("mysql"),
            &CIStr::new("tidb_ddl_job"),
        )
        .await
    {
        Ok(t) => t,
        Err(e) if ErrTableNotExists.equal(&e) => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let tbl = tbl_ref.meta();
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    let Some(job_meta_col) = cols.iter().find(|c| c.name.l == "job_meta") else {
        return Ok(Vec::new());
    };
    let reorg_col = cols.iter().find(|c| c.name.l == "reorg");
    let mut cols_map = HashMap::with_capacity(2);
    cols_map.insert(job_meta_col.id, job_meta_col.field_type.clone());
    if let Some(rc) = reorg_col {
        cols_map.insert(rc.id, rc.field_type.clone());
    }

    let start = tc::gen_table_record_prefix(tbl.id);
    let end = start.prefix_next();
    let mut it = snap.iter(&start, &end).await?;
    let mut general: Option<Job> = None;
    let mut reorg: Option<Job> = None;
    while it.valid() {
        let key_bytes = &it.key().0;
        if tc::is_record_key(key_bytes) {
            let row = tc::decode_row_to_datum_map(it.value(), &cols_map, None)?;
            if let Some(d) = row.get(&job_meta_col.id)
                && !d.is_null()
            {
                let mut job = Job::default();
                job.decode(d.get_bytes())?;
                let is_reorg = reorg_col
                    .and_then(|rc| row.get(&rc.id))
                    .is_some_and(|rd| !rd.is_null() && rd.get_int64() != 0);
                let slot = if is_reorg { &mut reorg } else { &mut general };
                if slot.as_ref().is_none_or(|cur| job.id < cur.id) {
                    *slot = Some(job);
                }
            }
        }
        it.next().await?;
    }
    it.close();
    let mut out = Vec::with_capacity(2);
    if let Some(j) = general {
        out.push(j);
    }
    if let Some(j) = reorg {
        out.push(j);
    }
    Ok(out)
}

/// Formats `SHOW DDL JOBS` comments for a parent job (`pkg/executor/show_ddl_jobs.go:294`).
// go: showCommentsFromJob L2 (uses default DDL reorg sysvar constants when DDL worker vars are unported)
pub fn show_comments_from_job(job: &Job) -> String {
    let Some(m) = job.reorg_meta.as_deref() else {
        return String::new();
    };
    let mut labels: Vec<String> = Vec::new();
    match isize::from(m.analyze_state) {
        AnalyzeStateRunning => labels.push("analyzing".to_owned()),
        AnalyzeStateFailed => labels.push("analyze_failed".to_owned()),
        AnalyzeStateTimeout => labels.push("analyze_timeout".to_owned()),
        _ => {}
    }
    if job.type_ == ActionAddIndex || job.type_ == ActionAddPrimaryKey {
        match m.reorg_tp {
            ReorgTypeTxn => labels.push(ReorgTypeTxn.to_string().to_owned()),
            ReorgTypeIngest => {
                labels.push(ReorgTypeIngest.to_string().to_owned());
                if m.is_dist_reorg {
                    labels.push("DXF".to_owned());
                }
                if m.use_cloud_storage {
                    labels.push("cloud".to_owned());
                }
            }
            ReorgTypeTxnMerge => labels.push(ReorgTypeTxnMerge.to_string().to_owned()),
            _ => {}
        }
    }
    if job.may_need_reorg() {
        let def_worker = i64::from(DefTiDBDDLReorgWorkerCount);
        let def_batch = i64::from(DefTiDBDDLReorgBatchSize);
        let concurrency = if m.concurrency != 0 {
            m.concurrency
        } else {
            def_worker
        };
        let batch_size = if m.batch_size != 0 {
            m.batch_size
        } else {
            def_batch
        };
        let max_write_speed = if m.max_write_speed != 0 {
            m.max_write_speed
        } else {
            DefTiDBDDLReorgMaxWriteSpeed
        };
        if concurrency != def_worker {
            labels.push(format!("thread={concurrency}"));
        }
        if batch_size != def_batch {
            labels.push(format!("batch_size={batch_size}"));
        }
        if max_write_speed != DefTiDBDDLReorgMaxWriteSpeed {
            labels.push(format!("max_write_speed={max_write_speed}"));
        }
        if !m.target_scope.is_empty() {
            labels.push(format!("service_scope={}", m.target_scope));
        }
        if m.max_node_count != 0 {
            labels.push(format!("max_node_count={}", m.max_node_count));
        }
    }
    labels.join(", ")
}

/// Formats `SHOW DDL JOBS` comments for a multi-schema-change subjob
/// (`pkg/executor/show_ddl_jobs.go:349`).
// go: showCommentsFromSubjob L1
pub fn show_comments_from_subjob(sub: &SubJob, use_dxf: bool, use_cloud: bool) -> String {
    if sub.reorg_tp == ReorgTypeNone {
        return String::new();
    }
    let mut labels = vec![sub.reorg_tp.to_string()];
    if use_dxf {
        labels.push("DXF");
    }
    if use_dxf && use_cloud {
        labels.push("cloud");
    }
    labels.join(", ")
}

/// Converts a PD TSO timestamp into a `DATETIME(6)` `Time` in `loc`
/// (`pkg/executor/show_ddl_jobs.go:364`).
///
/// Note: Go calls `t.Truncate(duration)` discarding the return value, so milliseconds from
/// `model.TSConvert2Time(timestamp)` are preserved with `MaxFsp` (6).
// go: ts2Time L1
pub fn ts2_time(timestamp: u64, loc: &Arc<gotime::Location>) -> Time {
    let t = ts_convert2_time(timestamp).in_loc(loc);
    new_time(from_go_time(&t), mysql::TypeDatetime, MaxFsp)
}

/// Looks up schema name by ID from `InfoSchemaV2` (`pkg/executor/show_ddl_jobs.go:371`).
// go: getSchemaName L1
pub fn get_schema_name(is: &InfoSchemaV2, id: i64) -> String {
    match is.schema_by_id(id) {
        Some(db_info) => db_info.name.o.clone(),
        None => String::new(),
    }
}

/// Looks up table name by ID from `InfoSchemaV2` (`pkg/executor/show_ddl_jobs.go:382`).
// go: getTableName L1
pub async fn get_table_name(is: &InfoSchemaV2, id: i64) -> String {
    match is.table_by_id_checked(Ctx::background(), id).await {
        Ok(Some(table)) => table.meta().name.o.clone(),
        Ok(None) => String::new(),
        Err(err) => {
            tidb_base::log_warn!(
                "incompatible table in show_ddl_jobs::get_table_name",
                "tableID" => id,
                "error" => &err,
            );
            String::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_infoschema::memtables::{TABLE_NAME_TO_COLUMNS, TableDDLJobs, build_table_meta};
    use tidb_model::{
        ActionAddColumn, ActionCreateTable, HistoryInfo, JobStateDone, JobStateSynced,
        MultiSchemaInfo, StatePublic,
    };

    fn ddl_jobs_field_types() -> Vec<tidb_parser::types::FieldType> {
        let cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableDDLJobs)
            .unwrap()
            .1;
        let meta = build_table_meta(TableDDLJobs, cols);
        meta.columns
            .unwrap()
            .into_iter()
            .map(|c| c.field_type.clone())
            .collect()
    }

    #[tokio::test]
    async fn append_job_and_multi_schema_subjobs() {
        let retriever = DDLJobRetriever::new(gotime::utc(), None);
        let fts = ddl_jobs_field_types();
        let mut chk = new_chunk_with_capacity(&fts, 8);

        // 1700000000_123 ms << 18
        let start_ts: u64 = 1_700_000_000_123u64 << 18;
        let finish_ts: u64 = 1_700_000_005_456u64 << 18;
        let job = Job {
            id: 42,
            type_: ActionMultiSchemaChange,
            schema_id: 2,
            table_id: 100,
            schema_name: "test".to_owned(),
            table_name: "t1".to_owned(),
            state: JobStateSynced,
            schema_state: StatePublic,
            row_count: 10,
            start_ts,
            real_start_ts: start_ts,
            query: "ALTER TABLE t1 ADD COLUMN b INT, ADD COLUMN c INT".to_owned(),
            binlog_info: Some(Box::new(HistoryInfo {
                finished_ts: finish_ts,
                ..HistoryInfo::default()
            })),
            multi_schema_info: Some(Box::new(MultiSchemaInfo {
                sub_jobs: Some(vec![
                    SubJob {
                        type_: ActionAddColumn,
                        schema_state: StatePublic,
                        state: JobStateDone,
                        row_count: 5,
                        real_start_ts: start_ts,
                        ..SubJob::default()
                    },
                    SubJob {
                        type_: ActionAddColumn,
                        schema_state: StatePublic,
                        state: JobStateDone,
                        row_count: 0,
                        real_start_ts: 0,
                        ..SubJob::default()
                    },
                ]),
                ..MultiSchemaInfo::default()
            })),
            ..Job::default()
        };

        retriever
            .append_job_to_chunk(&mut chk, &job, None, false)
            .await;
        assert_eq!(chk.num_rows(), 3);
        // Row 0: parent job
        let r0 = chk.get_row(0);
        assert_eq!(r0.get_int64(0), 42);
        assert_eq!(r0.get_string(1), b"test");
        assert_eq!(r0.get_string(2), b"t1");
        assert_eq!(r0.get_string(3), b"alter table multi-schema change");
        assert_eq!(r0.get_string(4), b"public");
        assert_eq!(r0.get_int64(7), 10);
        assert!(!r0.is_null(9));
        assert!(!r0.is_null(10));
        assert_eq!(r0.get_string(11), b"synced");
        assert_eq!(
            r0.get_string(12),
            b"ALTER TABLE t1 ADD COLUMN b INT, ADD COLUMN c INT"
        );
        // Row 1: first subjob
        let r1 = chk.get_row(1);
        assert_eq!(r1.get_int64(0), 42);
        assert_eq!(r1.get_string(3), b"add column /* subjob */");
        assert_eq!(r1.get_int64(7), 5);
        assert!(!r1.is_null(9));
        assert_eq!(r1.get_string(11), b"done");
        assert_eq!(
            r1.get_string(12),
            b"ALTER TABLE t1 ADD COLUMN b INT, ADD COLUMN c INT"
        );
        // Row 2: second subjob with real_start_ts == 0 -> NULL START_TIME
        let r2 = chk.get_row(2);
        assert!(r2.is_null(9));
        assert!(!r2.is_null(10));
    }

    #[tokio::test]
    async fn append_job_null_times_when_zero() {
        let retriever = DDLJobRetriever::new(gotime::utc(), None);
        let fts = ddl_jobs_field_types();
        let mut chk = new_chunk_with_capacity(&fts, 4);
        let job = Job {
            id: 7,
            type_: ActionCreateTable,
            schema_name: "test".to_owned(),
            table_name: "t0".to_owned(),
            state: JobStateSynced,
            schema_state: StatePublic,
            start_ts: 1_700_000_000_000u64 << 18,
            real_start_ts: 0,
            query: "CREATE TABLE t0 (a INT)".to_owned(),
            ..Job::default()
        };
        retriever
            .append_job_to_chunk(&mut chk, &job, None, false)
            .await;
        assert_eq!(chk.num_rows(), 1);
        let r = chk.get_row(0);
        assert_eq!(r.get_int64(0), 7);
        assert_eq!(r.get_string(3), b"create table");
        assert!(r.is_null(9));
        assert!(r.is_null(10));
        assert_eq!(r.get_string(12), b"CREATE TABLE t0 (a INT)");
    }

    struct MemSnap(std::collections::BTreeMap<Vec<u8>, Vec<u8>>);

    struct MemIter {
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        idx: usize,
        cur_key: tidb_kv::key::Key,
    }

    impl tidb_kv::kv::Iterator for MemIter {
        fn valid(&self) -> bool {
            self.idx < self.pairs.len()
        }
        fn key(&self) -> &tidb_kv::key::Key {
            &self.cur_key
        }
        fn value(&self) -> &[u8] {
            self.pairs.get(self.idx).map_or(&[], |p| p.1.as_slice())
        }
        fn next(&mut self) -> tidb_kv::kv::KvFuture<'_, ()> {
            self.idx += 1;
            self.cur_key = tidb_kv::key::Key(
                self.pairs
                    .get(self.idx)
                    .map(|p| p.0.clone())
                    .unwrap_or_default(),
            );
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {}
    }

    impl tidb_kv::kv::Getter for MemSnap {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            k: &'a tidb_kv::key::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
            let res = match self.0.get(&k.0) {
                Some(v) => Ok(tidb_kv::kv::new_value_entry(v.clone(), 0)),
                None => Err(tidb_kv::error::ErrNotExist.clone()),
            };
            Box::pin(async move { res })
        }
    }

    impl tidb_kv::kv::Retriever for MemSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f tidb_kv::key::Key,
            upper: &'f tidb_kv::key::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            let pairs: Vec<_> = self
                .0
                .range(k.0.clone()..)
                .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let cur_key = tidb_kv::key::Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
            Box::pin(async move {
                Ok(Box::new(MemIter {
                    pairs,
                    idx: 0,
                    cur_key,
                }) as Box<dyn tidb_kv::kv::Iterator + 'a>)
            })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f tidb_kv::key::Key,
            lower: &'f tidb_kv::key::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            let pairs: Vec<_> = self
                .0
                .iter()
                .rev()
                .filter(|(key, _)| {
                    (k.0.is_empty() || key.as_slice() < k.0.as_slice())
                        && (lower.0.is_empty() || key.as_slice() >= lower.0.as_slice())
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let cur_key = tidb_kv::key::Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
            Box::pin(async move {
                Ok(Box::new(MemIter {
                    pairs,
                    idx: 0,
                    cur_key,
                }) as Box<dyn tidb_kv::kv::Iterator + 'a>)
            })
        }
    }

    impl tidb_kv::kv::BatchGetter for MemSnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::key::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            unimplemented!()
        }
    }

    impl Snapshot for MemSnap {
        fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
    }

    struct MemStorage(std::collections::BTreeMap<Vec<u8>, Vec<u8>>);

    impl Storage for MemStorage {
        fn begin<'a>(
            &'a self,
            _: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn Snapshot> {
            Arc::new(MemSnap(self.0.clone()))
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mem-rl5".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            Box::pin(async { Ok(tidb_kv::version::Version { ver: 100 }) })
        }
        fn name(&self) -> String {
            "mem-rl5".to_owned()
        }
        fn describe(&self) -> String {
            "mem-rl5".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    struct AllowOneTablePriv {
        db: &'static str,
        table: &'static str,
    }

    impl PrivilegeManager for AllowOneTablePriv {
        fn request_verification(
            &self,
            _: &[RoleIdentity],
            db: &str,
            table: &str,
            _: &str,
            _: mysql::PrivilegeType,
        ) -> bool {
            db.eq_ignore_ascii_case(self.db) && table.eq_ignore_ascii_case(self.table)
        }
        fn request_verification_with_user(
            &self,
            db: &str,
            table: &str,
            _: &str,
            _: mysql::PrivilegeType,
            _: Option<&tidb_parser::auth::UserIdentity>,
        ) -> bool {
            db.eq_ignore_ascii_case(self.db) && table.eq_ignore_ascii_case(self.table)
        }
        fn request_dynamic_verification(&self, _: &[RoleIdentity], _: &str, _: bool) -> bool {
            false
        }
        fn request_dynamic_verification_with_user(
            &self,
            _: &str,
            _: bool,
            _: Option<&tidb_parser::auth::UserIdentity>,
        ) -> bool {
            false
        }
        fn db_is_visible(&self, _: &[RoleIdentity], db: &str) -> bool {
            db.eq_ignore_ascii_case(self.db)
        }
        fn find_edge(&self, _: &RoleIdentity, _: &tidb_parser::auth::UserIdentity) -> bool {
            false
        }
    }

    async fn build_is_with_ddl_job_table(ddl_job_table_id: i64) -> Arc<InfoSchemaV2> {
        let job_meta_col = Arc::new(tidb_model::ColumnInfo {
            id: 3,
            name: CIStr::new("job_meta"),
            offset: 0,
            field_type: tidb_types::field_type::new_field_type(mysql::TypeBlob),
            state: StatePublic,
            ..tidb_model::ColumnInfo::default()
        });
        let ddl_tbl = Arc::new(tidb_model::TableInfo {
            id: ddl_job_table_id,
            dbid: 1,
            name: CIStr::new("tidb_ddl_job"),
            columns: Some(vec![job_meta_col]),
            state: StatePublic,
            ..tidb_model::TableInfo::default()
        });
        let mut mysql_db = tidb_model::DBInfo {
            id: 1,
            name: CIStr::new("mysql"),
            state: StatePublic,
            ..tidb_model::DBInfo::default()
        };
        mysql_db.deprecated.tables = Some(vec![ddl_tbl]);
        let mut b = tidb_infoschema::builder::new_builder(
            None,
            None,
            tidb_infoschema::infoschema_v2::new_data(),
        );
        b.init_with_db_infos(vec![mysql_db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        Arc::new(b.build(1).await)
    }

    fn insert_history_job(
        pairs: &mut std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
        id: i64,
        db: &str,
        tbl: &str,
    ) {
        let encoder = tidb_infoschema::structure::new_structure(
            Arc::new(MemSnap(std::collections::BTreeMap::new())),
            b"m",
        );
        let payload = format!(
            r#"{{"id":{id},"type":3,"schema_name":"{db}","table_name":"{tbl}","state":5,"schema_state":5,"start_ts":{}}}"#,
            (1_700_000_000_000u64 + id as u64 * 1000) << 18
        );
        let k = encoder.encode_hash_data_key(b"DDLJobHistory", &(id as u64).to_be_bytes());
        pairs.insert(k, payload.into_bytes());
    }

    fn insert_running_job(
        pairs: &mut std::collections::BTreeMap<Vec<u8>, Vec<u8>>,
        ddl_job_table_id: i64,
        id: i64,
        db: &str,
        tbl: &str,
    ) {
        let payload = format!(
            r#"{{"id":{id},"type":3,"schema_name":"{db}","table_name":"{tbl}","state":2,"schema_state":1,"start_ts":{}}}"#,
            (1_700_000_100_000u64 + id as u64 * 1000) << 18
        );
        let rk = tc::encode_row_key_with_handle(
            ddl_job_table_id,
            &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(id)),
        );
        let val = tc::encode_row(
            None,
            &[tidb_types::datum::new_bytes_datum(payload.into_bytes())],
            &[3],
            None,
            None,
        )
        .unwrap();
        pairs.insert(rk.0, val);
    }

    fn ddl_extractor_with_states(states: &[&str]) -> Box<dyn MemTablePredicateExtractor> {
        let mut ex = InfoSchemaDDLExtractor::new();
        let set: std::collections::BTreeSet<String> =
            states.iter().map(|s| (*s).to_owned()).collect();
        ex.base.col_predicates.insert("state".to_owned(), set);
        Box::new(ex)
    }

    #[tokio::test]
    async fn ddl_job_retriever_initial_state_skip_flags_and_running_jobs() {
        let ddl_tbl_id = 55;
        let is = build_is_with_ddl_job_table(ddl_tbl_id).await;
        let mut pairs = std::collections::BTreeMap::new();
        insert_running_job(&mut pairs, ddl_tbl_id, 202, "rl5", "t_run_b");
        insert_running_job(&mut pairs, ddl_tbl_id, 201, "rl5", "t_run_a");
        insert_history_job(&mut pairs, 101, "rl5", "t_hist_a");
        insert_history_job(&mut pairs, 102, "rl5", "t_hist_b");
        let store: Arc<dyn Storage> = Arc::new(MemStorage(pairs));

        // 1. state IN ('synced'): skip running jobs, keep history iterator.
        let mut r_synced =
            DDLJobRetriever::new(gotime::utc(), Some(ddl_extractor_with_states(&["synced"])));
        r_synced.is = Some(Arc::clone(&is));
        r_synced.initial(Some(&store)).await.unwrap();
        assert!(r_synced.running_jobs.is_empty());
        let hist = r_synced
            .history_job_iter
            .as_mut()
            .expect("synced must open history iterator")
            .get_last_jobs(10)
            .await
            .unwrap();
        let hist_ids: Vec<i64> = hist.into_iter().map(|j| j.id).collect();
        assert_eq!(hist_ids, vec![102, 101]);

        // 2. state IN ('running'): load running jobs sorted by job_id asc, skip history iterator.
        let mut r_running =
            DDLJobRetriever::new(gotime::utc(), Some(ddl_extractor_with_states(&["running"])));
        r_running.is = Some(Arc::clone(&is));
        r_running.initial(Some(&store)).await.unwrap();
        let run_ids: Vec<i64> = r_running.running_jobs.iter().map(|j| j.id).collect();
        assert_eq!(run_ids, vec![201, 202]);
        assert!(r_running.history_job_iter.is_none());

        // 3. state IN ('cancelled', 'queueing'): load both running jobs and history iterator.
        let mut r_both = DDLJobRetriever::new(
            gotime::utc(),
            Some(ddl_extractor_with_states(&["cancelled", "queueing"])),
        );
        r_both.is = Some(Arc::clone(&is));
        r_both.initial(Some(&store)).await.unwrap();
        let both_run_ids: Vec<i64> = r_both.running_jobs.iter().map(|j| j.id).collect();
        assert_eq!(both_run_ids, vec![201, 202]);
        assert!(r_both.history_job_iter.is_some());
    }

    #[tokio::test]
    async fn r96_ddl_jobs_next_loops_past_priv_filtered_batch() {
        use crate::exec::ExecCtx;
        use crate::infoschema_reader::DDLJobsReaderExec;
        use crate::internal::exec::executor::{Executor, new_base_executor_v2};
        use tidb_expression::{Column, new_schema};
        use tidb_memory::sqlkiller::SqlKiller;
        use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

        struct DummyAcc;
        impl GlobalVarAccessor for DummyAcc {
            fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
                Ok(String::new())
            }
            fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
                Ok(())
            }
            fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
                Ok(String::new())
            }
            fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
                Ok(())
            }
        }

        let is = build_is_with_ddl_job_table(55).await;
        let mut pairs = std::collections::BTreeMap::new();
        // Visible IDs: 26, 25, 12, 11, 1.
        // Initial batch (30..=27, 4 jobs) is 100% privilege-filtered;
        // intermediate batches (24..=13, 12 jobs = 3 full batches) are 100% privilege-filtered;
        // trailing hidden jobs (10..=2) are also 100% filtered before visible job 1.
        let visible_ids: HashSet<i64> = [26, 25, 12, 11, 1].into_iter().collect();
        for id in 1i64..=30 {
            if visible_ids.contains(&id) {
                insert_history_job(&mut pairs, id, "rl5_bug", "seen");
            } else {
                insert_history_job(&mut pairs, id, "rl5_bug", &format!("hidden_{id}"));
            }
        }
        let store: Arc<dyn Storage> = Arc::new(MemStorage(pairs));

        let fts = ddl_jobs_field_types();
        let cols: Vec<Arc<Column>> = fts
            .iter()
            .enumerate()
            .map(|(i, ft)| {
                Arc::new(Column {
                    unique_id: i as i64 + 1,
                    ret_type: Arc::new(ft.clone()),
                    ..Column::default()
                })
            })
            .collect();
        let schema = new_schema(cols);
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.max_chunk_size = 4;
        vars.init_chunk_size = 4;
        let killer = Arc::new(SqlKiller::default());
        let base = new_base_executor_v2(&vars, &killer, Some(schema), 1, Vec::new());
        let retriever = DDLJobRetriever::new(gotime::utc(), None);
        let priv_mgr: Arc<dyn PrivilegeManager> = Arc::new(AllowOneTablePriv {
            db: "rl5_bug",
            table: "seen",
        });
        let mut exec =
            DDLJobsReaderExec::new(base, retriever, is, Some(store), Some(priv_mgr), Vec::new());
        let ctx = ExecCtx::new(vars.stmt_ctx_arc());
        exec.open(&ctx).await.unwrap();

        let mut chk = new_chunk_with_capacity(&fts, 4);
        let mut seen_ids = Vec::new();
        loop {
            exec.next(&ctx, &mut chk).await.unwrap();
            if chk.num_rows() == 0 {
                break;
            }
            for i in 0..chk.num_rows() {
                let r = chk.get_row(i);
                seen_ids.push(r.get_int64(0));
                assert_eq!(r.get_string(1), b"rl5_bug");
                assert_eq!(r.get_string(2), b"seen");
            }
        }
        exec.close().await.unwrap();

        assert_eq!(
            seen_ids,
            vec![26, 25, 12, 11, 1],
            "R96: DDLJobsReaderExec::next must loop past initial and intermediate all-filtered batches"
        );
    }
}
