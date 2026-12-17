//! go-file: pkg/executor/show_ddl_jobs.go
//!
//! `DDLJobRetriever` and helpers for `INFORMATION_SCHEMA.DDL_JOBS` (`D12.13` `RL5`,
//! `specs/D12.13-infoschema-reader/runtime-local-diag-spec.md` §3.5).
//!
//! `ShowDDLJobsExec` (`ADMIN SHOW DDL JOBS`) remains in `D12.12`. Running DDL jobs are scanned
//! directly from `mysql.tidb_ddl_job` over a fresh-TSO snapshot using `tidb-tablecodec`, and
//! history DDL jobs are streamed in descending job-ID order from `mDDLJobHistoryKey` via
//! [`tidb_infoschema::meta::OwnedHLastJobIterator`].

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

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
async fn load_running_ddl_jobs(snap: &dyn Snapshot, is: &InfoSchemaV2) -> Result<Vec<Job>, Error> {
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
    match is.table_by_id(Ctx::background(), id).await {
        Some(table) => table.meta().name.o.clone(),
        None => String::new(),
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
}
