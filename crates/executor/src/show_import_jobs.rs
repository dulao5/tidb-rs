//! Read-only `SHOW IMPORT JOBS` / `SHOW IMPORT JOB <id>` implementation (`#1466`).
//!
//! Mirrors Go TiDB v8.5.8:
//! - `pkg/executor/show.go`: `ShowExec.fetchShowImportJobs`, `handleImportJobInfo`,
//!   `FillOneImportJobInfo`
//! - `pkg/executor/importer/job.go`: `GetJob`, `GetAllViewableJobs`, `convert2JobInfo`,
//!   `ImportParameters`, `JobSummary`, `JobInfo`
//! - `pkg/disttask/importinto/job.go`: `GetTaskImportedRows`, `TaskKey`
//! - `pkg/disttask/framework/storage/task_table.go`: `GetTaskByKeyWithHistory`,
//!   `GetSubtasksWithHistory`

use tidb_base::dbterror::exeerrors::ErrLoadDataJobNotFound;
use tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied;
use tidb_base::gostd::json::{Raw, unmarshal_raw};
use tidb_base::gostd::strconv::format_float;
use tidb_base::{Error, errors, go_args, mysql};
use tidb_kv::option::{InternalDistTask, InternalImportInto};
use tidb_parser::auth::UserIdentity;
use tidb_sessionctx::expropt::{RestrictedSqlArg, RestrictedSqlOptions, SQLExecutor};
use tidb_types::datum::{Datum, KindUint64};
use tidb_types::time::Time;

use crate::show::{ShowCell, ShowExec};

/// Go `importer.JobStatusRunning` (`pkg/executor/importer/job.go:55`).
pub const JOB_STATUS_RUNNING: &str = "running";
/// Go `importer.jobStatusFinished` (`pkg/executor/importer/job.go:58`).
pub const JOB_STATUS_FINISHED: &str = "finished";

/// Go `proto.ImportInto` (`pkg/disttask/framework/proto/type.go:21`).
const TASK_TYPE_IMPORT_INTO: &str = "ImportInto";
/// Go `proto.ImportStepImport` (`pkg/disttask/framework/proto/step.go:81`).
const IMPORT_STEP_IMPORT: i64 = 1;
/// Go `proto.ImportStepWriteAndIngest` (`pkg/disttask/framework/proto/step.go:92`).
const IMPORT_STEP_WRITE_AND_INGEST: i64 = 5;

/// Go `importer.baseQuerySQL` (`pkg/executor/importer/job.go:75-79`).
const BASE_QUERY_SQL: &str = "SELECT \
    id, create_time, start_time, end_time, \
    table_schema, table_name, table_id, created_by, parameters, source_file_size, \
    status, step, summary, error_message \
    FROM mysql.tidb_import_jobs";

const BINARY_UNIT_ABBRS: [&str; 9] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB", "ZiB", "YiB"];

/// Subset of Go `importer.ImportParameters` needed by `SHOW IMPORT JOBS`
/// (`pkg/executor/importer/job.go:85-93`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ImportParameters {
    pub file_location: String,
}

/// Go `importer.JobSummary` (`pkg/executor/importer/job.go:104-112`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JobSummary {
    pub imported_rows: u64,
    pub conflicted_rows: u64,
}

/// Go `importer.JobInfo` (`pkg/executor/importer/job.go:115-134`).
#[derive(Clone, Debug)]
pub struct ImportJobInfo {
    pub id: i64,
    pub create_time: Time,
    pub start_time: Option<Time>,
    pub end_time: Option<Time>,
    pub table_schema: String,
    pub table_name: String,
    pub table_id: i64,
    pub created_by: String,
    pub parameters: ImportParameters,
    pub source_file_size: i64,
    pub status: String,
    pub step: String,
    pub summary: Option<JobSummary>,
    pub error_message: String,
}

// glue: Go encoding/json object field lookup (exact match wins, else case-insensitive; last duplicate wins)
fn raw_obj_field<'a>(members: &'a [(String, Raw)], name: &str) -> Option<&'a Raw> {
    if let Some((_, v)) = members.iter().rev().find(|(k, _)| k == name) {
        return Some(v);
    }
    members
        .iter()
        .rev()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v)
}

// glue: parse a Go uint64 from a JSON Raw number literal
fn raw_as_u64(v: &Raw, ctx: &str) -> Result<u64, Error> {
    match v {
        Raw::Null => Ok(0),
        Raw::Number(lit) => lit
            .parse::<u64>()
            .map_err(|e| errors::new(format!("{ctx}: invalid uint64 '{lit}': {e}"))),
        other => Err(errors::new(format!(
            "{ctx}: expected number, got {}",
            other.kind()
        ))),
    }
}

// glue: parse Go importer.ImportParameters JSON (file-location field)
fn parse_import_parameters(raw: &str) -> Result<ImportParameters, Error> {
    let val = unmarshal_raw(raw.as_bytes())
        .map_err(|e| errors::new(format!("unmarshal import job parameters failed: {e}")))?;
    let Raw::Object(members, _) = &val else {
        if matches!(val, Raw::Null) {
            return Ok(ImportParameters::default());
        }
        return Err(errors::new(
            "unmarshal import job parameters failed: expected JSON object",
        ));
    };
    let file_location = match raw_obj_field(members, "file-location") {
        None | Some(Raw::Null) => String::new(),
        Some(Raw::String(s, _)) => s.clone(),
        Some(other) => {
            return Err(errors::new(format!(
                "unmarshal import job parameters failed: file-location expected string, got {}",
                other.kind()
            )));
        }
    };
    Ok(ImportParameters { file_location })
}

// glue: parse Go importer.JobSummary JSON (imported-rows, conflicted-rows)
fn parse_job_summary(raw: &str) -> Result<JobSummary, Error> {
    let val = unmarshal_raw(raw.as_bytes())
        .map_err(|e| errors::new(format!("unmarshal import job summary failed: {e}")))?;
    let Raw::Object(members, _) = &val else {
        if matches!(val, Raw::Null) {
            return Ok(JobSummary::default());
        }
        return Err(errors::new(
            "unmarshal import job summary failed: expected JSON object",
        ));
    };
    let imported_rows = match raw_obj_field(members, "imported-rows") {
        None => 0,
        Some(v) => raw_as_u64(v, "unmarshal import job summary imported-rows")?,
    };
    let conflicted_rows = match raw_obj_field(members, "conflicted-rows") {
        None => 0,
        Some(v) => raw_as_u64(v, "unmarshal import job summary conflicted-rows")?,
    };
    Ok(JobSummary {
        imported_rows,
        conflicted_rows,
    })
}

// glue: parse Go importinto.TaskMeta JSON (Plan.CloudStorageURI)
fn parse_task_cloud_storage_uri(raw: &[u8]) -> Result<String, Error> {
    let val = unmarshal_raw(raw)
        .map_err(|e| errors::new(format!("unmarshal import task meta failed: {e}")))?;
    let Raw::Object(members, _) = &val else {
        if matches!(val, Raw::Null) {
            return Ok(String::new());
        }
        return Err(errors::new(
            "unmarshal import task meta failed: expected JSON object",
        ));
    };
    let Some(plan_val) = raw_obj_field(members, "Plan") else {
        return Ok(String::new());
    };
    let Raw::Object(plan_members, _) = plan_val else {
        if matches!(plan_val, Raw::Null) {
            return Ok(String::new());
        }
        return Err(errors::new(
            "unmarshal import task meta failed: Plan must be a JSON object",
        ));
    };
    match raw_obj_field(plan_members, "CloudStorageURI") {
        None | Some(Raw::Null) => Ok(String::new()),
        Some(Raw::String(s, _)) => Ok(s.clone()),
        Some(other) => Err(errors::new(format!(
            "unmarshal import task meta failed: CloudStorageURI expected string, got {}",
            other.kind()
        ))),
    }
}

// glue: parse Go importinto.{ImportStepMeta,WriteIngestStepMeta} JSON (Result.LoadedRowCnt)
fn parse_subtask_loaded_row_cnt(raw: &[u8]) -> Result<u64, Error> {
    let val = unmarshal_raw(raw)
        .map_err(|e| errors::new(format!("unmarshal import subtask meta failed: {e}")))?;
    let Raw::Object(members, _) = &val else {
        if matches!(val, Raw::Null) {
            return Ok(0);
        }
        return Err(errors::new(
            "unmarshal import subtask meta failed: expected JSON object",
        ));
    };
    let Some(res_val) = raw_obj_field(members, "Result") else {
        return Ok(0);
    };
    let Raw::Object(res_members, _) = res_val else {
        if matches!(res_val, Raw::Null) {
            return Ok(0);
        }
        return Err(errors::new(
            "unmarshal import subtask meta failed: Result must be a JSON object",
        ));
    };
    match raw_obj_field(res_members, "LoadedRowCnt") {
        None => Ok(0),
        Some(v) => raw_as_u64(v, "unmarshal import subtask meta LoadedRowCnt"),
    }
}

/// Formats `database` and `table` with backtick quoting matching Go `br/pkg/utils.EncloseDBAndTable`
/// (`br/pkg/utils/schema.go:25-40`).
// glue: Go br/pkg/utils.EncloseDBAndTable
pub(crate) fn enclose_db_and_table(database: &str, table: &str) -> String {
    let db = database.replace('`', "``");
    let tbl = table.replace('`', "``");
    format!("`{db}`.`{tbl}`")
}

/// Formats a byte count using binary IEC prefixes matching Go `docker/go-units.BytesSize`
/// (`CustomSize("%.4g%s", float64(size), 1024.0, binaryAbbrs)`).
// glue: Go github.com/docker/go-units.BytesSize
pub(crate) fn format_bytes_size(size: i64) -> String {
    let mut val = size as f64;
    let mut idx = 0usize;
    while val >= 1024.0 && idx < BINARY_UNIT_ABBRS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    let formatted = format_float(val, b'g', 4, 64);
    format!("{formatted}{}", BINARY_UNIT_ABBRS[idx])
}

// glue: extract integer value from restricted-SQL result Datum
fn datum_to_i64(d: &Datum) -> i64 {
    if d.kind() == KindUint64 {
        d.get_uint64() as i64
    } else {
        d.get_int64()
    }
}

// glue: extract UTF-8 string value from restricted-SQL result Datum
fn datum_to_string(d: &Datum) -> String {
    if d.is_null() {
        return String::new();
    }
    String::from_utf8_lossy(d.get_bytes()).into_owned()
}

/// Converts a 14-column `mysql.tidb_import_jobs` row into [`ImportJobInfo`], matching Go
/// `pkg/executor/importer/job.go:293-341` (`convert2JobInfo`).
// glue: Go importer.convert2JobInfo (pkg/executor/importer/job.go:293)
pub(crate) fn convert_to_job_info(row: &[Datum]) -> Result<ImportJobInfo, Error> {
    if row.len() < 14 {
        return Err(errors::new(format!(
            "unexpected column count from mysql.tidb_import_jobs: {}",
            row.len()
        )));
    }
    let start_time = if row[2].is_null() {
        None
    } else {
        Some(row[2].get_mysql_time())
    };
    let end_time = if row[3].is_null() {
        None
    } else {
        Some(row[3].get_mysql_time())
    };
    let parameters_str = datum_to_string(&row[8]);
    let parameters = parse_import_parameters(&parameters_str)?;

    let summary_str = datum_to_string(&row[12]);
    let summary = if summary_str.is_empty() {
        None
    } else {
        Some(parse_job_summary(&summary_str)?)
    };

    let error_message = datum_to_string(&row[13]);

    Ok(ImportJobInfo {
        id: datum_to_i64(&row[0]),
        create_time: row[1].get_mysql_time(),
        start_time,
        end_time,
        table_schema: datum_to_string(&row[4]),
        table_name: datum_to_string(&row[5]),
        table_id: datum_to_i64(&row[6]),
        created_by: datum_to_string(&row[7]),
        parameters,
        source_file_size: datum_to_i64(&row[9]),
        status: datum_to_string(&row[10]),
        step: datum_to_string(&row[11]),
        summary,
        error_message,
    })
}

/// Looks up one import job by `job_id` and enforces `SUPER` or owner visibility, matching Go
/// `pkg/executor/importer/job.go:150-175` (`GetJob`).
// glue: Go importer.GetJob (pkg/executor/importer/job.go:150)
pub(crate) async fn get_import_job(
    exec: &dyn SQLExecutor,
    job_id: i64,
    user: &str,
    has_super_priv: bool,
) -> Result<ImportJobInfo, Error> {
    let sql = format!("{BASE_QUERY_SQL} WHERE id = %?");
    let opts = RestrictedSqlOptions {
        internal_request_source: Some(InternalImportInto),
        ignore_warning: true,
        ..Default::default()
    };
    let res = exec
        .exec_restricted_sql_async(&sql, &[RestrictedSqlArg::Int(job_id)], opts)
        .await?;
    if res.rows.len() != 1 {
        return Err(ErrLoadDataJobNotFound.gen_with_stack_by_args(go_args![job_id]));
    }
    let info = convert_to_job_info(&res.rows[0])?;
    if !has_super_priv && info.created_by != user {
        return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["SUPER"]));
    }
    Ok(info)
}

/// Lists all import jobs visible to `user`, matching Go
/// `pkg/executor/importer/job.go:344-371` (`GetAllViewableJobs`).
// glue: Go importer.GetAllViewableJobs (pkg/executor/importer/job.go:344)
pub(crate) async fn get_all_viewable_import_jobs(
    exec: &dyn SQLExecutor,
    user: &str,
    has_super_priv: bool,
) -> Result<Vec<ImportJobInfo>, Error> {
    let opts = RestrictedSqlOptions {
        internal_request_source: Some(InternalImportInto),
        ignore_warning: true,
        ..Default::default()
    };
    let res = if has_super_priv {
        exec.exec_restricted_sql_async(BASE_QUERY_SQL, &[], opts)
            .await?
    } else {
        let sql = format!("{BASE_QUERY_SQL} WHERE created_by = %?");
        exec.exec_restricted_sql_async(&sql, &[RestrictedSqlArg::Str(user)], opts)
            .await?
    };
    let mut infos = Vec::with_capacity(res.rows.len());
    for row in &res.rows {
        infos.push(convert_to_job_info(row)?);
    }
    Ok(infos)
}

/// Queries distributed task & subtask tables for a running import job's imported row count,
/// matching Go `pkg/disttask/importinto/job.go:120-167` (`GetTaskImportedRows`).
// glue: Go importinto.GetTaskImportedRows (pkg/disttask/importinto/job.go:120)
pub(crate) async fn get_task_imported_rows(
    exec: &dyn SQLExecutor,
    job_id: i64,
) -> Result<u64, Error> {
    let task_key = format!("{TASK_TYPE_IMPORT_INTO}/{job_id}");
    let opts = RestrictedSqlOptions {
        internal_request_source: Some(InternalDistTask),
        ignore_warning: true,
        ..Default::default()
    };
    let task_sql = "SELECT id, meta FROM mysql.tidb_global_task WHERE task_key = %? \
        UNION SELECT id, meta FROM mysql.tidb_global_task_history WHERE task_key = %?";
    let task_res = exec
        .exec_restricted_sql_async(
            task_sql,
            &[
                RestrictedSqlArg::Str(&task_key),
                RestrictedSqlArg::Str(&task_key),
            ],
            opts.clone(),
        )
        .await?;
    let Some(task_row) = task_res.rows.first() else {
        return Err(errors::new("task not found"));
    };
    if task_row.len() < 2 {
        return Err(errors::new(format!(
            "unexpected column count from mysql.tidb_global_task: {}",
            task_row.len()
        )));
    }
    let task_id = datum_to_i64(&task_row[0]);
    let meta_bytes = if task_row[1].is_null() {
        &[][..]
    } else {
        task_row[1].get_bytes()
    };
    let cloud_storage_uri = parse_task_cloud_storage_uri(meta_bytes)?;

    let step = if cloud_storage_uri.is_empty() {
        IMPORT_STEP_IMPORT
    } else {
        IMPORT_STEP_WRITE_AND_INGEST
    };

    let mut imported_rows: u64 = 0;
    for table in [
        "mysql.tidb_background_subtask",
        "mysql.tidb_background_subtask_history",
    ] {
        let subtask_sql = format!("SELECT meta FROM {table} WHERE task_key = %? AND step = %?");
        let sub_res = exec
            .exec_restricted_sql_async(
                &subtask_sql,
                &[RestrictedSqlArg::Int(task_id), RestrictedSqlArg::Int(step)],
                opts.clone(),
            )
            .await?;
        for row in &sub_res.rows {
            let bytes = if row.is_empty() || row[0].is_null() {
                &[][..]
            } else {
                row[0].get_bytes()
            };
            let loaded = parse_subtask_loaded_row_cnt(bytes)?;
            imported_rows = imported_rows.wrapping_add(loaded);
        }
    }
    Ok(imported_rows)
}

/// Formats a single [`ImportJobInfo`] into the 13 output cells of `SHOW IMPORT JOBS`,
/// matching Go `pkg/executor/show.go:2420-2457` (`FillOneImportJobInfo`).
// glue: Go executor.FillOneImportJobInfo (pkg/executor/show.go:2420)
pub(crate) fn build_import_job_row(
    info: &ImportJobInfo,
    imported_row_count: i64,
) -> [ShowCell<'static>; 13] {
    let full_table_name = enclose_db_and_table(&info.table_schema, &info.table_name);
    let imported_rows_cell = if let Some(summary) = &info.summary {
        ShowCell::Uint64(summary.imported_rows)
    } else if imported_row_count >= 0 {
        ShowCell::Uint64(imported_row_count as u64)
    } else {
        ShowCell::Null
    };
    let result_message = if info.status == JOB_STATUS_FINISHED {
        info.summary
            .as_ref()
            .filter(|s| s.conflicted_rows > 0)
            .map(|s| format!("{} conflicted rows.", s.conflicted_rows))
            .unwrap_or_default()
    } else {
        info.error_message.clone()
    };
    let start_time_cell = match info.start_time {
        Some(t) if !t.is_zero() => ShowCell::Time(t),
        _ => ShowCell::Null,
    };
    let end_time_cell = match info.end_time {
        Some(t) if !t.is_zero() => ShowCell::Time(t),
        _ => ShowCell::Null,
    };
    [
        ShowCell::Int64(info.id),
        ShowCell::Str(info.parameters.file_location.clone()),
        ShowCell::Str(full_table_name),
        ShowCell::Int64(info.table_id),
        ShowCell::Str(info.step.clone()),
        ShowCell::Str(info.status.clone()),
        ShowCell::Str(format_bytes_size(info.source_file_size)),
        imported_rows_cell,
        ShowCell::Str(result_message),
        ShowCell::Time(info.create_time),
        start_time_cell,
        end_time_cell,
        ShowCell::Str(info.created_by.clone()),
    ]
}

impl ShowExec {
    /// Executes `SHOW IMPORT JOBS` / `SHOW IMPORT JOB <id>`, matching Go
    /// `pkg/executor/show.go:2572-2611` (`ShowExec.fetchShowImportJobs`) and
    /// `pkg/executor/show.go:2459-2471` (`handleImportJobInfo`).
    // glue: Go ShowExec.fetchShowImportJobs + handleImportJobInfo (pkg/executor/show.go:2459,2572; #1466)
    pub(crate) async fn fetch_show_import_jobs(&mut self) -> Result<(), Error> {
        let Some(exec) = self.restricted_sql_executor.clone() else {
            return Err(errors::new("restricted SQL executor is not available"));
        };
        let has_super_priv = self.privilege_manager.as_deref().is_some_and(|pm| {
            pm.request_verification(&self.active_roles, "", "", "", mysql::SuperPriv)
        });
        let user = self
            .session_user
            .as_ref()
            .map(UserIdentity::to_string)
            .unwrap_or_default();

        let infos = if let Some(job_id) = self.import_job_id {
            vec![get_import_job(exec.as_ref(), job_id, &user, has_super_priv).await?]
        } else {
            get_all_viewable_import_jobs(exec.as_ref(), &user, has_super_priv).await?
        };

        for info in &infos {
            let mut imported_row_count: i64 = -1;
            if info.summary.is_none() && info.status == JOB_STATUS_RUNNING {
                let rows = get_task_imported_rows(exec.as_ref(), info.id).await?;
                imported_row_count = rows as i64;
            }
            let row = build_import_job_row(info, imported_row_count);
            self.append_row(&row);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use tidb_sessionctx::expropt::{RestrictedSqlResult, format_restricted_sql};
    use tidb_types::datum::{new_bytes_datum, new_int_datum, new_string_datum, new_time_datum};
    use tidb_types::time::{from_go_time, new_time};

    use super::*;

    type ReplyFn = Box<dyn Fn(&str) -> Result<Vec<Vec<Datum>>, Error> + Send + Sync>;

    struct MockExec {
        calls: Mutex<Vec<(String, Option<&'static str>, bool)>>,
        reply: ReplyFn,
    }

    impl SQLExecutor for MockExec {
        fn exec_restricted_sql_async<'a>(
            &'a self,
            sql: &'a str,
            args: &'a [RestrictedSqlArg<'a>],
            opts: RestrictedSqlOptions,
        ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
            let formatted = format_restricted_sql(sql, args);
            Box::pin(async move {
                let rendered = formatted?;
                self.calls.lock().unwrap().push((
                    rendered.clone(),
                    opts.internal_request_source,
                    opts.ignore_warning,
                ));
                let rows = (self.reply)(&rendered)?;
                Ok(RestrictedSqlResult {
                    columns: Vec::new(),
                    rows,
                    warnings: Vec::new(),
                })
            })
        }
    }

    fn sample_time(sec: u8) -> Time {
        let go_t = tidb_base::gostd::time::date(
            2026,
            12,
            22,
            10,
            20,
            i64::from(sec),
            0,
            &tidb_base::gostd::time::utc(),
        );
        new_time(from_go_time(&go_t), mysql::TypeTimestamp, 0)
    }

    #[allow(clippy::too_many_arguments)]
    fn make_job_row(
        id: i64,
        start_time: Option<Time>,
        end_time: Option<Time>,
        schema: &str,
        table: &str,
        table_id: i64,
        created_by: &str,
        file_location: &str,
        source_file_size: i64,
        status: &str,
        step: &str,
        summary_json: Option<&str>,
        error_msg: Option<&str>,
    ) -> Vec<Datum> {
        let params = format!(r#"{{"file-location":"{file_location}","format":"csv"}}"#);
        vec![
            new_int_datum(id),
            new_time_datum(sample_time(1)),
            start_time.map_or_else(Datum::default, new_time_datum),
            end_time.map_or_else(Datum::default, new_time_datum),
            new_string_datum(schema.to_owned()),
            new_string_datum(table.to_owned()),
            new_int_datum(table_id),
            new_string_datum(created_by.to_owned()),
            new_string_datum(params),
            new_int_datum(source_file_size),
            new_string_datum(status.to_owned()),
            new_string_datum(step.to_owned()),
            summary_json.map_or_else(Datum::default, |s| new_string_datum(s.to_owned())),
            error_msg.map_or_else(Datum::default, |s| new_string_datum(s.to_owned())),
        ]
    }

    #[test]
    fn bytes_size_and_enclose_db_table_match_go() {
        assert_eq!(format_bytes_size(0), "0B");
        assert_eq!(format_bytes_size(1023), "1023B");
        assert_eq!(format_bytes_size(1024), "1KiB");
        assert_eq!(format_bytes_size(1536), "1.5KiB");
        assert_eq!(format_bytes_size(1024 * 1024), "1MiB");
        assert_eq!(format_bytes_size(1_234_567), "1.177MiB");
        assert_eq!(format_bytes_size(-1), "-1B");

        assert_eq!(enclose_db_and_table("test", "t1"), "`test`.`t1`");
        assert_eq!(enclose_db_and_table("a`b", "c`d"), "`a``b`.`c``d`");
    }

    #[test]
    fn build_import_job_row_formats_pending_running_finished_failed() {
        // Pending job: null start/end/imported_rows.
        let pending = convert_to_job_info(&make_job_row(
            1,
            None,
            None,
            "db1",
            "t1",
            100,
            "alice@%",
            "s3://bucket/a.csv",
            1024,
            "pending",
            "",
            None,
            None,
        ))
        .unwrap();
        let row = build_import_job_row(&pending, -1);
        assert!(matches!(row[0], ShowCell::Int64(1)));
        assert!(matches!(&row[1], ShowCell::Str(s) if s == "s3://bucket/a.csv"));
        assert!(matches!(&row[2], ShowCell::Str(s) if s == "`db1`.`t1`"));
        assert!(matches!(&row[6], ShowCell::Str(s) if s == "1KiB"));
        assert!(matches!(row[7], ShowCell::Null));
        assert!(matches!(&row[8], ShowCell::Str(s) if s.is_empty()));
        assert!(matches!(row[10], ShowCell::Null));
        assert!(matches!(row[11], ShowCell::Null));

        // Finished job with conflicted rows: summary imported_rows and conflicted message.
        let finished = convert_to_job_info(&make_job_row(
            2,
            Some(sample_time(2)),
            Some(sample_time(9)),
            "db1",
            "t2",
            101,
            "root@%",
            "s3://bucket/b.csv",
            2048,
            "finished",
            "",
            Some(r#"{"imported-rows":42,"conflicted-rows":3}"#),
            Some("ignored on success"),
        ))
        .unwrap();
        let row = build_import_job_row(&finished, -1);
        assert!(matches!(row[7], ShowCell::Uint64(42)));
        assert!(matches!(&row[8], ShowCell::Str(s) if s == "3 conflicted rows."));
        assert!(matches!(row[10], ShowCell::Time(_)));
        assert!(matches!(row[11], ShowCell::Time(_)));

        // Failed job: error_message preserved in Result_Message.
        let failed = convert_to_job_info(&make_job_row(
            3,
            Some(sample_time(2)),
            Some(sample_time(5)),
            "db1",
            "t3",
            102,
            "root@%",
            "s3://bucket/c.csv",
            512,
            "failed",
            "importing",
            None,
            Some("checksum mismatch"),
        ))
        .unwrap();
        let row = build_import_job_row(&failed, -1);
        assert!(matches!(row[7], ShowCell::Null));
        assert!(matches!(&row[8], ShowCell::Str(s) if s == "checksum mismatch"));
    }

    #[tokio::test]
    async fn get_job_enforces_not_found_and_super_privilege() {
        let exec = Arc::new(MockExec {
            calls: Mutex::new(Vec::new()),
            reply: Box::new(|sql| {
                if sql.contains("WHERE id = 999") {
                    Ok(Vec::new())
                } else {
                    Ok(vec![make_job_row(
                        7,
                        None,
                        None,
                        "test",
                        "t",
                        10,
                        "owner@%",
                        "s3://b/f.csv",
                        100,
                        "pending",
                        "",
                        None,
                        None,
                    )])
                }
            }),
        });

        let err = get_import_job(exec.as_ref(), 999, "owner@%", true)
            .await
            .unwrap_err();
        assert_eq!(
            tidb_base::terror::to_sql_error(&err).code,
            tidb_base::errno::ErrLoadDataJobNotFound
        );

        let err = get_import_job(exec.as_ref(), 7, "other@%", false)
            .await
            .unwrap_err();
        assert_eq!(
            tidb_base::terror::to_sql_error(&err).code,
            tidb_base::errno::ErrSpecificAccessDenied
        );

        let ok_owner = get_import_job(exec.as_ref(), 7, "owner@%", false)
            .await
            .unwrap();
        assert_eq!(ok_owner.id, 7);

        let ok_super = get_import_job(exec.as_ref(), 7, "other@%", true)
            .await
            .unwrap();
        assert_eq!(ok_super.id, 7);
    }

    #[tokio::test]
    async fn get_all_viewable_jobs_filters_non_super_and_sums_running_subtasks() {
        let exec = Arc::new(MockExec {
            calls: Mutex::new(Vec::new()),
            reply: Box::new(|sql| {
                if sql.contains("FROM mysql.tidb_import_jobs") {
                    return Ok(vec![make_job_row(
                        11,
                        Some(sample_time(2)),
                        None,
                        "test",
                        "t",
                        10,
                        "alice@%",
                        "s3://b/f.csv",
                        4096,
                        "running",
                        "importing",
                        None,
                        None,
                    )]);
                }
                if sql.contains("mysql.tidb_global_task") && sql.contains("'ImportInto/11'") {
                    return Ok(vec![vec![
                        new_int_datum(55),
                        new_bytes_datum(br#"{"Plan":{"CloudStorageURI":""}}"#.to_vec()),
                    ]]);
                }
                if sql.contains("mysql.tidb_global_task") && sql.contains("'ImportInto/12'") {
                    return Ok(vec![vec![
                        new_int_datum(66),
                        new_bytes_datum(
                            br#"{"Plan":{"CloudStorageURI":"s3://sort/tmp"}}"#.to_vec(),
                        ),
                    ]]);
                }
                if sql.contains("mysql.tidb_background_subtask ")
                    && sql.contains("task_key = 55 AND step = 1")
                {
                    return Ok(vec![vec![new_bytes_datum(
                        br#"{"Result":{"LoadedRowCnt":10}}"#.to_vec(),
                    )]]);
                }
                if sql.contains("mysql.tidb_background_subtask_history")
                    && sql.contains("task_key = 55 AND step = 1")
                {
                    return Ok(vec![vec![new_bytes_datum(
                        br#"{"Result":{"LoadedRowCnt":25}}"#.to_vec(),
                    )]]);
                }
                if sql.contains("mysql.tidb_background_subtask ")
                    && sql.contains("task_key = 66 AND step = 5")
                {
                    return Ok(vec![vec![new_bytes_datum(
                        br#"{"Result":{"LoadedRowCnt":100}}"#.to_vec(),
                    )]]);
                }
                Ok(Vec::new())
            }),
        });

        let jobs = get_all_viewable_import_jobs(exec.as_ref(), "alice@%", false)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(
            exec.calls.lock().unwrap()[0]
                .0
                .contains("WHERE created_by = 'alice@%'")
        );

        // Local sort (step 1) sums active + history subtasks.
        let local_rows = get_task_imported_rows(exec.as_ref(), 11).await.unwrap();
        assert_eq!(local_rows, 35);

        // Global sort (CloudStorageURI non-empty -> step 5).
        let global_rows = get_task_imported_rows(exec.as_ref(), 12).await.unwrap();
        assert_eq!(global_rows, 100);

        // Missing task returns Go's "task not found" error.
        let err = get_task_imported_rows(exec.as_ref(), 999)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("task not found"), "{err}");
    }
}
