//! go-file: pkg/executor/metrics_reader.go
//!
//! Prometheus-backed `METRICS_SCHEMA.*` (`MetricRetriever`), `INFORMATION_SCHEMA.METRICS_SUMMARY`
//! (`MetricsSummaryRetriever`), and `INFORMATION_SCHEMA.METRICS_SUMMARY_BY_LABEL`
//! (`MetricsSummaryByLabelRetriever`) retrievers (`D12.15` Slice P3).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied;
use tidb_base::gostd::time as gotime;
use tidb_base::{Error, errors, go_args, mysql};
use tidb_domain::infosync::{self, err_prometheus_addr_is_not_set};
use tidb_domain::prometheus::{self, PromQueryError, PromQueryRange, PromSamplePair, PromValue};
use tidb_infoschema::metadef::MetricSchemaName;
use tidb_infoschema::metric_table_def::METRIC_TABLE_MAP;
use tidb_infoschema::metrics_schema::{
    MetricTableDef, gen_label_condition_values, get_metric_table_def,
};
use tidb_kv::option::InternalTxnOthers;
use tidb_model::TableInfo;
use tidb_planner::core::memtable_predicate_extractor::{
    MetricSummaryTableExtractor, MetricTableExtractor,
};
use tidb_planner::util::misc::QueryTimeRange;
use tidb_sessionctx::expropt::{
    RestrictedSqlArg, RestrictedSqlOptions, SQLExecutorRef, format_restricted_sql,
};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_types::datum::{Datum, new_float64_datum, new_string_datum, new_time_datum};
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{from_go_time, new_time};

/// Go `promReadTimeout` (`pkg/executor/metrics_reader.go:43`).
const PROM_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Simple name-set filter mirroring Go `inspectionFilter` (`pkg/executor/inspection_common.go`).
#[derive(Clone, Debug, Default)]
pub(crate) struct InspectionFilter {
    pub(crate) set: BTreeSet<String>,
}

impl InspectionFilter {
    /// Returns `true` when the filter is empty or contains `name`.
    // glue: Go inspectionFilter.enable helper shared across metrics_reader and inspection_*
    pub(crate) fn enable(&self, name: &str) -> bool {
        self.set.is_empty() || self.set.contains(name)
    }
}

/// `MetricRetriever` reads time-series samples from Prometheus for `METRICS_SCHEMA.*` tables.
pub(crate) struct MetricRetriever {
    table: Arc<TableInfo>,
    tbl_def: Option<&'static MetricTableDef>,
    extractor: MetricTableExtractor,
    metric_schema_range_duration: i64,
    metric_schema_step: i64,
    retrieved: bool,
    /// Optional Prometheus address override (for unit tests).
    #[cfg(test)]
    prom_addr_override: Option<String>,
}

impl MetricRetriever {
    /// Constructs a [`MetricRetriever`] from the physical plan and captured session parameters.
    // glue: MetricRetriever constructor
    pub(crate) fn new(
        table: Arc<TableInfo>,
        extractor: MetricTableExtractor,
        metric_schema_range_duration: i64,
        metric_schema_step: i64,
    ) -> Self {
        Self {
            table,
            tbl_def: None,
            extractor,
            metric_schema_range_duration,
            metric_schema_step,
            retrieved: false,
            #[cfg(test)]
            prom_addr_override: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_prom_addr(mut self, addr: String) -> Self {
        self.prom_addr_override = Some(addr);
        self
    }

    /// Retrieves metric rows from Prometheus (`pkg/executor/metrics_reader.go:54-91`).
    // go: MetricRetriever.retrieve L1
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved || self.extractor.skip_request {
            return Ok(Vec::new());
        }
        self.retrieved = true;

        let tbl_def = get_metric_table_def(&self.table.name.l)?;
        self.tbl_def = Some(tbl_def);
        let query_range = self.get_query_range();
        let mut total_rows = Vec::new();
        let quantiles: Vec<f64> = if self.extractor.quantiles.is_empty() {
            vec![tbl_def.quantile]
        } else {
            self.extractor.quantiles.clone()
        };
        for quantile in quantiles {
            let query_value = match self.query_metric(&query_range, quantile).await {
                Ok(v) => v,
                Err(PromQueryError::Api { msg, detail }) => {
                    return Err(errors::new(format!(
                        "query metric error, msg: {msg}, detail: {detail}"
                    )));
                }
                Err(PromQueryError::Transport(err)) => {
                    return Err(errors::new(format!("query metric error: {err}")));
                }
            };
            let mut part_rows = self.gen_rows(&query_value, quantile);
            total_rows.append(&mut part_rows);
        }
        Ok(total_rows)
    }

    /// Discovers Prometheus and executes `/api/v1/query_range` with up to 5 retries
    /// (`pkg/executor/metrics_reader.go:96-134`).
    // go: MetricRetriever.queryMetric L1
    async fn query_metric(
        &self,
        query_range: &PromQueryRange,
        quantile: f64,
    ) -> Result<PromValue, PromQueryError> {
        let prom_addr = {
            #[cfg(test)]
            let override_addr = self.prom_addr_override.clone();
            #[cfg(not(test))]
            let override_addr: Option<String> = None;

            if let Some(addr) = override_addr {
                addr
            } else {
                let not_set = err_prometheus_addr_is_not_set();
                let mut last_err: Option<Error> = None;
                let mut found = None;
                for attempt in 0..5 {
                    match infosync::get_prometheus_addr().await {
                        Ok(addr) => {
                            found = Some(addr);
                            break;
                        }
                        Err(err) => {
                            let is_not_set = err.equal(&not_set);
                            last_err = Some(err);
                            if is_not_set {
                                break;
                            }
                            if attempt < 4 {
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                        }
                    }
                }
                match found {
                    Some(addr) => addr,
                    None => {
                        return Err(PromQueryError::Transport(
                            last_err.unwrap_or_else(err_prometheus_addr_is_not_set),
                        ));
                    }
                }
            }
        };

        let tbl_def = self
            .tbl_def
            .ok_or_else(|| PromQueryError::Transport(errors::new("metric table def not loaded")))?;
        let prom_ql = tbl_def.gen_prom_ql(
            self.metric_schema_range_duration,
            &self.extractor.label_conditions,
            quantile,
        );

        // Share one 10s deadline across all 5 attempts (matching Go `context.WithTimeout`
        // wrapping the retry loop in `pkg/executor/metrics_reader.go:121-132`).
        let deadline = tokio::time::Instant::now() + PROM_READ_TIMEOUT;
        let mut last_err: Option<PromQueryError> = None;
        for attempt in 0..5 {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                last_err.get_or_insert_with(|| {
                    PromQueryError::Transport(errors::new("context deadline exceeded"))
                });
                break;
            }
            match prometheus::query_range(&prom_addr, &prom_ql, query_range, remaining).await {
                Ok(val) => return Ok(val),
                Err(err) => {
                    last_err = Some(err);
                    if attempt < 4 {
                        let sleep_dur = Duration::from_millis(100)
                            .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                        if !sleep_dur.is_zero() {
                            tokio::time::sleep(sleep_dur).await;
                        }
                    }
                }
            }
        }
        Err(last_err
            .unwrap_or_else(|| PromQueryError::Transport(errors::new("prometheus query failed"))))
    }

    /// Builds the Prometheus query range from the extractor and `tidb_metric_schema_step`
    /// (`pkg/executor/metrics_reader.go:138-142`).
    // go: MetricRetriever.getQueryRange L1
    fn get_query_range(&self) -> PromQueryRange {
        let step_secs = self.metric_schema_step.max(0) as u64;
        PromQueryRange {
            start: self.extractor.start_time.clone(),
            end: self.extractor.end_time.clone(),
            step: Duration::from_secs(step_secs),
        }
    }

    /// Converts a Prometheus matrix value into table rows (`pkg/executor/metrics_reader.go:144-156`).
    // go: MetricRetriever.genRows L1
    fn gen_rows(&self, value: &PromValue, quantile: f64) -> Vec<Vec<Datum>> {
        let mut rows = Vec::new();
        if let PromValue::Matrix(matrix) = value {
            for stream in matrix {
                for &sample in &stream.values {
                    rows.push(self.gen_record(&stream.metric, sample, quantile));
                }
            }
        }
        rows
    }

    /// Formats one Prometheus sample into a row matching `MetricTableDef.genColumnInfos`
    /// (`pkg/executor/metrics_reader.go:158-185`).
    // go: MetricRetriever.genRecord L1
    fn gen_record(
        &self,
        metric: &BTreeMap<String, String>,
        pair: PromSamplePair,
        quantile: f64,
    ) -> Vec<Datum> {
        let tbl_def = self.tbl_def.expect("tbl_def initialized before gen_record");
        let mut record = Vec::with_capacity(2 + tbl_def.labels.len() + 1);
        // Go `time.UnixMilli(int64(pair.Timestamp))` returns a `time.Time` in `time.Local`
        // (distinct from `StmtCtx.TimeZone()`). `gotime::unix` is UTC, so convert to `local()`.
        let sec = pair.timestamp_ms.div_euclid(1000);
        let nsec = pair.timestamp_ms.rem_euclid(1000) * 1_000_000;
        let local_time = gotime::unix(sec, nsec).in_loc(&gotime::local());
        record.push(new_time_datum(new_time(
            from_go_time(&local_time),
            mysql::TypeDatetime,
            MaxFsp,
        )));

        for &label in tbl_def.labels {
            let mut v = metric.get(label).cloned().unwrap_or_default();
            if v.is_empty()
                && let Some(cond) = self
                    .extractor
                    .label_conditions
                    .get(&label.to_ascii_lowercase())
            {
                v = gen_label_condition_values(cond);
            }
            record.push(new_string_datum(v));
        }

        if tbl_def.quantile > 0.0 {
            record.push(new_float64_datum(quantile));
        }

        if pair.value.is_nan() {
            record.push(Datum::default());
        } else {
            record.push(new_float64_datum(pair.value));
        }
        record
    }
}

/// `MetricsSummaryRetriever` reads `INFORMATION_SCHEMA.METRICS_SUMMARY`.
pub(crate) struct MetricsSummaryRetriever {
    extractor: MetricSummaryTableExtractor,
    time_range: QueryTimeRange,
    has_process_priv: bool,
    restricted_sql: Option<SQLExecutorRef>,
    retrieved: bool,
}

impl MetricsSummaryRetriever {
    /// Constructs a [`MetricsSummaryRetriever`].
    // glue: MetricsSummaryRetriever constructor
    pub(crate) fn new(
        extractor: MetricSummaryTableExtractor,
        time_range: QueryTimeRange,
        has_process_priv: bool,
        restricted_sql: Option<SQLExecutorRef>,
    ) -> Self {
        Self {
            extractor,
            time_range,
            has_process_priv,
            restricted_sql,
            retrieved: false,
        }
    }

    /// Aggregates each selected `METRICS_SCHEMA` table via internal restricted SQL
    /// (`pkg/executor/metrics_reader.go:196-262`).
    // go: MetricsSummaryRetriever.retrieve L1
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if !self.has_process_priv {
            return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
        }
        if self.retrieved || self.extractor.skip_request {
            return Ok(Vec::new());
        }
        self.retrieved = true;

        let Some(exec) = self.restricted_sql.as_ref() else {
            return Err(errors::new("restricted SQL executor is not available"));
        };
        let mut total_rows = Vec::with_capacity(METRIC_TABLE_MAP.len());
        let filter = InspectionFilter {
            set: self.extractor.metrics_names.clone(),
        };
        let condition = self.time_range.condition();
        let opts = RestrictedSqlOptions {
            internal_request_source: Some(InternalTxnOthers),
            ignore_warning: false,
        };

        // METRIC_TABLE_MAP is sorted by lowercase table name, matching Go `slices.Sort(tables)`.
        for &(name, ref def) in METRIC_TABLE_MAP {
            if !filter.enable(name) {
                continue;
            }
            let template = if def.quantile > 0.0 {
                let qs: Vec<String> = if !self.extractor.quantiles.is_empty() {
                    self.extractor
                        .quantiles
                        .iter()
                        .map(|q| format!("{q:.6}"))
                        .collect()
                } else {
                    vec!["0.99".to_owned()]
                };
                format!(
                    "select sum(value),avg(value),min(value),max(value),quantile from %n.%n {} and quantile in ({}) group by quantile order by quantile",
                    condition,
                    qs.join(","),
                )
            } else {
                format!("select sum(value),avg(value),min(value),max(value) from %n.%n {condition}")
            };
            let args = [
                RestrictedSqlArg::Str(&MetricSchemaName.l),
                RestrictedSqlArg::Str(name),
            ];

            let res = exec
                .exec_restricted_sql_async(&template, &args, opts.clone())
                .await
                .map_err(|err| {
                    let rendered = format_restricted_sql(&template, &args)
                        .unwrap_or_else(|_| template.clone());
                    errors::new(format!("execute '{rendered}' failed: {err}"))
                })?;
            for row in res.rows {
                let quantile_datum = if def.quantile > 0.0 {
                    row.last()
                        .map(datum_as_float64)
                        .map(new_float64_datum)
                        .unwrap_or_else(|| new_float64_datum(0.0))
                } else {
                    Datum::default()
                };
                total_rows.push(vec![
                    new_string_datum(name.to_owned()),
                    quantile_datum,
                    new_float64_datum(row.first().map(datum_as_float64).unwrap_or(0.0)),
                    new_float64_datum(row.get(1).map(datum_as_float64).unwrap_or(0.0)),
                    new_float64_datum(row.get(2).map(datum_as_float64).unwrap_or(0.0)),
                    new_float64_datum(row.get(3).map(datum_as_float64).unwrap_or(0.0)),
                    new_string_datum(def.comment.to_owned()),
                ]);
            }
        }
        let _ = stmt_ctx;
        Ok(total_rows)
    }
}

/// `MetricsSummaryByLabelRetriever` reads `INFORMATION_SCHEMA.METRICS_SUMMARY_BY_LABEL`.
pub(crate) struct MetricsSummaryByLabelRetriever {
    extractor: MetricSummaryTableExtractor,
    time_range: QueryTimeRange,
    has_process_priv: bool,
    restricted_sql: Option<SQLExecutorRef>,
    retrieved: bool,
}

impl MetricsSummaryByLabelRetriever {
    /// Constructs a [`MetricsSummaryByLabelRetriever`].
    // glue: MetricsSummaryByLabelRetriever constructor
    pub(crate) fn new(
        extractor: MetricSummaryTableExtractor,
        time_range: QueryTimeRange,
        has_process_priv: bool,
        restricted_sql: Option<SQLExecutorRef>,
    ) -> Self {
        Self {
            extractor,
            time_range,
            has_process_priv,
            restricted_sql,
            retrieved: false,
        }
    }

    /// Aggregates each selected `METRICS_SCHEMA` table grouped by label columns via internal
    /// restricted SQL (`pkg/executor/metrics_reader.go:273-365`).
    // go: MetricsSummaryByLabelRetriever.retrieve L1
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if !self.has_process_priv {
            return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
        }
        if self.retrieved || self.extractor.skip_request {
            return Ok(Vec::new());
        }
        self.retrieved = true;

        let Some(exec) = self.restricted_sql.as_ref() else {
            return Err(errors::new("restricted SQL executor is not available"));
        };
        let mut total_rows = Vec::with_capacity(METRIC_TABLE_MAP.len());
        let filter = InspectionFilter {
            set: self.extractor.metrics_names.clone(),
        };
        let condition = self.time_range.condition();
        let opts = RestrictedSqlOptions {
            internal_request_source: Some(InternalTxnOthers),
            ignore_warning: false,
        };

        for &(name, ref def) in METRIC_TABLE_MAP {
            if !filter.enable(name) {
                continue;
            }
            let mut cols: Vec<&str> = def.labels.to_vec();
            let mut cond = condition.clone();
            if def.quantile > 0.0 {
                cols.push("quantile");
                if !self.extractor.quantiles.is_empty() {
                    let qs: Vec<String> = self
                        .extractor
                        .quantiles
                        .iter()
                        .map(|q| format!("{q:.6}"))
                        .collect();
                    cond.push_str(" and quantile in (");
                    cond.push_str(&qs.join(","));
                    cond.push(')');
                } else {
                    cond.push_str(" and quantile=0.99");
                }
            }
            let template = if !cols.is_empty() {
                let joined = cols.join("`,`");
                format!(
                    "select sum(value),avg(value),min(value),max(value),`{joined}` from %n.%n {cond} group by `{joined}` order by `{joined}`"
                )
            } else {
                format!("select sum(value),avg(value),min(value),max(value) from %n.%n {cond}")
            };
            let args = [
                RestrictedSqlArg::Str(&MetricSchemaName.l),
                RestrictedSqlArg::Str(name),
            ];

            let res = exec
                .exec_restricted_sql_async(&template, &args, opts.clone())
                .await
                .map_err(|err| {
                    let rendered = format_restricted_sql(&template, &args)
                        .unwrap_or_else(|_| template.clone());
                    errors::new(format!("execute '{rendered}' failed: {err}"))
                })?;

            let non_instance_label_index =
                usize::from(!def.labels.is_empty() && def.labels[0] == "instance");
            const SKIP_COLS: usize = 4;
            for row in res.rows {
                let instance = if non_instance_label_index > 0 {
                    row.get(SKIP_COLS).map(datum_as_string).unwrap_or_default()
                } else {
                    String::new()
                };
                let mut labels = Vec::new();
                for (i, &label) in def.labels[non_instance_label_index..].iter().enumerate() {
                    let mut val = row
                        .get(SKIP_COLS + non_instance_label_index + i)
                        .map(datum_as_string)
                        .unwrap_or_default();
                    if label == "store" || label == "store_id" {
                        val = format!("store_id:{val}");
                    }
                    labels.push(val);
                }
                let quantile_datum = if def.quantile > 0.0 {
                    row.last()
                        .map(datum_as_float64)
                        .map(new_float64_datum)
                        .unwrap_or_else(|| new_float64_datum(0.0))
                } else {
                    Datum::default()
                };
                total_rows.push(vec![
                    new_string_datum(instance),
                    new_string_datum(name.to_owned()),
                    new_string_datum(labels.join(", ")),
                    quantile_datum,
                    new_float64_datum(row.first().map(datum_as_float64).unwrap_or(0.0)),
                    new_float64_datum(row.get(1).map(datum_as_float64).unwrap_or(0.0)),
                    new_float64_datum(row.get(2).map(datum_as_float64).unwrap_or(0.0)),
                    new_float64_datum(row.get(3).map(datum_as_float64).unwrap_or(0.0)),
                    new_string_datum(def.comment.to_owned()),
                ]);
            }
        }
        let _ = stmt_ctx;
        Ok(total_rows)
    }
}

/// Reads a float64 from a materialized `Datum`, returning `0.0` for SQL `NULL`.
///
/// Intentional determinism over Go's `chunk.Row.GetFloat64` on NULL slots: in Go
/// `MetricsSummaryRetriever.retrieve` (`pkg/executor/metrics_reader.go:240-243`) and
/// `MetricsSummaryByLabelRetriever.retrieve` (`:341-344`), `row.GetFloat64(col)` reads the
/// uninitialized bytes left in `chunk.Column.elemBuf` whenever an aggregate (`sum`/`avg`/`min`/
/// `max`) is SQL `NULL` (e.g. a label group whose samples are all `NaN -> NULL`), making Go's
/// output non-deterministic across runs (and `0` is one of the values Go can emit). Returning
/// `0.0` deterministically avoids reading uninitialized memory while staying within Go's valid
/// output set.
// glue: Go chunk.Row.GetFloat64 helper on RestrictedSqlResult Datum (deterministic 0.0 on NULL)
pub(crate) fn datum_as_float64(d: &Datum) -> f64 {
    if d.is_null() { 0.0 } else { d.get_float64() }
}

/// Reads a string from a materialized `Datum`, returning `""` for SQL `NULL` (matching Go
/// `chunk.Row.GetString`).
// glue: Go chunk.Row.GetString helper on RestrictedSqlResult Datum
pub(crate) fn datum_as_string(d: &Datum) -> String {
    if d.is_null() {
        String::new()
    } else {
        String::from_utf8_lossy(d.get_bytes()).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use tidb_parser::model::CIStr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn metric_retriever_decodes_local_time_labels_quantile_and_nan() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"instance":"127.0.0.1:10080"},"values":[[1700000000,"2.5"],[1700000060,"NaN"]]}]}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let mut ext = MetricTableExtractor::default();
        ext.start_time = gotime::unix(1_700_000_000, 0);
        ext.end_time = gotime::unix(1_700_000_060, 0);
        ext.quantiles = vec![0.95, 0.99];
        let mut cond = HashSet::new();
        cond.insert("Select".to_owned());
        ext.label_conditions.insert("sql_type".to_owned(), cond);

        let tbl = Arc::new(TableInfo {
            name: CIStr::new("tidb_query_duration"),
            ..TableInfo::default()
        });
        let mut retriever = MetricRetriever::new(tbl, ext, 60, 60).with_prom_addr(addr);
        let rows = retriever.retrieve().await.unwrap();
        // 2 quantiles * 2 samples = 4 rows
        assert_eq!(rows.len(), 4);
        // Column 0 is local wall-clock time for unix 1700000000
        let expected_t = gotime::unix(1_700_000_000, 0).in_loc(&gotime::local());
        let expected_str =
            new_time(from_go_time(&expected_t), mysql::TypeDatetime, MaxFsp).string();
        assert_eq!(rows[0][0].get_mysql_time().string(), expected_str);
        // instance from Prometheus metric
        assert_eq!(rows[0][1].get_bytes(), b"127.0.0.1:10080");
        // missing sql_type label filled from LabelConditions
        assert_eq!(rows[0][2].get_bytes(), b"Select");
        // quantile column (row 0 = 0.95, row 2 = 0.99)
        assert_eq!(rows[0][3].get_float64(), 0.95);
        assert_eq!(rows[2][3].get_float64(), 0.99);
        // values: 2.5 and NULL for NaN
        assert_eq!(rows[0][4].get_float64(), 2.5);
        assert!(rows[1][4].is_null());
        // Second call is idempotent (retrieved == true)
        assert!(retriever.retrieve().await.unwrap().is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn metrics_summary_requires_process_priv() {
        let mut r = MetricsSummaryRetriever::new(
            MetricSummaryTableExtractor::default(),
            QueryTimeRange::default(),
            false,
            None,
        );
        let err = r.retrieve(None).await.unwrap_err();
        assert!(
            err.to_string().contains("PROCESS"),
            "expected PROCESS access denied, got: {err}"
        );

        let mut r2 = MetricsSummaryByLabelRetriever::new(
            MetricSummaryTableExtractor::default(),
            QueryTimeRange::default(),
            false,
            None,
        );
        let err2 = r2.retrieve(None).await.unwrap_err();
        assert!(
            err2.to_string().contains("PROCESS"),
            "expected PROCESS access denied, got: {err2}"
        );
    }

    #[tokio::test]
    async fn metrics_summary_by_label_null_aggregates_return_deterministic_zero() {
        use std::future::Future;
        use std::pin::Pin;
        use tidb_sessionctx::expropt::{RestrictedSqlResult, SQLExecutor};

        struct StubSqlExec {
            seen_sqls: parking_lot::Mutex<Vec<String>>,
        }
        impl SQLExecutor for StubSqlExec {
            fn exec_restricted_sql_async<'a>(
                &'a self,
                sql: &'a str,
                args: &'a [RestrictedSqlArg<'a>],
                _opts: RestrictedSqlOptions,
            ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>>
            {
                let rendered = format_restricted_sql(sql, args).unwrap();
                self.seen_sqls.lock().push(rendered);
                // Return one non-NULL row followed by a NULL-aggregate row (e.g. all-NaN group).
                let rows = vec![
                    vec![
                        new_float64_datum(10.0),
                        new_float64_datum(5.0),
                        new_float64_datum(2.0),
                        new_float64_datum(8.0),
                        new_string_datum("127.0.0.1:10080".to_owned()),
                        new_string_datum("get".to_owned()),
                        new_float64_datum(0.99),
                    ],
                    vec![
                        Datum::default(), // sum(value) = NULL
                        Datum::default(), // avg(value) = NULL
                        Datum::default(), // min(value) = NULL
                        Datum::default(), // max(value) = NULL
                        new_string_datum("127.0.0.1:10080".to_owned()),
                        new_string_datum("empty_nan_cmd".to_owned()),
                        new_float64_datum(0.99),
                    ],
                ];
                Box::pin(async move {
                    Ok(RestrictedSqlResult {
                        columns: Vec::new(),
                        rows,
                        warnings: Vec::new(),
                    })
                })
            }
        }

        let stub = Arc::new(StubSqlExec {
            seen_sqls: parking_lot::Mutex::new(Vec::new()),
        });
        let mut ext = MetricSummaryTableExtractor::default();
        ext.metrics_names
            .insert("pd_client_cmd_duration".to_owned());
        ext.quantiles = vec![0.99];
        let mut r = MetricsSummaryByLabelRetriever::new(
            ext,
            QueryTimeRange::default(),
            true,
            Some(Arc::clone(&stub) as SQLExecutorRef),
        );
        let rows = r.retrieve(None).await.unwrap();
        assert_eq!(rows.len(), 2);
        // Verified %n.%n parameterization rendered `metrics_schema`.`pd_client_cmd_duration`.
        let sqls = stub.seen_sqls.lock();
        assert_eq!(sqls.len(), 1);
        assert!(
            sqls[0].contains("from `metrics_schema`.`pd_client_cmd_duration`"),
            "unexpected SQL: {}",
            sqls[0]
        );
        // Row 0: non-NULL aggregates preserved.
        assert_eq!(rows[0][4].get_float64(), 10.0);
        assert_eq!(rows[0][5].get_float64(), 5.0);
        assert_eq!(rows[0][6].get_float64(), 2.0);
        assert_eq!(rows[0][7].get_float64(), 8.0);
        // Row 1: NULL aggregates deterministically yield 0.0 (never stale residual values from row 0).
        assert_eq!(rows[1][2].get_bytes(), b"empty_nan_cmd");
        assert_eq!(rows[1][3].get_float64(), 0.99);
        assert_eq!(rows[1][4].get_float64(), 0.0);
        assert_eq!(rows[1][5].get_float64(), 0.0);
        assert_eq!(rows[1][6].get_float64(), 0.0);
        assert_eq!(rows[1][7].get_float64(), 0.0);
    }
}
