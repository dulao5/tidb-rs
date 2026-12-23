//! go-file: pkg/executor/inspection_result.go
//!
//! `INFORMATION_SCHEMA.INSPECTION_RESULT` retriever and all 5 built-in inspection rules
//! (`config`, `version`, `node-load`, `critical-error`, `threshold-check`; `D12.15` Slice P5).

#![allow(non_upper_case_globals)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use tidb_base::gostd::strconv::format_float;
use tidb_base::{Error, errors};
use tidb_infoschema::metadef::MetricSchemaName;
use tidb_infoschema::metrics_schema::get_metric_table_def;
use tidb_kv::option::InternalTxnMeta;
use tidb_planner::core::memtable_predicate_extractor::InspectionResultTableExtractor;
use tidb_planner::util::misc::{QueryTimeRange, format_metric_time};
use tidb_sessionctx::expropt::{
    RestrictedSqlArg, RestrictedSqlOptions, SQLExecutorRef, format_restricted_sql,
};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::InspectionTableCache;
use tidb_types::datum::{
    Datum, KindFloat32, KindFloat64, KindInt64, KindMysqlTime, KindNull, KindUint64,
    new_string_datum,
};

use crate::metrics_reader::{datum_as_float64, datum_as_string};

const SIZE_KB: u64 = 1024;
const SIZE_MB: u64 = 1024 * SIZE_KB;
const SIZE_GB: u64 = 1024 * SIZE_MB;
const SIZE_TB: u64 = 1024 * SIZE_GB;
const SIZE_PB: u64 = 1024 * SIZE_TB;

/// Represents an abnormal diagnosis result (`inspectionResult`, `inspection_result.go:43-56`).
#[derive(Clone, Debug, Default, PartialEq)]
struct InspectionResult {
    tp: String,
    instance: String,
    status_address: String,
    item: String,
    actual: String,
    expected: String,
    severity: String,
    detail: String,
    degree: f64,
}

/// Rule name wrapper (`inspectionName`, `inspection_result.go:58,71-73`).
#[derive(Clone, Copy, Debug)]
struct InspectionName(&'static str);

impl InspectionName {
    // go: inspectionName.name L1
    fn name(self) -> &'static str {
        self.0
    }
}

/// Name-set and time-range filter shared across `metrics_reader` and `inspection_*`
/// (`inspectionFilter`, `inspection_result.go:60-77`).
#[derive(Clone, Debug, Default)]
pub(crate) struct InspectionFilter {
    pub(crate) set: BTreeSet<String>,
    pub(crate) time_range: QueryTimeRange,
}

impl InspectionFilter {
    // go: inspectionFilter.enable L1
    pub(crate) fn enable(&self, name: &str) -> bool {
        self.set.is_empty() || self.set.contains(name)
    }
}

/// Shared execution context passed to inspection rules so every sub-SQL executes on an isolated
/// internal session (`InternalTxnMeta`) sharing one RAII-guarded `InspectionTableCache`.
struct InspectExecCtx<'a> {
    exec: &'a SQLExecutorRef,
    stmt_ctx: Option<&'a StatementContext>,
    opts: RestrictedSqlOptions,
}

impl<'a> InspectExecCtx<'a> {
    // glue: append warning to outer StatementContext when present
    fn append_warning(&self, msg: String) {
        if let Some(sc) = self.stmt_ctx {
            sc.append_warning(errors::new(msg));
        }
    }

    // glue: run raw pre-rendered SQL without extra placeholder parsing (Go ExecRestrictedSQL with 0 args)
    async fn query_raw(&self, sql: &str) -> Result<Vec<Vec<Datum>>, Error> {
        let escaped = sql.replace('%', "%%");
        let res = self
            .exec
            .exec_restricted_sql_async(&escaped, &[], self.opts.clone())
            .await?;
        Ok(res.rows)
    }

    // glue: run parameterized restricted SQL template (`%?` / `%n`)
    async fn query_args(
        &self,
        template: &str,
        args: &[RestrictedSqlArg<'_>],
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let res = self
            .exec
            .exec_restricted_sql_async(template, args, self.opts.clone())
            .await?;
        Ok(res.rows)
    }
}

/// RAII guard clearing the per-statement `InspectionTableCache` on return, error, cancellation,
/// or panic (matching Go `defer func() { sctx.GetSessionVars().InspectionTableCache = nil }()`).
struct InspectionCacheGuard {
    cache: InspectionTableCache,
}

impl Drop for InspectionCacheGuard {
    // glue: RAII cleanup of InspectionTableCache entries on exit/cancel/panic
    fn drop(&mut self) {
        self.cache.lock().clear();
    }
}

/// `inspectionResultRetriever` reads `INFORMATION_SCHEMA.INSPECTION_RESULT`
/// (`pkg/executor/inspection_result.go:108-211`).
pub(crate) struct InspectionResultRetriever {
    retrieved: bool,
    extractor: InspectionResultTableExtractor,
    time_range: QueryTimeRange,
    restricted_sql: Option<SQLExecutorRef>,
    instance_to_status_address: Option<HashMap<String, String>>,
    status_to_instance_address: HashMap<String, String>,
}

impl InspectionResultRetriever {
    /// Constructs an [`InspectionResultRetriever`].
    // glue: InspectionResultRetriever constructor
    pub(crate) fn new(
        extractor: InspectionResultTableExtractor,
        time_range: QueryTimeRange,
        restricted_sql: Option<SQLExecutorRef>,
    ) -> Self {
        Self {
            retrieved: false,
            extractor,
            time_range,
            restricted_sql,
            instance_to_status_address: None,
            status_to_instance_address: HashMap::new(),
        }
    }

    /// Runs the selected inspection rules in Go order, sorts each rule's results stably, and
    /// fills missing `INSTANCE` / `STATUS_ADDRESS` from `CLUSTER_INFO`
    /// (`pkg/executor/inspection_result.go:117-211`).
    // go: inspectionResultRetriever.retrieve L2 (RAII InspectionCacheGuard via RestrictedSqlOptions, N2; failpoint mockMergeMockInspectionTables omitted)
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved || self.extractor.skip_inspection {
            return Ok(Vec::new());
        }
        self.retrieved = true;

        let Some(exec) = self.restricted_sql.as_ref().map(Arc::clone) else {
            return Err(errors::new("restricted SQL executor is not available"));
        };

        let cache: InspectionTableCache = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let _cache_guard = InspectionCacheGuard {
            cache: Arc::clone(&cache),
        };
        let ictx = InspectExecCtx {
            exec: &exec,
            stmt_ctx,
            opts: RestrictedSqlOptions {
                internal_request_source: Some(InternalTxnMeta),
                ignore_warning: false,
                inspection_table_cache: Some(cache),
            },
        };

        if self.instance_to_status_address.is_none() {
            let mut inst_to_status = HashMap::new();
            let mut status_to_inst = HashMap::new();
            match ictx
                .query_raw("select instance,status_address from information_schema.cluster_info;")
                .await
            {
                Ok(rows) => {
                    for row in rows {
                        if row.len() < 2 {
                            continue;
                        }
                        let inst = datum_as_string(&row[0]);
                        let status = datum_as_string(&row[1]);
                        inst_to_status.insert(inst.clone(), status.clone());
                        status_to_inst.insert(status, inst);
                    }
                }
                Err(err) => {
                    ictx.append_warning(format!("get cluster info failed: {err}"));
                }
            }
            self.instance_to_status_address = Some(inst_to_status);
            self.status_to_instance_address = status_to_inst;
        }

        let rules = InspectionFilter {
            set: self.extractor.rules.clone(),
            time_range: QueryTimeRange::default(),
        };
        let items = InspectionFilter {
            set: self.extractor.items.clone(),
            time_range: self.time_range.clone(),
        };

        let all_rules: [InspectionRuleKind; 5] = [
            InspectionRuleKind::Config(ConfigInspection(InspectionName("config"))),
            InspectionRuleKind::Version(VersionInspection(InspectionName("version"))),
            InspectionRuleKind::NodeLoad(NodeLoadInspection(InspectionName("node-load"))),
            InspectionRuleKind::CriticalError(CriticalErrorInspection(InspectionName(
                "critical-error",
            ))),
            InspectionRuleKind::ThresholdCheck(ThresholdCheckInspection(InspectionName(
                "threshold-check",
            ))),
        ];

        let empty_map = HashMap::new();
        let inst_to_status = self
            .instance_to_status_address
            .as_ref()
            .unwrap_or(&empty_map);
        let mut final_rows = Vec::new();
        for r in all_rules {
            let name = r.name();
            if !rules.enable(name) {
                continue;
            }
            let mut results = r.inspect(&ictx, &items).await;
            if results.is_empty() {
                continue;
            }
            // Match Go `slices.SortFunc` (`inspection_result.go:173-189`):
            // (-degree, item, actual, tp, instance).
            results.sort_by(|i, j| {
                go_cmp_f64(j.degree, i.degree)
                    .then_with(|| i.item.cmp(&j.item))
                    .then_with(|| i.actual.cmp(&j.actual))
                    .then_with(|| i.tp.cmp(&j.tp))
                    .then_with(|| i.instance.cmp(&j.instance))
            });
            for mut result in results {
                if result.instance.is_empty()
                    && let Some(inst) = self.status_to_instance_address.get(&result.status_address)
                {
                    result.instance = inst.clone();
                }
                if result.status_address.is_empty()
                    && let Some(status) = inst_to_status.get(&result.instance)
                {
                    result.status_address = status.clone();
                }
                final_rows.push(vec![
                    new_string_datum(name.to_owned()),
                    new_string_datum(result.item),
                    new_string_datum(result.tp),
                    new_string_datum(result.instance),
                    new_string_datum(result.status_address),
                    new_string_datum(result.actual),
                    new_string_datum(result.expected),
                    new_string_datum(result.severity),
                    new_string_datum(result.detail),
                ]);
            }
        }
        Ok(final_rows)
    }
}

/// Go `cmp.Compare[float64]` ordering (`NaN < -Inf < finite < +Inf`).
// glue: Go cmp.Compare[float64] ordering for inspectionResult sort stability
fn go_cmp_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

enum InspectionRuleKind {
    Config(ConfigInspection),
    Version(VersionInspection),
    NodeLoad(NodeLoadInspection),
    CriticalError(CriticalErrorInspection),
    ThresholdCheck(ThresholdCheckInspection),
}

impl InspectionRuleKind {
    // glue: dispatch inspectionRule.name
    fn name(&self) -> &'static str {
        match self {
            Self::Config(r) => r.0.name(),
            Self::Version(r) => r.0.name(),
            Self::NodeLoad(r) => r.0.name(),
            Self::CriticalError(r) => r.0.name(),
            Self::ThresholdCheck(r) => r.0.name(),
        }
    }

    // glue: dispatch inspectionRule.inspect
    async fn inspect(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        match self {
            Self::Config(r) => r.inspect(ictx, filter).await,
            Self::Version(r) => r.inspect(ictx, filter).await,
            Self::NodeLoad(r) => r.inspect(ictx, filter).await,
            Self::CriticalError(r) => r.inspect(ictx, filter).await,
            Self::ThresholdCheck(r) => r.inspect(ictx, filter).await,
        }
    }
}

/// `configInspection` (`pkg/executor/inspection_result.go:82, 213-452`).
struct ConfigInspection(InspectionName);

impl ConfigInspection {
    // go: configInspection.inspect L1
    async fn inspect(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let mut results = self.inspect_diff_config(ictx, filter).await;
        results.extend(self.inspect_check_config(ictx, filter).await);
        results
    }

    // go: configInspection.inspectDiffConfig L1
    async fn inspect_diff_config(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let ignore_config_key: Vec<String> = [
            // TiDB
            "port",
            "status.status-port",
            "host",
            "path",
            "advertise-address",
            "status.status-port",
            "log.file.filename",
            "log.slow-query-file",
            "tmp-storage-path",
            // PD
            "advertise-client-urls",
            "advertise-peer-urls",
            "client-urls",
            "data-dir",
            "log-file",
            "log.file.filename",
            "metric.job",
            "name",
            "peer-urls",
            // TiKV
            "server.addr",
            "server.advertise-addr",
            "server.advertise-status-addr",
            "server.status-addr",
            "log-file",
            "raftstore.raftdb-path",
            "storage.data-dir",
            "storage.block-cache.capacity",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();

        let rows = match ictx
            .query_args(
                "select type, `key`, count(distinct value) as c from information_schema.cluster_config where `key` not in (%?) group by type, `key` having c > 1",
                &[RestrictedSqlArg::StrSlice(&ignore_config_key)],
            )
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("check configuration consistency failed: {err}"));
                Vec::new()
            }
        };

        let mut results = Vec::new();
        for row in rows {
            let tp = row.first().map(datum_as_string).unwrap_or_default();
            let key = row.get(1).map(datum_as_string).unwrap_or_default();
            if filter.enable(&key) {
                let detail = match ictx
                    .query_args(
                        "select value, instance from information_schema.cluster_config where type=%? and `key`=%?;",
                        &[RestrictedSqlArg::Str(&tp), RestrictedSqlArg::Str(&key)],
                    )
                    .await
                {
                    Ok(detail_rows) => {
                        let mut m: BTreeMap<String, Vec<String>> = BTreeMap::new();
                        for drow in detail_rows {
                            let val = drow.first().map(datum_as_string).unwrap_or_default();
                            let inst = drow.get(1).map(datum_as_string).unwrap_or_default();
                            m.entry(val).or_default().push(inst);
                        }
                        let mut groups = Vec::with_capacity(m.len());
                        for (k, mut v) in m {
                            v.sort();
                            groups.push(format!("{} config value is {k}", v.join(",")));
                        }
                        groups.sort();
                        groups.join("\n")
                    }
                    Err(err) => {
                        ictx.append_warning(format!(
                            "check configuration consistency failed: {err}"
                        ));
                        format!(
                            "the cluster has different config value of {key}, execute the sql to see more detail: select * from information_schema.cluster_config where type='{tp}' and `key`='{key}'"
                        )
                    }
                };
                results.push(InspectionResult {
                    tp,
                    instance: String::new(),
                    status_address: String::new(),
                    item: key,
                    actual: "inconsistent".to_owned(),
                    expected: "consistent".to_owned(),
                    severity: "warning".to_owned(),
                    detail,
                    degree: 0.0,
                });
            }
        }
        results
    }

    // go: configInspection.inspectCheckConfig L2 (per-iteration rows vec fixes Go loop-carried rows reuse on error)
    async fn inspect_check_config(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        struct CheckCase {
            table: &'static str,
            key: &'static str,
            expect: &'static str,
            cond: &'static str,
            detail: &'static str,
        }
        let cases = [
            CheckCase {
                table: "cluster_config",
                key: "log.slow-threshold",
                expect: "> 0",
                cond: "type = 'tidb' and `key` = 'log.slow-threshold' and value = '0'",
                detail: "slow-threshold = 0 will record every query to slow log, it may affect performance",
            },
            CheckCase {
                table: "cluster_config",
                key: "raftstore.sync-log",
                expect: "true",
                cond: "type = 'tikv' and `key` = 'raftstore.sync-log' and value = 'false'",
                detail: "sync-log should be true to avoid recover region when the machine breaks down",
            },
            CheckCase {
                table: "cluster_systeminfo",
                key: "transparent_hugepage_enabled",
                expect: "always madvise [never]",
                cond: "system_name = 'kernel' and name = 'transparent_hugepage_enabled' and value not like '%[never]%'",
                detail: "Transparent HugePages can cause memory allocation delays during runtime, TiDB recommends that you disable Transparent HugePages on all TiDB servers",
            },
        ];

        let mut results = Vec::new();
        for cas in cases {
            if !filter.enable(cas.key) {
                continue;
            }
            let sql = format!(
                "select type,instance,value from information_schema.{} where {}",
                cas.table, cas.cond
            );
            let rows = match ictx.query_raw(&sql).await {
                Ok(rows) => rows,
                Err(err) => {
                    ictx.append_warning(format!("check configuration in reason failed: {err}"));
                    continue;
                }
            };
            for row in rows {
                results.push(InspectionResult {
                    tp: row.first().map(datum_as_string).unwrap_or_default(),
                    instance: row.get(1).map(datum_as_string).unwrap_or_default(),
                    status_address: String::new(),
                    item: cas.key.to_owned(),
                    actual: row.get(2).map(datum_as_string).unwrap_or_default(),
                    expected: cas.expect.to_owned(),
                    severity: "warning".to_owned(),
                    detail: cas.detail.to_owned(),
                    degree: 0.0,
                });
            }
        }
        results.extend(self.check_tikv_block_cache_size_config(ictx, filter).await);
        results
    }

    // go: configInspection.checkTiKVBlockCacheSizeConfig L1
    async fn check_tikv_block_cache_size_config(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let item = "storage.block-cache.capacity";
        if !filter.enable(item) {
            return Vec::new();
        }
        let rows = match ictx
            .query_raw("select instance,value from information_schema.cluster_config where type='tikv' and `key` = 'storage.block-cache.capacity'")
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("check configuration in reason failed: {err}"));
                Vec::new()
            }
        };
        let extract_ip = |addr: &str| -> String {
            match addr.find(':') {
                Some(idx) => addr[..idx].to_owned(),
                None => addr.to_owned(),
            }
        };

        let mut ip_to_block_size: BTreeMap<String, u64> = BTreeMap::new();
        let mut ip_to_count: HashMap<String, usize> = HashMap::new();
        for row in rows {
            let ip = extract_ip(&row.first().map(datum_as_string).unwrap_or_default());
            let size_str = row.get(1).map(datum_as_string).unwrap_or_default();
            let size = match self.convert_readable_size_to_byte_size(&size_str) {
                Ok(sz) => sz,
                Err(err) => {
                    ictx.append_warning(format!(
                        "check TiKV block-cache configuration in reason failed: {err}"
                    ));
                    return Vec::new();
                }
            };
            let entry = ip_to_block_size.entry(ip.clone()).or_insert(0);
            *entry = entry.wrapping_add(size);
            *ip_to_count.entry(ip).or_insert(0) += 1;
        }

        let mem_rows = match ictx
            .query_raw(
                "select instance, value from metrics_schema.node_total_memory where time=now()",
            )
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("check configuration in reason failed: {err}"));
                Vec::new()
            }
        };
        let mut ip_to_memory_size: HashMap<String, f64> = HashMap::new();
        for row in mem_rows {
            let ip = extract_ip(&row.first().map(datum_as_string).unwrap_or_default());
            let size = row.get(1).map(datum_as_float64).unwrap_or(0.0);
            *ip_to_memory_size.entry(ip).or_insert(0.0) += size;
        }

        let mut results = Vec::new();
        for (ip, block_size) in ip_to_block_size {
            if let Some(&memory_size) = ip_to_memory_size.get(&ip)
                && (block_size as f64) > memory_size * 0.45
            {
                let count = ip_to_count.get(&ip).copied().unwrap_or(0);
                let detail = format!(
                    "There are {count} TiKV server in {ip} node, the total 'storage.block-cache.capacity' of TiKV is more than (0.45 * total node memory)"
                );
                results.push(InspectionResult {
                    tp: "tikv".to_owned(),
                    instance: ip,
                    status_address: String::new(),
                    item: item.to_owned(),
                    actual: block_size.to_string(),
                    expected: format!("< {}", fmt_go_fixed(memory_size * 0.45, 0)),
                    severity: "warning".to_owned(),
                    detail,
                    degree: 0.0,
                });
            }
        }
        results
    }

    // go: configInspection.convertReadableSizeToByteSize L1
    fn convert_readable_size_to_byte_size(&self, size_str: &str) -> Result<u64, Error> {
        let rate = if size_str.ends_with("KiB") {
            SIZE_KB
        } else if size_str.ends_with("MiB") {
            SIZE_MB
        } else if size_str.ends_with("GiB") {
            SIZE_GB
        } else if size_str.ends_with("TiB") {
            SIZE_TB
        } else if size_str.ends_with("PiB") {
            SIZE_PB
        } else {
            1
        };
        let num_str = if rate != 1 && size_str.len() > 3 {
            &size_str[..size_str.len() - 3]
        } else {
            size_str
        };
        let size: i64 = num_str.parse().map_err(|e: std::num::ParseIntError| {
            let reason = match e.kind() {
                std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                    "value out of range"
                }
                _ => "invalid syntax",
            };
            errors::new(format!("strconv.Atoi: parsing {num_str:?}: {reason}"))
        })?;
        Ok((size as u64).wrapping_mul(rate))
    }
}

/// `versionInspection` (`pkg/executor/inspection_result.go:86, 454-478`).
struct VersionInspection(InspectionName);

impl VersionInspection {
    // go: versionInspection.inspect L1
    async fn inspect(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let rows = match ictx
            .query_raw("select type, count(distinct git_hash) as c from information_schema.cluster_info group by type having c > 1;")
            .await
        {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("check version consistency failed: {err}"));
                Vec::new()
            }
        };

        const NAME: &str = "git_hash";
        let mut results = Vec::new();
        for row in rows {
            if filter.enable(NAME) {
                let tp = row.first().map(datum_as_string).unwrap_or_default();
                let count = row.get(1).map(datum_as_u64).unwrap_or(0);
                results.push(InspectionResult {
                    tp: tp.clone(),
                    instance: String::new(),
                    status_address: String::new(),
                    item: NAME.to_owned(),
                    actual: "inconsistent".to_owned(),
                    expected: "consistent".to_owned(),
                    severity: "critical".to_owned(),
                    detail: format!(
                        "the cluster has {count} different {tp} versions, execute the sql to see more detail: select * from information_schema.cluster_info where type='{tp}'"
                    ),
                    degree: 0.0,
                });
            }
        }
        results
    }
}

/// `ruleChecker` (`pkg/executor/inspection_result.go:1042-1046`).
trait RuleChecker {
    // glue: Go ruleChecker.genSQL interface method
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String;
    // glue: Go ruleChecker.genResult interface method
    fn gen_result(&self, sql: &str, row: &[Datum]) -> InspectionResult;
    // glue: Go ruleChecker.getItem interface method
    fn get_item(&self) -> String;
}

/// `nodeLoadInspection` (`pkg/executor/inspection_result.go:90, 480-490`).
struct NodeLoadInspection(InspectionName);

impl NodeLoadInspection {
    // go: nodeLoadInspection.inspect L1
    async fn inspect(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let rules: Vec<Box<dyn RuleChecker + Send + Sync>> = vec![
            Box::new(InspectCPULoad {
                item: "load1",
                tbl: "node_load1",
            }),
            Box::new(InspectCPULoad {
                item: "load5",
                tbl: "node_load5",
            }),
            Box::new(InspectCPULoad {
                item: "load15",
                tbl: "node_load15",
            }),
            Box::new(InspectVirtualMemUsage),
            Box::new(InspectSwapMemoryUsed),
            Box::new(InspectDiskUsage),
        ];
        check_rules(ictx, filter, &rules).await
    }
}

struct InspectVirtualMemUsage;

impl RuleChecker for InspectVirtualMemUsage {
    // go: inspectVirtualMemUsage.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        format!(
            "select instance, max(value) as max_usage from metrics_schema.node_memory_usage {} group by instance having max_usage >= 70",
            time_range.condition()
        )
    }

    // go: inspectVirtualMemUsage.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        InspectionResult {
            tp: "node".to_owned(),
            instance: row.first().map(datum_as_string).unwrap_or_default(),
            status_address: String::new(),
            item: self.get_item(),
            actual: format!(
                "{}%",
                fmt_go_fixed(row.get(1).map(datum_as_float64).unwrap_or(0.0), 1)
            ),
            expected: "< 70%".to_owned(),
            severity: "warning".to_owned(),
            detail: "the memory-usage is too high".to_owned(),
            degree: 0.0,
        }
    }

    // go: inspectVirtualMemUsage.getItem L1
    fn get_item(&self) -> String {
        "virtual-memory-usage".to_owned()
    }
}

struct InspectSwapMemoryUsed;

impl RuleChecker for InspectSwapMemoryUsed {
    // go: inspectSwapMemoryUsed.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        format!(
            "select instance, max(value) as max_used from metrics_schema.node_memory_swap_used {} group by instance having max_used > 0",
            time_range.condition()
        )
    }

    // go: inspectSwapMemoryUsed.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        InspectionResult {
            tp: "node".to_owned(),
            instance: row.first().map(datum_as_string).unwrap_or_default(),
            status_address: String::new(),
            item: self.get_item(),
            actual: fmt_go_fixed(row.get(1).map(datum_as_float64).unwrap_or(0.0), 1),
            expected: "0".to_owned(),
            severity: "warning".to_owned(),
            detail: String::new(),
            degree: 0.0,
        }
    }

    // go: inspectSwapMemoryUsed.getItem L1
    fn get_item(&self) -> String {
        "swap-memory-used".to_owned()
    }
}

struct InspectDiskUsage;

impl RuleChecker for InspectDiskUsage {
    // go: inspectDiskUsage.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        format!(
            "select instance, device, max(value) as max_usage from metrics_schema.node_disk_usage {} and device like '/%' group by instance, device having max_usage >= 70",
            time_range.condition()
        )
    }

    // go: inspectDiskUsage.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        let device = row.get(1).map(datum_as_string).unwrap_or_default();
        InspectionResult {
            tp: "node".to_owned(),
            instance: row.first().map(datum_as_string).unwrap_or_default(),
            status_address: String::new(),
            item: self.get_item(),
            actual: format!(
                "{}%",
                fmt_go_fixed(row.get(2).map(datum_as_float64).unwrap_or(0.0), 1)
            ),
            expected: "< 70%".to_owned(),
            severity: "warning".to_owned(),
            detail: format!("the disk-usage of {device} is too high"),
            degree: 0.0,
        }
    }

    // go: inspectDiskUsage.getItem L1
    fn get_item(&self) -> String {
        "disk-usage".to_owned()
    }
}

struct InspectCPULoad {
    item: &'static str,
    tbl: &'static str,
}

impl RuleChecker for InspectCPULoad {
    // go: inspectCPULoad.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        let cond = time_range.condition();
        format!(
            "select t1.instance, t1.max_load , 0.7*t2.cpu_count from\n\t\t\t(select instance,max(value) as max_load  from metrics_schema.{} {} group by instance) as t1 join\n\t\t\t(select instance,max(value) as cpu_count from metrics_schema.node_virtual_cpus {} group by instance) as t2\n\t\t\ton t1.instance=t2.instance where t1.max_load>(0.7*t2.cpu_count);",
            self.tbl, cond, cond
        )
    }

    // go: inspectCPULoad.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        let item = self.get_item();
        InspectionResult {
            tp: "node".to_owned(),
            instance: row.first().map(datum_as_string).unwrap_or_default(),
            status_address: String::new(),
            item: item.clone(),
            actual: fmt_go_fixed(row.get(1).map(datum_as_float64).unwrap_or(0.0), 1),
            expected: format!(
                "< {}",
                fmt_go_fixed(row.get(2).map(datum_as_float64).unwrap_or(0.0), 1)
            ),
            severity: "warning".to_owned(),
            detail: format!("{item} should less than (cpu_logical_cores * 0.7)"),
            degree: 0.0,
        }
    }

    // go: inspectCPULoad.getItem L1
    fn get_item(&self) -> String {
        format!("cpu-{}", self.item)
    }
}

/// `criticalErrorInspection` (`pkg/executor/inspection_result.go:94, 589-721`).
struct CriticalErrorInspection(InspectionName);

impl CriticalErrorInspection {
    // go: criticalErrorInspection.inspect L1
    async fn inspect(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let mut results = self.inspect_error(ictx, filter).await;
        results.extend(self.inspect_for_server_down(ictx, filter).await);
        results
    }

    // go: criticalErrorInspection.inspectError L1
    async fn inspect_error(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let rules = [
            ("tikv", "critical-error", "tikv_critical_error_total_count"),
            ("tidb", "panic-count", "tidb_panic_count_total_count"),
            ("tidb", "binlog-error", "tidb_binlog_error_total_count"),
            (
                "tikv",
                "scheduler-is-busy",
                "tikv_scheduler_is_busy_total_count",
            ),
            (
                "tikv",
                "coprocessor-is-busy",
                "tikv_coprocessor_is_busy_total_count",
            ),
            ("tikv", "channel-is-full", "tikv_channel_full_total_count"),
            ("tikv", "tikv_engine_write_stall", "tikv_engine_write_stall"),
        ];

        let condition = filter.time_range.condition();
        let mut results = Vec::new();
        for (tp, item, tbl) in rules {
            if !filter.enable(item) {
                continue;
            }
            let Ok(def) = get_metric_table_def(tbl) else {
                ictx.append_warning(format!("metrics table: {tbl} not found"));
                continue;
            };
            let joined = def.labels.join("`,`");
            let sql = format!(
                "select `{joined}`,sum(value) as total from `{}`.`{tbl}` {condition} group by `{joined}` having total>=1.0",
                MetricSchemaName.l
            );
            let rows = match ictx.query_raw(&sql).await {
                Ok(rows) => rows,
                Err(err) => {
                    ictx.append_warning(format!("execute '{sql}' failed: {err}"));
                    continue;
                }
            };
            for row in rows {
                let rest = if def.labels.len() > 1 {
                    &def.labels[1..]
                } else {
                    &[]
                };
                let (actual, degree) = if !rest.is_empty() {
                    let mut values = Vec::with_capacity(rest.len());
                    for i in 0..rest.len() {
                        values.push(row.get(i + 1).map(datum_as_string).unwrap_or_default());
                    }
                    let total = row.get(1 + rest.len()).map(datum_as_float64).unwrap_or(0.0);
                    (
                        format!("{}({})", fmt_go_fixed(total, 2), values.join(", ")),
                        total,
                    )
                } else {
                    let total = row.get(1).map(datum_as_float64).unwrap_or(0.0);
                    (fmt_go_fixed(total, 2), total)
                };
                let detail = format!("the total number of errors about '{item}' is too many");
                results.push(InspectionResult {
                    tp: tp.to_owned(),
                    instance: String::new(),
                    status_address: row.first().map(datum_as_string).unwrap_or_default(),
                    item: item.to_owned(),
                    actual,
                    expected: "0".to_owned(),
                    severity: "critical".to_owned(),
                    detail,
                    degree,
                });
            }
        }
        results
    }

    // go: criticalErrorInspection.inspectForServerDown L1
    async fn inspect_for_server_down(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let item = "server-down";
        if !filter.enable(item) {
            return Vec::new();
        }
        let condition = filter.time_range.condition();
        let up_sql = format!(
            "select t1.job,t1.instance, t2.min_time from\n\t\t(select instance,job from metrics_schema.up {condition} group by instance,job having max(value)-min(value)>0) as t1 join\n\t\t(select instance,min(time) as min_time from metrics_schema.up {condition} and value=0 group by instance,job) as t2 on t1.instance=t2.instance order by job"
        );
        let rows = match ictx.query_raw(&up_sql).await {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("execute '{up_sql}' failed: {err}"));
                Vec::new()
            }
        };
        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            if row.len() < 3 {
                continue;
            }
            let job = datum_as_string(&row[0]);
            let inst = datum_as_string(&row[1]);
            let min_time = datum_as_time_string(&row[2]);
            let detail =
                format!("{job} {inst} disconnect with prometheus around time '{min_time}'");
            let degree = 10000.0 + results.len() as f64;
            results.push(InspectionResult {
                tp: job,
                instance: String::new(),
                status_address: inst,
                item: item.to_owned(),
                actual: String::new(),
                expected: String::new(),
                severity: "critical".to_owned(),
                detail,
                degree,
            });
        }

        // Check from log.
        let log_sql = format!(
            "select type,instance,time from information_schema.cluster_log {condition} and level = 'info' and message like '%Welcome to'"
        );
        let log_rows = match ictx.query_raw(&log_sql).await {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("execute '{log_sql}' failed: {err}"));
                Vec::new()
            }
        };
        for row in log_rows {
            if row.len() < 3 {
                continue;
            }
            let tp = datum_as_string(&row[0]);
            let inst = datum_as_string(&row[1]);
            let tm = datum_as_string(&row[2]);
            let detail = format!("{tp} {inst} restarted at time '{tm}'");
            let degree = 10000.0 + results.len() as f64;
            results.push(InspectionResult {
                tp,
                instance: inst,
                status_address: String::new(),
                item: item.to_owned(),
                actual: String::new(),
                expected: String::new(),
                severity: "critical".to_owned(),
                detail,
                degree,
            });
        }
        results
    }
}

/// `thresholdCheckInspection` (`pkg/executor/inspection_result.go:97, 723-1248`).
struct ThresholdCheckInspection(InspectionName);

impl ThresholdCheckInspection {
    // go: thresholdCheckInspection.inspect L1
    async fn inspect(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let mut results = Vec::new();
        results.extend(self.inspect_threshold1(ictx, filter).await);
        results.extend(self.inspect_threshold2(ictx, filter).await);
        results.extend(self.inspect_threshold3(ictx, filter).await);
        results.extend(self.inspect_for_leader_drop(ictx, filter).await);
        results
    }

    // go: thresholdCheckInspection.inspectThreshold1 L1
    async fn inspect_threshold1(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        struct CpuRule {
            item: &'static str,
            component: &'static str,
            config_key: &'static str,
            threshold: f64,
        }
        let rules = [
            CpuRule {
                item: "coprocessor-normal-cpu",
                component: "cop_normal%",
                config_key: "readpool.coprocessor.normal-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "coprocessor-high-cpu",
                component: "cop_high%",
                config_key: "readpool.coprocessor.high-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "coprocessor-low-cpu",
                component: "cop_low%",
                config_key: "readpool.coprocessor.low-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "grpc-cpu",
                component: "grpc%",
                config_key: "server.grpc-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "raftstore-cpu",
                component: "raftstore_%",
                config_key: "raftstore.store-pool-size",
                threshold: 0.8,
            },
            CpuRule {
                item: "apply-cpu",
                component: "apply_%",
                config_key: "raftstore.apply-pool-size",
                threshold: 0.8,
            },
            CpuRule {
                item: "storage-readpool-normal-cpu",
                component: "store_read_norm%",
                config_key: "readpool.storage.normal-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "storage-readpool-high-cpu",
                component: "store_read_high%",
                config_key: "readpool.storage.high-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "storage-readpool-low-cpu",
                component: "store_read_low%",
                config_key: "readpool.storage.low-concurrency",
                threshold: 0.9,
            },
            CpuRule {
                item: "scheduler-worker-cpu",
                component: "sched_%",
                config_key: "storage.scheduler-worker-pool-size",
                threshold: 0.85,
            },
            CpuRule {
                item: "split-check-cpu",
                component: "split_check",
                config_key: "",
                threshold: 0.9,
            },
        ];

        let condition = filter.time_range.condition();
        let mut results = Vec::new();
        for rule in rules {
            if !filter.enable(rule.item) {
                continue;
            }
            let thr_sql = fmt_go_fixed(rule.threshold, 6);
            let sql = if !rule.config_key.is_empty() {
                format!(
                    "select t1.status_address, t1.cpu, (t2.value * {thr_sql}) as threshold, t2.value from\n\t\t\t\t(select status_address, max(sum_value) as cpu from (select instance as status_address, sum(value) as sum_value from metrics_schema.tikv_thread_cpu {condition} and name like '{comp}' group by instance, time) as tmp group by tmp.status_address) as t1 join\n\t\t\t\t(select instance, value from information_schema.cluster_config where type='tikv' and `key` = '{key}') as t2 join\n\t\t\t\t(select instance,status_address from information_schema.cluster_info where type='tikv') as t3\n\t\t\t\ton t1.status_address=t3.status_address and t2.instance=t3.instance where t1.cpu > (t2.value * {thr_sql})",
                    comp = rule.component,
                    key = rule.config_key,
                )
            } else {
                format!(
                    "select t1.instance, t1.cpu, {thr_sql} from\n\t\t\t\t(select instance, max(value) as cpu from metrics_schema.tikv_thread_cpu {condition} and name like '{comp}' group by instance) as t1\n\t\t\t\twhere t1.cpu > {thr_sql};",
                    comp = rule.component,
                )
            };
            let rows = match ictx.query_raw(&sql).await {
                Ok(rows) => rows,
                Err(err) => {
                    ictx.append_warning(format!("execute '{sql}' failed: {err}"));
                    continue;
                }
            };
            for row in rows {
                let status_addr = row.first().map(datum_as_string).unwrap_or_default();
                let cpu = row.get(1).map(datum_as_float64).unwrap_or(0.0);
                // Note: for config-less rules such as `split-check-cpu`, column 2 is a DECIMAL
                // literal (`0.800000`). Go's `row.GetFloat64(2)` (`inspection_result.go:829-845`)
                // reinterprets raw DECIMAL column bytes as float64 (`0.00`), which `datum_as_float64`
                // intentionally mirrors (returning `0.0` -> `"< 0.00"`).
                let thr = row.get(2).map(datum_as_float64).unwrap_or(0.0);
                let actual = fmt_go_fixed(cpu, 2);
                let degree = (cpu - thr).abs() / cpu.max(thr);
                let expected = if !rule.config_key.is_empty() {
                    let cfg_val = row.get(3).map(datum_as_string).unwrap_or_default();
                    format!(
                        "< {}, config: {}={cfg_val}",
                        fmt_go_fixed(thr, 2),
                        rule.config_key
                    )
                } else {
                    format!("< {}", fmt_go_fixed(thr, 2))
                };
                let detail = format!(
                    "the '{}' max cpu-usage of {status_addr} tikv is too high",
                    rule.item
                );
                results.push(InspectionResult {
                    tp: "tikv".to_owned(),
                    instance: String::new(),
                    status_address: status_addr,
                    item: rule.item.to_owned(),
                    actual,
                    expected,
                    severity: "warning".to_owned(),
                    detail,
                    degree,
                });
            }
        }
        results
    }

    // go: thresholdCheckInspection.inspectThreshold2 L1
    async fn inspect_threshold2(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        struct MetricThresholdRule {
            tp: &'static str,
            item: &'static str,
            tbl: &'static str,
            condition: &'static str,
            threshold: f64,
            factor: f64,
            is_min: bool,
            detail: &'static str,
        }
        let rules = [
            MetricThresholdRule {
                tp: "tidb",
                item: "tso-duration",
                tbl: "pd_tso_wait_duration",
                condition: "quantile=0.999",
                threshold: 0.05,
                factor: 0.0,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tidb",
                item: "get-token-duration",
                tbl: "tidb_get_token_duration",
                condition: "quantile=0.999",
                threshold: 0.001,
                factor: 10e5, // microsecond
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tidb",
                item: "load-schema-duration",
                tbl: "tidb_load_schema_duration",
                condition: "quantile=0.99",
                threshold: 1.0,
                factor: 0.0,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "scheduler-cmd-duration",
                tbl: "tikv_scheduler_command_duration",
                condition: "quantile=0.99",
                threshold: 0.1,
                factor: 0.0,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "handle-snapshot-duration",
                tbl: "tikv_handle_snapshot_duration",
                condition: "",
                threshold: 30.0,
                factor: 0.0,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "storage-write-duration",
                tbl: "tikv_storage_async_request_duration",
                condition: "type='write'",
                threshold: 0.1,
                factor: 0.0,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "storage-snapshot-duration",
                tbl: "tikv_storage_async_request_duration",
                condition: "type='snapshot'",
                threshold: 0.05,
                factor: 0.0,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "rocksdb-write-duration",
                tbl: "tikv_engine_write_duration",
                condition: "type='write_max'",
                threshold: 0.1,
                factor: 10e5,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "rocksdb-get-duration",
                tbl: "tikv_engine_max_get_duration",
                condition: "type='get_max'",
                threshold: 0.05,
                factor: 10e5,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "rocksdb-seek-duration",
                tbl: "tikv_engine_max_seek_duration",
                condition: "type='seek_max'",
                threshold: 0.05,
                factor: 10e5,
                is_min: false,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "scheduler-pending-cmd-count",
                tbl: "tikv_scheduler_pending_commands",
                condition: "",
                threshold: 1000.0,
                factor: 0.0,
                is_min: false,
                detail: " %s tikv scheduler has too many pending commands",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "index-block-cache-hit",
                tbl: "tikv_block_index_cache_hit",
                condition: "value > 0",
                threshold: 0.95,
                factor: 0.0,
                is_min: true,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "filter-block-cache-hit",
                tbl: "tikv_block_filter_cache_hit",
                condition: "value > 0",
                threshold: 0.95,
                factor: 0.0,
                is_min: true,
                detail: "",
            },
            MetricThresholdRule {
                tp: "tikv",
                item: "data-block-cache-hit",
                tbl: "tikv_block_data_cache_hit",
                condition: "value > 0",
                threshold: 0.80,
                factor: 0.0,
                is_min: true,
                detail: "",
            },
        ];

        let condition = filter.time_range.condition();
        let mut results = Vec::new();
        for rule in rules {
            if !filter.enable(rule.item) {
                continue;
            }
            let cond = if !rule.condition.is_empty() {
                format!("{condition} and {}", rule.condition)
            } else {
                condition.clone()
            };
            let factor = if rule.factor == 0.0 { 1.0 } else { rule.factor };
            let factor_s = fmt_go_fixed(factor, 0);
            let thr_sql = fmt_go_fixed(rule.threshold, 6);
            let sql = if rule.is_min {
                format!(
                    "select instance, min(value)/{factor_s} as min_value from metrics_schema.{} {cond} group by instance having min_value < {thr_sql};",
                    rule.tbl
                )
            } else {
                format!(
                    "select instance, max(value)/{factor_s} as max_value from metrics_schema.{} {cond} group by instance having max_value > {thr_sql};",
                    rule.tbl
                )
            };
            let rows = match ictx.query_raw(&sql).await {
                Ok(rows) => rows,
                Err(err) => {
                    ictx.append_warning(format!("execute '{sql}' failed: {err}"));
                    continue;
                }
            };
            for row in rows {
                let status_addr = row.first().map(datum_as_string).unwrap_or_default();
                let val = row.get(1).map(datum_as_float64).unwrap_or(0.0);
                let actual = fmt_go_fixed(val, 3);
                let degree = (val - rule.threshold).abs() / val.max(rule.threshold);
                let expected = if rule.is_min {
                    format!("> {}", fmt_go_fixed(rule.threshold, 3))
                } else {
                    format!("< {}", fmt_go_fixed(rule.threshold, 3))
                };
                let detail = if rule.detail.is_empty() {
                    if rule.item.ends_with("duration") {
                        format!(
                            "max duration of {status_addr} {} {} is too slow",
                            rule.tp, rule.item
                        )
                    } else if rule.item.ends_with("hit") {
                        format!(
                            "min {} rate of {status_addr} {} is too low",
                            rule.item, rule.tp
                        )
                    } else {
                        String::new()
                    }
                } else {
                    rule.detail.replacen("%s", &status_addr, 1)
                };
                results.push(InspectionResult {
                    tp: rule.tp.to_owned(),
                    instance: String::new(),
                    status_address: status_addr,
                    item: rule.item.to_owned(),
                    actual,
                    expected,
                    severity: "warning".to_owned(),
                    detail,
                    degree,
                });
            }
        }
        results
    }

    // go: thresholdCheckInspection.inspectThreshold3 L1
    async fn inspect_threshold3(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let rules: Vec<Box<dyn RuleChecker + Send + Sync>> = vec![
            Box::new(CompareStoreStatus {
                item: "leader-score-balance",
                tp: "leader_score",
                threshold: 0.05,
            }),
            Box::new(CompareStoreStatus {
                item: "region-score-balance",
                tp: "region_score",
                threshold: 0.05,
            }),
            Box::new(CompareStoreStatus {
                item: "store-available-balance",
                tp: "store_available",
                threshold: 0.2,
            }),
            Box::new(CheckRegionHealth),
            Box::new(CheckStoreRegionTooMuch),
        ];
        check_rules(ictx, filter, &rules).await
    }

    // go: thresholdCheckInspection.inspectForLeaderDrop L2 (uses %? parameterized SQL for address instead of raw %s interpolation)
    async fn inspect_for_leader_drop(
        &self,
        ictx: &InspectExecCtx<'_>,
        filter: &InspectionFilter,
    ) -> Vec<InspectionResult> {
        let condition = filter.time_range.condition();
        let threshold = 50.0_f64;
        let thr_s = format_float(threshold, b'g', -1, 64);
        let sql = format!(
            "select address,min(value) as mi,max(value) as mx from metrics_schema.pd_scheduler_store_status {condition} and type='leader_count' group by address having mx-mi>{thr_s}"
        );
        let rows = match ictx.query_raw(&sql).await {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("execute '{sql}' failed: {err}"));
                return Vec::new();
            }
        };
        let mut results = Vec::new();
        for row in rows {
            let address = row.first().map(datum_as_string).unwrap_or_default();
            let sub_template = format!(
                "select time, value from metrics_schema.pd_scheduler_store_status {condition} and type='leader_count' and address = %? order by time"
            );
            let sub_args = [RestrictedSqlArg::Str(&address)];
            let sub_rows = match ictx.query_args(&sub_template, &sub_args).await {
                Ok(rows) => rows,
                Err(err) => {
                    let rendered =
                        format_restricted_sql(&sub_template, &sub_args).unwrap_or(sub_template);
                    ictx.append_warning(format!("execute '{rendered}' failed: {err}"));
                    continue;
                }
            };
            let mut last_value = 0.0_f64;
            for (i, sub_row) in sub_rows.iter().enumerate() {
                let v = sub_row.get(1).map(datum_as_float64).unwrap_or(0.0);
                if i == 0 {
                    last_value = v;
                    continue;
                }
                if last_value - v > threshold {
                    let level = if v == 0.0 { "critical" } else { "warning" };
                    let tm = sub_row
                        .first()
                        .map(datum_as_time_string)
                        .unwrap_or_default();
                    results.push(InspectionResult {
                        tp: "tikv".to_owned(),
                        instance: address.clone(),
                        status_address: String::new(),
                        item: "leader-drop".to_owned(),
                        actual: fmt_go_fixed(last_value - v, 0),
                        expected: format!("<= {}", fmt_go_fixed(threshold, 0)),
                        severity: level.to_owned(),
                        detail: format!(
                            "{address} tikv has too many leader-drop around time {tm}, leader count from {} drop to {}",
                            fmt_go_fixed(last_value, 0),
                            fmt_go_fixed(v, 0)
                        ),
                        degree: last_value - v,
                    });
                    break;
                }
                last_value = v;
            }
        }
        results
    }
}

struct CompareStoreStatus {
    item: &'static str,
    tp: &'static str,
    threshold: f64,
}

impl RuleChecker for CompareStoreStatus {
    // go: compareStoreStatus.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        let from_s = format_metric_time(&time_range.from);
        let to_s = format_metric_time(&time_range.to);
        let condition = format!(
            "where t1.time>='{from_s}' and t1.time<='{to_s}' and\n\t\t t2.time>='{from_s}' and t2.time<='{to_s}'"
        );
        let thr_s = format_float(self.threshold, b'g', -1, 64);
        format!(
            "\n\t\tSELECT t1.address,\n        \tmax(t1.value),\n        \tt2.address,\n        \tmin(t2.value),\n         \tmax((t1.value-t2.value)/t1.value) AS ratio\n\t\tFROM metrics_schema.pd_scheduler_store_status t1\n\t\tJOIN metrics_schema.pd_scheduler_store_status t2 {condition}\n        \tAND t1.type='{}'\n        \tAND t1.time = t2.time\n        \tAND t1.type=t2.type\n        \tAND t1.address != t2.address\n        \tAND (t1.value-t2.value)/t1.value>{thr_s}\n        \tAND t1.value > 0\n\t\tGROUP BY  t1.address,t2.address\n\t\tORDER BY  ratio desc",
            self.tp
        )
    }

    // go: compareStoreStatus.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        let addr1 = row.first().map(datum_as_string).unwrap_or_default();
        let value1 = row.get(1).map(datum_as_float64).unwrap_or(0.0);
        let addr2 = row.get(2).map(datum_as_string).unwrap_or_default();
        let value2 = row.get(3).map(datum_as_float64).unwrap_or(0.0);
        let ratio = row.get(4).map(datum_as_float64).unwrap_or(0.0);
        let detail = format!(
            "{addr1} max {} is {}, much more than {addr2} min {} {}",
            self.tp,
            fmt_go_fixed(value1, 2),
            self.tp,
            fmt_go_fixed(value2, 2)
        );
        InspectionResult {
            tp: "tikv".to_owned(),
            instance: addr2,
            status_address: String::new(),
            item: self.item.to_owned(),
            actual: format!("{}%", fmt_go_fixed(ratio * 100.0, 2)),
            expected: format!("< {}%", fmt_go_fixed(self.threshold * 100.0, 2)),
            severity: "warning".to_owned(),
            detail,
            degree: ratio,
        }
    }

    // go: compareStoreStatus.getItem L1
    fn get_item(&self) -> String {
        self.item.to_owned()
    }
}

struct CheckRegionHealth;

impl RuleChecker for CheckRegionHealth {
    // go: checkRegionHealth.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        let condition = time_range.condition();
        format!(
            "select instance, sum(value) as sum_value from metrics_schema.pd_region_health {condition} and\n\t\ttype in ('extra-peer-region-count','learner-peer-region-count','pending-peer-region-count') having sum_value>100"
        )
    }

    // go: checkRegionHealth.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        let val = row.get(1).map(datum_as_float64).unwrap_or(0.0);
        let val_v = format_float(val, b'g', -1, 64);
        // Preserve Go's exact wording (including "extra-perr" typo in inspection_result.go:1108).
        let detail = format!(
            "the count of extra-perr and learner-peer and pending-peer are {val_v}, it means the scheduling is too frequent or too slow"
        );
        let actual = fmt_go_fixed(val, 2);
        let degree = (val - 100.0).abs() / val.max(100.0);
        InspectionResult {
            tp: "pd".to_owned(),
            instance: row.first().map(datum_as_string).unwrap_or_default(),
            status_address: String::new(),
            item: self.get_item(),
            actual,
            expected: "< 100".to_owned(),
            severity: "warning".to_owned(),
            detail,
            degree,
        }
    }

    // go: checkRegionHealth.getItem L1
    fn get_item(&self) -> String {
        "region-health".to_owned()
    }
}

struct CheckStoreRegionTooMuch;

impl RuleChecker for CheckStoreRegionTooMuch {
    // go: checkStoreRegionTooMuch.genSQL L1
    fn gen_sql(&self, time_range: &QueryTimeRange) -> String {
        let condition = time_range.condition();
        format!(
            "select address, max(value) from metrics_schema.pd_scheduler_store_status {condition} and type='region_count' and value > 20000 group by address"
        )
    }

    // go: checkStoreRegionTooMuch.genResult L1
    fn gen_result(&self, _sql: &str, row: &[Datum]) -> InspectionResult {
        let addr = row.first().map(datum_as_string).unwrap_or_default();
        let val = row.get(1).map(datum_as_float64).unwrap_or(0.0);
        let actual = fmt_go_fixed(val, 2);
        let degree = (val - 20000.0).abs() / val.max(20000.0);
        InspectionResult {
            tp: "tikv".to_owned(),
            instance: addr.clone(),
            status_address: String::new(),
            item: self.get_item(),
            actual,
            expected: "<= 20000".to_owned(),
            severity: "warning".to_owned(),
            detail: format!("{addr} tikv has too many regions"),
            degree,
        }
    }

    // go: checkStoreRegionTooMuch.getItem L1
    fn get_item(&self) -> String {
        "region-count".to_owned()
    }
}

/// Runs a slice of [`RuleChecker`]s matching `filter`, appending SQL errors as warnings
/// (`pkg/executor/inspection_result.go:1176-1194`).
// go: checkRules L1
async fn check_rules(
    ictx: &InspectExecCtx<'_>,
    filter: &InspectionFilter,
    rules: &[Box<dyn RuleChecker + Send + Sync>],
) -> Vec<InspectionResult> {
    let mut results = Vec::new();
    for rule in rules {
        if !filter.enable(&rule.get_item()) {
            continue;
        }
        let sql = rule.gen_sql(&filter.time_range);
        let rows = match ictx.query_raw(&sql).await {
            Ok(rows) => rows,
            Err(err) => {
                ictx.append_warning(format!("execute '{sql}' failed: {err}"));
                continue;
            }
        };
        for row in rows {
            results.push(rule.gen_result(&sql, &row));
        }
    }
    results
}

// glue: Go fmt.Sprintf("%.<prec>f", v) parity (formats infinities as "+Inf" / "-Inf", not "inf")
fn fmt_go_fixed(v: f64, prec: isize) -> String {
    format_float(v, b'f', prec, 64)
}

// glue: Go chunk.Row.GetUint64 helper on RestrictedSqlResult Datum
fn datum_as_u64(d: &Datum) -> u64 {
    match d.kind() {
        KindUint64 => d.get_uint64(),
        KindInt64 => d.get_int64() as u64,
        KindFloat64 | KindFloat32 => d.get_float64() as u64,
        _ => 0,
    }
}

// glue: Go chunk.Row.GetTime().String() helper on RestrictedSqlResult Datum
fn datum_as_time_string(d: &Datum) -> String {
    match d.kind() {
        KindMysqlTime => String::from_utf8_lossy(&d.get_mysql_time().string()).into_owned(),
        KindNull => String::new(),
        _ => datum_as_string(d),
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use tidb_base::gostd::time as gotime;
    use tidb_base::mysql;
    use tidb_sessionctx::expropt::{RestrictedSqlResult, SQLExecutor};
    use tidb_types::datum::{new_float64_datum, new_int_datum, new_time_datum};
    use tidb_types::time::{from_go_time, new_time};

    use super::*;

    type MockFn =
        Box<dyn Fn(&str, &RestrictedSqlOptions) -> Result<Vec<Vec<Datum>>, Error> + Send + Sync>;

    struct MockExec {
        sqls: Mutex<Vec<String>>,
        caches_seen: Mutex<Vec<Option<InspectionTableCache>>>,
        reply: MockFn,
    }

    impl SQLExecutor for MockExec {
        fn exec_restricted_sql_async<'a>(
            &'a self,
            sql: &'a str,
            args: &'a [RestrictedSqlArg<'a>],
            opts: RestrictedSqlOptions,
        ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
            let rendered = format_restricted_sql(sql, args).unwrap();
            self.sqls.lock().unwrap().push(rendered.clone());
            self.caches_seen
                .lock()
                .unwrap()
                .push(opts.inspection_table_cache.as_ref().map(Arc::clone));
            let res = (self.reply)(&rendered, &opts).map(|rows| RestrictedSqlResult {
                columns: Vec::new(),
                rows,
                warnings: Vec::new(),
            });
            Box::pin(async move { res })
        }
    }

    fn fixed_range() -> QueryTimeRange {
        QueryTimeRange {
            from: gotime::date(2026, 12, 22, 10, 0, 0, 0, &gotime::utc()),
            to: gotime::date(2026, 12, 22, 10, 30, 0, 0, &gotime::utc()),
        }
    }

    fn row_strings(row: &[Datum]) -> Vec<String> {
        row.iter().map(datum_as_string).collect()
    }

    #[test]
    fn convert_readable_size_to_byte_size_matches_go() {
        let c = ConfigInspection(InspectionName("config"));
        assert_eq!(c.convert_readable_size_to_byte_size("1024").unwrap(), 1024);
        assert_eq!(c.convert_readable_size_to_byte_size("2KiB").unwrap(), 2048);
        assert_eq!(
            c.convert_readable_size_to_byte_size("3MiB").unwrap(),
            3 * SIZE_MB
        );
        assert_eq!(
            c.convert_readable_size_to_byte_size("4GiB").unwrap(),
            4 * SIZE_GB
        );
        assert_eq!(
            c.convert_readable_size_to_byte_size("1TiB").unwrap(),
            SIZE_TB
        );
        assert_eq!(
            c.convert_readable_size_to_byte_size("1PiB").unwrap(),
            SIZE_PB
        );
        assert_eq!(
            c.convert_readable_size_to_byte_size("9412824268B")
                .unwrap_err()
                .to_string(),
            r#"strconv.Atoi: parsing "9412824268B": invalid syntax"#
        );
        assert!(c.convert_readable_size_to_byte_size("badGiB").is_err());
    }

    #[tokio::test]
    async fn inspection_result_all_five_rules_sort_addr_fill_and_cache_cleanup() {
        let sample_t = new_time(
            from_go_time(&gotime::date(2026, 12, 22, 10, 15, 0, 0, &gotime::utc())),
            mysql::TypeDatetime,
            0,
        );
        let sample_t2 = new_time(
            from_go_time(&gotime::date(2026, 12, 22, 10, 20, 0, 0, &gotime::utc())),
            mysql::TypeDatetime,
            0,
        );
        let mock = Arc::new(MockExec {
            sqls: Mutex::new(Vec::new()),
            caches_seen: Mutex::new(Vec::new()),
            reply: Box::new(move |sql, opts| {
                assert_eq!(opts.internal_request_source, Some(InternalTxnMeta));
                // Insert a dummy entry into the shared InspectionTableCache to prove RAII cleanup.
                if let Some(cache) = opts.inspection_table_cache.as_ref() {
                    cache.lock().insert(
                        "cluster_info".to_owned(),
                        tidb_sessionctx::variable::session::InspectionTableSnapshot {
                            rows: Vec::new(),
                            err: None,
                        },
                    );
                }
                if sql.contains("from information_schema.cluster_info;") {
                    Ok(vec![
                        vec![
                            new_string_datum("10.0.0.1:4000"),
                            new_string_datum("10.0.0.1:10080"),
                        ],
                        vec![
                            new_string_datum("10.0.0.2:20160"),
                            new_string_datum("10.0.0.2:20180"),
                        ],
                    ])
                } else if sql.contains("count(distinct value) as c from information_schema.cluster_config") {
                    Ok(vec![vec![
                        new_string_datum("tidb"),
                        new_string_datum("max-index-length"),
                        new_int_datum(2),
                    ]])
                } else if sql.contains("select value, instance from information_schema.cluster_config where type='tidb' and `key`='max-index-length'") {
                    Ok(vec![
                        vec![new_string_datum("3072"), new_string_datum("10.0.0.1:4000")],
                        vec![new_string_datum("6144"), new_string_datum("10.0.0.2:4000")],
                    ])
                } else if sql.contains("log.slow-threshold") {
                    Ok(vec![vec![
                        new_string_datum("tidb"),
                        new_string_datum("10.0.0.1:4000"),
                        new_string_datum("0"),
                    ]])
                } else if sql.contains("storage.block-cache.capacity") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.2:20160"),
                        new_string_datum("5GiB"),
                    ]])
                } else if sql.contains("node_total_memory") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.2:9100"),
                        new_float64_datum((10 * SIZE_GB) as f64),
                    ]])
                } else if sql.contains("count(distinct git_hash)") {
                    Ok(vec![vec![new_string_datum("tidb"), new_int_datum(2)]])
                } else if sql.contains("node_memory_usage") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.1:9100"),
                        new_float64_datum(82.5),
                    ]])
                } else if sql.contains("tikv_critical_error_total_count") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.2:20180"),
                        new_string_datum("rocksdb"),
                        new_float64_datum(3.0),
                    ]])
                } else if sql.contains("metrics_schema.up") {
                    Ok(vec![vec![
                        new_string_datum("tidb"),
                        new_string_datum("10.0.0.1:10080"),
                        new_time_datum(sample_t),
                    ]])
                } else if sql.contains("cluster_log") {
                    Ok(vec![vec![
                        new_string_datum("tidb"),
                        new_string_datum("10.0.0.1:4000"),
                        new_string_datum("2026/12/22 10:16:00.000 +00:00"),
                    ]])
                } else if sql.contains("pd_tso_wait_duration") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.1:10080"),
                        new_float64_datum(0.25),
                    ]])
                } else if sql.contains("pd_region_health") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.3:2379"),
                        new_float64_datum(150.0),
                    ]])
                } else if sql.contains("having mx-mi>50") {
                    Ok(vec![vec![
                        new_string_datum("10.0.0.2:20160"),
                        new_float64_datum(0.0),
                        new_float64_datum(80.0),
                    ]])
                } else if sql.contains("address = '10.0.0.2:20160' order by time") {
                    Ok(vec![
                        vec![new_time_datum(sample_t), new_float64_datum(80.0)],
                        vec![new_time_datum(sample_t2), new_float64_datum(0.0)],
                    ])
                } else {
                    Ok(Vec::new())
                }
            }),
        });

        let stmt_ctx = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let mut r = InspectionResultRetriever::new(
            InspectionResultTableExtractor::default(),
            fixed_range(),
            Some(Arc::clone(&mock) as SQLExecutorRef),
        );
        let rows = r.retrieve(Some(&stmt_ctx)).await.unwrap();
        assert!(stmt_ctx.get_warnings().is_empty());

        // Verify RAII guard cleared the shared InspectionTableCache on exit.
        let caches = mock.caches_seen.lock().unwrap();
        assert!(!caches.is_empty());
        let first_cache = caches[0].as_ref().unwrap();
        assert!(
            caches
                .iter()
                .all(|c| Arc::ptr_eq(c.as_ref().unwrap(), first_cache)),
            "all sub-queries in one INSPECTION_RESULT must share one InspectionTableCache"
        );
        assert!(
            first_cache.lock().is_empty(),
            "InspectionCacheGuard must clear cached entries on exit"
        );
        drop(caches);

        let got: Vec<Vec<String>> = rows.iter().map(|row| row_strings(row)).collect();
        // Rule ordering must strictly follow config -> version -> node-load -> critical-error -> threshold-check.
        let rule_seq: Vec<&str> = got.iter().map(|r| r[0].as_str()).collect();
        assert_eq!(
            rule_seq,
            vec![
                "config",
                "config",
                "config",
                "version",
                "node-load",
                "critical-error",
                "critical-error",
                "critical-error",
                "threshold-check",
                "threshold-check",
                "threshold-check",
            ]
        );
        // Check bidirectional address fill:
        // - `log.slow-threshold` had instance `10.0.0.1:4000` -> filled status_address `10.0.0.1:10080`.
        let slow_row = got.iter().find(|r| r[1] == "log.slow-threshold").unwrap();
        assert_eq!(slow_row[3], "10.0.0.1:4000");
        assert_eq!(slow_row[4], "10.0.0.1:10080");
        // - `critical-error` had status_address `10.0.0.2:20180` -> filled instance `10.0.0.2:20160`.
        let ce_row = got.iter().find(|r| r[1] == "critical-error").unwrap();
        assert_eq!(ce_row[3], "10.0.0.2:20160");
        assert_eq!(ce_row[4], "10.0.0.2:20180");
        assert_eq!(ce_row[5], "3.00(rocksdb)");
        // - `threshold-check` sorted by degree DESC: `leader-drop` (80.0) > `tso-duration` (0.8) > `region-health` (0.333).
        let tc_items: Vec<&str> = got
            .iter()
            .filter(|r| r[0] == "threshold-check")
            .map(|r| r[1].as_str())
            .collect();
        assert_eq!(
            tc_items,
            vec!["leader-drop", "tso-duration", "region-health"]
        );
        // `leader-drop` to 0 has severity `critical`.
        let ld_row = got.iter().find(|r| r[1] == "leader-drop").unwrap();
        assert_eq!(ld_row[7], "critical");
        // `region-health` preserves Go's "extra-perr" wording.
        let rh_row = got.iter().find(|r| r[1] == "region-health").unwrap();
        assert!(rh_row[8].contains("extra-perr"));
    }

    #[tokio::test]
    async fn inspection_result_subquery_errors_append_warnings_and_respect_filters() {
        let mock = Arc::new(MockExec {
            sqls: Mutex::new(Vec::new()),
            caches_seen: Mutex::new(Vec::new()),
            reply: Box::new(|_, _| Err(errors::new("prometheus unavailable"))),
        });
        let stmt_ctx = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let mut ex = InspectionResultTableExtractor::default();
        ex.rules = BTreeSet::from(["version".to_owned()]);
        let mut r = InspectionResultRetriever::new(
            ex,
            fixed_range(),
            Some(Arc::clone(&mock) as SQLExecutorRef),
        );
        let rows = r.retrieve(Some(&stmt_ctx)).await.unwrap();
        assert!(rows.is_empty());
        // Two warnings: cluster_info + version check.
        assert_eq!(stmt_ctx.get_warnings().len(), 2);

        // `skip_inspection` runs zero SQL.
        let mock2 = Arc::new(MockExec {
            sqls: Mutex::new(Vec::new()),
            caches_seen: Mutex::new(Vec::new()),
            reply: Box::new(|_, _| panic!("must not run SQL")),
        });
        let mut ex_skip = InspectionResultTableExtractor::default();
        ex_skip.skip_inspection = true;
        let mut r2 = InspectionResultRetriever::new(
            ex_skip,
            fixed_range(),
            Some(Arc::clone(&mock2) as SQLExecutorRef),
        );
        assert!(r2.retrieve(None).await.unwrap().is_empty());
        assert!(mock2.sqls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn inspection_result_formats_infinities_like_go_and_preserves_sort_order() {
        assert_eq!(fmt_go_fixed(f64::INFINITY, 3), "+Inf");
        assert_eq!(fmt_go_fixed(f64::NEG_INFINITY, 2), "-Inf");
        assert_eq!(fmt_go_fixed(f64::NAN, 1), "NaN");

        let mock = Arc::new(MockExec {
            sqls: Mutex::new(Vec::new()),
            caches_seen: Mutex::new(Vec::new()),
            reply: Box::new(|sql, _| {
                if sql.starts_with(
                    "select type, instance, status_address from information_schema.cluster_info",
                ) {
                    return Ok(vec![vec![
                        new_string_datum("tikv".to_owned()),
                        new_string_datum("10.0.0.2:20160".to_owned()),
                        new_string_datum("10.0.0.2:20180".to_owned()),
                    ]]);
                }
                if sql.contains("metrics_schema.node_memory_usage") {
                    return Ok(vec![vec![
                        new_string_datum("10.0.0.2".to_owned()),
                        new_float64_datum(f64::INFINITY),
                    ]]);
                }
                if sql.contains("metrics_schema.node_memory_swap_used") {
                    return Ok(vec![
                        vec![
                            new_string_datum("10.0.0.2".to_owned()),
                            new_float64_datum(5.0),
                        ],
                        vec![
                            new_string_datum("10.0.0.1".to_owned()),
                            new_float64_datum(f64::INFINITY),
                        ],
                    ]);
                }
                if sql.contains("tikv_channel_full_total_count") {
                    return Ok(vec![vec![
                        new_string_datum("10.0.0.2:20180".to_owned()),
                        new_string_datum("test".to_owned()),
                        new_string_datum("t2".to_owned()),
                        new_float64_datum(f64::INFINITY),
                    ]]);
                }
                if sql.contains("metrics_schema.pd_tso_wait_duration") {
                    return Ok(vec![vec![
                        new_string_datum("10.0.0.2:20180".to_owned()),
                        new_float64_datum(f64::INFINITY),
                    ]]);
                }
                Ok(Vec::new())
            }),
        });

        let mut ex = InspectionResultTableExtractor::default();
        ex.rules = BTreeSet::from([
            "node-load".to_owned(),
            "critical-error".to_owned(),
            "threshold-check".to_owned(),
        ]);
        let mut r = InspectionResultRetriever::new(
            ex,
            fixed_range(),
            Some(Arc::clone(&mock) as SQLExecutorRef),
        );
        let rows = r.retrieve(None).await.unwrap();
        let got: Vec<Vec<String>> = rows
            .iter()
            .map(|r| r.iter().map(datum_as_string).collect())
            .collect();

        // `node-load`: `+Inf%` for virtual-memory-usage, and for swap-memory-used `+Inf` sorts
        // BEFORE `5.0` (ASCII '+' < '5', unlike Rust's `"inf"` > `"5.0"`).
        let nl_vmem = got
            .iter()
            .find(|r| r[0] == "node-load" && r[1] == "virtual-memory-usage")
            .unwrap();
        assert_eq!(nl_vmem[5], "+Inf%");

        let swap_actuals: Vec<&str> = got
            .iter()
            .filter(|r| r[0] == "node-load" && r[1] == "swap-memory-used")
            .map(|r| r[5].as_str())
            .collect();
        assert_eq!(swap_actuals, vec!["+Inf", "5.0"]);

        // `critical-error`: `+Inf(test, t2)`.
        let ce = got.iter().find(|r| r[0] == "critical-error").unwrap();
        assert_eq!(ce[5], "+Inf(test, t2)");

        // `threshold-check`: `+Inf`.
        let tc = got.iter().find(|r| r[0] == "threshold-check").unwrap();
        assert_eq!(tc[5], "+Inf");
    }
}
