//! go-file: pkg/infoschema/metrics_schema.go
//!
//! `METRICS_SCHEMA` virtual database registration and metric table definitions (block D06.6).

#![allow(non_upper_case_globals)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::{Error, errors, mysql};
use tidb_kv::key::Key;
use tidb_model::{AnyValue, DBInfo, TableInfo};
use tidb_parser::model::CIStr;

use crate::autoid::{Allocators, MetricSchemaDBID};
use crate::builder::Factory;
use crate::memtables::{build_table_meta, columnInfo, infoschemaTable};
use crate::metadef::MetricSchemaName;
use crate::metric_table_def::METRIC_TABLE_MAP;
use crate::table::{ColumnRef, TableRef, VirtualTable, column};

const promQLQuantileKey: &str = "$QUANTILE";
const promQLLabelConditionKey: &str = "$LABEL_CONDITIONS";
const promQRangeDurationKey: &str = "$RANGE_DURATION";

/// Go's package `init` of `metrics_schema.go`: initializes the `METRICS_SCHEMA` database and
/// registers its driver to `drivers`.
// go: pkg/infoschema/metrics_schema.go init L2 (run once on first use instead of at package load)
pub fn init() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let db_id = MetricSchemaDBID;
        let mut metric_tables: Vec<TableInfo> = Vec::with_capacity(METRIC_TABLE_MAP.len());
        for &(name, ref def) in METRIC_TABLE_MAP {
            let cols = def.gen_column_infos();
            let mut table_info = build_table_meta(name, &cols);
            table_info.comment = def.comment.to_owned();
            table_info.dbid = db_id;
            table_info.max_column_id = table_info.columns.as_ref().map_or(0, Vec::len) as i64;
            table_info.max_index_id = table_info.indices.as_ref().map_or(0, Vec::len) as i64;
            metric_tables.push(table_info);
        }

        // Assign table IDs sorted by lowercase table name for deterministic IDs across instances.
        metric_tables.sort_by(|a, b| a.name.l.cmp(&b.name.l));
        let mut table_id = db_id + 1;
        let metric_tables: Vec<Arc<TableInfo>> = metric_tables
            .into_iter()
            .map(|mut t| {
                t.id = table_id;
                table_id += 1;
                Arc::new(t)
            })
            .collect();

        let mut db_info = DBInfo {
            id: db_id,
            name: CIStr::new(&MetricSchemaName.o),
            charset: mysql::DefaultCharset.to_owned(),
            collate: mysql::DefaultCollationName.to_owned(),
            ..DBInfo::default()
        };
        db_info.deprecated.tables = Some(metric_tables);
        crate::builder::register_virtual_table(db_info, table_from_meta_for_metrics_table);
    });
}

/// MetricTableDef is the metric table define.
#[derive(Clone, Copy, Debug)]
pub struct MetricTableDef {
    pub prom_ql: &'static str,
    pub labels: &'static [&'static str],
    pub quantile: f64,
    pub comment: &'static str,
}

/// IsMetricTable checks whether `lower_table_name` is a metric table.
// go: IsMetricTable L1
pub fn is_metric_table(lower_table_name: &str) -> bool {
    METRIC_TABLE_MAP
        .binary_search_by_key(&lower_table_name, |&(name, _)| name)
        .is_ok()
}

/// GetMetricTableDef gets the metric table define.
// go: GetMetricTableDef L1
pub fn get_metric_table_def(lower_table_name: &str) -> Result<&'static MetricTableDef, Error> {
    match METRIC_TABLE_MAP.binary_search_by_key(&lower_table_name, |&(name, _)| name) {
        Ok(idx) => Ok(&METRIC_TABLE_MAP[idx].1),
        Err(_) => Err(errors::new(format!(
            "can not find metric table: {lower_table_name}"
        ))),
    }
}

// glue: Go strconv.FormatFloat(v, 'f', -1, 64)
fn format_float_gostyle(v: f64) -> String {
    format!("{v}")
}

impl MetricTableDef {
    // go: MetricTableDef.genColumnInfos L1
    pub(crate) fn gen_column_infos(&self) -> Vec<columnInfo> {
        use tidb_base::gostd::json::Value;
        let mut cols = vec![columnInfo {
            name: "time",
            tp: mysql::TypeDatetime,
            size: 19,
            deflt: AnyValue::Value(Value::String("CURRENT_TIMESTAMP".to_owned())),
            ..columnInfo::default()
        }];
        for &label in self.labels {
            cols.push(columnInfo {
                name: label,
                tp: mysql::TypeVarchar,
                size: 512,
                ..columnInfo::default()
            });
        }
        if self.quantile > 0.0 {
            let default_value = format_float_gostyle(self.quantile);
            cols.push(columnInfo {
                name: "quantile",
                tp: mysql::TypeDouble,
                size: 22,
                deflt: AnyValue::Value(Value::String(default_value)),
                ..columnInfo::default()
            });
        }
        cols.push(columnInfo {
            name: "value",
            tp: mysql::TypeDouble,
            size: 22,
            ..columnInfo::default()
        });
        cols
    }

    /// GenPromQL generates the PromQL query string.
    // go: MetricTableDef.GenPromQL L1
    pub fn gen_prom_ql(
        &self,
        metrics_schema_range_duration: i64,
        labels: &HashMap<String, HashSet<String>>,
        quantile: f64,
    ) -> String {
        self.prom_ql
            .replace(promQLQuantileKey, &format_float_gostyle(quantile))
            .replace(promQLLabelConditionKey, &self.gen_label_condition(labels))
            .replace(
                promQRangeDurationKey,
                &format!("{metrics_schema_range_duration}s"),
            )
    }

    // go: MetricTableDef.genLabelCondition L1
    fn gen_label_condition(&self, labels: &HashMap<String, HashSet<String>>) -> String {
        let mut buf = String::new();
        let mut index = 0usize;
        for &label in self.labels {
            let Some(values) = labels.get(label) else {
                continue;
            };
            if values.is_empty() {
                continue;
            }
            if index > 0 {
                buf.push(',');
            }
            if values.len() == 1 {
                buf.push_str(&format!(
                    "{label}=\"{}\"",
                    gen_label_condition_values(values)
                ));
            } else {
                buf.push_str(&format!(
                    "{label}=~\"{}\"",
                    gen_label_condition_values(values)
                ));
            }
            index += 1;
        }
        buf
    }
}

/// GenLabelConditionValues generates the sorted `|`-joined label condition values.
// go: GenLabelConditionValues L1
pub fn gen_label_condition_values(values: &HashSet<String>) -> String {
    let mut vs: Vec<&str> = values.iter().map(String::as_str).collect();
    vs.sort_unstable();
    vs.join("|")
}

// go: tableFromMetaForMetricsTable L1
pub(crate) fn table_from_meta_for_metrics_table(
    _allocs: Allocators,
    _factory: Option<&Factory>,
    meta: Arc<TableInfo>,
) -> Result<TableRef, Error> {
    let columns: Vec<ColumnRef> = meta
        .columns
        .iter()
        .flatten()
        .map(|col_info| Arc::new(column::to_column(Arc::clone(col_info))))
        .collect();
    let mem_size = crate::table::table_info_mem_size(&meta);
    Ok(Arc::new(infoschemaTable {
        meta,
        cols: columns,
        tp: VirtualTable,
        mem_size,
        no_key: Key::default(),
    }))
}
