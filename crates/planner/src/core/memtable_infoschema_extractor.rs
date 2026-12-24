//! go-file: pkg/planner/core/memtable_infoschema_extractor.go
//!
//! Synchronous planning-time predicate extractors for the 8 core `INFORMATION_SCHEMA` tables
//! (`D12.13`, `specs/D12.13-infoschema-reader/spec.md` §2.2 & §3.2).
//!
//! Execution-time schema/table enumeration (`ListSchemasAndTables` / `ListTables`) lives as
//! `async fn` in `crates/executor/src/infoschema_reader.rs` so `tidb-planner` stays 100%
//! synchronous with zero TiKV I/O.
//!
//! Pattern predicates (`LIKE`, `ILIKE`, `REGEXP`, `REGEXP_LIKE`) are compiled with
//! [`tidb_base::gostd::regexp::Regexp::compile`] (Go 1.25.12 `regexp` semantics: ASCII
//! `\w`/`\d`/`\s`/`\b` and Go RE2 syntax acceptance) rather than the Rust `regex` crate.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::any::Any;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::regexp::Regexp;
use tidb_expression::{ExprRef, Schema};
use tidb_model::{ColumnInfo, IndexInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_types::field_name::FieldName;

use crate::base::PhysicalPlan;
use crate::core::memtable_predicate_extractor::{ExtractHelper, MemTablePredicateExtractor};
use crate::core::util::{extract_string_from_string_set, extract_string_from_string_slice};
use crate::planctx::PlanCtx;

/// Column name constants used by `INFORMATION_SCHEMA` predicate extractors.
pub const TableSchema: &str = "table_schema";
pub const TableName: &str = "table_name";
pub const TidbTableID: &str = "tidb_table_id";
pub const PartitionName: &str = "partition_name";
pub const TidbPartitionID: &str = "tidb_partition_id";
pub const IndexName: &str = "index_name";
pub const SchemaName: &str = "schema_name";
pub const DBName: &str = "db_name";
pub const ConstraintSchema: &str = "constraint_schema";
pub const ConstraintName: &str = "constraint_name";
pub const TableID: &str = "table_id";
pub const SequenceSchema: &str = "sequence_schema";
pub const SequenceName: &str = "sequence_name";
pub const ColumnName: &str = "column_name";
pub const DDLStateName: &str = "state";

const PRIMARY_KEY_NAME: &str = "primary";

/// Go `patternMatchable` whitelist (`memtable_infoschema_extractor.go:77-86`).
/// Only these columns extract `LIKE` / `ILIKE` / `REGEXP` / `REGEXP_LIKE` patterns;
/// `partition_name`, `constraint_name`, `tidb_table_id`, `tidb_partition_id` are NOT matched.
// glue: Go map[string]struct{} patternMatchable lookup
fn is_pattern_matchable(col_name: &str) -> bool {
    matches!(
        col_name,
        TableSchema
            | TableName
            | IndexName
            | SchemaName
            | ConstraintSchema
            | SequenceSchema
            | SequenceName
            | ColumnName
    )
}

/// `extractableCols` records the column names used by tables in `information_schema`.
#[derive(Clone, Copy, Debug, Default)]
pub struct ExtractableCols {
    pub schema: &'static str,
    pub table: &'static str,
    pub table_id: &'static str,
    pub partition_id: &'static str,
    pub partition_name: &'static str,
    pub index_name: &'static str,
    pub column_name: &'static str,
    pub constr_name: &'static str,
    pub constr_schema: &'static str,
}

/// `InfoSchemaBaseExtractor` is used to extract `INFORMATION_SCHEMA` table predicates.
#[derive(Clone, Debug, Default)]
pub struct InfoSchemaBaseExtractor {
    pub helper: ExtractHelper,
    /// `SkipRequest` means the `WHERE` clause is always false; no data need be fetched.
    pub skip_request: bool,
    /// Extracted exact predicate values per column (lowercased), e.g.
    /// `{"schema_name": {"mysql", "information_schema"}}`.
    pub col_predicates: HashMap<String, BTreeSet<String>>,
    /// Compiled Go-compatible regular expressions per column (`(?i)<pattern>`).
    pub cols_regexp: HashMap<String, Vec<Regexp>>,
    /// Original patterns (before `compile_like2_regexp`) used for `EXPLAIN` only.
    pub like_patterns: HashMap<String, Vec<String>>,
    /// Columns extracted by this table extractor, in Go's exact extraction order.
    pub col_names: Vec<&'static str>,
    /// Semantic column roles for schema/table/ID/object lookup.
    pub extractable_columns: ExtractableCols,
}

impl InfoSchemaBaseExtractor {
    /// Returns `&self` (mirrors Go `GetBase`).
    // go: InfoSchemaBaseExtractor.GetBase L1
    pub fn get_base(&self) -> &Self {
        self
    }

    /// Extracts exact and pattern predicates from `predicates` and returns `remained`.
    // go: InfoSchemaBaseExtractor.Extract L1
    pub fn extract_predicates(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Vec<ExprRef> {
        self.col_predicates = HashMap::new();
        self.like_patterns = HashMap::with_capacity(self.col_names.len());
        self.cols_regexp = HashMap::with_capacity(self.col_names.len());
        let mut remained = predicates;
        for &col_name in &self.col_names {
            let (next_remained, skip, result_set) = self
                .helper
                .extract_col(ctx, schema, names, remained, col_name, true);
            remained = next_remained;
            self.skip_request = skip;
            if self.skip_request {
                break;
            }
            if result_set.is_empty() {
                continue;
            }
            let str_set: BTreeSet<String> = result_set
                .into_iter()
                .map(|b| {
                    String::from_utf8(b).expect("gostd::to_lower_bytes always yields valid UTF-8")
                })
                .collect();
            self.col_predicates.insert(col_name.to_owned(), str_set);
        }
        for &col_name in &self.col_names {
            if !is_pattern_matchable(col_name) {
                continue;
            }
            let (new_remained, like_patterns) = self
                .helper
                .extract_like_pattern_col(ctx, schema, names, &remained, col_name, true, true);
            if like_patterns.is_empty() {
                continue;
            }
            // Use the original pattern to display.
            let (_, old_like_patterns) = self
                .helper
                .extract_like_pattern_col(ctx, schema, names, &remained, col_name, true, false);
            let mut regs = Vec::with_capacity(like_patterns.len());
            let mut meet_error = false;
            for pattern in &like_patterns {
                let mut expr = Vec::with_capacity(4 + pattern.len());
                expr.extend_from_slice(b"(?i)");
                expr.extend_from_slice(pattern);
                match Regexp::compile(&expr) {
                    Ok(reg) => regs.push(reg),
                    Err(err) => {
                        let pat_disp = String::from_utf8_lossy(pattern);
                        let err_msg = err.to_string();
                        tidb_base::log_warn!(
                            "compile regexp failed in infoSchema extractor",
                            "pattern" => pat_disp.as_ref(),
                            "error" => err_msg.as_str(),
                        );
                        meet_error = true;
                        break;
                    }
                }
            }
            if !meet_error {
                remained = new_remained;
                let display_patterns: Vec<String> = old_like_patterns
                    .into_iter()
                    .map(|b| {
                        String::from_utf8(b)
                            .expect("gostd::to_lower_bytes always yields valid UTF-8")
                    })
                    .collect();
                self.like_patterns
                    .insert(col_name.to_owned(), display_patterns);
                self.cols_regexp.insert(col_name.to_owned(), regs);
            }
        }
        remained
    }

    /// Formats the extracted predicates for `EXPLAIN` (`InfoSchemaBaseExtractor.ExplainInfo`).
    // go: InfoSchemaBaseExtractor.ExplainInfo L1
    pub fn format_explain_info(&self) -> String {
        if self.skip_request {
            return "skip_request:true".to_owned();
        }
        let mut r = String::new();
        let mut col_names: Vec<&str> = self.col_predicates.keys().map(String::as_str).collect();
        col_names.sort_unstable();
        for col_name in col_names {
            if let Some(preds) = self.col_predicates.get(col_name)
                && !preds.is_empty()
            {
                r.push_str(&format!(
                    "{col_name}:[{}], ",
                    extract_string_from_string_set(preds)
                ));
            }
        }

        let mut pat_cols: Vec<&str> = self.like_patterns.keys().map(String::as_str).collect();
        pat_cols.sort_unstable();
        for col_name in pat_cols {
            if let Some(patterns) = self.like_patterns.get(col_name)
                && !patterns.is_empty()
            {
                let mut sorted = patterns.clone();
                r.push_str(&format!(
                    "{col_name}_pattern:[{}], ",
                    extract_string_from_string_slice(&mut sorted)
                ));
            }
        }

        if r.len() > 2 {
            r.truncate(r.len() - 2);
        }
        r
    }

    /// Returns `true` if `val` does NOT match the extracted predicates on `col_name` (and should
    /// therefore be filtered out).
    // go: InfoSchemaBaseExtractor.filter L1
    pub fn filter(&self, col_name: &str, val: &str) -> bool {
        if self.skip_request {
            return true;
        }
        if let Some(regs) = self.cols_regexp.get(col_name) {
            for re in regs {
                if !re.is_match(val.as_bytes()) {
                    return true;
                }
            }
        }

        let to_lower = self.helper.extract_lower_string_for(col_name);
        if let Some(pred_vals) = self.col_predicates.get(col_name)
            && !pred_vals.is_empty()
        {
            if to_lower {
                return !pred_vals.contains(&tidb_base::gostd::to_lower(val));
            }
            if let Some(func_name) = self.helper.pushed_down_func_for(col_name) {
                let transformed = match func_name {
                    "lower" => tidb_base::gostd::to_lower(val),
                    "upper" => val.chars().map(tidb_base::gostd::to_upper_rune).collect(),
                    _ => val.to_owned(),
                };
                return !pred_vals.contains(&transformed);
            }
            return !pred_vals.contains(val);
        }
        false
    }

    /// Returns the sorted `CIStr` list specified in exact predicates for `col_name`.
    // go: InfoSchemaBaseExtractor.getSchemaObjectNames L1
    pub fn get_schema_object_names(&self, col_name: &str) -> Vec<CIStr> {
        let Some(pred_vals) = self.col_predicates.get(col_name) else {
            return Vec::new();
        };
        if pred_vals.is_empty() {
            return Vec::new();
        }
        let mut obj_names: Vec<CIStr> = pred_vals.iter().map(|n| CIStr::new(n)).collect();
        obj_names.sort_by(|a, b| a.l.cmp(&b.l));
        obj_names
    }

    /// Filters `targets` in order, keeping only items matching all compiled regexps for `col_name`.
    // go: filterSchemaObjectByRegexp L1
    pub fn filter_by_regexp<T>(
        &self,
        col_name: &str,
        targets: Vec<T>,
        str_fn: impl Fn(&T) -> &str,
    ) -> Vec<T> {
        let Some(regs) = self.cols_regexp.get(col_name) else {
            return targets;
        };
        if regs.is_empty() {
            return targets;
        }
        targets
            .into_iter()
            .filter(|target| {
                let s = str_fn(target).as_bytes();
                regs.iter().all(|re| re.is_match(s))
            })
            .collect()
    }

    /// Whether a `table_name` exact or pattern predicate is present.
    // glue: helper for IS2-IS4 executor retrievers
    pub fn has_table_name_pred(&self) -> bool {
        let c = self.extractable_columns.table;
        !c.is_empty()
            && (self.col_predicates.get(c).is_some_and(|s| !s.is_empty())
                || self.cols_regexp.get(c).is_some_and(|r| !r.is_empty()))
    }

    /// Whether a schema exact or pattern predicate is present.
    // glue: helper for IS2-IS4 executor retrievers
    pub fn has_schema_pred(&self) -> bool {
        let c = self.extractable_columns.schema;
        !c.is_empty()
            && (self.col_predicates.get(c).is_some_and(|s| !s.is_empty())
                || self.cols_regexp.get(c).is_some_and(|r| !r.is_empty()))
    }

    /// Whether a `tidb_table_id` exact predicate is present.
    // glue: helper for TABLES fast-path check (`infoschema_reader.go:794`)
    pub fn has_table_id_pred(&self) -> bool {
        let c = self.extractable_columns.table_id;
        !c.is_empty() && self.col_predicates.get(c).is_some_and(|s| !s.is_empty())
    }
}

macro_rules! impl_infoschema_extractor {
    ($ty:ident) => {
        impl MemTablePredicateExtractor for $ty {
            // glue: delegates to InfoSchemaBaseExtractor::extract_predicates
            fn extract(
                &mut self,
                ctx: &PlanCtx<'_>,
                schema: &Schema,
                names: &[Arc<FieldName>],
                predicates: Vec<ExprRef>,
            ) -> Result<Vec<ExprRef>, Error> {
                Ok(self.base.extract_predicates(ctx, schema, names, predicates))
            }

            // glue: delegates to InfoSchemaBaseExtractor::format_explain_info
            fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
                self.base.format_explain_info()
            }

            // glue: M-IFACE
            fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor> {
                Box::new(self.clone())
            }

            // glue: M-IFACE
            fn as_any(&self) -> &dyn Any {
                self
            }
        }
    };
}

/// Predicate extractor for `information_schema.tidb_indexes`.
#[derive(Clone, Debug)]
pub struct InfoSchemaIndexesExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaIndexesExtractor {
    // go: NewInfoSchemaIndexesExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }
}

impl Default for InfoSchemaIndexesExtractor {
    // glue: Default wrapper for NewInfoSchemaIndexesExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaIndexesExtractor);

/// Predicate extractor for `information_schema.tables`.
#[derive(Clone, Debug)]
pub struct InfoSchemaTablesExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaTablesExtractor {
    // go: NewInfoSchemaTablesExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    table_id: TidbTableID,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, TidbTableID],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    /// Returns `true` if `name` matches `table_name` predicates.
    // go: InfoSchemaTablesExtractor.HasTableName L1
    pub fn has_table_name(&self, name: &str) -> bool {
        !self.base.filter(TableName, name)
    }

    /// Returns `true` if `name` matches `table_schema` predicates.
    // go: InfoSchemaTablesExtractor.HasTableSchema L1
    pub fn has_table_schema(&self, name: &str) -> bool {
        !self.base.filter(TableSchema, name)
    }
}

impl Default for InfoSchemaTablesExtractor {
    // glue: Default wrapper for NewInfoSchemaTablesExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaTablesExtractor);

/// Predicate extractor for `information_schema.ddl_jobs`.
#[derive(Clone, Debug)]
pub struct InfoSchemaDDLExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaDDLExtractor {
    // go: NewInfoSchemaDDLExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: DBName,
                    table: TableName,
                    ..ExtractableCols::default()
                },
                col_names: vec![DBName, TableName, DDLStateName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }
}

impl Default for InfoSchemaDDLExtractor {
    // glue: Default wrapper for NewInfoSchemaDDLExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl MemTablePredicateExtractor for InfoSchemaDDLExtractor {
    /// Extracts `db_name`, `table_name`, and `state` hints without pruning input predicates
    /// so the upper `Selection` operator still filters exact rows.
    // go: InfoSchemaDDLExtractor.Extract L1
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let _ = self
            .base
            .extract_predicates(ctx, schema, names, predicates.clone());
        Ok(predicates)
    }

    // glue: delegates to InfoSchemaBaseExtractor::format_explain_info
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        self.base.format_explain_info()
    }

    // glue: M-IFACE
    fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor> {
        Box::new(self.clone())
    }

    // glue: M-IFACE
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Predicate extractor for `information_schema.key_column_usage`.
#[derive(Clone, Debug)]
pub struct InfoSchemaKeyColumnUsageExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaKeyColumnUsageExtractor {
    // go: NewInfoSchemaKeyColumnUsageExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    constr_name: ConstraintName,
                    constr_schema: ConstraintSchema,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, ConstraintName, ConstraintSchema],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaKeyColumnUsageExtractor.HasConstraint L1
    pub fn has_constraint(&self, name: &str) -> bool {
        !self.base.filter(ConstraintName, name)
    }

    // go: InfoSchemaKeyColumnUsageExtractor.HasPrimaryKey L1
    pub fn has_primary_key(&self) -> bool {
        !self.base.filter(ConstraintName, PRIMARY_KEY_NAME)
    }

    // go: InfoSchemaKeyColumnUsageExtractor.HasConstraintSchema L1
    pub fn has_constraint_schema(&self, name: &str) -> bool {
        !self.base.filter(ConstraintSchema, name)
    }
}

impl Default for InfoSchemaKeyColumnUsageExtractor {
    // glue: Default wrapper for NewInfoSchemaKeyColumnUsageExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaKeyColumnUsageExtractor);

/// Predicate extractor for `information_schema.partitions`.
#[derive(Clone, Debug)]
pub struct InfoSchemaPartitionsExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaPartitionsExtractor {
    // go: NewInfoSchemaPartitionsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    partition_id: TidbPartitionID,
                    partition_name: PartitionName,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, TidbPartitionID, PartitionName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaPartitionsExtractor.HasPartition L1
    pub fn has_partition(&self, name: &str) -> bool {
        !self.base.filter(PartitionName, name)
    }

    /// Returns `true` if `partition_name` is specified in predicates (`L487-490`, checks only
    /// `PartitionName`, NOT `TidbPartitionID`).
    // go: InfoSchemaPartitionsExtractor.HasPartitionPred L1
    pub fn has_partition_pred(&self) -> bool {
        self.base
            .col_predicates
            .get(PartitionName)
            .is_some_and(|s| !s.is_empty())
    }
}

impl Default for InfoSchemaPartitionsExtractor {
    // glue: Default wrapper for NewInfoSchemaPartitionsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaPartitionsExtractor);

/// Predicate extractor for `information_schema.statistics`.
#[derive(Clone, Debug)]
pub struct InfoSchemaStatisticsExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaStatisticsExtractor {
    // go: NewInfoSchemaStatisticsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    index_name: IndexName,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, IndexName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaStatisticsExtractor.HasIndex L1
    pub fn has_index(&self, val: &str) -> bool {
        !self.base.filter(IndexName, val)
    }

    // go: InfoSchemaStatisticsExtractor.HasPrimaryKey L1
    pub fn has_primary_key(&self) -> bool {
        !self.base.filter(IndexName, PRIMARY_KEY_NAME)
    }
}

impl Default for InfoSchemaStatisticsExtractor {
    // glue: Default wrapper for NewInfoSchemaStatisticsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaStatisticsExtractor);

/// Predicate extractor for `information_schema.schemata`.
#[derive(Clone, Debug)]
pub struct InfoSchemaSchemataExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaSchemataExtractor {
    // go: NewInfoSchemaSchemataExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: SchemaName,
                    ..ExtractableCols::default()
                },
                col_names: vec![SchemaName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }
}

impl Default for InfoSchemaSchemataExtractor {
    // glue: Default wrapper for NewInfoSchemaSchemataExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaSchemataExtractor);

/// Predicate extractor for `information_schema.referential_constraints`.
#[derive(Clone, Debug)]
pub struct InfoSchemaReferConstExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaReferConstExtractor {
    // go: NewInfoSchemaReferConstExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: ConstraintSchema,
                    table: TableName,
                    constr_name: ConstraintName,
                    ..ExtractableCols::default()
                },
                col_names: vec![ConstraintSchema, TableName, ConstraintName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaReferConstExtractor.HasConstraint L1
    pub fn has_constraint(&self, name: &str) -> bool {
        !self.base.filter(ConstraintName, name)
    }
}

impl Default for InfoSchemaReferConstExtractor {
    // glue: Default wrapper for NewInfoSchemaReferConstExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaReferConstExtractor);

/// Predicate extractor for `information_schema.views`.
#[derive(Clone, Debug)]
pub struct InfoSchemaViewsExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaViewsExtractor {
    // go: NewInfoSchemaViewsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }
}

impl Default for InfoSchemaViewsExtractor {
    // glue: Default wrapper for NewInfoSchemaViewsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaViewsExtractor);

/// Predicate extractor for `information_schema.table_constraints`.
#[derive(Clone, Debug)]
pub struct InfoSchemaTableConstraintsExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaTableConstraintsExtractor {
    // go: NewInfoSchemaTableConstraintsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    constr_name: ConstraintName,
                    constr_schema: ConstraintSchema,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, ConstraintName, ConstraintSchema],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaTableConstraintsExtractor.HasConstraintSchema L1
    pub fn has_constraint_schema(&self, name: &str) -> bool {
        !self.base.filter(ConstraintSchema, name)
    }

    // go: InfoSchemaTableConstraintsExtractor.HasConstraint L1
    pub fn has_constraint(&self, name: &str) -> bool {
        !self.base.filter(ConstraintName, name)
    }

    // go: InfoSchemaTableConstraintsExtractor.HasPrimaryKey L1
    pub fn has_primary_key(&self) -> bool {
        !self.base.filter(ConstraintName, PRIMARY_KEY_NAME)
    }
}

impl Default for InfoSchemaTableConstraintsExtractor {
    // glue: Default wrapper for NewInfoSchemaTableConstraintsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaTableConstraintsExtractor);

/// Predicate extractor for `information_schema.check_constraints`.
#[derive(Clone, Debug)]
pub struct InfoSchemaCheckConstraintsExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaCheckConstraintsExtractor {
    // go: NewInfoSchemaCheckConstraintsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: ConstraintSchema,
                    constr_name: ConstraintName,
                    ..ExtractableCols::default()
                },
                col_names: vec![ConstraintSchema, ConstraintName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaCheckConstraintsExtractor.HasConstraint L1
    pub fn has_constraint(&self, name: &str) -> bool {
        !self.base.filter(ConstraintName, name)
    }
}

impl Default for InfoSchemaCheckConstraintsExtractor {
    // glue: Default wrapper for NewInfoSchemaCheckConstraintsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaCheckConstraintsExtractor);

/// Predicate extractor for `information_schema.tidb_check_constraints`.
#[derive(Clone, Debug)]
pub struct InfoSchemaTiDBCheckConstraintsExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaTiDBCheckConstraintsExtractor {
    // go: NewInfoSchemaTiDBCheckConstraintsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: ConstraintSchema,
                    table: TableName,
                    table_id: TableID,
                    constr_name: ConstraintName,
                    ..ExtractableCols::default()
                },
                col_names: vec![ConstraintSchema, TableName, TableID, ConstraintName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }

    // go: InfoSchemaTiDBCheckConstraintsExtractor.HasConstraint L1
    pub fn has_constraint(&self, name: &str) -> bool {
        !self.base.filter(ConstraintName, name)
    }
}

impl Default for InfoSchemaTiDBCheckConstraintsExtractor {
    // glue: Default wrapper for NewInfoSchemaTiDBCheckConstraintsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaTiDBCheckConstraintsExtractor);

/// Predicate extractor for `information_schema.sequences`.
#[derive(Clone, Debug)]
pub struct InfoSchemaSequenceExtractor {
    pub base: InfoSchemaBaseExtractor,
}

impl InfoSchemaSequenceExtractor {
    // go: NewInfoSchemaSequenceExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: SequenceSchema,
                    table: SequenceName,
                    ..ExtractableCols::default()
                },
                col_names: vec![SequenceSchema, SequenceName],
                ..InfoSchemaBaseExtractor::default()
            },
        }
    }
}

impl Default for InfoSchemaSequenceExtractor {
    // glue: Default wrapper for NewInfoSchemaSequenceExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl_infoschema_extractor!(InfoSchemaSequenceExtractor);

/// Predicate extractor for `information_schema.columns`.
#[derive(Clone, Debug)]
pub struct InfoSchemaColumnsExtractor {
    pub base: InfoSchemaBaseExtractor,
    pred_col_names: BTreeSet<String>,
    pred_col_names_inited: bool,
}

impl InfoSchemaColumnsExtractor {
    // go: NewInfoSchemaColumnsExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    column_name: ColumnName,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, ColumnName],
                ..InfoSchemaBaseExtractor::default()
            },
            pred_col_names: BTreeSet::new(),
            pred_col_names_inited: false,
        }
    }

    /// Lists unhidden columns and their 1-based ordinal positions for `tbl` filtered by extracted
    /// `column_name` predicates.
    // go: InfoSchemaColumnsExtractor.ListColumns L1
    pub fn list_columns(&self, tbl: &TableInfo) -> (Vec<Arc<ColumnInfo>>, Vec<usize>) {
        let col_key = self.base.extractable_columns.column_name;
        let regs = self.base.cols_regexp.get(col_key);
        let mut columns = Vec::with_capacity(self.pred_col_names.len());
        let mut ordinal_pos = Vec::with_capacity(self.pred_col_names.len());
        let mut ord = 0usize;
        'col_loop: for col in tbl.columns.iter().flatten() {
            if col.hidden {
                continue;
            }
            ord += 1;
            if !self.pred_col_names.is_empty() && !self.pred_col_names.contains(&col.name.l) {
                continue;
            }
            if let Some(regs) = regs {
                for re in regs {
                    if !re.is_match(col.name.l.as_bytes()) {
                        continue 'col_loop;
                    }
                }
            }
            columns.push(Arc::clone(col));
            ordinal_pos.push(ord);
        }
        (columns, ordinal_pos)
    }
}

impl Default for InfoSchemaColumnsExtractor {
    // glue: Default wrapper for NewInfoSchemaColumnsExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl MemTablePredicateExtractor for InfoSchemaColumnsExtractor {
    // glue: M-IFACE (delegates to InfoSchemaBaseExtractor.Extract and caches column predicates)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let rem = self.base.extract_predicates(ctx, schema, names, predicates);
        self.pred_col_names.clear();
        let col_key = self.base.extractable_columns.column_name;
        for name in self.base.get_schema_object_names(col_key) {
            self.pred_col_names.insert(name.l);
        }
        self.pred_col_names_inited = true;
        Ok(rem)
    }

    // glue: M-IFACE
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        self.base.format_explain_info()
    }

    // glue: M-IFACE
    fn as_any(&self) -> &dyn Any {
        self
    }

    // glue: M-IFACE
    fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor> {
        Box::new(self.clone())
    }
}

/// Predicate extractor for `information_schema.tidb_index_usage`
/// (`pkg/planner/core/memtable_infoschema_extractor.go:946-1001`).
#[derive(Clone, Debug)]
pub struct InfoSchemaTiDBIndexUsageExtractor {
    pub base: InfoSchemaBaseExtractor,
    pred_idx_names: BTreeSet<String>,
    pred_idx_names_inited: bool,
}

impl InfoSchemaTiDBIndexUsageExtractor {
    // go: NewInfoSchemaTiDBIndexUsageExtractor L1
    pub fn new() -> Self {
        Self {
            base: InfoSchemaBaseExtractor {
                extractable_columns: ExtractableCols {
                    schema: TableSchema,
                    table: TableName,
                    index_name: IndexName,
                    ..ExtractableCols::default()
                },
                col_names: vec![TableSchema, TableName, IndexName],
                ..InfoSchemaBaseExtractor::default()
            },
            pred_idx_names: BTreeSet::new(),
            pred_idx_names_inited: false,
        }
    }

    /// Lists related indexes for `tbl` filtered by extracted `index_name` predicates.
    /// If no index predicate was extracted, returns all indexes of `tbl`.
    // go: InfoSchemaTiDBIndexUsageExtractor.ListIndexes L1
    pub fn list_indexes(&mut self, tbl: &TableInfo) -> Vec<Arc<IndexInfo>> {
        let idx_key = self.base.extractable_columns.index_name;
        if !self.pred_idx_names_inited {
            self.pred_idx_names.clear();
            for name in self.base.get_schema_object_names(idx_key) {
                self.pred_idx_names.insert(name.l);
            }
            self.pred_idx_names_inited = true;
        }
        let regs = self.base.cols_regexp.get(idx_key);
        let all_indices = tbl.indices.as_deref().unwrap_or(&[]);
        if self.pred_idx_names.is_empty() && regs.is_none_or(Vec::is_empty) {
            return all_indices.to_vec();
        }
        let mut indexes = Vec::with_capacity(self.pred_idx_names.len());
        'idx_loop: for index in all_indices {
            if !self.pred_idx_names.is_empty() && !self.pred_idx_names.contains(&index.name.l) {
                continue;
            }
            if let Some(regs) = regs {
                for re in regs {
                    if !re.is_match(index.name.l.as_bytes()) {
                        continue 'idx_loop;
                    }
                }
            }
            indexes.push(Arc::clone(index));
        }
        indexes
    }
}

impl Default for InfoSchemaTiDBIndexUsageExtractor {
    // glue: Default wrapper for NewInfoSchemaTiDBIndexUsageExtractor
    fn default() -> Self {
        Self::new()
    }
}

impl MemTablePredicateExtractor for InfoSchemaTiDBIndexUsageExtractor {
    // glue: M-IFACE (delegates to InfoSchemaBaseExtractor.Extract and caches index predicates)
    fn extract(
        &mut self,
        ctx: &PlanCtx<'_>,
        schema: &Schema,
        names: &[Arc<FieldName>],
        predicates: Vec<ExprRef>,
    ) -> Result<Vec<ExprRef>, Error> {
        let rem = self.base.extract_predicates(ctx, schema, names, predicates);
        self.pred_idx_names.clear();
        let idx_key = self.base.extractable_columns.index_name;
        for name in self.base.get_schema_object_names(idx_key) {
            self.pred_idx_names.insert(name.l);
        }
        self.pred_idx_names_inited = true;
        Ok(rem)
    }

    // glue: M-IFACE
    fn explain_info(&self, _p: &dyn PhysicalPlan) -> String {
        self.base.format_explain_info()
    }

    // glue: M-IFACE
    fn as_any(&self) -> &dyn Any {
        self
    }

    // glue: M-IFACE
    fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor> {
        Box::new(self.clone())
    }
}

/// Parses decimal table/partition IDs from extracted predicate `CIStr`s, sorted ascending.
// go: parseIDs L1
pub fn parse_ids(ids: &[CIStr]) -> Vec<i64> {
    let mut table_ids = Vec::with_capacity(ids.len());
    for s in ids {
        if let Ok(v) = s.l.parse::<i64>() {
            table_ids.push(v);
        }
    }
    table_ids.sort_unstable();
    table_ids
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ids_sorts_and_skips_invalid() {
        let ids = vec![
            CIStr::new("42"),
            CIStr::new("not_a_number"),
            CIStr::new("7"),
            CIStr::new("1001"),
        ];
        assert_eq!(parse_ids(&ids), vec![7, 42, 1001]);
    }

    #[test]
    fn tidb_index_usage_extractor_list_indexes_filters_exact_and_regexp() {
        let mk_idx = |name: &str| {
            Arc::new(IndexInfo {
                name: CIStr::new(name),
                ..IndexInfo::default()
            })
        };
        let tbl = TableInfo {
            name: CIStr::new("t"),
            indices: Some(vec![mk_idx("idx_a"), mk_idx("idx_b"), mk_idx("uniq_a")]),
            ..TableInfo::default()
        };

        // No predicates -> returns all indexes.
        let mut ex = InfoSchemaTiDBIndexUsageExtractor::new();
        let all: Vec<String> = ex
            .list_indexes(&tbl)
            .into_iter()
            .map(|i| i.name.l.clone())
            .collect();
        assert_eq!(all, vec!["idx_a", "idx_b", "uniq_a"]);

        // Exact predicate -> filters to matching index name(s).
        let mut ex_exact = InfoSchemaTiDBIndexUsageExtractor::new();
        ex_exact
            .base
            .col_predicates
            .insert(IndexName.to_owned(), BTreeSet::from(["idx_b".to_owned()]));
        let filtered: Vec<String> = ex_exact
            .list_indexes(&tbl)
            .into_iter()
            .map(|i| i.name.l.clone())
            .collect();
        assert_eq!(filtered, vec!["idx_b"]);

        // Regexp predicate -> filters by compiled Go regexp.
        let mut ex_re = InfoSchemaTiDBIndexUsageExtractor::new();
        ex_re.base.cols_regexp.insert(
            IndexName.to_owned(),
            vec![Regexp::compile(b"^idx_").expect("valid regexp")],
        );
        let re_filtered: Vec<String> = ex_re
            .list_indexes(&tbl)
            .into_iter()
            .map(|i| i.name.l.clone())
            .collect();
        assert_eq!(re_filtered, vec!["idx_a", "idx_b"]);
    }
}
