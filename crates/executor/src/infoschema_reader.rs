//! go-file: pkg/executor/infoschema_reader.go
//! go-file: pkg/planner/core/memtable_infoschema_extractor.go
//!
//! Execution-time `INFORMATION_SCHEMA` retriever (`MemTableRetriever`) and asynchronous
//! schema/table enumeration (`D12.13`, `specs/D12.13-infoschema-reader/spec.md` §2.2 & §3.4).
//!
//! This module implements the first 5 pure `InfoSchemaV2` tables (`IS2`):
//! - `SCHEMATA`
//! - `STATISTICS`
//! - `TIDB_INDEXES`
//! - `KEY_COLUMN_USAGE`
//! - `REFERENTIAL_CONSTRAINTS`

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql;
use tidb_infoschema::infoschema_v2::{Ctx, with_refill_option};
use tidb_infoschema::memtables::{
    CatalogVal, PrimaryConstraint, TableKeyColumn, TableReferConst, TableSchemata, TableStatistics,
    TableTiDBIndexes,
};
use tidb_model::{ColumnInfo, StatePublic, TableInfo, TempTableLocal};
use tidb_parser::auth::RoleIdentity;
use tidb_parser::model::{CIStr, ReferOptionType};
use tidb_planner::core::memtable_infoschema_extractor::{
    InfoSchemaBaseExtractor, InfoSchemaIndexesExtractor, InfoSchemaKeyColumnUsageExtractor,
    InfoSchemaReferConstExtractor, InfoSchemaSchemataExtractor, InfoSchemaStatisticsExtractor,
    parse_ids,
};
use tidb_planner::core::memtable_predicate_extractor::MemTablePredicateExtractor;
use tidb_privilege::PrivilegeManager;
use tidb_types::datum::{Datum, new_int_datum, new_string_datum};
use tidb_types::field_type::UnspecifiedLength;

use crate::glue::InfoSchemaRef;

/// Helper constructing a string [`Datum`] from any `&str` (deref-coercing `&String`).
// glue: Go types.NewStringDatum wrapper
#[inline]
fn str_datum(s: &str) -> Datum {
    new_string_datum(s)
}

/// `lowerPrimaryKeyName = strings.ToLower(mysql.PrimaryKeyName)`.
const LOWER_PRIMARY_KEY_NAME: &str = "primary";

/// Default batch size returned per `MemTableRetriever::retrieve` call (`infoschema_reader.go:256`).
const MAX_RETRIEVE_COUNT: usize = 1024;

/// `memtableRetriever` (`pkg/executor/infoschema_reader.go:94-108`).
pub(crate) struct MemTableRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    rows: Vec<Vec<Datum>>,
    row_idx: usize,
    retrieved: bool,
    initialized: bool,
    extractor: Option<Box<dyn MemTablePredicateExtractor>>,
    is: InfoSchemaRef,
    privilege_manager: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
}

impl MemTableRetriever {
    /// Constructs a new `MemTableRetriever` with session state captured at build time (N2).
    // glue: Go composite literal &memtableRetriever{...}
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        extractor: Option<Box<dyn MemTablePredicateExtractor>>,
        is: InfoSchemaRef,
        privilege_manager: Option<Arc<dyn PrivilegeManager>>,
        active_roles: Vec<RoleIdentity>,
    ) -> Self {
        Self {
            table,
            columns,
            rows: Vec::new(),
            row_idx: 0,
            retrieved: false,
            initialized: false,
            extractor,
            is,
            privilege_manager,
            active_roles,
        }
    }

    /// Checks whether the caller holds `priv_` on `(db_l, tbl_l)`. When no privilege manager is
    /// installed (internal/mock sessions), access is permitted (Go `checker == nil`).
    // glue: Go checker == nil || checker.RequestVerification(...)
    fn has_priv(&self, db_l: &str, tbl_l: &str, priv_: mysql::PrivilegeType) -> bool {
        match &self.privilege_manager {
            None => true,
            Some(checker) => {
                checker.request_verification(&self.active_roles, db_l, tbl_l, "", priv_)
            }
        }
    }

    /// `memtableRetriever.retrieve` (`infoschema_reader.go:111-268`).
    // go: memtableRetriever.retrieve L2 (InfoSchema and privilege context are captured in build_mem_table, N2; only IS2 tables dispatched here)
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            match self.table.name.o.as_str() {
                TableSchemata => self.set_data_from_schemata()?,
                TableStatistics => self.set_data_for_statistics().await?,
                TableReferConst => self.set_data_from_refer_const().await?,
                TableTiDBIndexes => self.set_data_from_indexes().await?,
                TableKeyColumn => self.set_data_from_key_column_usage().await?,
                other => {
                    return Err(tidb_base::errors::new(format!(
                        "unsupported information_schema table retriever: {other}"
                    )));
                }
            }
            self.initialized = true;
        }

        let remaining = self.rows.len().saturating_sub(self.row_idx);
        let ret_count = if remaining <= MAX_RETRIEVE_COUNT {
            self.retrieved = true;
            remaining
        } else {
            MAX_RETRIEVE_COUNT
        };
        let slice = &self.rows[self.row_idx..self.row_idx + ret_count];
        self.row_idx += ret_count;
        Ok(adjust_columns(slice, &self.columns, &self.table))
    }

    /// `memtableRetriever.setDataFromSchemata` (`infoschema_reader.go:418-463`).
    // go: memtableRetriever.setDataFromSchemata L1
    fn set_data_from_schemata(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaSchemataExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaSchemataExtractor")
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let schemas = list_schemas(&ex.base, &self.is);
        let mut rows = Vec::with_capacity(schemas.len());
        for schema_name in schemas {
            let Some(schema) = self.is.schema_by_name(&schema_name) else {
                continue;
            };
            let charset = if !schema.charset.is_empty() {
                schema.charset.as_str()
            } else {
                mysql::DefaultCharset
            };
            let collation = if !schema.collate.is_empty() {
                schema.collate.as_str()
            } else {
                mysql::DefaultCollationName
            };
            let policy_name = match &schema.placement_policy_ref {
                Some(p) => str_datum(&p.name.o),
                None => Datum::default(),
            };
            if !self.has_priv(&schema.name.l, "", mysql::AllPrivMask) {
                continue;
            }
            rows.push(vec![
                str_datum(CatalogVal),     // CATALOG_NAME
                str_datum(&schema.name.o), // SCHEMA_NAME
                str_datum(charset),        // DEFAULT_CHARACTER_SET_NAME
                str_datum(collation),      // DEFAULT_COLLATION_NAME
                Datum::default(),          // SQL_PATH
                policy_name,               // TIDB_PLACEMENT_POLICY_NAME
            ]);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForStatistics` (`infoschema_reader.go:465-486`).
    // go: memtableRetriever.setDataForStatistics L1
    async fn set_data_for_statistics(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaStatisticsExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaStatisticsExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            self.set_data_for_statistics_in_table(&schema, &table, &ex);
        }
        Ok(())
    }

    /// `memtableRetriever.setDataForStatisticsInTable` (`infoschema_reader.go:488-585`).
    // go: memtableRetriever.setDataForStatisticsInTable L1
    fn set_data_for_statistics_in_table(
        &mut self,
        schema: &CIStr,
        table: &TableInfo,
        ex: &InfoSchemaStatisticsExtractor,
    ) {
        let cols = table.columns.as_deref().unwrap_or(&[]);
        let mut rows = Vec::new();
        if table.pk_is_handle && ex.has_primary_key() {
            for col in cols {
                if mysql::has_pri_key_flag(col.get_flag()) {
                    rows.push(vec![
                        str_datum(CatalogVal),    // TABLE_CATALOG
                        str_datum(&schema.o),     // TABLE_SCHEMA
                        str_datum(&table.name.o), // TABLE_NAME
                        str_datum("0"),           // NON_UNIQUE
                        str_datum(&schema.o),     // INDEX_SCHEMA
                        str_datum("PRIMARY"),     // INDEX_NAME
                        new_int_datum(1),         // SEQ_IN_INDEX
                        str_datum(&col.name.o),   // COLUMN_NAME
                        str_datum("A"),           // COLLATION
                        new_int_datum(0),         // CARDINALITY
                        Datum::default(),         // SUB_PART
                        Datum::default(),         // PACKED
                        str_datum(""),            // NULLABLE
                        str_datum("BTREE"),       // INDEX_TYPE
                        str_datum(""),            // COMMENT
                        str_datum(""),            // INDEX_COMMENT
                        str_datum("YES"),         // IS_VISIBLE
                        Datum::default(),         // Expression
                    ]);
                }
            }
        }
        let mut name_to_col: HashMap<&str, &ColumnInfo> = HashMap::with_capacity(cols.len());
        for c in cols {
            name_to_col.insert(c.name.l.as_str(), c.as_ref());
        }
        for index in table.indices.iter().flatten() {
            if !ex.has_index(&index.name.l) || index.state != StatePublic {
                continue;
            }
            let non_unique = if index.unique { "0" } else { "1" };
            for (i, key) in index.columns.iter().flatten().enumerate() {
                let Some(col) = name_to_col.get(key.name.l.as_str()).copied() else {
                    continue;
                };
                let nullable = if mysql::has_not_null_flag(col.get_flag()) {
                    ""
                } else {
                    "YES"
                };
                let visible = if index.invisible { "NO" } else { "YES" };
                let tbl_col = cols
                    .get(col.offset as usize)
                    .map(Arc::as_ref)
                    .unwrap_or(col);
                let (col_name, expression) = if tbl_col.hidden {
                    ("NULL", str_datum(&tbl_col.generated_expr_string))
                } else {
                    (col.name.o.as_str(), Datum::default())
                };
                let sub_part = if key.length != UnspecifiedLength {
                    new_int_datum(key.length as i64)
                } else {
                    Datum::default()
                };
                rows.push(vec![
                    str_datum(CatalogVal),         // TABLE_CATALOG
                    str_datum(&schema.o),          // TABLE_SCHEMA
                    str_datum(&table.name.o),      // TABLE_NAME
                    str_datum(non_unique),         // NON_UNIQUE
                    str_datum(&schema.o),          // INDEX_SCHEMA
                    str_datum(&index.name.o),      // INDEX_NAME
                    new_int_datum((i + 1) as i64), // SEQ_IN_INDEX
                    str_datum(col_name),           // COLUMN_NAME
                    str_datum("A"),                // COLLATION
                    new_int_datum(0),              // CARDINALITY
                    sub_part,                      // SUB_PART
                    Datum::default(),              // PACKED
                    str_datum(nullable),           // NULLABLE
                    str_datum("BTREE"),            // INDEX_TYPE
                    str_datum(""),                 // COMMENT
                    str_datum(&index.comment),     // INDEX_COMMENT
                    str_datum(visible),            // IS_VISIBLE
                    expression,                    // Expression
                ]);
            }
        }
        self.rows.extend(rows);
    }

    /// `memtableRetriever.setDataFromReferConst` (`infoschema_reader.go:587-639`).
    // go: memtableRetriever.setDataFromReferConst L1
    async fn set_data_from_refer_const(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaReferConstExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaReferConstExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::new();
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !table.is_base_table() {
                continue;
            }
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            for fk in table.foreign_keys.iter().flatten() {
                if !ex.has_constraint(&fk.name.l) {
                    continue;
                }
                let update_rule = if fk.on_update != 0 {
                    ReferOptionType(fk.on_update).to_string()
                } else {
                    "NO ACTION"
                };
                let delete_rule = if fk.on_delete != 0 {
                    ReferOptionType(fk.on_delete).to_string()
                } else {
                    "NO ACTION"
                };
                rows.push(vec![
                    str_datum(CatalogVal),      // CONSTRAINT_CATALOG
                    str_datum(&schema.o),       // CONSTRAINT_SCHEMA
                    str_datum(&fk.name.o),      // CONSTRAINT_NAME
                    str_datum(CatalogVal),      // UNIQUE_CONSTRAINT_CATALOG
                    str_datum(&schema.o),       // UNIQUE_CONSTRAINT_SCHEMA
                    str_datum("PRIMARY"),       // UNIQUE_CONSTRAINT_NAME
                    str_datum("NONE"),          // MATCH_OPTION
                    str_datum(update_rule),     // UPDATE_RULE
                    str_datum(delete_rule),     // DELETE_RULE
                    str_datum(&table.name.o),   // TABLE_NAME
                    str_datum(&fk.ref_table.o), // REFERENCED_TABLE_NAME
                ]);
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromIndexes` (`infoschema_reader.go:1450-1473`).
    // go: memtableRetriever.setDataFromIndexes L1
    async fn set_data_from_indexes(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaIndexesExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaIndexesExtractor")
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::new();
        for (schema, table) in schemas.into_iter().zip(tables) {
            self.set_data_from_index(&schema, &table, &mut rows);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromIndex` (`infoschema_reader.go:1475-1569`).
    // go: memtableRetriever.setDataFromIndex L1
    fn set_data_from_index(&self, schema: &CIStr, tb: &TableInfo, rows: &mut Vec<Vec<Datum>>) {
        if !self.has_priv(&schema.l, &tb.name.l, mysql::AllPrivMask) {
            return;
        }
        let cols = tb.columns.as_deref().unwrap_or(&[]);
        if tb.pk_is_handle
            && let Some(pk_col) = cols.iter().find(|c| mysql::has_pri_key_flag(c.get_flag()))
        {
            rows.push(vec![
                str_datum(&schema.o),      // TABLE_SCHEMA
                str_datum(&tb.name.o),     // TABLE_NAME
                new_int_datum(0),          // NON_UNIQUE
                str_datum("PRIMARY"),      // KEY_NAME
                new_int_datum(1),          // SEQ_IN_INDEX
                str_datum(&pk_col.name.o), // COLUMN_NAME
                Datum::default(),          // SUB_PART
                str_datum(""),             // INDEX_COMMENT
                Datum::default(),          // Expression
                new_int_datum(0),          // INDEX_ID
                str_datum("YES"),          // IS_VISIBLE
                str_datum("YES"),          // CLUSTERED
                new_int_datum(0),          // IS_GLOBAL
                Datum::default(),          // PREDICATE
            ]);
        }
        for idx_info in tb.indices.iter().flatten() {
            if idx_info.state != StatePublic {
                continue;
            }
            let is_clustered = if tb.is_common_handle && idx_info.primary {
                "YES"
            } else {
                "NO"
            };
            let non_uniq = if idx_info.unique { 0 } else { 1 };
            let visible = if idx_info.invisible { "NO" } else { "YES" };
            let predicate = if !idx_info.condition_expr_string.is_empty() {
                str_datum(&idx_info.condition_expr_string)
            } else {
                Datum::default()
            };
            for (i, col) in idx_info.columns.iter().flatten().enumerate() {
                let sub_part = if col.length != UnspecifiedLength {
                    new_int_datum(col.length as i64)
                } else {
                    Datum::default()
                };
                let (col_name, expression) = match cols.get(col.offset as usize) {
                    Some(tbl_col) if tbl_col.hidden => {
                        ("NULL", str_datum(&tbl_col.generated_expr_string))
                    }
                    _ => (col.name.o.as_str(), Datum::default()),
                };
                rows.push(vec![
                    str_datum(&schema.o),                      // TABLE_SCHEMA
                    str_datum(&tb.name.o),                     // TABLE_NAME
                    new_int_datum(non_uniq),                   // NON_UNIQUE
                    str_datum(&idx_info.name.o),               // KEY_NAME
                    new_int_datum((i + 1) as i64),             // SEQ_IN_INDEX
                    str_datum(col_name),                       // COLUMN_NAME
                    sub_part,                                  // SUB_PART
                    str_datum(&idx_info.comment),              // INDEX_COMMENT
                    expression,                                // Expression
                    new_int_datum(idx_info.id),                // INDEX_ID
                    str_datum(visible),                        // IS_VISIBLE
                    str_datum(is_clustered),                   // CLUSTERED
                    new_int_datum(i64::from(idx_info.global)), // IS_GLOBAL
                    predicate.clone(),                         // PREDICATE
                ]);
            }
        }
    }

    /// `memtableRetriever.setDataFromKeyColumnUsage` (`infoschema_reader.go:1859-1886`).
    // go: memtableRetriever.setDataFromKeyColumnUsage L1
    async fn set_data_from_key_column_usage(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| {
                e.as_any()
                    .downcast_ref::<InfoSchemaKeyColumnUsageExtractor>()
            })
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaKeyColumnUsageExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::with_capacity(tables.len());
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            if !ex.has_constraint_schema(&schema.l) {
                continue;
            }
            rows.extend(self.key_column_usage_in_table(&schema, &table, &ex));
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.keyColumnUsageInTable` (`infoschema_reader.go:1952-2052`).
    // go: memtableRetriever.keyColumnUsageInTable L1
    fn key_column_usage_in_table(
        &self,
        schema: &CIStr,
        table: &TableInfo,
        ex: &InfoSchemaKeyColumnUsageExtractor,
    ) -> Vec<Vec<Datum>> {
        let cols = table.columns.as_deref().unwrap_or(&[]);
        let mut rows = Vec::new();
        if table.pk_is_handle && ex.has_primary_key() {
            for col in cols {
                if mysql::has_pri_key_flag(col.get_flag()) {
                    rows.push(vec![
                        str_datum(CatalogVal),        // CONSTRAINT_CATALOG
                        str_datum(&schema.o),         // CONSTRAINT_SCHEMA
                        str_datum(PrimaryConstraint), // CONSTRAINT_NAME
                        str_datum(CatalogVal),        // TABLE_CATALOG
                        str_datum(&schema.o),         // TABLE_SCHEMA
                        str_datum(&table.name.o),     // TABLE_NAME
                        str_datum(&col.name.o),       // COLUMN_NAME
                        new_int_datum(1),             // ORDINAL_POSITION
                        new_int_datum(1),             // POSITION_IN_UNIQUE_CONSTRAINT
                        Datum::default(),             // REFERENCED_TABLE_SCHEMA
                        Datum::default(),             // REFERENCED_TABLE_NAME
                        Datum::default(),             // REFERENCED_COLUMN_NAME
                    ]);
                    break;
                }
            }
        }
        let mut name_to_col: HashMap<&str, &ColumnInfo> = HashMap::with_capacity(cols.len());
        for c in cols {
            name_to_col.insert(c.name.l.as_str(), c.as_ref());
        }
        for index in table.indices.iter().flatten() {
            let (idx_name, filter_idx_name) = if index.primary {
                (mysql::PrimaryKeyName, LOWER_PRIMARY_KEY_NAME)
            } else if index.unique {
                (index.name.o.as_str(), index.name.l.as_str())
            } else {
                // Only handle unique/primary key.
                continue;
            };
            if !ex.has_constraint(filter_idx_name) {
                continue;
            }
            for (i, key) in index.columns.iter().flatten().enumerate() {
                let Some(col) = name_to_col.get(key.name.l.as_str()).copied() else {
                    continue;
                };
                if col.hidden {
                    continue;
                }
                rows.push(vec![
                    str_datum(CatalogVal),         // CONSTRAINT_CATALOG
                    str_datum(&schema.o),          // CONSTRAINT_SCHEMA
                    str_datum(idx_name),           // CONSTRAINT_NAME
                    str_datum(CatalogVal),         // TABLE_CATALOG
                    str_datum(&schema.o),          // TABLE_SCHEMA
                    str_datum(&table.name.o),      // TABLE_NAME
                    str_datum(&col.name.o),        // COLUMN_NAME
                    new_int_datum((i + 1) as i64), // ORDINAL_POSITION
                    Datum::default(),              // POSITION_IN_UNIQUE_CONSTRAINT
                    Datum::default(),              // REFERENCED_TABLE_SCHEMA
                    Datum::default(),              // REFERENCED_TABLE_NAME
                    Datum::default(),              // REFERENCED_COLUMN_NAME
                ]);
            }
        }
        for fk in table.foreign_keys.iter().flatten() {
            if !ex.has_constraint(&fk.name.l) {
                continue;
            }
            let ref_cols = fk.ref_cols.as_deref().unwrap_or(&[]);
            for (i, key) in fk.cols.iter().flatten().enumerate() {
                let fk_ref_col = ref_cols.get(i).map(|c| c.o.as_str()).unwrap_or("");
                let Some(col) = name_to_col.get(key.l.as_str()).copied() else {
                    continue;
                };
                rows.push(vec![
                    str_datum(CatalogVal),         // CONSTRAINT_CATALOG
                    str_datum(&schema.o),          // CONSTRAINT_SCHEMA
                    str_datum(&fk.name.o),         // CONSTRAINT_NAME
                    str_datum(CatalogVal),         // TABLE_CATALOG
                    str_datum(&schema.o),          // TABLE_SCHEMA
                    str_datum(&table.name.o),      // TABLE_NAME
                    str_datum(&col.name.o),        // COLUMN_NAME
                    new_int_datum((i + 1) as i64), // ORDINAL_POSITION
                    new_int_datum(1),              // POSITION_IN_UNIQUE_CONSTRAINT
                    str_datum(&fk.ref_schema.o),   // REFERENCED_TABLE_SCHEMA
                    str_datum(&fk.ref_table.o),    // REFERENCED_TABLE_NAME
                    str_datum(fk_ref_col),         // REFERENCED_COLUMN_NAME
                ]);
            }
        }
        rows
    }
}

/// Projects full table rows onto `out_columns` by column offset (`infoschema_reader.go:3449-3462`).
// go: adjustColumns L1
pub(crate) fn adjust_columns(
    input: &[Vec<Datum>],
    out_columns: &[Arc<ColumnInfo>],
    table: &TableInfo,
) -> Vec<Vec<Datum>> {
    let tbl_col_len = table.columns.as_ref().map_or(0, Vec::len);
    if out_columns.len() == tbl_col_len {
        return input.to_vec();
    }
    let mut rows = Vec::with_capacity(input.len());
    for full_row in input {
        let mut row = Vec::with_capacity(out_columns.len());
        for col in out_columns {
            row.push(full_row[col.offset as usize].clone());
        }
        rows.push(row);
    }
    rows
}

/// Lists all schemas matching extracted predicates (`memtable_infoschema_extractor.go:117-127`).
// go: InfoSchemaBaseExtractor.ListSchemas L1
pub(crate) fn list_schemas(base: &InfoSchemaBaseExtractor, is: &InfoSchemaRef) -> Vec<CIStr> {
    let (extracted, unspecified) = list_predicate_schemas(base, is);
    if unspecified {
        let mut ret = is.all_schema_names();
        ret.sort_by(|a, b| a.l.cmp(&b.l));
        return base.filter_by_regexp(base.extractable_columns.schema, ret, |s| s.o.as_str());
    }
    extracted
}

/// Lists schemas specified in exact predicates (`memtable_infoschema_extractor.go:131-146`).
/// Returns `(_, true)` when no exact schema predicate was extracted.
// go: InfoSchemaBaseExtractor.listPredicateSchemas L1
fn list_predicate_schemas(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
) -> (Vec<CIStr>, bool) {
    let schema_col = base.extractable_columns.schema;
    let schemas = base.get_schema_object_names(schema_col);
    if schemas.is_empty() {
        return (Vec::new(), true);
    }
    let mut ret = Vec::with_capacity(schemas.len());
    for s in schemas {
        if let Some(n) = is.schema_by_name(&s) {
            ret.push(n.name.clone());
        }
    }
    (
        base.filter_by_regexp(schema_col, ret, |s| s.o.as_str()),
        false,
    )
}

/// Asynchronously lists matching `(schemas, tables)` pairs from extracted predicates
/// (`memtable_infoschema_extractor.go:150-187`).
// go: InfoSchemaBaseExtractor.ListSchemasAndTables L2 (async TiKV meta lookup in executor)
pub(crate) async fn list_schemas_and_tables(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
) -> Result<(Vec<CIStr>, Vec<Arc<TableInfo>>), Error> {
    let ec = base.extractable_columns;
    let table_names = if !ec.table.is_empty() {
        base.get_schema_object_names(ec.table)
    } else {
        Vec::new()
    };
    if !ec.table_id.is_empty() {
        let table_ids = base.get_schema_object_names(ec.table_id);
        if !table_ids.is_empty() {
            let table_map = find_tables_by_id(is, &table_ids, &table_names).await;
            let table_slice: Vec<Arc<TableInfo>> = table_map.into_values().collect();
            let table_slice = base.filter_by_regexp(ec.table, table_slice, |t| t.name.o.as_str());
            return Ok(find_schemas_for_tables(base, is, table_slice));
        }
    }
    if !ec.partition_id.is_empty() {
        let part_ids = base.get_schema_object_names(ec.partition_id);
        if !part_ids.is_empty() {
            let table_map = find_tables_by_part_id(is, &part_ids, &table_names).await;
            let table_slice: Vec<Arc<TableInfo>> = table_map.into_values().collect();
            let table_slice = base.filter_by_regexp(ec.table, table_slice, |t| t.name.o.as_str());
            return Ok(find_schemas_for_tables(base, is, table_slice));
        }
    }
    if !table_names.is_empty() {
        let table_names = base.filter_by_regexp(ec.table, table_names, |s| s.o.as_str());
        let schemas = list_schemas(base, is);
        return find_table_and_schema_by_name(is, &schemas, &table_names).await;
    }
    let schemas = list_schemas(base, is);
    list_tables_for_each_schema(base, is, &schemas).await
}

/// `findTablesByID` (`memtable_infoschema_extractor.go:617-644`).
// go: findTablesByID L2 (async table_by_id)
async fn find_tables_by_id(
    is: &InfoSchemaRef,
    table_ids: &[CIStr],
    table_names: &[CIStr],
) -> BTreeMap<i64, Arc<TableInfo>> {
    let tbl_name_set: HashSet<&str> = table_names.iter().map(|n| n.l.as_str()).collect();
    let mut tables = BTreeMap::new();
    for tid in parse_ids(table_ids) {
        let Some(tbl) = is.table_by_id(Ctx::background(), tid).await else {
            continue;
        };
        let tbl_info = tbl.meta();
        if tbl_info.temp_table_type == TempTableLocal {
            continue;
        }
        if !tbl_name_set.is_empty() && !tbl_name_set.contains(tbl_info.name.l.as_str()) {
            continue;
        }
        tables.insert(tbl_info.id, Arc::clone(tbl_info));
    }
    tables
}

/// `findTablesByPartID` (`memtable_infoschema_extractor.go:647-671`).
// go: findTablesByPartID L2 (async find_table_by_partition_id)
async fn find_tables_by_part_id(
    is: &InfoSchemaRef,
    part_ids: &[CIStr],
    table_names: &[CIStr],
) -> BTreeMap<i64, Arc<TableInfo>> {
    let tbl_name_set: HashSet<&str> = table_names.iter().map(|n| n.l.as_str()).collect();
    let mut tables = BTreeMap::new();
    for pid in parse_ids(part_ids) {
        let (Some(tbl), _, _) = is.find_table_by_partition_id(pid).await else {
            continue;
        };
        let tbl_info = tbl.meta();
        if !tbl_name_set.is_empty() && !tbl_name_set.contains(tbl_info.name.l.as_str()) {
            continue;
        }
        tables.insert(tbl_info.id, Arc::clone(tbl_info));
    }
    tables
}

/// `findTableAndSchemaByName` (`memtable_infoschema_extractor.go:673-715`).
// go: findTableAndSchemaByName L2 (async table_by_name)
async fn find_table_and_schema_by_name(
    is: &InfoSchemaRef,
    schemas: &[CIStr],
    table_names: &[CIStr],
) -> Result<(Vec<CIStr>, Vec<Arc<TableInfo>>), Error> {
    let mut pairs: Vec<(CIStr, Arc<TableInfo>)> = Vec::with_capacity(table_names.len());
    let ctx = with_refill_option(Ctx::background(), false);
    for n in table_names {
        for s in schemas {
            let tbl = match is.table_by_name(ctx, s, n).await {
                Ok(t) => t,
                Err(err) if tidb_infoschema::error::ErrTableNotExists.equal(&err) => continue,
                Err(err) => return Err(err),
            };
            let tbl_info = tbl.meta();
            if tbl_info.temp_table_type == TempTableLocal {
                continue;
            }
            pairs.push((s.clone(), Arc::clone(tbl_info)));
        }
    }
    pairs.sort_by(|(sa, ta), (sb, tb)| sa.l.cmp(&sb.l).then_with(|| ta.name.l.cmp(&tb.name.l)));
    let (schema_slice, table_slice) = pairs.into_iter().unzip();
    Ok((schema_slice, table_slice))
}

/// `listTablesForEachSchema` (`memtable_infoschema_extractor.go:717-741`).
// go: listTablesForEachSchema L2 (async schema_table_infos)
async fn list_tables_for_each_schema(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
    schemas: &[CIStr],
) -> Result<(Vec<CIStr>, Vec<Arc<TableInfo>>), Error> {
    let table_col = base.extractable_columns.table;
    let mut schema_slice = Vec::with_capacity(8);
    let mut table_slice = Vec::with_capacity(8);
    for s in schemas {
        let Some(tables) = is.schema_table_infos(Ctx::background(), s).await? else {
            continue;
        };
        let tables = base.filter_by_regexp(table_col, tables, |t| t.name.o.as_str());
        for t in tables {
            schema_slice.push(s.clone());
            table_slice.push(t);
        }
    }
    Ok((schema_slice, table_slice))
}

/// `findSchemasForTables` (`memtable_infoschema_extractor.go:746-795`).
// go: findSchemasForTables L1
fn find_schemas_for_tables(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
    table_slice: Vec<Arc<TableInfo>>,
) -> (Vec<CIStr>, Vec<Arc<TableInfo>>) {
    let (schemas, unspecified) = list_predicate_schemas(base, is);
    let mut pairs: Vec<(CIStr, Arc<TableInfo>)> = Vec::with_capacity(table_slice.len());
    for tbl in table_slice {
        let Some(db_info) = is.schema_by_id(tbl.dbid) else {
            tidb_base::log_warn!(
                "schema not found for table info",
                "tableID" => tbl.id,
                "dbID" => tbl.dbid,
            );
            continue;
        };
        if unspecified {
            pairs.push((db_info.name.clone(), tbl));
            continue;
        }
        if let Some(matched) = schemas.iter().find(|s| s.l == db_info.name.l) {
            pairs.push((matched.clone(), tbl));
        }
    }
    pairs.sort_by(|(sa, ta), (sb, tb)| sa.l.cmp(&sb.l).then_with(|| ta.name.l.cmp(&tb.name.l)));
    pairs.into_iter().unzip()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_model::{DBInfo, PartitionDefinition, PartitionInfo};
    use tidb_planner::core::memtable_infoschema_extractor::{
        InfoSchemaPartitionsExtractor, InfoSchemaTablesExtractor, TidbPartitionID, TidbTableID,
    };

    #[test]
    fn adjust_columns_projects_and_reorders() {
        let mk_col = |offset: isize, name: &str| {
            Arc::new(ColumnInfo {
                offset,
                name: CIStr::new(name),
                ..ColumnInfo::default()
            })
        };
        let c0 = mk_col(0, "a");
        let c1 = mk_col(1, "b");
        let c2 = mk_col(2, "c");
        let tbl = TableInfo {
            columns: Some(vec![Arc::clone(&c0), Arc::clone(&c1), Arc::clone(&c2)]),
            ..TableInfo::default()
        };
        let rows = vec![vec![new_int_datum(10), str_datum("x"), new_int_datum(30)]];

        let full = adjust_columns(
            &rows,
            &[Arc::clone(&c0), Arc::clone(&c1), Arc::clone(&c2)],
            &tbl,
        );
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].len(), 3);

        let proj = adjust_columns(&rows, &[Arc::clone(&c2), Arc::clone(&c0)], &tbl);
        assert_eq!(proj.len(), 1);
        assert_eq!(proj[0][0].get_int64(), 30);
        assert_eq!(proj[0][1].get_int64(), 10);
    }

    #[tokio::test]
    async fn list_schemas_and_tables_by_id_and_partition_id() {
        let t_norm = Arc::new(TableInfo {
            id: 301,
            dbid: 101,
            name: CIStr::new("t_norm"),
            state: StatePublic,
            ..TableInfo::default()
        });
        let t_local = Arc::new(TableInfo {
            id: 302,
            dbid: 101,
            name: CIStr::new("t_local"),
            state: StatePublic,
            temp_table_type: TempTableLocal,
            ..TableInfo::default()
        });
        let t_part = Arc::new(TableInfo {
            id: 303,
            dbid: 102,
            name: CIStr::new("t_part"),
            state: StatePublic,
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![PartitionDefinition {
                    id: 9001,
                    name: CIStr::new("p0"),
                    ..PartitionDefinition::default()
                }]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        });

        let mut db1 = DBInfo {
            id: 101,
            name: CIStr::new("db1"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db1.deprecated.tables = Some(vec![t_norm, t_local]);
        let mut db2 = DBInfo {
            id: 102,
            name: CIStr::new("db2"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db2.deprecated.tables = Some(vec![t_part]);

        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db2, db1], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        // By table_id: skips TempTableLocal (302) and invalid IDs, sorts by (schema.L, table.L).
        let mut ex_tbl = InfoSchemaTablesExtractor::new();
        ex_tbl.base.col_predicates.insert(
            TidbTableID.to_owned(),
            ["301", "302", "303", "not_a_num"]
                .into_iter()
                .map(str::to_owned)
                .collect::<BTreeSet<_>>(),
        );
        let (schemas, tables) = list_schemas_and_tables(&ex_tbl.base, &is).await.unwrap();
        assert_eq!(
            schemas.iter().map(|s| s.o.as_str()).collect::<Vec<_>>(),
            vec!["db1", "db2"]
        );
        assert_eq!(
            tables.iter().map(|t| t.name.o.as_str()).collect::<Vec<_>>(),
            vec!["t_norm", "t_part"]
        );

        // By partition_id: resolves owning table t_part (303) from partition 9001.
        let mut ex_part = InfoSchemaPartitionsExtractor::new();
        ex_part.base.col_predicates.insert(
            TidbPartitionID.to_owned(),
            ["9001".to_owned()].into_iter().collect::<BTreeSet<_>>(),
        );
        let (schemas, tables) = list_schemas_and_tables(&ex_part.base, &is).await.unwrap();
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].o, "db2");
        assert_eq!(tables[0].id, 303);
    }

    #[tokio::test]
    async fn retriever_batches_over_1024_rows() {
        let mut dbs = Vec::with_capacity(1100);
        for i in 0..1100i64 {
            dbs.push(DBInfo {
                id: 1000 + i,
                name: CIStr::new(&format!("batch_db_{i:04}")),
                state: StatePublic,
                ..DBInfo::default()
            });
        }
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(dbs, vec![], vec![], 1).await.unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        let tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableSchemata),
            )
            .await
            .unwrap();
        let meta = Arc::clone(tbl.meta());
        let cols = meta.columns.clone().unwrap();
        let mut ex = InfoSchemaSchemataExtractor::new();
        ex.base.cols_regexp.insert(
            "schema_name".to_owned(),
            vec![tidb_base::gostd::regexp::Regexp::compile(b"(?i)^batch_db_").unwrap()],
        );
        let mut r = MemTableRetriever::new(meta, cols, Some(Box::new(ex)), is, None, Vec::new());

        let b1 = r.retrieve().await.unwrap();
        assert_eq!(b1.len(), MAX_RETRIEVE_COUNT);
        let b2 = r.retrieve().await.unwrap();
        assert_eq!(b2.len(), 1100 - MAX_RETRIEVE_COUNT);
        let b3 = r.retrieve().await.unwrap();
        assert!(b3.is_empty());
    }
}
