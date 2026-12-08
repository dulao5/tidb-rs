//! go-file: pkg/infoschema/perfschema/init.go
//!
//! `PERFORMANCE_SCHEMA` virtual schema initialization (`perfschema.Init`, block D06.6).

use std::sync::Arc;

use tidb_base::mysql;
use tidb_model::{
    AnyValue, ColumnInfo, ColumnInfoVersion2, DBInfo, IndexColumn, IndexInfo, StatePublic,
    TableInfo, TableInfoVersion5,
};
use tidb_parser::gocharset;
use tidb_parser::model::{CIStr, IndexType};
use tidb_parser::types::FieldType;

use crate::autoid::PerformanceSchemaDBID;
use crate::metadef::PerformanceSchemaName;
use crate::perfschema::const_tables::{PERF_SCHEMA_TABLES, PerfTableDef};
use crate::perfschema::tables::{table_from_meta, table_id};

// go-part: Init
fn build_perf_table_info(def: &PerfTableDef, db_id: i64) -> TableInfo {
    let id = table_id(def.name).unwrap_or_else(|| {
        panic!(
            "get performance_schema table id failed, unknown system table `{}`",
            def.name
        )
    });
    let mut columns = Vec::with_capacity(def.cols.len());
    for (i, c) in def.cols.iter().enumerate() {
        let mut ft = FieldType::default();
        ft.set_type(c.tp);
        ft.set_flag(c.flag);
        ft.set_flen(c.flen);
        ft.set_decimal(c.decimal);
        if c.utf8mb4 {
            ft.set_charset(gocharset::CharsetUTF8MB4);
            ft.set_collate(gocharset::CollationUTF8MB4);
        } else {
            ft.set_charset(gocharset::CharsetBin);
            ft.set_collate(gocharset::CharsetBin);
        }
        if !c.elems.is_empty() {
            ft.set_elems(Some(
                c.elems.iter().map(|s| s.as_bytes().to_vec()).collect(),
            ));
        }
        let default_value = match c.default_val {
            Some(s) => AnyValue::Value(tidb_base::gostd::json::Value::String(s.to_owned())),
            None => AnyValue::default(),
        };
        columns.push(Arc::new(ColumnInfo {
            id: i as i64 + 1,
            name: CIStr::new(c.name),
            offset: i as isize,
            default_value,
            field_type: ft,
            state: StatePublic,
            version: ColumnInfoVersion2,
            ..ColumnInfo::default()
        }));
    }
    let indices = if def.indices.is_empty() {
        None
    } else {
        Some(
            def.indices
                .iter()
                .map(|idx| {
                    Arc::new(IndexInfo {
                        id: idx.id,
                        name: CIStr::new(idx.name),
                        columns: Some(
                            idx.cols
                                .iter()
                                .map(|ic| IndexColumn {
                                    name: CIStr::new(ic.name),
                                    offset: ic.offset,
                                    length: ic.length,
                                    ..IndexColumn::default()
                                })
                                .collect(),
                        ),
                        state: StatePublic,
                        tp: IndexType(idx.index_type),
                        unique: idx.unique,
                        primary: idx.primary,
                        ..IndexInfo::default()
                    })
                })
                .collect(),
        )
    };
    TableInfo {
        id,
        name: CIStr::new(def.name),
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        columns: Some(columns),
        indices,
        state: StatePublic,
        max_column_id: def.cols.len() as i64,
        max_index_id: def.indices.len() as i64,
        version: TableInfoVersion5,
        dbid: db_id,
        ..TableInfo::default()
    }
}

/// Init registers the `PERFORMANCE_SCHEMA` virtual tables (`perfschema.Init`).
// go: Init L2 (uses pre-built Go v8.5.8 TableInfo metadata from const_tables instead of runtime DDL BuildTableInfoFromAST)
pub fn init() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let db_id = PerformanceSchemaDBID;
        let tbls: Vec<Arc<TableInfo>> = PERF_SCHEMA_TABLES
            .iter()
            .map(|def| Arc::new(build_perf_table_info(def, db_id)))
            .collect();
        let mut db_info = DBInfo {
            id: db_id,
            name: PerformanceSchemaName.clone(),
            charset: mysql::DefaultCharset.to_owned(),
            collate: mysql::DefaultCollationName.to_owned(),
            ..DBInfo::default()
        };
        db_info.deprecated.tables = Some(tbls);
        crate::builder::register_virtual_table(db_info, table_from_meta);
    });
}
