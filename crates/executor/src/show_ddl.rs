//! go-file: pkg/ddl/executor.go
//!
//! Pure `TableInfo` predicate helper used by `SHOW CREATE TABLE` (`D12.12`,
//! `specs/D12.12-show/spec.md`).

use tidb_infoschema::tables::find_primary_index;
use tidb_model::TableInfo;

/// IsAutoRandomColumnID returns true if the given column ID belongs to an auto_random column.
// go: IsAutoRandomColumnID L1
pub fn is_auto_random_column_id(tbl_info: &TableInfo, col_id: i64) -> bool {
    if !tbl_info.contains_auto_random_bits() {
        return false;
    }
    if tbl_info.pk_is_handle {
        return tbl_info.get_pk_col_info().is_some_and(|c| c.id == col_id);
    } else if tbl_info.is_common_handle {
        let Some(pk) = find_primary_index(tbl_info) else {
            return false;
        };
        let Some(cols) = pk.columns.as_deref() else {
            return false;
        };
        let Some(first) = cols.first() else {
            return false;
        };
        let Some(tbl_cols) = tbl_info.columns.as_deref() else {
            return false;
        };
        return tbl_cols
            .get(first.offset as usize)
            .is_some_and(|c| c.id == col_id);
    }
    false
}
