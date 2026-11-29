//! Sentinel error helpers for mixed-cluster rolling upgrade metadata incompatibility
//! (D06.5 Part 2d, spec §2.4).
//!
//! All L2–L4 incompatibility refusals surface to MySQL clients with error code **`1105`
//! (`HY000`, `ErrUnknown`)** and an explicit versioned message instead of silently degrading to
//! `1146 Table doesn't exist` or dropping unknown fields.

use crate::errors::{self, Error, IntoErrCode, mysql_error_code, rfc_code_text};
use crate::mysql::ErrUnknown;

/// Release version tag included in all L2–L4 client-facing refusal messages.
pub const TIDB_RS_VERSION_LABEL: &str = "v8.5.8";

/// Maximum `TableInfo.version` supported by TiDB v8.5.8 (`model.TableInfoVersion5`).
pub const MAX_SUPPORTED_TABLE_INFO_VERSION: u16 = 5;

/// Core `mysql.*` system tables protected by Layer 4 (node-level refusal on metadata
/// incompatibility or missing/undecodable core schema). Unrelated `mysql.*` tables
/// remain Layer 3 table-isolated.
pub const CORE_SYSTABLE_NAMES: &[&str] = &[
    "global_variables",
    "tidb",
    "user",
    "db",
    "tables_priv",
    "columns_priv",
    "global_priv",
    "role_edges",
    "default_roles",
    "global_grants",
    "tidb_mdl_info",
];

/// Returns `true` if `db.table` is one of the Layer 4 core system tables under `mysql`.
pub fn is_core_systable(db: &str, table: &str) -> bool {
    if !db.eq_ignore_ascii_case("mysql") {
        return false;
    }
    let tbl_lower = table.to_ascii_lowercase();
    CORE_SYSTABLE_NAMES.contains(&tbl_lower.as_str())
}

const RFC_DIFF_PREFIX: &str = "incompatible-metadata:diff:";
const RFC_TABLE: &str = "incompatible-metadata:table";
const RFC_SYSTABLE: &str = "incompatible-metadata:systable";
const RFC_STRICT_JSON: &str = "incompatible-metadata:strict-json";

/// Incompatibility layer for L2–L4 metadata refusals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IncompatibleMetadataKind {
    /// L2: unknown DDL schema diff action type + incompatible or non-recoverable schema state.
    UnknownDiff,
    /// L3: per-table `TableInfo` incompatibility (`version > 5` or strict JSON non-zero unknown field).
    Table,
    /// L4: core system table incompatibility (`mysql.*` system/privilege/MDL table).
    SysTable,
}

/// Builds an L2 error for an unknown DDL `ActionType` (MySQL code `1105`).
pub fn unknown_schema_diff_err(action_type: i64) -> Error {
    let msg = format!(
        "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: \
         unknown schema diff type {action_type}"
    );
    errors::normalize(
        msg,
        [
            rfc_code_text(format!("{RFC_DIFF_PREFIX}{action_type}")),
            mysql_error_code(ErrUnknown.into_err_code()),
        ],
    )
}

/// Builds an L3 per-table incompatibility error (MySQL code `1105`).
pub fn incompatible_table_err(db: &str, table: &str, version: Option<u16>, detail: &str) -> Error {
    let msg = match version {
        Some(v) => format!(
            "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: \
             incompatible table metadata for {db}.{table} (version={v}): {detail}"
        ),
        None => format!(
            "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: \
             incompatible table metadata for {db}.{table}: {detail}"
        ),
    };
    errors::normalize(
        msg,
        [
            rfc_code_text(RFC_TABLE),
            mysql_error_code(ErrUnknown.into_err_code()),
        ],
    )
}

/// Builds an L4 core system table incompatibility error (MySQL code `1105`).
pub fn incompatible_systable_err(
    db: &str,
    table: &str,
    version: Option<u16>,
    detail: &str,
) -> Error {
    let msg = match version {
        Some(v) => format!(
            "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: \
             incompatible table metadata for {db}.{table} (version={v}): {detail}"
        ),
        None => format!(
            "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: \
             incompatible table metadata for {db}.{table}: {detail}"
        ),
    };
    errors::normalize(
        msg,
        [
            rfc_code_text(RFC_SYSTABLE),
            mysql_error_code(ErrUnknown.into_err_code()),
        ],
    )
}

/// Builds a node-level refusal error returned on statement admission while refused (MySQL `1105`).
pub fn node_refusal_err(kind: IncompatibleMetadataKind, detail: &str) -> Error {
    let rfc = match kind {
        IncompatibleMetadataKind::UnknownDiff => "incompatible-metadata:diff:node",
        IncompatibleMetadataKind::Table => RFC_TABLE,
        IncompatibleMetadataKind::SysTable => RFC_SYSTABLE,
    };
    let msg = if detail.starts_with("tidb-rs ") {
        detail.to_owned()
    } else {
        format!(
            "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: {detail}"
        )
    };
    errors::normalize(
        msg,
        [
            rfc_code_text(rfc),
            mysql_error_code(ErrUnknown.into_err_code()),
        ],
    )
}

/// Tags an internal strict JSON decoding failure (before DB/table context is attached) so upper
/// layers (`InfoSchemaV2`, `Builder`, `SysVarSync`, `PrivilegeSync`) can distinguish schema/JSON
/// metadata incompatibility from transient KV or RPC errors.
pub fn strict_json_decode_err(detail: &str) -> Error {
    let msg = format!(
        "tidb-rs {TIDB_RS_VERSION_LABEL} cannot read metadata written by a newer TiDB: {detail}"
    );
    errors::normalize(
        msg,
        [
            rfc_code_text(RFC_STRICT_JSON),
            mysql_error_code(ErrUnknown.into_err_code()),
        ],
    )
}

/// Returns `Some(kind)` if `err` (or any cause in its chain) represents an L2–L4 incompatible
/// metadata error.
pub fn incompatible_metadata_kind(err: &Error) -> Option<IncompatibleMetadataKind> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        let rfc = e.rfc_code();
        if rfc.starts_with(RFC_DIFF_PREFIX) {
            return Some(IncompatibleMetadataKind::UnknownDiff);
        }
        if rfc == RFC_SYSTABLE {
            return Some(IncompatibleMetadataKind::SysTable);
        }
        if rfc == RFC_TABLE {
            return Some(IncompatibleMetadataKind::Table);
        }
        cur = e.cause();
    }
    None
}

/// Returns `true` if `err` (or any cause in its chain) is an L2–L4 incompatible metadata error.
pub fn is_incompatible_metadata(err: &Error) -> bool {
    incompatible_metadata_kind(err).is_some()
}

/// Returns `true` if `err` (or any cause in its chain) was produced by strict JSON metadata decoding.
pub fn is_strict_json_metadata_error(err: &Error) -> bool {
    let mut cur = Some(err);
    while let Some(e) = cur {
        if e.rfc_code() == RFC_STRICT_JSON {
            return true;
        }
        cur = e.cause();
    }
    false
}

/// Returns `true` if `err` is any incompatible-metadata or strict-JSON sentinel mapped to `1105`.
pub fn is_incompatible_metadata_or_strict_json(err: &Error) -> bool {
    incompatible_metadata_kind(err).is_some() || is_strict_json_metadata_error(err)
}

/// If `err` is an unknown schema diff action sentinel, returns its numeric `ActionType`.
pub fn unknown_schema_diff_action(err: &Error) -> Option<i64> {
    let mut cur = Some(err);
    while let Some(e) = cur {
        let rfc = e.rfc_code();
        if let Some(rest) = rfc.strip_prefix(RFC_DIFF_PREFIX)
            && let Ok(n) = rest.parse::<i64>()
        {
            return Some(n);
        }
        cur = e.cause();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::terror;

    #[test]
    fn incompatible_metadata_errors_map_to_1105_hy000() {
        let diff_err = unknown_schema_diff_err(250);
        assert_eq!(
            incompatible_metadata_kind(&diff_err),
            Some(IncompatibleMetadataKind::UnknownDiff)
        );
        assert_eq!(unknown_schema_diff_action(&diff_err), Some(250));
        assert!(is_incompatible_metadata(&diff_err));
        let sql_err = terror::to_sql_error(&diff_err);
        assert_eq!(sql_err.code, 1105);
        assert_eq!(sql_err.state, "HY000");

        let tbl_err = incompatible_table_err("test", "t1", Some(6), "TableInfo version 6 > 5");
        assert_eq!(
            incompatible_metadata_kind(&tbl_err),
            Some(IncompatibleMetadataKind::Table)
        );
        let wrapped = errors::new("outer").wrap(tbl_err.clone());
        assert_eq!(
            incompatible_metadata_kind(&wrapped),
            Some(IncompatibleMetadataKind::Table)
        );
        assert_eq!(terror::to_sql_error(&tbl_err).code, 1105);

        let sys_err = incompatible_systable_err("mysql", "user", Some(6), "missing host");
        assert_eq!(
            incompatible_metadata_kind(&sys_err),
            Some(IncompatibleMetadataKind::SysTable)
        );
        assert_eq!(terror::to_sql_error(&sys_err).code, 1105);

        let strict_err = strict_json_decode_err("unknown non-zero field");
        assert!(is_strict_json_metadata_error(&strict_err));
        assert_eq!(incompatible_metadata_kind(&strict_err), None);
        assert_eq!(terror::to_sql_error(&strict_err).code, 1105);
    }
}
