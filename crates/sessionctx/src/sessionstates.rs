//! go-file: pkg/sessionctx/sessionstates/session_states.go
//!
//! `sessionstates`: the session states carried across a session migration (`SHOW
//! SESSION_STATES` / `SET SESSION_STATES`). `session_token.go` (signed session tokens)
//! belongs to D04.1 (`tidb-privilege`). JSON decoding of `SessionStates` is implemented here
//! using `tidb_base::gostd::json::Decoder` so `SET SESSION_STATES` matches Go's
//! `encoding/json` (`UseNumber()` exact 64-bit integers, base64 `[]byte`, kebab-case tags, and
//! `Datum` / `FieldType` / `SQLWarn` / `IndexInfo` unmarshalers).

use std::collections::{BTreeMap, HashMap, HashSet};

use tidb_base::blocked::blocked;
use tidb_base::contextutil::SQLWarn;
use tidb_base::gostd::json::{self, DecodeError, Decoder, Raw};
use tidb_base::{Error, errors};
use tidb_model::IndexInfo;
use tidb_types::datum::Datum;
use tidb_types::etc::FieldType;

/// Placeholder stored in `SessionVars.state.prepared_stmts` when `SET SESSION_STATES`
/// encounters a prepared write or not-yet-ported statement (`1836`, `1290`, or `blocked-by:*`).
///
/// Keeping the original `stmt_id` with an explicit deferred error prevents a single DML prepared
/// statement on the primary Go TiDB from poisoning restoration of all read-only prepared
/// statements on the read-only shadow connection, while guaranteeing any attempted execution
/// fails loudly with `deferred_err`.
#[derive(Clone, Debug)]
pub struct TombstonePreparedStmt {
    pub stmt_id: u32,
    pub sql: String,
    pub deferred_err: Error,
}

/// PreparedStmtInfo contains the information about prepared statements, both text and
/// binary protocols.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PreparedStmtInfo {
    /// `json:"name,omitempty"`
    pub name: String,
    /// `json:"text"`
    pub stmt_text: String,
    /// `json:"db,omitempty"`
    pub stmt_db: String,
    /// `json:"types,omitempty"`
    pub param_types: Vec<u8>,
}

/// QueryInfo represents the information of last executed query. It's used to expose
/// information for test purpose.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryInfo {
    /// `json:"txn_scope"`
    pub txn_scope: String,
    /// `json:"start_ts"`
    pub start_ts: u64,
    /// `json:"for_update_ts"`
    pub for_update_ts: u64,
    /// `json:"ru_consumption"`
    pub ru_consumption: f64,
    /// `json:"error,omitempty"`
    pub err_msg: String,
}

/// LastDDLInfo represents the information of last executed DDL. It's used to expose
/// information for test purpose.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LastDDLInfo {
    /// `json:"query"`
    pub query: String,
    /// `json:"seq_num"`
    pub seq_num: u64,
}

/// `HypoIndexes` of `SessionVars`: db → table → index name → index.
pub type HypoIndexes = HashMap<String, HashMap<String, HashMap<String, IndexInfo>>>;
/// `HypoTiFlashReplicas` of `SessionVars`: db → table set.
pub type HypoTiFlashReplicas = HashMap<String, HashSet<String>>;

/// SessionStates contains all the states in the session that should be migrated when the
/// session is migrated to another server. It is shown by `show session_states` and
/// recovered by `set session_states`.
/// Go's nil maps / pointers are `None`; map iteration order is not observable here.
#[derive(Clone, Debug, Default)]
pub struct SessionStates {
    /// `json:"user-var-values,omitempty"`
    pub user_vars: Option<HashMap<String, Datum>>,
    /// `json:"user-var-types,omitempty"`
    pub user_var_types: Option<HashMap<String, FieldType>>,
    /// `json:"sys-vars,omitempty"`
    pub system_vars: Option<HashMap<String, String>>,
    /// `json:"prepared-stmts,omitempty"`
    pub prepared_stmts: Option<HashMap<u32, PreparedStmtInfo>>,
    /// `json:"prepared-stmt-id,omitempty"`
    pub prepared_stmt_id: u32,
    /// `json:"status,omitempty"`
    pub status: u32,
    /// `json:"current-db,omitempty"`
    pub current_db: String,
    /// `json:"txn-info,omitempty"`
    pub last_txn_info: String,
    /// `json:"query-info,omitempty"`
    pub last_query_info: Option<QueryInfo>,
    /// `json:"ddl-info,omitempty"`
    pub last_ddl_info: Option<LastDDLInfo>,
    /// `json:"found-rows,omitempty"`
    pub last_found_rows: u64,
    /// `json:"in-plan-cache,omitempty"`
    pub found_in_plan_cache: bool,
    /// `json:"in-binding,omitempty"`
    pub found_in_binding: bool,
    /// `json:"seq-values,omitempty"`
    pub sequence_latest_values: Option<HashMap<i64, i64>>,
    /// `json:"affected-rows,omitempty"`
    pub last_affected_rows: i64,
    /// `json:"last-insert-id,omitempty"`
    pub last_insert_id: u64,
    /// `json:"warnings,omitempty"`
    pub warnings: Vec<SQLWarn>,
    /// Define it as string to avoid cycle import. `json:"bindings,omitempty"`
    pub bindings: String,
    /// `json:"rs-group,omitempty"`
    pub resource_group_name: String,
    /// `json:"hypo-indexes,omitempty"`
    pub hypo_indexes: Option<HypoIndexes>,
    /// `json:"hypo-tiflash-replicas,omitempty"`
    pub hypo_tiflash_replicas: Option<HypoTiFlashReplicas>,
}

const SESSION_STATES_FIELDS: &[&str] = &[
    "user-var-values",
    "user-var-types",
    "sys-vars",
    "prepared-stmts",
    "prepared-stmt-id",
    "status",
    "current-db",
    "txn-info",
    "query-info",
    "ddl-info",
    "found-rows",
    "in-plan-cache",
    "in-binding",
    "seq-values",
    "affected-rows",
    "last-insert-id",
    "warnings",
    "bindings",
    "rs-group",
    "hypo-indexes",
    "hypo-tiflash-replicas",
];

const PREPARED_STMT_INFO_FIELDS: &[&str] = &["name", "text", "db", "types"];
const QUERY_INFO_FIELDS: &[&str] = &[
    "txn_scope",
    "start_ts",
    "for_update_ts",
    "ru_consumption",
    "error",
];
const LAST_DDL_INFO_FIELDS: &[&str] = &["query", "seq_num"];

impl SessionStates {
    /// Decodes a Go `SHOW SESSION_STATES` JSON payload into `self` with exact 64-bit integer
    /// precision (matching Go `json.NewDecoder(...).UseNumber().Decode(&sessionStates)`).
    // glue: Go encoding/json.Decoder.Decode(&SessionStates) for SET SESSION_STATES
    pub fn unmarshal_json(&mut self, data: &[u8]) -> Result<(), Error> {
        let raw = json::unmarshal_raw(data).map_err(errors::new)?;
        let mut out = SessionStates::default();
        let mut d = Decoder::with_source(data);

        let mut user_vars_bt: Option<BTreeMap<String, Option<Datum>>> = None;
        let mut user_var_types_bt: Option<BTreeMap<String, Option<FieldType>>> = None;
        let mut system_vars_bt: Option<BTreeMap<String, String>> = None;
        let mut prepared_stmts_bt: Option<BTreeMap<u32, Option<PreparedStmtInfo>>> = None;
        let mut prepared_stmt_id = 0u64;
        let mut status = 0u64;
        let mut seq_values_bt: Option<BTreeMap<i64, i64>> = None;
        let mut warnings_opt: Option<Vec<Option<SQLWarn>>> = None;
        type RawHypoTableIndexes = BTreeMap<String, Option<IndexInfo>>;
        type RawHypoDbIndexes = BTreeMap<String, Option<RawHypoTableIndexes>>;
        let mut hypo_indexes_bt: Option<BTreeMap<String, Option<RawHypoDbIndexes>>> = None;
        let mut hypo_tiflash_bt: Option<BTreeMap<String, Option<BTreeMap<String, ()>>>> = None;

        d.object(
            &raw,
            "SessionStates",
            "sessionstates.SessionStates",
            SESSION_STATES_FIELDS,
            |d, idx, v| match idx {
                0 => {
                    d.map(
                        v,
                        &mut user_vars_bt,
                        "map[string]*types.Datum",
                        |_, k| Some(k.to_owned()),
                        |d, val, dst| {
                            if matches!(val, Raw::Null) {
                                *dst = None;
                                return;
                            }
                            let mut bytes = None;
                            d.raw_message(val, &mut bytes);
                            let mut datum = Datum::default();
                            if let Err(err) =
                                datum.unmarshal_json(bytes.as_deref().unwrap_or(b"null"))
                            {
                                d.fail(DecodeError::Other(err.to_string()));
                            } else {
                                *dst = Some(datum);
                            }
                        },
                    );
                }
                1 => {
                    d.map(
                        v,
                        &mut user_var_types_bt,
                        "map[string]*types.FieldType",
                        |_, k| Some(k.to_owned()),
                        |d, val, dst| {
                            if matches!(val, Raw::Null) {
                                *dst = None;
                                return;
                            }
                            let mut ft = FieldType::default();
                            if let Err(err) = ft.decode_json(val) {
                                d.fail(err);
                            } else {
                                *dst = Some(ft);
                            }
                        },
                    );
                }
                2 => {
                    d.map(
                        v,
                        &mut system_vars_bt,
                        "map[string]string",
                        |_, k| Some(k.to_owned()),
                        |d, val, dst| d.string(val, dst),
                    );
                }
                3 => {
                    d.map(
                        v,
                        &mut prepared_stmts_bt,
                        "map[uint32]*sessionstates.PreparedStmtInfo",
                        |d, k| {
                            d.int_key(k, 0, i64::from(u32::MAX), "uint32")
                                .map(|n| n as u32)
                        },
                        |d, val, dst| {
                            if matches!(val, Raw::Null) {
                                *dst = None;
                                return;
                            }
                            let mut info = PreparedStmtInfo::default();
                            let mut types_opt: Option<Vec<u8>> = None;
                            d.object(
                                val,
                                "PreparedStmtInfo",
                                "sessionstates.PreparedStmtInfo",
                                PREPARED_STMT_INFO_FIELDS,
                                |d, fidx, fv| match fidx {
                                    0 => d.string(fv, &mut info.name),
                                    1 => d.string(fv, &mut info.stmt_text),
                                    2 => d.string(fv, &mut info.stmt_db),
                                    3 => d.bytes(fv, &mut types_opt, "[]uint8", "uint8"),
                                    _ => {}
                                },
                            );
                            info.param_types = types_opt.unwrap_or_default();
                            *dst = Some(info);
                        },
                    );
                }
                4 => d.uint(v, &mut prepared_stmt_id, u64::from(u32::MAX), "uint32"),
                5 => d.uint(v, &mut status, u64::from(u32::MAX), "uint32"),
                6 => d.string(v, &mut out.current_db),
                7 => d.string(v, &mut out.last_txn_info),
                8 => {
                    if matches!(v, Raw::Null) {
                        out.last_query_info = None;
                    } else {
                        let qi = out.last_query_info.get_or_insert_with(QueryInfo::default);
                        d.object(
                            v,
                            "QueryInfo",
                            "sessionstates.QueryInfo",
                            QUERY_INFO_FIELDS,
                            |d, fidx, fv| match fidx {
                                0 => d.string(fv, &mut qi.txn_scope),
                                1 => d.uint(fv, &mut qi.start_ts, u64::MAX, "uint64"),
                                2 => d.uint(fv, &mut qi.for_update_ts, u64::MAX, "uint64"),
                                3 => d.float64(fv, &mut qi.ru_consumption),
                                4 => d.string(fv, &mut qi.err_msg),
                                _ => {}
                            },
                        );
                    }
                }
                9 => {
                    if matches!(v, Raw::Null) {
                        out.last_ddl_info = None;
                    } else {
                        let di = out.last_ddl_info.get_or_insert_with(LastDDLInfo::default);
                        d.object(
                            v,
                            "LastDDLInfo",
                            "sessionstates.LastDDLInfo",
                            LAST_DDL_INFO_FIELDS,
                            |d, fidx, fv| match fidx {
                                0 => d.string(fv, &mut di.query),
                                1 => d.uint(fv, &mut di.seq_num, u64::MAX, "uint64"),
                                _ => {}
                            },
                        );
                    }
                }
                10 => d.uint(v, &mut out.last_found_rows, u64::MAX, "uint64"),
                11 => d.bool(v, &mut out.found_in_plan_cache),
                12 => d.bool(v, &mut out.found_in_binding),
                13 => {
                    d.map(
                        v,
                        &mut seq_values_bt,
                        "map[int64]int64",
                        |d, k| d.int_key(k, i64::MIN, i64::MAX, "int64"),
                        |d, val, dst| d.int(val, dst, i64::MIN, i64::MAX, "int64"),
                    );
                }
                14 => d.int(v, &mut out.last_affected_rows, i64::MIN, i64::MAX, "int64"),
                15 => d.uint(v, &mut out.last_insert_id, u64::MAX, "uint64"),
                16 => {
                    d.slice(
                        v,
                        &mut warnings_opt,
                        "[]contextutil.SQLWarn",
                        |d, elem, slot| {
                            let mut bytes = None;
                            d.raw_message(elem, &mut bytes);
                            let mut w = SQLWarn {
                                level: std::borrow::Cow::Borrowed(
                                    tidb_base::contextutil::WarnLevelWarning,
                                ),
                                err: Error::default(),
                            };
                            if let Err(err) = w.unmarshal_json(bytes.as_deref().unwrap_or(b"null"))
                            {
                                d.fail(DecodeError::Other(err.to_string()));
                            } else {
                                *slot = Some(w);
                            }
                        },
                    );
                }
                17 => d.string(v, &mut out.bindings),
                18 => d.string(v, &mut out.resource_group_name),
                19 => {
                    d.map(
                        v,
                        &mut hypo_indexes_bt,
                        "map[string]map[string]map[string]*model.IndexInfo",
                        |_, k| Some(k.to_owned()),
                        |d, db_val, db_dst| {
                            d.map(
                                db_val,
                                db_dst,
                                "map[string]map[string]*model.IndexInfo",
                                |_, k| Some(k.to_owned()),
                                |d, tbl_val, tbl_dst| {
                                    d.map(
                                        tbl_val,
                                        tbl_dst,
                                        "map[string]*model.IndexInfo",
                                        |_, k| Some(k.to_owned()),
                                        |d, idx_val, idx_dst| {
                                            if matches!(idx_val, Raw::Null) {
                                                *idx_dst = None;
                                                return;
                                            }
                                            let mut idx_info = IndexInfo::default();
                                            idx_info.decode_json(d, idx_val);
                                            *idx_dst = Some(idx_info);
                                        },
                                    );
                                },
                            );
                        },
                    );
                }
                20 => {
                    d.map(
                        v,
                        &mut hypo_tiflash_bt,
                        "map[string]map[string]struct{}",
                        |_, k| Some(k.to_owned()),
                        |d, db_val, db_dst| {
                            d.map(
                                db_val,
                                db_dst,
                                "map[string]struct{}",
                                |_, k| Some(k.to_owned()),
                                |d, empty_val, _| {
                                    if !matches!(empty_val, Raw::Null | Raw::Object(_, _)) {
                                        d.save_type_error(empty_val.kind(), "struct{}");
                                    }
                                },
                            );
                        },
                    );
                }
                _ => {}
            },
        );
        d.finish().map_err(|e| errors::new(e.to_string()))?;

        out.prepared_stmt_id = prepared_stmt_id as u32;
        out.status = status as u32;
        out.user_vars = user_vars_bt.map(|m| {
            m.into_iter()
                .filter_map(|(k, v)| v.map(|d| (k, d)))
                .collect()
        });
        out.user_var_types = user_var_types_bt.map(|m| {
            m.into_iter()
                .filter_map(|(k, v)| v.map(|ft| (k, ft)))
                .collect()
        });
        out.system_vars = system_vars_bt.map(|m| m.into_iter().collect());
        out.prepared_stmts = prepared_stmts_bt.map(|m| {
            m.into_iter()
                .filter_map(|(k, v)| v.map(|p| (k, p)))
                .collect()
        });
        out.sequence_latest_values = seq_values_bt.map(|m| m.into_iter().collect());
        out.warnings = warnings_opt
            .unwrap_or_default()
            .into_iter()
            .flatten()
            .collect();
        out.hypo_indexes = hypo_indexes_bt.map(|dbs| {
            dbs.into_iter()
                .filter_map(|(db, tbls)| {
                    tbls.map(|tm| {
                        let tbl_map = tm
                            .into_iter()
                            .filter_map(|(tbl, idxs)| {
                                idxs.map(|im| {
                                    let idx_map = im
                                        .into_iter()
                                        .filter_map(|(name, idx)| idx.map(|i| (name, i)))
                                        .collect();
                                    (tbl, idx_map)
                                })
                            })
                            .collect();
                        (db, tbl_map)
                    })
                })
                .collect()
        });
        out.hypo_tiflash_replicas = hypo_tiflash_bt.map(|dbs| {
            dbs.into_iter()
                .filter_map(|(db, tbls)| {
                    tbls.map(|tm| (db, tm.into_keys().collect::<HashSet<String>>()))
                })
                .collect()
        });

        *self = out;
        Ok(())
    }
}

/// Validates `SessionStates.bindings` per Go `pkg/bindinfo/session_handle.go:138-151` and the
/// D13.2 boundary: empty string, `null`, or empty JSON array `[]` are valid no-ops; any non-empty
/// session binding array returns `1235 blocked-by:D13.2` rather than silently discarding bindings.
// glue: D13.2 Rule 3 boundary for SessionStates.bindings (Go sessionBindingHandle.DecodeSessionStates)
pub fn check_session_bindings_for_decode(bindings: &str) -> Result<(), Error> {
    if bindings.is_empty() {
        return Ok(());
    }
    let raw = json::unmarshal_raw(bindings.as_bytes()).map_err(errors::new)?;
    match &raw {
        Raw::Null => Ok(()),
        Raw::Array(elems, _) if elems.is_empty() => Ok(()),
        Raw::Array(_, _) => {
            // glue: blocked-by:D13.2 (session SQL bindings in SET SESSION_STATES)
            Err(blocked(
                "D13.2",
                "session SQL bindings in SET SESSION_STATES",
            ))
        }
        other => Err(errors::new(format!(
            "json: cannot unmarshal {} into Go value of type []map[string]interface {{}}",
            other.kind()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::blocked::blocked_by;
    use tidb_base::mysql;
    use tidb_types::datum::KindInt64;

    #[test]
    fn unmarshal_go_session_states_full_payload_preserves_64bit_ints_and_types() {
        // Real Go `SHOW SESSION_STATES` JSON structure across all field kinds.
        let payload = r#"{
            "user-var-values": {
                "x": {"k": 1, "i": 9007199254740993},
                "s": {"k": 5, "b": "aGVsbG8=", "collation": "utf8mb4_bin"}
            },
            "user-var-types": {
                "x": {"Tp": 8, "Flag": 128, "Flen": 20, "Decimal": 0, "Charset": "binary", "Collate": "binary", "Elems": null, "ElemsIsBinaryLit": null, "Array": false}
            },
            "sys-vars": {
                "autocommit": "1",
                "sql_mode": "STRICT_TRANS_TABLES"
            },
            "prepared-stmts": {
                "7": {"text": "SELECT ? + 1", "db": "sbtest", "types": "CAA="},
                "9": {"name": "ps1", "text": "SELECT 42", "db": "test"}
            },
            "prepared-stmt-id": 9,
            "status": 2,
            "current-db": "sbtest",
            "txn-info": "{\"txn_scope\":\"global\"}",
            "query-info": {
                "txn_scope": "global",
                "start_ts": 450000000000000123,
                "for_update_ts": 450000000000000456,
                "ru_consumption": 1.25,
                "error": "warn-msg"
            },
            "ddl-info": {
                "query": "CREATE TABLE t (a INT)",
                "seq_num": 42
            },
            "found-rows": 123456789012345,
            "in-plan-cache": true,
            "in-binding": false,
            "seq-values": {"100": -55, "200": 9007199254740995},
            "affected-rows": -1,
            "last-insert-id": 18446744073709551610,
            "warnings": [
                {"level": "Warning", "msg": "truncated value"}
            ],
            "bindings": "[]",
            "rs-group": "default",
            "hypo-tiflash-replicas": {"sbtest": {"sbtest1": {}}}
        }"#;

        let mut st = SessionStates::default();
        st.unmarshal_json(payload.as_bytes()).unwrap();

        let uvars = st.user_vars.as_ref().unwrap();
        assert_eq!(uvars["x"].kind(), KindInt64);
        assert_eq!(uvars["x"].get_int64(), 9007199254740993);
        assert_eq!(uvars["s"].get_bytes(), b"hello");

        let utypes = st.user_var_types.as_ref().unwrap();
        assert_eq!(utypes["x"].get_type(), mysql::TypeLonglong);

        let sys = st.system_vars.as_ref().unwrap();
        assert_eq!(sys["autocommit"], "1");
        assert_eq!(sys["sql_mode"], "STRICT_TRANS_TABLES");

        let pstmts = st.prepared_stmts.as_ref().unwrap();
        assert_eq!(pstmts[&7].stmt_text, "SELECT ? + 1");
        assert_eq!(pstmts[&7].stmt_db, "sbtest");
        assert_eq!(pstmts[&7].param_types, vec![0x08, 0x00]);
        assert_eq!(pstmts[&9].name, "ps1");

        assert_eq!(st.prepared_stmt_id, 9);
        assert_eq!(st.status, 2);
        assert_eq!(st.current_db, "sbtest");
        let qi = st.last_query_info.as_ref().unwrap();
        assert_eq!(qi.start_ts, 450000000000000123);
        assert_eq!(qi.for_update_ts, 450000000000000456);
        assert_eq!(qi.err_msg, "warn-msg");
        assert_eq!(st.last_ddl_info.as_ref().unwrap().seq_num, 42);
        assert_eq!(st.last_found_rows, 123456789012345);
        assert!(st.found_in_plan_cache);
        assert_eq!(st.sequence_latest_values.as_ref().unwrap()[&100], -55);
        assert_eq!(
            st.sequence_latest_values.as_ref().unwrap()[&200],
            9007199254740995
        );
        assert_eq!(st.last_affected_rows, -1);
        assert_eq!(st.last_insert_id, 18446744073709551610);
        assert_eq!(st.warnings.len(), 1);
        assert_eq!(st.warnings[0].level.as_ref(), "Warning");
        assert_eq!(st.resource_group_name, "default");
        assert!(st.hypo_tiflash_replicas.as_ref().unwrap()["sbtest"].contains("sbtest1"));
    }

    #[test]
    fn bindings_check_allows_empty_and_blocks_non_empty_with_d13_2() {
        check_session_bindings_for_decode("").unwrap();
        check_session_bindings_for_decode("null").unwrap();
        check_session_bindings_for_decode("[]").unwrap();

        let err = check_session_bindings_for_decode(
            r#"[{"OriginalSQL":"select 1","BindSQL":"select 1"}]"#,
        )
        .unwrap_err();
        assert_eq!(blocked_by(&err), Some("D13.2"));

        assert!(check_session_bindings_for_decode("{not-an-array}").is_err());
    }
}
