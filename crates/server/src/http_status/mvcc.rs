//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! HTTP status-port MVCC debugger handlers (`/mvcc/key/{db}/{table}[/{handle}]`,
//! `/mvcc/txn/{startTS}/{db}/{table}`, `/mvcc/hex/{hexKey}`,
//! `/mvcc/index/{db}/{table}/{index}[/{handle}]`, block `D03.2` S2b,
//! `specs/D03.2-http-status/spec.md` §5.5 & §6.1).

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;
use tidb_base::{Error, errors};
use tidb_kv::key::{Handle, IntHandle};
use tidb_model::TableInfo;
use tidb_parser::types::FieldType;
use tidb_tablecodec::tablecodec::{
    decode_row_to_datum_map, encode_record_key, encode_row_key_with_handle, encode_table_prefix,
};

use super::tikv_tool::{MvccInfoJson, MvccKVJson, TikvHandlerTool, encode_upper_hex};
use super::util::{HttpResponse, write_data, write_error};
use super::value::{QueryValues, parse_int_base0_go, parse_query};

/// Operation for getting MVCC info by hex key (`tikv_handler.go:232`).
pub const OP_MVCC_GET_BY_HEX: &str = "hex";
/// Operation for getting MVCC info by table key (`tikv_handler.go:234`).
pub const OP_MVCC_GET_BY_KEY: &str = "key";
/// Operation for getting MVCC info by index key (`tikv_handler.go:236`).
pub const OP_MVCC_GET_BY_IDX: &str = "idx";
/// Operation for getting MVCC info by txn start_ts (`tikv_handler.go:238`).
pub const OP_MVCC_GET_BY_TXN: &str = "txn";

/// Route parameters parsed from `/mvcc/...` paths.
#[derive(Clone, Debug)]
pub enum MvccParams<'a> {
    Hex {
        hex_key: &'a str,
    },
    Key {
        db: &'a str,
        table: &'a str,
        handle: Option<&'a str>,
    },
    Idx {
        db: &'a str,
        table: &'a str,
        index: &'a str,
        handle: Option<&'a str>,
    },
    Txn {
        start_ts: &'a str,
        db: &'a str,
        table: &'a str,
    },
}

/// Go `map[string]any` returned when `?decode=` is non-empty and at least one version decoded
/// (`tikv_handler.go:1668-1676`). Keys are ordered alphabetically to match Go `encoding/json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct DecodedMvccResponse {
    data: BTreeMap<String, BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    decode_error: Option<String>,
    info: MvccInfoJson,
    key: String,
}

/// Go `tikvhandler.MvccTxnHandler` (`tikv_handler.go:220-228`).
pub struct MvccTxnHandler {
    tool: TikvHandlerTool,
    op: &'static str,
}

/// Go `tikvhandler.NewMvccTxnHandler` (`tikv_handler.go:226-228`).
// go: NewMvccTxnHandler L1
pub fn new_mvcc_txn_handler(tool: TikvHandlerTool, op: &'static str) -> MvccTxnHandler {
    MvccTxnHandler { tool, op }
}

impl MvccTxnHandler {
    /// Go `MvccTxnHandler.ServeHTTP` (`tikv_handler.go:1557-1588`).
    // go: MvccTxnHandler.ServeHTTP L1
    pub async fn serve_http(
        &self,
        params: MvccParams<'_>,
        raw_query: Option<&str>,
    ) -> HttpResponse {
        match (self.op, params) {
            (OP_MVCC_GET_BY_HEX, MvccParams::Hex { hex_key }) => {
                match self.tool.handle_mvcc_get_by_hex(hex_key).await {
                    Ok(kv) => write_data(&MvccKVJson::from(&kv)),
                    Err(err) => write_error(&err.to_string()),
                }
            }
            (
                OP_MVCC_GET_BY_IDX,
                MvccParams::Idx {
                    db,
                    table,
                    index,
                    handle,
                },
            ) => {
                let values = match parse_query(raw_query.unwrap_or(""), true) {
                    Ok(v) => v,
                    Err(err) => return write_error(&err.to_string()),
                };
                match self
                    .handle_mvcc_get_by_idx(db, table, index, handle, &values)
                    .await
                {
                    Ok(kvs) => write_data(&kvs),
                    Err(err) => write_error(&err.to_string()),
                }
            }
            (OP_MVCC_GET_BY_KEY, MvccParams::Key { db, table, handle }) => {
                let values = match parse_query(raw_query.unwrap_or(""), true) {
                    Ok(v) => v,
                    Err(err) => return write_error(&err.to_string()),
                };
                self.handle_mvcc_get_by_key(db, table, handle, &values)
                    .await
            }
            (
                OP_MVCC_GET_BY_TXN,
                MvccParams::Txn {
                    start_ts,
                    db,
                    table,
                },
            ) => match self.handle_mvcc_get_by_txn(start_ts, db, table).await {
                Ok(kv_opt) => write_data(&kv_opt),
                Err(err) => write_error(&err.to_string()),
            },
            _ => write_error("Operation not supported. not supported"),
        }
    }

    /// Go `MvccTxnHandler.handleMvccGetByIdx` (`tikv_handler.go:1591-1619`).
    // go: MvccTxnHandler.handleMvccGetByIdx L1
    async fn handle_mvcc_get_by_idx(
        &self,
        db_name: &str,
        table_name: &str,
        index_name: &str,
        handle_param: Option<&str>,
        values: &QueryValues,
    ) -> Result<Vec<MvccKVJson>, Error> {
        let t = self.tool.get_table(db_name, table_name).await?;
        let handle = self.tool.get_handle(t.as_ref(), handle_param, values)?;

        let cols = t.meta().cols();
        let mut idx_cols = Vec::new();
        let mut found_idx = None;
        for v in t.indices() {
            if v.meta().name.o.eq_ignore_ascii_case(index_name) {
                for c in v.meta().columns.as_deref().unwrap_or(&[]) {
                    if let Some(col) = cols
                        .get(c.offset as usize)
                        .and_then(|o| o.map(std::sync::Arc::as_ref))
                    {
                        idx_cols.push(col);
                    }
                }
                found_idx = Some(v);
                break;
            }
        }
        let Some(idx) = found_idx else {
            return Err(errors::new(format!(
                "Index {index_name} not found! not found"
            )));
        };
        let kvs = self
            .tool
            .get_mvcc_by_idx_value(idx, values, &idx_cols, Some(&handle))
            .await?;
        Ok(kvs.iter().map(MvccKVJson::from).collect())
    }

    /// Go `MvccTxnHandler.handleMvccGetByKey` (`tikv_handler.go:1621-1681`).
    // go: MvccTxnHandler.handleMvccGetByKey L1
    async fn handle_mvcc_get_by_key(
        &self,
        db_name: &str,
        table_name: &str,
        handle_param: Option<&str>,
        values: &QueryValues,
    ) -> HttpResponse {
        let tb = match self.tool.get_table(db_name, table_name).await {
            Ok(t) => t,
            Err(err) => return write_error(&err.to_string()),
        };
        let handle = match self.tool.get_handle(tb.as_ref(), handle_param, values) {
            Ok(h) => h,
            Err(err) => return write_error(&err.to_string()),
        };

        let encoded_key = encode_record_key(tb.record_prefix(), &handle);
        let Some(mvcc) = self.tool.store().mvcc_storage() else {
            return write_error("storage does not expose MvccStorage");
        };
        let data = match mvcc.get_mvcc_by_encoded_key(&encoded_key).await {
            Ok(d) => d,
            Err(err) => return write_error(&err.to_string()),
        };
        let region_id = match self.tool.get_region_id_by_key(&encoded_key).await {
            Ok(id) => id,
            Err(err) => return write_error(&err.to_string()),
        };
        let key_hex = encode_upper_hex(&encoded_key);
        let resp = MvccKVJson {
            key: key_hex.clone(),
            region_id,
            value: (&data).into(),
        };

        let decode_param = values
            .get("decode")
            .and_then(|o| o.as_deref())
            .and_then(|vs| vs.first())
            .map(String::as_str)
            .unwrap_or("");
        if decode_param.is_empty() {
            return write_data(&resp);
        }

        let mut col_map: HashMap<i64, FieldType> = HashMap::new();
        for col in tb.meta().columns.as_deref().unwrap_or(&[]) {
            col_map.insert(col.id, col.field_type.clone());
        }

        if let Some(info) = data.info.as_ref() {
            let mut datas: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
            let mut last_err: Option<Error> = None;
            for w in &info.writes {
                if !w.short_value.is_empty() {
                    let (row, err) = Self::decode_mvcc_data(&w.short_value, &col_map, tb.meta());
                    datas.insert(w.start_ts.to_string(), row);
                    last_err = err;
                }
            }
            for v in &info.values {
                if !v.value.is_empty() {
                    let (row, err) = Self::decode_mvcc_data(&v.value, &col_map, tb.meta());
                    datas.insert(v.start_ts.to_string(), row);
                    last_err = err;
                }
            }
            if !datas.is_empty() {
                let re = DecodedMvccResponse {
                    data: datas,
                    decode_error: last_err.map(|e| e.to_string()),
                    info: MvccInfoJson::from(info),
                    key: key_hex,
                };
                return write_data(&re);
            }
        }

        write_data(&resp)
    }

    /// Go `MvccTxnHandler.decodeMvccData` (`tikv_handler.go:1683-1696`).
    // go: MvccTxnHandler.decodeMvccData L1
    fn decode_mvcc_data(
        bs: &[u8],
        col_map: &HashMap<i64, FieldType>,
        tb: &TableInfo,
    ) -> (BTreeMap<String, String>, Option<Error>) {
        let utc = tidb_base::gostd::time::utc();
        let (rs, mut err) = match decode_row_to_datum_map(bs, col_map, Some(&utc)) {
            Ok(m) => (m, None),
            Err(e) => (HashMap::new(), Some(e)),
        };
        let mut record = BTreeMap::new();
        for col in tb.columns.as_deref().unwrap_or(&[]) {
            if let Some(c) = rs.get(&col.id) {
                let val = if c.is_null() {
                    "nil".to_owned()
                } else {
                    match c.to_string() {
                        Ok(bytes) => {
                            // Match Go `data, err = c.ToString()` (`tikv_handler.go:1690`).
                            err = None;
                            String::from_utf8_lossy(&bytes).into_owned()
                        }
                        Err(e) => {
                            err = Some(e);
                            String::new()
                        }
                    }
                };
                record.insert(col.name.o.clone(), val);
            }
        }
        (record, err)
    }

    /// Go `MvccTxnHandler.handleMvccGetByTxn` (`tikv_handler.go:1698-1710`).
    // go: MvccTxnHandler.handleMvccGetByTxn L1
    async fn handle_mvcc_get_by_txn(
        &self,
        start_ts_str: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<Option<MvccKVJson>, Error> {
        let start_ts = parse_int_base0_go(start_ts_str).map_err(errors::new)? as u64;
        let table_id = self.tool.get_table_id(db_name, table_name).await?;
        let start_key = encode_table_prefix(table_id);
        let end_key = encode_row_key_with_handle(table_id, &Handle::Int(IntHandle(i64::MAX)));
        let mvcc = self
            .tool
            .store()
            .mvcc_storage()
            .ok_or_else(|| errors::new("storage does not expose MvccStorage"))?;
        let kv_opt = mvcc
            .get_mvcc_by_start_ts(start_ts, &start_key.0, &end_key.0)
            .await?;
        Ok(kv_opt.as_ref().map(MvccKVJson::from))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::mysql;
    use tidb_model::ColumnInfo;
    use tidb_parser::model::CIStr;
    use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
    use tidb_types::datum::{Datum, new_int_datum, new_string_datum};

    use super::*;

    #[test]
    fn decode_mvcc_data_formats_non_null_and_null_as_nil() {
        let ft_int = FieldType::new(mysql::TypeLong);
        let ft_str = FieldType::new(mysql::TypeVarchar);

        let tb = TableInfo {
            id: 1,
            name: CIStr::new("t"),
            columns: Some(vec![
                Arc::new(ColumnInfo {
                    id: 1,
                    offset: 0,
                    name: CIStr::new("a"),
                    field_type: ft_int.clone(),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                }),
                Arc::new(ColumnInfo {
                    id: 2,
                    offset: 1,
                    name: CIStr::new("b"),
                    field_type: ft_str.clone(),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                }),
                Arc::new(ColumnInfo {
                    id: 3,
                    offset: 2,
                    name: CIStr::new("c"),
                    field_type: ft_str.clone(),
                    state: tidb_model::StatePublic,
                    ..Default::default()
                }),
            ]),
            ..Default::default()
        };
        let mut col_map = HashMap::new();
        col_map.insert(1, ft_int);
        col_map.insert(2, ft_str.clone());
        col_map.insert(3, ft_str);

        let mut null_d = Datum::default();
        null_d.set_null();
        let mut enc = RowEncoder::default();
        let utc = tidb_base::gostd::time::utc();
        let row_bytes = enc
            .encode(
                Some(&utc),
                &[1, 2, 3],
                &[new_int_datum(42), new_string_datum(b"hello"), null_d],
                None,
                Vec::new(),
            )
            .unwrap();

        let (rec, err) = MvccTxnHandler::decode_mvcc_data(&row_bytes, &col_map, &tb);
        assert!(err.is_none(), "unexpected decode err: {err:?}");
        assert_eq!(rec.get("a").map(String::as_str), Some("42"));
        assert_eq!(rec.get("b").map(String::as_str), Some("hello"));
        assert_eq!(rec.get("c").map(String::as_str), Some("nil"));
    }
}
