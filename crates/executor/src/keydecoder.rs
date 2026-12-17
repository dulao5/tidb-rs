//! go-file: pkg/util/keydecoder/keydecoder.go
//!
//! Async KV key decoder for `INFORMATION_SCHEMA.DEADLOCKS` (`KEY_INFO` column) and
//! `INFORMATION_SCHEMA.DATA_LOCK_WAITS` (`D00.3` ON-DEMAND, ported for `D12.13 RL4`).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use tidb_base::Error;
use tidb_infoschema::infoschema_v2::{Ctx, InfoSchemaV2};
use tidb_kv::key::Handle;
use tidb_tablecodec::tablecodec as tc;

/// HandleType is the type of a Handle: `"int"`, `"common"`, or `"unknown"`.
pub type HandleType = &'static str;

pub const IntHandleType: HandleType = "int";
pub const CommonHandleType: HandleType = "common";
pub const UnknownHandleType: HandleType = "unknown";

/// DecodedKey holds decoded metadata of a TiDB record/index key for `KEY_INFO` JSON output.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DecodedKey {
    pub db_name: String,
    pub table_name: String,
    pub partition_name: String,
    pub handle_type: String,
    pub handle_value: String,
    pub index_name: String,
    pub index_values: Vec<String>,
    pub db_id: i64,
    pub table_id: i64,
    pub partition_id: i64,
    pub index_id: i64,
    pub is_partition_handle: bool,
}

// glue: Go encoding/json string escaping matching json.Marshal for DecodedKey fields
fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

impl DecodedKey {
    /// Serializes `DecodedKey` to JSON matching Go's `json.Marshal(DecodedKey)` field order and
    /// `omitempty` rules (`table_id` is always emitted; all other empty/zero/false fields omitted).
    // glue: Go encoding/json Marshal of keydecoder.DecodedKey preserving exact Go struct field order
    pub fn to_json_string(&self) -> Result<String, Error> {
        let mut out = String::from("{");
        let mut first = true;
        let mut push_key = |out: &mut String, k: &str| {
            if !first {
                out.push(',');
            }
            first = false;
            out.push('"');
            out.push_str(k);
            out.push_str("\":");
        };
        if !self.db_name.is_empty() {
            push_key(&mut out, "db_name");
            push_json_str(&mut out, &self.db_name);
        }
        if !self.table_name.is_empty() {
            push_key(&mut out, "table_name");
            push_json_str(&mut out, &self.table_name);
        }
        if !self.partition_name.is_empty() {
            push_key(&mut out, "partition_name");
            push_json_str(&mut out, &self.partition_name);
        }
        if !self.handle_type.is_empty() {
            push_key(&mut out, "handle_type");
            push_json_str(&mut out, &self.handle_type);
        }
        if !self.handle_value.is_empty() {
            push_key(&mut out, "handle_value");
            push_json_str(&mut out, &self.handle_value);
        }
        if !self.index_name.is_empty() {
            push_key(&mut out, "index_name");
            push_json_str(&mut out, &self.index_name);
        }
        if !self.index_values.is_empty() {
            push_key(&mut out, "index_values");
            out.push('[');
            for (i, v) in self.index_values.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_json_str(&mut out, v);
            }
            out.push(']');
        }
        if self.db_id != 0 {
            push_key(&mut out, "db_id");
            out.push_str(&self.db_id.to_string());
        }
        push_key(&mut out, "table_id");
        out.push_str(&self.table_id.to_string());
        if self.partition_id != 0 {
            push_key(&mut out, "partition_id");
            out.push_str(&self.partition_id.to_string());
        }
        if self.index_id != 0 {
            push_key(&mut out, "index_id");
            out.push_str(&self.index_id.to_string());
        }
        if self.is_partition_handle {
            push_key(&mut out, "partition_handle");
            out.push_str("true");
        }
        out.push('}');
        Ok(out)
    }
}

// go: handleType L1
fn handle_type(handle: &Handle) -> HandleType {
    match handle {
        Handle::Int(_) => IntHandleType,
        Handle::Common(_) => CommonHandleType,
        Handle::Partition(ph) => handle_type(&ph.handle),
    }
}

/// DecodeKey decodes a record or index key into [`DecodedKey`].
// go: DecodeKey L2 (async because InfoSchemaV2::table_by_id and find_table_by_partition_id are async)
pub async fn decode_key(key: &[u8], is: &InfoSchemaV2) -> Result<DecodedKey, Error> {
    let mut result = DecodedKey::default();
    if !tc::is_record_key(key) && !tc::is_index_key(key) {
        return Err(tidb_base::errors::new(format!(
            "Unknown key type for key {key:?}"
        )));
    }
    let (table_or_partition_id, index_id, is_record_key, err) = tc::decode_key_head(key);
    err?;
    result.table_id = table_or_partition_id;

    let mut table = is
        .table_by_id(Ctx::background(), table_or_partition_id)
        .await;
    let mut table_found = table.is_some();

    if let Some(ref tbl) = table {
        result.table_name = tbl.meta().name.o.clone();
        let schema = is.schema_by_id(tbl.meta().dbid);
        let Some(schema) = schema else {
            tidb_base::log_warn!(
                "no schema associated with table found in infoschema",
                "tableOrPartitionID" => table_or_partition_id,
            );
            return Ok(result);
        };
        result.db_id = schema.id;
        result.db_name = schema.name.o.clone();
    } else {
        let (part_tbl, schema, partition) =
            is.find_table_by_partition_id(table_or_partition_id).await;
        if let Some(tbl) = part_tbl {
            table_found = true;
            result.table_id = tbl.meta().id;
            result.table_name = tbl.meta().name.o.clone();
            table = Some(tbl);
        }
        if let Some(schema) = schema {
            result.db_id = schema.id;
            result.db_name = schema.name.o.clone();
        }
        if let Some(partition) = partition {
            result.partition_id = partition.id;
            result.partition_name = partition.name.o.clone();
        }
        if !table_found {
            tidb_base::log_warn!(
                "no table found in infoschema",
                "tableOrPartitionID" => table_or_partition_id,
            );
        }
    }

    if is_record_key {
        let (_, handle) = match tc::decode_record_key(key) {
            Ok(v) => v,
            Err(err) => {
                tidb_base::log_warn!(
                    "decode record key failed",
                    "tableOrPartitionID" => table_or_partition_id,
                    "error" => &err,
                );
                return Err(tidb_base::errors::new(format!(
                    "cannot decode record key of table {table_or_partition_id}"
                )));
            }
        };
        result.handle_type = handle_type(&handle).to_string();
        result.is_partition_handle = matches!(handle, Handle::Partition(_));
        result.handle_value = handle.string();
    } else {
        let (_, _, index_values) = match tc::decode_index_key(key) {
            Ok(v) => v,
            Err(err) => {
                tidb_base::log_warn!(
                    "cannot decode index key",
                    "error" => &err,
                );
                return Ok(result);
            }
        };
        result.index_id = index_id;
        if table_found && let Some(tbl) = table {
            for index in tbl.indices() {
                if index.meta().id == index_id {
                    result.index_name = index.meta().name.o.clone();
                    result.index_values = index_values
                        .into_iter()
                        .map(|v| String::from_utf8_lossy(&v).into_owned())
                        .collect();
                    break;
                }
            }
        }
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_kv::key::{IntHandle, PartitionHandle};

    #[test]
    fn handle_type_and_json_omitempty_match_go() {
        assert_eq!(handle_type(&Handle::Int(IntHandle(1))), "int");
        let ph = Handle::Partition(PartitionHandle {
            handle: Box::new(Handle::Int(IntHandle(9))),
            partition_id: 5,
        });
        assert_eq!(handle_type(&ph), "int");

        let minimal = DecodedKey {
            table_id: 42,
            ..DecodedKey::default()
        };
        assert_eq!(minimal.to_json_string().unwrap(), r#"{"table_id":42}"#);

        let full = DecodedKey {
            db_name: "test".to_string(),
            table_name: "t".to_string(),
            handle_type: "int".to_string(),
            handle_value: "123".to_string(),
            db_id: 2,
            table_id: 42,
            ..DecodedKey::default()
        };
        assert_eq!(
            full.to_json_string().unwrap(),
            r#"{"db_name":"test","table_name":"t","handle_type":"int","handle_value":"123","db_id":2,"table_id":42}"#
        );
    }
}
