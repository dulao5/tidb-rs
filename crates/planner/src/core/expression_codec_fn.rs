//! go-file: pkg/planner/core/expression_codec_fn.go
//!
//! `tidbCodecFuncHelper`: the key codec behind the builtins `tidb_decode_key(hex_string)`,
//! `tidb_encode_record_key(database_name, table_name, handle/pk columns...)`, and
//! `tidb_encode_index_key(database_name, table_name, index_name, index columns..., handle/pk
//! columns...)`. Registered into `tidb-expression` by
//! [`crate::core::expression_rewriter::register_expression_hooks`] (Go `core_init.go:83-85`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::dbterror::plannererrors;
use tidb_base::gostd::json as gojson;
use tidb_base::gostd::time::Location;
use tidb_base::mysql;
use tidb_chunk::Row;
use tidb_codec::{bytes as codec_bytes, codec};
use tidb_expression::context::EvalContext;
use tidb_expression::expression::{EvalState, ExprRef};
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::tables;
use tidb_kv::key::{Handle, IntHandle, Key, new_common_handle};
use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::expropt::{MetaOnlyInfoSchemaRef, PrivilegeChecker};
use tidb_tablecodec::tablecodec::{self, HandleStatus};
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::Datum;

/// Resolved physical table metadata returned by
/// [`TiDBCodecFuncHelper::find_common_or_partitioned_table`].
struct ResolvedTable {
    record_prefix: Key,
    meta: Arc<TableInfo>,
    physical_id: i64,
}

/// Minimal Go-compatible JSON value supporting arbitrary raw bytes for strings and object keys
/// (encoded via [`gojson::append_go_string`] so invalid UTF-8 bytes emit `\ufffd` and HTML
/// characters `<`/`>`/`&` are escaped, matching Go `encoding/json.Marshal`).
enum CodecJsonVal {
    Null,
    Int(i64),
    Bytes(Vec<u8>),
    Object(BTreeMap<Vec<u8>, CodecJsonVal>),
}

impl CodecJsonVal {
    // glue: Go encoding/json.Marshal on map[string]any / map[string]int64
    fn marshal(&self) -> Vec<u8> {
        let mut out = String::new();
        self.write_into(&mut out);
        out.into_bytes()
    }

    // glue: recursive Go encoding/json writer for CodecJsonVal
    fn write_into(&self, out: &mut String) {
        match self {
            CodecJsonVal::Null => out.push_str("null"),
            CodecJsonVal::Int(i) => out.push_str(&i.to_string()),
            CodecJsonVal::Bytes(b) => gojson::append_go_string(out, b),
            CodecJsonVal::Object(map) => {
                out.push('{');
                for (idx, (k, v)) in map.iter().enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    gojson::append_go_string(out, k);
                    out.push(':');
                    v.write_into(out);
                }
                out.push('}');
            }
        }
    }
}

// glue: Go encoding/hex.fromHexChar
fn from_hex_char(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Mirrors Go `encoding/hex.DecodeString(s)`: returns `Ok(bytes)` on full decode or
/// `Err(partial_bytes)` containing the pairs decoded prior to the invalid byte or odd-length
/// tail (matching Go's `invalid key: %X` warning formatting).
// glue: Go encoding/hex.DecodeString partial-output parity
fn go_hex_decode(src: &[u8]) -> Result<Vec<u8>, Vec<u8>> {
    let mut out = Vec::with_capacity(src.len() / 2);
    let mut j = 1usize;
    while j < src.len() {
        let Some(a) = from_hex_char(src[j - 1]) else {
            return Err(out);
        };
        let Some(b) = from_hex_char(src[j]) else {
            return Err(out);
        };
        out.push((a << 4) | b);
        j += 2;
    }
    if src.len() % 2 == 1 {
        return Err(out);
    }
    Ok(out)
}

// glue: Go fmt.Sprintf("%X", key) uppercase hex formatting
fn hex_encode_upper(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// `tidbCodecFuncHelper` contains utility functions for:
/// - `tidb_decode_key(hex_string)`
/// - `tidb_encode_record_key(database_name, table_name, handle/pk columns...)`
/// - `tidb_encode_index_key(database_name, table_name, index_name, index columns..., handle/pk columns...)`
#[derive(Clone, Copy, Debug, Default)]
pub struct TiDBCodecFuncHelper;

impl TiDBCodecFuncHelper {
    // go: tidbCodecFuncHelper.encodeHandleFromRow L1
    pub fn encode_handle_from_row(
        &self,
        ctx: &dyn EvalContext,
        st: &EvalState,
        checker: &dyn PrivilegeChecker,
        is_ver: Option<&MetaOnlyInfoSchemaRef>,
        args: &[ExprRef],
        row: Row<'_>,
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(db_bytes) = args[0].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let Some(tbl_bytes) = args[1].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let db_name = String::from_utf8_lossy(&db_bytes);
        let tbl_name = String::from_utf8_lossy(&tbl_bytes);
        let Some(is) = is_ver.and_then(|v| v.as_any().downcast_ref::<InfoSchemaV2>()) else {
            return Err(tidb_base::errors::new(
                "infoschema not found when encoding record key",
            ));
        };
        let resolved = self.find_common_or_partitioned_table(checker, is, &db_name, &tbl_name)?;
        let record_id = self.build_handle(ctx, st, &resolved.meta, &args[2..], row)?;
        let key = tablecodec::encode_record_key(resolved.record_prefix.as_ref(), &record_id);
        Ok(Some(key.as_ref().to_vec()))
    }

    // go: tidbCodecFuncHelper.findCommonOrPartitionedTable L1
    fn find_common_or_partitioned_table(
        &self,
        checker: &dyn PrivilegeChecker,
        is: &InfoSchemaV2,
        db_name: &str,
        tbl_name: &str,
    ) -> Result<ResolvedTable, Error> {
        let (tbl_name, part_name) = self.extract_table_partition(tbl_name);
        let tbl = is.table_by_name_blocking(&CIStr::new(db_name), &CIStr::new(tbl_name))?;
        if !checker.request_verification(db_name, tbl_name, "", mysql::AllPrivMask) {
            // The arguments will be filled by caller.
            return Err(plannererrors::ErrSpecificAccessDenied.clone());
        }
        if !part_name.is_empty() {
            if let Some(part) = tbl.get_partitioned_table() {
                let pid = tables::partition::find_partition_by_name(tbl.meta(), part_name)?;
                let p = part
                    .get_partition(pid)
                    .ok_or_else(|| tidb_base::errors::new("partition not found"))?;
                return Ok(ResolvedTable {
                    record_prefix: p.record_prefix().clone(),
                    meta: Arc::clone(p.meta()),
                    physical_id: pid,
                });
            }
            return Err(tidb_base::errors::new("not a partitioned table"));
        }
        Ok(ResolvedTable {
            record_prefix: tbl.record_prefix().clone(),
            meta: Arc::clone(tbl.meta()),
            physical_id: tbl.meta().id,
        })
    }

    // go: tidbCodecFuncHelper.extractTablePartition L1
    pub(crate) fn extract_table_partition<'a>(&self, s: &'a str) -> (&'a str, &'a str) {
        let Some(start) = s.find('(') else {
            return (s, "");
        };
        let Some(end) = s.find(')') else {
            return (s, "");
        };
        // Go v8.5.8 omits this guard and panics on `str[start+1:end]` when `)` precedes `(`
        // (e.g. `tidb_encode_record_key('db','tp)x(',3)` -> 1105 slice bounds out of range);
        // tidb-rs treats it as a plain table name -> 1146 (`#1175`, `go-bug-fixed`).
        if end < start {
            return (s, "");
        }
        (&s[..start], &s[start + 1..end])
    }

    // go: tidbCodecFuncHelper.buildHandle L1
    fn build_handle(
        &self,
        ctx: &dyn EvalContext,
        st: &EvalState,
        tbl_info: &TableInfo,
        pk_args: &[ExprRef],
        row: Row<'_>,
    ) -> Result<Handle, Error> {
        if !tbl_info.is_common_handle {
            // Go ignores `isNull` on IntHandle (`h, _, err := pkArgs[0].EvalInt(ctx, row)`),
            // encoding SQL NULL as IntHandle(0).
            let h = pk_args[0].eval_int(ctx, st, row)?.unwrap_or(0);
            return Ok(Handle::Int(IntHandle(h)));
        }
        let pk_idx = tables::find_primary_index(tbl_info)
            .ok_or_else(|| tidb_base::errors::new("primary key not found"))?;
        let pk_cols = pk_idx.columns.as_deref().unwrap_or(&[]);
        if pk_cols.len() != pk_args.len() {
            // Go v8.5.8 `expression_codec_fn.go:136` passes the `pkArgs` slice to `%d` and prints
            // pointer addresses (`got [275036530560]`); tidb-rs prints the integer count (`#1175`).
            return Err(tidb_base::errors::new(format!(
                "pk column count mismatch, expected {}, got {}",
                pk_cols.len(),
                pk_args.len()
            )));
        }
        let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
        let tc = ctx.type_ctx();
        let mut pk_dts = Vec::with_capacity(pk_cols.len());
        for (i, idx_col) in pk_cols.iter().enumerate() {
            let mut dt = pk_args[i].eval(ctx, st, row)?;
            let ft = &tbl_cols[idx_col.offset as usize].field_type;
            let (pk_dt, res) = dt.convert_to(&tc, ft);
            res?;
            pk_dts.push(pk_dt);
        }
        tablecodec::truncate_index_values(tbl_info, pk_idx, &mut pk_dts);
        let mut handle_bytes = Vec::new();
        if let Err(err) = codec::encode_key(&ctx.location(), &mut handle_bytes, &pk_dts) {
            ctx.err_ctx().handle_error(err)?;
        }
        let ch = new_common_handle(handle_bytes)?;
        Ok(Handle::Common(Arc::new(ch)))
    }

    // go: tidbCodecFuncHelper.encodeIndexKeyFromRow L1
    pub fn encode_index_key_from_row(
        &self,
        ctx: &dyn EvalContext,
        st: &EvalState,
        checker: &dyn PrivilegeChecker,
        is_ver: Option<&MetaOnlyInfoSchemaRef>,
        args: &[ExprRef],
        row: Row<'_>,
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(db_bytes) = args[0].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let Some(tbl_bytes) = args[1].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let Some(idx_bytes) = args[2].eval_string(ctx, st, row)? else {
            return Ok(None);
        };
        let db_name = String::from_utf8_lossy(&db_bytes);
        let tbl_name = String::from_utf8_lossy(&tbl_bytes);
        let idx_name = String::from_utf8_lossy(&idx_bytes);
        let Some(is) = is_ver.and_then(|v| v.as_any().downcast_ref::<InfoSchemaV2>()) else {
            return Err(tidb_base::errors::new(
                "infoschema not found when encoding index key",
            ));
        };
        let resolved = self.find_common_or_partitioned_table(checker, is, &db_name, &tbl_name)?;
        let tbl_info = &resolved.meta;
        let idx_lower = tidb_base::gostd::to_lower(&idx_name);
        let Some(idx_info) = tbl_info.find_index_by_name(&idx_lower) else {
            return Err(tidb_base::errors::new("index not found"));
        };
        let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);

        let pk_len = if tbl_info.is_common_handle {
            let pk_idx = tables::find_primary_index(tbl_info)
                .ok_or_else(|| tidb_base::errors::new("primary key not found"))?;
            pk_idx.columns.as_deref().map_or(0, |c| c.len())
        } else {
            1
        };

        if idx_cols.len() + pk_len != args.len() - 3 {
            return Err(tidb_base::errors::new(format!(
                "column count mismatch, expected {} (index length + pk/rowid length), got {}",
                idx_cols.len() + pk_len,
                args.len() - 3
            )));
        }

        let handle = self.build_handle(ctx, st, tbl_info, &args[3 + idx_cols.len()..], row)?;

        let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
        let tc = ctx.type_ctx();
        let mut idx_dts = Vec::with_capacity(idx_cols.len());
        for (i, idx_col) in idx_cols.iter().enumerate() {
            let mut dt = args[i + 3].eval(ctx, st, row)?;
            let ft = &tbl_cols[idx_col.offset as usize].field_type;
            let (idx_dt, res) = dt.convert_to(&tc, ft);
            res?;
            idx_dts.push(idx_dt);
        }
        tablecodec::truncate_index_values(tbl_info, idx_info, &mut idx_dts);
        // Use physicalID instead of tblInfo.ID here to handle the partition case.
        let idx = tables::index::new_index(resolved.physical_id, tbl_info, Arc::clone(idx_info))?;
        let (idx_key, _) = idx.gen_index_key(
            &ctx.err_ctx(),
            &ctx.location(),
            &mut idx_dts,
            Some(&handle),
            None,
        )?;
        Ok(Some(idx_key))
    }

    // go: tidbCodecFuncHelper.decodeKeyFromString L1
    pub fn decode_key_from_string(
        &self,
        tc: &TypeContext,
        is_ver: Option<&MetaOnlyInfoSchemaRef>,
        s: &[u8],
    ) -> Vec<u8> {
        let mut key = match go_hex_decode(s) {
            Ok(k) => k,
            Err(partial) => {
                tc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                    "invalid key: {}",
                    hex_encode_upper(&partial)
                )));
                return s.to_vec();
            }
        };
        // Auto decode byte if needed.
        if let Ok((_, bs)) = codec_bytes::decode_bytes(&key, None) {
            key = bs;
        }
        let table_id = tablecodec::decode_table_id(&key);
        if table_id <= 0 {
            tc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                "invalid key: {}",
                hex_encode_upper(&key)
            )));
            return s.to_vec();
        }
        let Some(is) = is_ver.and_then(|v| v.as_any().downcast_ref::<InfoSchemaV2>()) else {
            tc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                "infoschema not found when decoding key: {}",
                hex_encode_upper(&key)
            )));
            return s.to_vec();
        };
        let tbl = match is.find_table_by_tbl_or_part_id_blocking_checked(table_id) {
            Ok(tbl) => tbl,
            Err(err) => {
                tc.append_warning(err);
                return s.to_vec();
            }
        };
        let loc = tc.location();
        if tablecodec::is_record_key(&key) {
            match self.decode_record_key(&key, table_id, tbl.as_ref(), &loc) {
                Ok(ret) => ret,
                Err(err) => {
                    tc.append_warning(err);
                    s.to_vec()
                }
            }
        } else if tablecodec::is_index_key(&key) {
            match self.decode_index_key(&key, table_id, tbl.as_ref(), &loc) {
                Ok(ret) => ret,
                Err(err) => {
                    tc.append_warning(err);
                    s.to_vec()
                }
            }
        } else if tablecodec::is_table_key(&key) {
            match self.decode_table_key(&key, table_id, tbl.as_ref()) {
                Ok(ret) => ret,
                Err(err) => {
                    tc.append_warning(err);
                    s.to_vec()
                }
            }
        } else {
            tc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                "invalid key: {}",
                hex_encode_upper(&key)
            )));
            s.to_vec()
        }
    }

    // go: tidbCodecFuncHelper.decodeRecordKey L1
    fn decode_record_key(
        &self,
        key: &[u8],
        mut table_id: i64,
        tbl: Option<&TableRef>,
        loc: &Arc<Location>,
    ) -> Result<Vec<u8>, Error> {
        let (_, handle) = tablecodec::decode_record_key(key)?;
        if handle.is_int() {
            let mut ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
            if let Some(t) = tbl
                && t.meta().partition.is_some()
            {
                ret.insert(b"partition_id".to_vec(), CodecJsonVal::Int(table_id));
                table_id = t.meta().id;
            }
            // Go intentionally encodes table_id as a JSON string for IntHandle only.
            ret.insert(
                b"table_id".to_vec(),
                CodecJsonVal::Bytes(table_id.to_string().into_bytes()),
            );
            // When the clustered index is enabled, we should show the PK name.
            if let Some(t) = tbl
                && t.meta().has_clustered_index()
            {
                ret.insert(
                    t.meta().get_pk_name().o.into_bytes(),
                    CodecJsonVal::Int(handle.int_value()),
                );
            } else {
                ret.insert(
                    b"_tidb_rowid".to_vec(),
                    CodecJsonVal::Int(handle.int_value()),
                );
            }
            return Ok(CodecJsonVal::Object(ret).marshal());
        }
        if let Some(t) = tbl {
            let tbl_info = t.meta();
            let Some(idx_info) = tables::find_primary_index(tbl_info) else {
                return Err(tidb_base::errors::new(format!(
                    "primary key not found when decoding record key: {}",
                    hex_encode_upper(key)
                )));
            };
            let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
            let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);
            let mut cols: HashMap<i64, &FieldType> = HashMap::with_capacity(tbl_cols.len());
            for col in tbl_cols {
                cols.insert(col.id, &col.field_type);
            }
            let mut handle_col_ids = Vec::with_capacity(idx_cols.len());
            for col in idx_cols {
                handle_col_ids.push(tbl_cols[col.offset as usize].id);
            }
            if handle_col_ids.len() as isize != handle.num_cols() {
                return Err(tidb_base::errors::new(
                    "primary key length not match handle columns number in key",
                ));
            }
            let (datum_map, res) = tablecodec::decode_handle_to_datum_map(
                Some(&handle),
                &handle_col_ids,
                &cols,
                Some(loc),
                None,
            );
            res?;
            let mut ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
            if tbl_info.partition.is_some() {
                ret.insert(b"partition_id".to_vec(), CodecJsonVal::Int(table_id));
                table_id = tbl_info.id;
            }
            ret.insert(b"table_id".to_vec(), CodecJsonVal::Int(table_id));
            let mut handle_ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
            for (col_id, dt) in &datum_map {
                let dt_val = self.datum_to_json_object(dt)?;
                let Some(col_info) = tbl_cols.iter().find(|c| c.id == *col_id) else {
                    return Err(tidb_base::errors::new(format!(
                        "column not found when decoding record key: {}",
                        hex_encode_upper(key)
                    )));
                };
                handle_ret.insert(col_info.name.l.as_bytes().to_vec(), dt_val);
            }
            ret.insert(b"handle".to_vec(), CodecJsonVal::Object(handle_ret));
            return Ok(CodecJsonVal::Object(ret).marshal());
        }
        let mut ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
        ret.insert(b"table_id".to_vec(), CodecJsonVal::Int(table_id));
        ret.insert(
            b"handle".to_vec(),
            CodecJsonVal::Bytes(handle.string().into_bytes()),
        );
        Ok(CodecJsonVal::Object(ret).marshal())
    }

    // go: tidbCodecFuncHelper.decodeIndexKey L1
    fn decode_index_key(
        &self,
        key: &[u8],
        mut table_id: i64,
        tbl: Option<&TableRef>,
        loc: &Arc<Location>,
    ) -> Result<Vec<u8>, Error> {
        if let Some(t) = tbl {
            let (_, index_id, _, res) = tablecodec::decode_key_head(key);
            if res.is_err() {
                return Err(tidb_base::errors::new(format!(
                    "invalid record/index key: {}",
                    hex_encode_upper(key)
                )));
            }
            let tbl_info = t.meta();
            let target_index = tbl_info
                .indices
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .find(|idx| idx.id == index_id);
            let Some(target_index) = target_index else {
                return Err(tidb_base::errors::new(format!(
                    "index not found when decoding index key: {}",
                    hex_encode_upper(key)
                )));
            };
            let col_infos =
                tables::index::build_rowcodec_col_info_for_index_columns(target_index, tbl_info);
            let tps = tables::index::build_field_types_for_index_columns(target_index, tbl_info);
            let values = tablecodec::decode_index_kv(
                key,
                &[0u8],
                col_infos.len(),
                HandleStatus::HandleNotNeeded,
                &col_infos,
            )?;
            let mut ds = Vec::with_capacity(col_infos.len());
            for i in 0..col_infos.len() {
                let d = tablecodec::decode_column_value(&values[i], &tps[i], Some(loc))?;
                ds.push(d);
            }
            let mut ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
            if tbl_info.partition.is_some() {
                ret.insert(b"partition_id".to_vec(), CodecJsonVal::Int(table_id));
                table_id = tbl_info.id;
            }
            ret.insert(b"table_id".to_vec(), CodecJsonVal::Int(table_id));
            ret.insert(b"index_id".to_vec(), CodecJsonVal::Int(index_id));
            let idx_cols = target_index.columns.as_deref().unwrap_or(&[]);
            let mut idx_val_map: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
            for (i, idx_col) in idx_cols.iter().enumerate() {
                let dt_val = self.datum_to_json_object(&ds[i])?;
                idx_val_map.insert(idx_col.name.l.as_bytes().to_vec(), dt_val);
            }
            ret.insert(b"index_vals".to_vec(), CodecJsonVal::Object(idx_val_map));
            return Ok(CodecJsonVal::Object(ret).marshal());
        }
        let Ok((_, index_id, index_values)) = tablecodec::decode_index_key(key) else {
            return Err(tidb_base::errors::new(format!(
                "invalid index key: {}",
                hex_encode_upper(key)
            )));
        };
        let mut joined = Vec::new();
        for (i, v) in index_values.iter().enumerate() {
            if i > 0 {
                joined.extend_from_slice(b", ");
            }
            joined.extend_from_slice(v);
        }
        let mut ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
        ret.insert(b"table_id".to_vec(), CodecJsonVal::Int(table_id));
        ret.insert(b"index_id".to_vec(), CodecJsonVal::Int(index_id));
        ret.insert(b"index_vals".to_vec(), CodecJsonVal::Bytes(joined));
        Ok(CodecJsonVal::Object(ret).marshal())
    }

    // go: tidbCodecFuncHelper.decodeTableKey L1
    fn decode_table_key(
        &self,
        _key: &[u8],
        mut table_id: i64,
        tbl: Option<&TableRef>,
    ) -> Result<Vec<u8>, Error> {
        let mut ret: BTreeMap<Vec<u8>, CodecJsonVal> = BTreeMap::new();
        if let Some(t) = tbl
            && t.meta().get_partition_info().is_some()
        {
            ret.insert(b"partition_id".to_vec(), CodecJsonVal::Int(table_id));
            table_id = t.meta().id;
        }
        ret.insert(b"table_id".to_vec(), CodecJsonVal::Int(table_id));
        Ok(CodecJsonVal::Object(ret).marshal())
    }

    // go: tidbCodecFuncHelper.datumToJSONObject L1
    fn datum_to_json_object(&self, d: &Datum) -> Result<CodecJsonVal, Error> {
        if d.is_null() {
            return Ok(CodecJsonVal::Null);
        }
        Ok(CodecJsonVal::Bytes(d.to_string()?))
    }
}

/// Registers the three `TiDBCodecFuncHelper` callbacks into `tidb-expression`
/// (Go `pkg/planner/core/core_init.go:83-85`). Idempotent.
// glue: Go core_init.go init() registration of expression key codec hooks
pub(crate) fn register_codec_hooks() {
    tidb_expression::builtin_info::register_decode_key_from_string(Arc::new(|tc, is_ver, s| {
        TiDBCodecFuncHelper.decode_key_from_string(tc, is_ver, s)
    }));
    tidb_expression::builtin_info::register_encode_record_key_from_row(Arc::new(
        |ctx, st, checker, is_ver, args, row| {
            TiDBCodecFuncHelper.encode_handle_from_row(ctx, st, checker, is_ver, args, row)
        },
    ));
    tidb_expression::builtin_info::register_encode_index_key_from_row(Arc::new(
        |ctx, st, checker, is_ver, args, row| {
            TiDBCodecFuncHelper.encode_index_key_from_row(ctx, st, checker, is_ver, args, row)
        },
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::contextutil::{WarnHandler, new_static_warn_handler};
    use tidb_base::mysql::{self, PriKeyFlag};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_expression::ast_funcs as ast;
    use tidb_expression::constant::Constant;
    use tidb_expression::expression::Expr;
    use tidb_expression::scalar_function::new_function;
    use tidb_infoschema::builder::new_builder;
    use tidb_model::{
        ColumnInfo, DBInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo,
        StatePublic, TableInfo,
    };
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::gocharset::{CharsetBin, CharsetUTF8MB4, CollationBin, CollationUTF8MB4};
    use tidb_parser::model::PartitionTypeRange;
    use tidb_sessionctx::exprctx::WarnHandlerRef;
    use tidb_sessionctx::expropt::{
        InfoSchemaPropProvider, PrivilegeCheckerProvider, StaticExprSessionVars,
        new_session_vars_provider,
    };
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::datum::{Datum, new_bytes_datum, new_int_datum, new_string_datum};
    use tidb_types::field_type::new_field_type;

    struct StaticPriv(bool);
    impl PrivilegeChecker for StaticPriv {
        fn request_verification(&self, _: &str, _: &str, _: &str, _: mysql::PrivilegeType) -> bool {
            self.0
        }
        fn request_dynamic_verification(&self, _: &str, _: bool) -> bool {
            self.0
        }
    }

    fn int_col(id: i64, offset: isize, name: &str, pk: bool) -> Arc<ColumnInfo> {
        let mut ft = new_field_type(mysql::TypeLonglong);
        if pk {
            ft.add_flag(PriKeyFlag);
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn str_col(id: i64, offset: isize, name: &str, binary: bool) -> Arc<ColumnInfo> {
        let mut ft = new_field_type(if binary {
            mysql::TypeVarString
        } else {
            mysql::TypeVarchar
        });
        if binary {
            ft.set_charset(CharsetBin);
            ft.set_collate(CollationBin);
        } else {
            ft.set_charset(CharsetUTF8MB4);
            ft.set_collate(CollationUTF8MB4);
        }
        ft.set_flen(64);
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    }

    fn build_test_is() -> Arc<InfoSchemaV2> {
        // 1. t_nonclust (id=100): non-clustered IntHandle + secondary index idx_v
        let t_nonclust = TableInfo {
            id: 100,
            name: CIStr::new("t_nonclust"),
            dbid: 1,
            columns: Some(vec![int_col(1, 0, "a", false), str_col(2, 1, "v", false)]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("idx_v"),
                table: CIStr::new("t_nonclust"),
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("v"),
                    offset: 1,
                    length: tidb_parser::types::UnspecifiedLength,
                    ..Default::default()
                }]),
                state: StatePublic,
                ..Default::default()
            })]),
            state: StatePublic,
            ..Default::default()
        };

        // 2. t_clust_int (id=101): clustered IntHandle with mixed-case PK name "MyPK"
        let t_clust_int = TableInfo {
            id: 101,
            name: CIStr::new("t_clust_int"),
            dbid: 1,
            pk_is_handle: true,
            is_common_handle: false,
            columns: Some(vec![int_col(1, 0, "MyPK", true)]),
            state: StatePublic,
            ..Default::default()
        };

        // 3. t_common (id=102): CommonHandle (K1 varchar utf8mb4_0900_bin, K2 varbinary) + unique idx_u(u)
        // Note: utf8mb4_0900_bin is NO PAD so need_restored_data(ft) == false and DecodeHandleToDatumMap
        // decodes K1 directly from the common handle (matching Go v8.5.8).
        let mut k1_col = (*str_col(1, 0, "K1", false)).clone();
        k1_col.field_type.set_collate("utf8mb4_0900_bin");
        let t_common = TableInfo {
            id: 102,
            name: CIStr::new("t_common"),
            dbid: 1,
            is_common_handle: true,
            common_handle_version: 1,
            columns: Some(vec![
                Arc::new(k1_col),
                str_col(2, 1, "K2", true),
                int_col(3, 2, "u", false),
            ]),
            indices: Some(vec![
                Arc::new(IndexInfo {
                    id: 1,
                    name: CIStr::new("PRIMARY"),
                    table: CIStr::new("t_common"),
                    primary: true,
                    unique: true,
                    columns: Some(vec![
                        IndexColumn {
                            name: CIStr::new("K1"),
                            offset: 0,
                            length: tidb_parser::types::UnspecifiedLength,
                            ..Default::default()
                        },
                        IndexColumn {
                            name: CIStr::new("K2"),
                            offset: 1,
                            length: tidb_parser::types::UnspecifiedLength,
                            ..Default::default()
                        },
                    ]),
                    state: StatePublic,
                    ..Default::default()
                }),
                Arc::new(IndexInfo {
                    id: 2,
                    name: CIStr::new("idx_u"),
                    table: CIStr::new("t_common"),
                    unique: true,
                    columns: Some(vec![IndexColumn {
                        name: CIStr::new("u"),
                        offset: 2,
                        length: tidb_parser::types::UnspecifiedLength,
                        ..Default::default()
                    }]),
                    state: StatePublic,
                    ..Default::default()
                }),
            ]),
            state: StatePublic,
            ..Default::default()
        };

        // 4. t_part (id=103, p0=1000, p1=1001): partitioned IntHandle table
        let t_part = TableInfo {
            id: 103,
            name: CIStr::new("t_part"),
            dbid: 1,
            pk_is_handle: true,
            columns: Some(vec![int_col(1, 0, "id", true), int_col(2, 1, "b", false)]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("idx_b"),
                table: CIStr::new("t_part"),
                columns: Some(vec![IndexColumn {
                    name: CIStr::new("b"),
                    offset: 1,
                    length: tidb_parser::types::UnspecifiedLength,
                    ..Default::default()
                }]),
                state: StatePublic,
                ..Default::default()
            })]),
            partition: Some(Box::new(PartitionInfo {
                type_: PartitionTypeRange,
                expr: "id".to_owned(),
                enable: true,
                definitions: Some(vec![
                    PartitionDefinition {
                        id: 1000,
                        name: CIStr::new("p0"),
                        less_than: Some(vec!["100".to_owned()]),
                        ..Default::default()
                    },
                    PartitionDefinition {
                        id: 1001,
                        name: CIStr::new("p1"),
                        less_than: Some(vec!["MAXVALUE".to_owned()]),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            })),
            state: StatePublic,
            ..Default::default()
        };

        // 5. t_part_common (id=104, p0=1010, p1=1011): partitioned CommonHandle table
        let mut a_col = (*str_col(1, 0, "a", false)).clone();
        a_col.field_type.set_collate("utf8mb4_0900_bin");
        let t_part_common = TableInfo {
            id: 104,
            name: CIStr::new("t_part_common"),
            dbid: 1,
            is_common_handle: true,
            common_handle_version: 1,
            columns: Some(vec![Arc::new(a_col), int_col(2, 1, "b", false)]),
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("PRIMARY"),
                table: CIStr::new("t_part_common"),
                primary: true,
                unique: true,
                columns: Some(vec![
                    IndexColumn {
                        name: CIStr::new("a"),
                        offset: 0,
                        length: tidb_parser::types::UnspecifiedLength,
                        ..Default::default()
                    },
                    IndexColumn {
                        name: CIStr::new("b"),
                        offset: 1,
                        length: tidb_parser::types::UnspecifiedLength,
                        ..Default::default()
                    },
                ]),
                state: StatePublic,
                ..Default::default()
            })]),
            partition: Some(Box::new(PartitionInfo {
                type_: PartitionTypeRange,
                expr: "b".to_owned(),
                enable: true,
                definitions: Some(vec![
                    PartitionDefinition {
                        id: 1010,
                        name: CIStr::new("p0"),
                        less_than: Some(vec!["10".to_owned()]),
                        ..Default::default()
                    },
                    PartitionDefinition {
                        id: 1011,
                        name: CIStr::new("p1"),
                        less_than: Some(vec!["MAXVALUE".to_owned()]),
                        ..Default::default()
                    },
                ]),
                ..Default::default()
            })),
            state: StatePublic,
            ..Default::default()
        };

        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![
            Arc::new(t_nonclust),
            Arc::new(t_clust_int),
            Arc::new(t_common),
            Arc::new(t_part),
            Arc::new(t_part_common),
        ]);

        crate::core::expression_rewriter::register_expression_hooks();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let data = tidb_infoschema::new_data();
        let mut b = new_builder(None, None, data);
        rt.block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1))
            .unwrap();
        Arc::new(rt.block_on(b.build(0)))
    }

    fn c_str(s: &str) -> ExprRef {
        let mut ft = new_field_type(mysql::TypeVarchar);
        ft.set_charset(CharsetUTF8MB4);
        ft.set_collate(CollationUTF8MB4);
        Arc::new(Expr::Constant(Constant::new(
            new_string_datum(s.as_bytes().to_vec()),
            ft,
        )))
    }

    fn c_bytes(b: &[u8]) -> ExprRef {
        let mut ft = new_field_type(mysql::TypeVarString);
        ft.set_charset(CharsetBin);
        ft.set_collate(CollationBin);
        Arc::new(Expr::Constant(Constant::new(
            new_bytes_datum(b.to_vec()),
            ft,
        )))
    }

    fn c_int(v: i64) -> ExprRef {
        Arc::new(Expr::Constant(Constant::new(
            new_int_datum(v),
            new_field_type(mysql::TypeLonglong),
        )))
    }

    fn c_null() -> ExprRef {
        Arc::new(Expr::Constant(Constant::new(
            Datum::default(),
            new_field_type(mysql::TypeNull),
        )))
    }

    #[test]
    fn codec_encode_and_decode_roundtrip_and_edge_cases() {
        let is = build_test_is();
        let make_ctxs = |allow_priv: bool| {
            let is_ref: MetaOnlyInfoSchemaRef = Arc::clone(&is) as MetaOnlyInfoSchemaRef;
            let pc: Arc<dyn PrivilegeChecker> = Arc::new(StaticPriv(allow_priv));
            let sv = Arc::new(StaticExprSessionVars::with_defaults().with_user(Some(
                UserIdentity {
                    username: "alice".to_owned(),
                    hostname: "127.0.0.1".to_owned(),
                    auth_username: "alice".to_owned(),
                    auth_hostname: "%".to_owned(),
                    ..Default::default()
                },
            )));
            let warn = Arc::new(new_static_warn_handler(16));
            let warn_ref: WarnHandlerRef = Arc::clone(&warn) as WarnHandlerRef;
            let ev = es::new_eval_context(vec![
                es::with_warn_handler(Some(warn_ref)),
                es::with_optional_property(vec![
                    Arc::new(InfoSchemaPropProvider(Arc::new(move |_| {
                        Some(Arc::clone(&is_ref))
                    }))),
                    Arc::new(PrivilegeCheckerProvider(Arc::new(move || Arc::clone(&pc)))),
                    Arc::new(new_session_vars_provider(sv)),
                ]),
            ]);
            let bctx = es::new_expr_context(vec![es::with_eval_ctx(Arc::clone(&ev))]);
            (bctx, ev, warn)
        };

        let (bctx, ev, warn) = make_ctxs(true);
        let st = EvalState::default();
        let mut chk = new_chunk_with_capacity(&[new_field_type(mysql::TypeLonglong)], 1);
        chk.append_int64(0, 0);
        let row = chk.get_row(0);

        let eval_fn = |name: &str, args: Vec<ExprRef>| -> Result<Option<String>, Error> {
            let e = new_function(&*bctx, name, new_field_type(mysql::TypeUnspecified), args)?;
            Ok(e.eval_string(&*ev, &st, row)?
                .map(|b| String::from_utf8(b).unwrap()))
        };

        // 1. Non-clustered IntHandle: table_id is a JSON string, key is "_tidb_rowid".
        let hex_nc = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("t_nonclust"), c_int(42)],
        )
        .unwrap()
        .unwrap();
        let dec_nc = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_nc)])
            .unwrap()
            .unwrap();
        assert_eq!(dec_nc, r#"{"_tidb_rowid":42,"table_id":"100"}"#);

        // 2. NULL IntHandle encodes as 0 (Go parity).
        let hex_null_h = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("t_nonclust"), c_null()],
        )
        .unwrap()
        .unwrap();
        let dec_null_h = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_null_h)])
            .unwrap()
            .unwrap();
        assert_eq!(dec_null_h, r#"{"_tidb_rowid":0,"table_id":"100"}"#);

        // 3. Clustered IntHandle preserves mixed-case PK name (.o) and string table_id.
        let hex_ci = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("t_clust_int"), c_int(7)],
        )
        .unwrap()
        .unwrap();
        let dec_ci = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_ci)])
            .unwrap()
            .unwrap();
        assert_eq!(dec_ci, r#"{"MyPK":7,"table_id":"101"}"#);

        // 4. CommonHandle: integer table_id, lowercase handle keys, non-UTF-8 bytes -> \ufffd.
        let hex_ch = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![
                c_str("test"),
                c_str("t_common"),
                c_str("a<b"),
                c_bytes(&[0xff, b'x']),
            ],
        )
        .unwrap()
        .unwrap();
        let dec_ch = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_ch)])
            .unwrap()
            .unwrap();
        assert_eq!(
            dec_ch,
            r#"{"handle":{"k1":"a\u003cb","k2":"\ufffdx"},"table_id":102}"#
        );

        // 5. Partitioned table record key & index key: partition_id + logical table_id.
        let hex_pr = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("t_part(p1)"), c_int(250)],
        )
        .unwrap()
        .unwrap();
        let dec_pr = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_pr)])
            .unwrap()
            .unwrap();
        assert_eq!(dec_pr, r#"{"id":250,"partition_id":1001,"table_id":"103"}"#);

        // 5b. Partitioned CommonHandle record key: partition_id + integer logical table_id.
        let hex_pch = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![
                c_str("test"),
                c_str("t_part_common(p1)"),
                c_str("zz"),
                c_int(5),
            ],
        )
        .unwrap()
        .unwrap();
        let dec_pch = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_pch)])
            .unwrap()
            .unwrap();
        assert_eq!(
            dec_pch,
            r#"{"handle":{"a":"zz","b":"5"},"partition_id":1011,"table_id":104}"#
        );

        let hex_pi = eval_fn(
            ast::TiDBEncodeIndexKey,
            vec![
                c_str("test"),
                c_str("t_part(p1)"),
                c_str("idx_b"),
                c_int(99),
                c_int(250),
            ],
        )
        .unwrap()
        .unwrap();
        let dec_pi = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_pi)])
            .unwrap()
            .unwrap();
        assert_eq!(
            dec_pi,
            r#"{"index_id":1,"index_vals":{"b":"99"},"partition_id":1001,"table_id":103}"#
        );

        // Non-partitioned table with partition syntax errors cleanly.
        let err_np = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("t_nonclust(p0)"), c_int(1)],
        )
        .unwrap_err();
        assert!(err_np.to_string().contains("not a partitioned table"));

        // 6. Index key with NULL indexed value decodes to JSON null.
        let hex_ni = eval_fn(
            ast::TiDBEncodeIndexKey,
            vec![
                c_str("test"),
                c_str("t_nonclust"),
                c_str("idx_v"),
                c_null(),
                c_int(5),
            ],
        )
        .unwrap()
        .unwrap();
        let dec_ni = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_ni)])
            .unwrap()
            .unwrap();
        assert_eq!(
            dec_ni,
            r#"{"index_id":1,"index_vals":{"v":null},"table_id":100}"#
        );

        // 7. Unknown table_id fallback & decodeTableKey & auto codec.DecodeBytes.
        let unk_rec = tablecodec::encode_record_key(
            &tablecodec::gen_table_record_prefix(999),
            &Handle::Int(IntHandle(12)),
        );
        let mut unk_rec_encoded = Vec::new();
        codec_bytes::encode_bytes(&mut unk_rec_encoded, unk_rec.as_ref());
        let dec_unk = eval_fn(
            ast::TiDBDecodeKey,
            vec![c_str(&hex_encode_upper(&unk_rec_encoded))],
        )
        .unwrap()
        .unwrap();
        assert_eq!(dec_unk, r#"{"_tidb_rowid":12,"table_id":"999"}"#);

        let tbl_key = tablecodec::gen_table_prefix(1001);
        let dec_tk = eval_fn(ast::TiDBDecodeKey, vec![c_str(&hex_encode_upper(&tbl_key))])
            .unwrap()
            .unwrap();
        assert_eq!(dec_tk, r#"{"partition_id":1001,"table_id":103}"#);

        // 8. Partial hex decode warning parity ("7480ZZ" -> "invalid key: 7480").
        let before = warn.warning_count();
        let bad = eval_fn(ast::TiDBDecodeKey, vec![c_str("7480ZZ")])
            .unwrap()
            .unwrap();
        assert_eq!(bad, "7480ZZ");
        let ws = warn.truncate_warnings(before);
        assert_eq!(ws.len(), 1);
        assert_eq!(ws[0].err.to_string(), "invalid key: 7480");

        // 9. Privilege denial translates ErrSpecificAccessDenied -> ErrTableaccessDenied (1142).
        let (bctx_deny, ev_deny, _) = make_ctxs(false);
        let e_deny = new_function(
            &*bctx_deny,
            ast::TiDBEncodeRecordKey,
            new_field_type(mysql::TypeUnspecified),
            vec![c_str("test"), c_str("t_nonclust"), c_int(1)],
        )
        .unwrap();
        let err_deny = e_deny.eval_string(&*ev_deny, &st, row).unwrap_err();
        assert!(plannererrors::ErrTableaccessDenied.equal(&err_deny));
        assert!(
            err_deny
                .to_string()
                .contains("SELECT command denied to user 'alice'@'%' for table 't_nonclust'")
        );

        // 10. extractTablePartition edge cases.
        assert_eq!(TiDBCodecFuncHelper.extract_table_partition("t"), ("t", ""));
        assert_eq!(
            TiDBCodecFuncHelper.extract_table_partition("t(p0)"),
            ("t", "p0")
        );
        assert_eq!(
            TiDBCodecFuncHelper.extract_table_partition("t("),
            ("t(", "")
        );
        assert_eq!(
            TiDBCodecFuncHelper.extract_table_partition(")("),
            (")(", "")
        );

        // R89 (#1175): ')' before '(' returns 1146 Table doesn't exist instead of panicking.
        let err_rev = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("tp)x("), c_int(3)],
        )
        .unwrap_err();
        assert_eq!(err_rev.code(), 1146, "{err_rev}");

        // R90 (#1175): CommonHandle PK-count mismatch formats integer len(vals), not []types.Datum fields.
        let err_pk = eval_fn(
            ast::TiDBEncodeRecordKey,
            vec![c_str("test"), c_str("t_common"), c_str("only_one")],
        )
        .unwrap_err();
        assert!(
            err_pk.to_string().contains("expected 2, got 1"),
            "expected integer PK count mismatch, got: {err_pk}"
        );
    }

    #[test]
    fn register_expression_hooks_wires_real_plan_and_binary_plan_decoders() {
        use tidb_base::mysql::{TypeUnspecified, TypeVarchar};
        use tidb_expression::ast_funcs as ast;
        use tidb_expression::constant::Constant;
        use tidb_expression::expression::{EvalState, Expr, ExprRef};
        use tidb_expression::scalar_function::new_function_base;
        use tidb_observe::plancodec::codec::{BinaryPlanDiscardedEncoded, PlanDiscardedEncoded};
        use tidb_sessionctx::exprstatic as es;
        use tidb_types::datum::new_string_datum;
        use tidb_types::field_type::new_field_type;

        crate::core::expression_rewriter::register_expression_hooks();
        let ctx = es::new_expr_context(vec![]);
        let eval_s = |fn_name: &str, arg: &str| -> String {
            let a: ExprRef = Arc::new(Expr::Constant(Constant::new(
                new_string_datum(arg.as_bytes().to_vec()),
                new_field_type(TypeVarchar),
            )));
            let f = new_function_base(&*ctx, fn_name, new_field_type(TypeUnspecified), vec![a])
                .unwrap();
            let st = EvalState::default();
            let out = f
                .eval_string(&*ctx.get_static_eval_ctx(), &st, tidb_chunk::Row::default())
                .unwrap()
                .unwrap();
            String::from_utf8(out).unwrap()
        };

        assert_eq!(
            eval_s(ast::TiDBDecodePlan, PlanDiscardedEncoded),
            "(plan discarded because too long)"
        );
        assert_eq!(eval_s(ast::TiDBDecodePlan, "bad-plan"), "bad-plan");
        assert_eq!(
            eval_s(ast::TiDBDecodeBinaryPlan, &BinaryPlanDiscardedEncoded),
            "(plan discarded because too long)"
        );
        let warn_before = ctx.get_static_eval_ctx().warning_count();
        assert_eq!(eval_s(ast::TiDBDecodeBinaryPlan, "not-base64!"), "");
        assert_eq!(ctx.get_static_eval_ctx().warning_count(), warn_before + 1);
    }
}
