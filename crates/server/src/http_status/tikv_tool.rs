//! go-file: pkg/server/handler/tikv_handler.go
//!
//! `TikvHandlerTool` (11 functions, `pkg/server/handler/tikv_handler.go:46-280`) and exact
//! Go-compatible `encoding/json` DTOs for `MvccKV` and `RegionMeta` (block `D03.2` S2a).

use std::sync::Arc;

use base64::Engine as _;
use serde::Serialize;
use tidb_base::{Error, errors};
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::table::{IndexRef, PhysicalTable, TableRef};
use tidb_infoschema::tables::find_primary_index;
use tidb_infoschema::tables::partition::find_partition_by_name;
use tidb_kv::diag::{DiagRegionPeer, DiagRegionWithLeader};
use tidb_kv::key::{Handle, IntHandle, new_common_handle};
use tidb_kv::kv::{
    MvccGetByKeyResponse, MvccInfoDetail, MvccKV, MvccLockDetail, MvccValueDetail, MvccWriteDetail,
    Storage,
};
use tidb_model::ColumnInfo;
use tidb_parser::model::CIStr;
use tidb_sessionctx::stmtctx::{StatementContext, new_stmt_ctx_with_time_zone};
use tidb_tablecodec::tablecodec::{index_key2_temp_index_key, truncate_index_values};
use tidb_types::datum::{Datum, new_string_datum};

use crate::coprocessor::InfoSchemaProvider;

use super::util::extract_table_and_partition_name;
use super::value::{QueryValues, parse_int_base0_go};

/// Formats bytes as uppercase hexadecimal (matching Go `strings.ToUpper(hex.EncodeToString(..))`).
pub(crate) fn encode_upper_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Decodes a hex string matching Go `encoding/hex.DecodeString` (exact invalid-byte-before-odd-length
/// precedence and `%#U` formatting).
pub(crate) fn decode_hex(s: &str) -> Result<Vec<u8>, Error> {
    tidb_types::binary_literal::hex_decode_string(s.as_bytes())
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

fn encode_b64_opt(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        None
    } else {
        Some(base64::engine::general_purpose::STANDARD.encode(bytes))
    }
}

/// Go `metapb.Peer` JSON encoding (`kvproto/pkg/metapb/metapb.pb.go`, all fields `omitempty`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MetapbPeerJson {
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub id: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub store_id: u64,
    #[serde(skip_serializing_if = "is_zero_i32")]
    pub role: i32,
    #[serde(skip_serializing_if = "is_false")]
    pub is_witness: bool,
}

impl From<&DiagRegionPeer> for MetapbPeerJson {
    fn from(p: &DiagRegionPeer) -> Self {
        Self {
            id: p.id,
            store_id: p.store_id,
            role: p.role,
            is_witness: p.is_witness,
        }
    }
}

/// Go `metapb.RegionEpoch` JSON encoding (`kvproto/pkg/metapb/metapb.pb.go`, all fields `omitempty`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RegionEpochJson {
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub conf_ver: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub version: u64,
}

/// Go `handler.RegionMeta` (`pkg/server/handler/tikv_handler.go:247-252`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RegionMetaJson {
    pub region_id: u64,
    pub leader: Option<MetapbPeerJson>,
    pub peers: Option<Vec<MetapbPeerJson>>,
    pub region_epoch: Option<RegionEpochJson>,
}

impl RegionMetaJson {
    /// Projects a [`DiagRegionWithLeader`] into Go's `handler.RegionMeta` JSON shape.
    pub fn from_diag(r: &DiagRegionWithLeader) -> Self {
        let peers = if r.peers.is_empty() {
            None
        } else {
            Some(r.peers.iter().map(MetapbPeerJson::from).collect())
        };
        let region_epoch = if r.conf_ver == 0 && r.version == 0 {
            None
        } else {
            Some(RegionEpochJson {
                conf_ver: r.conf_ver,
                version: r.version,
            })
        };
        Self {
            region_id: r.id,
            leader: r.leader.as_ref().map(MetapbPeerJson::from),
            peers,
            region_epoch,
        }
    }
}

/// Go `kvrpcpb.MvccLock` JSON encoding (`kvproto/pkg/kvrpcpb/kvrpcpb.pb.go`, all fields `omitempty`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MvccLockJson {
    #[serde(rename = "type", skip_serializing_if = "is_zero_i32")]
    pub op: i32,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub start_ts: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub short_value: Option<String>,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub ttl: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub for_update_ts: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub txn_size: u64,
    #[serde(skip_serializing_if = "is_false")]
    pub use_async_commit: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub secondaries: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rollback_ts: Vec<u64>,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub last_change_ts: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub versions_to_last_change: u64,
}

impl From<&MvccLockDetail> for MvccLockJson {
    fn from(l: &MvccLockDetail) -> Self {
        Self {
            op: l.op,
            start_ts: l.start_ts,
            primary: encode_b64_opt(&l.primary),
            short_value: encode_b64_opt(&l.short_value),
            ttl: l.ttl,
            for_update_ts: l.for_update_ts,
            txn_size: l.txn_size,
            use_async_commit: l.use_async_commit,
            secondaries: l
                .secondaries
                .iter()
                .map(|s| base64::engine::general_purpose::STANDARD.encode(s))
                .collect(),
            rollback_ts: l.rollback_ts.clone(),
            last_change_ts: l.last_change_ts,
            versions_to_last_change: l.versions_to_last_change,
        }
    }
}

/// Go `kvrpcpb.MvccWrite` JSON encoding (`kvproto/pkg/kvrpcpb/kvrpcpb.pb.go`, all fields `omitempty`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MvccWriteJson {
    #[serde(rename = "type", skip_serializing_if = "is_zero_i32")]
    pub op: i32,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub start_ts: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub commit_ts: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub short_value: Option<String>,
    #[serde(skip_serializing_if = "is_false")]
    pub has_overlapped_rollback: bool,
    #[serde(skip_serializing_if = "is_false")]
    pub has_gc_fence: bool,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub gc_fence: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub last_change_ts: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub versions_to_last_change: u64,
}

impl From<&MvccWriteDetail> for MvccWriteJson {
    fn from(w: &MvccWriteDetail) -> Self {
        Self {
            op: w.op,
            start_ts: w.start_ts,
            commit_ts: w.commit_ts,
            short_value: encode_b64_opt(&w.short_value),
            has_overlapped_rollback: w.has_overlapped_rollback,
            has_gc_fence: w.has_gc_fence,
            gc_fence: w.gc_fence,
            last_change_ts: w.last_change_ts,
            versions_to_last_change: w.versions_to_last_change,
        }
    }
}

/// Go `kvrpcpb.MvccValue` JSON encoding (`kvproto/pkg/kvrpcpb/kvrpcpb.pb.go`, all fields `omitempty`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MvccValueJson {
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub start_ts: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

impl From<&MvccValueDetail> for MvccValueJson {
    fn from(v: &MvccValueDetail) -> Self {
        Self {
            start_ts: v.start_ts,
            value: encode_b64_opt(&v.value),
        }
    }
}

/// Go `kvrpcpb.MvccInfo` JSON encoding (`kvproto/pkg/kvrpcpb/kvrpcpb.pb.go`, all fields `omitempty`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MvccInfoJson {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock: Option<MvccLockJson>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<MvccWriteJson>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<MvccValueJson>,
}

impl From<&MvccInfoDetail> for MvccInfoJson {
    fn from(i: &MvccInfoDetail) -> Self {
        Self {
            lock: i.lock.as_ref().map(MvccLockJson::from),
            writes: i.writes.iter().map(MvccWriteJson::from).collect(),
            values: i.values.iter().map(MvccValueJson::from).collect(),
        }
    }
}

/// Go `kvrpcpb.MvccGetByKeyResponse` JSON encoding (`kvproto/pkg/kvrpcpb/kvrpcpb.pb.go`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MvccGetByKeyRespJson {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info: Option<MvccInfoJson>,
}

impl From<&MvccGetByKeyResponse> for MvccGetByKeyRespJson {
    fn from(r: &MvccGetByKeyResponse) -> Self {
        Self {
            error: r.error.clone(),
            info: r.info.as_ref().map(MvccInfoJson::from),
        }
    }
}

/// Go `helper.MvccKV` / `handler.mvccKV` JSON encoding (`tikv_handler.go:56-60`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MvccKVJson {
    pub key: String,
    pub region_id: u64,
    pub value: MvccGetByKeyRespJson,
}

impl From<&MvccKV> for MvccKVJson {
    fn from(kv: &MvccKV) -> Self {
        Self {
            key: kv.key.clone(),
            region_id: kv.region_id,
            value: MvccGetByKeyRespJson::from(&kv.value),
        }
    }
}

/// Go `handler.TikvHandlerTool` (`pkg/server/handler/tikv_handler.go:47-280`):
/// shared helper used by schema, region, table, and MVCC HTTP status handlers.
#[derive(Clone)]
pub struct TikvHandlerTool {
    store: Arc<dyn Storage>,
    info_schema_fn: Option<InfoSchemaProvider>,
}

/// Go `handler.NewTikvHandlerTool` (`pkg/server/handler/tikv_handler.go:52-54`).
// go: NewTikvHandlerTool L2 (wraps generic Storage + InfoSchemaProvider instead of Go concrete helper.Helper)
pub fn new_tikv_handler_tool(
    store: Arc<dyn Storage>,
    info_schema_fn: Option<InfoSchemaProvider>,
) -> TikvHandlerTool {
    TikvHandlerTool {
        store,
        info_schema_fn,
    }
}

impl TikvHandlerTool {
    /// Returns the underlying [`Storage`].
    pub fn store(&self) -> &Arc<dyn Storage> {
        &self.store
    }

    /// Go `TikvHandlerTool.GetRegionIDByKey` (`pkg/server/handler/tikv_handler.go:63-69`).
    // go: TikvHandlerTool.GetRegionIDByKey L1
    pub async fn get_region_id_by_key(&self, encoded_key: &[u8]) -> Result<u64, Error> {
        let diag = self
            .store
            .diag_storage()
            .ok_or_else(|| errors::new("storage does not expose DiagStorage"))?;
        let region = diag.locate_region_by_key(encoded_key).await?;
        Ok(region.id)
    }

    /// Go `TikvHandlerTool.GetHandle` (`pkg/server/handler/tikv_handler.go:72-113`):
    /// parses either an integer handle from the URL path param (`int_handle_param`) or a
    /// clustered common handle from URL query values (`values`).
    // go: TikvHandlerTool.GetHandle L1
    pub fn get_handle(
        &self,
        tb: &dyn PhysicalTable,
        int_handle_param: Option<&str>,
        values: &QueryValues,
    ) -> Result<Handle, Error> {
        if let Some(int_handle_str) = int_handle_param {
            if tb.meta().is_common_handle {
                return Err(errors::new(
                    "For clustered index tables, please use query strings to specify the column values. bad request",
                ));
            }
            let int_handle = parse_int_base0_go(int_handle_str).map_err(errors::new)?;
            return Ok(Handle::Int(IntHandle(int_handle)));
        }

        let tbl_info = tb.meta();
        let pk_idx = find_primary_index(tbl_info);
        if pk_idx.is_none() || !tbl_info.is_common_handle {
            return Err(errors::new(
                "Clustered common handle not found. bad request",
            ));
        }
        let pk_idx = pk_idx.unwrap();
        let cols = tbl_info.cols();
        let pk_cols: Vec<&ColumnInfo> = pk_idx
            .columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter_map(|ic| {
                cols.get(ic.offset as usize)
                    .and_then(|c| c.map(Arc::as_ref))
            })
            .collect();
        let utc = tidb_base::gostd::time::utc();
        let sc = new_stmt_ctx_with_time_zone(Arc::clone(&utc));
        let mut pk_dts = self.form_value2_datum_row(&sc, values, &pk_cols)?;
        truncate_index_values(tbl_info, pk_idx, &mut pk_dts);
        let mut handle_bytes = Vec::new();
        if let Err(err) = tidb_codec::codec::encode_key(&utc, &mut handle_bytes, &pk_dts) {
            sc.handle_error(err)?;
        }
        new_common_handle(handle_bytes).map(|ch| Handle::Common(Arc::new(ch)))
    }

    /// Go `TikvHandlerTool.GetMvccByIdxValue` (`pkg/server/handler/tikv_handler.go:116-148`):
    /// returns the 2-element slice `[idxData, tempIdxData]` for the normal index key and the
    /// temporary index key (`IndexKey2TempIndexKey`).
    // go: TikvHandlerTool.GetMvccByIdxValue L1
    pub async fn get_mvcc_by_idx_value(
        &self,
        idx: &IndexRef,
        values: &QueryValues,
        idx_cols: &[&ColumnInfo],
        handle: Option<&Handle>,
    ) -> Result<Vec<MvccKV>, Error> {
        let utc = tidb_base::gostd::time::utc();
        let sc = new_stmt_ctx_with_time_zone(Arc::clone(&utc));
        let mut idx_row = self.form_value2_datum_row(&sc, values, idx_cols)?;
        let (mut encoded_key, _) =
            idx.gen_index_key(&sc.err_ctx(), &utc, &mut idx_row, handle, None)?;

        let mvcc = self
            .store
            .mvcc_storage()
            .ok_or_else(|| errors::new("storage does not expose MvccStorage"))?;

        let data = mvcc.get_mvcc_by_encoded_key(&encoded_key).await?;
        let region_id = self.get_region_id_by_key(&encoded_key).await?;
        let idx_data = MvccKV {
            key: encode_upper_hex(&encoded_key),
            region_id,
            value: data,
        };

        index_key2_temp_index_key(&mut encoded_key);
        let temp_data = mvcc.get_mvcc_by_encoded_key(&encoded_key).await?;
        let temp_region_id = self.get_region_id_by_key(&encoded_key).await?;
        let temp_idx_data = MvccKV {
            key: encode_upper_hex(&encoded_key),
            region_id: temp_region_id,
            value: temp_data,
        };

        Ok(vec![idx_data, temp_idx_data])
    }

    /// Go `TikvHandlerTool.formValue2DatumRow` (`pkg/server/handler/tikv_handler.go:151-176`):
    /// converts URL query parameters into a `Vec<Datum>` matching `idx_cols` (`None` -> SQL NULL,
    /// single string -> `ConvertTo`, missing or multiple values -> error).
    // go: TikvHandlerTool.formValue2DatumRow L1
    pub fn form_value2_datum_row(
        &self,
        sc: &StatementContext,
        values: &QueryValues,
        idx_cols: &[&ColumnInfo],
    ) -> Result<Vec<Datum>, Error> {
        let mut data = Vec::with_capacity(idx_cols.len());
        let type_ctx = sc.type_ctx();
        for col in idx_cols {
            let col_name = col.name.o.as_str();
            let Some(vals_opt) = values.get(col_name) else {
                return Err(errors::new(format!(
                    "Missing value for index column {col_name}. bad request"
                )));
            };
            match vals_opt.as_deref() {
                None | Some([]) => {
                    let mut d = Datum::default();
                    d.set_null();
                    data.push(d);
                }
                Some([single]) => {
                    let mut b_datum = new_string_datum(single.as_bytes());
                    let (c_datum, err) = b_datum.convert_to(&type_ctx, &col.field_type);
                    err?;
                    data.push(c_datum);
                }
                Some(multi) => {
                    return Err(errors::new(format!(
                        "Invalid query form for column '{col_name}', it's values are [{}]. Column value should be unique for one index record. bad request",
                        multi.join(" ")
                    )));
                }
            }
        }
        Ok(data)
    }

    /// Go `TikvHandlerTool.GetTableID` (`pkg/server/handler/tikv_handler.go:179-185`).
    // go: TikvHandlerTool.GetTableID L1
    pub async fn get_table_id(&self, db_name: &str, table_name: &str) -> Result<i64, Error> {
        let tbl = self.get_table(db_name, table_name).await?;
        Ok(tbl.get_physical_id())
    }

    /// Go `TikvHandlerTool.GetTable` (`pkg/server/handler/tikv_handler.go:188-199`).
    // go: TikvHandlerTool.GetTable L1
    pub async fn get_table(
        &self,
        db_name: &str,
        table_name: &str,
    ) -> Result<Arc<dyn PhysicalTable>, Error> {
        let schema = self.schema()?;
        let (tbl_name, partition_name) = extract_table_and_partition_name(table_name);
        let table_val = schema
            .table_by_name(
                Ctx::background(),
                &CIStr::new(db_name),
                &CIStr::new(tbl_name),
            )
            .await?;
        self.get_partition(table_val, partition_name)
    }

    /// Go `TikvHandlerTool.GetPartition` (`pkg/server/handler/tikv_handler.go:202-218`):
    /// preserves Go's `"is not a partitionted table"` spelling (`go-bug-kept`).
    // go: TikvHandlerTool.GetPartition L1
    pub fn get_partition(
        &self,
        table_val: TableRef,
        partition_name: &str,
    ) -> Result<Arc<dyn PhysicalTable>, Error> {
        if let Some(pt) = table_val.get_partitioned_table() {
            if partition_name.is_empty() {
                return Err(errors::new(
                    "work on partitioned table, please specify the table name like this: table(partition)",
                ));
            }
            let pid = find_partition_by_name(pt.meta(), partition_name)?;
            return pt.get_partition(pid).ok_or_else(|| {
                errors::new(format!("partition {partition_name} (id {pid}) not found"))
            });
        }
        if !partition_name.is_empty() {
            // go-bug-kept: Go spells "partitionted" (`pkg/server/handler/tikv_handler.go:215`).
            return Err(errors::new(format!(
                "{} is not a partitionted table",
                table_val.meta().name.o
            )));
        }
        table_val_into_physical(table_val)
    }

    /// Go `TikvHandlerTool.Schema` (`pkg/server/handler/tikv_handler.go:221-227`).
    // go: TikvHandlerTool.Schema L2 (uses injected InfoSchemaProvider instead of global session.GetDomain)
    pub fn schema(&self) -> Result<Arc<InfoSchemaV2>, Error> {
        let provider = self
            .info_schema_fn
            .as_ref()
            .ok_or_else(|| errors::new("domain InfoSchema is not available"))?;
        Ok(provider())
    }

    /// Go `TikvHandlerTool.HandleMvccGetByHex` (`pkg/server/handler/tikv_handler.go:230-244`).
    // go: TikvHandlerTool.HandleMvccGetByHex L1
    pub async fn handle_mvcc_get_by_hex(&self, hex_key: &str) -> Result<MvccKV, Error> {
        let encoded_key = decode_hex(hex_key)?;
        let mvcc = self
            .store
            .mvcc_storage()
            .ok_or_else(|| errors::new("storage does not expose MvccStorage"))?;
        let data = mvcc.get_mvcc_by_encoded_key(&encoded_key).await?;
        let region_id = self.get_region_id_by_key(&encoded_key).await?;
        Ok(MvccKV {
            key: hex_key.to_ascii_uppercase(),
            region_id,
            value: data,
        })
    }

    /// Go `TikvHandlerTool.GetRegionsMeta` (`pkg/server/handler/tikv_handler.go:255-280`).
    // go: TikvHandlerTool.GetRegionsMeta L1
    pub async fn get_regions_meta(&self, region_ids: &[u64]) -> Result<Vec<RegionMetaJson>, Error> {
        let diag = self
            .store
            .diag_storage()
            .ok_or_else(|| errors::new("storage does not expose DiagStorage"))?;
        let mut regions = Vec::with_capacity(region_ids.len());
        for &region_id in region_ids {
            let region = diag.get_region_with_leader_by_id(region_id).await?;
            let Some(r) = region else {
                return Err(errors::new(format!(
                    "region not found for regionID {}",
                    go_quote_uint_rune(region_id)
                )));
            };
            regions.push(RegionMetaJson::from_diag(&r));
        }
        Ok(regions)
    }
}

/// Formats `region_id` the way Go `fmt.Sprintf("%q", regionID)` does on an integer (`tikv_handler.go:270`).
fn go_quote_uint_rune(id: u64) -> String {
    let ch = u32::try_from(id)
        .ok()
        .and_then(char::from_u32)
        .unwrap_or('\u{FFFD}');
    match ch {
        '\'' => "'\\''".to_owned(),
        '\\' => "'\\\\'".to_owned(),
        '\x07' => "'\\a'".to_owned(),
        '\x08' => "'\\b'".to_owned(),
        '\x0c' => "'\\f'".to_owned(),
        '\n' => "'\\n'".to_owned(),
        '\r' => "'\\r'".to_owned(),
        '\t' => "'\\t'".to_owned(),
        '\x0b' => "'\\v'".to_owned(),
        c if (' '..='~').contains(&c) => format!("'{c}'"),
        c if (c as u32) < 0x100 => format!("'\\x{:02x}'", c as u32),
        c if (c as u32) <= 0xFFFF => format!("'\\u{:04x}'", c as u32),
        c => format!("'\\U{:08x}'", c as u32),
    }
}

/// Adapts a non-partitioned [`TableRef`] whose [`tidb_infoschema::table::Table::as_physical_table`]
/// is `Some` into an owned `Arc<dyn PhysicalTable>`.
fn table_val_into_physical(table_val: TableRef) -> Result<Arc<dyn PhysicalTable>, Error> {
    if table_val.as_physical_table().is_none() {
        return Err(errors::new(format!(
            "table {} is not a physical table",
            table_val.meta().name.o
        )));
    }
    Ok(Arc::new(PhysicalTableAdapter(table_val)))
}

struct PhysicalTableAdapter(TableRef);

impl tidb_infoschema::table::Table for PhysicalTableAdapter {
    fn cols(&self) -> &[tidb_infoschema::table::ColumnRef] {
        self.0.cols()
    }
    fn visible_cols(&self) -> &[tidb_infoschema::table::ColumnRef] {
        self.0.visible_cols()
    }
    fn hidden_cols(&self) -> &[tidb_infoschema::table::ColumnRef] {
        self.0.hidden_cols()
    }
    fn writable_cols(&self) -> &[tidb_infoschema::table::ColumnRef] {
        self.0.writable_cols()
    }
    fn deletable_cols(&self) -> &[tidb_infoschema::table::ColumnRef] {
        self.0.deletable_cols()
    }
    fn full_hidden_cols_and_visible_cols(&self) -> &[tidb_infoschema::table::ColumnRef] {
        self.0.full_hidden_cols_and_visible_cols()
    }
    fn indices(&self) -> &[IndexRef] {
        self.0.indices()
    }
    fn deletable_indices(&self) -> &[IndexRef] {
        self.0.deletable_indices()
    }
    fn record_prefix(&self) -> &tidb_kv::key::Key {
        self.0.record_prefix()
    }
    fn index_prefix(&self) -> &tidb_kv::key::Key {
        self.0.index_prefix()
    }
    fn allocators(&self) -> tidb_infoschema::autoid::Allocators {
        self.0.allocators()
    }
    fn meta(&self) -> &Arc<tidb_model::TableInfo> {
        self.0.meta()
    }
    fn type_(&self) -> tidb_infoschema::table::Type {
        self.0.type_()
    }
    fn get_partitioned_table(&self) -> Option<&dyn tidb_infoschema::table::PartitionedTable> {
        self.0.get_partitioned_table()
    }
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }
    fn as_cached_table(&self) -> Option<&dyn tidb_infoschema::table::CachedTable> {
        self.0.as_cached_table()
    }
    fn mem_size(&self) -> u64 {
        self.0.mem_size()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self.0.as_any()
    }
}

impl PhysicalTable for PhysicalTableAdapter {
    fn get_physical_id(&self) -> i64 {
        self.0
            .as_physical_table()
            .map_or(self.0.meta().id, PhysicalTable::get_physical_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use tidb_base::mysql;
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_kv::diag::DiagStorage;
    use tidb_kv::kv::{KvFuture, MvccInfo, MvccStorage, Oracle, Snapshot, Transaction, TxnOption};
    use tidb_kv::version::Version;
    use tidb_model::{
        DBInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo,
    };
    use tidb_types::field_type::new_field_type;

    use super::super::value::parse_query;

    struct MockStorage {
        regions_by_id: HashMap<u64, DiagRegionWithLeader>,
        locate_region_id: u64,
        mvcc_by_key: Mutex<HashMap<Vec<u8>, MvccGetByKeyResponse>>,
        seen_mvcc_keys: Mutex<Vec<Vec<u8>>>,
    }

    impl MockStorage {
        fn new() -> Arc<Self> {
            let mut regions_by_id = HashMap::new();
            regions_by_id.insert(
                42,
                DiagRegionWithLeader {
                    id: 42,
                    start_key: b"a".to_vec(),
                    end_key: b"z".to_vec(),
                    conf_ver: 3,
                    version: 7,
                    peers: vec![
                        DiagRegionPeer {
                            id: 43,
                            store_id: 1,
                            role: 0,
                            is_witness: false,
                        },
                        DiagRegionPeer {
                            id: 44,
                            store_id: 2,
                            role: 0,
                            is_witness: true,
                        },
                    ],
                    leader: Some(DiagRegionPeer {
                        id: 43,
                        store_id: 1,
                        role: 0,
                        is_witness: false,
                    }),
                },
            );
            Arc::new(Self {
                regions_by_id,
                locate_region_id: 42,
                mvcc_by_key: Mutex::new(HashMap::new()),
                seen_mvcc_keys: Mutex::new(Vec::new()),
            })
        }
    }

    impl DiagStorage for MockStorage {
        fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<tidb_kv::diag::DiagStoreMeta>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<tidb_kv::diag::DiagStoreMeta>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_store(&self, _: u64) -> KvFuture<'_, tidb_kv::diag::DiagStoreMeta> {
            Box::pin(async { Err(errors::new("unimplemented")) })
        }
        fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<tidb_kv::diag::DiagRegionInfo>> {
            Box::pin(async { Ok(None) })
        }
        fn get_members(&self) -> KvFuture<'_, tidb_kv::diag::DiagPdMembers> {
            Box::pin(async { Err(errors::new("unimplemented")) })
        }
        fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn pd_http_get<'a>(
            &'a self,
            _: &'a str,
            _: &'a [(&'a str, &'a str)],
            _: Option<&'a [u8]>,
            _: std::time::Duration,
        ) -> KvFuture<'a, tidb_kv::diag::DiagHttpResponse> {
            Box::pin(async { Err(errors::new("unimplemented")) })
        }
        fn http_get_node<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: &'a [(&'a str, &'a str)],
            _: Option<&'a [u8]>,
            _: std::time::Duration,
        ) -> KvFuture<'a, tidb_kv::diag::DiagHttpResponse> {
            Box::pin(async { Err(errors::new("unimplemented")) })
        }
        fn list_resource_groups(&self) -> KvFuture<'_, Vec<tidb_kv::diag::DiagResourceGroup>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_lock_wait_info<'a>(
            &'a self,
            _: &'a str,
            _: std::time::Duration,
        ) -> KvFuture<'a, Vec<tidb_kv::diag::DiagLockWaitEntry>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_ti_flash_system_table<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: std::time::Duration,
        ) -> KvFuture<'a, Vec<u8>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn fetch_server_info<'a>(
            &'a self,
            _: &'a str,
            _: i32,
            _: std::time::Duration,
        ) -> KvFuture<'a, Vec<tidb_kv::diag::DiagServerInfoItem>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn search_log<'a>(
            &'a self,
            _: &'a str,
            _: tidb_kv::diag::DiagSearchLogRequest,
        ) -> KvFuture<'a, tidb_kv::diag::DiagLogStream> {
            Box::pin(async { Err(errors::new("unimplemented")) })
        }
        fn locate_region_by_key<'a>(&'a self, _: &'a [u8]) -> KvFuture<'a, DiagRegionWithLeader> {
            let id = self.locate_region_id;
            Box::pin(async move {
                Ok(DiagRegionWithLeader {
                    id,
                    ..Default::default()
                })
            })
        }
        fn get_region_with_leader_by_id(
            &self,
            region_id: u64,
        ) -> KvFuture<'_, Option<DiagRegionWithLeader>> {
            let res = self.regions_by_id.get(&region_id).cloned();
            Box::pin(async move { Ok(res) })
        }
    }

    impl MvccStorage for MockStorage {
        fn get_mvcc_by_encoded_key_with_ts<'a>(
            &'a self,
            _: &'a [u8],
            _: u64,
        ) -> KvFuture<'a, MvccInfo> {
            Box::pin(async { Ok(MvccInfo::default()) })
        }
        fn get_mvcc_by_encoded_key<'a>(
            &'a self,
            encoded_key: &'a [u8],
        ) -> KvFuture<'a, MvccGetByKeyResponse> {
            self.seen_mvcc_keys
                .lock()
                .unwrap()
                .push(encoded_key.to_vec());
            let resp = self
                .mvcc_by_key
                .lock()
                .unwrap()
                .get(encoded_key)
                .cloned()
                .unwrap_or_default();
            Box::pin(async move { Ok(resp) })
        }
    }

    impl Storage for MockStorage {
        fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(errors::new("unimplemented")) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock-uuid".to_owned()
        }
        fn current_version(&self, _: &str) -> KvFuture<'_, Version> {
            Box::pin(async { Ok(Version { ver: 1 }) })
        }
        fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
            None
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn diag_storage(&self) -> Option<&dyn DiagStorage> {
            Some(self)
        }
        fn mvcc_storage(&self) -> Option<&dyn MvccStorage> {
            Some(self)
        }
    }

    async fn build_test_is() -> Arc<InfoSchemaV2> {
        let mut c_id_ft = new_field_type(mysql::TypeLonglong);
        c_id_ft.add_flag(mysql::PriKeyFlag);
        let c_id = ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: c_id_ft,
            state: StatePublic,
            ..Default::default()
        };

        let mut c_k_ft = new_field_type(mysql::TypeVarchar);
        c_k_ft.set_flen(64);
        let c_k = ColumnInfo {
            id: 2,
            name: CIStr::new("k"),
            offset: 1,
            field_type: c_k_ft,
            state: StatePublic,
            ..Default::default()
        };

        let idx_k = IndexInfo {
            id: 1,
            name: CIStr::new("idx_k"),
            state: StatePublic,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 1,
                length: tidb_parser::types::UnspecifiedLength,
                use_changing_type: false,
            }]),
            ..Default::default()
        };

        let t_int = TableInfo {
            id: 100,
            name: CIStr::new("t_int"),
            state: StatePublic,
            pk_is_handle: true,
            columns: Some(vec![Arc::new(c_id.clone()), Arc::new(c_k.clone())]),
            indices: Some(vec![Arc::new(idx_k)]),
            ..Default::default()
        };

        // Table 2: clustered common handle table on `k`.
        let pk_common = IndexInfo {
            id: 1,
            name: CIStr::new("PRIMARY"),
            primary: true,
            unique: true,
            state: StatePublic,
            columns: Some(vec![IndexColumn {
                name: CIStr::new("k"),
                offset: 0,
                length: 4,
                use_changing_type: false,
            }]),
            ..Default::default()
        };

        let mut c_ck = c_k.clone();
        c_ck.offset = 0;
        let t_ch = TableInfo {
            id: 101,
            name: CIStr::new("t_ch"),
            state: StatePublic,
            is_common_handle: true,
            columns: Some(vec![Arc::new(c_ck)]),
            indices: Some(vec![Arc::new(pk_common)]),
            ..Default::default()
        };

        // Table 3: partitioned table with partition p0 (id 201).
        let mut t_part = t_int.clone();
        t_part.id = 200;
        t_part.name = CIStr::new("t_part");
        t_part.partition = Some(Box::new(PartitionInfo {
            enable: true,
            definitions: Some(vec![PartitionDefinition {
                id: 201,
                name: CIStr::new("p0"),
                ..Default::default()
            }]),
            ..Default::default()
        }));

        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::new(t_int), Arc::new(t_ch), Arc::new(t_part)]);

        let mut builder = new_builder(None, None, new_data());
        let _ = builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await;
        Arc::new(builder.build(u64::MAX).await)
    }

    #[tokio::test]
    async fn tikv_handler_tool_handles_tables_partitions_handles_mvcc_and_regions_meta() {
        let store = MockStorage::new();
        let is = build_test_is().await;
        let is_clone = Arc::clone(&is);
        let tool = new_tikv_handler_tool(
            Arc::clone(&store) as Arc<dyn Storage>,
            Some(Arc::new(move || Arc::clone(&is_clone))),
        );

        // 1. GetTableID / GetTable / GetPartition (incl. Go "partitionted" typo & missing partition error)
        assert_eq!(tool.get_table_id("test", "t_int").await.unwrap(), 100);
        assert_eq!(tool.get_table_id("test", "t_part(p0)").await.unwrap(), 201);
        let err_need_part = tool.get_table("test", "t_part").await.err().unwrap();
        assert_eq!(
            err_need_part.to_string(),
            "work on partitioned table, please specify the table name like this: table(partition)"
        );
        let err_not_part = tool.get_table("test", "t_int(p0)").await.err().unwrap();
        assert_eq!(
            err_not_part.to_string(),
            "t_int is not a partitionted table"
        );

        // 2. GetHandle: int handle vs clustered common handle (with prefix truncation)
        let tbl_int = tool.get_table("test", "t_int").await.unwrap();
        let h_int = tool
            .get_handle(tbl_int.as_ref(), Some("123"), &QueryValues::new())
            .unwrap();
        assert!(h_int.is_int());
        assert_eq!(h_int.int_value(), 123);

        let tbl_ch = tool.get_table("test", "t_ch").await.unwrap();
        let err_int_on_ch = tool
            .get_handle(tbl_ch.as_ref(), Some("123"), &QueryValues::new())
            .unwrap_err();
        assert!(err_int_on_ch.to_string().contains("clustered index tables"));
        let ch_vals = parse_query("k=abcdef", true).unwrap();
        let h_ch = tool.get_handle(tbl_ch.as_ref(), None, &ch_vals).unwrap();
        assert!(!h_ch.is_int());

        // 3. formValue2DatumRow: NULL (`?k`), empty (`?k=`), multi-value error, missing error
        let utc = tidb_base::gostd::time::utc();
        let sc = new_stmt_ctx_with_time_zone(utc);
        let col_k = tbl_int.meta().cols()[1].unwrap().as_ref();
        let q_null = parse_query("k", true).unwrap();
        let d_null = tool.form_value2_datum_row(&sc, &q_null, &[col_k]).unwrap();
        assert!(d_null[0].is_null());
        let q_empty = parse_query("k=", true).unwrap();
        let d_empty = tool.form_value2_datum_row(&sc, &q_empty, &[col_k]).unwrap();
        assert_eq!(d_empty[0].get_string(), b"");
        let q_multi = parse_query("k=a&k=b", true).unwrap();
        assert!(
            tool.form_value2_datum_row(&sc, &q_multi, &[col_k])
                .unwrap_err()
                .to_string()
                .contains("Invalid query form for column 'k'")
        );
        assert!(
            tool.form_value2_datum_row(&sc, &QueryValues::new(), &[col_k])
                .unwrap_err()
                .to_string()
                .contains("Missing value for index column k.")
        );

        // 4. GetMvccByIdxValue returns [idxData, tempIdxData]
        let idx = tbl_int
            .indices()
            .iter()
            .find(|i| i.meta().name.l == "idx_k")
            .unwrap();
        let q_idx = parse_query("k=hello", true).unwrap();
        let pair = tool
            .get_mvcc_by_idx_value(idx, &q_idx, &[col_k], Some(&Handle::Int(IntHandle(5))))
            .await
            .unwrap();
        assert_eq!(pair.len(), 2);
        assert_ne!(pair[0].key, pair[1].key, "temp index key must differ");
        assert_eq!(pair[0].region_id, 42);
        assert_eq!(pair[1].region_id, 42);

        // 5. HandleMvccGetByHex + uppercase output
        let hex_res = tool.handle_mvcc_get_by_hex("748000ab").await.unwrap();
        assert_eq!(hex_res.key, "748000AB");
        assert_eq!(hex_res.region_id, 42);

        // 6. GetRegionsMeta + JSON omitempty rules (`role: 0` & `is_witness: false` omitted; `is_witness: true` emitted)
        let metas = tool.get_regions_meta(&[42]).await.unwrap();
        assert_eq!(metas.len(), 1);
        let meta_json = serde_json::to_string(&metas[0]).unwrap();
        assert!(
            !meta_json.contains("\"role\""),
            "zero role must be omitted: {meta_json}"
        );
        assert!(
            meta_json.contains("\"id\":43,\"store_id\":1}")
                && meta_json.contains("\"id\":44,\"store_id\":2,\"is_witness\":true}"),
            "is_witness omitempty mismatch: {meta_json}"
        );
        assert!(meta_json.contains("\"conf_ver\":3"), "{meta_json}");
        let err_missing_reg = tool.get_regions_meta(&[999]).await.unwrap_err();
        assert!(
            err_missing_reg
                .to_string()
                .contains("region not found for regionID"),
            "{err_missing_reg}"
        );
    }

    #[test]
    fn decode_hex_matches_go_error_order_and_formatting() {
        assert_eq!(
            decode_hex("748000ab").unwrap(),
            vec![0x74, 0x80, 0x00, 0xab]
        );
        // Invalid byte wins over odd length (matches Go encoding/hex.Decode).
        assert_eq!(
            decode_hex("G").unwrap_err().to_string(),
            "encoding/hex: invalid byte: U+0047 'G'"
        );
        assert_eq!(
            decode_hex("0G").unwrap_err().to_string(),
            "encoding/hex: invalid byte: U+0047 'G'"
        );
        assert_eq!(
            decode_hex("00G").unwrap_err().to_string(),
            "encoding/hex: invalid byte: U+0047 'G'"
        );
        // Odd length with all valid hex digits reports odd length.
        assert_eq!(
            decode_hex("0").unwrap_err().to_string(),
            "encoding/hex: odd length hex string"
        );
        // Non-printable bytes omit the quoted rune (`%#U`).
        assert_eq!(
            decode_hex("\x000").unwrap_err().to_string(),
            "encoding/hex: invalid byte: U+0000"
        );
        assert_eq!(
            decode_hex("\n0").unwrap_err().to_string(),
            "encoding/hex: invalid byte: U+000A"
        );
        assert_eq!(
            decode_hex("\x7f0").unwrap_err().to_string(),
            "encoding/hex: invalid byte: U+007F"
        );
    }
}
