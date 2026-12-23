//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! HTTP status-port handlers for table regions, key ranges, disk usage, and region inspection
//! (`/tables/{db}/{table}/{regions,ranges,disk-usage}`, `/regions/{meta,hot,{regionID}}`,
//! block `D03.2` S2b, `specs/D03.2-http-status/spec.md` §5.5 & §6.1).

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine as _;
use serde::Serialize;
use tidb_base::{Error, errors};
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::metadef::is_mem_db;
use tidb_infoschema::table::TableRef;
use tidb_model::{IndexInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_store::driver::helper::{
    FrameItem, HOT_READ, HOT_WRITE, Helper, HotTableIndex, RegionFrameMatcher, RegionFrameRange,
    RegionMetric, new_region_frame_range,
};
use tidb_tablecodec::tablecodec::{
    encode_table_index_prefix, encode_table_prefix, gen_table_index_prefix,
    gen_table_record_prefix, get_table_handle_key_range, get_table_index_key_range,
};

use super::tikv_tool::{RegionMetaJson, TikvHandlerTool};
use super::util::{HttpResponse, extract_table_and_partition_name, write_data, write_error};
use super::value::parse_int_base0_go;

/// Operation for getting regions of a table (`tikv_handler.go:208`).
pub const OP_TABLE_REGIONS: &str = "regions";
/// Operation for getting key ranges of a table (`tikv_handler.go:210`).
pub const OP_TABLE_RANGES: &str = "ranges";
/// Operation for getting disk usage of a table (`tikv_handler.go:212`).
pub const OP_TABLE_DISK_USAGE: &str = "disk-usage";

/// Default backoff budget in milliseconds for region scans (5000 ms).
const REGION_SCAN_BACKOFF_MS: u64 = 5000;
const META_REGION_BACKOFF_MS: u64 = 500;

// glue: lowercase hex encoder for RangeDetail
fn encode_lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

// glue: nullable standard base64 encoder matching Go encoding/json []byte
fn encode_b64_nullable(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        None
    } else {
        Some(base64::engine::general_purpose::STANDARD.encode(bytes))
    }
}

// glue: serde skip_serializing_if predicate for omitempty int64
fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

/// Go `tikvhandler.RangeDetail` (`tikv_handler.go:323-328`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RangeDetail {
    pub start_key: Option<String>,
    pub end_key: Option<String>,
    pub start_key_hex: String,
    pub end_key_hex: String,
}

/// Go `createRangeDetail` (`tikv_handler.go:330-337`).
// go: createRangeDetail L1
pub fn create_range_detail(start: &[u8], end: &[u8]) -> RangeDetail {
    RangeDetail {
        start_key: encode_b64_nullable(start),
        end_key: encode_b64_nullable(end),
        start_key_hex: encode_lower_hex(start),
        end_key_hex: encode_lower_hex(end),
    }
}

/// Go `tikvhandler.TableRanges` (`tikv_handler.go:341-348`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TableRanges {
    pub name: String,
    pub id: i64,
    pub table: RangeDetail,
    pub record: RangeDetail,
    pub index: RangeDetail,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub indices: BTreeMap<String, RangeDetail>,
}

/// Go `createTableRanges` (`tikv_handler.go:1308-1329`).
// go: createTableRanges L1
pub fn create_table_ranges(tbl_id: i64, tbl_name: &str, indices: &[Arc<IndexInfo>]) -> TableRanges {
    let index_prefix = gen_table_index_prefix(tbl_id);
    let record_prefix = gen_table_record_prefix(tbl_id);
    let table_start = encode_table_prefix(tbl_id);
    let table_end = encode_table_prefix(tbl_id + 1);
    let mut index_ranges = BTreeMap::new();
    for index in indices {
        let start = encode_table_index_prefix(tbl_id, index.id);
        let end = encode_table_index_prefix(tbl_id, index.id + 1);
        index_ranges.insert(index.name.o.clone(), create_range_detail(&start, &end));
    }
    TableRanges {
        name: tbl_name.to_owned(),
        id: tbl_id,
        table: create_range_detail(&table_start, &table_end),
        record: create_range_detail(&record_prefix, &table_end),
        index: create_range_detail(&index_prefix, &record_prefix),
        indices: index_ranges,
    }
}

/// Go `tikvhandler.IndexRegions` (`tikv_handler.go:351-355`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct IndexRegions {
    pub name: String,
    pub id: i64,
    pub regions: Vec<RegionMetaJson>,
}

/// Go `tikvhandler.TableRegions` (`tikv_handler.go:315-320`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TableRegions {
    pub name: String,
    pub id: i64,
    pub record_regions: Vec<RegionMetaJson>,
    pub indices: Vec<IndexRegions>,
}

/// Go `helper.FrameItem` JSON encoding (`pkg/store/helper/helper.go:353-362`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FrameItemJson {
    pub db_name: String,
    pub table_name: String,
    pub table_id: i64,
    pub is_record: bool,
    #[serde(skip_serializing_if = "is_zero_i64")]
    pub record_id: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub index_name: String,
    #[serde(skip_serializing_if = "is_zero_i64")]
    pub index_id: i64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub index_values: Vec<String>,
}

impl From<FrameItem> for FrameItemJson {
    // glue: projects helper FrameItem to JSON DTO
    fn from(f: FrameItem) -> Self {
        Self {
            db_name: f.db_name,
            table_name: f.table_name,
            table_id: f.table_id,
            is_record: f.is_record,
            record_id: f.record_id,
            index_name: f.index_name,
            index_id: f.index_id,
            index_values: f.index_values,
        }
    }
}

/// Go `tikvhandler.RegionDetail` (`tikv_handler.go:359-363`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RegionDetail {
    #[serde(flatten)]
    pub range: RangeDetail,
    pub region_id: u64,
    pub frames: Option<Vec<FrameItemJson>>,
}

impl RegionDetail {
    /// Go `RegionDetail.addTableInRange` (`tikv_handler.go:367-396`).
    // go: RegionDetail.addTableInRange L1
    pub fn add_table_in_range(
        &mut self,
        db_name: &str,
        cur_table: &TableInfo,
        r: &mut RegionFrameRange,
    ) {
        let t_name = cur_table.name.o.as_str();
        let t_id = cur_table.id;
        let pi = cur_table.get_partition_info();
        let is_common_handle = cur_table.is_common_handle;
        let indices = cur_table.indices.as_deref().unwrap_or(&[]);

        for index in indices {
            if index.primary && is_common_handle {
                continue;
            }
            if let Some(pi) = pi {
                for def in pi.definitions.as_deref().unwrap_or(&[]) {
                    let part_name = format!("{t_name}({})", def.name.o);
                    if let Some(f) =
                        r.get_index_frame(def.id, index.id, db_name, &part_name, &index.name.o)
                    {
                        self.frames
                            .get_or_insert_with(Vec::new)
                            .push(FrameItemJson::from(f));
                    }
                }
            } else if let Some(f) =
                r.get_index_frame(t_id, index.id, db_name, t_name, &index.name.o)
            {
                self.frames
                    .get_or_insert_with(Vec::new)
                    .push(FrameItemJson::from(f));
            }
        }

        if let Some(pi) = pi {
            for def in pi.definitions.as_deref().unwrap_or(&[]) {
                let part_name = format!("{t_name}({})", def.name.o);
                if let Some(f) = r.get_record_frame(def.id, db_name, &part_name, is_common_handle) {
                    self.frames
                        .get_or_insert_with(Vec::new)
                        .push(FrameItemJson::from(f));
                }
            }
        } else if let Some(f) = r.get_record_frame(t_id, db_name, t_name, is_common_handle) {
            self.frames
                .get_or_insert_with(Vec::new)
                .push(FrameItemJson::from(f));
        }
    }
}

/// Go `helper.RegionMetric` JSON encoding (`pkg/store/helper/helper.go:293-297`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RegionMetricJson {
    pub flow_bytes: u64,
    pub max_hot_degree: i64,
    pub region_count: i64,
}

impl From<&RegionMetric> for RegionMetricJson {
    // glue: projects helper RegionMetric to JSON DTO
    fn from(m: &RegionMetric) -> Self {
        Self {
            flow_bytes: m.flow_bytes,
            max_hot_degree: m.max_hot_degree,
            region_count: m.count,
        }
    }
}

/// Go `helper.HotTableIndex` JSON encoding (`pkg/store/helper/helper.go:372-380`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HotTableIndexJson {
    pub region_id: u64,
    pub region_metric: Option<RegionMetricJson>,
    pub db_name: String,
    pub table_name: String,
    pub table_id: i64,
    pub index_name: String,
    pub index_id: i64,
}

impl From<HotTableIndex> for HotTableIndexJson {
    // glue: projects helper HotTableIndex to JSON DTO
    fn from(h: HotTableIndex) -> Self {
        Self {
            region_id: h.region_id,
            region_metric: h.region_metric.as_ref().map(RegionMetricJson::from),
            db_name: h.db_name,
            table_name: h.table_name,
            table_id: h.table_id,
            index_name: h.index_name,
            index_id: h.index_id,
        }
    }
}

#[derive(Serialize)]
struct HotRegionsResponse {
    read: Vec<HotTableIndexJson>,
    write: Vec<HotTableIndexJson>,
}

/// Go `tikvhandler.TableHandler` (`tikv_handler.go:135-143`).
pub struct TableHandler {
    tool: TikvHandlerTool,
    op: &'static str,
}

/// Go `tikvhandler.NewTableHandler` (`tikv_handler.go:141-143`).
// go: NewTableHandler L1
pub fn new_table_handler(tool: TikvHandlerTool, op: &'static str) -> TableHandler {
    TableHandler { tool, op }
}

impl TableHandler {
    /// Go `TableHandler.ServeHTTP` (`tikv_handler.go:1041-1083`).
    // go: TableHandler.ServeHTTP L1
    pub async fn serve_http(&self, db_name: &str, raw_table_name: &str) -> HttpResponse {
        let schema = match self.tool.schema() {
            Ok(s) => s,
            Err(err) => return write_error(&err.to_string()),
        };
        let (table_name, _partition_name) = extract_table_and_partition_name(raw_table_name);
        let table_val = match schema
            .table_by_name(
                Ctx::background(),
                &CIStr::new(db_name),
                &CIStr::new(table_name),
            )
            .await
        {
            Ok(t) => t,
            Err(err) => return write_error(&err.to_string()),
        };

        match self.op {
            OP_TABLE_REGIONS => self.handle_region_request(&table_val).await,
            OP_TABLE_RANGES => self.handle_range_request(&table_val),
            OP_TABLE_DISK_USAGE => self.handle_disk_usage_request(&table_val).await,
            _ => write_error("method not found"),
        }
    }

    /// Go `TableHandler.handleRegionRequest` (`tikv_handler.go:1280-1306`).
    // go: TableHandler.handleRegionRequest L1
    async fn handle_region_request(&self, tbl: &TableRef) -> HttpResponse {
        let meta = tbl.meta();
        if let Some(pi) = meta.get_partition_info() {
            let defs = pi.definitions.as_deref().unwrap_or(&[]);
            if defs.is_empty() {
                return write_data(&Option::<Vec<TableRegions>>::None);
            }
            let mut data = Vec::with_capacity(defs.len());
            for def in defs {
                match self.get_regions_by_id(tbl, def.id, &def.name.o).await {
                    Ok(tr) => data.push(tr),
                    Err(err) => return write_error(&err.to_string()),
                }
            }
            return write_data(&data);
        }

        match self.get_regions_by_id(tbl, meta.id, &meta.name.o).await {
            Ok(tr) => write_data(&tr),
            Err(err) => write_error(&err.to_string()),
        }
    }

    /// Go `TableHandler.handleRangeRequest` (`tikv_handler.go:1331-1345`).
    // go: TableHandler.handleRangeRequest L1
    fn handle_range_request(&self, tbl: &TableRef) -> HttpResponse {
        let meta = tbl.meta();
        let indices = meta.indices.as_deref().unwrap_or(&[]);
        if let Some(pi) = meta.get_partition_info() {
            let defs = pi.definitions.as_deref().unwrap_or(&[]);
            if defs.is_empty() {
                return write_data(&Option::<Vec<TableRanges>>::None);
            }
            let data: Vec<TableRanges> = defs
                .iter()
                .map(|def| create_table_ranges(def.id, &def.name.o, indices))
                .collect();
            return write_data(&data);
        }

        write_data(&create_table_ranges(meta.id, &meta.name.o, indices))
    }

    /// Go `TableHandler.getRegionsByID` (`tikv_handler.go:1347-1398`).
    // go: TableHandler.getRegionsByID L2 (uses DiagStorage::load_regions_with_leader over raw table/index key ranges)
    async fn get_regions_by_id(
        &self,
        tbl: &TableRef,
        id: i64,
        name: &str,
    ) -> Result<TableRegions, Error> {
        let diag = self
            .tool
            .store()
            .diag_storage()
            .ok_or_else(|| errors::new("storage does not expose DiagStorage"))?;

        let (start_key, end_key) = get_table_handle_key_range(id);
        let regions = diag
            .load_regions_with_leader(&start_key, &end_key, REGION_SCAN_BACKOFF_MS)
            .await?;
        let record_regions: Vec<RegionMetaJson> =
            regions.iter().map(RegionMetaJson::from_diag).collect();

        let tbl_indices = tbl.indices();
        let mut indices = Vec::with_capacity(tbl_indices.len());
        for index in tbl_indices {
            let index_id = index.meta().id;
            let index_name = index.meta().name.o.clone();
            let (idx_start, idx_end) = get_table_index_key_range(id, index_id);
            let idx_regions = diag
                .load_regions_with_leader(&idx_start, &idx_end, REGION_SCAN_BACKOFF_MS)
                .await?;
            indices.push(IndexRegions {
                name: index_name,
                id: index_id,
                regions: idx_regions.iter().map(RegionMetaJson::from_diag).collect(),
            });
        }

        Ok(TableRegions {
            name: name.to_owned(),
            id,
            record_regions,
            indices,
        })
    }

    /// Go `TableHandler.handleDiskUsageRequest` (`tikv_handler.go:1400-1407`).
    // go: TableHandler.handleDiskUsageRequest L1
    async fn handle_disk_usage_request(&self, tbl: &TableRef) -> HttpResponse {
        let helper = Helper::from_storage(Arc::clone(self.tool.store()));
        match helper.get_pd_region_stats(tbl.meta().id, false).await {
            Ok(stats) => write_data(&stats.storage_size),
            Err(err) => write_error(&err.to_string()),
        }
    }
}

/// Target mode for [`RegionHandler::serve_http`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegionRoute<'a> {
    Meta,
    Hot,
    ById(&'a str),
}

/// Go `tikvhandler.RegionHandler` (`tikv_handler.go:125-132`).
pub struct RegionHandler {
    tool: TikvHandlerTool,
}

/// Go `tikvhandler.NewRegionHandler` (`tikv_handler.go:130-132`).
// go: NewRegionHandler L1
pub fn new_region_handler(tool: TikvHandlerTool) -> RegionHandler {
    RegionHandler { tool }
}

impl RegionHandler {
    /// Go `RegionHandler.ServeHTTP` (`tikv_handler.go:1410-1507`).
    // go: RegionHandler.ServeHTTP L1
    pub async fn serve_http(&self, route: RegionRoute<'_>) -> HttpResponse {
        match route {
            RegionRoute::Meta => self.serve_meta().await,
            RegionRoute::Hot => self.serve_hot().await,
            RegionRoute::ById(region_id_str) => self.serve_by_id(region_id_str).await,
        }
    }

    async fn serve_meta(&self) -> HttpResponse {
        let Some(diag) = self.tool.store().diag_storage() else {
            return write_error("storage does not expose DiagStorage");
        };
        let regions = match diag
            .load_regions_with_leader(b"m", b"n", META_REGION_BACKOFF_MS)
            .await
        {
            Ok(r) => r,
            Err(err) => return write_error(&err.to_string()),
        };
        let ids: Vec<u64> = regions.iter().map(|r| r.id).collect();
        match self.tool.get_regions_meta(&ids).await {
            Ok(meta) => write_data(&meta),
            Err(err) => write_error(&err.to_string()),
        }
    }

    async fn serve_hot(&self) -> HttpResponse {
        let schema = match self.tool.schema() {
            Ok(s) => s,
            Err(err) => return write_error(&err.to_string()),
        };
        let helper = Helper::from_storage(Arc::clone(self.tool.store()));
        let hot_read = match helper.scrape_hot_info(HOT_READ, &schema, None).await {
            Ok(v) => v.into_iter().map(HotTableIndexJson::from).collect(),
            Err(err) => return write_error(&err.to_string()),
        };
        let hot_write = match helper.scrape_hot_info(HOT_WRITE, &schema, None).await {
            Ok(v) => v.into_iter().map(HotTableIndexJson::from).collect(),
            Err(err) => return write_error(&err.to_string()),
        };
        write_data(&HotRegionsResponse {
            read: hot_read,
            write: hot_write,
        })
    }

    async fn serve_by_id(&self, region_id_str: &str) -> HttpResponse {
        let region_id_int = match parse_int_base0_go(region_id_str) {
            Ok(v) => v,
            Err(err) => return write_error(&err),
        };
        let region_id = region_id_int as u64;

        let Some(diag) = self.tool.store().diag_storage() else {
            return write_error("storage does not expose DiagStorage");
        };
        let region = match diag.get_region_with_leader_by_id(region_id).await {
            Ok(Some(r)) => r,
            Ok(None) => return write_error(&format!("region not found for regionID {region_id}")),
            Err(err) => return write_error(&err.to_string()),
        };

        let mut frame_range = match new_region_frame_range(&region.start_key, &region.end_key) {
            Ok(fr) => fr,
            Err(err) => return write_error(&err.to_string()),
        };

        let mut region_detail = RegionDetail {
            range: create_range_detail(&region.start_key, &region.end_key),
            region_id,
            frames: None,
        };

        let schema = match self.tool.schema() {
            Ok(s) => s,
            Err(err) => return write_error(&err.to_string()),
        };
        for db_name in schema.all_schema_names() {
            if is_mem_db(&db_name.l) {
                continue;
            }
            let tables = match schema.schema_table_infos(Ctx::background(), &db_name).await {
                Ok(Some(ts)) => ts,
                Ok(None) => Vec::new(),
                Err(err) => return write_error(&err.to_string()),
            };
            for table_val in &tables {
                region_detail.add_table_in_range(&db_name.o, table_val, &mut frame_range);
            }
        }

        write_data(&region_detail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_model::{IndexColumn, PartitionDefinition, PartitionInfo};

    #[test]
    fn create_range_detail_encodes_base64_and_lower_hex_and_null_for_empty() {
        let empty = create_range_detail(&[], &[]);
        assert_eq!(empty.start_key, None);
        assert_eq!(empty.end_key, None);
        assert_eq!(empty.start_key_hex, "");
        assert_eq!(empty.end_key_hex, "");

        let non_empty = create_range_detail(
            b"t\x80\x00\x00\x00\x00\x00\x00\x0a",
            b"t\x80\x00\x00\x00\x00\x00\x00\x0b",
        );
        assert_eq!(non_empty.start_key_hex, "74800000000000000a");
        assert_eq!(non_empty.end_key_hex, "74800000000000000b");
        assert_eq!(non_empty.start_key.as_deref(), Some("dIAAAAAAAAAK"));
        assert_eq!(non_empty.end_key.as_deref(), Some("dIAAAAAAAAAL"));
    }

    #[test]
    fn create_table_ranges_matches_go_prefixes_and_omits_empty_indices() {
        let plain = create_table_ranges(100, "t1", &[]);
        let js = super::super::util::marshal_go_indent_1(&plain).unwrap();
        assert!(!js.contains("\"indices\""));
        assert!(js.contains("\"name\": \"t1\""));
        assert!(js.contains("\"id\": 100"));

        let idx = Arc::new(IndexInfo {
            id: 2,
            name: CIStr::new("idx_a"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("a"),
                offset: 0,
                length: -1,
                use_changing_type: false,
            }]),
            ..Default::default()
        });
        let with_idx = create_table_ranges(100, "t1", &[idx]);
        assert!(with_idx.indices.contains_key("idx_a"));
        let start = encode_table_index_prefix(100, 2);
        let end = encode_table_index_prefix(100, 3);
        assert_eq!(
            with_idx.indices["idx_a"].start_key_hex,
            encode_lower_hex(&start)
        );
        assert_eq!(
            with_idx.indices["idx_a"].end_key_hex,
            encode_lower_hex(&end)
        );
    }

    #[test]
    fn add_table_in_range_handles_common_handle_and_partitions() {
        let mut fr = new_region_frame_range(&[], &[]).unwrap();
        let mut detail = RegionDetail {
            range: create_range_detail(&[], &[]),
            region_id: 42,
            frames: None,
        };
        let tbl = TableInfo {
            id: 50,
            name: CIStr::new("tp"),
            is_common_handle: true,
            indices: Some(vec![
                Arc::new(IndexInfo {
                    id: 1,
                    name: CIStr::new("PRIMARY"),
                    primary: true,
                    ..Default::default()
                }),
                Arc::new(IndexInfo {
                    id: 2,
                    name: CIStr::new("idx_b"),
                    primary: false,
                    ..Default::default()
                }),
            ]),
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![PartitionDefinition {
                    id: 51,
                    name: CIStr::new("p0"),
                    ..Default::default()
                }]),
                ..Default::default()
            })),
            ..Default::default()
        };
        detail.add_table_in_range("test", &tbl, &mut fr);
        let frames = detail.frames.expect("expected frames");
        // PRIMARY skipped for common handle; idx_b + record emitted for p0
        assert_eq!(frames.len(), 2);
        assert!(!frames[0].is_record);
        assert_eq!(frames[0].table_name, "tp(p0)");
        assert_eq!(frames[0].index_name, "idx_b");
        assert!(frames[1].is_record);
        assert_eq!(frames[1].table_name, "tp(p0)");
        assert_eq!(frames[1].index_name, "PRIMARY");
    }
}
