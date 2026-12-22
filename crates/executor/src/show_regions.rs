//! Region metadata loading, key decoding, and scheduling-state helpers for
//! `SHOW TABLE ... [INDEX ...] REGIONS` (`D12.15` Slice P1, mirroring
//! `pkg/executor/split.go:623-850` and `pkg/executor/show_placement.go:486-497`).
//!
//! Kept in a dedicated glue module so `D12.14` (`pkg/executor/split.go`) ownership stays clean.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use tidb_base::{Error, mysql};
use tidb_codec::bytes::encode_bytes;
use tidb_codec::number::decode_int;
use tidb_kv::diag::{DiagRegionWithLeader, DiagStorage};
use tidb_model::{IndexInfo, StatePublic, TableInfo};
use tidb_store::driver::helper::{PdHttpHelperClient, PlacementScheduleState};
use tidb_tablecodec::{
    encode_table_index_prefix, gen_table_prefix, gen_table_record_prefix,
    get_table_handle_key_range, get_table_index_key_range,
};

/// Default backoff budget (ms) used by Go `split.go:651,669,694` (`20_000 ms`).
const LOAD_REGIONS_MAX_BACKOFF_MS: u64 = 20_000;

/// Region metadata plus PD HTTP statistics and decoded key bounds
/// (`pkg/executor/split.go:623-637`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RegionMeta {
    pub region: DiagRegionWithLeader,
    pub leader_id: u64,
    pub store_id: u64,
    pub start: String,
    pub end: String,
    pub scattering: bool,
    pub written_bytes: u64,
    pub read_bytes: u64,
    pub approximate_size: i64,
    pub approximate_keys: i64,
    pub physical_id: i64,
}

/// Row item for `SHOW TABLE ... REGIONS` pairing [`RegionMeta`] with scheduling metadata
/// (`pkg/executor/show.go:2247`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ShowTableRegionRowItem {
    pub meta: RegionMeta,
    pub scheduling_constraints: String,
    pub scheduling_state: String,
}

/// Loads all record and public-index regions for `physical_table_id` directly from PD
/// (`pkg/executor/split.go:639-685`).
// glue: pkg/executor/split.go getPhysicalTableRegions (D12.14; needed by D12.15 SHOW TABLE REGIONS)
pub(crate) async fn get_physical_table_regions(
    physical_table_id: i64,
    table_info: &TableInfo,
    diag: &dyn DiagStorage,
    unique_region_map: &mut HashSet<u64>,
) -> Result<Vec<RegionMeta>, Error> {
    let has_unsigned_int_handle = table_info
        .get_pk_col_info()
        .is_some_and(|pk| mysql::has_unsigned_flag(pk.get_flag()));

    // For record range.
    let (start_key, end_key) = get_table_handle_key_range(physical_table_id);
    let record_region_metas = diag
        .load_regions_with_leader(&start_key, &end_key, LOAD_REGIONS_MAX_BACKOFF_MS)
        .await?;
    let record_prefix = gen_table_record_prefix(physical_table_id);
    let table_prefix = gen_table_prefix(physical_table_id);
    let mut regions = get_region_meta(
        diag,
        record_region_metas,
        unique_region_map,
        &table_prefix,
        &record_prefix,
        &[],
        physical_table_id,
        0,
        has_unsigned_int_handle,
    )
    .await?;

    // For public indices.
    for index in table_info.indices.iter().flatten() {
        if index.state != StatePublic {
            continue;
        }
        let (idx_start, idx_end) = get_table_index_key_range(physical_table_id, index.id);
        let region_metas = diag
            .load_regions_with_leader(&idx_start, &idx_end, LOAD_REGIONS_MAX_BACKOFF_MS)
            .await?;
        let index_prefix = encode_table_index_prefix(physical_table_id, index.id);
        let index_regions = get_region_meta(
            diag,
            region_metas,
            unique_region_map,
            &table_prefix,
            &record_prefix,
            &index_prefix,
            physical_table_id,
            index.id,
            has_unsigned_int_handle,
        )
        .await?;
        regions.extend(index_regions);
    }

    check_regions_status(diag, &mut regions).await?;
    Ok(regions)
}

/// Loads all regions for `index_info` on `physical_table_id` directly from PD
/// (`pkg/executor/split.go:687-710`).
// glue: pkg/executor/split.go getPhysicalIndexRegions (D12.14; needed by D12.15 SHOW TABLE INDEX REGIONS)
pub(crate) async fn get_physical_index_regions(
    physical_table_id: i64,
    index_info: &IndexInfo,
    diag: &dyn DiagStorage,
    unique_region_map: &mut HashSet<u64>,
) -> Result<Vec<RegionMeta>, Error> {
    let (start_key, end_key) = get_table_index_key_range(physical_table_id, index_info.id);
    let region_metas = diag
        .load_regions_with_leader(&start_key, &end_key, LOAD_REGIONS_MAX_BACKOFF_MS)
        .await?;
    let record_prefix = gen_table_record_prefix(physical_table_id);
    let table_prefix = gen_table_prefix(physical_table_id);
    let index_prefix = encode_table_index_prefix(physical_table_id, index_info.id);
    let mut index_regions = get_region_meta(
        diag,
        region_metas,
        unique_region_map,
        &table_prefix,
        &record_prefix,
        &index_prefix,
        physical_table_id,
        index_info.id,
        false,
    )
    .await?;
    check_regions_status(diag, &mut index_regions).await?;
    Ok(index_regions)
}

/// Queries PD `GetOperator` via [`DiagStorage::check_region_in_scattering`] for each region
/// (`pkg/executor/split.go:712-721`).
// glue: pkg/executor/split.go checkRegionsStatus (D12.14; needed by D12.15 SHOW TABLE REGIONS)
async fn check_regions_status(
    diag: &dyn DiagStorage,
    regions: &mut [RegionMeta],
) -> Result<(), Error> {
    for region in regions.iter_mut() {
        region.scattering = diag.check_region_in_scattering(region.region.id).await?;
    }
    Ok(())
}

/// Decodes `start_key` and `end_key` on each [`RegionMeta`] into human-readable `t_<id>_...`
/// strings (`pkg/executor/split.go:723-737`).
// glue: pkg/executor/split.go decodeRegionsKey (D12.14; needed by D12.15 SHOW TABLE REGIONS)
fn decode_regions_key(
    regions: &mut [RegionMeta],
    table_prefix: &[u8],
    record_prefix: &[u8],
    index_prefix: &[u8],
    physical_table_id: i64,
    index_id: i64,
    has_unsigned_int_handle: bool,
) {
    let decoder = RegionKeyDecoder {
        physical_table_id,
        table_prefix,
        record_prefix,
        index_prefix,
        index_id,
        has_unsigned_int_handle,
    };
    for region in regions.iter_mut() {
        region.start = decoder.decode_region_key(&region.region.start_key);
        region.end = decoder.decode_region_key(&region.region.end_key);
    }
}

struct RegionKeyDecoder<'a> {
    physical_table_id: i64,
    table_prefix: &'a [u8],
    record_prefix: &'a [u8],
    index_prefix: &'a [u8],
    index_id: i64,
    has_unsigned_int_handle: bool,
}

impl RegionKeyDecoder<'_> {
    // glue: pkg/executor/split.go regionKeyDecoder.decodeRegionKey (D12.14; exact byte-for-byte parity)
    fn decode_region_key(&self, key: &[u8]) -> String {
        if !self.index_prefix.is_empty() && key.starts_with(self.index_prefix) {
            return format!(
                "t_{}_i_{}_{}",
                self.physical_table_id,
                self.index_id,
                hex_lower(&key[self.index_prefix.len()..])
            );
        }
        if !self.record_prefix.is_empty() && key.starts_with(self.record_prefix) {
            if self.record_prefix.len() == key.len() {
                return format!("t_{}_r", self.physical_table_id);
            }
            let suffix = &key[self.record_prefix.len()..];
            if suffix.len() == 8
                && let Ok((_, handle)) = decode_int(suffix)
            {
                if self.has_unsigned_int_handle {
                    return format!("t_{}_r_{}", self.physical_table_id, handle as u64);
                }
                return format!("t_{}_r_{}", self.physical_table_id, handle);
            }
            return format!("t_{}_r_{}", self.physical_table_id, hex_lower(suffix));
        }
        if !self.table_prefix.is_empty() && key.starts_with(self.table_prefix) {
            let rest = &key[self.table_prefix.len()..];
            if !rest.starts_with(b"_i") {
                return format!("t_{}_{}", self.physical_table_id, hex_lower(rest));
            }
            let after_i = &rest[2..];
            if let Ok((_, index_id)) = decode_int(after_i) {
                return format!(
                    "t_{}_i_{}_{}",
                    self.physical_table_id,
                    index_id,
                    hex_lower(&after_i[8..])
                );
            }
            return format!("t_{}_i__{}", self.physical_table_id, hex_lower(after_i));
        }
        if let Some(rest) = key.strip_prefix(b"t") {
            if let Ok((_, table_id)) = decode_int(rest) {
                return format!("t_{}_{}", table_id, hex_lower(&rest[8..]));
            }
            return format!("t_{}", hex_lower(rest));
        }
        hex_lower(key)
    }
}

/// Deduplicates loaded regions, enriches them with PD HTTP region stats, and decodes keys
/// (`pkg/executor/split.go:792-816`).
// glue: pkg/executor/split.go getRegionMeta (D12.14; needed by D12.15 SHOW TABLE REGIONS)
#[allow(clippy::too_many_arguments)]
async fn get_region_meta(
    diag: &dyn DiagStorage,
    region_metas: Vec<DiagRegionWithLeader>,
    unique_region_map: &mut HashSet<u64>,
    table_prefix: &[u8],
    record_prefix: &[u8],
    index_prefix: &[u8],
    physical_table_id: i64,
    index_id: i64,
    has_unsigned_int_handle: bool,
) -> Result<Vec<RegionMeta>, Error> {
    let mut regions = Vec::with_capacity(region_metas.len());
    for r in region_metas {
        if !unique_region_map.insert(r.id) {
            continue;
        }
        let leader_id = r.leader.as_ref().map_or(0, |p| p.id);
        let store_id = r.leader.as_ref().map_or(0, |p| p.store_id);
        regions.push(RegionMeta {
            region: r,
            leader_id,
            store_id,
            physical_id: physical_table_id,
            ..RegionMeta::default()
        });
    }

    get_region_info(diag, &mut regions).await?;
    decode_regions_key(
        &mut regions,
        table_prefix,
        record_prefix,
        index_prefix,
        physical_table_id,
        index_id,
        has_unsigned_int_handle,
    );
    Ok(regions)
}

/// Fetches PD HTTP per-region byte/size/key statistics (`pkg/executor/split.go:818-850`).
// glue: pkg/executor/split.go getRegionInfo (D12.14; needed by D12.15 SHOW TABLE REGIONS)
async fn get_region_info(diag: &dyn DiagStorage, regions: &mut [RegionMeta]) -> Result<(), Error> {
    let pd_hosts = diag.pd_http_urls().await?;
    if pd_hosts.is_empty() {
        return Ok(());
    }
    let pd_cli = PdHttpHelperClient::from_diag(diag);
    for region in regions.iter_mut() {
        let info = pd_cli.get_region_by_id(region.region.id).await?;
        region.written_bytes = info.written_bytes;
        region.read_bytes = info.read_bytes;
        region.approximate_size = info.approximate_size;
        region.approximate_keys = info.approximate_keys;
    }
    Ok(())
}

/// Fetches and caches PD replication scheduling state for `table_id`
/// (`pkg/executor/show_placement.go:486-497` + `pkg/domain/infosync/region.go:50-72`).
// glue: pkg/executor/show_placement.go fetchScheduleState (shared by D12.15 P1 and P2)
pub(crate) async fn fetch_schedule_state(
    diag: &dyn DiagStorage,
    schedule_state: &mut HashMap<i64, PlacementScheduleState>,
    id: i64,
) -> Result<PlacementScheduleState, Error> {
    if let Some(&cached) = schedule_state.get(&id) {
        return Ok(cached);
    }
    let pd_hosts = diag.pd_http_urls().await?;
    if pd_hosts.is_empty() {
        let state = PlacementScheduleState::Pending;
        schedule_state.insert(id, state);
        return Ok(state);
    }
    let mut start_key = Vec::new();
    encode_bytes(&mut start_key, &gen_table_prefix(id));
    let mut end_key = Vec::new();
    encode_bytes(&mut end_key, &gen_table_prefix(id + 1));
    let pd_cli = PdHttpHelperClient::from_diag(diag);
    let raw_state = pd_cli
        .get_regions_replicated_state_by_key_range(&start_key, &end_key)
        .await?;
    let state = PlacementScheduleState::from_pd_state(&raw_state);
    schedule_state.insert(id, state);
    Ok(state)
}

// glue: lowercase hex formatter matching Go fmt.Sprintf("%x", bytes)
fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_codec::number::encode_int;

    #[test]
    fn decode_region_key_matches_go_split_go_all_branches() {
        let tid = 100i64;
        let idx_id = 3i64;
        let table_prefix = gen_table_prefix(tid);
        let record_prefix = gen_table_record_prefix(tid);
        let index_prefix = encode_table_index_prefix(tid, idx_id);

        let dec_signed = RegionKeyDecoder {
            physical_table_id: tid,
            table_prefix: &table_prefix,
            record_prefix: &record_prefix,
            index_prefix: &index_prefix,
            index_id: idx_id,
            has_unsigned_int_handle: false,
        };
        let dec_unsigned = RegionKeyDecoder {
            has_unsigned_int_handle: true,
            ..dec_signed
        };

        // 1. Exact index prefix + suffix.
        let mut k = index_prefix.to_vec();
        k.extend_from_slice(&[0x01, 0xab]);
        assert_eq!(dec_signed.decode_region_key(&k), "t_100_i_3_01ab");

        // 2. Exact record prefix (empty suffix).
        assert_eq!(dec_signed.decode_region_key(&record_prefix), "t_100_r");

        // 3. 8-byte signed vs unsigned int handle.
        let mut neg_handle_key = record_prefix.to_vec();
        encode_int(&mut neg_handle_key, -1);
        assert_eq!(dec_signed.decode_region_key(&neg_handle_key), "t_100_r_-1");
        assert_eq!(
            dec_unsigned.decode_region_key(&neg_handle_key),
            format!("t_100_r_{}", u64::MAX)
        );

        // 4. Non-8-byte common-handle record suffix stays hex.
        let mut ch_key = record_prefix.to_vec();
        ch_key.extend_from_slice(&[0xde, 0xad, 0xbe]);
        assert_eq!(dec_signed.decode_region_key(&ch_key), "t_100_r_deadbe");

        // 5. Same table, different index ID via table_prefix + "_i".
        let mut other_idx = encode_table_index_prefix(tid, 7).to_vec();
        other_idx.extend_from_slice(&[0x0a, 0xff]);
        assert_eq!(dec_signed.decode_region_key(&other_idx), "t_100_i_7_0aff");

        // 6. Same table, truncated "_i" suffix (<8 bytes).
        let mut bad_idx = table_prefix.to_vec();
        bad_idx.extend_from_slice(b"_i\x01\x02");
        assert_eq!(dec_signed.decode_region_key(&bad_idx), "t_100_i__0102");

        // 7. Same table, unknown sub-prefix (not "_i" and not "_r").
        let mut other_sub = table_prefix.to_vec();
        other_sub.extend_from_slice(b"_x");
        assert_eq!(dec_signed.decode_region_key(&other_sub), "t_100_5f78");

        // 8. Different table ID with "t" prefix.
        let mut next_tbl = gen_table_prefix(101).to_vec();
        next_tbl.extend_from_slice(&[0x00]);
        assert_eq!(dec_signed.decode_region_key(&next_tbl), "t_101_00");

        // 9. Truncated "t" key (<8 bytes).
        assert_eq!(dec_signed.decode_region_key(b"t\x01"), "t_01");

        // 10. Non-table key and empty key (+inf / -inf).
        assert_eq!(dec_signed.decode_region_key(b"\xfe\xff"), "feff");
        assert_eq!(dec_signed.decode_region_key(b""), "");
    }
}
