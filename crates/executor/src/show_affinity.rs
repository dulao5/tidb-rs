//! go-file: pkg/executor/show_affinity.go
//!
//! `SHOW AFFINITY [LIKE ... | WHERE ...]`.

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_infoschema::context::affinity_attribute;
use tidb_store::driver::helper::{PdAffinityGroupState, PdHttpHelperClient};

use crate::show::{ShowCell, ShowExec};

/// Table affinity level string constants (`pkg/parser/ast/ddl.go:2576-2579`).
const TABLE_AFFINITY_LEVEL_TABLE: &str = "table";
const TABLE_AFFINITY_LEVEL_PARTITION: &str = "partition";

/// Formats table-level affinity group ID (`pkg/ddl/affinity.go:33-35`).
// glue: pkg/ddl/affinity.go GetTableAffinityGroupID
fn get_table_affinity_group_id(table_id: i64) -> String {
    format!("_tidb_t_{table_id}")
}

/// Formats partition-level affinity group ID (`pkg/ddl/affinity.go:39-41`).
// glue: pkg/ddl/affinity.go GetPartitionAffinityGroupID
fn get_partition_affinity_group_id(table_id: i64, partition_id: i64) -> String {
    format!("_tidb_pt_{table_id}_p{partition_id}")
}

struct AffinityTargetInfo {
    db_name: String,
    table_name: String,
    partition_name: Option<String>,
    group_id: String,
}

impl ShowExec {
    // go: ShowExec.fetchShowAffinity L1 [M-CTX]
    pub(crate) async fn fetch_show_affinity(&mut self) -> Result<(), Error> {
        let is = self.domain_is.as_ref().or(self.is.as_ref()).map(Arc::clone);
        let (field_filter, field_pattern_like) = match self.extractor.as_deref() {
            Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
            None => (String::new(), None),
        };

        let table_info_results = is
            .as_deref()
            .map(|is| is.list_tables_with_special_attribute(affinity_attribute))
            .unwrap_or_default();

        let mut infos: Vec<AffinityTargetInfo> = Vec::with_capacity(table_info_results.len());
        for result in table_info_results {
            let db_name = result.db_name.o;
            for tbl_info in result.table_infos {
                let Some(affinity) = tbl_info.affinity.as_deref() else {
                    continue;
                };
                if !field_filter.is_empty() && tbl_info.name.l != field_filter {
                    continue;
                } else if let Some(ref pat) = field_pattern_like
                    && !pat.do_match(tbl_info.name.l.as_bytes())
                {
                    continue;
                }
                match affinity.level.as_str() {
                    TABLE_AFFINITY_LEVEL_TABLE => {
                        let group_id = get_table_affinity_group_id(tbl_info.id);
                        infos.push(AffinityTargetInfo {
                            db_name: db_name.clone(),
                            table_name: tbl_info.name.o.clone(),
                            partition_name: None,
                            group_id,
                        });
                    }
                    TABLE_AFFINITY_LEVEL_PARTITION => {
                        if let Some(pi) = tbl_info.partition.as_deref() {
                            for def in pi.definitions.iter().flatten() {
                                let group_id = get_partition_affinity_group_id(tbl_info.id, def.id);
                                infos.push(AffinityTargetInfo {
                                    db_name: db_name.clone(),
                                    table_name: tbl_info.name.o.clone(),
                                    partition_name: Some(def.name.o.clone()),
                                    group_id,
                                });
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        // Go calls `affinity.GetAllGroupStates(ctx)` unconditionally even when `infos` is empty
        // (`pkg/executor/show_affinity.go:99-102`), returning an empty map when no PD HTTP client
        // is wired (`pkg/domain/affinity/interface.go:101-103`).
        let all_affinity_states: BTreeMap<String, PdAffinityGroupState> = if let Some(store) =
            self.store.as_ref().map(Arc::clone)
            && let Some(diag) = store.diag_storage()
            && !diag.pd_http_urls().await?.is_empty()
        {
            let pd_cli = PdHttpHelperClient::from_diag(diag);
            pd_cli.get_all_affinity_groups().await?
        } else {
            BTreeMap::new()
        };

        for info in infos {
            let state = all_affinity_states.get(&info.group_id);
            let mut leader_store_id = ShowCell::Null;
            let mut voter_store_ids = ShowCell::Null;
            let mut status = ShowCell::Null;
            let mut region_count = ShowCell::Null;
            let mut affinity_region_count = ShowCell::Null;

            if let Some(st) = state {
                if st.leader_store_id != 0 {
                    leader_store_id = ShowCell::Uint64(st.leader_store_id);
                }
                if !st.voter_store_ids.is_empty() {
                    let joined = st
                        .voter_store_ids
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(",");
                    voter_store_ids = ShowCell::Str(joined);
                }
                let mapped_status = match st.phase.as_str() {
                    "pending" => "Pending".to_owned(),
                    "preparing" => "Preparing".to_owned(),
                    "stable" => "Stable".to_owned(),
                    other => other.to_owned(),
                };
                status = ShowCell::Str(mapped_status);
                region_count = ShowCell::Int64(st.region_count);
                affinity_region_count = ShowCell::Int64(st.affinity_region_count);
            }

            let part_cell = match info.partition_name {
                Some(p) => ShowCell::Str(p),
                None => ShowCell::Null,
            };
            self.append_row(&[
                ShowCell::Str(info.db_name),
                ShowCell::Str(info.table_name),
                part_cell,
                leader_store_id,
                voter_store_ids,
                status,
                region_count,
                affinity_region_count,
            ]);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn affinity_group_id_helpers_match_go_ddl_format() {
        assert_eq!(get_table_affinity_group_id(42), "_tidb_t_42");
        assert_eq!(get_partition_affinity_group_id(42, 7), "_tidb_pt_42_p7");
    }
}
