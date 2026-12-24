//! go-file: pkg/executor/show_placement.go
//!
//! `SHOW PLACEMENT`, `SHOW PLACEMENT LABELS`, and `SHOW PLACEMENT FOR DATABASE | TABLE | PARTITION`.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::dbterror::ClassTable;
use tidb_base::errno;
use tidb_base::gostd::json as gojson;
use tidb_base::{Error, errors, go_args, mysql};
use tidb_codec::bytes::encode_bytes;
use tidb_infoschema::context::AllSpecialAttribute;
use tidb_infoschema::error::ErrDatabaseNotExists;
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_infoschema::memtables::TableTiKVStoreStatus;
use tidb_kv::diag::DiagStorage;
use tidb_model::{DBInfo, PartitionDefinition, PlacementSettings, PolicyRefInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_sessionctx::expropt::{RestrictedSqlArg, RestrictedSqlOptions};
use tidb_store::driver::helper::{PdHttpHelperClient, PlacementScheduleState};
use tidb_tablecodec::gen_table_prefix;
use tidb_types::json::{BinaryJSON, JSONTypeCodeArray, JSONValue, create_binary_json};

use crate::show::{ShowCell, ShowExec};

/// System range placement bundle IDs (`pkg/ddl/placement/common.go:31-34`).
const TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL: &str = "TiDB_GLOBAL";
const TIDB_BUNDLE_RANGE_PREFIX_FOR_META: &str = "TiDB_META";
const META_PREFIX: &[u8] = b"m";

/// Formats `ast.Ident` as `<schema>.<name>` or `<name>` when `schema` is empty
/// (`pkg/parser/ast/misc.go:3843-3848`).
// glue: delegates to tidb_parser::ast::Ident::string
fn format_ident(schema: &CIStr, name: &CIStr) -> String {
    tidb_parser::ast::Ident {
        schema: schema.clone(),
        name: name.clone(),
    }
    .string()
}

/// Returns the encoded start/end key bytes for a system range placement bundle
/// (`pkg/ddl/placement/bundle.go:461-469` `GetRangeStartAndEndKeyHex`, kept raw to avoid hex
/// round-tripping).
// glue: pkg/ddl/placement/bundle.go GetRangeStartAndEndKeyHex
fn range_start_and_end_keys(range_bundle_id: &str) -> (Vec<u8>, Vec<u8>) {
    if range_bundle_id == TIDB_BUNDLE_RANGE_PREFIX_FOR_META {
        let mut start_key = Vec::new();
        encode_bytes(&mut start_key, META_PREFIX);
        let mut end_key = Vec::new();
        encode_bytes(&mut end_key, &gen_table_prefix(0));
        (start_key, end_key)
    } else {
        (Vec::new(), Vec::new())
    }
}

/// Resolves the policy name attached to a system range bundle (`TiDB_GLOBAL` / `TiDB_META`) via PD
/// HTTP (`pkg/ddl/placement_policy.go:494-508` `GetRangePlacementPolicyName`).
// glue: pkg/ddl/placement_policy.go GetRangePlacementPolicyName
async fn get_range_placement_policy_name(
    diag: &dyn DiagStorage,
    range_bundle_id: &str,
) -> Result<String, Error> {
    let pd_hosts = diag.pd_http_urls().await?;
    if pd_hosts.is_empty() {
        return Ok(String::new());
    }
    let pd_cli = PdHttpHelperClient::from_diag(diag);
    let bundle = pd_cli
        .get_placement_rule_bundle_by_group(range_bundle_id)
        .await?;
    let Some(rule) = bundle.rules.first() else {
        return Ok(String::new());
    };
    if let Some(pos) = rule.id.rfind("_rule_")
        && pos > 0
    {
        return Ok(rule.id[..pos].to_owned());
    }
    Ok(String::new())
}

/// Accumulates store label key -> distinct values for `SHOW PLACEMENT LABELS`.
#[derive(Default)]
pub(crate) struct ShowPlacementLabelsResultBuilder {
    label_key2values: HashMap<String, HashMap<String, bool>>,
}

impl ShowPlacementLabelsResultBuilder {
    // go: showPlacementLabelsResultBuilder.AppendStoreLabels L1
    pub(crate) fn append_store_labels(&mut self, bj: &BinaryJSON<'_>) -> Result<(), Error> {
        let data = bj.marshal_json()?;
        if data == b"null" {
            return Ok(());
        }
        if bj.type_code != JSONTypeCodeArray {
            return Err(errors::new("only array or null type is allowed"));
        }
        let parsed = gojson::unmarshal(&data).map_err(|e| errors::new(e.to_string()))?;
        let gojson::Value::Array(ref items) = parsed else {
            return Err(errors::new("only array or null type is allowed"));
        };
        for item in items {
            match item {
                gojson::Value::Null => {}
                gojson::Value::Object(map) => {
                    let mut key = String::new();
                    let mut val = String::new();
                    for (k, v) in map {
                        if k.eq_ignore_ascii_case("key") {
                            match v {
                                gojson::Value::String(s) => key.clone_from(s),
                                gojson::Value::Null => {}
                                _ => {
                                    return Err(errors::new(
                                        "json: cannot unmarshal non-string into StoreLabel.Key",
                                    ));
                                }
                            }
                        } else if k.eq_ignore_ascii_case("value") {
                            match v {
                                gojson::Value::String(s) => val.clone_from(s),
                                gojson::Value::Null => {}
                                _ => {
                                    return Err(errors::new(
                                        "json: cannot unmarshal non-string into StoreLabel.Value",
                                    ));
                                }
                            }
                        }
                    }
                    self.label_key2values
                        .entry(key)
                        .or_default()
                        .insert(val, true);
                }
                _ => {
                    return Err(errors::new(
                        "json: cannot unmarshal non-object into StoreLabel",
                    ));
                }
            }
        }
        Ok(())
    }

    // go: showPlacementLabelsResultBuilder.BuildRows L1
    pub(crate) fn build_rows(&self) -> Result<Vec<(String, BinaryJSON<'static>)>, Error> {
        let mut rows = Vec::with_capacity(self.label_key2values.len());
        for key in Self::sort_map_keys(&self.label_key2values) {
            let values = Self::sort_map_keys(&self.label_key2values[&key]);
            let json_elems: Vec<JSONValue<'static>> = values
                .into_iter()
                .map(|v| JSONValue::String(v.into_bytes()))
                .collect();
            let values_json = create_binary_json(JSONValue::Array(json_elems));
            rows.push((key, values_json));
        }
        Ok(rows)
    }

    // go: showPlacementLabelsResultBuilder.sortMapKeys L1
    fn sort_map_keys<V>(m: &HashMap<String, V>) -> Vec<String> {
        let mut sorted: Vec<String> = m.keys().cloned().collect();
        sorted.sort();
        sorted
    }
}

/// Intermediate grouped rows for one table during `SHOW PLACEMENT`.
struct TableRowSet {
    name: String,
    rows: Vec<[String; 3]>,
}

impl ShowExec {
    // go: ShowExec.fetchShowPlacementLabels L2 (executes SELECT DISTINCT LABEL FROM INFORMATION_SCHEMA.TIKV_STORE_STATUS via converged internal-session SQLExecutor)
    pub(crate) async fn fetch_show_placement_labels(&mut self) -> Result<(), Error> {
        let exec = self
            .restricted_sql_executor
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| errors::new("restricted SQL executor is not available"))?;
        let res = exec
            .exec_restricted_sql_async(
                "SELECT DISTINCT LABEL FROM %n.%n",
                &[
                    RestrictedSqlArg::Str("INFORMATION_SCHEMA"),
                    RestrictedSqlArg::Str(TableTiKVStoreStatus),
                ],
                RestrictedSqlOptions::default(),
            )
            .await?;
        let mut builder = ShowPlacementLabelsResultBuilder::default();
        for row in &res.rows {
            let Some(cell) = row.first() else {
                continue;
            };
            if cell.is_null() {
                continue;
            }
            let bj = cell.get_mysql_json();
            builder.append_store_labels(&bj)?;
        }
        let rows = builder.build_rows()?;
        for (key, values_json) in rows {
            self.append_row(&[ShowCell::Str(key), ShowCell::Json(values_json)]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowPlacementForDB L1 [M-CTX]
    pub(crate) async fn fetch_show_placement_for_db(&mut self) -> Result<(), Error> {
        if let (Some(checker), Some(_)) = (self.privilege_manager.as_deref(), &self.session_user)
            && !checker.db_is_visible(&self.active_roles, &self.db_name.o)
        {
            return Err(self.db_access_denied());
        }
        let Some(db_info) = self
            .is
            .as_ref()
            .and_then(|is| is.schema_by_name(&self.db_name))
        else {
            return Err(
                ErrDatabaseNotExists.gen_with_stack_by_args(go_args![self.db_name.o.clone()])
            );
        };
        let placement = self.get_db_placement(&db_info)?;
        if let Some(placement) = placement {
            let mut empty_cache = HashMap::new();
            let state = self
                .fetch_db_schedule_state(&mut empty_cache, &db_info)
                .await?;
            self.append_row(&[
                ShowCell::Str(format!("DATABASE {}", db_info.name.o)),
                ShowCell::Str(placement.to_string()),
                ShowCell::Str(state.as_str().to_owned()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowPlacementForTable L1 [M-CTX]
    pub(crate) async fn fetch_show_placement_for_table(&mut self) -> Result<(), Error> {
        let tbl = self.get_table().await?;
        let tbl_info = tbl.meta();
        let placement = self.get_table_placement(tbl_info)?;
        if let Some(placement) = placement {
            let store = self.store.as_ref().map(Arc::clone);
            let diag = store.as_deref().and_then(|s| s.diag_storage());
            let state = fetch_table_schedule_state(diag, None, tbl_info).await?;
            let db_name = self
                .table
                .as_ref()
                .and_then(|t| t.db_info.as_deref())
                .map(|d| d.name.clone())
                .unwrap_or_default();
            let ident = format_ident(&db_name, &tbl_info.name);
            self.append_row(&[
                ShowCell::Str(format!("TABLE {ident}")),
                ShowCell::Str(placement.to_string()),
                ShowCell::Str(state.as_str().to_owned()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowPlacementForPartition L1 [M-CTX]
    pub(crate) async fn fetch_show_placement_for_partition(&mut self) -> Result<(), Error> {
        let tbl = self.get_table().await?;
        let tbl_info = tbl.meta();
        let Some(pi) = tbl_info.partition.as_deref() else {
            return Err(ClassTable
                .new_std(errno::ErrUnknownPartition)
                .gen_with_stack_by_args(go_args![
                    self.partition.o.clone(),
                    tbl_info.name.o.clone()
                ]));
        };
        let Some(partition) = pi
            .definitions
            .iter()
            .flatten()
            .find(|par| par.name.l == self.partition.l)
        else {
            return Err(ClassTable
                .new_std(errno::ErrUnknownPartition)
                .gen_with_stack_by_args(go_args![
                    self.partition.o.clone(),
                    tbl_info.name.o.clone()
                ]));
        };
        let tbl_placement = self.get_table_placement(tbl_info)?;
        let placement = self.get_partition_placement(tbl_placement, partition)?;
        if let Some(placement) = placement {
            let store = self.store.as_ref().map(Arc::clone);
            let diag = store.as_deref().and_then(|s| s.diag_storage());
            let state = fetch_partition_schedule_state(diag, None, partition).await?;
            let db_name = self
                .table
                .as_ref()
                .and_then(|t| t.db_info.as_deref())
                .map(|d| d.name.clone())
                .unwrap_or_default();
            let ident = format_ident(&db_name, &tbl_info.name);
            self.append_row(&[
                ShowCell::Str(format!("TABLE {ident} PARTITION {}", partition.name.o)),
                ShowCell::Str(placement.to_string()),
                ShowCell::Str(state.as_str().to_owned()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowPlacement L1 [M-CTX]
    pub(crate) async fn fetch_show_placement(&mut self) -> Result<(), Error> {
        self.fetch_all_placement_policies()?;
        let mut scheduled: HashMap<i64, PlacementScheduleState> = HashMap::new();
        self.fetch_all_db_placements(&mut scheduled).await?;
        self.fetch_all_table_placements(&mut scheduled).await?;
        self.fetch_ranges_placement_plocy().await
    }

    // go: ShowExec.fetchAllPlacementPolicies L1
    fn fetch_all_placement_policies(&mut self) -> Result<(), Error> {
        let Some(is) = self.is.as_ref() else {
            return Ok(());
        };
        let mut policies = is.base().all_placement_policies();
        policies.sort_by(|a, b| a.name.o.cmp(&b.name.o));
        for policy in policies {
            let settings = policy
                .placement_settings
                .as_deref()
                .map(PlacementSettings::to_string)
                .unwrap_or_default();
            self.append_row(&[
                ShowCell::Str(format!("POLICY {}", policy.name.o)),
                ShowCell::Str(settings),
                ShowCell::Str("NULL".to_owned()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchRangesPlacementPlocy L1 [M-CTX]
    async fn fetch_ranges_placement_plocy(&mut self) -> Result<(), Error> {
        let Some(store) = self.store.as_ref().map(Arc::clone) else {
            return Ok(());
        };
        let Some(diag) = store.diag_storage() else {
            return Ok(());
        };
        for range_bundle_id in [
            TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL,
            TIDB_BUNDLE_RANGE_PREFIX_FOR_META,
        ] {
            let policy_name = get_range_placement_policy_name(diag, range_bundle_id).await?;
            if policy_name.is_empty() {
                continue;
            }
            let (start_key, end_key) = range_start_and_end_keys(range_bundle_id);
            let pd_cli = PdHttpHelperClient::from_diag(diag);
            let raw_state = pd_cli
                .get_regions_replicated_state_by_key_range(&start_key, &end_key)
                .await?;
            let state = PlacementScheduleState::from_pd_state(&raw_state);
            let policy = self
                .is
                .as_ref()
                .and_then(|is| is.base().policy_by_name(&CIStr::new(&policy_name)));
            let Some(policy) = policy else {
                return Err(errors::new(format!(
                    "Policy with name '{policy_name}' not found"
                )));
            };
            let settings = policy
                .placement_settings
                .as_deref()
                .map(PlacementSettings::to_string)
                .unwrap_or_default();
            self.append_row(&[
                ShowCell::Str(format!("RANGE {range_bundle_id}")),
                ShowCell::Str(settings),
                ShowCell::Str(state.as_str().to_owned()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchAllDBPlacements L1 [M-CTX]
    async fn fetch_all_db_placements(
        &mut self,
        schedule_state: &mut HashMap<i64, PlacementScheduleState>,
    ) -> Result<(), Error> {
        let Some(is) = self.is.as_ref().map(Arc::clone) else {
            return Ok(());
        };
        let mut dbs = is.all_schema_names();
        dbs.sort_by(|a, b| a.o.cmp(&b.o));
        for db_name in dbs {
            if let (Some(checker), Some(_)) =
                (self.privilege_manager.as_deref(), &self.session_user)
                && !checker.db_is_visible(&self.active_roles, &db_name.o)
            {
                continue;
            }
            let Some(db_info) = is.schema_by_name(&db_name) else {
                return Err(
                    ErrDatabaseNotExists.gen_with_stack_by_args(go_args![db_name.o.clone()])
                );
            };
            let placement = self.get_db_placement(&db_info)?;
            if let Some(placement) = placement {
                let state = self
                    .fetch_db_schedule_state(schedule_state, &db_info)
                    .await?;
                self.append_row(&[
                    ShowCell::Str(format!("DATABASE {}", db_info.name.o)),
                    ShowCell::Str(placement.to_string()),
                    ShowCell::Str(state.as_str().to_owned()),
                ]);
            }
        }
        Ok(())
    }

    // go: ShowExec.fetchDBScheduleState L1 [M-CTX]
    async fn fetch_db_schedule_state(
        &mut self,
        schedule_state: &mut HashMap<i64, PlacementScheduleState>,
        db: &DBInfo,
    ) -> Result<PlacementScheduleState, Error> {
        let mut state = PlacementScheduleState::Scheduled;
        let Some(is) = self.is.as_ref() else {
            return Ok(state);
        };
        let tbl_infos = is.schema_simple_table_infos(&db.name).unwrap_or_default();
        for tbl in tbl_infos {
            let schedule = self
                .fetch_table_schedule_state_by_table_id(schedule_state, tbl.id)
                .await?;
            state = accumulate_state(state, schedule);
            if state != PlacementScheduleState::Scheduled {
                break;
            }
        }
        Ok(state)
    }

    // go: ShowExec.fetchAllTablePlacements L1 [M-CTX]
    async fn fetch_all_table_placements(
        &mut self,
        schedule_state: &mut HashMap<i64, PlacementScheduleState>,
    ) -> Result<(), Error> {
        let Some(is) = self.is.as_ref().map(Arc::clone) else {
            return Ok(());
        };
        let store = self.store.as_ref().map(Arc::clone);
        let diag = store.as_deref().and_then(|s| s.diag_storage());
        let tbls = is.list_tables_with_special_attribute(AllSpecialAttribute);
        let mut pending_rows: Vec<[String; 3]> = Vec::new();
        for db in tbls {
            let mut table_row_sets: Vec<TableRowSet> = Vec::new();
            for tbl_info in db.table_infos {
                if let Some(checker) = self.privilege_manager.as_deref()
                    && !checker.request_verification(
                        &self.active_roles,
                        &db.db_name.o,
                        &tbl_info.name.o,
                        "",
                        mysql::AllPrivMask,
                    )
                {
                    continue;
                }
                let mut rows: Vec<[String; 3]> = Vec::new();
                let ident = format_ident(&db.db_name, &tbl_info.name);
                let tbl_placement = self.get_table_placement(&tbl_info)?;
                if let Some(ref tp) = tbl_placement {
                    let state =
                        fetch_table_schedule_state(diag, Some(schedule_state), &tbl_info).await?;
                    rows.push([
                        format!("TABLE {ident}"),
                        tp.to_string(),
                        state.as_str().to_owned(),
                    ]);
                }
                if let Some(pi) = tbl_info.partition.as_deref() {
                    for partition in pi.definitions.iter().flatten() {
                        let partition_placement =
                            self.get_partition_placement(tbl_placement.clone(), partition)?;
                        if let Some(pp) = partition_placement {
                            let state = fetch_partition_schedule_state(
                                diag,
                                Some(schedule_state),
                                partition,
                            )
                            .await?;
                            rows.push([
                                format!("TABLE {ident} PARTITION {}", partition.name.o),
                                pp.to_string(),
                                state.as_str().to_owned(),
                            ]);
                        }
                    }
                }
                if !rows.is_empty() {
                    table_row_sets.push(TableRowSet {
                        name: tbl_info.name.o.clone(),
                        rows,
                    });
                }
            }
            table_row_sets.sort_by(|a, b| a.name.cmp(&b.name));
            for row_set in table_row_sets {
                pending_rows.extend(row_set.rows);
            }
        }
        for [target, placement, state] in pending_rows {
            self.append_row(&[
                ShowCell::Str(target),
                ShowCell::Str(placement),
                ShowCell::Str(state),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.getDBPlacement L1
    pub(crate) fn get_db_placement(
        &self,
        db_info: &DBInfo,
    ) -> Result<Option<PlacementSettings>, Error> {
        self.get_policy_placement(db_info.placement_policy_ref.as_deref())
    }

    // go: ShowExec.getTablePlacement L1
    pub(crate) fn get_table_placement(
        &self,
        tbl_info: &TableInfo,
    ) -> Result<Option<PlacementSettings>, Error> {
        self.get_policy_placement(tbl_info.placement_policy_ref.as_deref())
    }

    // go: ShowExec.getPartitionPlacement L1
    pub(crate) fn get_partition_placement(
        &self,
        tbl_placement: Option<PlacementSettings>,
        partition: &PartitionDefinition,
    ) -> Result<Option<PlacementSettings>, Error> {
        if let Some(placement) =
            self.get_policy_placement(partition.placement_policy_ref.as_deref())?
        {
            return Ok(Some(placement));
        }
        Ok(tbl_placement)
    }

    // go: ShowExec.getPolicyPlacement L1
    pub(crate) fn get_policy_placement(
        &self,
        policy_ref: Option<&PolicyRefInfo>,
    ) -> Result<Option<PlacementSettings>, Error> {
        let Some(policy_ref) = policy_ref else {
            return Ok(None);
        };
        let Some(is) = self.is.as_deref() else {
            return Err(errors::new(format!(
                "Policy with name '{}' not found",
                policy_ref.name.o
            )));
        };
        let Some(policy) = is.base().policy_by_name(&policy_ref.name) else {
            return Err(errors::new(format!(
                "Policy with name '{}' not found",
                policy_ref.name.o
            )));
        };
        Ok(policy.placement_settings.as_deref().cloned())
    }

    // go: ShowExec.fetchTableScheduleStateByTableID L1 [M-CTX]
    async fn fetch_table_schedule_state_by_table_id(
        &mut self,
        schedule_state: &mut HashMap<i64, PlacementScheduleState>,
        id: i64,
    ) -> Result<PlacementScheduleState, Error> {
        let mut state = PlacementScheduleState::Scheduled;
        let store = self.store.as_ref().map(Arc::clone);
        let diag = store.as_deref().and_then(|s| s.diag_storage());
        let schedule = fetch_schedule_state(diag, Some(schedule_state), id).await?;
        state = accumulate_state(state, schedule);
        if state != PlacementScheduleState::Scheduled {
            return Ok(state);
        }
        let Some(is) = self.is.as_ref() else {
            return Err(errors::new(format!("Table with ID '{id}' not found")));
        };
        let Some(table) = is.table_by_id_checked(IsCtx::background(), id).await? else {
            return Err(errors::new(format!("Table with ID '{id}' not found")));
        };
        fetch_table_partition_schedule_state(diag, Some(schedule_state), table.meta(), state).await
    }
}

/// Fetches and caches PD replication scheduling state for physical table/partition `id`.
// go: fetchScheduleState L1 [M-CTX]
pub(crate) async fn fetch_schedule_state(
    diag: Option<&dyn DiagStorage>,
    schedule_state: Option<&mut HashMap<i64, PlacementScheduleState>>,
    id: i64,
) -> Result<PlacementScheduleState, Error> {
    if let Some(cache) = schedule_state.as_deref()
        && let Some(&cached) = cache.get(&id)
    {
        return Ok(cached);
    }
    let Some(diag) = diag else {
        let state = PlacementScheduleState::Pending;
        if let Some(cache) = schedule_state {
            cache.insert(id, state);
        }
        return Ok(state);
    };
    let pd_hosts = diag.pd_http_urls().await?;
    if pd_hosts.is_empty() {
        let state = PlacementScheduleState::Pending;
        if let Some(cache) = schedule_state {
            cache.insert(id, state);
        }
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
    if let Some(cache) = schedule_state {
        cache.insert(id, state);
    }
    Ok(state)
}

// go: fetchPartitionScheduleState L1 [M-CTX]
async fn fetch_partition_schedule_state(
    diag: Option<&dyn DiagStorage>,
    schedule_state: Option<&mut HashMap<i64, PlacementScheduleState>>,
    part: &PartitionDefinition,
) -> Result<PlacementScheduleState, Error> {
    fetch_schedule_state(diag, schedule_state, part.id).await
}

// go: fetchTablePartitionScheduleState L1 [M-CTX]
async fn fetch_table_partition_schedule_state(
    diag: Option<&dyn DiagStorage>,
    mut schedule_state: Option<&mut HashMap<i64, PlacementScheduleState>>,
    table: &TableInfo,
    mut state: PlacementScheduleState,
) -> Result<PlacementScheduleState, Error> {
    if let Some(pi) = table.partition.as_deref() {
        for part in pi.definitions.iter().flatten() {
            let schedule =
                fetch_schedule_state(diag, schedule_state.as_deref_mut(), part.id).await?;
            state = accumulate_state(state, schedule);
            if state != PlacementScheduleState::Scheduled {
                break;
            }
        }
    }
    Ok(state)
}

// go: fetchTableScheduleState L1 [M-CTX]
async fn fetch_table_schedule_state(
    diag: Option<&dyn DiagStorage>,
    mut schedule_state: Option<&mut HashMap<i64, PlacementScheduleState>>,
    table: &TableInfo,
) -> Result<PlacementScheduleState, Error> {
    let mut state = PlacementScheduleState::Scheduled;
    let schedule = fetch_schedule_state(diag, schedule_state.as_deref_mut(), table.id).await?;
    state = accumulate_state(state, schedule);
    if state != PlacementScheduleState::Scheduled {
        return Ok(state);
    }
    fetch_table_partition_schedule_state(diag, schedule_state, table, state).await
}

// go: accumulateState L1
fn accumulate_state(
    curr: PlacementScheduleState,
    news: PlacementScheduleState,
) -> PlacementScheduleState {
    if curr > news { news } else { curr }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_types::json::parse_binary_json_from_string;

    #[test]
    fn placement_labels_builder_sorts_dedups_and_validates() {
        let mut b = ShowPlacementLabelsResultBuilder::default();
        let j1 = parse_binary_json_from_string(
            br#"[{"key":"zone","value":"z2"},{"key":"host","value":"h1"},{"key":"zone","value":"z1"}]"#,
        )
        .unwrap();
        let j2 = parse_binary_json_from_string(
            br#"[{"key":"zone","value":"z1"},{"key":"rack","value":"r1"}]"#,
        )
        .unwrap();
        let j_null = parse_binary_json_from_string(b"null").unwrap();
        b.append_store_labels(&j1).unwrap();
        b.append_store_labels(&j2).unwrap();
        b.append_store_labels(&j_null).unwrap();

        let rows = b.build_rows().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].0, "host");
        assert_eq!(String::from_utf8(rows[0].1.string()).unwrap(), r#"["h1"]"#);
        assert_eq!(rows[1].0, "rack");
        assert_eq!(String::from_utf8(rows[1].1.string()).unwrap(), r#"["r1"]"#);
        assert_eq!(rows[2].0, "zone");
        assert_eq!(
            String::from_utf8(rows[2].1.string()).unwrap(),
            r#"["z1", "z2"]"#
        );

        let bad_obj = parse_binary_json_from_string(br#"{"key":"zone"}"#).unwrap();
        assert!(
            b.append_store_labels(&bad_obj)
                .unwrap_err()
                .to_string()
                .contains("only array or null type is allowed")
        );
    }

    #[test]
    fn accumulate_state_takes_lowest_progress() {
        assert_eq!(
            accumulate_state(
                PlacementScheduleState::Scheduled,
                PlacementScheduleState::Scheduled
            ),
            PlacementScheduleState::Scheduled
        );
        assert_eq!(
            accumulate_state(
                PlacementScheduleState::Scheduled,
                PlacementScheduleState::InProgress
            ),
            PlacementScheduleState::InProgress
        );
        assert_eq!(
            accumulate_state(
                PlacementScheduleState::InProgress,
                PlacementScheduleState::Pending
            ),
            PlacementScheduleState::Pending
        );
        assert_eq!(
            accumulate_state(
                PlacementScheduleState::Pending,
                PlacementScheduleState::Scheduled
            ),
            PlacementScheduleState::Pending
        );
    }
}
