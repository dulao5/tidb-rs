//! go-file: pkg/infoschema/infoschema.go
//!
//! The parts of infoschema.go that infoschema v2 uses: `infoSchemaMisc` (schema version,
//! placement policies and bundles, resource groups, temporary table IDs) and the helpers.
//!
//! Infoschema v1 (`infoSchema`'s `schemaMap` / `schemaID2Name` / `sortedTablesBuckets` /
//! `referredForeignKeyMap` and the methods that read them, `MockInfoSchema*`) is not
//! ported: owner decision, only v2 matters (spec §1.2). Under v2 Go keeps those maps empty,
//! so the calls the v2 code makes into them (`b.infoSchema.deleteReferredForeignKeys`,
//! the bucket sort in `applyCreateTable`) do nothing and are left out.
//!
//! Part 2 (spec §1.3): the `InfoSchema` interface, `SessionTables`,
//! `SessionExtendedInfoSchema`, and the helpers taking the interface (`SchemaByTable`,
//! `TableIsView`, `TableIsSequence`, `GetSequenceByName`, `FindTableByTblOrPartID`,
//! `AllSchemaNames`), `init` (with D06.6's memory tables).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::mysql;
use tidb_model::{DBInfo, PartitionDefinition, PolicyInfo, ResourceGroupInfo, TableInfo};
use tidb_parser::model::CIStr;

use crate::builder::table_id_is_valid;
use crate::error::{ErrTableExists, ErrWrongObject};
use crate::infoschema_v2::{Ctx, InfoSchemaV2};
use crate::placement::Bundle;
use crate::table::{SequenceTable, TableRef};

// go-exception: X SessionExtendedInfoSchema.DetachTemporaryTableInfoSchema (sole caller pkg/table/temptable/infoschema.go:44 is already X from D06.4 close-out)

/// The tables of one schema by lower-case name (Go `schemaTables`). Infoschema v2 keeps it
/// only for the memory schemas (`Data.specials`).
pub struct SchemaTables {
    pub db_info: Arc<DBInfo>,
    pub tables: HashMap<String, TableRef>,
}

/// The InfoSchema data that is not the schemas and tables (Go `infoSchemaMisc`).
///
/// Go guards the policy and resource group maps with mutexes. Only the builder that owns an
/// `InfoSchemaMisc` writes it (before `Build`), so it needs no lock here (L2).
#[derive(Clone, Default)]
pub struct InfoSchemaMisc {
    /// schemaMetaVersion is the version of schema, and we should check version when change
    /// schema.
    pub(crate) schema_meta_version: i64,
    /// ruleBundleMap stores all placement rules
    pub(crate) rule_bundle_map: HashMap<i64, Arc<Bundle>>,
    /// policyMap stores all placement policies.
    pub(crate) policy_map: HashMap<String, Arc<PolicyInfo>>,
    /// resourceGroupMap stores all resource groups.
    pub(crate) resource_group_map: HashMap<String, Arc<ResourceGroupInfo>>,
    /// temporaryTables stores the temporary table ids (`None`: Go's nil map)
    pub(crate) temporary_table_ids: Option<HashSet<i64>>,
}

/// newInfoSchema: the misc part (the v1 maps are not ported).
// go: newInfoSchema L2 (only infoSchemaMisc: the v1 maps are not ported, spec §1.2)
pub fn new_info_schema() -> InfoSchemaMisc {
    InfoSchemaMisc {
        schema_meta_version: 0,
        rule_bundle_map: HashMap::new(),
        policy_map: HashMap::new(),
        resource_group_map: HashMap::new(),
        temporary_table_ids: None,
    }
}

impl InfoSchemaMisc {
    // go: infoSchema.PolicyByID L1 [M-MAPORDER]
    pub fn policy_by_id(&self, id: i64) -> Option<Arc<PolicyInfo>> {
        // TODO: use another hash map to avoid traveling on the policy map
        self.policy_map.values().find(|v| v.id == id).cloned()
    }

    /// HasTemporaryTable returns whether information schema has temporary table
    // go: infoSchemaMisc.HasTemporaryTable L1
    pub fn has_temporary_table(&self) -> bool {
        self.temporary_table_ids
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
    }

    // go: infoSchemaMisc.SchemaMetaVersion L1
    pub fn schema_meta_version(&self) -> i64 {
        self.schema_meta_version
    }

    /// PolicyByName is used to find the policy.
    // go: infoSchemaMisc.PolicyByName L2 (no lock: only the owning builder writes)
    pub fn policy_by_name(&self, name: &CIStr) -> Option<Arc<PolicyInfo>> {
        self.policy_map.get(&name.l).cloned()
    }

    /// ResourceGroupByName is used to find the resource group.
    // go: infoSchemaMisc.ResourceGroupByName L2 (no lock: only the owning builder writes)
    pub fn resource_group_by_name(&self, name: &CIStr) -> Option<Arc<ResourceGroupInfo>> {
        self.resource_group_map.get(&name.l).cloned()
    }

    /// ResourceGroupByID is used to find the resource group.
    // go: infoSchemaMisc.ResourceGroupByID L2 (no lock: only the owning builder writes; map order as Go, M-MAPORDER)
    pub fn resource_group_by_id(&self, id: i64) -> Option<Arc<ResourceGroupInfo>> {
        self.resource_group_map
            .values()
            .find(|v| v.id == id)
            .cloned()
    }

    /// AllResourceGroups returns all resource groups.
    // go: infoSchemaMisc.AllResourceGroups L2 (no lock: only the owning builder writes; map order as Go, M-MAPORDER)
    pub fn all_resource_groups(&self) -> Vec<Arc<ResourceGroupInfo>> {
        self.resource_group_map.values().cloned().collect()
    }

    // go: infoSchemaMisc.CloneResourceGroups L2 (no lock: only the owning builder writes)
    pub fn clone_resource_groups(&self) -> HashMap<String, Arc<ResourceGroupInfo>> {
        self.resource_group_map.clone()
    }

    /// AllPlacementPolicies returns all placement policies
    // go: infoSchemaMisc.AllPlacementPolicies L2 (no lock: only the owning builder writes; map order as Go, M-MAPORDER)
    pub fn all_placement_policies(&self) -> Vec<Arc<PolicyInfo>> {
        self.policy_map.values().cloned().collect()
    }

    // go: infoSchemaMisc.ClonePlacementPolicies L2 (no lock: only the owning builder writes)
    pub fn clone_placement_policies(&self) -> HashMap<String, Arc<PolicyInfo>> {
        self.policy_map.clone()
    }

    // go: infoSchemaMisc.PlacementBundleByPhysicalTableID L1
    pub fn placement_bundle_by_physical_table_id(&self, id: i64) -> Option<Arc<Bundle>> {
        self.rule_bundle_map.get(&id).cloned()
    }

    // go: infoSchemaMisc.AllPlacementBundles L1 [M-MAPORDER]
    pub fn all_placement_bundles(&self) -> Vec<Arc<Bundle>> {
        self.rule_bundle_map.values().cloned().collect()
    }

    // go: infoSchemaMisc.setResourceGroup L2 (no lock: only the owning builder writes)
    pub fn set_resource_group(&mut self, resource_group: Arc<ResourceGroupInfo>) {
        self.resource_group_map
            .insert(resource_group.name.l.clone(), resource_group);
    }

    // go: infoSchemaMisc.deleteResourceGroup L2 (no lock: only the owning builder writes)
    pub fn delete_resource_group(&mut self, name: &str) {
        self.resource_group_map.remove(name);
    }

    // go: infoSchemaMisc.setPolicy L2 (no lock: only the owning builder writes)
    pub fn set_policy(&mut self, policy: Arc<PolicyInfo>) {
        self.policy_map.insert(policy.name.l.clone(), policy);
    }

    // go: infoSchemaMisc.deletePolicy L2 (no lock: only the owning builder writes)
    pub fn delete_policy(&mut self, name: &str) {
        self.policy_map.remove(name);
    }
}

/// HasAutoIncrementColumn checks whether the table has auto_increment columns, if so,
/// return true and the column name.
// go: HasAutoIncrementColumn L1
pub fn has_auto_increment_column(tb_info: &TableInfo) -> (bool, String) {
    for col in tb_info.columns.iter().flatten() {
        if mysql::has_auto_increment_flag(col.get_flag()) {
            return (true, col.name.l.clone());
        }
    }
    (false, String::new())
}

// go: getTableInfo L1
pub(crate) fn get_table_info(tbl: Option<&TableRef>) -> Option<Arc<TableInfo>> {
    tbl.map(|t| Arc::clone(t.meta()))
}

/// `None` for Go's nil slice.
// go: getTableInfoList L1
pub(crate) fn get_table_info_list(tables: Option<&[TableRef]>) -> Option<Vec<Arc<TableInfo>>> {
    let tables = tables?;
    let mut info_lost = Vec::with_capacity(tables.len());
    for tbl in tables {
        info_lost.push(Arc::clone(tbl.meta()));
    }
    Some(info_lost)
}

/// Go's package `init` of `infoschema.go`: initializes the information schema database and
/// registers its driver to `drivers`. Rust has no package initializers: it runs once, the
/// first time the builder reads the drivers ([`crate::builder::Builder`]'s
/// `initVirtualTables`). Only the tables defined in [`crate::memtables`] are in it (D06.6).
/// The `util.GetSequenceByName` and `mock.MockInfoschema` hooks Go also sets here are part 2
/// of this file (module docs).
// go: pkg/infoschema/infoschema.go init L2 (run once on first use instead of at package load; the hooks are part 2)
pub fn init() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // Initialize the information shema database and register the driver to `drivers`
        let db_id = crate::autoid::InformationSchemaDBID;
        let mut info_schema_tables =
            Vec::with_capacity(crate::memtables::TABLE_NAME_TO_COLUMNS.len());
        for (name, cols) in crate::memtables::TABLE_NAME_TO_COLUMNS.iter() {
            let mut table_info = crate::memtables::build_table_meta(name, cols);
            table_info.dbid = db_id;
            table_info.id = crate::memtables::table_id(&table_info.name.o).unwrap_or_else(|| {
                panic!(
                    "get information_schema table id failed, unknown system table `{}`",
                    table_info.name.o
                )
            });
            let n_cols = table_info.columns.as_ref().map_or(0, Vec::len);
            for (i, c) in table_info.columns.iter_mut().flatten().enumerate() {
                Arc::make_mut(c).id = i as i64 + 1;
            }
            table_info.max_column_id = n_cols as i64;
            table_info.max_index_id = table_info.indices.as_ref().map_or(0, Vec::len) as i64;
            info_schema_tables.push(Arc::new(table_info));
        }
        let mut info_schema_db = DBInfo {
            id: db_id,
            name: crate::metadef::InformationSchemaName.clone(),
            charset: mysql::DefaultCharset.to_owned(),
            collate: mysql::DefaultCollationName.to_owned(),
            ..DBInfo::default()
        };
        info_schema_db.deprecated.tables = Some(info_schema_tables);
        crate::builder::register_virtual_table(
            info_schema_db,
            crate::memtables::create_info_schema_table,
        );
    });
}

/// Async `infoschema.InfoSchema` interface (D06.3 Part 2, spec §2.1–§2.2).
///
/// Implemented by [`InfoSchemaV2`] and [`SessionExtendedInfoSchema`] so the Go interface helpers
/// (`SchemaByTable`, `TableIsSequence`, `AllSchemaNames`, `GetSequenceByName`,
/// `FindTableByTblOrPartID`) and session overlays operate uniformly across concrete implementations.
#[async_trait]
pub trait InfoSchema: Send + Sync {
    // glue: interface method InfoSchema.TableByName
    async fn table_by_name(
        &self,
        ctx: Ctx,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<TableRef, Error>;

    // glue: interface method InfoSchema.TableByID
    async fn table_by_id(&self, ctx: Ctx, id: i64) -> Option<TableRef>;

    /// Checked variant of [`Self::table_by_id`] preserving Layer 3/4 `1105` incompatible-metadata
    /// errors.
    // glue: interface method InfoSchema.TableByID (checked variant)
    async fn table_by_id_checked(&self, ctx: Ctx, id: i64) -> Result<Option<TableRef>, Error> {
        Ok(self.table_by_id(ctx, id).await)
    }

    // glue: interface method InfoSchema.FindTableByPartitionID
    async fn find_table_by_partition_id(
        &self,
        partition_id: i64,
    ) -> (
        Option<TableRef>,
        Option<Arc<DBInfo>>,
        Option<PartitionDefinition>,
    );

    /// Checked variant of [`Self::find_table_by_partition_id`] preserving Layer 3/4 `1105` errors.
    // glue: interface method InfoSchema.FindTableByPartitionID (checked variant)
    async fn find_table_by_partition_id_checked(
        &self,
        partition_id: i64,
    ) -> Result<
        (
            Option<TableRef>,
            Option<Arc<DBInfo>>,
            Option<PartitionDefinition>,
        ),
        Error,
    > {
        Ok(self.find_table_by_partition_id(partition_id).await)
    }

    // glue: interface method InfoSchema.SchemaByID
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>>;

    // glue: interface method InfoSchema.SchemaByName
    fn schema_by_name(&self, schema: &CIStr) -> Option<Arc<DBInfo>>;

    // glue: interface method InfoSchema.AllSchemaNames
    fn all_schema_names(&self) -> Vec<CIStr>;

    // glue: interface method InfoSchema.AllSchemas
    fn all_schemas(&self) -> Vec<Arc<DBInfo>>;

    // glue: interface method InfoSchema.SchemaMetaVersion
    fn schema_meta_version(&self) -> i64;

    // glue: interface method InfoSchema.HasTemporaryTable
    fn has_temporary_table(&self) -> bool;

    // glue: interface method InfoSchema.TableIDByPartitionID
    fn table_id_by_partition_id(&self, partition_id: i64) -> Option<i64>;

    /// Downcast helper returning the underlying [`InfoSchemaV2`] when applicable.
    // glue: Go type assertion (*infoschemaV2)
    fn as_info_schema_v2(&self) -> Option<&InfoSchemaV2> {
        None
    }
}

#[async_trait]
impl InfoSchema for InfoSchemaV2 {
    // glue: InfoSchema delegation to InfoSchemaV2::table_by_name
    async fn table_by_name(
        &self,
        ctx: Ctx,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<TableRef, Error> {
        InfoSchemaV2::table_by_name(self, ctx, schema, table).await
    }

    // glue: InfoSchema delegation to InfoSchemaV2::table_by_id
    async fn table_by_id(&self, ctx: Ctx, id: i64) -> Option<TableRef> {
        InfoSchemaV2::table_by_id(self, ctx, id).await
    }

    // glue: InfoSchema delegation to InfoSchemaV2::table_by_id_checked
    async fn table_by_id_checked(&self, ctx: Ctx, id: i64) -> Result<Option<TableRef>, Error> {
        InfoSchemaV2::table_by_id_checked(self, ctx, id).await
    }

    // glue: InfoSchema delegation to InfoSchemaV2::find_table_by_partition_id
    async fn find_table_by_partition_id(
        &self,
        partition_id: i64,
    ) -> (
        Option<TableRef>,
        Option<Arc<DBInfo>>,
        Option<PartitionDefinition>,
    ) {
        InfoSchemaV2::find_table_by_partition_id(self, partition_id).await
    }

    // glue: InfoSchema delegation to InfoSchemaV2::find_table_by_partition_id_checked
    async fn find_table_by_partition_id_checked(
        &self,
        partition_id: i64,
    ) -> Result<
        (
            Option<TableRef>,
            Option<Arc<DBInfo>>,
            Option<PartitionDefinition>,
        ),
        Error,
    > {
        InfoSchemaV2::find_table_by_partition_id_checked(self, partition_id).await
    }

    // glue: InfoSchema delegation to InfoSchemaV2::schema_by_id
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        InfoSchemaV2::schema_by_id(self, id)
    }

    // glue: InfoSchema delegation to InfoSchemaV2::schema_by_name
    fn schema_by_name(&self, schema: &CIStr) -> Option<Arc<DBInfo>> {
        InfoSchemaV2::schema_by_name(self, schema)
    }

    // glue: InfoSchema delegation to InfoSchemaV2::all_schema_names
    fn all_schema_names(&self) -> Vec<CIStr> {
        InfoSchemaV2::all_schema_names(self)
    }

    // glue: InfoSchema delegation to InfoSchemaV2::all_schemas
    fn all_schemas(&self) -> Vec<Arc<DBInfo>> {
        InfoSchemaV2::all_schemas(self)
    }

    // glue: InfoSchema delegation to InfoSchemaV2::schema_meta_version
    fn schema_meta_version(&self) -> i64 {
        InfoSchemaV2::schema_meta_version(self)
    }

    // glue: InfoSchema delegation to InfoSchemaV2::has_temporary_table
    fn has_temporary_table(&self) -> bool {
        self.base().has_temporary_table()
    }

    // glue: InfoSchema delegation to InfoSchemaV2::table_id_by_partition_id
    fn table_id_by_partition_id(&self, partition_id: i64) -> Option<i64> {
        InfoSchemaV2::table_id_by_partition_id(self, partition_id)
    }

    // glue: InfoSchema downcast to InfoSchemaV2
    fn as_info_schema_v2(&self) -> Option<&InfoSchemaV2> {
        Some(self)
    }
}

/// Statement-local pinned table references loaded asynchronously before synchronous planning
/// (D06.3 Part 2 spec §2.3). Held exclusively behind `Arc<PinnedTables>` inside a single
/// compile frame and mutated only via `Arc::make_mut` between retry rounds.
#[derive(Clone)]
enum PinnedSchema {
    Db(Arc<DBInfo>),
    Shared(Arc<str>),
    Owned(String),
}

impl PinnedSchema {
    // glue: borrowed lowercase schema name
    #[inline]
    fn as_lower(&self) -> &str {
        match self {
            Self::Db(db) => db.name.l.as_str(),
            Self::Shared(s) => s.as_ref(),
            Self::Owned(s) => s.as_str(),
        }
    }

    // glue: owned lowercase schema name when spilling from One to Many
    #[inline]
    fn into_lower(self) -> String {
        match self {
            Self::Db(db) => db.name.l.clone(),
            Self::Shared(s) => s.as_ref().to_owned(),
            Self::Owned(s) => s,
        }
    }
}

#[derive(Clone, Default)]
struct PinnedMany {
    /// `schema.l -> table.l -> TableRef` (nested maps enable zero-alloc `(&str, &str)` lookup).
    by_name: HashMap<String, HashMap<String, TableRef>>,
    /// `table_id -> TableRef`
    by_id: HashMap<i64, TableRef>,
    /// `partition_id -> TableRef` (expanded from `PartitionInfo::definitions`)
    by_part_id: HashMap<i64, TableRef>,
}

impl PinnedMany {
    // glue: insert one table into the multi-table HashMap layout
    fn insert(&mut self, schema: Option<PinnedSchema>, tbl: TableRef) {
        let meta = tbl.meta();
        let table_id = meta.id;
        if let Some(schema) = schema {
            let schema_l = schema.as_lower();
            let tbl_l = meta.name.l.clone();
            if let Some(inner) = self.by_name.get_mut(schema_l) {
                inner.insert(tbl_l, Arc::clone(&tbl));
            } else {
                let mut inner = HashMap::new();
                inner.insert(tbl_l, Arc::clone(&tbl));
                self.by_name.insert(schema.into_lower(), inner);
            }
        }
        if let Some(part) = &meta.partition {
            for def in part.definitions.iter().flatten() {
                self.by_part_id.insert(def.id, Arc::clone(&tbl));
            }
        }
        self.by_id.insert(table_id, tbl);
    }
}

#[derive(Clone, Default)]
enum PinnedStorage {
    #[default]
    Empty,
    /// Inline fast path for single-table statements (0 HashMap / String allocations).
    One {
        schema: Option<PinnedSchema>,
        table: TableRef,
    },
    Many(Box<PinnedMany>),
}

/// Statement-local pinned table map (D06.3 Part 2 spec §2.3) holding preloaded [`TableRef`]s
/// for the duration of a single compile/prepare frame without internal locks.
///
/// Uses an inline single-table representation for the common 1-table OLTP hot path (zero
/// `HashMap` or `String` allocations when constructed with [`Self::insert_with_db`]), spilling to
/// nested `HashMap`s automatically once a second distinct table is pinned.
#[derive(Clone, Default)]
pub struct PinnedTables {
    storage: PinnedStorage,
}

impl PinnedTables {
    /// Pins `tbl` under `(schema_lower, tbl.meta().name.l)`, `tbl.meta().id`, and every
    /// partition ID in its `PartitionInfo::definitions`.
    // glue: statement-local pinned table insertion (D06.3 spec §2.3)
    pub fn insert(&mut self, schema_lower: &str, tbl: TableRef) {
        self.insert_entry(Some(PinnedSchema::Owned(schema_lower.to_owned())), tbl);
    }

    /// Pins `tbl` using an existing `Arc<DBInfo>` without allocating any `String` or `HashMap`
    /// on the single-table hot path.
    // glue: zero-allocation single-table pinned insertion (D06.3 spec §2.3)
    pub fn insert_with_db(&mut self, db: Arc<DBInfo>, tbl: TableRef) {
        self.insert_entry(Some(PinnedSchema::Db(db)), tbl);
    }

    /// Pins `tbl` using a shared lowercased schema name (`Arc<str>`) from `InfoSchemaV2` without
    /// querying `schema_by_id` or allocating any `String` / `HashMap` on the single-table path.
    // glue: zero-allocation single-table pinned insertion with shared db_lower (rs-native-opt)
    pub fn insert_shared_lower(&mut self, schema_lower: Arc<str>, tbl: TableRef) {
        self.insert_entry(Some(PinnedSchema::Shared(schema_lower)), tbl);
    }

    /// Pins `tbl` taking ownership of an already-lowercased schema name.
    // glue: owned-schema pinned table insertion (D06.3 spec §2.3)
    pub fn insert_owned(&mut self, schema_lower: String, tbl: TableRef) {
        self.insert_entry(Some(PinnedSchema::Owned(schema_lower)), tbl);
    }

    /// Pins `tbl` under `tbl.meta().id` and every partition ID in its `PartitionInfo::definitions`,
    /// and optionally under `(schema_lower, tbl.meta().name.l)` when the schema name is known.
    // glue: statement-local pinned table insertion by ID (D06.3 spec §2.3)
    pub fn insert_by_id(&mut self, schema_lower: Option<&str>, tbl: TableRef) {
        self.insert_entry(schema_lower.map(|s| PinnedSchema::Owned(s.to_owned())), tbl);
    }

    // glue: internal insert handling Empty -> One -> Many transitions
    fn insert_entry(&mut self, schema: Option<PinnedSchema>, tbl: TableRef) {
        match &mut self.storage {
            PinnedStorage::Empty => {
                self.storage = PinnedStorage::One { schema, table: tbl };
            }
            PinnedStorage::One {
                schema: cur_schema,
                table: cur_tbl,
            } => {
                if cur_tbl.meta().id == tbl.meta().id
                    && (schema.is_none()
                        || cur_schema.is_none()
                        || cur_schema.as_ref().map(PinnedSchema::as_lower)
                            == schema.as_ref().map(PinnedSchema::as_lower))
                {
                    if cur_schema.is_none() {
                        *cur_schema = schema;
                    }
                    *cur_tbl = tbl;
                    return;
                }
                let prev = std::mem::take(&mut self.storage);
                let mut many = Box::new(PinnedMany::default());
                if let PinnedStorage::One {
                    schema: prev_schema,
                    table: prev_tbl,
                } = prev
                {
                    many.insert(prev_schema, prev_tbl);
                }
                many.insert(schema, tbl);
                self.storage = PinnedStorage::Many(many);
            }
            PinnedStorage::Many(many) => {
                many.insert(schema, tbl);
            }
        }
    }

    /// Merges all entries from `other` into `self` up to `limit` distinct pinned tables.
    // glue: bounded batch merge for StmtPinnedTables
    pub fn extend_bounded(&mut self, other: PinnedTables, limit: usize) {
        match other.storage {
            PinnedStorage::Empty => {}
            PinnedStorage::One { schema, table } => {
                let id = table.meta().id;
                if self.len() < limit || self.get_by_id(id).is_some() {
                    self.insert_entry(schema, table);
                }
            }
            PinnedStorage::Many(other_many) => {
                let PinnedMany {
                    by_name,
                    by_id,
                    by_part_id: _,
                } = *other_many;
                let mut inserted_ids = std::collections::HashSet::new();
                for (schema_l, tbls) in by_name {
                    for (_, tbl) in tbls {
                        let id = tbl.meta().id;
                        if self.len() >= limit && self.get_by_id(id).is_none() {
                            return;
                        }
                        inserted_ids.insert(id);
                        self.insert_entry(Some(PinnedSchema::Owned(schema_l.clone())), tbl);
                    }
                }
                for (id, tbl) in by_id {
                    if inserted_ids.contains(&id) {
                        continue;
                    }
                    if self.len() >= limit && self.get_by_id(id).is_none() {
                        return;
                    }
                    self.insert_entry(None, tbl);
                }
            }
        }
    }

    /// Zero-allocation lookup by lowercased `(schema_lower, table_lower)`.
    // glue: zero-alloc pinned lookup by name
    #[inline]
    pub fn get_by_name(&self, schema_lower: &str, table_lower: &str) -> Option<&TableRef> {
        match &self.storage {
            PinnedStorage::Empty => None,
            PinnedStorage::One { schema, table } => {
                if schema
                    .as_ref()
                    .is_some_and(|s| s.as_lower() == schema_lower)
                    && table.meta().name.l == table_lower
                {
                    Some(table)
                } else {
                    None
                }
            }
            PinnedStorage::Many(many) => many
                .by_name
                .get(schema_lower)
                .and_then(|inner| inner.get(table_lower)),
        }
    }

    /// Zero-allocation lookup by table ID.
    // glue: zero-alloc pinned lookup by ID
    #[inline]
    pub fn get_by_id(&self, id: i64) -> Option<&TableRef> {
        match &self.storage {
            PinnedStorage::Empty => None,
            PinnedStorage::One { table, .. } => (table.meta().id == id).then_some(table),
            PinnedStorage::Many(many) => many.by_id.get(&id),
        }
    }

    /// Zero-allocation lookup by partition ID.
    // glue: zero-alloc pinned lookup by partition ID
    #[inline]
    pub fn get_by_part_id(&self, id: i64) -> Option<&TableRef> {
        match &self.storage {
            PinnedStorage::Empty => None,
            PinnedStorage::One { table, .. } => table
                .meta()
                .partition
                .as_deref()
                .and_then(|p| p.definitions.as_ref())
                .is_some_and(|defs| defs.iter().any(|d| d.id == id))
                .then_some(table),
            PinnedStorage::Many(many) => many.by_part_id.get(&id),
        }
    }

    /// Number of distinct pinned table IDs.
    // glue: progress counter for retry termination (D06.3 spec §2.3)
    #[inline]
    pub fn len(&self) -> usize {
        match &self.storage {
            PinnedStorage::Empty => 0,
            PinnedStorage::One { .. } => 1,
            PinnedStorage::Many(many) => many.by_id.len(),
        }
    }

    /// Whether no tables are pinned.
    // glue: empty check for PinnedTables
    #[inline]
    pub fn is_empty(&self) -> bool {
        matches!(self.storage, PinnedStorage::Empty)
    }
}

/// Shared interior-mutable handle to an optional [`SessionTables`] map, allowing a transaction's
/// `mdl_tables` (and optional `local_temporary_tables`) to be shared between
/// [`SessionExtendedInfoSchema`] and synchronous planner overlays without cloning the map.
pub type SharedSessionTables = Arc<RwLock<Option<SessionTables>>>;

/// Constructs an empty [`SharedSessionTables`] handle.
// glue: shared RwLock<Option<SessionTables>> constructor
pub fn new_shared_session_tables() -> SharedSessionTables {
    Arc::new(RwLock::new(None))
}

/// SessionTables stores local temporary tables or MDL-updated tables for a session/transaction
/// (Go `infoschema.SessionTables`).
///
/// Uses `BTreeMap` for `schema_map` so `SchemaByID` traverses schemas in deterministic order
/// (M-MAPORDER).
#[derive(Default)]
pub struct SessionTables {
    schema_map: BTreeMap<String, SchemaTables>,
    idx2table: HashMap<i64, TableRef>,
}

/// NewSessionTables creates a new SessionTables object.
// go: NewSessionTables L1
pub fn new_session_tables() -> SessionTables {
    SessionTables {
        schema_map: BTreeMap::new(),
        idx2table: HashMap::new(),
    }
}

impl SessionTables {
    /// Creates an empty [`SessionTables`].
    // glue: inherent alias for new_session_tables
    pub fn new() -> Self {
        new_session_tables()
    }

    /// TableByName gets table by name.
    // go: SessionTables.TableByName L1
    pub fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Option<TableRef> {
        let tb_names = self.schema_map.get(&schema.l)?;
        tb_names.tables.get(&table.l).map(Arc::clone)
    }

    /// TableExists checks if table with the name exists.
    // go: SessionTables.TableExists L1
    pub fn table_exists(&self, schema: &CIStr, table: &CIStr) -> bool {
        self.table_by_name(schema, table).is_some()
    }

    /// TableByID gets table by table id.
    // go: SessionTables.TableByID L1
    pub fn table_by_id(&self, id: i64) -> Option<TableRef> {
        self.idx2table.get(&id).map(Arc::clone)
    }

    /// AddTable adds a table.
    // go: SessionTables.AddTable L1
    pub fn add_table(&mut self, db: Arc<DBInfo>, tbl: TableRef) -> Result<(), Error> {
        let tbl_id = tbl.meta().id;
        let tbl_name_o = tbl.meta().name.o.clone();
        let tbl_name_l = tbl.meta().name.l.clone();
        let tbl_db_id = tbl.meta().dbid;
        let db_id = db.id;

        let name_exists = self
            .ensure_schema(Arc::clone(&db))
            .tables
            .contains_key(&tbl_name_l);
        if name_exists {
            return Err(ErrTableExists.gen_with_stack_by_args(vec![Arg::from(tbl_name_o)]));
        }

        if self.idx2table.contains_key(&tbl_id) {
            return Err(ErrTableExists.gen_with_stack_by_args(vec![Arg::from(tbl_name_o)]));
        }
        debug_assert_eq!(db_id, tbl_db_id);

        self.ensure_schema(db)
            .tables
            .insert(tbl_name_l, Arc::clone(&tbl));
        self.idx2table.insert(tbl_id, tbl);

        Ok(())
    }

    /// RemoveTable removes a table.
    // go: SessionTables.RemoveTable L1
    pub fn remove_table(&mut self, schema: &CIStr, table: &CIStr) -> bool {
        let Some(tbls) = self.schema_tables(schema) else {
            return false;
        };
        let Some(old_table) = tbls.tables.remove(&table.l) else {
            return false;
        };
        let empty = tbls.tables.is_empty();
        self.idx2table.remove(&old_table.meta().id);
        if empty {
            self.schema_map.remove(&schema.l);
        }
        true
    }

    /// Count gets the count of the tables.
    // go: SessionTables.Count L1
    pub fn count(&self) -> usize {
        self.idx2table.len()
    }

    /// Snapshot of all table IDs currently stored in this [`SessionTables`].
    // glue: compile-retry rollback snapshot helper for transaction mdl_tables
    pub fn table_ids(&self) -> HashSet<i64> {
        self.idx2table.keys().copied().collect()
    }

    /// Retains only tables whose IDs are in `keep`, pruning schemas that become empty.
    /// Used when rolling back speculative MDL attachments from a retried compile attempt.
    // glue: compile-retry rollback helper for transaction mdl_tables
    pub fn retain_ids(&mut self, keep: &HashSet<i64>) {
        self.idx2table.retain(|id, _| keep.contains(id));
        self.schema_map.retain(|_, st| {
            st.tables.retain(|_, tbl| keep.contains(&tbl.meta().id));
            !st.tables.is_empty()
        });
    }

    /// SchemaByID gets a table's schema from the schema ID.
    // go: SessionTables.SchemaByID L1
    pub fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        for v in self.schema_map.values() {
            if v.db_info.id == id {
                return Some(Arc::clone(&v.db_info));
            }
        }
        None
    }

    // go: SessionTables.ensureSchema L1
    fn ensure_schema(&mut self, db: Arc<DBInfo>) -> &mut SchemaTables {
        self.schema_map
            .entry(db.name.l.clone())
            .or_insert_with(|| SchemaTables {
                db_info: db,
                tables: HashMap::new(),
            })
    }

    // go: SessionTables.schemaTables L1
    fn schema_tables(&mut self, schema: &CIStr) -> Option<&mut SchemaTables> {
        self.schema_map.get_mut(&schema.l)
    }
}

/// SessionExtendedInfoSchema implements `InfoSchema` with session-local temporary tables and
/// transaction-local MDL-updated tables layered ahead of a base `InfoSchema`.
///
/// Local temporary table has a loose relationship with database: when a database is dropped,
/// its temporary tables still exist and can be returned by `TableByName`/`TableByID`/`SchemaByID`.
#[derive(Clone)]
pub struct SessionExtendedInfoSchema {
    base: Arc<dyn InfoSchema>,
    local_temporary_tables: SharedSessionTables,
    mdl_tables: SharedSessionTables,
}

impl SessionExtendedInfoSchema {
    /// Wraps `base` with empty `local_temporary_tables` and `mdl_tables`.
    // glue: SessionExtendedInfoSchema constructor
    pub fn new(base: Arc<dyn InfoSchema>) -> Self {
        Self {
            base,
            local_temporary_tables: new_shared_session_tables(),
            mdl_tables: new_shared_session_tables(),
        }
    }

    /// Wraps `base` with externally shared `local_temporary_tables` and `mdl_tables` handles.
    // glue: SessionExtendedInfoSchema constructor with shared tables
    pub fn with_shared_tables(
        base: Arc<dyn InfoSchema>,
        local_temporary_tables: SharedSessionTables,
        mdl_tables: SharedSessionTables,
    ) -> Self {
        Self {
            base,
            local_temporary_tables,
            mdl_tables,
        }
    }

    /// Returns the underlying base [`InfoSchema`].
    // glue: SessionExtendedInfoSchema base accessor
    pub fn base(&self) -> &Arc<dyn InfoSchema> {
        &self.base
    }

    /// Returns the shared `local_temporary_tables` handle.
    // glue: SessionExtendedInfoSchema local_temporary_tables accessor
    pub fn local_temporary_tables(&self) -> &SharedSessionTables {
        &self.local_temporary_tables
    }

    /// Returns the shared `mdl_tables` handle.
    // glue: SessionExtendedInfoSchema mdl_tables accessor
    pub fn mdl_tables(&self) -> &SharedSessionTables {
        &self.mdl_tables
    }

    /// Replaces `local_temporary_tables` (for unit tests and govec replay).
    // glue: SessionExtendedInfoSchema test/govec setter for LocalTemporaryTables
    pub fn set_local_temporary_tables(&self, tables: Option<SessionTables>) {
        *self.local_temporary_tables.write() = tables;
    }

    /// Replaces `mdl_tables` (for unit tests and govec replay).
    // glue: SessionExtendedInfoSchema test/govec setter for MdlTables
    pub fn set_mdl_tables(&self, tables: Option<SessionTables>) {
        *self.mdl_tables.write() = tables;
    }

    /// TableByName implements InfoSchema.TableByName.
    // go: SessionExtendedInfoSchema.TableByName L1
    pub async fn table_by_name(
        &self,
        ctx: Ctx,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<TableRef, Error> {
        if let Some(tbl) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|t| t.table_by_name(schema, table))
        {
            return Ok(tbl);
        }

        if let Some(tbl) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|t| t.table_by_name(schema, table))
        {
            return Ok(tbl);
        }

        self.base.table_by_name(ctx, schema, table).await
    }

    /// TableInfoByName implements InfoSchema.TableInfoByName.
    // go: SessionExtendedInfoSchema.TableInfoByName L1
    pub async fn table_info_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Arc<TableInfo>, Error> {
        let tbl = self.table_by_name(Ctx::background(), schema, table).await?;
        Ok(get_table_info(Some(&tbl)).expect("Some(&tbl) yields Some"))
    }

    /// TableInfoByID implements InfoSchema.TableInfoByID.
    // go: SessionExtendedInfoSchema.TableInfoByID L1
    pub async fn table_info_by_id(&self, id: i64) -> Option<Arc<TableInfo>> {
        let tbl = self.table_by_id(Ctx::background(), id).await;
        get_table_info(tbl.as_ref())
    }

    /// FindTableInfoByPartitionID implements InfoSchema.FindTableInfoByPartitionID.
    // go: SessionExtendedInfoSchema.FindTableInfoByPartitionID L1
    pub async fn find_table_info_by_partition_id(
        &self,
        partition_id: i64,
    ) -> (
        Option<Arc<TableInfo>>,
        Option<Arc<DBInfo>>,
        Option<PartitionDefinition>,
    ) {
        let (tbl, db, part_def) = self.base.find_table_by_partition_id(partition_id).await;
        (get_table_info(tbl.as_ref()), db, part_def)
    }

    /// TableByID implements InfoSchema.TableByID.
    // go: SessionExtendedInfoSchema.TableByID L1
    pub async fn table_by_id(&self, ctx: Ctx, id: i64) -> Option<TableRef> {
        if !table_id_is_valid(id) {
            return None;
        }

        if let Some(tbl) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|t| t.table_by_id(id))
        {
            return Some(tbl);
        }

        if let Some(tbl) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|t| t.table_by_id(id))
        {
            return Some(tbl);
        }

        self.base.table_by_id(ctx, id).await
    }

    /// Checked variant of [`Self::table_by_id`] preserving Layer 3/4 `1105` errors.
    // glue: SessionExtendedInfoSchema.TableByID checked variant
    pub async fn table_by_id_checked(&self, ctx: Ctx, id: i64) -> Result<Option<TableRef>, Error> {
        if !table_id_is_valid(id) {
            return Ok(None);
        }

        if let Some(tbl) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|t| t.table_by_id(id))
        {
            return Ok(Some(tbl));
        }

        if let Some(tbl) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|t| t.table_by_id(id))
        {
            return Ok(Some(tbl));
        }

        self.base.table_by_id_checked(ctx, id).await
    }

    /// SchemaByID implements InfoSchema.SchemaByID; it returns a stale DBInfo even if dropped.
    // go: SessionExtendedInfoSchema.SchemaByID L1
    pub fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        if let Some(db) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|t| t.schema_by_id(id))
        {
            return Some(db);
        }

        if let Some(db) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|t| t.schema_by_id(id))
        {
            return Some(db);
        }

        self.base.schema_by_id(id)
    }

    /// UpdateTableInfo lazily initializes `mdl_tables` and inserts `(db, tbl)`.
    // go: SessionExtendedInfoSchema.UpdateTableInfo L2 (interior mutability via RwLock<Option<SessionTables>>)
    pub fn update_table_info(&self, db: Arc<DBInfo>, tbl: TableRef) -> Result<(), Error> {
        let mut guard = self.mdl_tables.write();
        guard
            .get_or_insert_with(new_session_tables)
            .add_table(db, tbl)
    }

    /// HasTemporaryTable returns whether information schema has temporary table.
    // go: SessionExtendedInfoSchema.HasTemporaryTable L1
    pub fn has_temporary_table(&self) -> bool {
        self.local_temporary_tables
            .read()
            .as_ref()
            .is_some_and(|t| t.count() > 0)
            || self.base.has_temporary_table()
    }
}

#[async_trait]
impl InfoSchema for SessionExtendedInfoSchema {
    // glue: InfoSchema delegation to SessionExtendedInfoSchema::table_by_name
    async fn table_by_name(
        &self,
        ctx: Ctx,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<TableRef, Error> {
        SessionExtendedInfoSchema::table_by_name(self, ctx, schema, table).await
    }

    // glue: InfoSchema delegation to SessionExtendedInfoSchema::table_by_id
    async fn table_by_id(&self, ctx: Ctx, id: i64) -> Option<TableRef> {
        SessionExtendedInfoSchema::table_by_id(self, ctx, id).await
    }

    // glue: InfoSchema delegation to SessionExtendedInfoSchema::table_by_id_checked
    async fn table_by_id_checked(&self, ctx: Ctx, id: i64) -> Result<Option<TableRef>, Error> {
        SessionExtendedInfoSchema::table_by_id_checked(self, ctx, id).await
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::find_table_by_partition_id
    async fn find_table_by_partition_id(
        &self,
        partition_id: i64,
    ) -> (
        Option<TableRef>,
        Option<Arc<DBInfo>>,
        Option<PartitionDefinition>,
    ) {
        self.base.find_table_by_partition_id(partition_id).await
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::find_table_by_partition_id_checked
    async fn find_table_by_partition_id_checked(
        &self,
        partition_id: i64,
    ) -> Result<
        (
            Option<TableRef>,
            Option<Arc<DBInfo>>,
            Option<PartitionDefinition>,
        ),
        Error,
    > {
        self.base
            .find_table_by_partition_id_checked(partition_id)
            .await
    }

    // glue: InfoSchema delegation to SessionExtendedInfoSchema::schema_by_id
    fn schema_by_id(&self, id: i64) -> Option<Arc<DBInfo>> {
        SessionExtendedInfoSchema::schema_by_id(self, id)
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::schema_by_name
    fn schema_by_name(&self, schema: &CIStr) -> Option<Arc<DBInfo>> {
        self.base.schema_by_name(schema)
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::all_schema_names
    fn all_schema_names(&self) -> Vec<CIStr> {
        self.base.all_schema_names()
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::all_schemas
    fn all_schemas(&self) -> Vec<Arc<DBInfo>> {
        self.base.all_schemas()
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::schema_meta_version
    fn schema_meta_version(&self) -> i64 {
        self.base.schema_meta_version()
    }

    // glue: InfoSchema delegation to SessionExtendedInfoSchema::has_temporary_table
    fn has_temporary_table(&self) -> bool {
        SessionExtendedInfoSchema::has_temporary_table(self)
    }

    // glue: InfoSchema delegation to embedded base InfoSchema::table_id_by_partition_id
    fn table_id_by_partition_id(&self, partition_id: i64) -> Option<i64> {
        self.base.table_id_by_partition_id(partition_id)
    }

    // glue: InfoSchema downcast to underlying InfoSchemaV2
    fn as_info_schema_v2(&self) -> Option<&InfoSchemaV2> {
        self.base.as_info_schema_v2()
    }
}

/// TableIsSequence indicates whether `schema.table` is a sequence.
// go: TableIsSequence L1
pub async fn table_is_sequence(is: &dyn InfoSchema, schema: &CIStr, table: &CIStr) -> bool {
    match is.table_by_name(Ctx::background(), schema, table).await {
        Ok(tbl) => tbl.meta().is_sequence(),
        Err(_) => false,
    }
}

/// Checked variant of [`table_is_sequence`] preserving Layer 3/4 `1105` incompatible-metadata errors.
// glue: checked variant of TableIsSequence preserving incompatible-metadata errors
pub async fn table_is_sequence_checked(
    is: &dyn InfoSchema,
    schema: &CIStr,
    table: &CIStr,
) -> Result<bool, Error> {
    match is.table_by_name(Ctx::background(), schema, table).await {
        Ok(tbl) => Ok(tbl.meta().is_sequence()),
        Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => Err(err),
        Err(_) => Ok(false),
    }
}

/// SchemaByTable gets a table's schema, falling back to `TableByID` when `table_info.dbid <= 0`.
// go: SchemaByTable L1
pub async fn schema_by_table(
    is: &dyn InfoSchema,
    table_info: Option<&TableInfo>,
) -> Option<Arc<DBInfo>> {
    let table_info = table_info?;
    if table_info.dbid > 0 {
        return is.schema_by_id(table_info.dbid);
    }
    let tbl = is.table_by_id(Ctx::background(), table_info.id).await?;
    is.schema_by_id(tbl.meta().dbid)
}

/// AllSchemaNames returns all the schemas' original names (`CIStr.o`).
// go: AllSchemaNames L1
pub fn all_schema_names(is: &dyn InfoSchema) -> Vec<String> {
    is.all_schema_names().into_iter().map(|v| v.o).collect()
}

struct SequenceTableRef(TableRef);

impl SequenceTable for SequenceTableRef {
    // glue: Arc<dyn SequenceTable> view over a sequence TableRef
    fn get_sequence_id(&self) -> i64 {
        self.0
            .as_sequence_table()
            .map_or_else(|| self.0.meta().id, SequenceTable::get_sequence_id)
    }
}

/// GetSequenceByName gets the sequence by name (read-only [`SequenceTable`]: `GetSequenceID`).
// go: GetSequenceByName L2 (read-only SequenceTable: only GetSequenceID is exposed; write-path sequence ops are X)
pub async fn get_sequence_by_name(
    is: &dyn InfoSchema,
    schema: &CIStr,
    sequence: &CIStr,
) -> Result<Arc<dyn SequenceTable>, Error> {
    let tbl = is
        .table_by_name(Ctx::background(), schema, sequence)
        .await?;
    if !tbl.meta().is_sequence() {
        return Err(ErrWrongObject.gen_with_stack_by_args(vec![
            Arg::from(schema.o.clone()),
            Arg::from(sequence.o.clone()),
            Arg::from("SEQUENCE"),
        ]));
    }
    Ok(Arc::new(SequenceTableRef(tbl)))
}

/// FindTableByTblOrPartID looks for `TableRef` for the given table ID or partition ID.
// go: FindTableByTblOrPartID L1
pub async fn find_table_by_tbl_or_part_id(
    is: &dyn InfoSchema,
    id: i64,
) -> (Option<TableRef>, Option<PartitionDefinition>) {
    if let Some(tbl) = is.table_by_id(Ctx::background(), id).await {
        return (Some(tbl), None);
    }
    let (tbl, _, part_def) = is.find_table_by_partition_id(id).await;
    (tbl, part_def)
}

/// Checked variant of [`find_table_by_tbl_or_part_id`] preserving Layer 3/4 `1105` errors.
// glue: checked variant of FindTableByTblOrPartID preserving incompatible-metadata errors
pub async fn find_table_by_tbl_or_part_id_checked(
    is: &dyn InfoSchema,
    id: i64,
) -> Result<(Option<TableRef>, Option<PartitionDefinition>), Error> {
    if let Some(tbl) = is.table_by_id_checked(Ctx::background(), id).await? {
        return Ok((Some(tbl), None));
    }
    let (tbl, _, part_def) = is.find_table_by_partition_id_checked(id).await?;
    Ok((tbl, part_def))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::mock_table_from_meta;
    use tidb_model::{PartitionInfo, SequenceInfo, StatePublic};

    fn make_db(id: i64, name: &str) -> Arc<DBInfo> {
        Arc::new(DBInfo {
            id,
            name: CIStr::new(name),
            state: StatePublic,
            ..Default::default()
        })
    }

    fn make_tbl(db_id: i64, id: i64, name: &str) -> TableRef {
        mock_table_from_meta(Arc::new(TableInfo {
            id,
            dbid: db_id,
            name: CIStr::new(name),
            state: StatePublic,
            ..Default::default()
        }))
        .expect("mock table")
    }

    fn make_seq(db_id: i64, id: i64, name: &str) -> TableRef {
        mock_table_from_meta(Arc::new(TableInfo {
            id,
            dbid: db_id,
            name: CIStr::new(name),
            state: StatePublic,
            sequence: Some(Box::new(SequenceInfo::default())),
            ..Default::default()
        }))
        .expect("mock sequence")
    }

    #[test]
    fn session_tables_crud_dup_and_empty_schema_cleanup() {
        let mut st = new_session_tables();
        assert_eq!(st.count(), 0);
        let db1 = make_db(1, "TestDB");
        let t1 = make_tbl(1, 10, "T1");
        let t2 = make_tbl(1, 11, "t2");

        st.add_table(Arc::clone(&db1), Arc::clone(&t1)).unwrap();
        st.add_table(Arc::clone(&db1), Arc::clone(&t2)).unwrap();
        assert_eq!(st.count(), 2);
        assert!(st.table_exists(&CIStr::new("testdb"), &CIStr::new("t1")));
        assert!(!st.table_exists(&CIStr::new("testdb"), &CIStr::new("missing")));
        assert_eq!(
            st.table_by_name(&CIStr::new("TESTDB"), &CIStr::new("T1"))
                .unwrap()
                .meta()
                .id,
            10
        );
        assert_eq!(st.table_by_id(11).unwrap().meta().name.o, "t2");
        assert_eq!(st.schema_by_id(1).unwrap().name.o, "TestDB");
        assert!(st.schema_by_id(99).is_none());

        // Duplicate name or ID returns ErrTableExists.
        let dup_name = make_tbl(1, 99, "t1");
        let err = st.add_table(Arc::clone(&db1), dup_name).unwrap_err();
        assert!(ErrTableExists.equal(&err), "{err}");
        let dup_id = make_tbl(1, 10, "other");
        let err = st.add_table(Arc::clone(&db1), dup_id).unwrap_err();
        assert!(ErrTableExists.equal(&err), "{err}");

        // Removing all tables in a schema prunes the empty schema entry.
        assert!(st.remove_table(&CIStr::new("testdb"), &CIStr::new("t1")));
        assert!(!st.remove_table(&CIStr::new("testdb"), &CIStr::new("t1")));
        assert_eq!(st.count(), 1);
        assert!(st.schema_by_id(1).is_some());

        assert!(st.remove_table(&CIStr::new("testdb"), &CIStr::new("t2")));
        assert_eq!(st.count(), 0);
        assert!(st.schema_by_id(1).is_none());
    }

    #[tokio::test]
    async fn session_extended_precedence_and_helpers() {
        let data = crate::new_data();
        let db1 = make_db(1, "d1");
        let base_t1 = make_tbl(1, 10, "t1");
        let base_seq = make_seq(1, 20, "seq1");
        let mut part_ti = TableInfo {
            id: 30,
            dbid: 1,
            name: CIStr::new("pt"),
            state: StatePublic,
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![PartitionDefinition {
                    id: 31,
                    name: CIStr::new("p0"),
                    ..Default::default()
                }]),
                ..Default::default()
            })),
            ..Default::default()
        };
        part_ti.update_ts = 1;
        let base_pt = mock_table_from_meta(Arc::new(part_ti)).unwrap();

        data.add_db_arc(1, Arc::clone(&db1));
        for tbl in [&base_t1, &base_seq, &base_pt] {
            data.add(
                crate::infoschema_v2::TableItem {
                    db_name: db1.name.clone(),
                    db_id: db1.id,
                    table_name: tbl.meta().name.clone(),
                    table_id: tbl.meta().id,
                    schema_version: 1,
                    tomb: false,
                },
                Arc::clone(tbl),
            );
        }
        let mut base_v2 = crate::infoschema_v2::new_info_schema_v2(None, None, data);
        Arc::make_mut(&mut base_v2.misc).schema_meta_version = 1;
        let base_arc: Arc<dyn InfoSchema> = Arc::new(base_v2);
        let ext = SessionExtendedInfoSchema::new(base_arc);

        assert!(!ext.has_temporary_table());
        assert_eq!(all_schema_names(&ext), vec!["d1".to_owned()]);
        assert!(table_is_sequence(&ext, &CIStr::new("d1"), &CIStr::new("seq1")).await);
        assert!(!table_is_sequence(&ext, &CIStr::new("d1"), &CIStr::new("t1")).await);

        // GetSequenceByName: sequence succeeds with get_sequence_id; normal table -> ErrWrongObject.
        let seq = get_sequence_by_name(&ext, &CIStr::new("d1"), &CIStr::new("seq1"))
            .await
            .unwrap();
        assert_eq!(seq.get_sequence_id(), 20);
        let wrong = get_sequence_by_name(&ext, &CIStr::new("d1"), &CIStr::new("t1"))
            .await
            .err()
            .expect("normal table must fail GetSequenceByName");
        assert!(ErrWrongObject.equal(&wrong), "{wrong}");

        // SchemaByTable with dbid <= 0 falls back via TableByID -> SchemaByID.
        let zero_dbid = TableInfo {
            id: 10,
            dbid: 0,
            name: CIStr::new("t1"),
            ..Default::default()
        };
        assert_eq!(schema_by_table(&ext, Some(&zero_dbid)).await.unwrap().id, 1);
        assert!(schema_by_table(&ext, None).await.is_none());

        // FindTableByTblOrPartID matches both logical table ID and partition ID.
        let (t, p) = find_table_by_tbl_or_part_id(&ext, 30).await;
        assert_eq!(t.unwrap().meta().id, 30);
        assert!(p.is_none());
        let (t, p) = find_table_by_tbl_or_part_id(&ext, 31).await;
        assert_eq!(t.unwrap().meta().id, 30);
        assert_eq!(p.unwrap().id, 31);

        // Invalid table ID <= 0 returns None even before hitting base.
        assert!(ext.table_by_id(Ctx::background(), 0).await.is_none());
        assert!(ext.table_by_id(Ctx::background(), -5).await.is_none());

        // Precedence: local_temporary_tables > mdl_tables > base.
        let stale_db = make_db(99, "dropped_db");
        let mut mdl_t1 = (**base_t1.meta()).clone();
        mdl_t1.comment = "from_mdl".to_owned();
        let mdl_t1 = mock_table_from_meta(Arc::new(mdl_t1)).unwrap();
        ext.update_table_info(Arc::clone(&db1), Arc::clone(&mdl_t1))
            .unwrap();
        // Duplicate UpdateTableInfo returns ErrTableExists.
        let dup = ext
            .update_table_info(Arc::clone(&db1), Arc::clone(&mdl_t1))
            .unwrap_err();
        assert!(ErrTableExists.equal(&dup), "{dup}");
        assert_eq!(
            ext.table_info_by_name(&CIStr::new("d1"), &CIStr::new("t1"))
                .await
                .unwrap()
                .comment,
            "from_mdl"
        );

        let mut local_st = new_session_tables();
        let mut local_t1 = (**base_t1.meta()).clone();
        local_t1.comment = "from_local_tmp".to_owned();
        local_st
            .add_table(
                Arc::clone(&db1),
                mock_table_from_meta(Arc::new(local_t1)).unwrap(),
            )
            .unwrap();
        local_st
            .add_table(Arc::clone(&stale_db), make_tbl(99, 999, "orphan"))
            .unwrap();
        ext.set_local_temporary_tables(Some(local_st));
        assert!(ext.has_temporary_table());
        assert_eq!(
            ext.table_info_by_name(&CIStr::new("d1"), &CIStr::new("t1"))
                .await
                .unwrap()
                .comment,
            "from_local_tmp"
        );
        assert_eq!(
            ext.table_info_by_id(10).await.unwrap().comment,
            "from_local_tmp"
        );
        // Stale DBInfo preserved even though dropped from base.
        assert_eq!(ext.schema_by_id(99).unwrap().name.o, "dropped_db");
    }
}
