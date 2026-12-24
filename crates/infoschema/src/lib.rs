//! The InfoSchema crate (N0 rank 9): blocks D06.2, D06.3, D06.4 and D06.6.
//!
//! Block D06.2 part 1 (specs/D06.2-meta): the read side of TiDB's meta layout.
//! - [`structure`]: `pkg/structure`, the string / hash / list layout of meta keys over a
//!   `kv.Retriever`;
//! - [`meta`]: `pkg/meta`, `meta.Reader` (databases, tables, policies, resource groups,
//!   schema version and diffs, DDL jobs, the meta autoid accessors);
//! - [`metadef`]: `pkg/meta/metadef`, the system database names.
//!
//! Block D06.3 part 1 (specs/D06.3-infoschema): `pkg/infoschema`, infoschema v2 only (the
//! owner's decision; v1 is not ported), its caching layout by exception A3.
//! - [`infoschema_v2`]: `Data` (the multi-version index shared by all versions) and
//!   `InfoSchemaV2` (one version's view);
//! - [`builder`], [`builder_misc`], [`bundle_builder`]: full load and schema diffs;
//! - [`infoschema`]: `infoSchemaMisc` and helpers; [`sieve`]: the table cache, [`metrics`]: its
//!   metrics hook;
//! - [`context`]: `pkg/infoschema/context`; [`error`]: the package's errors.
//!
//! Block D06.3 part 2: [`cache`] (`InfoCache`, the domain's recent versions).
//!
//! Block D06.4 part 1 (specs/D06.4-table): the read path of the table abstraction.
//! - [`table`]: `pkg/table`, the `Table` / `Index` interfaces, columns and default values;
//! - [`tables`]: `pkg/table/tables`, `TableCommon`, `TableFromMeta`, raw row decoding;
//! - [`util`]: the `pkg/util` leaf files they need first (`generatedexpr`, `misc`).
//!
//! Stand-ins until their blocks land: [`autoid`] (`pkg/meta/autoid`, D06.2 part 2),
//! [`placement`] (`pkg/ddl/placement`, X).
//!
//! tidb-rs is read-only: the writers (`Mutator.Create*`, `TxStructure.HSet`, ...) run in
//! Go TiDB and are not ported (X, tracker rules).
// N13 rule 5 (M-SHARE): a clone of an `Arc` is written `Arc::clone(&x)`, so a bare `.clone()`
// is always a value clone (Go `Clone`).
#![warn(clippy::clone_on_ref_ptr)]

pub mod autoid;
pub mod builder;
pub mod builder_misc;
pub mod bundle_builder;
pub mod cache;
pub mod cluster;
pub mod context;
pub mod error;
pub(crate) mod index_v2;
pub mod infoschema;
pub mod infoschema_v2;
pub mod memtables;
pub mod meta;
pub mod metadef;
pub mod metric_table_def;
pub mod metrics;
pub mod metrics_schema;
pub mod metrics_vars;
pub mod perfschema;
pub mod placement;
pub mod sieve;
pub mod structure;
pub mod table;
pub mod tables;
pub mod util;

pub use builder::{Builder, Factory, new_builder, table_cache_factory};
pub use cache::{ExternalTsSchema, InfoCache, new_cache};
pub use infoschema::{
    InfoSchema, PinnedTables, SessionExtendedInfoSchema, SessionTables, SharedSessionTables,
    all_schema_names, find_table_by_tbl_or_part_id, find_table_by_tbl_or_part_id_checked,
    get_sequence_by_name, new_session_tables, new_shared_session_tables, schema_by_table,
    table_is_sequence, table_is_sequence_checked,
};
pub use infoschema_v2::{Data, InfoSchemaV2, new_data};

impl tidb_sessionctx::expropt::MetaOnlyInfoSchema for InfoSchemaV2 {
    // glue: stand-in: interface method MetaOnlyInfoSchema.SchemaMetaVersion (infoSchemaMisc.SchemaMetaVersion)
    fn schema_meta_version(&self) -> i64 {
        self.base().schema_meta_version()
    }

    // glue: Go type assertion infoschema.InfoSchema
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl context::MetaOnlyInfoSchema for InfoSchemaV2 {
    // glue: interface method MetaOnlyInfoSchema.PlacementBundleByPhysicalTableID (infoSchemaMisc.PlacementBundleByPhysicalTableID)
    fn placement_bundle_by_physical_table_id(
        &self,
        id: i64,
    ) -> Option<std::sync::Arc<placement::Bundle>> {
        self.base().placement_bundle_by_physical_table_id(id)
    }
}
