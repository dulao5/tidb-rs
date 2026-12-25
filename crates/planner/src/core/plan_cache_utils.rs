//! go-file: pkg/planner/core/plan_cache_utils.go
//!
//! The prepared statement object of the plan cache (block D13.1): `PlanCacheStmt` and
//! `GeneratePlanCacheStmtWithAST`, which PREPARE builds (prepared-statement planning, VS1-15).
//! The cache itself (`NewPlanCacheKey`, `PlanCacheValue`, the LRU and instance caches) is the
//! plan-cache exception A3, whose spec is not confirmed: nothing here caches a plan.
//!
//! Mapping:
//! - The AST is not shared and not changed by the plan cache: the statement is owned by the
//!   `PlanCacheStmt` (`Prepared::stmt`, boxed so the resolve context's keys, which are node
//!   addresses, stay valid), and the `PlanCacheStmt` sits behind a mutex shared by the
//!   session's statement map and the statements that execute it ([`PlanCacheStmtRef`]).
//! - Go's `Params []ast.ParamMarkerExpr` point at the markers, and EXECUTE writes the values
//!   into them (`param.Datum = val`). The Rust markers hold no value: the values go to
//!   `SessionVars.PlanCacheParams` only, by the marker's order, which is where the expression
//!   rewriter reads them (D09.2). PREPARE writes each marker's order as Go's `SetOrder` does
//!   (`ParamMarkerExpr::set_order`, the only write into the statement). `params` keeps the
//!   markers' offsets in order.
//! - `infoschema.InfoSchema` is the narrow [`InfoSchemaLookup`] (the full `InfoSchema`
//!   interface is D06.3 part 2, task T9). Its table lookups are synchronous and read no
//!   TiKV: a table not in the InfoSchema's table cache is a boundary stub, and the session
//!   loads the statement's tables before planning (D06.3 spec §11.2).

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use tidb_base::blocked::blocked;
use tidb_base::dbterror::plannererrors::{
    ErrPrepareDDL, ErrPsManyParam, ErrStmtNotFound, ErrUnsupportedPs,
};
use tidb_base::errno;
use tidb_base::errors::{self, Error};
use tidb_base::gofmt::Arg;
use tidb_infoschema::{InfoSchemaV2, PinnedTables, SharedSessionTables, new_session_tables};
use tidb_model::TableInfo;
use tidb_parser::ast::{ExecuteStmt, Stmt};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::field_name::NameSlice;

use crate::core::plan_cacheable_checker::{CNode, Visit, Walker, is_ast_cacheable};
use crate::core::planbuilder::new_plan_builder;
use crate::core::preprocess::{
    InfoSchemaHandle, PreprocessOpt, PreprocessorReturn, in_prepare, preprocess,
    with_domain_info_schema, with_preprocessor_return, with_stale_read_inputs,
};
use crate::core::resolve::{ContextRef, new_node_w};
use crate::planctx::PlanCtx;
use crate::util::fixcontrol;

/// The `infoschema.InfoSchema` methods the plan cache calls (see the module doc).
pub trait InfoSchemaLookup: Send + Sync {
    /// `TableByName(ctx, schema, table)`: the table's meta (Go's `table.Table.Meta()`).
    // glue: interface method infoschema.InfoSchema.TableByName
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error>;
    /// Borrowed zero-`Arc`-bump lookup of `&TableInfo` by `(schema, table)` (`rs-native-opt`).
    // glue: borrowed TableByName avoiding Arc<dyn Table> + Arc<TableInfo> refcount traffic (rs-native-opt)
    fn with_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
        f: &mut dyn FnMut(&TableInfo),
    ) -> Result<(), Error> {
        let t = self.table_by_name(schema, table)?;
        f(&t);
        Ok(())
    }
    /// `TableByName(ctx, schema, table)` returning the full [`tidb_infoschema::table::TableRef`]
    /// (shares the cached `Arc<dyn Table>` in `InfoSchemaV2` per N13; mock lookups fall back
    /// to `mock_table_from_meta`).
    // glue: interface method infoschema.InfoSchema.TableByName (full TableRef for PartitionedTable)
    fn full_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        let meta = self.table_by_name(schema, table)?;
        Ok(tidb_infoschema::table::mock_table_from_meta(meta))
    }
    /// `TableByID(ctx, id)`.
    // glue: interface method infoschema.InfoSchema.TableByID
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error>;
    /// Borrowed zero-`Arc`-bump lookup of `Option<&Arc<TableInfo>>` by `table_id` (`rs-native-opt`).
    // glue: borrowed TableByID avoiding Arc<dyn Table> + Arc<TableInfo> refcount traffic (rs-native-opt)
    fn with_table_by_id(
        &self,
        id: i64,
        f: &mut dyn FnMut(Option<&Arc<TableInfo>>),
    ) -> Result<(), Error> {
        let t = self.table_by_id(id)?;
        f(t.as_ref());
        Ok(())
    }
    /// `TableByID(ctx, id)` returning the full [`tidb_infoschema::table::TableRef`] (shares
    /// the cached `Arc<dyn Table>` in `InfoSchemaV2` per N13; mock lookups fall back to
    /// `mock_table_from_meta`).
    // glue: interface method infoschema.InfoSchema.TableByID (full TableRef for PartitionedTable)
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        Ok(self
            .table_by_id(id)?
            .and_then(tidb_infoschema::table::mock_table_from_meta))
    }
    /// `FindTableByTblOrPartID(is, id)`: look up a table by logical table ID or physical
    /// partition ID. Defaults to [`Self::table_by_id`] for minimal/mock lookups.
    // glue: interface method infoschema.FindTableByTblOrPartID
    fn find_table_by_tbl_or_part_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        self.table_by_id(id)
    }
    /// `SchemaByID(id)`: the database's name.
    // glue: interface method infoschema.InfoSchema.SchemaByID
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr>;
    /// `SchemaByID(id)`: the database (`infoschema.SchemaByTable` looks the table's `DBID`
    /// up with it). None by default: a lookup without databases.
    // glue: interface method infoschema.InfoSchema.SchemaByID
    fn schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        let _ = id;
        None
    }
    /// `SchemaMetaVersion()`.
    // glue: interface method infoschema.InfoSchema.SchemaMetaVersion
    fn schema_meta_version(&self) -> i64;
    /// `HasTemporaryTable()`: whether this InfoSchema may contain any temporary table.
    /// Defaults to `true` so minimal/mock lookups preserve `table_by_name` checks.
    // glue: interface method infoschema.InfoSchema.HasTemporaryTable
    fn has_temporary_table(&self) -> bool {
        true
    }
    /// Looks up a table already attached to this transaction's `mdl_tables` by ID (Go
    /// `se.MdlTables.TableByID(tableInfo.ID)` in `tryLockMDLAndUpdateSchemaIfNecessary`).
    // glue: SessionExtendedInfoSchema.MdlTables.TableByID
    fn mdl_table_by_id(&self, _id: i64) -> Option<tidb_infoschema::table::TableRef> {
        None
    }
    /// Whether [`Self::update_table_info`] is backed by a `SessionExtendedInfoSchema`.
    // glue: type assertion is.(*infoschema.SessionExtendedInfoSchema)
    fn supports_update_table_info(&self) -> bool {
        false
    }
    /// Attaches a newer table definition into the transaction's `SessionExtendedInfoSchema`
    /// (`se.UpdateTableInfo(db, tbl)`). Returns `None` if this lookup is not backed by a
    /// session-extended InfoSchema.
    // glue: SessionExtendedInfoSchema.UpdateTableInfo
    fn update_table_info(
        &self,
        _db: Arc<tidb_model::DBInfo>,
        _tbl: tidb_infoschema::table::TableRef,
    ) -> Option<Result<(), Error>> {
        None
    }
    /// Wraps a stale-read [`tidb_infoschema::InfoSchemaV2`] in a [`SessionExtendedLookup`] that
    /// preserves the active compile frame's [`PreloadedInfoSchema`] pinned tables for that schema
    /// version (D06.3 Part 2 §2.3).
    // glue: stale-read InfoSchema overlay preserving PreloadedInfoSchema
    fn wrap_stale_info_schema(
        &self,
        is: Arc<tidb_infoschema::InfoSchemaV2>,
    ) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(SessionExtendedLookup::empty(
            is as Arc<dyn InfoSchemaLookup>,
        ))
    }
    /// The InfoSchema as a shared value (Go copies the interface value into
    /// `PreprocessorReturn.InfoSchema`).
    // glue: Go interface value copy
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup>;
}

/// TableIsView indicates whether the schema.table is a view.
///
/// L2: the `InfoSchema` interface is the planner's [`InfoSchemaLookup`]. Go treats every
/// `TableByName` error as "not a view"; a `blocked`, incompatible-metadata, or SIEVE-miss
/// retry sentinel error is returned instead, so the answer never silently differs from Go's.
// go: pkg/infoschema/infoschema.go TableIsView L2 (InfoSchemaLookup; blocked/1105/not-resident errors are returned)
pub fn table_is_view(
    is: &dyn InfoSchemaLookup,
    schema: &CIStr,
    table: &CIStr,
) -> Result<bool, Error> {
    match is.table_by_name(schema, table) {
        Ok(tbl) => Ok(tbl.is_view()),
        Err(e)
            if tidb_base::blocked::blocked_by(&e).is_some()
                || tidb_base::incompatible_metadata::is_incompatible_metadata(&e)
                || is_table_not_resident(&e).is_some() =>
        {
            Err(e)
        }
        Err(_) => Ok(false),
    }
}

/// Target of a synchronous SIEVE table-cache miss in [`InfoSchemaLookup`] (D06.3 Part 2 §2.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotResidentTarget {
    ByName {
        schema: String,
        table: String,
        schema_version: i64,
    },
    ById {
        table_id: i64,
        schema_version: i64,
    },
}

const ERR_TABLE_NOT_RESIDENT_BY_NAME_RFC: &str = "internal:infoschema:TableNotResidentByName";
const ERR_TABLE_NOT_RESIDENT_BY_ID_RFC: &str = "internal:infoschema:TableNotResidentById";

#[allow(non_upper_case_globals)]
static ErrTableNotResidentByName: LazyLock<Error> = LazyLock::new(|| {
    errors::normalize(
        "table not resident in infoschema cache: schema=%s table=%s schema_version=%d",
        [
            errors::rfc_code_text(ERR_TABLE_NOT_RESIDENT_BY_NAME_RFC),
            errors::mysql_error_code(errno::ErrInfoSchemaChanged as isize),
        ],
    )
});

#[allow(non_upper_case_globals)]
static ErrTableNotResidentById: LazyLock<Error> = LazyLock::new(|| {
    errors::normalize(
        "table not resident in infoschema cache: table_id=%d schema_version=%d",
        [
            errors::rfc_code_text(ERR_TABLE_NOT_RESIDENT_BY_ID_RFC),
            errors::mysql_error_code(errno::ErrInfoSchemaChanged as isize),
        ],
    )
});

/// Constructs the non-`blocked` SIEVE-miss retry sentinel for a synchronous `TableByName` miss.
// glue: typed SIEVE cache miss sentinel for InfoSchemaLookup::table_by_name (D06.3 §2.3)
pub fn table_not_resident_by_name_error(
    schema: &CIStr,
    table: &CIStr,
    schema_version: i64,
) -> Error {
    ErrTableNotResidentByName.gen_with_stack_by_args(vec![
        Arg::from(schema.l.clone()),
        Arg::from(table.l.clone()),
        Arg::Int(schema_version, "int64"),
    ])
}

/// Constructs the non-`blocked` SIEVE-miss retry sentinel for a synchronous `TableByID` miss.
// glue: typed SIEVE cache miss sentinel for InfoSchemaLookup::table_by_id (D06.3 §2.3)
pub fn table_not_resident_by_id_error(table_id: i64, schema_version: i64) -> Error {
    ErrTableNotResidentById.gen_with_stack_by_args(vec![
        Arg::Int(table_id, "int64"),
        Arg::Int(schema_version, "int64"),
    ])
}

/// Extracts the missing [`NotResidentTarget`] if `err` (or any cause in its `cause()` chain) is
/// a synchronous `InfoSchemaLookup` SIEVE-miss retry sentinel.
// glue: typed SIEVE cache miss sentinel detector for async session retry (D06.3 §2.3)
pub fn is_table_not_resident(mut err: &Error) -> Option<NotResidentTarget> {
    loop {
        if err.equal(&ErrTableNotResidentByName)
            && let [
                Arg::Str(schema),
                Arg::Str(table),
                Arg::Int(schema_version, _),
            ] = err.args()
        {
            return Some(NotResidentTarget::ByName {
                schema: String::from_utf8_lossy(schema).into_owned(),
                table: String::from_utf8_lossy(table).into_owned(),
                schema_version: *schema_version,
            });
        }
        if err.equal(&ErrTableNotResidentById)
            && let [Arg::Int(table_id, _), Arg::Int(schema_version, _)] = err.args()
        {
            return Some(NotResidentTarget::ById {
                table_id: *table_id,
                schema_version: *schema_version,
            });
        }
        err = err.cause()?;
    }
}

/// Statement-local [`InfoSchemaLookup`] overlay holding asynchronously preloaded table references
/// (`Arc<PinnedTables>`) ahead of an underlying [`InfoSchemaLookup`] (D06.3 Part 2 spec §2.3).
///
/// Non-retention invariant: must exist only within a single compile/prepare frame and never be
/// stored in `PlanCacheValue`, `PreparedStmtInfo`, `SessionBindingHandle`, or long-lived
/// `SessCtx` fields.
#[derive(Clone)]
pub struct PreloadedInfoSchema {
    inner: Arc<dyn InfoSchemaLookup>,
    pinned: Arc<PinnedTables>,
    force_no_temp_tables: bool,
}

impl PreloadedInfoSchema {
    /// Wraps `inner` with statement-local `pinned` tables.
    // glue: PreloadedInfoSchema constructor (D06.3 §2.3)
    pub fn new(inner: Arc<dyn InfoSchemaLookup>, pinned: Arc<PinnedTables>) -> Self {
        Self {
            inner,
            pinned,
            force_no_temp_tables: false,
        }
    }

    /// Wraps `inner` with statement-local `pinned` tables while reporting
    /// `has_temporary_table() == false` (used by isolated `mysql.bind_info` load validation).
    // glue: PreloadedInfoSchema constructor disabling temporary-table checks (#1329)
    pub fn new_without_temp_tables(
        inner: Arc<dyn InfoSchemaLookup>,
        pinned: Arc<PinnedTables>,
    ) -> Self {
        Self {
            inner,
            pinned,
            force_no_temp_tables: true,
        }
    }
}

impl InfoSchemaLookup for PreloadedInfoSchema {
    // glue: InfoSchemaLookup::table_by_name with pinned-table fast path
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if let Some(t) = self.pinned.get_by_name(&schema.l, &table.l) {
            return Ok(Arc::clone(t.meta()));
        }
        self.inner.table_by_name(schema, table)
    }

    // glue: borrowed zero-Arc-bump TableByName with pinned-table fast path (rs-native-opt)
    fn with_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
        f: &mut dyn FnMut(&TableInfo),
    ) -> Result<(), Error> {
        if let Some(t) = self.pinned.get_by_name(&schema.l, &table.l) {
            f(t.meta());
            return Ok(());
        }
        self.inner.with_table_by_name(schema, table, f)
    }

    // glue: InfoSchemaLookup::full_table_by_name with pinned-table fast path
    fn full_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        if let Some(t) = self.pinned.get_by_name(&schema.l, &table.l) {
            return Ok(Some(Arc::clone(t)));
        }
        self.inner.full_table_by_name(schema, table)
    }

    // glue: InfoSchemaLookup::table_by_id with pinned-table fast path
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(t) = self.pinned.get_by_id(id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        self.inner.table_by_id(id)
    }

    // glue: borrowed zero-Arc-bump TableByID with pinned-table fast path (rs-native-opt)
    fn with_table_by_id(
        &self,
        id: i64,
        f: &mut dyn FnMut(Option<&Arc<TableInfo>>),
    ) -> Result<(), Error> {
        if let Some(t) = self.pinned.get_by_id(id) {
            f(Some(t.meta()));
            return Ok(());
        }
        self.inner.with_table_by_id(id, f)
    }

    // glue: InfoSchemaLookup::full_table_by_id with pinned-table fast path
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        if let Some(t) = self.pinned.get_by_id(id) {
            return Ok(Some(Arc::clone(t)));
        }
        self.inner.full_table_by_id(id)
    }

    // glue: InfoSchemaLookup::find_table_by_tbl_or_part_id with pinned table & partition fast path
    fn find_table_by_tbl_or_part_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(t) = self.pinned.get_by_id(id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        if let Some(t) = self.pinned.get_by_part_id(id) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        self.inner.find_table_by_tbl_or_part_id(id)
    }

    // glue: InfoSchemaLookup delegation
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.inner.schema_name_by_id(id)
    }

    // glue: InfoSchemaLookup delegation
    fn schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        self.inner.schema_by_id(id)
    }

    // glue: InfoSchemaLookup delegation
    fn schema_meta_version(&self) -> i64 {
        self.inner.schema_meta_version()
    }

    // glue: InfoSchemaLookup delegation
    fn has_temporary_table(&self) -> bool {
        !self.force_no_temp_tables && self.inner.has_temporary_table()
    }

    // glue: InfoSchemaLookup delegation
    fn mdl_table_by_id(&self, id: i64) -> Option<tidb_infoschema::table::TableRef> {
        self.inner.mdl_table_by_id(id)
    }

    // glue: InfoSchemaLookup delegation
    fn supports_update_table_info(&self) -> bool {
        self.inner.supports_update_table_info()
    }

    // glue: InfoSchemaLookup delegation
    fn update_table_info(
        &self,
        db: Arc<tidb_model::DBInfo>,
        tbl: tidb_infoschema::table::TableRef,
    ) -> Option<Result<(), Error>> {
        self.inner.update_table_info(db, tbl)
    }

    // glue: zero-map-copy snapshot sharing Arc<PinnedTables>
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Self {
            inner: self.inner.snapshot(),
            pinned: Arc::clone(&self.pinned),
            force_no_temp_tables: self.force_no_temp_tables,
        })
    }
}

/// Compile-frame callback resolving pinned tables for a stale-read schema version.
pub type StalePinnedLookupFn = Arc<dyn Fn(i64) -> Option<Arc<PinnedTables>> + Send + Sync>;

/// Synchronous [`InfoSchemaLookup`] overlay implementing Go's `SessionExtendedInfoSchema`
/// precedence (`local_temporary_tables` -> `mdl_tables` -> `inner`) over any [`InfoSchemaLookup`]
/// (e.g. [`PreloadedInfoSchema`] wrapping [`InfoSchemaV2`]), sharing the transaction's
/// `mdl_tables` across statements (D06.3 Part 2 spec §2.1 & §2.3).
#[derive(Clone)]
pub struct SessionExtendedLookup {
    inner: Arc<dyn InfoSchemaLookup>,
    local_temporary_tables: SharedSessionTables,
    mdl_tables: SharedSessionTables,
    pinned: Option<Arc<PinnedTables>>,
    stale_pinned_lookup: Option<StalePinnedLookupFn>,
}

impl SessionExtendedLookup {
    /// Wraps `inner` with shared `local_temporary_tables` and `mdl_tables` handles.
    // glue: SessionExtendedLookup constructor (D06.3 §2.1)
    pub fn new(
        inner: Arc<dyn InfoSchemaLookup>,
        local_temporary_tables: SharedSessionTables,
        mdl_tables: SharedSessionTables,
    ) -> Self {
        Self {
            inner,
            local_temporary_tables,
            mdl_tables,
            pinned: None,
            stale_pinned_lookup: None,
        }
    }

    /// Attaches statement-local pinned tables checked strictly after `local_temporary_tables` and
    /// `mdl_tables` and before `inner`, avoiding a nested `Arc<PreloadedInfoSchema>` allocation.
    // glue: inline PreloadedInfoSchema overlay on SessionExtendedLookup (D06.3 §2.3)
    pub fn with_pinned(mut self, pinned: Option<Arc<PinnedTables>>) -> Self {
        self.pinned = pinned;
        self
    }

    /// Attaches a compile-frame pinned-table resolver for stale-read `AS OF` InfoSchemas.
    // glue: SessionExtendedLookup stale-read pinned lookup hook (D06.3 §2.3)
    pub fn with_stale_pinned_lookup(mut self, lookup: StalePinnedLookupFn) -> Self {
        self.stale_pinned_lookup = Some(lookup);
        self
    }

    /// Convenience constructor with empty `local_temporary_tables` and `mdl_tables`.
    // glue: SessionExtendedLookup fresh constructor
    pub fn empty(inner: Arc<dyn InfoSchemaLookup>) -> Self {
        Self {
            inner,
            local_temporary_tables: tidb_infoschema::new_shared_session_tables(),
            mdl_tables: tidb_infoschema::new_shared_session_tables(),
            pinned: None,
            stale_pinned_lookup: None,
        }
    }
}

impl InfoSchemaLookup for SessionExtendedLookup {
    // glue: SessionExtendedInfoSchema.TableByName precedence over InfoSchemaLookup
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        if let Some(t) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_name(schema, table))
        {
            return Ok(Arc::clone(t.meta()));
        }
        if let Some(t) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_name(schema, table))
        {
            return Ok(Arc::clone(t.meta()));
        }
        if let Some(t) = self
            .pinned
            .as_deref()
            .and_then(|p| p.get_by_name(&schema.l, &table.l))
        {
            return Ok(Arc::clone(t.meta()));
        }
        self.inner.table_by_name(schema, table)
    }

    // glue: borrowed zero-Arc-bump TableByName over SessionExtendedLookup (rs-native-opt)
    fn with_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
        f: &mut dyn FnMut(&TableInfo),
    ) -> Result<(), Error> {
        if let Some(t) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_name(schema, table))
        {
            f(t.meta());
            return Ok(());
        }
        if let Some(t) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_name(schema, table))
        {
            f(t.meta());
            return Ok(());
        }
        if let Some(t) = self
            .pinned
            .as_deref()
            .and_then(|p| p.get_by_name(&schema.l, &table.l))
        {
            f(t.meta());
            return Ok(());
        }
        self.inner.with_table_by_name(schema, table, f)
    }

    // glue: SessionExtendedInfoSchema.TableByName (full TableRef) precedence over InfoSchemaLookup
    fn full_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        if let Some(t) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_name(schema, table))
        {
            return Ok(Some(t));
        }
        if let Some(t) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_name(schema, table))
        {
            return Ok(Some(t));
        }
        if let Some(t) = self
            .pinned
            .as_deref()
            .and_then(|p| p.get_by_name(&schema.l, &table.l))
        {
            return Ok(Some(Arc::clone(t)));
        }
        self.inner.full_table_by_name(schema, table)
    }

    // glue: SessionExtendedInfoSchema.TableByID precedence over InfoSchemaLookup
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if id <= 0 {
            return Ok(None);
        }
        if let Some(t) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
        {
            return Ok(Some(Arc::clone(t.meta())));
        }
        if let Some(t) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
        {
            return Ok(Some(Arc::clone(t.meta())));
        }
        if let Some(t) = self.pinned.as_deref().and_then(|p| p.get_by_id(id)) {
            return Ok(Some(Arc::clone(t.meta())));
        }
        self.inner.table_by_id(id)
    }

    // glue: borrowed zero-Arc-bump TableByID over SessionExtendedLookup (rs-native-opt)
    fn with_table_by_id(
        &self,
        id: i64,
        f: &mut dyn FnMut(Option<&Arc<TableInfo>>),
    ) -> Result<(), Error> {
        if id <= 0 {
            f(None);
            return Ok(());
        }
        if let Some(t) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
        {
            f(Some(t.meta()));
            return Ok(());
        }
        if let Some(t) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
        {
            f(Some(t.meta()));
            return Ok(());
        }
        if let Some(t) = self.pinned.as_deref().and_then(|p| p.get_by_id(id)) {
            f(Some(t.meta()));
            return Ok(());
        }
        self.inner.with_table_by_id(id, f)
    }

    // glue: SessionExtendedInfoSchema.TableByID (full TableRef) precedence over InfoSchemaLookup
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        if id <= 0 {
            return Ok(None);
        }
        if let Some(t) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
        {
            return Ok(Some(t));
        }
        if let Some(t) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
        {
            return Ok(Some(t));
        }
        if let Some(t) = self.pinned.as_deref().and_then(|p| p.get_by_id(id)) {
            return Ok(Some(Arc::clone(t)));
        }
        self.inner.full_table_by_id(id)
    }

    // glue: FindTableByTblOrPartID precedence over InfoSchemaLookup
    fn find_table_by_tbl_or_part_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if id > 0 {
            if let Some(t) = self
                .local_temporary_tables
                .read()
                .as_ref()
                .and_then(|st| st.table_by_id(id))
            {
                return Ok(Some(Arc::clone(t.meta())));
            }
            if let Some(t) = self
                .mdl_tables
                .read()
                .as_ref()
                .and_then(|st| st.table_by_id(id))
            {
                return Ok(Some(Arc::clone(t.meta())));
            }
            if let Some(p) = self.pinned.as_deref() {
                if let Some(t) = p.get_by_id(id) {
                    return Ok(Some(Arc::clone(t.meta())));
                }
                if let Some(t) = p.get_by_part_id(id) {
                    return Ok(Some(Arc::clone(t.meta())));
                }
            }
        }
        self.inner.find_table_by_tbl_or_part_id(id)
    }

    // glue: SessionExtendedInfoSchema.SchemaByID precedence over InfoSchemaLookup
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        self.schema_by_id(id).map(|db| db.name.clone())
    }

    // glue: SessionExtendedInfoSchema.SchemaByID precedence over InfoSchemaLookup
    fn schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        if let Some(db) = self
            .local_temporary_tables
            .read()
            .as_ref()
            .and_then(|st| st.schema_by_id(id))
        {
            return Some(db);
        }
        if let Some(db) = self
            .mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.schema_by_id(id))
        {
            return Some(db);
        }
        self.inner.schema_by_id(id)
    }

    // glue: SessionExtendedInfoSchema.SchemaMetaVersion
    fn schema_meta_version(&self) -> i64 {
        self.inner.schema_meta_version()
    }

    // glue: SessionExtendedInfoSchema.HasTemporaryTable
    fn has_temporary_table(&self) -> bool {
        self.local_temporary_tables
            .read()
            .as_ref()
            .is_some_and(|st| st.count() > 0)
            || self.inner.has_temporary_table()
    }

    // glue: SessionExtendedInfoSchema.MdlTables.TableByID
    fn mdl_table_by_id(&self, id: i64) -> Option<tidb_infoschema::table::TableRef> {
        self.mdl_tables
            .read()
            .as_ref()
            .and_then(|st| st.table_by_id(id))
    }

    // glue: SessionExtendedInfoSchema type assertion
    fn supports_update_table_info(&self) -> bool {
        true
    }

    // glue: SessionExtendedInfoSchema.UpdateTableInfo
    fn update_table_info(
        &self,
        db: Arc<tidb_model::DBInfo>,
        tbl: tidb_infoschema::table::TableRef,
    ) -> Option<Result<(), Error>> {
        let mut guard = self.mdl_tables.write();
        Some(
            guard
                .get_or_insert_with(new_session_tables)
                .add_table(db, tbl),
        )
    }

    // glue: stale-read InfoSchema overlay preserving PreloadedInfoSchema
    fn wrap_stale_info_schema(
        &self,
        is: Arc<tidb_infoschema::InfoSchemaV2>,
    ) -> Arc<dyn InfoSchemaLookup> {
        let ver = is.schema_meta_version();
        let pinned = self.stale_pinned_lookup.as_ref().and_then(|f| f(ver));
        let mut ext =
            SessionExtendedLookup::empty(is as Arc<dyn InfoSchemaLookup>).with_pinned(pinned);
        ext.stale_pinned_lookup = self.stale_pinned_lookup.clone();
        Arc::new(ext)
    }

    // glue: snapshot sharing the transaction's mdl_tables handle
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(Self {
            inner: self.inner.snapshot(),
            local_temporary_tables: Arc::clone(&self.local_temporary_tables),
            mdl_tables: Arc::clone(&self.mdl_tables),
            pinned: self.pinned.clone(),
            stale_pinned_lookup: self.stale_pinned_lookup.clone(),
        })
    }
}

/// The new session's InfoSchema (D06.3): synchronous resident lookups returning a typed retry
/// sentinel ([`table_not_resident_by_name_error`] / [`table_not_resident_by_id_error`]) on a SIEVE
/// cache miss so the async session boundary can load, pin, and retry (D06.3 Part 2 §2.3).
impl InfoSchemaLookup for InfoSchemaV2 {
    // glue: interface method infoschema.InfoSchema.TableByName (infoschemaV2.TableByName without the TiKV load)
    fn table_by_name(&self, schema: &CIStr, table: &CIStr) -> Result<Arc<TableInfo>, Error> {
        match self
            .with_table_by_name_resident(schema, table, |t| t.map(|t| Arc::clone(t.meta())))?
        {
            Some(meta) => Ok(meta),
            None => Err(table_not_resident_by_name_error(
                schema,
                table,
                self.schema_meta_version(),
            )),
        }
    }
    // glue: borrowed zero-Arc-bump TableByName via InfoSchemaV2 hot slots (rs-native-opt)
    fn with_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
        f: &mut dyn FnMut(&TableInfo),
    ) -> Result<(), Error> {
        let hit = self.with_table_by_name_resident(schema, table, |t| {
            if let Some(t) = t {
                f(t.meta());
                true
            } else {
                false
            }
        })?;
        if hit {
            Ok(())
        } else {
            Err(table_not_resident_by_name_error(
                schema,
                table,
                self.schema_meta_version(),
            ))
        }
    }
    // glue: interface method infoschema.InfoSchema.TableByName (resident TableRef, N13 M-SHARE)
    fn full_table_by_name(
        &self,
        schema: &CIStr,
        table: &CIStr,
    ) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        match self.table_by_name_resident(schema, table)? {
            Some(t) => Ok(Some(t)),
            None => Err(table_not_resident_by_name_error(
                schema,
                table,
                self.schema_meta_version(),
            )),
        }
    }
    // glue: interface method infoschema.InfoSchema.TableByID (infoschemaV2.TableByID without the TiKV load)
    fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        match self.with_table_by_id_resident_checked(id, |t| t.map(|t| Arc::clone(t.meta()))) {
            Ok(t) => Ok(t),
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::Incompatible(err)) => {
                Err(err)
            }
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::NotResident) => Err(
                table_not_resident_by_id_error(id, self.schema_meta_version()),
            ),
        }
    }
    // glue: borrowed zero-Arc-bump TableByID via InfoSchemaV2 hot slots (rs-native-opt)
    fn with_table_by_id(
        &self,
        id: i64,
        f: &mut dyn FnMut(Option<&Arc<TableInfo>>),
    ) -> Result<(), Error> {
        match self.with_table_by_id_resident_checked(id, |t| f(t.map(|t| t.meta()))) {
            Ok(()) => Ok(()),
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::Incompatible(err)) => {
                Err(err)
            }
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::NotResident) => Err(
                table_not_resident_by_id_error(id, self.schema_meta_version()),
            ),
        }
    }
    // glue: interface method infoschema.InfoSchema.TableByID (resident TableRef, N13 M-SHARE)
    fn full_table_by_id(&self, id: i64) -> Result<Option<tidb_infoschema::table::TableRef>, Error> {
        match self.table_by_id_resident_checked(id) {
            Ok(t) => Ok(t),
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::Incompatible(err)) => {
                Err(err)
            }
            Err(tidb_infoschema::infoschema_v2::ResidentTableByIdError::NotResident) => Err(
                table_not_resident_by_id_error(id, self.schema_meta_version()),
            ),
        }
    }
    // glue: interface method infoschema.FindTableByTblOrPartID (infoschemaV2 without the TiKV load)
    fn find_table_by_tbl_or_part_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
        if let Some(tbl) = InfoSchemaLookup::table_by_id(self, id)? {
            return Ok(Some(tbl));
        }
        let Some(table_id) = self.table_id_by_partition_id(id) else {
            return Ok(None);
        };
        InfoSchemaLookup::table_by_id(self, table_id)
    }
    // glue: interface method infoschema.InfoSchema.SchemaByID
    fn schema_name_by_id(&self, id: i64) -> Option<CIStr> {
        InfoSchemaV2::schema_by_id(self, id).map(|db| db.name.clone())
    }
    // glue: interface method infoschema.InfoSchema.SchemaByID
    fn schema_by_id(&self, id: i64) -> Option<Arc<tidb_model::DBInfo>> {
        InfoSchemaV2::schema_by_id(self, id)
    }
    // glue: interface method infoschema.InfoSchema.SchemaMetaVersion
    fn schema_meta_version(&self) -> i64 {
        InfoSchemaV2::schema_meta_version(self)
    }
    // glue: interface method infoschema.InfoSchema.HasTemporaryTable
    fn has_temporary_table(&self) -> bool {
        self.base().has_temporary_table()
    }
    // glue: Go interface value copy (the version's Arcs are shared, N13)
    fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
        Arc::new(self.clone())
    }
}

/// The cacheability decision of `GeneratePlanCacheStmtWithAST` (Go L141-170): "plan cache
/// is disabled" when the session's switch is off, otherwise `IsASTCacheable` for a prepared
/// statement, then the `Fix49736` override. Returns `(cacheable, reason, warnings)`: `reason`
/// becomes `PlanCacheStmt.UncacheableReason` (warned again on every EXECUTE by
/// `GetPlanFromPlanCache`), and `warnings` are the ones Go appends to the statement context
/// at this point (`force plan-cache: ...` or `skip prepared plan-cache: ...`), for the caller
/// to append. A separate function so that the prototype's prepared statements report the
/// same reason (`poc-session`, #512): they never reach the rest of
/// `GeneratePlanCacheStmtWithAST`.
///
/// `is` is `None` only for the prototype in `--new-stack=off`, which has no ported
/// InfoSchema: `IsASTCacheable` then skips the table checks, as Go does for a nil schema.
// go-part: GeneratePlanCacheStmtWithAST
pub fn prepare_cacheability(
    vars: &SessionVars,
    is_prep_stmt: bool,
    stmt: &Stmt,
    is: Option<&dyn InfoSchemaLookup>,
) -> Result<(bool, String, Vec<Error>), Error> {
    let mut warnings = Vec::new();
    let mut cacheable;
    let mut reason;
    if is_prep_stmt && !vars.enable_prepared_plan_cache
        || !is_prep_stmt && !vars.enable_non_prepared_plan_cache
    {
        cacheable = false;
        reason = "plan cache is disabled".to_owned();
    } else {
        if is_prep_stmt {
            (cacheable, reason) = is_ast_cacheable(vars, stmt, is)?;
        } else {
            cacheable = true; // it is already checked here
            reason = String::new();
        }

        if !cacheable
            && fixcontrol::get_bool_with_default(
                &vars.state.optimizer_fix_control,
                fixcontrol::Fix49736,
                false,
            )
        {
            warnings.push(tidb_base::errors::new_no_stack_error(format!(
                "force plan-cache: may use risky cached plan: {reason}"
            )));
            cacheable = true;
            reason = String::new();
        }

        if !cacheable {
            warnings.push(tidb_base::errors::new_no_stack_error(format!(
                "skip prepared plan-cache: {reason}"
            )));
        }
    }
    Ok((cacheable, reason, warnings))
}

/// `ast.Prepared`: the prepared statement and its label.
#[derive(Debug)]
pub struct Prepared {
    pub stmt: Box<Stmt>,
    /// `StmtType`: `stmtctx.GetStmtLabel`.
    pub stmt_type: String,
}

/// PointGetExecutorCache caches the PointGetExecutor to further improve its performance.
/// Don't forget to reset this executor when the prior plan is invalid.
///
/// The executor is the executor crate's (above this one), kept as `Any`.
#[derive(Default)]
pub struct PointGetExecutorCache {
    /// `ColumnInfos any`: the column infos of the cached executor.
    pub column_infos: Option<Box<dyn Any + Send>>,
    /// Executor is only used for point get scene.
    /// Notice that we should only cache the PointGetExecutor that have a snapshot with
    /// MaxTS in it. If the current plan is not PointGet or does not use MaxTS optimization,
    /// this value should be nil here.
    pub executor: Option<Box<dyn Any + Send>>,
}

/// Precomputed `(schema_or_none_for_live_current_db, table)` preload targets for
/// `load_stmt_tables_into` (`rs-native-opt`).
pub type PreloadTableTargets = Arc<[(Option<CIStr>, CIStr)]>;

/// PlanCacheStmt store prepared ast from PrepareExec and other related fields
///
/// Not ported (with the reason): `tables` (the table statistics of the plan cache key, A3).
pub struct PlanCacheStmt {
    pub prepared_ast: Prepared,
    pub resolve_ctx: ContextRef,
    /// Cached SQL binding matching metadata (`bindinfo.BindingMatchInfo`, D13.2).
    pub binding_info: crate::bindinfo::BindingMatchInfo,
    /// which DB the statement will be processed over
    pub stmt_db: String,
    /// `VisitInfos` collected during `PREPARE`, re-checked against the session's live
    /// `PrivilegeManager` and `active_roles` on every `EXECUTE` cache hit (D04.1 / D13.1).
    /// Stored behind `Arc<[_]>` so cache hits share the slice without deep-cloning `VisitInfo`.
    pub visit_infos: Arc<[crate::core::planbuilder::VisitInfo]>,
    /// Underlying `VisitInfo`s of `SQL SECURITY DEFINER` views expanded during `PREPARE`,
    /// re-checked against each view's definer on every `EXECUTE` cache hit (R29/R30 §5.2 item 8).
    pub definer_visit_infos: Arc<[crate::core::planbuilder::DefinerViewVisitInfo]>,
    /// The offsets of the parameter markers, in order (see the module doc).
    pub params: Vec<usize>,

    pub point_get: PointGetExecutorCache,

    /// below fields are for PointGet short path
    pub schema_version: i64,

    /// RelateVersion stores the true cache plan table schema version, since each table
    /// schema can be updated separately in transaction.
    pub relate_version: HashMap<i64, u64>,

    /// Whether this stmt is cacheable.
    pub stmt_cacheable: bool,
    /// Why this stmt is uncacheable.
    pub uncacheable_reason: String,

    /// `len(limits)`: the number of LIMIT clauses (planCacheStmtProcessor).
    pub limits: usize,
    /// The parameter markers of the LIMIT clauses' count and offset (Go reads them through
    /// `limits`, whose markers hold the values): their orders, in Go's order (each clause's
    /// count, then its offset).
    pub limit_params: Vec<usize>,
    pub has_subquery: bool,
    /// Whether `prepared_ast` contains a subquery anywhere, computed by the first `EXECUTE`.
    /// Unlike `has_subquery`, which the cacheability walk may leave unset when it stops early.
    pub ast_has_subquery: std::sync::OnceLock<bool>,

    pub normalized_sql: String,
    /// The normalized plan and plan digest of the plan generated for the cache
    /// (`generateNewPlan`), set on the statement context on a cache hit.
    pub normalized_plan: String,
    pub plan_digest: Option<tidb_parser::Digest>,
    /// `SQLDigest` (Go's `*parser.Digest`, never nil once the statement is generated).
    pub sql_digest: tidb_parser::Digest,
    pub for_update_read: bool,
    /// The stale read ts evaluator of a statement with `AS OF` (or prepared under
    /// `tidb_read_staleness` / `tx_read_ts`), called again by every `EXECUTE` (D05.4).
    pub snapshot_ts_evaluator: Option<tidb_sessiontxn::staleread::StalenessTSEvaluator>,

    /// the different between NormalizedSQL, NormalizedSQL4PC and StmtText: see Go.
    pub stmt_text: String,

    /// Raw SQL bytes passed to `PREPARE` (before `OpDecodeReplace` / lossy decoding): used for
    /// `SelectField` `Span` slicing (avoiding GBK/latin1 byte-offset drift) and as the primary
    /// key bytes in [`PlanCacheKey`] (preventing `\xff\xfe` vs `??` collisions in
    /// `InstancePlanCache`).
    pub stmt_raw_bytes: Arc<[u8]>,

    /// The `sql_mode` active when `PREPARE` parsed `stmt_raw_bytes` into `prepared_ast`.
    /// Included in `PlanCacheKey` alongside execution-time `vars.sql_mode` so that
    /// executing a statement prepared under one `sql_mode` after `SET sql_mode = ...`
    /// cannot poison the instance plan cache entry for a later `PREPARE` of the same text
    /// under the new `sql_mode` (#509).
    pub parse_sql_mode: i64,

    /// Prepare-time `@@character_set_client` (used both for `SelectField` span decoding on
    /// `EXECUTE` cache misses after `SET NAMES`, and in [`PlanCacheKey`] to prevent cross-session
    /// collisions when identical raw bytes decode differently under `gbk` vs `utf8mb4`).
    pub parse_charset_client: &'static str,
    /// Prepare-time `@@character_set_connection` (included in [`PlanCacheKey`]).
    pub parse_charset_connection: &'static str,
    /// Prepare-time `@@collation_connection` (included in [`PlanCacheKey`]).
    pub parse_collation_connection: &'static str,

    /// dbName and tbls are used to add metadata lock.
    pub db_name: Vec<CIStr>,
    pub tbls: Vec<Arc<TableInfo>>,

    /// The instance plan cache key of the last EXECUTE, reused as the buffer of the next
    /// one (the plan-cache exception A3 spec §3.4: the lookup does not allocate).
    pub cache_key: PlanCacheKey,

    /// Precomputed `(schema_or_none_for_live_current_db, table)` targets extracted once at
    /// `PREPARE` time for `load_stmt_tables_into` (`rs-native-opt`). `None` means uninitialized
    /// (e.g. `PlanCacheStmt::default()` in unit tests); `Some(slice)` caches the immutable AST
    /// table targets, with `None` schema when unqualified and `stmt_db` was empty at prepare time.
    pub preload_tables: Option<PreloadTableTargets>,
}

impl Default for PlanCacheStmt {
    /// Go's zero `PlanCacheStmt{}` (tests build one to hold a cached executor): an empty
    /// statement.
    // glue: Go zero value
    fn default() -> Self {
        PlanCacheStmt {
            prepared_ast: Prepared {
                stmt: Box::new(Stmt::Unported(Box::new(tidb_parser::Node {
                    kind: "",
                    span: tidb_parser::Span::default(),
                    children: Vec::new(),
                }))),
                stmt_type: String::new(),
            },
            resolve_ctx: Arc::new(parking_lot::Mutex::new(crate::core::resolve::new_context())),
            binding_info: crate::bindinfo::BindingMatchInfo::default(),
            stmt_db: String::new(),
            visit_infos: Arc::from([]),
            definer_visit_infos: Arc::from([]),
            params: Vec::new(),
            point_get: PointGetExecutorCache::default(),
            schema_version: 0,
            relate_version: HashMap::new(),
            stmt_cacheable: false,
            uncacheable_reason: String::new(),
            limits: 0,
            limit_params: Vec::new(),
            has_subquery: false,
            ast_has_subquery: std::sync::OnceLock::new(),
            normalized_sql: String::new(),
            normalized_plan: String::new(),
            plan_digest: None,
            sql_digest: tidb_parser::Digest::default(),
            for_update_read: false,
            snapshot_ts_evaluator: None,
            stmt_text: String::new(),
            stmt_raw_bytes: Arc::from([] as [u8; 0]),
            parse_sql_mode: 0,
            parse_charset_client: tidb_parser::gocharset::CharsetUTF8MB4,
            parse_charset_connection: tidb_parser::gocharset::CharsetUTF8MB4,
            parse_collation_connection: tidb_parser::gocharset::CollationUTF8MB4,
            db_name: Vec::new(),
            tbls: Vec::new(),
            cache_key: PlanCacheKey::default(),
            preload_tables: None,
        }
    }
}

/// Extracts immutable `(schema, table)` preload targets once at `PREPARE` time for
/// `load_stmt_tables_into` (`rs-native-opt`).
///
/// Unqualified table references resolve against `stmt_db` when non-empty, or store `None` so
/// execution resolves them against the session's live `current_db`.
// glue: precomputed preload table targets for PlanCacheStmt (rs-native-opt)
pub fn extract_preload_tables(stmt: &Stmt, stmt_db: &str) -> PreloadTableTargets {
    let raw = statement_table_names(stmt);
    if raw.is_empty() {
        return Arc::from([]);
    }
    let stmt_db_ci = (!stmt_db.is_empty()).then(|| CIStr::new(stmt_db));
    let mut out = Vec::with_capacity(raw.len());
    for (schema, table) in raw {
        let schema_ci = if !schema.is_empty() {
            Some(CIStr::new(&schema))
        } else {
            stmt_db_ci.clone()
        };
        out.push((schema_ci, CIStr::new(&table)));
    }
    Arc::from(out)
}

/// A prepared statement shared by the session's statement map (`SessionVars.PreparedStmts`)
/// and the statements that execute it.
pub type PlanCacheStmtRef = Arc<parking_lot::Mutex<PlanCacheStmt>>;

/// `markers[i].SetOrder(i)` for the markers of `stmt`, `sorted_offsets` being their offsets
/// sorted by position (what the extractor collected, sorted).
///
/// Go's extractor holds the marker nodes themselves and writes each one's order through
/// its pointer. The Rust walk lends each node only for the call, so the extractor keeps the
/// offsets, and this second walk over the same statement gives each marker the index of its
/// offset among the sorted offsets. A marker has its own byte offset, so the index is the
/// marker's place in Go's sorted slice: the same numbering. Without it every marker kept the
/// parser's order 0 and read the first parameter (#352).
// go-part: GeneratePlanCacheStmtWithAST, ExtractAndSortParamMarkers (the SetOrder loop)
fn set_param_marker_orders(stmt: &Stmt, sorted_offsets: &[usize]) {
    struct SetOrder<'a>(&'a [usize]);
    impl Visit for SetOrder<'_> {
        // glue: ast.Visitor (the SetOrder loop)
        fn enter(&mut self, _: CNode<'_>) -> bool {
            false
        }
        // glue: ast.Visitor (the SetOrder loop)
        fn leave(&mut self, n: CNode<'_>) -> bool {
            if let CNode::ParamMarker(x) = n {
                let i = self.0.binary_search(&x.offset);
                debug_assert!(i.is_ok(), "a marker the extractor did not see");
                if let Ok(i) = i {
                    x.set_order(i);
                }
            }
            true
        }
        // glue: ast.Visitor (the extractor already walked the same statement without error)
        fn fail(&mut self, _: Error) {}
    }
    Walker(&mut SetOrder(sorted_offsets)).stmt(stmt);
}

/// paramMarkerExtractor extracts all the param markers in the AST (by `Leave` order).
#[derive(Default)]
struct ParamMarkerExtractor {
    /// The markers' offsets.
    markers: Vec<usize>,
    err: Option<Error>,
}

impl Visit for ParamMarkerExtractor {
    // go: paramMarkerExtractor.Enter L1
    fn enter(&mut self, _: CNode<'_>) -> bool {
        false
    }
    // go: paramMarkerExtractor.Leave L1
    fn leave(&mut self, n: CNode<'_>) -> bool {
        if let CNode::ParamMarker(x) = n {
            self.markers.push(x.offset);
        }
        true
    }
    // glue: a node not in the Rust AST may hold markers
    fn fail(&mut self, e: Error) {
        self.err.get_or_insert(e);
    }
}

/// Collects the table names of a statement (CTE names included: their lookup simply fails).
#[derive(Default)]
struct TableNameCollector {
    names: Vec<(String, String)>,
}

impl Visit for TableNameCollector {
    // glue: ast.Visitor (statement_table_names)
    fn enter(&mut self, n: CNode<'_>) -> bool {
        if let CNode::TableName(t) = n {
            self.names.push((t.schema.o.clone(), t.name.o.clone()));
        }
        false
    }
    // glue: ast.Visitor (statement_table_names)
    fn leave(&mut self, _: CNode<'_>) -> bool {
        true
    }
    // glue: ast.Visitor (statement_table_names: the rest of the walk is skipped)
    fn fail(&mut self, _: Error) {}
}

/// The `(schema, table)` names a statement refers to, the schema empty where the statement
/// gives none. The session loads these tables into the InfoSchema's table cache before the
/// synchronous planner looks them up (D06.3 spec §11.2).
// glue: the tables to load before planning (D06.3 spec §11.2)
pub fn statement_table_names(stmt: &Stmt) -> Vec<(String, String)> {
    let mut c = TableNameCollector::default();
    Walker(&mut c).stmt(stmt);
    let show = match stmt {
        Stmt::Show(s) => Some(s.as_ref()),
        Stmt::Explain(e) => match &e.stmt {
            Stmt::Show(s) => Some(s.as_ref()),
            _ => None,
        },
        Stmt::Trace(t) => match &t.stmt {
            Stmt::Show(s) => Some(s.as_ref()),
            _ => None,
        },
        _ => None,
    };
    if let Some(show) = show
        && !show.db_name.is_empty()
        && show.table.as_ref().is_some_and(|t| t.schema.l().is_empty())
        && let Some(first) = c.names.first_mut()
        && first.0.is_empty()
    {
        first.0 = show.db_name.clone();
    }
    c.names
}

/// GeneratePlanCacheStmtWithAST generates the PlanCacheStmt structure for this AST.
/// paramSQL is the corresponding parameterized sql like 'select * from t where a<? and b>?'.
/// paramStmt is the Node of paramSQL.
///
/// Returns the statement, what PREPARE reads of the plan `PlanBuilder.Build` returns (Go's
/// `base.Plan`: its schema and output names, [`BuiltPlanInfo`]) and the parameter count.
/// The plan is built in the statement's planning context `ctx`, built by the caller from the
/// session's parts like `planner.Optimize`'s ([`crate::planctx::SessionPlanCtx`]).
///
/// Differences (all boundary stubs, see the spec): the statement label is `"Select"` for a
/// SELECT and `blocked-by:D12.0` otherwise; `planCacheStmtProcessor` is
/// ported except the table list it keeps for the plan cache key (A3); `checkPreparedPriv`
/// checks the bound `PrivilegeManager` when present and omits table locks (write path).
///
/// `parsed_param_markers` is the number of `?` the parser built for `param_stmt`
/// (`ParseOutput::param_markers`), which Go does not have: if the AST walk finds a
/// different number, the walk missed a marker that would keep order 0, and PREPARE stops at
/// a boundary instead of numbering the markers wrongly (#356, plan cache spec §5).
// glue: UTF-8 wrapper delegating to generate_plan_cache_stmt_with_ast_bytes
pub fn generate_plan_cache_stmt_with_ast(
    ctx: &mut PlanCtx<'_>,
    is_prep_stmt: bool,
    param_sql: &str,
    param_stmt: Stmt,
    parsed_param_markers: usize,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
) -> Result<(PlanCacheStmt, Option<BuiltPlanInfo>, usize), Error> {
    let opts = tidb_parser::ParseOptions {
        window_functions: ctx.vars.enable_window_function,
        sql_mode: tidb_base::mysql::SQLMode(ctx.vars.sql_mode),
        ..tidb_parser::ParseOptions::default()
    };
    generate_plan_cache_stmt_with_ast_bytes(
        ctx,
        is_prep_stmt,
        param_sql.as_bytes(),
        param_sql,
        &opts,
        param_stmt,
        parsed_param_markers,
        is,
        domain_is,
        tidb_sessiontxn::staleread::StaleReadInputs::default(),
    )
}

/// Maps an unported parsed DML [`Stmt::Unported`] node to Go's statement label (`"Insert"`,
/// `"Replace"`, `"Update"`, `"Delete"`), or `None` for any other statement.
// glue: read-only node DML PREPARE classification (#978, #979)
pub fn unported_dml_label(stmt: &Stmt) -> Option<&'static str> {
    let Stmt::Unported(n) = stmt else {
        return None;
    };
    match n.kind.split('#').next().unwrap_or("") {
        "InsertIntoStmt" => Some("Insert"),
        "ReplaceIntoStmt" => Some("Replace"),
        "UpdateStmt" | "UpdateStmtNoWith" => Some("Update"),
        "DeleteFromStmt" | "DeleteWithoutUsingStmt" | "DeleteWithUsingStmt" => Some("Delete"),
        _ => None,
    }
}

/// Returns `true` when `stmt` is a parsed DML statement (`INSERT`/`REPLACE`/`UPDATE`/`DELETE`)
/// represented as `Stmt::Unported` on the read-only node (`#978`, `#979`).
// glue: read-only node DML PREPARE predicate
pub fn is_prepare_only_dml(stmt: &Stmt) -> bool {
    unported_dml_label(stmt).is_some()
}

/// Returns `true` if `stmt` contains a `SELECT ... FOR UPDATE` / `FOR SHARE` /
/// `LOCK IN SHARE MODE` locking clause (recursively across set-operation branches).
// glue: locking-read predicate shared by EXECUTE fast-plan bypass and read-only checks
pub fn stmt_has_select_lock(stmt: &Stmt) -> bool {
    fn select_has_lock(sel: &tidb_parser::ast::SelectStmt) -> bool {
        sel.lock_info.as_ref().is_some_and(|l| {
            l.lock_type != tidb_parser::ast::SelectLockType::None || l.unported.is_some()
        })
    }
    fn list_has_lock(list: &tidb_parser::ast::SetOprSelectList) -> bool {
        list.selects.iter().any(|node| match node {
            tidb_parser::ast::SetOprNode::Select(sel) => select_has_lock(sel),
            tidb_parser::ast::SetOprNode::List(inner) => list_has_lock(inner),
            tidb_parser::ast::SetOprNode::Unported(_) => false,
        })
    }
    match stmt {
        Stmt::Select(sel) => select_has_lock(sel),
        Stmt::SetOpr(set_opr) => list_has_lock(&set_opr.select_list),
        _ => false,
    }
}

/// `GeneratePlanCacheStmtWithAST`: parses the parameter markers, preprocesses, builds the
/// plan once for its schema, and collects the metadata lock tables.
///
/// Known difference vs Go TiDB v8.5.8 for DML `PREPARE` (tracked in `#979` and
/// `specs/D12.12-prepare/spec.md` §5):
/// On the read-only node, DML ASTs (`INSERT`, `REPLACE`, `UPDATE`, `DELETE`) are not ported
/// (`Stmt::Unported`), so `Preprocess` and `PlanBuilder.Build` (`buildInsert` / `buildUpdate` /
/// `buildDelete`) cannot run. To allow benchmark harnesses and drivers that eagerly prepare all
/// statements at startup (e.g. `tiup bench tpcc --weight 0,0,50,0,50`, `#978`), `PREPARE`
/// accepts syntactically valid DML parsed by the full Go grammar and returns Go's wire metadata
/// (`column_count = 0`, exact `param_count = parsed_param_markers`), while `EXECUTE` rejects it
/// with `1235` (or `1792` inside a read-only transaction). Consequently, invalid table/column
/// names or missing write privileges in a DML `PREPARE` are not caught until `EXECUTE`.
///
/// `stale_read_inputs` are the stale read processor's inputs of the `Preprocess` run (D05.4
/// stale read spec §2.7), evaluated by the session over `param_stmt` (the nodes the
/// preprocessor walks: the statement is moved, its nodes are not).
// go: GeneratePlanCacheStmtWithAST L2 (see module doc; read-only DML PREPARE defers table/column validation to EXECUTE, #979)
#[allow(clippy::too_many_arguments)]
pub fn generate_plan_cache_stmt_with_ast_bytes(
    ctx: &mut PlanCtx<'_>,
    is_prep_stmt: bool,
    param_sql_bytes: &[u8],
    param_sql_text: &str,
    parse_opts: &tidb_parser::ParseOptions,
    param_stmt: Stmt,
    parsed_param_markers: usize,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    stale_read_inputs: tidb_sessiontxn::staleread::StaleReadInputs,
) -> Result<(PlanCacheStmt, Option<BuiltPlanInfo>, usize), Error> {
    let vars = &mut *ctx.vars;
    let client_enc = tidb_parser::resolve_parse_encoding(parse_opts.charset_client);

    // Read-only node DML PREPARE (`#978`, `#979`): accept parsed INSERT/REPLACE/UPDATE/DELETE
    // with Go's exact wire metadata (`column_count = 0`, `param_count = parsed_param_markers`)
    // and defer execution rejection (`1235` / `1792`) to `EXECUTE`.
    if let Some(dml_label) = unported_dml_label(&param_stmt) {
        if parsed_param_markers > u16::MAX as usize {
            return Err(ErrPsManyParam.clone());
        }
        let (normalized_sql, digest) = tidb_parser::normalize_digest(param_sql_text);
        let (parse_charset_client, parse_charset_connection, parse_collation_connection) =
            parse_opts.canonical_charsets();
        let preload_tables = extract_preload_tables(&param_stmt, &vars.current_db);
        let prepared_obj = PlanCacheStmt {
            prepared_ast: Prepared {
                stmt_type: dml_label.to_owned(),
                stmt: Box::new(param_stmt),
            },
            resolve_ctx: Arc::new(parking_lot::Mutex::new(crate::core::resolve::new_context())),
            binding_info: crate::bindinfo::BindingMatchInfo::default(),
            stmt_db: vars.current_db.clone(),
            visit_infos: Arc::from([]),
            definer_visit_infos: Arc::from([]),
            stmt_text: param_sql_text.to_owned(),
            stmt_raw_bytes: Arc::from(param_sql_bytes),
            parse_sql_mode: vars.sql_mode,
            parse_charset_client,
            parse_charset_connection,
            parse_collation_connection,
            normalized_sql,
            normalized_plan: String::new(),
            plan_digest: None,
            sql_digest: digest,
            for_update_read: false,
            snapshot_ts_evaluator: None,
            stmt_cacheable: false,
            uncacheable_reason: "DML statement on read-only node".to_owned(),
            db_name: Vec::new(),
            tbls: Vec::new(),
            schema_version: is.schema_meta_version(),
            relate_version: HashMap::new(),
            params: (0..parsed_param_markers).collect(),
            point_get: PointGetExecutorCache::default(),
            limits: 0,
            limit_params: Vec::new(),
            has_subquery: false,
            ast_has_subquery: std::sync::OnceLock::new(),
            cache_key: PlanCacheKey::default(),
            preload_tables: Some(preload_tables),
        };
        return Ok((prepared_obj, None, parsed_param_markers));
    }

    let mut extractor = ParamMarkerExtractor::default();
    Walker(&mut extractor).stmt(&param_stmt);
    if let Some(e) = extractor.err {
        return Err(e);
    }

    // DDL Statements can not accept parameters (pkg/planner/core/plan_cache_utils.go:94-97).
    if matches!(param_stmt, Stmt::CreateIndex(_) | Stmt::DropIndex(_))
        && !extractor.markers.is_empty()
    {
        return Err(ErrPrepareDDL.clone());
    }

    match &param_stmt {
        Stmt::Select(stmt) => {
            if stmt.select_into_opt.is_some() {
                return Err(ErrUnsupportedPs.clone());
            }
        }
        Stmt::Prepare(_) | Stmt::Execute(_) | Stmt::Deallocate(_) => {
            return Err(ErrUnsupportedPs.clone());
        }
        Stmt::SetOpr(_)
        | Stmt::Begin(_)
        | Stmt::Commit(_)
        | Stmt::Rollback(_)
        | Stmt::Use(_)
        | Stmt::Set(_)
        | Stmt::Show(_)
        | Stmt::Explain(_)
        | Stmt::ExplainFor(_)
        | Stmt::Do(_)
        | Stmt::Trace(_)
        | Stmt::Admin(_)
        | Stmt::CreateBinding(_)
        | Stmt::DropBinding(_)
        | Stmt::SetBinding(_)
        | Stmt::Kill(_)
        | Stmt::SetRole(_)
        | Stmt::SetSessionStates(_)
        | Stmt::SetResourceGroup(_)
        | Stmt::DropQueryWatch(_) => {}
        Stmt::CreateIndex(c) if c.is_hypo() => {}
        Stmt::DropIndex(d) if d.is_hypo => {}
        Stmt::CreateIndex(_) | Stmt::DropIndex(_) => {
            return Err(blocked("D09.17", "preparing non-hypothetical DDL"));
        }
        // Unported statements: primarily DML/DDL write-path statements, plus a small set of
        // unported non-DML statements (e.g. FLUSH TABLES). Temporary stub until those
        // statements enter the Rust AST.
        Stmt::Unported(n) => {
            return Err(blocked(
                "D09.15",
                &tidb_sessionctx::stmtctx::unported_stmt_name(n.kind),
            ));
        }
    }

    // Not in Go: the walk must have reached every marker the parser built, or a marker it
    // missed keeps order 0 and reads the first parameter (#352, #356). Checked before the
    // count is first used. Exempt the AST forms whose Go `Accept` intentionally does not
    // visit a sub-expression that may contain `?`: `KillStmt.Expr` (misc.go:1051-1058),
    // `CreateIndexStmt.IndexOption.Condition` (ddl.go:841-848), and
    // `ShowStmt.ShowProfileLimit` (dml.go:3528-3571).
    let allow_unwalked_markers = matches!(&param_stmt, Stmt::Kill(_))
        || matches!(
            &param_stmt,
            Stmt::CreateIndex(ci)
                if ci
                    .index_option
                    .as_ref()
                    .and_then(|o| o.condition.as_ref())
                    .is_some()
        )
        || matches!(&param_stmt, Stmt::Show(s) if s.show_profile_limit.is_some());
    if !allow_unwalked_markers && extractor.markers.len() != parsed_param_markers {
        return Err(Error::plain(
            "internal: parameter marker walk count mismatch",
        ));
    }

    // Prepare parameters should NOT over 2 bytes(MaxUint16)
    // https://dev.mysql.com/doc/internals/en/com-stmt-prepare-response.html#packet-COM_STMT_PREPARE_OK.
    if extractor.markers.len() > u16::MAX as usize {
        return Err(ErrPsManyParam.clone());
    }

    let mut stmt = Box::new(param_stmt);
    let ret = PreprocessorReturn {
        info_schema: Some(InfoSchemaHandle(is.snapshot())),
        ..Default::default()
    };
    let (resolve_ctx, ret) = {
        let mut node_w = new_node_w(&mut stmt);
        node_w.set_raw_sql(param_sql_bytes, client_enc);
        let mut opts: Vec<PreprocessOpt> = vec![
            Box::new(in_prepare),
            with_preprocessor_return(ret),
            with_stale_read_inputs(stale_read_inputs),
        ];
        // domain.GetDomain(sctx), for the metadata lock (preprocess module doc).
        if let Some(d) = domain_is {
            opts.push(with_domain_info_schema(d.snapshot()));
        }
        if let Some(da) = &ctx.domain_accessor {
            opts.push(crate::core::preprocess::with_domain_accessor(Arc::clone(
                da,
            )));
        }
        if let Some(pm) = &ctx.privilege_manager {
            opts.push(crate::core::preprocess::with_privilege_manager(Arc::clone(
                pm,
            )));
        }
        let (ret, res) = preprocess(vars, &mut node_w, opts);
        res?;
        (node_w.get_resolve_context(), ret)
    };
    // ret.InfoSchema: the InfoSchema at the stale read ts for a stale read, else `is`.
    let Some(InfoSchemaHandle(ret_is)) = ret.info_schema else {
        // Preprocess ensures it (ensureInfoSchema).
        return Err(tidb_base::dbterror::plannererrors::ErrInternal
            .gen_with_stack("the preprocessor returned no InfoSchema", vec![]));
    };

    // The parameter markers are appended in visiting order, which may not
    // be the same as the position order in the query string. We need to
    // sort it by position.
    extractor.markers.sort();
    let param_count = extractor.markers.len();
    // for i := 0; i < paramCount; i++ { extractor.markers[i].SetOrder(i) }
    set_param_marker_orders(&stmt, &extractor.markers);

    let mut prepared = Prepared {
        stmt_type: tidb_sessionctx::stmtctx::get_stmt_label(&stmt)?,
        stmt,
    };
    // prepared.Stmt.Text() is paramSQL (PrepareExec passes stmt0.Text()).
    let (normalized_sql, digest) = tidb_parser::normalize_digest(param_sql_text);

    let (mut cacheable, mut reason, warnings) =
        prepare_cacheability(vars, is_prep_stmt, &prepared.stmt, Some(ret_is.as_ref()))?;
    for w in warnings {
        vars.stmt_ctx().append_warning(w);
    }

    // For prepared statements like `prepare st from 'select * from t where a<?'`,
    // parameters are unknown here, so regard them all as NULL: the Rust markers carry no
    // value (see the module doc), and the parameter list is reset by EXECUTE.

    let mut dest_builder = new_plan_builder(&[]);
    let _ = dest_builder.init(vars, Some(InfoSchemaHandle(Arc::clone(&ret_is))), None);
    dest_builder.domain_is = domain_is
        .map(|d| InfoSchemaHandle(d.snapshot()))
        .or_else(|| {
            ctx.domain_info_schema
                .as_ref()
                .map(|d| InfoSchemaHandle(Arc::clone(d)))
        });
    // The Rust AST keeps byte spans into the raw bytes it was parsed from (Go: ast.Node.SetText).
    dest_builder.raw_sql = param_sql_bytes;
    dest_builder.client_enc = Some(client_enc);
    dest_builder.resolve_ctx = Some(Arc::clone(&resolve_ctx));
    let p = if matches!(&*prepared.stmt, Stmt::Explain(ex) if !matches!(ex.stmt, Stmt::Show(_))) {
        let Stmt::Explain(ref mut explain) = *prepared.stmt else {
            unreachable!()
        };
        let explain_plan = dest_builder.build_explain(ctx, explain, ret_is.as_ref())?;
        Some(BuiltPlanInfo {
            schema: explain_plan.schema.clone(),
            output_names: explain_plan.output_names.clone(),
        })
    } else if let Stmt::ExplainFor(ref explain_for) = *prepared.stmt {
        let explain_plan = dest_builder.build_explain_for(ctx, explain_for)?;
        Some(BuiltPlanInfo {
            schema: explain_plan.schema.clone(),
            output_names: explain_plan.output_names.clone(),
        })
    } else if matches!(&*prepared.stmt, Stmt::Trace(_)) {
        let Stmt::Trace(ref mut trace) = *prepared.stmt else {
            unreachable!()
        };
        let trace_plan = dest_builder.build_trace(trace)?;
        if let Some(inner) = trace_plan.stmt_node.lock().take() {
            trace.stmt = inner;
        }
        Some(BuiltPlanInfo {
            schema: trace_plan.schema.clone(),
            output_names: trace_plan.output_names.clone(),
        })
    } else {
        match &*prepared.stmt {
            Stmt::Begin(_)
            | Stmt::Commit(_)
            | Stmt::Rollback(_)
            | Stmt::Kill(_)
            | Stmt::Use(_)
            | Stmt::SetRole(_)
            | Stmt::SetResourceGroup(_)
            | Stmt::DropQueryWatch(_) => {
                let simple = dest_builder.build_simple(ctx, &prepared.stmt)?;
                Some(BuiltPlanInfo {
                    schema: simple.schema.clone(),
                    output_names: simple.output_names.clone(),
                })
            }
            Stmt::Set(set) => {
                let plan = dest_builder.build_set(ctx, set)?;
                Some(BuiltPlanInfo {
                    schema: plan.schema.clone(),
                    output_names: plan.output_names.clone(),
                })
            }
            Stmt::SetSessionStates(raw) => {
                let simple = dest_builder.build_set_session_states(raw);
                Some(BuiltPlanInfo {
                    schema: simple.schema.clone(),
                    output_names: simple.output_names.clone(),
                })
            }
            Stmt::CreateIndex(c) if c.is_hypo() => {
                let ddl = dest_builder.build_ddl(ctx, &prepared.stmt)?;
                Some(BuiltPlanInfo {
                    schema: ddl.schema.clone(),
                    output_names: ddl.output_names.clone(),
                })
            }
            Stmt::DropIndex(d) if d.is_hypo => {
                let ddl = dest_builder.build_ddl(ctx, &prepared.stmt)?;
                Some(BuiltPlanInfo {
                    schema: ddl.schema.clone(),
                    output_names: ddl.output_names.clone(),
                })
            }
            Stmt::Admin(admin) if admin.tp != tidb_parser::ast::AdminStmtType::AdminShowDDLJobs => {
                let plan = dest_builder.build_admin(ctx, admin)?;
                Some(BuiltPlanInfo {
                    schema: plan.schema().clone(),
                    output_names: plan.output_names(),
                })
            }
            // `PlanBuilder.Build`'s `*ast.CreateBindingStmt` / `*ast.DropBindingStmt` /
            // `*ast.SetBindingStmt` cases (`pkg/planner/core/planbuilder.go`).
            Stmt::CreateBinding(_) | Stmt::DropBinding(_) | Stmt::SetBinding(_) => {
                let plan = match &*prepared.stmt {
                    Stmt::CreateBinding(cb) => dest_builder.build_create_bind_plan(ctx, cb)?,
                    Stmt::DropBinding(db) => dest_builder.build_drop_bind_plan(ctx, db)?,
                    Stmt::SetBinding(sb) => dest_builder.build_set_binding_status_plan(ctx, sb)?,
                    _ => unreachable!(),
                };
                Some(BuiltPlanInfo {
                    schema: plan.schema().clone(),
                    output_names: plan.output_names(),
                })
            }
            Stmt::Show(show) if show.tp == tidb_parser::ast::ShowStmtType::TableNextRowId => {
                let plan = dest_builder.build_show_next_row_id_plan(ctx, show);
                Some(BuiltPlanInfo {
                    schema: plan.schema.clone(),
                    output_names: plan.output_names.clone(),
                })
            }
            _ => {
                let built = dest_builder.build(ctx, &prepared.stmt)?;
                Some(BuiltPlanInfo {
                    schema: ctx.arena.get(built).schema(&ctx.arena).clone(),
                    output_names: ctx.arena.get(built).output_names(&ctx.arena).clone(),
                })
            }
        }
    };
    let opt_flag = dest_builder.get_opt_flag();
    let for_update_read = dest_builder.get_is_for_update_read();
    let visit_infos: Arc<[crate::core::planbuilder::VisitInfo]> =
        Arc::from(dest_builder.get_visit_info().to_vec());
    let definer_visit_infos: Arc<[crate::core::planbuilder::DefinerViewVisitInfo]> =
        Arc::from(dest_builder.definer_visit_infos.clone());
    drop(dest_builder);
    let vars = &mut *ctx.vars;

    if cacheable && opt_flag & FLAG_PARTITION_PROCESSOR > 0 {
        // dynamic prune mode is not used, could be that global statistics not yet available!
        cacheable = false;
        reason = "static partition prune mode used".to_owned();
        vars.stmt_ctx()
            .append_warning(tidb_base::errors::new_no_stack_error(format!(
                "skip prepared plan-cache: {reason}"
            )));
    }

    // Collect information for metadata lock.
    let related: Vec<i64> = vars.stmt_ctx().related_table_ids.iter().copied().collect();
    let mut db_name = Vec::with_capacity(related.len());
    let mut tbls = Vec::with_capacity(related.len());
    let mut relate_version = HashMap::with_capacity(related.len());
    for id in related {
        let Some(tbl) = is.table_by_id(id)? else {
            tidb_base::log_error!("table not found in info schema", "tableID" => id);
            return Err(tidb_base::errors::new("table not found in info schema"));
        };
        let Some(db) = is.schema_name_by_id(tbl.dbid) else {
            tidb_base::log_error!("database not found in info schema", "dbID" => tbl.dbid);
            return Err(tidb_base::errors::new("database not found in info schema"));
        };
        db_name.push(db);
        relate_version.insert(id, tbl.revision);
        tbls.push(tbl);
    }

    let (parse_charset_client, parse_charset_connection, parse_collation_connection) =
        parse_opts.canonical_charsets();
    let preload_tables = extract_preload_tables(&prepared.stmt, &vars.current_db);
    let mut prepared_obj = PlanCacheStmt {
        prepared_ast: prepared,
        resolve_ctx,
        binding_info: crate::bindinfo::BindingMatchInfo::default(),
        stmt_db: vars.current_db.clone(),
        visit_infos,
        definer_visit_infos,
        stmt_text: param_sql_text.to_owned(),
        stmt_raw_bytes: Arc::from(param_sql_bytes),
        parse_sql_mode: vars.sql_mode,
        parse_charset_client,
        parse_charset_connection,
        parse_collation_connection,
        normalized_sql,
        normalized_plan: String::new(),
        plan_digest: None,
        sql_digest: digest,
        for_update_read,
        snapshot_ts_evaluator: ret.snapshot_ts_evaluator,
        stmt_cacheable: cacheable,
        uncacheable_reason: reason,
        db_name,
        tbls,
        schema_version: ret_is.schema_meta_version(),
        relate_version,
        params: extractor.markers,
        point_get: PointGetExecutorCache::default(),
        limits: 0,
        limit_params: Vec::new(),
        has_subquery: false,
        ast_has_subquery: std::sync::OnceLock::new(),
        cache_key: PlanCacheKey::default(),
        preload_tables: Some(preload_tables),
    };

    plan_cache_stmt_process(&mut prepared_obj);

    crate::core::plan_cache::check_prepared_priv(
        ctx.vars,
        ret_is.as_ref(),
        ctx.privilege_manager.as_deref(),
        &prepared_obj,
    )?;
    Ok((prepared_obj, p, param_count))
}

/// What PREPARE reads of the plan `PlanBuilder.Build` returns (Go's `base.Plan`): the
/// schema and output names, for the column definitions of the prepare response. The
/// logical plan itself lives in the statement's arena, which ends with PREPARE.
// glue: the parts of base.Plan that PrepareExec reads (the logical plan stays in its arena, N1)
#[derive(Clone, Debug, Default)]
pub struct BuiltPlanInfo {
    /// `p.Schema()`.
    pub schema: tidb_expression::Schema,
    /// `p.OutputNames()`.
    pub output_names: tidb_types::field_name::NameSlice,
}

/// `rule.FlagPartitionProcessor` (the partition pruning rule, D09.12): not set by any rule
/// the new stack runs.
// glue: rule.FlagPartitionProcessor (D09.12)
const FLAG_PARTITION_PROCESSOR: u64 = 1 << 14;

/// `planCacheStmtProcessor` (`paramStmt.Accept(stmtProcessor)`): records the LIMIT clauses
/// (all of them, as Go) and whether there is a subquery, and the tables (for the plan cache key's
/// statistics, A3: not kept).
// glue: paramStmt.Accept(stmtProcessor)
fn plan_cache_stmt_process(stmt: &mut PlanCacheStmt) {
    #[derive(Default)]
    struct P {
        limits: usize,
        limit_params: Vec<usize>,
        has_subquery: bool,
    }
    impl Visit for P {
        // go: planCacheStmtProcessor.Enter L2 (the tables are for the plan cache key's statistics version, which is 0 without a statistics handle)
        fn enter(&mut self, n: CNode<'_>) -> bool {
            match n {
                CNode::Limit(l) => {
                    self.limits += 1;
                    // NewPlanCacheKey reads node.Count and node.Offset when they are
                    // parameter markers.
                    for val in std::iter::once(&l.count).chain(l.offset.as_ref()) {
                        if let tidb_parser::ast::Expr::ParamMarker(m) = val {
                            self.limit_params.push(m.order());
                        }
                    }
                }
                CNode::Subquery => self.has_subquery = true,
                _ => {}
            }
            false
        }
        // go: planCacheStmtProcessor.Leave L1
        fn leave(&mut self, _: CNode<'_>) -> bool {
            true
        }
        // glue: ast.Visitor
        fn fail(&mut self, _: Error) {}
    }
    let mut p = P::default();
    Walker(&mut p).stmt(&stmt.prepared_ast.stmt);
    stmt.limits = p.limits;
    stmt.limit_params = p.limit_params;
    stmt.has_subquery = p.has_subquery;
}

/// The key the session's plan cache stand-in records for `cleanRetryInfo` (Go calls
/// `NewPlanCacheKey` there to delete the closed statement's plan from the session-level
/// cache). tidb-rs has no session-level cache (the plan-cache exception A3, §1.2), so the
/// deletion removes nothing; the key is the statement's database and text, always
/// cacheable, and Go's behaviour of computing every key from the first closed statement is
/// kept (D13.1 tasks). The instance cache's key is [`new_plan_cache_key`].
// glue: the session plan cache stand-in's key (no session-level cache, A3 spec §1.2)
pub fn session_plan_cache_key(
    stmt: &PlanCacheStmt,
) -> Result<(String, String, bool, String), Error> {
    Ok((
        format!("{}\u{0}{}", stmt.stmt_db, stmt.stmt_text),
        String::new(),
        true,
        String::new(),
    ))
}

impl PlanCacheStmt {
    /// DBName returns the database names of the tables (for the metadata lock).
    // go: PlanCacheStmt.DBName L1
    pub fn db_name(&self) -> &[CIStr] {
        &self.db_name
    }

    /// Tbls returns the tables (for the metadata lock).
    // go: PlanCacheStmt.Tbls L1
    pub fn tbls(&self) -> &[Arc<TableInfo>] {
        &self.tbls
    }

    /// SetDBNameAndTbls sets the dbName and tbls fields, cloning the input slices.
    // go: PlanCacheStmt.SetDBNameAndTbls L1
    pub fn set_db_name_and_tbls(&mut self, db_name: &[CIStr], tbls: &[Arc<TableInfo>]) {
        self.db_name = db_name.to_vec();
        self.tbls = tbls.to_vec();
    }
}

/// ExtractAndSortParamMarkers extracts ParamMarkerExpr nodes from the AST, sorts them by
/// position and numbers them (`SetOrder`). Returns the markers' offsets; the Rust markers
/// carry no value, so Go's `Datum.SetNull` / `InExecute = false` have nothing to reset.
// go: ExtractAndSortParamMarkers L2 (offsets returned; the Rust markers hold no value to reset)
pub fn extract_and_sort_param_markers(stmt_node: &Stmt) -> Result<Vec<usize>, Error> {
    let mut extractor = ParamMarkerExtractor::default();
    Walker(&mut extractor).stmt(stmt_node);
    if let Some(e) = extractor.err {
        return Err(e);
    }
    extractor.markers.sort();
    set_param_marker_orders(stmt_node, &extractor.markers);
    Ok(extractor.markers)
}

/// CollectPlanCacheStmtInfo walks the AST to populate the limits and hasSubquery of the
/// statement (the tables are for the plan cache key, A3).
// go: CollectPlanCacheStmtInfo L2 (the tables are for the plan cache key, A3)
pub fn collect_plan_cache_stmt_info(stmt: &mut PlanCacheStmt) {
    plan_cache_stmt_process(stmt);
}

/// GetPreparedStmt extract the prepared statement from the execute statement.
///
/// Go caches the statement found by name in the node (`stmt.PrepStmt = prepStmt`); the
/// statement node is shared here (`Arc<Stmt>`, read-only), so a later call looks the name up
/// again and finds the same statement (nothing can deallocate it inside one statement). Go's
/// type assertion panics on a value that is not a `PlanCacheStmt`; that is an error here.
// go: GetPreparedStmt L2 (the statement found by name is not written back into the shared node)
pub fn get_prepared_stmt(
    stmt: &ExecuteStmt,
    vars: &SessionVars,
) -> Result<PlanCacheStmtRef, Error> {
    if let Some(prep_stmt) = &stmt.prep_stmt {
        return as_plan_cache_stmt(Arc::clone(prep_stmt));
    }
    if !stmt.name.is_empty() {
        let prep_stmt = vars.get_prepared_stmt_by_name(&stmt.name)?;
        // stmt.PrepStmt = prepStmt: see the doc comment.
        return as_plan_cache_stmt(prep_stmt);
    }
    Err(ErrStmtNotFound.clone())
}

/// `prepStmt.(*PlanCacheStmt)`: the session keeps its statements as `Any`.
// glue: Go type assertion (an error instead of a panic, see get_prepared_stmt)
fn as_plan_cache_stmt(prep_stmt: Arc<dyn Any + Send + Sync>) -> Result<PlanCacheStmtRef, Error> {
    if let Some(tombstone) =
        prep_stmt.downcast_ref::<tidb_sessionctx::sessionstates::TombstonePreparedStmt>()
    {
        return Err(tombstone.deferred_err.clone());
    }
    prep_stmt
        .downcast::<parking_lot::Mutex<PlanCacheStmt>>()
        .map_err(|_| tidb_base::errors::new("invalid PlanCacheStmt type".to_owned()))
}

/// `isSafePointGetPath4PlanCache`.
// go: isSafePointGetPath4PlanCache L1 [M-CTX]
pub fn is_safe_point_get_path4_plan_cache(
    sctx: &crate::PlanCtx<'_>,
    path: &crate::util::AccessPath,
) -> bool {
    // PointGet might contain some over-optimized assumptions, like `a>=1 and a<=1` --> `a=1`, but
    // these assumptions may be broken after parameters change.

    if is_safe_point_get_path4_plan_cache_scenario1(path) {
        return true;
    }

    // TODO: enable this fix control switch by default after more test cases are added.
    let fix_control_ok = crate::util::fixcontrol::get_bool_with_default(
        sctx.vars.get_optimizer_fix_control_map(),
        crate::util::fixcontrol::Fix44830,
        false,
    );
    if fix_control_ok
        && (is_safe_point_get_path4_plan_cache_scenario2(path)
            || is_safe_point_get_path4_plan_cache_scenario3(path))
    {
        return true;
    }

    false
}

// go: isSafePointGetPath4PlanCacheScenario1 L1
fn is_safe_point_get_path4_plan_cache_scenario1(path: &crate::util::AccessPath) -> bool {
    // safe scenario 1: each column corresponds to a single EQ, `a=1 and b=2 and c=3` --> `[1, 2, 3]`
    if path.ranges.is_empty() || path.ranges[0].width() != path.access_conds.len() {
        return false;
    }
    for access_cond in &path.access_conds {
        match &**access_cond {
            tidb_expression::Expr::ScalarFunction(f)
                if f.func_name.l == tidb_expression::scalar_function::ast_func::EQ => {}
            _ => return false, // column = constant
        }
    }
    true
}

// go: isSafePointGetPath4PlanCacheScenario2 L1
fn is_safe_point_get_path4_plan_cache_scenario2(path: &crate::util::AccessPath) -> bool {
    // safe scenario 2: this Batch or PointGet is simply from a single IN predicate, `key in (...)`
    if path.ranges.is_empty() || path.access_conds.len() != 1 {
        return false;
    }
    let tidb_expression::Expr::ScalarFunction(f) = &*path.access_conds[0] else {
        return false;
    };
    if f.func_name.l != tidb_expression::scalar_function::ast_func::In {
        return false;
    }
    path.ranges.len() == f.get_args().len() - 1 // no duplicated values in this in-list for safety.
}

// go: isSafePointGetPath4PlanCacheScenario3 L1
fn is_safe_point_get_path4_plan_cache_scenario3(path: &crate::util::AccessPath) -> bool {
    use tidb_expression::Expr;
    // safe scenario 3: this Batch or PointGet is simply from a simple DNF like `key=? or key=? or key=?`
    if path.ranges.is_empty() || path.access_conds.len() != 1 {
        return false;
    }
    let Expr::ScalarFunction(f) = &*path.access_conds[0] else {
        return false;
    };
    if f.func_name.l != tidb_expression::scalar_function::ast_func::LogicOr {
        return false;
    }

    let dnf_exprs = tidb_expression::expression::flatten_dnf_conditions(f);
    if path.ranges.len() != dnf_exprs.len() {
        // no duplicated values in this in-list for safety.
        // e.g. `k=1 or k=2 or k=1` --> [[1, 1], [2, 2]]
        return false;
    }

    for expr in &dnf_exprs {
        let Expr::ScalarFunction(f) = &**expr else {
            return false;
        };
        if f.func_name.l == tidb_expression::scalar_function::ast_func::EQ {
            // (k=1 or k=2) --> [k=1, k=2]
        } else if f.func_name.l == tidb_expression::scalar_function::ast_func::LogicAnd {
            // ((k1=1 and k2=1) or (k1=2 and k2=2)) --> [k1=1 and k2=1, k2=2 and k2=2]
            let cnf_exprs = tidb_expression::expression::flatten_cnf_conditions(f);
            if path.ranges[0].width() != cnf_exprs.len() {
                // not all key columns are specified
                return false;
            }
            for expr in &cnf_exprs {
                // k1=1 and k2=1
                match &**expr {
                    Expr::ScalarFunction(f)
                        if f.func_name.l == tidb_expression::scalar_function::ast_func::EQ => {}
                    _ => return false,
                }
            }
        } else {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------------------
// The instance plan cache's key and value (the plan-cache exception A3 spec §2.1, §3.3, §3.4).
// ---------------------------------------------------------------------------------------

/// `ast.ReadCommitted`.
const READ_COMMITTED: &str = "READ-COMMITTED";

/// `MaxCacheableLimitCount`: the largest `LIMIT ?` value a cached plan may be keyed by.
pub const MAX_CACHEABLE_LIMIT_COUNT: u64 = 10000;

/// The process's random hash state of the plan cache keys (A3 spec §3.4: a seed drawn at
/// start, so that crafted statement texts cannot pile up in one shard or bucket).
static KEY_HASH_STATE: std::sync::LazyLock<foldhash::fast::RandomState> =
    std::sync::LazyLock::new(foldhash::fast::RandomState::default);

/// The instance plan cache key (Go's `string` of `NewPlanCacheKey`).
///
/// Go concatenates the user, host, database, statement text and the encoded environment into
/// one string. Here the statement text is kept apart (its hash is computed once per
/// statement text, not on every EXECUTE) and the rest is `env`, encoded in Go's order with a
/// length prefix in front of every string field (A3 decision 9: Go's concatenation lets
/// `'a127.0.0.'@'%'` and `'a'@'127.0.0.%'` produce the same key). The bytes are compared,
/// never shown, so integers are fixed-width little-endian rather than Go's `codec` encoding.
// glue: A3 spec §3.4 (the representation of NewPlanCacheKey's string)
#[derive(Clone)]
pub struct PlanCacheKey {
    stmt_raw_bytes: Arc<[u8]>,
    text_hash: u64,
    env: smallvec::SmallVec<[u8; 128]>,
    hash: u64,
}

impl Default for PlanCacheKey {
    fn default() -> Self {
        PlanCacheKey {
            stmt_raw_bytes: Arc::from([] as [u8; 0]),
            text_hash: 0,
            env: smallvec::SmallVec::new(),
            hash: 0,
        }
    }
}

impl PlanCacheKey {
    /// The key's hash (shard and bucket selection).
    // glue: A3 spec §3.4
    pub fn hash_value(&self) -> u64 {
        self.hash
    }

    /// The bytes of the key, for tests and logs (`stmt_raw_bytes` then the environment).
    // glue: A3 spec §3.4
    pub fn debug_bytes(&self) -> Vec<u8> {
        let mut b = self.stmt_raw_bytes.to_vec();
        b.extend_from_slice(&self.env);
        b
    }

    /// Starts a key for `stmt_raw_bytes`: the raw bytes and their hash are kept from the previous
    /// key when unchanged (the usual case: the key buffer is the statement's own).
    // glue: A3 spec §3.4
    pub(crate) fn reset_bytes(&mut self, stmt_raw_bytes: &Arc<[u8]>) {
        if !Arc::ptr_eq(&self.stmt_raw_bytes, stmt_raw_bytes)
            && self.stmt_raw_bytes.as_ref() != stmt_raw_bytes.as_ref()
        {
            self.stmt_raw_bytes = Arc::clone(stmt_raw_bytes);
            self.text_hash =
                std::hash::BuildHasher::hash_one(&*KEY_HASH_STATE, stmt_raw_bytes.as_ref());
        }
        self.env.clear();
    }

    /// UTF-8 convenience wrapper for tests constructing a key from `&str`.
    #[cfg(test)]
    pub(crate) fn reset(&mut self, stmt_text: &str) {
        let bytes: Arc<[u8]> = Arc::from(stmt_text.as_bytes());
        self.reset_bytes(&bytes);
    }

    /// Appends a string field with its length prefix (A3 decision 9).
    // glue: A3 decision 9
    pub(crate) fn push_str(&mut self, v: &str) {
        self.env.extend_from_slice(&(v.len() as u32).to_le_bytes());
        self.env.extend_from_slice(v.as_bytes());
    }

    // glue: codec.EncodeInt / EncodeUint of NewPlanCacheKey (fixed width, see the type doc)
    fn push_u64(&mut self, v: u64) {
        self.env.extend_from_slice(&v.to_le_bytes());
    }

    // go: bool2Byte L2 (writes 0 / 1 into the key; also strconv.FormatBool of NewPlanCacheKey)
    fn push_bool(&mut self, v: bool) {
        self.env.push(u8::from(v));
    }

    /// Ends the key: its hash from the text's hash and the environment.
    // glue: A3 spec §3.4
    pub(crate) fn finish(&mut self) {
        self.hash =
            std::hash::BuildHasher::hash_one(&*KEY_HASH_STATE, (self.text_hash, &self.env[..]));
    }
}

impl PartialEq for PlanCacheKey {
    // glue: Go compares the key strings
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash
            && self.env == other.env
            && (Arc::ptr_eq(&self.stmt_raw_bytes, &other.stmt_raw_bytes)
                || self.stmt_raw_bytes.as_ref() == other.stmt_raw_bytes.as_ref())
    }
}

impl Eq for PlanCacheKey {}

impl std::hash::Hash for PlanCacheKey {
    // glue: the map hashes the precomputed hash (PassThroughHasher)
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl std::fmt::Debug for PlanCacheKey {
    // glue: Debug of the key
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PlanCacheKey({:?}, {} env bytes)",
            String::from_utf8_lossy(&self.stmt_raw_bytes),
            self.env.len()
        )
    }
}

/// `hashInt64Uint64Map`: the map's entries in key order.
// go: hashInt64Uint64Map L2 (writes into the key; fixed-width integers, see PlanCacheKey)
fn hash_int64_uint64_map(key: &mut PlanCacheKey, m: &HashMap<i64, u64>) {
    let mut keys: smallvec::SmallVec<[i64; 4]> = m.keys().copied().collect();
    keys.sort_unstable();
    for k in keys {
        key.push_u64(k as u64);
        key.push_u64(m[&k]);
    }
}

/// What `NewPlanCacheKey` reads besides the session variables and the statement:
/// `domain.GetDomain(sctx).InfoSchema().SchemaMetaVersion()` (read in RC and for
/// `FOR UPDATE` reads only) and `domain.GetDomain(sctx).StatsHandle()` (read when
/// `tidb_plan_cache_invalidation_on_fresh_stats` is ON).
// glue: the arguments of NewPlanCacheKey that Go reaches through sctx
pub struct PlanCacheKeyEnv<'a> {
    /// The domain's newest InfoSchema (`None`: no domain, version 0).
    pub domain_is: Option<&'a dyn InfoSchemaLookup>,
    /// The domain's read-only statistics handle (`None`: no stats handle, version 0).
    pub stats_handle: Option<&'a tidb_statistics::handle::Handle>,
    /// The domain accessor for `mysql.bind_info` fallback checks (`None`: no binding check).
    pub domain_accessor: Option<&'a dyn tidb_sessionctx::context::DomainAccessor>,
}

/// NewPlanCacheKey creates the plan cache key for this statement.
/// Note: lastUpdatedSchemaVersion will only be set in the case of rc or for update read in order to
/// differentiate the cache key. In other cases, it will be 0.
/// All information that might affect the plan should be considered in this function.
///
/// The key is written into `stmt.cache_key` (the statement's reusable buffer); returns
/// `(binding, cacheable, reason)`. Fields the new stack does not carry take the value Go has
/// in the same situation: when `mysql.bind_info` has an enabled binding matching the prepared
/// statement (`tidb_use_plan_baselines = ON`), its `bind_sql` is hashed into the plan cache
/// key (and `IGNORE_PLAN_CACHE` marks the execution uncacheable). User identity
/// (the session has none: Go's nil `User` in tests, empty names), statistics version 0 of
/// tables without a statistics handle (pseudo statistics), and no dirty table
/// (`TblInfo2UnionScan`, the write path) take Go's absent values.
// go: NewPlanCacheKey L2 (writes into the statement's key buffer; global SQL bindings matched; user identity, statistics versions and dirty tables take Go's values when they are absent)
pub fn new_plan_cache_key(
    vars: &mut SessionVars,
    stmt: &mut PlanCacheStmt,
    env: &PlanCacheKeyEnv<'_>,
) -> Result<(String, bool, String), Error> {
    let (binding, ignore_binding) = crate::bindinfo::match_sql_binding_for_plan_cache(
        vars,
        env.domain_accessor,
        &stmt.prepared_ast.stmt,
        &mut stmt.binding_info,
    )?;
    if ignore_binding {
        return Ok((binding, false, "ignore plan cache by binding".to_owned()));
    }

    // In rc or for update read, we need the latest schema version to decide whether we need to
    // rebuild the plan. So we set this value in rc or for update read. In other cases, let it be 0.
    let mut latest_schema_version: i64 = 0;
    if vars.is_isolation(READ_COMMITTED) || stmt.for_update_read {
        // In Rc or ForUpdateRead, we should check if the information schema has been changed since
        // last time. If it changed, we should rebuild the plan. Here, we use a different and more
        // up-to-date schema version which can lead plan cache miss and thus, the plan will be rebuilt.
        // Go: pkg/planner/core/plan_cache_utils.go:270 (`domain.GetDomain(sctx).InfoSchema()`)
        if let Some(accessor) = env.domain_accessor {
            accessor.note_domain_info_schema_access();
        }
        latest_schema_version = env.domain_is.map_or(0, |is| is.schema_meta_version());
    }

    // rebuild key to exclude kv.TiFlash when stmt is not read only
    use tidb_base::kv::{TiDB, TiFlash, TiKV};
    let engines = &vars.state.isolation_read_engines;
    let mut has_tiflash = engines.contains(&TiFlash);
    if has_tiflash && !crate::optimize::ast_is_read_only(&stmt.prepared_ast.stmt)? {
        has_tiflash = false;
    }
    let engine_bits = u8::from(engines.contains(&TiDB))
        | u8::from(engines.contains(&TiKV)) << 1
        | u8::from(has_tiflash) << 2;

    if stmt.stmt_raw_bytes.is_empty() {
        return Err(tidb_base::errors::new("no statement text"));
    }
    if stmt.schema_version == 0 && !cfg!(test) {
        return Err(tidb_base::errors::new("Schema version uninitialized"));
    }
    let stmt_db = if stmt.stmt_db.is_empty() {
        vars.current_db.as_str()
    } else {
        stmt.stmt_db.as_str()
    };
    let timezone_offset: i64 = match &vars.time_zone {
        Some(loc) => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64);
            i64::from(loc.lookup(now).offset)
        }
        None => 0,
    };
    let (conn_charset, conn_collation) = vars.get_charset_info();

    // Do not allow sharing the same plan among different users for safety (A3 decision 9, R16):
    // `key.push_str` length-prefixes `user_name` and `host_name` separately so e.g.
    // `'a127.0.0.'@'%'` and `'a'@'127.0.0.%'` cannot collide.
    let (user_name, host_name) = tidb_parser::auth::get_user_and_host_name(vars.user.as_ref());

    // the user might switch the prune mode dynamically
    let prune_mode = vars.state.partition_prune_mode.clone();

    let key = &mut stmt.cache_key;
    key.reset_bytes(&stmt.stmt_raw_bytes);
    key.push_str(&user_name);
    key.push_str(&host_name);
    key.push_str(stmt_db);
    key.push_u64(stmt.schema_version as u64);
    hash_int64_uint64_map(key, &stmt.relate_version);
    key.push_str(&prune_mode);
    // Only be set in rc or for update read and leave it default otherwise.
    key.push_u64(latest_schema_version as u64);
    key.push_u64(stmt.parse_sql_mode as u64);
    key.push_u64(vars.sql_mode as u64);
    // Prepare-time charset triple (prevents cross-session cache collisions when identical raw
    // bytes decode differently under e.g. gbk/utf8mb4 vs utf8mb4/utf8mb4).
    key.push_str(stmt.parse_charset_client);
    key.push_str(stmt.parse_charset_connection);
    key.push_str(stmt.parse_collation_connection);
    key.push_u64(timezone_offset as u64);
    key.env.push(engine_bits);
    key.push_u64(vars.select_limit);
    key.push_str(&binding);
    key.push_str(&conn_charset);
    key.push_str(&conn_collation);
    key.push_bool(vars.in_restricted_sql);
    key.push_bool(
        tidb_sessionctx::variable::tidb_vars::RestrictedReadOnly
            .load(std::sync::atomic::Ordering::SeqCst),
    );
    key.push_bool(
        tidb_sessionctx::variable::tidb_vars::VarTiDBSuperReadOnly
            .load(std::sync::atomic::Ordering::SeqCst),
    );
    // expr-pushdown-blacklist can affect query optimization, so we need to consider it in plan cache.
    key.push_u64(
        tidb_expr_pushdown::infer_pushdown::ExprPushDownBlackListReloadTimeStamp
            .load(std::sync::atomic::Ordering::SeqCst) as u64,
    );

    // whether this query has sub-query
    if stmt.has_subquery {
        if !vars.enable_plan_cache_for_subquery {
            return Ok((
                binding,
                false,
                "the switch 'tidb_enable_plan_cache_for_subquery' is off".to_owned(),
            ));
        }
        key.push_bool(true);
    } else {
        key.push_bool(false);
    }

    // this variable might affect the plan
    key.push_bool(vars.foreign_key_checks);

    // "limit ?" can affect the cached plan: "limit 1" and "limit 10000" should use different plans.
    if stmt.limits > 0 {
        if !vars.enable_plan_cache_for_param_limit {
            return Ok((
                binding,
                false,
                "the switch 'tidb_enable_plan_cache_for_param_limit' is off".to_owned(),
            ));
        }
        key.env.push(b'|');
        let params = vars.state.plan_cache_params.lock();
        for &order in &stmt.limit_params {
            let (type_expected, val) =
                crate::core::logical_plan_builder::check_param_type_int64_or_uint64(
                    &params.get_param_value(order as i64),
                );
            if !type_expected {
                return Ok((binding, false, "unexpected value after LIMIT".to_owned()));
            }
            if val > MAX_CACHEABLE_LIMIT_COUNT {
                return Ok((binding, false, "limit count is too large".to_owned()));
            }
            key.push_u64(val);
        }
        key.env.push(b'|');
    }

    // stats ver can affect cached plan
    if vars.plan_cache_invalidation_on_fresh_stats {
        let mut stats_ver_hash: u64 = 0;
        for t in &stmt.tbls {
            // use '+' as the hash function for simplicity, matching Go plan_cache_utils.go:385.
            stats_ver_hash = stats_ver_hash.wrapping_add(
                crate::core::logical_plan_builder::get_latest_version_from_stats_table(
                    env.stats_handle,
                    vars,
                    t,
                    t.id,
                ),
            );
        }
        key.push_u64(stats_ver_hash);
    }

    // handle dirty tables: TblInfo2UnionScan is not carried (the write path), none.

    // txn status
    key.env.push(b'|');
    key.push_bool(vars.in_txn());
    key.push_bool(vars.is_autocommit());
    key.push_bool(
        tidb_base::config::get_global_config()
            .pessimistic_txn
            .pessimistic_auto_commit
            .load(),
    );
    key.push_bool(vars.stmt_ctx().for_share_lock_enabled_by_noop);
    key.push_bool(vars.shared_lock_promotion);
    key.finish();

    Ok((binding, true, String::new()))
}

/// Convenience `Vec<FieldType>` wrapper over [`parse_param_types_into`].
// glue: Vec<FieldType> wrapper over parse_param_types_into
pub fn parse_param_types(
    vars: &SessionVars,
    eval_ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
    params: &[tidb_expression::ExprRef],
    out: &mut Vec<FieldType>,
) {
    out.clear();
    parse_param_types_into(vars, eval_ctx, params, out);
}

/// parseParamTypes gets parameters' types in PREPARE statement
/// (`pkg/planner/core/plan_cache_utils.go:778`), appending into any `Extend<FieldType>` buffer
/// (such as a stack `SmallVec<[FieldType; 8]>` on the plan-cache hit hot path, `rs-native-opt`).
// go: parseParamTypes L2 (appends into caller-provided Extend<FieldType> buffer, rs-native-opt)
pub fn parse_param_types_into(
    vars: &SessionVars,
    eval_ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
    params: &[tidb_expression::ExprRef],
    out: &mut impl Extend<FieldType>,
) {
    use tidb_sessionctx::exprctx::UserVarsReader as _;
    for param in params {
        if let tidb_expression::Expr::Constant(c) = param.as_ref() {
            // from binary protocol
            out.extend(std::iter::once(
                c.get_type(eval_ctx)
                    .map_or_else(|| c.ret_type.clone(), std::borrow::Cow::into_owned),
            ));
            continue;
        }
        // from text protocol, there must be a GetVar function
        let name = if let tidb_expression::Expr::ScalarFunction(sf) = param.as_ref()
            && let Some(arg0) = sf.get_args().first()
        {
            let bytes = arg0.string_with_ctx(eval_ctx, tidb_base::errors::RedactLogDisable);
            String::from_utf8_lossy(&bytes).into_owned()
        } else {
            String::new()
        };
        let tp = vars
            .state
            .user_vars
            .get_user_var_type(&name)
            .unwrap_or_else(|| tidb_types::field_type::new_field_type(tidb_base::mysql::TypeNull));
        out.extend(std::iter::once(tp));
    }
}

/// CheckTypesCompatibility4PC compares FieldSlice with []*types.FieldType
/// Currently this is only used in plan cache to check whether the types of parameters are compatible.
/// If the types of parameters are compatible, we can use the cached plan.
/// tpsExpected is types from cached plan
// go: checkTypesCompatibility4PC L1
pub fn check_types_compatibility4_pc(expected: &[FieldType], actual: &[FieldType]) -> bool {
    use tidb_base::mysql::{TypeNewDecimal, TypeVarString, TypeVarchar, has_unsigned_flag};
    if expected.len() != actual.len() {
        return false;
    }
    for i in 0..actual.len() {
        // We only use part of logic of `func (ft *FieldType) Equal(other *FieldType)` here because (1) only numeric and
        // string types will show up here, and (2) we don't need flen and decimal to be matched exactly to use plan cache
        let tp_equal = (expected[i].get_type() == actual[i].get_type())
            || (expected[i].get_type() == TypeVarchar && actual[i].get_type() == TypeVarString)
            || (expected[i].get_type() == TypeVarString && actual[i].get_type() == TypeVarchar);
        if !tp_equal
            || expected[i].get_charset() != actual[i].get_charset()
            || expected[i].get_collate() != actual[i].get_collate()
            || (expected[i].eval_type() == tidb_parser::types::ETInt
                && has_unsigned_flag(expected[i].get_flag())
                    != has_unsigned_flag(actual[i].get_flag()))
        {
            return false;
        }
        // When the type is decimal, we should compare the Flen and Decimal.
        // We can only use the plan when both Flen and Decimal should less equal than the cached one.
        // We assume here that there is no correctness problem when the precision of the parameters is less than the precision of the parameters in the cache.
        if tp_equal
            && expected[i].get_type() == TypeNewDecimal
            && !(expected[i].get_flen() >= actual[i].get_flen()
                && expected[i].get_decimal() >= actual[i].get_decimal())
        {
            return false;
        }
    }
    true
}

/// PlanCacheValue stores the cached Statement and StmtNode.
///
/// Go's `Plan` is "not-read-only, session might update it before reusing", so the instance
/// cache clones it on every hit. Here the plan is the statement's own `Arc` tree, sealed
/// (A3 spec §3.1, §3.6) and never written: a hit rebuilds the ranges by copying the path
/// to the rewritten node (`plan_cache_rebuild`). `memoryUsage` is the bytes the entry
/// holds (A3 decision 4, [`crate::core::plan_cache_heap_size`]), not Go's estimate.
// glue: Go type PlanCacheValue (an immutable shared plan; memory is the held bytes, A3 decision 4)
// go-exception: EXC.A3 PlanCacheValue.CloneForInstancePlanCache (a hit is not cloned, A3 spec §1.2)
pub struct PlanCacheValue {
    pub plan: crate::PhysicalPlanRef,
    /// read-only
    pub output_columns: NameSlice,
    /// read-only, all parameters' types, different parameters may share same plan
    pub param_types: Vec<FieldType>,
    /// read-only, hints which set session variables
    pub stmt_hints: tidb_sessionctx::hint::StmtHints,
    /// read-only: the normalized plan and plan digest computed when the plan was generated
    /// (`NormalizePlan` in `generateNewPlan`). Go keeps them only on the session's
    /// `PlanCacheStmt`; the instance-wide cache keeps them here too, so a session that hits a
    /// plan another session generated reports the planning digest, not one of the rebuilt
    /// plan (A3 spec, maintainer decision on the plan digest of a hit).
    pub normalized_plan: String,
    pub plan_digest: Option<tidb_parser::Digest>,
    /// Optional refreshed `VisitInfo`s / `DefinerViewVisitInfo`s captured when this cached plan
    /// was generated, so cross-session and post-DDL (`CREATE OR REPLACE VIEW`) cache hits
    /// verify privileges against the schema version that produced `self.plan` (R29/R30 §5.2 item 8).
    // glue: cached plan privilege snapshot for schema-change-safe R30 re-verification
    pub visit_infos: Option<Arc<[crate::core::planbuilder::VisitInfo]>>,
    pub definer_visit_infos: Option<Arc<[crate::core::planbuilder::DefinerViewVisitInfo]>>,
    /// Per-`PlanCacheValue` opaque server column-metadata & pre-serialized wire-packet cache
    /// slot (`rs-native-opt`, #658). Dropped automatically when this cached plan is evicted.
    // glue: opaque per-PlanCacheValue server column-metadata cache slot (#658)
    pub server_col_cache: Arc<tidb_sessionctx::stmtctx::PlanCacheColSlot>,
    /// read-only: the bytes the entry holds.
    mem_bytes: i64,
}

impl std::fmt::Debug for PlanCacheValue {
    // glue: Debug of the cached value
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PlanCacheValue({:?}, {} bytes)",
            self.plan, self.mem_bytes
        )
    }
}

impl PlanCacheValue {
    /// MemoryUsage return the memory usage of PlanCacheValue: the bytes it holds, computed
    /// once when it is built (A3 decision 4).
    // go: PlanCacheValue.MemoryUsage L2 (the held bytes, A3 decision 4)
    pub fn memory_usage(&self) -> i64 {
        self.mem_bytes
    }

    /// Records the normalized plan and plan digest of the generated plan on the value, before
    /// it is shared (the held bytes are recounted).
    // glue: A3 spec (the planning digest kept with the instance-wide cached plan)
    pub fn set_plan_digest(
        &mut self,
        normalized: String,
        plan_digest: Option<tidb_parser::Digest>,
    ) {
        self.normalized_plan = normalized;
        self.plan_digest = plan_digest;
        self.mem_bytes = crate::core::plan_cache_heap_size::plan_cache_value_heap_size(self);
    }

    /// Records the refreshed `VisitInfo`s and `DefinerViewVisitInfo`s of the generated plan on
    /// the cached value before it is shared (the held bytes are recounted).
    // glue: R29/R30 schema-change-safe privilege snapshot on PlanCacheValue
    pub fn set_visit_infos(
        &mut self,
        visit_infos: Arc<[crate::core::planbuilder::VisitInfo]>,
        definer_visit_infos: Arc<[crate::core::planbuilder::DefinerViewVisitInfo]>,
    ) {
        self.visit_infos = Some(visit_infos);
        self.definer_visit_infos = Some(definer_visit_infos);
        self.mem_bytes = crate::core::plan_cache_heap_size::plan_cache_value_heap_size(self);
    }
}

/// NewPlanCacheValue creates a SQLCacheValue, for the instance plan cache: `None` when the
/// plan cannot go into the instance cache (Go's `CloneForPlanCache` returning `false`, a
/// silent "not cached", A3 spec §3.3). Otherwise the plan's nodes are sealed (their cost
/// memo is no longer written, A3 spec §3.6) and the held bytes are counted.
// go: NewPlanCacheValue L2 (plus the instance cache's CloneForPlanCache check and the seal, A3 spec §3.3)
pub fn new_plan_cache_value(
    plan: &crate::PhysicalPlanRef,
    names: &NameSlice,
    param_types: &[FieldType],
    stmt_hints: &tidb_sessionctx::hint::StmtHints,
) -> Option<PlanCacheValue> {
    if !plan.instance_cacheable() {
        return None;
    }
    crate::core::plan_cache_heap_size::seal_plan(plan.as_ref());
    let mut v = PlanCacheValue {
        plan: Arc::clone(plan),
        output_columns: names.clone(),
        param_types: param_types.to_vec(),
        stmt_hints: stmt_hints.clone_hints(),
        normalized_plan: String::new(),
        plan_digest: None,
        visit_infos: None,
        definer_visit_infos: None,
        server_col_cache: Arc::new(tidb_sessionctx::stmtctx::PlanCacheColSlot::new(names)),
        mem_bytes: 0,
    };
    v.mem_bytes = crate::core::plan_cache_heap_size::plan_cache_value_heap_size(&v);
    Some(v)
}

#[cfg(test)]
impl PlanCacheKey {
    /// A key of `text` with an empty environment (tests).
    pub(crate) fn for_test(text: &str) -> PlanCacheKey {
        let mut k = PlanCacheKey::default();
        k.reset(text);
        k.finish();
        k
    }
}

#[cfg(test)]
impl PlanCacheValue {
    /// A value of `plan` that holds `mem` bytes (Go's tests set `memoryUsage`).
    pub(crate) fn for_test(
        plan: crate::PhysicalPlanRef,
        mem: i64,
        param_types: Vec<FieldType>,
    ) -> PlanCacheValue {
        PlanCacheValue {
            plan,
            output_columns: NameSlice::new(),
            param_types,
            stmt_hints: Default::default(),
            normalized_plan: String::new(),
            plan_digest: None,
            visit_infos: None,
            definer_visit_infos: None,
            server_col_cache: Arc::new(tidb_sessionctx::stmtctx::PlanCacheColSlot::new(&[])),
            mem_bytes: mem,
        }
    }
}

#[cfg(test)]
mod vs2_09_tests {
    use super::*;
    use crate::base::PhysicalPlan;
    use crate::core::common_plans::{Simple, SimpleStmt};
    use crate::optimize::{OptimizedPlan, ast_is_read_only, optimize_stmt};
    use crate::planctx::PlanCtx;
    use tidb_base::blocked::blocked_by;
    use tidb_parser::ParseOptions;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    struct EmptyIs;
    impl InfoSchemaLookup for EmptyIs {
        fn table_by_name(
            &self,
            schema: &tidb_parser::model::CIStr,
            table: &tidb_parser::model::CIStr,
        ) -> Result<Arc<tidb_model::TableInfo>, Error> {
            Err(
                tidb_infoschema::error::ErrTableNotExists.fast_gen_by_args(vec![
                    tidb_base::gofmt::Arg::from(schema.o.clone()),
                    tidb_base::gofmt::Arg::from(table.o.clone()),
                ]),
            )
        }
        fn table_by_id(&self, _id: i64) -> Result<Option<Arc<tidb_model::TableInfo>>, Error> {
            Ok(None)
        }
        fn schema_name_by_id(&self, _id: i64) -> Option<tidb_parser::model::CIStr> {
            None
        }
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(EmptyIs)
        }
    }

    fn new_vars() -> SessionVars {
        SessionVars::new(Box::new(DummyAcc))
    }

    fn new_ctx(vars: &mut SessionVars) -> PlanCtx<'_> {
        let ev = es::new_eval_context(vec![]);
        let expr_ctx = es::new_expr_context(vec![es::with_eval_ctx(ev)]);
        PlanCtx::new(vars, expr_ctx)
    }

    fn parse_one(sql: &str) -> Stmt {
        let mut out = tidb_parser::parse(sql, &ParseOptions::default()).unwrap();
        assert_eq!(out.stmts.len(), 1);
        out.stmts.pop().unwrap()
    }

    #[test]
    fn vs2_09_simple_txn_plans_prepare_labels_and_cacheability() {
        let is = EmptyIs;

        for (sql, want_label) in [
            ("BEGIN", "Begin"),
            ("START TRANSACTION", "Begin"),
            ("START TRANSACTION READ ONLY", "Begin"),
            ("BEGIN PESSIMISTIC", "Begin"),
            ("BEGIN OPTIMISTIC", "Begin"),
            ("COMMIT", "Commit"),
            ("ROLLBACK", "Rollback"),
        ] {
            let mut vars = new_vars();
            vars.enable_prepared_plan_cache = true;
            let stmt = parse_one(sql);
            assert!(
                !ast_is_read_only(&stmt).unwrap(),
                "{sql} must have ast_is_read_only == false"
            );

            let mut pctx = new_ctx(&mut vars);
            let (pcs, built_info, param_cnt) =
                generate_plan_cache_stmt_with_ast(&mut pctx, true, sql, stmt, 0, &is, None)
                    .unwrap_or_else(|e| panic!("prepare {sql} failed: {e}"));
            assert_eq!(param_cnt, 0, "{sql}");
            assert_eq!(pcs.prepared_ast.stmt_type, want_label, "{sql}");
            assert!(
                !pcs.stmt_cacheable,
                "{sql} must be uncacheable in plan cache"
            );
            assert_eq!(
                pcs.uncacheable_reason, "not a SELECT/UPDATE/INSERT/DELETE/SET statement",
                "{sql}"
            );
            let info = built_info.expect("BuiltPlanInfo");
            assert!(
                info.schema.is_empty(),
                "{sql} must produce empty schema (0 columns)"
            );
            assert!(info.output_names.is_empty(), "{sql}");

            // Direct optimize_stmt builds Simple plan without running do_optimize_plan,
            // and Simple::instance_cacheable() == false so new_plan_cache_value returns None.
            let mut stmt2 = parse_one(sql);
            let mut nw = new_node_w(&mut stmt2);
            nw.set_text(sql);
            let mut pctx2 = new_ctx(&mut vars);
            let (opt, names) = optimize_stmt(&mut pctx2, &mut nw, &is, None).unwrap();
            assert!(names.is_empty(), "{sql}");
            let OptimizedPlan::Physical(plan) = opt else {
                panic!("expected Physical(Simple) for {sql}");
            };
            assert!(
                plan.as_any().downcast_ref::<Simple>().is_some(),
                "{sql} must build Simple plan"
            );
            assert!(plan.schema().is_empty(), "{sql}");
            assert!(
                !plan.instance_cacheable(),
                "{sql} must not be instance-cacheable"
            );
            assert!(
                new_plan_cache_value(&plan, &names, &[], &Default::default()).is_none(),
                "{sql}: new_plan_cache_value must return None even under Fix49736"
            );
        }

        // Verify BEGIN ... AS OF uses prefetched_begin_stale_ts and fails closed if missing.
        let mut vars = new_vars();
        let mut stmt = parse_one("START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()");
        let mut nw = new_node_w(&mut stmt);
        nw.set_text("START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()");
        let mut pctx = new_ctx(&mut vars);
        let err = optimize_stmt(&mut pctx, &mut nw, &is, None)
            .err()
            .expect("unprefetched AS OF BEGIN must return internal error");
        assert!(
            blocked_by(&err).is_none() && err.to_string().contains("not prefetched"),
            "{err}"
        );
        vars.state.prefetched_begin_stale_ts = Some(Ok(424242));
        let mut stmt = parse_one("START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()");
        let mut nw = new_node_w(&mut stmt);
        nw.set_text("START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()");
        let mut pctx = new_ctx(&mut vars);
        let (plan, _) = optimize_stmt(&mut pctx, &mut nw, &is, None)
            .expect("prefetched AS OF BEGIN must plan cleanly");
        match plan {
            crate::optimize::OptimizedPlan::Physical(p) => {
                let s = p
                    .as_any()
                    .downcast_ref::<crate::core::common_plans::Simple>()
                    .expect("expected Simple physical plan");
                assert_eq!(s.stale_txn_start_ts, 424242);
            }
            _ => panic!("expected Physical(Simple) plan"),
        }
        // Verify preprocess sets StmtCtx.IsStaleness for `BEGIN ... AS OF`.
        let mut pvars = new_vars();
        let mut pstmt = parse_one("START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()");
        let mut pnw = new_node_w(&mut pstmt);
        let (pret, pres) = crate::core::preprocess::preprocess(
            &mut pvars,
            &mut pnw,
            vec![crate::core::preprocess::with_preprocessor_return(
                crate::core::preprocess::PreprocessorReturn {
                    info_schema: Some(crate::core::preprocess::InfoSchemaHandle(Arc::new(EmptyIs))),
                    ..Default::default()
                },
            )],
        );
        pres.expect("preprocess BEGIN AS OF");
        assert!(pvars.stmt_ctx().is_staleness);
        assert!(pret.is_staleness);

        // Verify Fix49736 forces stmt_cacheable=true at prepare time, while Simple still
        // refuses instance caching.
        let mut vars = new_vars();
        vars.enable_prepared_plan_cache = true;
        vars.state
            .optimizer_fix_control
            .insert(crate::util::fixcontrol::Fix49736, "ON".to_owned());
        let mut pctx = new_ctx(&mut vars);
        let (pcs, _, _) = generate_plan_cache_stmt_with_ast(
            &mut pctx,
            true,
            "BEGIN",
            parse_one("BEGIN"),
            0,
            &is,
            None,
        )
        .unwrap();
        assert!(pcs.stmt_cacheable, "Fix49736 sets stmt_cacheable=true");
        let simple = Simple::from_stmt(
            SimpleStmt::Commit(crate::core::common_plans::SimpleCommitStmt {
                completion_type: tidb_parser::ast::CompletionType::Default,
            }),
            0,
            None,
        );
        assert!(!simple.instance_cacheable());
    }
}
