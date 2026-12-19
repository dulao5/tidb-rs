//! go-file: pkg/executor/show.go
//!
//! `ShowExec`, `SHOW CREATE {TABLE, VIEW, SEQUENCE, DATABASE}`, and catalog/metadata `SHOW`
//! variants (`D12.12`, `specs/D12.12-show/spec.md`).

#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::dbterror::exeerrors::{
    ErrBadDB, ErrDBaccessDenied, ErrRoleNotGranted, ErrTableaccessDenied, ErrWrongObject,
};
use tidb_base::gofmt;
use tidb_base::mysql::SQLMode;
use tidb_base::util_format::output_format;
use tidb_base::{Error, errors, go_args, gostd, mysql};
use tidb_chunk::chunk::Chunk;
use tidb_expression::builtin_registry::get_builtin_list;
use tidb_infoschema::autoid::{
    Allocators, AutoIncrementType, AutoRandomRangeBitsDefault, AutoRandomType,
    table_allocators_for_read,
};
use tidb_infoschema::error::{ErrDatabaseNotExists, ErrTableNotExists};
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_infoschema::metadef::InformationSchemaName;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::table::column::{get_col_default_value, new_col_desc, optional_fsp};
use tidb_infoschema::util::misc::is_system_view;
use tidb_model::{
    AnyValue, ColumnInfo, DBInfo, DefaultJobIntervalStr, DefaultValueRef, FKVersion1, StatePublic,
    TableCacheStatusEnable, TableInfo, TempTableGlobal, TempTableLocal,
};
use tidb_parser::ast::{ShowStmtType, TimeUnitType};
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::gocharset;
use tidb_parser::model::{CIStr, IndexTypeHypo, ReferOptionType};
use tidb_parser::types::{UnspecifiedLength, has_charset};
use tidb_planner::core::resolve::TableNameW;
use tidb_planner::core::show_predicate_extractor::ShowBaseExtractor;
use tidb_privilege::PrivilegeManagerRef;
use tidb_privilege::privileges::get_dynamic_privileges;
use tidb_sessionctx::context::SqlBindingEntry;
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::sessionstates::{PreparedStmtInfo, SessionStates, TombstonePreparedStmt};
use tidb_statistics::handle::Handle as StatsHandle;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::collate;
use tidb_types::datum::{
    Datum, KindBytes, KindFloat32, KindFloat64, KindInt64, KindMysqlDecimal, KindMysqlDuration,
    KindMysqlEnum, KindMysqlJSON, KindMysqlSet, KindMysqlTime, KindNull, KindString, KindUint64,
};
use tidb_types::enum_type::Enum;
use tidb_types::etc::is_type_varchar;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;
use tidb_types::stringutil;
use tidb_types::time::{Duration, Time, ZeroDatetimeStr};
use tidb_types::vector::VectorFloat32;

use crate::exec::ExecCtx;
use crate::glue::{InfoSchemaRef, SessionContext};
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};
use crate::show_ddl::is_auto_random_column_id;
use crate::show_partition::append_partition_info;

// go: getDefaultCollate L1
pub fn get_default_collate(charset_name: &str) -> String {
    let (ch, err) = gocharset::get_charset_info(charset_name);
    match (ch, err) {
        (Some(ch), Ok(())) => ch.default_collation(),
        // The charset is invalid, return server default.
        _ => mysql::DefaultCollationName.to_owned(),
    }
}

/// Typed cell value appended to `ShowExec.result` (Go `[]any` in `ShowExec.appendRow`).
pub enum ShowCell<'a> {
    Null,
    Int64(i64),
    Uint64(u64),
    Float64(f64),
    Float32(f32),
    Str(String),
    Bytes(Vec<u8>),
    Decimal(MyDecimal),
    Time(Time),
    Json(BinaryJSON<'a>),
    VectorFloat32(VectorFloat32<'a>),
    Duration(Duration),
    Enum(Enum),
    Set(Set),
}

impl From<String> for ShowCell<'_> {
    // glue: ShowCell conversion
    fn from(s: String) -> Self {
        ShowCell::Str(s)
    }
}

impl From<&str> for ShowCell<'_> {
    // glue: ShowCell conversion
    fn from(s: &str) -> Self {
        ShowCell::Str(s.to_owned())
    }
}

/// One pre-fetched global SQL binding paired with the `(schema_lower, table_lower)` references
/// pre-extracted from its `BindSQL` AST (`ExecutorBuilder::build_show`).
pub type PrecheckedGlobalBinding = (Arc<SqlBindingEntry>, Vec<(String, String)>);

/// ShowExec represents a show executor.
pub struct ShowExec {
    pub base: BaseExecutorV2,

    pub tp: ShowStmtType,
    pub db_name: CIStr,
    pub table: Option<TableNameW>,
    pub partition: CIStr,
    pub column: Option<CIStr>,
    pub index_name: CIStr,
    pub resource_group_name: CIStr,
    pub flag: isize,
    pub roles: Vec<RoleIdentity>,
    pub user: Option<UserIdentity>,
    pub extractor: Option<Arc<ShowBaseExtractor>>,

    pub is: Option<InfoSchemaRef>,
    /// Domain's latest `InfoSchema` (`do.InfoSchema()` in Go `pkg/executor/show_stats.go`);
    /// falls back to `is` when `None` (e.g. unit/govec mocks without a `Domain`).
    pub domain_is: Option<InfoSchemaRef>,

    /// Read-only session snapshot captured at build time (`N2`: executors do not hold `SessionContext`).
    pub expr_ctx: ExprContextRef,
    pub sql_mode: SQLMode,
    pub session_user: Option<UserIdentity>,
    pub active_roles: Vec<RoleIdentity>,
    pub privilege_manager: Option<PrivilegeManagerRef>,
    pub stats_handle: Option<Arc<StatsHandle>>,
    pub txn_start_ts: u64,

    pub count_warnings_or_errors: bool,

    result: Option<Chunk>,
    cursor: usize,

    pub full: bool,
    pub if_not_exists: bool,
    pub global_scope: bool,
    pub extended: bool,

    pub import_job_id: Option<i64>,
    pub distribution_job_id: Option<i64>,

    /// Pre-fetched and pre-parsed `(binding, table_names)` entries for `SHOW GLOBAL BINDINGS`
    /// (`N2`: loaded at build time from `SessionContext::get_all_global_bindings`).
    pub global_bindings: Vec<PrecheckedGlobalBinding>,

    /// Whether `SessionVars::is_dynamic_partition_prune_enabled()` was active at build time (`N2`).
    pub dynamic_partition_prune: bool,

    /// Session-local hypothetical indexes snapshot captured at build time for `SHOW CREATE TABLE` (`N2`).
    pub hypo_indexes: Option<tidb_sessionctx::sessionstates::HypoIndexes>,

    /// Session manager for `SHOW [FULL] PROCESSLIST`.
    pub session_manager: Option<Arc<dyn SessionManager>>,

    /// Pre-captured `(name, value)` rows for `SHOW [GLOBAL|SESSION] VARIABLES` / `STATUS` (`N2`).
    pub kv_rows: Option<ShowKvRows>,

    /// Pre-encoded `(session_states_json, session_token_json)` bytes for `SHOW SESSION_STATES` (`N2`).
    pub session_states_res: Option<SessionStatesPayload>,
}

/// Pre-captured `(name, value)` rows for `SHOW VARIABLES` / `SHOW STATUS`.
pub type ShowKvRows = Result<Vec<(String, String)>, Error>;

/// Pre-encoded `(session_states_json, session_token_json)` bytes for `SHOW SESSION_STATES`.
pub type SessionStatesPayload = Result<(Vec<u8>, Vec<u8>), Error>;

/// Checks whether every existing table referenced by a SQL binding's `BindSQL` grants
/// `SelectPriv` to the active session (`pkg/executor/show.go:302-330`).
struct VisibleChecker<'a> {
    default_db: &'a str,
    active_roles: &'a [RoleIdentity],
    is: Option<&'a tidb_infoschema::InfoSchemaV2>,
    manager: Option<&'a dyn tidb_privilege::PrivilegeManager>,
    ok: bool,
}

impl VisibleChecker<'_> {
    // go: visibleChecker.Enter L2 (walks pre-collected `*ast.TableName` nodes from `collect_table_names_checked`, which already honors Go's `skipChildren = true` on `TableName`)
    async fn enter(&mut self, schema_l: &str, name_l: &str) -> bool {
        let schema = if schema_l.is_empty() {
            self.default_db
        } else {
            schema_l
        };
        let Some(is) = self.is else {
            return true;
        };
        if !is
            .table_exists(&CIStr::new(schema), &CIStr::new(name_l))
            .await
        {
            return true;
        }
        if let Some(manager) = self.manager
            && !manager.request_verification(
                self.active_roles,
                schema,
                name_l,
                "",
                mysql::SelectPriv,
            )
        {
            self.ok = false;
        }
        true
    }

    // go: visibleChecker.Leave L1
    fn leave(&self) -> bool {
        true
    }
}

/// `showInfo` represents the intermediate entry of `SHOW [FULL] TABLES`.
struct ShowInfo {
    name: CIStr,
    table_type: String,
}

/// Moves `INFORMATION_SCHEMA` to index 0 while preserving ascending order of all other names.
// go: moveInfoSchemaToFront L1
pub fn move_info_schema_to_front(dbs: &mut [String]) {
    let info_schema = InformationSchemaName.o.as_str();
    if let Some(first) = dbs.first()
        && gostd::equal_fold(first, info_schema)
    {
        return;
    }
    let i = dbs.partition_point(|s| s.as_str() < info_schema);
    if i < dbs.len() && gostd::equal_fold(&dbs[i], info_schema) {
        dbs[0..=i].rotate_right(1);
        dbs[0] = info_schema.to_owned();
    }
}

/// Returns `(is_utf8mb4, is_default)` for `(cs, co)` given the session's `default_collation_for_utf8mb4`.
// go: isUTF8MB4AndDefaultCollation L2 (reads pre-captured default_collation_for_utf8mb4 from ExprContext, N2)
pub fn is_utf8mb4_and_default_collation(
    default_collation_for_utf8mb4: &str,
    cs: &str,
    co: &str,
) -> (bool, bool) {
    if cs != gocharset::CharsetUTF8MB4 {
        return (false, false);
    }
    (true, co == default_collation_for_utf8mb4)
}

/// Expands view column types via `runWithSystemSession` + `PlanBuilder.BuildDataSourceFromView`
/// (views are stopped before `Executor::open` in `ExecutorBuilder::build_show` until
/// `runWithSystemSession` / `BaseExecutor.GetSysSession` is wired).
// go: tryFillViewColumnType L2 (view column expansion needs runWithSystemSession / BaseExecutor.GetSysSession internal session pool; views are stopped pre-open in ExecutorBuilder::build_show)
fn try_fill_view_column_type(table_info: &TableInfo) -> Result<(), Error> {
    if !table_info.is_view() {
        return Ok(());
    }
    Err(Error::plain(
        "tryFillViewColumnType requires runWithSystemSession (stopped in build_show)".to_owned(),
    ))
}

// glue: ASCII case-insensitive byte prefix check
fn starts_with_ignore_ascii_case(haystack: &[u8], prefix: &[u8]) -> bool {
    haystack.len() >= prefix.len() && haystack[..prefix.len()].eq_ignore_ascii_case(prefix)
}

/// Build-time preflight check invoked by `ExecutorBuilder::build_show` before `Executor::open`
/// for `SHOW [FULL] [EXTENDED] COLUMNS` / `DESC <tbl> [col]`: stops on views (`blocked-by:D09.4`)
/// and on visible/selected `TIMESTAMP` columns with expression defaults (`blocked-by:D09.2`) so
/// `--new-stack=fallback` restores `StmtCheckpoint` cleanly without post-`open` `1235` errors.
// glue: pre-open build-time preflight for ShowColumns / DESC
pub(crate) fn check_show_columns_supported(
    expr_ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    tbl: &dyn tidb_infoschema::table::Table,
    extended: bool,
    extractor: Option<&ShowBaseExtractor>,
) -> Result<(), Error> {
    try_fill_view_column_type(tbl.meta())?;
    let (field_filter, field_pattern_like) = match extractor {
        Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
        None => (String::new(), None),
    };
    // NOTE: keep this column-selection and filter loop (`extended`, `field_filter`,
    // `field_pattern_like`) in sync with `ShowExec::fetch_show_columns` below.
    let cols = if extended {
        tbl.cols()
    } else {
        tbl.visible_cols()
    };
    for col in cols {
        if !field_filter.is_empty() && col.name.l != field_filter {
            continue;
        }
        if let Some(ref pat) = field_pattern_like
            && !pat.do_match(col.name.l.as_bytes())
        {
            continue;
        }
        let desc = new_col_desc(col);
        if let Some(ref raw) = desc.default_value
            && col.get_type() == mysql::TypeTimestamp
            && col.default_is_expr
            && raw.as_slice() != ZeroDatetimeStr.as_bytes()
            && !starts_with_ignore_ascii_case(raw, b"CURRENT_TIMESTAMP")
        {
            let _ = get_col_default_value(expr_ctx, col.to_info())?;
        }
    }
    Ok(())
}

impl ShowExec {
    /// Constructs a [`ShowExec`] with empty `result` and `cursor = 0`.
    // glue: Go composite literal &ShowExec{...}
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        base: BaseExecutorV2,
        tp: ShowStmtType,
        count_warnings_or_errors: bool,
        db_name: CIStr,
        table: Option<TableNameW>,
        partition: CIStr,
        column: Option<CIStr>,
        index_name: CIStr,
        resource_group_name: CIStr,
        flag: isize,
        roles: Vec<RoleIdentity>,
        user: Option<UserIdentity>,
        is: Option<InfoSchemaRef>,
        expr_ctx: ExprContextRef,
        sql_mode: SQLMode,
        session_user: Option<UserIdentity>,
        active_roles: Vec<RoleIdentity>,
        privilege_manager: Option<PrivilegeManagerRef>,
        stats_handle: Option<Arc<StatsHandle>>,
        txn_start_ts: u64,
        full: bool,
        if_not_exists: bool,
        global_scope: bool,
        extended: bool,
        extractor: Option<Arc<ShowBaseExtractor>>,
        import_job_id: Option<i64>,
        distribution_job_id: Option<i64>,
    ) -> ShowExec {
        ShowExec {
            base,
            tp,
            db_name,
            table,
            partition,
            column,
            index_name,
            resource_group_name,
            flag,
            roles,
            user,
            extractor,
            is,
            domain_is: None,
            expr_ctx,
            sql_mode,
            session_user,
            active_roles,
            privilege_manager,
            stats_handle,
            txn_start_ts,
            count_warnings_or_errors,
            result: None,
            cursor: 0,
            full,
            if_not_exists,
            global_scope,
            extended,
            import_job_id,
            distribution_job_id,
            global_bindings: Vec::new(),
            dynamic_partition_prune: true,
            hypo_indexes: None,
            session_manager: None,
            kv_rows: None,
            session_states_res: None,
        }
    }

    /// Attaches pre-fetched and pre-parsed global bindings for `SHOW GLOBAL BINDINGS`.
    // glue: attach build-time global bindings snapshot onto ShowExec
    pub fn with_global_bindings(mut self, bindings: Vec<PrecheckedGlobalBinding>) -> Self {
        self.global_bindings = bindings;
        self
    }

    /// Sets the build-time `SessionVars::is_dynamic_partition_prune_enabled()` flag (`N2`).
    // glue: attach build-time dynamic partition prune mode onto ShowExec
    pub fn with_dynamic_partition_prune(mut self, enabled: bool) -> Self {
        self.dynamic_partition_prune = enabled;
        self
    }

    /// Attaches the domain's latest `InfoSchema` (`do.InfoSchema()` in Go `show_stats.go`).
    // glue: attach Domain.InfoSchema() onto ShowExec
    pub fn with_domain_info_schema(mut self, domain_is: Option<InfoSchemaRef>) -> Self {
        self.domain_is = domain_is;
        self
    }

    /// Attaches the build-time `SessionVars.hypo_indexes` snapshot for `SHOW CREATE TABLE` (`N2`).
    // glue: attach build-time HypoIndexes snapshot onto ShowExec
    pub fn with_hypo_indexes(
        mut self,
        hypo_indexes: Option<tidb_sessionctx::sessionstates::HypoIndexes>,
    ) -> Self {
        self.hypo_indexes = hypo_indexes;
        self
    }

    /// Attaches the session manager for `SHOW [FULL] PROCESSLIST`.
    // glue: attach SessionManager onto ShowExec
    pub fn with_session_manager(mut self, sm: Option<Arc<dyn SessionManager>>) -> Self {
        self.session_manager = sm;
        self
    }

    /// Attaches pre-captured `(name, value)` rows for `SHOW VARIABLES` / `SHOW STATUS` (`N2`).
    // glue: attach build-time VARIABLES / STATUS rows onto ShowExec
    pub fn with_kv_rows(mut self, rows: Option<ShowKvRows>) -> Self {
        self.kv_rows = rows;
        self
    }

    /// Attaches pre-encoded `(states_json, token_json)` bytes for `SHOW SESSION_STATES` (`N2`).
    // glue: attach build-time SESSION_STATES payload onto ShowExec
    pub fn with_session_states_res(mut self, res: Option<SessionStatesPayload>) -> Self {
        self.session_states_res = res;
        self
    }

    // go: ShowExec.fetchAll L2 (unported ShowStmtType variants stop at ExecutorBuilder::build before Open)
    async fn fetch_all(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        match self.tp {
            ShowStmtType::Charset => self.fetch_show_charset(),
            ShowStmtType::Collation => self.fetch_show_collation(),
            ShowStmtType::Columns => self.fetch_show_columns().await,
            ShowStmtType::CreateTable => self.fetch_show_create_table().await,
            ShowStmtType::CreateSequence => self.fetch_show_create_sequence().await,
            ShowStmtType::CreateView => self.fetch_show_create_view().await,
            ShowStmtType::CreateDatabase => self.fetch_show_create_database(),
            ShowStmtType::Databases => self.fetch_show_databases(),
            ShowStmtType::Index => self.fetch_show_index().await,
            ShowStmtType::MasterStatus | ShowStmtType::BinlogStatus => {
                self.fetch_show_master_status()
            }
            ShowStmtType::OpenTables => self.fetch_show_open_tables(),
            ShowStmtType::Privileges => self.fetch_show_privileges(),
            ShowStmtType::Grants => self.fetch_show_grants(),
            ShowStmtType::Tables => self.fetch_show_tables().await,
            ShowStmtType::Builtins => self.fetch_show_builtins(),
            ShowStmtType::Bindings => self.fetch_show_bind().await,
            ShowStmtType::StatsLocked => self.fetch_show_stats_locked().await,
            ShowStmtType::StatsHistograms => self.fetch_show_stats_histogram().await,
            ShowStmtType::StatsBuckets => self.fetch_show_stats_buckets().await,
            ShowStmtType::StatsTopN => self.fetch_show_stats_top_n().await,
            ShowStmtType::Variables => self.fetch_show_variables(),
            ShowStmtType::Status => self.fetch_show_status(),
            ShowStmtType::Warnings => self.fetch_show_warnings(ctx, false),
            ShowStmtType::Errors => self.fetch_show_warnings(ctx, true),
            ShowStmtType::ProcessList => self.fetch_show_process_list(),
            ShowStmtType::SessionStates => self.fetch_show_session_states(),
            ShowStmtType::Triggers => self.fetch_show_triggers(),
            ShowStmtType::ProcedureStatus => self.fetch_show_procedure_status(),
            ShowStmtType::FunctionStatus | ShowStmtType::Events | ShowStmtType::Profiles => Ok(()),
            ShowStmtType::Plugins => self.fetch_show_plugins(),
            _ => Ok(()),
        }
    }

    // go: ShowExec.fetchShowBind L2 (session bindings are always empty on a read-only node; global bindings are pre-loaded and pre-parsed in ExecutorBuilder::build_show)
    async fn fetch_show_bind(&mut self) -> Result<(), Error> {
        if !self.global_scope {
            return Ok(());
        }
        // `SessionContext::get_all_global_bindings` / `BindInfoSnapshot::all_bindings` already
        // delivers global bindings sorted descending by `(UpdateTime, CreateTime)` (matching Go
        // `bindCache.GetAllBindings`).
        let bindings = std::mem::take(&mut self.global_bindings);
        for (hint, table_names) in bindings {
            let mut checker = VisibleChecker {
                default_db: &hint.default_db,
                active_roles: &self.active_roles,
                is: self.is.as_deref(),
                manager: self.privilege_manager.as_deref(),
                ok: true,
            };
            for (schema_l, name_l) in &table_names {
                let _ = checker.enter(schema_l, name_l).await;
                let _ = checker.leave();
            }
            if !checker.ok {
                continue;
            }
            self.append_row(&[
                ShowCell::Str(hint.original_sql.clone()),
                ShowCell::Str(hint.bind_sql.clone()),
                ShowCell::Str(hint.default_db.clone()),
                ShowCell::Str(hint.status.clone()),
                ShowCell::Time(hint.create_time),
                ShowCell::Time(hint.update_time),
                ShowCell::Str(hint.charset.clone()),
                ShowCell::Str(hint.collation.clone()),
                ShowCell::Str(hint.source.clone()),
                ShowCell::Str(hint.raw_sql_digest.clone()),
                ShowCell::Str(hint.plan_digest.clone()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowDatabases L1
    fn fetch_show_databases(&mut self) -> Result<(), Error> {
        let mut dbs: Vec<String> = self
            .is
            .as_ref()
            .map(|is| is.all_schema_names().into_iter().map(|c| c.o).collect())
            .unwrap_or_default();
        dbs.sort();
        let (field_filter, field_patterns_like) = match self.extractor.as_deref() {
            Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
            None => (String::new(), None),
        };
        move_info_schema_to_front(&mut dbs);
        for d in dbs {
            if let Some(checker) = self.privilege_manager.as_deref()
                && !checker.db_is_visible(&self.active_roles, &d)
            {
                continue;
            }
            let lower_d = gostd::to_lower(&d);
            if !field_filter.is_empty() && lower_d != field_filter {
                continue;
            }
            if let Some(ref pat) = field_patterns_like
                && !pat.do_match(lower_d.as_bytes())
            {
                continue;
            }
            self.append_row(&[ShowCell::Str(d)]);
        }
        Ok(())
    }

    /// Go's `fetchShowOpenTables` (`pkg/executor/show.go:425`) is also a no-op returning no rows.
    // go: ShowExec.fetchShowOpenTables L1
    fn fetch_show_open_tables(&mut self) -> Result<(), Error> {
        Ok(())
    }

    // go: ShowExec.getTableType L1
    fn get_table_type(&self, tb: &TableInfo) -> &'static str {
        if tb.is_view() {
            "VIEW"
        } else if tb.is_sequence() {
            "SEQUENCE"
        } else if is_system_view(&self.db_name.l) {
            "SYSTEM VIEW"
        } else {
            "BASE TABLE"
        }
    }

    // go: ShowExec.fetchShowInfoByName L1
    async fn fetch_show_info_by_name(&mut self, name: &str) -> Result<Vec<ShowInfo>, Error> {
        let Some(ref is) = self.is else {
            return Ok(Vec::new());
        };
        let tb = match is
            .table_by_name(IsCtx::background(), &self.db_name, &CIStr::new(name))
            .await
        {
            Ok(tb) => tb,
            Err(err) => {
                if ErrTableNotExists.equal(&err) {
                    return Ok(Vec::new());
                }
                return Err(err);
            }
        };
        if tb.meta().temp_table_type == TempTableLocal {
            return Ok(Vec::new());
        }
        Ok(vec![ShowInfo {
            name: tb.meta().name.clone(),
            table_type: self.get_table_type(tb.meta()).to_owned(),
        }])
    }

    // go: ShowExec.fetchShowSimpleTables L1
    fn fetch_show_simple_tables(&self) -> Result<Vec<ShowInfo>, Error> {
        let Some(ref is) = self.is else {
            return Ok(Vec::new());
        };
        let tb = is
            .schema_simple_table_infos(&self.db_name)
            .unwrap_or_default();
        let mut show_infos = Vec::with_capacity(tb.len());
        for v in tb {
            show_infos.push(ShowInfo {
                name: v.name,
                table_type: String::new(),
            });
        }
        Ok(show_infos)
    }

    // go: ShowExec.fetchShowFullTables L1
    async fn fetch_show_full_tables(&mut self) -> Result<Vec<ShowInfo>, Error> {
        let Some(ref is) = self.is else {
            return Ok(Vec::new());
        };
        let tb = is
            .schema_table_infos(IsCtx::background(), &self.db_name)
            .await?
            .unwrap_or_default();
        let mut show_infos = Vec::with_capacity(tb.len());
        for v in tb {
            show_infos.push(ShowInfo {
                name: v.name.clone(),
                table_type: self.get_table_type(&v).to_owned(),
            });
        }
        Ok(show_infos)
    }

    // go: ShowExec.fetchShowTables L1
    async fn fetch_show_tables(&mut self) -> Result<(), Error> {
        if let (Some(checker), Some(_)) = (self.privilege_manager.as_deref(), &self.session_user)
            && !checker.db_is_visible(&self.active_roles, &self.db_name.o)
        {
            return Err(self.db_access_denied());
        }
        if !self
            .is
            .as_ref()
            .is_some_and(|is| is.schema_exists(&self.db_name))
        {
            return Err(ErrBadDB.gen_with_stack_by_args(go_args![self.db_name.o.clone()]));
        }
        let (field_filter, field_patterns_like) = match self.extractor.as_deref() {
            Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
            None => (String::new(), None),
        };
        let show_infos = if !field_filter.is_empty() {
            self.fetch_show_info_by_name(&field_filter).await?
        } else if self.full {
            self.fetch_show_full_tables().await?
        } else {
            self.fetch_show_simple_tables()?
        };

        let mut table_names = Vec::new();
        let mut table_types: HashMap<String, String> = HashMap::new();
        for v in show_infos {
            if let Some(checker) = self.privilege_manager.as_deref()
                && !checker.request_verification(
                    &self.active_roles,
                    &self.db_name.o,
                    &v.name.o,
                    "",
                    mysql::AllPrivMask,
                )
            {
                continue;
            }
            if !field_filter.is_empty() && v.name.l != field_filter {
                continue;
            }
            if let Some(ref pat) = field_patterns_like
                && !pat.do_match(v.name.l.as_bytes())
            {
                continue;
            }
            if self.full {
                table_types.insert(v.name.o.clone(), v.table_type);
            }
            table_names.push(v.name.o);
        }
        table_names.sort();
        for v in table_names {
            if self.full {
                let tt = table_types.remove(&v).unwrap_or_default();
                self.append_row(&[ShowCell::Str(v), ShowCell::Str(tt)]);
            } else {
                self.append_row(&[ShowCell::Str(v)]);
            }
        }
        Ok(())
    }

    // go: ShowExec.fetchShowColumns L1
    async fn fetch_show_columns(&mut self) -> Result<(), Error> {
        let tb = self.get_table().await?;
        let (field_filter, field_patterns_like) = match self.extractor.as_deref() {
            Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
            None => (String::new(), None),
        };

        let priv_mask =
            mysql::InsertPriv | mysql::SelectPriv | mysql::UpdatePriv | mysql::ReferencesPriv;
        let mut pass_tbl_priv_check = false;
        let mut pass_col_priv_check = false;
        if let (Some(checker), Some(_)) = (self.privilege_manager.as_deref(), &self.session_user) {
            if checker.request_verification(
                &self.active_roles,
                &self.db_name.o,
                &tb.meta().name.o,
                "",
                priv_mask,
            ) {
                pass_tbl_priv_check = true;
            }
        } else {
            pass_tbl_priv_check = true;
        }

        try_fill_view_column_type(tb.meta())?;

        // NOTE: keep this column-selection and filter loop (`self.extended`, `field_filter`,
        // `field_patterns_like`) in sync with `check_show_columns_supported` above.
        let cols = if self.extended {
            tb.cols()
        } else {
            tb.visible_cols()
        };
        let mut rows_to_append: Vec<Vec<ShowCell<'static>>> = Vec::new();
        for col in cols {
            if !field_filter.is_empty() && col.name.l != field_filter {
                continue;
            }
            if let Some(ref pat) = field_patterns_like
                && !pat.do_match(col.name.l.as_bytes())
            {
                continue;
            }
            if !pass_tbl_priv_check {
                if let Some(checker) = self.privilege_manager.as_deref()
                    && !checker.request_verification(
                        &self.active_roles,
                        &self.db_name.o,
                        &tb.meta().name.o,
                        &col.name.o,
                        priv_mask,
                    )
                {
                    continue;
                }
                pass_col_priv_check = true;
            }
            let desc = new_col_desc(col);
            let column_default = match desc.default_value {
                None => ShowCell::Null,
                Some(raw) => {
                    if col.get_type() == mysql::TypeTimestamp
                        && raw.as_slice() != ZeroDatetimeStr.as_bytes()
                        && !starts_with_ignore_ascii_case(&raw, b"CURRENT_TIMESTAMP")
                    {
                        let time_value = get_col_default_value(&*self.expr_ctx, col.to_info())?;
                        ShowCell::Bytes(time_value.get_mysql_time().string())
                    } else if col.get_type() == mysql::TypeBit {
                        ShowCell::Str(BinaryLiteral(raw).to_bit_literal_string(true))
                    } else {
                        ShowCell::Bytes(raw)
                    }
                }
            };
            if self.full {
                let collation_cell = match desc.collation {
                    Some(c) => ShowCell::Str(c),
                    None => ShowCell::Null,
                };
                rows_to_append.push(vec![
                    ShowCell::Str(desc.field),
                    ShowCell::Str(desc.type_),
                    collation_cell,
                    ShowCell::Str(desc.null),
                    ShowCell::Str(desc.key),
                    column_default,
                    ShowCell::Str(desc.extra),
                    ShowCell::Str(desc.privileges),
                    ShowCell::Str(desc.comment),
                ]);
            } else {
                rows_to_append.push(vec![
                    ShowCell::Str(desc.field),
                    ShowCell::Str(desc.type_),
                    ShowCell::Str(desc.null),
                    ShowCell::Str(desc.key),
                    column_default,
                    ShowCell::Str(desc.extra),
                ]);
            }
        }
        if !pass_tbl_priv_check && !pass_col_priv_check {
            return Err(self.table_access_denied("SELECT", &tb.meta().name.o));
        }
        for row in rows_to_append {
            self.append_row(&row);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowIndex L1
    async fn fetch_show_index(&mut self) -> Result<(), Error> {
        let tb = self.get_table().await?;
        let stats_tbl = self
            .stats_handle
            .as_ref()
            .map(|h| h.get_physical_table_stats(tb.meta().id, tb.meta()));

        if let (Some(checker), Some(_)) = (self.privilege_manager.as_deref(), &self.session_user) {
            let mut pass_check = false;
            for col in tb.visible_cols() {
                if checker.request_verification(
                    &self.active_roles,
                    &self.db_name.o,
                    &tb.meta().name.o,
                    &col.name.o,
                    mysql::AllPrivMask,
                ) {
                    pass_check = true;
                    break;
                }
            }
            if !pass_check {
                return Err(self.table_access_denied("SELECT", &tb.meta().name.o));
            }
        }

        let mut rows_to_append: Vec<[ShowCell<'static>; 17]> = Vec::new();
        if tb.meta().pk_is_handle
            && let Some(pk_col) = tb
                .cols()
                .iter()
                .find(|col| mysql::has_pri_key_flag(col.get_flag()))
        {
            let ndv = stats_tbl
                .as_ref()
                .and_then(|s| s.get_col(pk_col.id))
                .map_or(0, |c| c.histogram.ndv);
            rows_to_append.push([
                ShowCell::Str(tb.meta().name.o.clone()),
                ShowCell::Int64(0),
                ShowCell::Str("PRIMARY".to_owned()),
                ShowCell::Int64(1),
                ShowCell::Str(pk_col.name.o.clone()),
                ShowCell::Str("A".to_owned()),
                ShowCell::Int64(ndv),
                ShowCell::Null,
                ShowCell::Null,
                ShowCell::Str(String::new()),
                ShowCell::Str("BTREE".to_owned()),
                ShowCell::Str(String::new()),
                ShowCell::Str(String::new()),
                ShowCell::Str("YES".to_owned()),
                ShowCell::Null,
                ShowCell::Str("YES".to_owned()),
                ShowCell::Str("NO".to_owned()),
            ]);
        }

        let meta_cols = tb.meta().columns.as_deref().unwrap_or(&[]);
        for idx in tb.indices() {
            let idx_info = idx.meta();
            if idx_info.state != StatePublic {
                continue;
            }
            let is_clustered = if tb.meta().is_common_handle && idx_info.primary {
                "YES"
            } else {
                "NO"
            };
            let is_global_index = if idx_info.global { "YES" } else { "NO" };

            for (i, col) in idx_info.columns.iter().flatten().enumerate() {
                let non_uniq = if idx_info.unique { 0 } else { 1 };
                let sub_part = if col.length != UnspecifiedLength {
                    ShowCell::Int64(col.length as i64)
                } else {
                    ShowCell::Null
                };
                let tbl_col = &meta_cols[col.offset as usize];
                let null_val = if mysql::has_not_null_flag(tbl_col.get_flag()) {
                    ""
                } else {
                    "YES"
                };
                let visible = if idx_info.invisible { "NO" } else { "YES" };
                let (col_name, expression) = if tbl_col.hidden {
                    (
                        "NULL".to_owned(),
                        ShowCell::Str(tbl_col.generated_expr_string.clone()),
                    )
                } else {
                    (col.name.o.clone(), ShowCell::Null)
                };
                let ndv = stats_tbl
                    .as_ref()
                    .and_then(|s| s.get_col(tbl_col.id))
                    .map_or(0, |c| c.histogram.ndv);
                rows_to_append.push([
                    ShowCell::Str(tb.meta().name.o.clone()),
                    ShowCell::Int64(non_uniq),
                    ShowCell::Str(idx_info.name.o.clone()),
                    ShowCell::Int64((i + 1) as i64),
                    ShowCell::Str(col_name),
                    ShowCell::Str("A".to_owned()),
                    ShowCell::Int64(ndv),
                    sub_part,
                    ShowCell::Null,
                    ShowCell::Str(null_val.to_owned()),
                    ShowCell::Str(idx_info.tp.to_string().to_owned()),
                    ShowCell::Str(String::new()),
                    ShowCell::Str(idx_info.comment.clone()),
                    ShowCell::Str(visible.to_owned()),
                    expression,
                    ShowCell::Str(is_clustered.to_owned()),
                    ShowCell::Str(is_global_index.to_owned()),
                ]);
            }
        }
        for row in rows_to_append {
            self.append_row(&row);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowCharset L1
    fn fetch_show_charset(&mut self) -> Result<(), Error> {
        let descs = gocharset::get_supported_charsets();
        let utf8mb4_default = self.expr_ctx.get_default_collation_for_utf8mb4();
        for desc in descs {
            let default_collation = if desc.name == gocharset::CharsetUTF8MB4 {
                utf8mb4_default.clone()
            } else {
                desc.default_collation()
            };
            self.append_row(&[
                ShowCell::Str(desc.name.clone()),
                ShowCell::Str(desc.desc.clone()),
                ShowCell::Str(default_collation),
                ShowCell::Int64(desc.maxlen as i64),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowMasterStatus L1
    fn fetch_show_master_status(&mut self) -> Result<(), Error> {
        self.append_row(&[
            ShowCell::Str("tidb-binlog".to_owned()),
            ShowCell::Uint64(self.txn_start_ts),
            ShowCell::Str(String::new()),
            ShowCell::Str(String::new()),
            ShowCell::Str(String::new()),
        ]);
        Ok(())
    }

    // go: ShowExec.fetchShowCollation L1
    fn fetch_show_collation(&mut self) -> Result<(), Error> {
        let (field_filter, field_patterns_like) = match self.extractor.as_deref() {
            Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
            None => (String::new(), None),
        };
        let utf8mb4_default = self.expr_ctx.get_default_collation_for_utf8mb4();
        let collations = collate::get_supported_collations();
        for v in collations {
            let (is_utf8mb4, is_default_collation) =
                is_utf8mb4_and_default_collation(&utf8mb4_default, &v.charset_name, &v.name);
            let is_default =
                if (is_utf8mb4 && is_default_collation) || (!is_utf8mb4 && v.is_default()) {
                    "Yes"
                } else {
                    ""
                };
            if !field_filter.is_empty() && gostd::to_lower(&v.name) != field_filter {
                continue;
            }
            if let Some(ref pat) = field_patterns_like
                && !pat.do_match(v.name.as_bytes())
            {
                continue;
            }
            self.append_row(&[
                ShowCell::Str(v.name.clone()),
                ShowCell::Str(v.charset_name.clone()),
                ShowCell::Int64(v.id as i64),
                ShowCell::Str(is_default.to_owned()),
                ShowCell::Str("Yes".to_owned()),
                ShowCell::Int64(v.sortlen as i64),
                ShowCell::Str(v.pad_attribute.clone()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowPrivileges L1
    fn fetch_show_privileges(&mut self) -> Result<(), Error> {
        const STATIC_PRIVS: &[(&str, &str, &str)] = &[
            ("Alter", "Tables", "To alter the table"),
            (
                "Alter routine",
                "Functions,Procedures",
                "To alter or drop stored functions/procedures",
            ),
            (
                "Config",
                "Server Admin",
                "To use SHOW CONFIG and SET CONFIG statements",
            ),
            (
                "Create",
                "Databases,Tables,Indexes",
                "To create new databases and tables",
            ),
            (
                "Create routine",
                "Databases",
                "To use CREATE FUNCTION/PROCEDURE",
            ),
            ("Create role", "Server Admin", "To create new roles"),
            (
                "Create temporary tables",
                "Databases",
                "To use CREATE TEMPORARY TABLE",
            ),
            ("Create view", "Tables", "To create new views"),
            ("Create user", "Server Admin", "To create new users"),
            ("Delete", "Tables", "To delete existing rows"),
            (
                "Drop",
                "Databases,Tables",
                "To drop databases, tables, and views",
            ),
            ("Drop role", "Server Admin", "To drop roles"),
            (
                "Event",
                "Server Admin",
                "To create, alter, drop and execute events",
            ),
            (
                "Execute",
                "Functions,Procedures",
                "To execute stored routines",
            ),
            (
                "File",
                "File access on server",
                "To read and write files on the server",
            ),
            (
                "Grant option",
                "Databases,Tables,Functions,Procedures",
                "To give to other users those privileges you possess",
            ),
            ("Index", "Tables", "To create or drop indexes"),
            ("Insert", "Tables", "To insert data into tables"),
            (
                "Lock tables",
                "Databases",
                "To use LOCK TABLES (together with SELECT privilege)",
            ),
            (
                "Process",
                "Server Admin",
                "To view the plain text of currently executing queries",
            ),
            ("Proxy", "Server Admin", "To make proxy user possible"),
            (
                "References",
                "Databases,Tables",
                "To have references on tables",
            ),
            (
                "Reload",
                "Server Admin",
                "To reload or refresh tables, logs and privileges",
            ),
            (
                "Replication client",
                "Server Admin",
                "To ask where the slave or master servers are",
            ),
            (
                "Replication slave",
                "Server Admin",
                "To read binary log events from the master",
            ),
            ("Select", "Tables", "To retrieve rows from table"),
            (
                "Show databases",
                "Server Admin",
                "To see all databases with SHOW DATABASES",
            ),
            ("Show view", "Tables", "To see views with SHOW CREATE VIEW"),
            ("Shutdown", "Server Admin", "To shut down the server"),
            (
                "Super",
                "Server Admin",
                "To use KILL thread, SET GLOBAL, CHANGE MASTER, etc.",
            ),
            ("Trigger", "Tables", "To use triggers"),
            (
                "Create tablespace",
                "Server Admin",
                "To create/alter/drop tablespaces",
            ),
            ("Update", "Tables", "To update existing rows"),
            (
                "Usage",
                "Server Admin",
                "No privileges - allow connect only",
            ),
        ];
        for &(p, ctx, comment) in STATIC_PRIVS {
            self.append_row(&[
                ShowCell::Str(p.to_owned()),
                ShowCell::Str(ctx.to_owned()),
                ShowCell::Str(comment.to_owned()),
            ]);
        }
        for priv_name in get_dynamic_privileges() {
            self.append_row(&[
                ShowCell::Str(priv_name.to_owned()),
                ShowCell::Str("Server Admin".to_owned()),
                ShowCell::Str(String::new()),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowBuiltins L1
    fn fetch_show_builtins(&mut self) -> Result<(), Error> {
        for f in get_builtin_list() {
            self.append_row(&[ShowCell::Str(f.to_owned())]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowCreateTable L1
    async fn fetch_show_create_table(&mut self) -> Result<(), Error> {
        let tb = self.get_table().await?;
        let table_info = tb.meta();
        let allocators = table_allocators_for_read(tb.as_ref());
        let mut buf = String::new();
        construct_result_of_show_create_table_with_hypo(
            &*self.expr_ctx,
            self.sql_mode,
            Some(&self.db_name),
            table_info,
            &allocators,
            self.hypo_indexes.as_ref(),
            &mut buf,
        )
        .await?;
        if table_info.is_view() {
            self.append_row(&[
                ShowCell::Str(table_info.name.o.clone()),
                ShowCell::Str(buf),
                ShowCell::Str(table_info.charset.clone()),
                ShowCell::Str(table_info.collate.clone()),
            ]);
            return Ok(());
        }
        self.append_row(&[ShowCell::Str(table_info.name.o.clone()), ShowCell::Str(buf)]);
        Ok(())
    }

    // go: ShowExec.fetchShowCreateSequence L1
    async fn fetch_show_create_sequence(&mut self) -> Result<(), Error> {
        let tbl = self.get_table().await?;
        let table_info = tbl.meta();
        if !table_info.is_sequence() {
            return Err(ErrWrongObject.gen_with_stack_by_args(go_args![
                self.db_name.o.clone(),
                table_info.name.o.clone(),
                "SEQUENCE"
            ]));
        }
        let mut buf = String::new();
        construct_result_of_show_create_sequence(self.sql_mode, table_info, &mut buf);
        self.append_row(&[ShowCell::Str(table_info.name.o.clone()), ShowCell::Str(buf)]);
        Ok(())
    }

    // go: ShowExec.fetchShowCreateView L1
    async fn fetch_show_create_view(&mut self) -> Result<(), Error> {
        let Some(db) = self
            .is
            .as_ref()
            .and_then(|is| is.schema_by_name(&self.db_name))
        else {
            return Err(
                ErrDatabaseNotExists.gen_with_stack_by_args(go_args![self.db_name.o.clone()])
            );
        };
        let tb = self.get_table().await?;
        let meta = tb.meta();
        if !meta.is_view() {
            return Err(ErrWrongObject.gen_with_stack_by_args(go_args![
                db.name.o.clone(),
                meta.name.o.clone(),
                "VIEW"
            ]));
        }
        let mut buf = String::new();
        fetch_show_create_table4_view(self.sql_mode, meta, &mut buf);
        self.append_row(&[
            ShowCell::Str(meta.name.o.clone()),
            ShowCell::Str(buf),
            ShowCell::Str(meta.charset.clone()),
            ShowCell::Str(meta.collate.clone()),
        ]);
        Ok(())
    }

    // go: ShowExec.fetchShowCreateDatabase L1
    fn fetch_show_create_database(&mut self) -> Result<(), Error> {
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
        let mut buf = String::new();
        construct_result_of_show_create_database(
            self.sql_mode,
            &db_info,
            self.if_not_exists,
            &mut buf,
        )?;
        self.append_row(&[ShowCell::Str(db_info.name.o.clone()), ShowCell::Str(buf)]);
        Ok(())
    }

    // go: ShowExec.getTable L1
    async fn get_table(&mut self) -> Result<TableRef, Error> {
        let Some(ref tbl) = self.table else {
            return Err(errors::new("table not found"));
        };
        let Some(ref is) = self.is else {
            return Err(errors::errorf(
                "table %s not found",
                &[tidb_base::gofmt::Arg::from(tbl.table_info.name.o.clone())],
            ));
        };
        let Some(tb) = is.table_by_id(IsCtx::background(), tbl.table_info.id).await else {
            return Err(errors::errorf(
                "table %s not found",
                &[tidb_base::gofmt::Arg::from(tbl.table_info.name.o.clone())],
            ));
        };
        Ok(tb)
    }

    // go: ShowExec.dbAccessDenied L1
    pub fn db_access_denied(&self) -> Error {
        let (u, h) = match &self.session_user {
            Some(user) if !user.auth_username.is_empty() && !user.auth_hostname.is_empty() => {
                (user.auth_username.clone(), user.auth_hostname.clone())
            }
            Some(user) => (user.username.clone(), user.hostname.clone()),
            None => (String::new(), String::new()),
        };
        ErrDBaccessDenied.gen_with_stack_by_args(go_args![u, h, self.db_name.o.clone()])
    }

    // go: ShowExec.tableAccessDenied L1
    pub fn table_access_denied(&self, access: &str, table: &str) -> Error {
        let (u, h) = match &self.session_user {
            Some(user) if !user.auth_username.is_empty() && !user.auth_hostname.is_empty() => {
                (user.auth_username.clone(), user.auth_hostname.clone())
            }
            Some(user) => (user.username.clone(), user.hostname.clone()),
            None => (String::new(), String::new()),
        };
        ErrTableaccessDenied.gen_with_stack_by_args(go_args![
            access.to_owned(),
            u,
            h,
            table.to_owned()
        ])
    }

    // go: ShowExec.appendRow L1
    pub fn append_row(&mut self, row: &[ShowCell<'_>]) {
        let Some(ref mut result) = self.result else {
            return;
        };
        for (i, col) in row.iter().enumerate() {
            match col {
                ShowCell::Null => result.append_null(i),
                ShowCell::Int64(x) => result.append_int64(i, *x),
                ShowCell::Uint64(x) => result.append_uint64(i, *x),
                ShowCell::Float64(x) => result.append_float64(i, *x),
                ShowCell::Float32(x) => result.append_float32(i, *x),
                ShowCell::Str(x) => result.append_string(i, x.as_bytes()),
                ShowCell::Bytes(x) => result.append_bytes(i, x),
                ShowCell::Decimal(x) => result.append_my_decimal(i, x),
                ShowCell::Time(x) => result.append_time(i, *x),
                ShowCell::Json(x) => result.append_json(i, x),
                ShowCell::VectorFloat32(x) => result.append_vector_float32(i, x),
                ShowCell::Duration(x) => result.append_duration(i, *x),
                ShowCell::Enum(x) => result.append_enum(i, x),
                ShowCell::Set(x) => result.append_set(i, x),
            }
        }
    }
    /// Appends a row of `Datum` values (used by `SHOW [FULL] PROCESSLIST`, where
    /// `ProcessInfo::to_row_for_show` produces `Vec<Datum>`).
    // glue: ShowExec.appendRow adapter for Vec<Datum>
    fn append_datum_row(&mut self, row: &[Datum]) {
        let Some(ref mut result) = self.result else {
            return;
        };
        for (i, d) in row.iter().enumerate() {
            match d.kind() {
                KindNull => result.append_null(i),
                KindInt64 => result.append_int64(i, d.get_int64()),
                KindUint64 => result.append_uint64(i, d.get_uint64()),
                KindFloat64 => result.append_float64(i, d.get_float64()),
                KindFloat32 => result.append_float32(i, d.get_float32()),
                KindString => result.append_string(i, d.get_bytes()),
                KindBytes => result.append_bytes(i, d.get_bytes()),
                KindMysqlDecimal => result.append_my_decimal(i, d.get_mysql_decimal()),
                KindMysqlTime => result.append_time(i, d.get_mysql_time()),
                KindMysqlJSON => result.append_json(i, &d.get_mysql_json()),
                KindMysqlDuration => result.append_duration(i, d.get_mysql_duration()),
                KindMysqlEnum => result.append_enum(i, &d.get_mysql_enum()),
                KindMysqlSet => result.append_set(i, &d.get_mysql_set()),
                _ => result.append_null(i),
            }
        }
    }

    // go: ShowExec.fetchShowProcessList L1
    fn fetch_show_process_list(&mut self) -> Result<(), Error> {
        let Some(sm) = self.session_manager.as_ref().map(Arc::clone) else {
            return Ok(());
        };
        let login_username = self
            .session_user
            .as_ref()
            .map(|u| u.username.clone())
            .unwrap_or_default();
        let has_process_priv = self.privilege_manager.as_deref().is_some_and(|pm| {
            pm.request_verification(&self.active_roles, "", "", "", mysql::ProcessPriv)
        });
        let pl = sm.show_process_list();
        // Sort by connection ID for deterministic output (M-MAPORDER: Go iterates map[uint64]*ProcessInfo).
        let mut ids: Vec<u64> = pl.keys().copied().collect();
        ids.sort_unstable();
        for id in ids {
            let pi = &pl[&id];
            // If you have the PROCESS privilege, you can see all threads.
            // Otherwise, you can see only your own threads.
            if !has_process_priv && pi.user != login_username {
                continue;
            }
            let row = pi.to_row_for_show(self.full);
            self.append_datum_row(&row);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowVariables L2 (sysvars read at build time from SessionVars in collect_show_variables, N2; sorted by name per M-MAPORDER)
    fn fetch_show_variables(&mut self) -> Result<(), Error> {
        let rows = match self.kv_rows.take() {
            Some(res) => res?,
            None => Vec::new(),
        };
        for (name, value) in rows {
            self.append_row(&[ShowCell::Str(name), ShowCell::Str(value)]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowStatus L2 (status vars captured at build time from SessionVars in collect_show_status, N2; sorted by name per M-MAPORDER)
    fn fetch_show_status(&mut self) -> Result<(), Error> {
        let rows = match self.kv_rows.take() {
            Some(res) => res?,
            None => Vec::new(),
        };
        for (name, value) in rows {
            self.append_row(&[ShowCell::Str(name), ShowCell::Str(value)]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowTriggers L1
    fn fetch_show_triggers(&mut self) -> Result<(), Error> {
        Ok(())
    }

    // go: ShowExec.fetchShowProcedureStatus L1
    fn fetch_show_procedure_status(&mut self) -> Result<(), Error> {
        Ok(())
    }

    // go: ShowExec.fetchShowPlugins L2 (no Go plugin loader in tidb-rs; returns empty as Go does when no plugins are loaded)
    fn fetch_show_plugins(&mut self) -> Result<(), Error> {
        Ok(())
    }

    // go: ShowExec.fetchShowWarnings L1
    fn fetch_show_warnings(&mut self, ctx: &ExecCtx, err_only: bool) -> Result<(), Error> {
        let stmt_ctx = &ctx.stmt;
        if self.count_warnings_or_errors {
            let (err_count, warn_count) = stmt_ctx.num_error_warnings();
            if err_only {
                self.append_row(&[ShowCell::Int64(i64::from(err_count))]);
            } else {
                self.append_row(&[ShowCell::Int64(warn_count)]);
            }
            return Ok(());
        }
        for w in stmt_ctx.get_warnings() {
            if err_only && w.level != tidb_base::contextutil::WarnLevelError {
                continue;
            }
            let (code, message) = if tidb_base::blocked::blocked_by(&w.err).is_some() {
                (
                    i64::from(tidb_base::mysql::ErrNotSupportedYet),
                    w.err.get_msg(),
                )
            } else if w.err.is_normalized() && w.err.rfc_code().starts_with("mysql:") {
                let code = u16::try_from(w.err.code()).unwrap_or(tidb_base::mysql::ErrUnknown);
                (i64::from(code), w.err.get_msg())
            } else if w.err.is_normalized() {
                let sql_err = tidb_base::terror::to_sql_error(&w.err);
                (i64::from(sql_err.code), sql_err.message)
            } else {
                (i64::from(tidb_base::mysql::ErrUnknown), w.err.error())
            };
            self.append_row(&[
                ShowCell::Str(w.level.into_owned()),
                ShowCell::Int64(code),
                ShowCell::Bytes(message),
            ]);
        }
        Ok(())
    }

    // go: ShowExec.fetchShowSessionStates L2 (session states and token encoded at build time from SessionContext in collect_show_session_states, N2)
    fn fetch_show_session_states(&mut self) -> Result<(), Error> {
        let (state_bytes, token_bytes) = match self.session_states_res.take() {
            Some(res) => res?,
            None => (b"{}".to_vec(), b"null".to_vec()),
        };
        let mut state_json = BinaryJSON::default();
        state_json.unmarshal_json(&state_bytes)?;
        let mut token_json = BinaryJSON::default();
        token_json.unmarshal_json(&token_bytes)?;
        self.append_row(&[ShowCell::Json(state_json), ShowCell::Json(token_json)]);
        Ok(())
    }
}

/// Build-time collector for `SHOW [GLOBAL|SESSION] VARIABLES` (`N2`: `ShowExec` does not hold
/// `&mut SessionVars`).
// glue: Go ShowExec.fetchShowVariables data read against SessionVars at build_show time
pub(crate) fn collect_show_variables(
    sctx: &mut dyn SessionContext,
    global_scope: bool,
    extractor: Option<&ShowBaseExtractor>,
) -> Result<Vec<(String, String)>, Error> {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_sessionctx::variable::tidb_vars::EnableNoopVariables;
    use tidb_sessionctx::variable::variable::{ScopeSession, get_sys_vars};

    let (field_filter, field_patterns_like) = match extractor {
        Some(ext) => (ext.field().to_owned(), ext.field_pattern_like()),
        None => (String::new(), None),
    };
    let enable_noop = EnableNoopVariables.load(SeqCst);
    let vars = sctx.get_session_vars_mut();
    let mut rows = Vec::new();
    for sv in get_sys_vars() {
        if global_scope && sv.scope == ScopeSession {
            continue;
        }
        if sv.is_noop && !enable_noop {
            continue;
        }
        // SEM (`D00.3`) is disabled on tidb-rs (`enable_sem = false`), so Go's
        // `SysVarHiddenForSem` filter is always false (matching `infoschema_reader.rs`
        // `VARIABLES_INFO` and `expression_rewriter.rs`).
        if !field_filter.is_empty() && sv.name != field_filter {
            continue;
        }
        if let Some(ref pat) = field_patterns_like
            && !pat.do_match(sv.name.as_bytes())
        {
            continue;
        }
        let value = if global_scope {
            vars.get_global_system_var(sv.name)?
        } else {
            vars.get_session_or_global_system_var(sv.name)?
        };
        rows.push((sv.name.to_owned(), value));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

/// Build-time collector for `SHOW [GLOBAL|SESSION] STATUS` (`N2`: `ShowExec` does not hold
/// `&SessionVars`).
// glue: Go ShowExec.fetchShowStatus data read against SessionVars at build_show time
pub(crate) fn collect_show_status(
    sctx: &dyn SessionContext,
    global_scope: bool,
) -> Result<Vec<(String, String)>, Error> {
    use tidb_sessionctx::variable::statusvar::get_status_vars;
    use tidb_sessionctx::variable::variable::ScopeSession;

    let vars = sctx.get_session_vars();
    let status_vars = get_status_vars(Some(vars))?;
    let mut rows = Vec::with_capacity(status_vars.len());
    for (name, val) in status_vars {
        if global_scope && val.scope == ScopeSession {
            continue;
        }
        // SEM (`D00.3`) is disabled on tidb-rs (`enable_sem = false`), so Go's
        // `sem.IsEnabled() && sem.IsInvisibleStatusVar(name)` / `RESTRICTED_STATUS_ADMIN`
        // privilege filter is never active.
        rows.push((name, val.value.to_string()));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

/// Build-time collector for `SHOW SESSION_STATES` (`N2`: `ShowExec` does not hold
/// `&mut SessionContext`). Mirrors Go `session.EncodeSessionStates` + `ShowExec.fetchShowSessionStates`.
// glue: Go session.EncodeSessionStates + ShowExec.fetchShowSessionStates at build_show time
pub(crate) fn collect_show_session_states(
    sctx: &mut dyn SessionContext,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    use tidb_privilege::ErrCannotMigrateSession;
    use tidb_sessionctx::variable::variable::get_sys_vars;

    // Active transactions cannot be migrated (Go session.go:4668-4673).
    // Go's remaining migration-rejection checks (local temporary tables, advisory locks via
    // `GET_LOCK`, `LOCK TABLES`, and open server-side cursors) are unreachable on a read-only
    // tidb-rs node because none of those stateful write/lock/cursor sessions can exist here.
    if sctx.txn_valid_and_internal().0 {
        return Err(ErrCannotMigrateSession
            .gen_with_stack_by_args(go_args!("session has an active transaction")));
    }

    let vars = sctx.get_session_vars_mut();
    let mut states = SessionStates::default();
    vars.encode_session_states(&mut states)?;

    // Encode session system variables (Go session.go:4705-4743).
    let mut sys_vars = HashMap::new();
    for sv in get_sys_vars() {
        if sv.has_none_scope() || !sv.has_session_scope() || sv.read_only {
            continue;
        }
        let (val, keep) = vars.get_session_states_system_var(sv.name)?;
        if !keep {
            continue;
        }
        sys_vars.insert(sv.name.to_owned(), val);
    }
    states.system_vars = Some(sys_vars);

    // Encode prepared statements (Go TiDBContext.EncodeSessionStates, driver_tidb.go:440-458).
    // `param_types` stays empty because `tidb-session`'s `prepared_stmts` only stores SQL-text
    // `PREPARE` statements; binary `COM_STMT_PREPARE` protocol parameter metadata lives in the
    // server layer (`D03.1`) / PoC server rather than `SessionVars`.
    if !vars.state.prepared_stmts.is_empty() {
        let mut pstmts: HashMap<u32, PreparedStmtInfo> =
            HashMap::with_capacity(vars.state.prepared_stmts.len());
        for (&id, obj) in &vars.state.prepared_stmts {
            if let Some(ps_mutex) =
                obj.downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
            {
                let ps = ps_mutex.lock();
                pstmts.insert(
                    id,
                    PreparedStmtInfo {
                        name: String::new(),
                        stmt_text: ps.stmt_text.clone(),
                        stmt_db: ps.stmt_db.clone(),
                        param_types: Vec::new(),
                    },
                );
            } else if let Some(tomb) = obj.downcast_ref::<TombstonePreparedStmt>() {
                pstmts.insert(
                    id,
                    PreparedStmtInfo {
                        name: String::new(),
                        stmt_text: tomb.sql.clone(),
                        stmt_db: String::new(),
                        param_types: Vec::new(),
                    },
                );
            }
        }
        for (name, &id) in &vars.state.prepared_stmt_name_to_id {
            if let Some(info) = pstmts.get_mut(&id) {
                info.name = name.clone();
            }
        }
        if !pstmts.is_empty() {
            states.prepared_stmts = Some(pstmts);
        }
    }

    let state_bytes = states.marshal_json()?;
    let token_bytes = if let Some(ref user) = vars.user {
        let token = tidb_privilege::create_session_token(&user.username, &user.hostname)?;
        token.marshal_json()?
    } else {
        b"null".to_vec()
    };
    Ok((state_bytes, token_bytes))
}

#[async_trait]
impl Executor for ShowExec {
    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Next implements the Executor Next interface.
    // go: ShowExec.Next L1
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if self.result.is_none() {
            self.result = Some(exec::new_first_chunk(self));
            self.fetch_all(ctx).await?;
            let mut schema = self.schema();
            let mut widened = false;
            if let Some(ref result) = self.result {
                let num_rows = result.num_rows();
                for (col_idx, col) in schema.columns.iter_mut().enumerate() {
                    if !is_type_varchar(col.ret_type.get_type()) {
                        continue;
                    }
                    let mut max_flen = col.ret_type.get_flen();
                    for row_idx in 0..num_rows {
                        let val_len = result.get_row(row_idx).get_string(col_idx).len() as isize;
                        if val_len > max_flen {
                            max_flen = val_len;
                        }
                    }
                    if max_flen > col.ret_type.get_flen() {
                        let c = Arc::make_mut(col);
                        Arc::make_mut(&mut c.ret_type).set_flen(max_flen);
                        ctx.record_show_widened_flen(c.unique_id, max_flen);
                        widened = true;
                    }
                }
            }
            if widened {
                self.base.meta.set_schema(schema);
            }
        }
        let Some(ref result) = self.result else {
            return Ok(());
        };
        let total = result.num_rows();
        if self.cursor >= total {
            return Ok(());
        }
        let cap = req.capacity();
        let num_cur_batch = cap.min(total - self.cursor);
        req.append(result, self.cursor, self.cursor + num_cur_batch);
        self.cursor += num_cur_batch;
        Ok(())
    }
}

// glue: String wrapper around stringutil::escape
fn escape_ident(ident: &str, sql_mode: SQLMode) -> String {
    String::from_utf8_lossy(&stringutil::escape(ident.as_bytes(), sql_mode)).into_owned()
}

// glue: converts TTLInfo.IntervalTimeUnit integer into ast::TimeUnitType
fn time_unit_from_isize(unit: isize) -> TimeUnitType {
    match unit {
        1 => TimeUnitType::Microsecond,
        2 => TimeUnitType::Second,
        3 => TimeUnitType::Minute,
        4 => TimeUnitType::Hour,
        5 => TimeUnitType::Day,
        6 => TimeUnitType::Week,
        7 => TimeUnitType::Month,
        8 => TimeUnitType::Quarter,
        9 => TimeUnitType::Year,
        10 => TimeUnitType::SecondMicrosecond,
        11 => TimeUnitType::MinuteMicrosecond,
        12 => TimeUnitType::MinuteSecond,
        13 => TimeUnitType::HourMicrosecond,
        14 => TimeUnitType::HourSecond,
        15 => TimeUnitType::HourMinute,
        16 => TimeUnitType::DayMicrosecond,
        17 => TimeUnitType::DaySecond,
        18 => TimeUnitType::DayMinute,
        19 => TimeUnitType::DayHour,
        20 => TimeUnitType::YearMonth,
        _ => TimeUnitType::Invalid,
    }
}

// glue: formats DefaultValueRef as raw bytes preserving DefaultValueBit non-UTF8 payloads
fn default_value_raw_bytes(default_value: &DefaultValueRef<'_>) -> Option<Vec<u8>> {
    match default_value {
        DefaultValueRef::Bytes(b) => Some(b.to_vec()),
        DefaultValueRef::Value(a) if a.is_nil() => None,
        DefaultValueRef::Value(AnyValue::GoString(b)) => Some(b.clone()),
        DefaultValueRef::Value(AnyValue::Value(v)) => {
            use tidb_base::gostd::json::Value;
            Some(match v {
                Value::Null => return None,
                Value::Bool(b) => (if *b { &b"true"[..] } else { &b"false"[..] }).to_vec(),
                Value::Int(i) => i.to_string().into_bytes(),
                Value::Number(f) => gofmt::sprintf("%v", &[gofmt::Arg::from(*f)]),
                Value::String(s) => s.as_bytes().to_vec(),
                other => format!("{other:?}").into_bytes(),
            })
        }
    }
}

/// Build-time preflight check invoked by `ExecutorBuilder::build_show` before `Executor::open`
/// so any unported dependency reached by `SHOW CREATE TABLE` (an `AUTO_ID_CACHE = 1`
/// `SinglePointAlloc` or a `TIMESTAMP` column with an expression default) fails before `open`
/// and allows `--new-stack=fallback` to restore `StmtCheckpoint` cleanly.
// glue: pre-open build-time preflight for ShowCreateTable
pub(crate) fn check_show_create_table_supported(
    expr_ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    tbl: &dyn tidb_infoschema::table::Table,
) -> Result<(), Error> {
    let table_info = tbl.meta();
    if table_info.is_view() || table_info.is_sequence() {
        return Ok(());
    }
    let mut has_auto_inc_id = false;
    for col_arc in table_info.cols().iter().flatten() {
        let col: &ColumnInfo = col_arc;
        if col.hidden {
            continue;
        }
        if mysql::has_auto_increment_flag(col.get_flag()) {
            has_auto_inc_id = true;
            continue;
        }
        if !mysql::has_no_default_value_flag(col.get_flag())
            && !col.is_generated()
            && col.get_type() == mysql::TypeTimestamp
            && col.default_is_expr
        {
            let default_value = col.get_default_value();
            if let Some(raw) = default_value_raw_bytes(&default_value)
                && !(matches!(default_value, DefaultValueRef::Value(_))
                    && (raw == b"CURRENT_TIMESTAMP" || raw == b"CURRENT_DATE"))
                && raw != ZeroDatetimeStr.as_bytes()
            {
                let _ = get_col_default_value(expr_ctx, col)?;
            }
        }
    }
    if has_auto_inc_id
        && let Some(inc_alloc) = table_allocators_for_read(tbl).get(AutoIncrementType)
    {
        inc_alloc.check_read_supported()?;
    }
    Ok(())
}

/// ConstructResultOfShowCreateTable constructs the result for show create table.
// go: ConstructResultOfShowCreateTable L1 [M-CTX]
pub async fn construct_result_of_show_create_table(
    expr_ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    sql_mode: SQLMode,
    table_info: &TableInfo,
    allocators: &Allocators,
    buf: &mut String,
) -> Result<(), Error> {
    construct_result_of_show_create_table_with_db(
        expr_ctx, sql_mode, None, table_info, allocators, buf,
    )
    .await
}

// go: constructResultOfShowCreateTable L1 [M-CTX]
pub async fn construct_result_of_show_create_table_with_db(
    expr_ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    sql_mode: SQLMode,
    db_name: Option<&CIStr>,
    table_info: &TableInfo,
    allocators: &Allocators,
    buf: &mut String,
) -> Result<(), Error> {
    construct_result_of_show_create_table_with_hypo(
        expr_ctx, sql_mode, db_name, table_info, allocators, None, buf,
    )
    .await
}

// go-part: constructResultOfShowCreateTable (includes session HypoIndexes when db_name and hypo_indexes are supplied)
pub async fn construct_result_of_show_create_table_with_hypo(
    expr_ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    sql_mode: SQLMode,
    db_name: Option<&CIStr>,
    table_info: &TableInfo,
    allocators: &Allocators,
    hypo_indexes: Option<&tidb_sessionctx::sessionstates::HypoIndexes>,
    buf: &mut String,
) -> Result<(), Error> {
    if table_info.is_view() {
        fetch_show_create_table4_view(sql_mode, table_info, buf);
        return Ok(());
    }
    if table_info.is_sequence() {
        construct_result_of_show_create_sequence(sql_mode, table_info, buf);
        return Ok(());
    }

    let tbl_charset: &str = if table_info.charset.is_empty() {
        mysql::DefaultCharset
    } else {
        &table_info.charset
    };
    let tbl_collate: String = if table_info.collate.is_empty() {
        get_default_collate(tbl_charset)
    } else {
        table_info.collate.clone()
    };

    let table_name = escape_ident(&table_info.name.o, sql_mode);
    match table_info.temp_table_type {
        TempTableGlobal => {
            let _ = writeln!(buf, "CREATE GLOBAL TEMPORARY TABLE {table_name} (");
        }
        TempTableLocal => {
            let _ = writeln!(buf, "CREATE TEMPORARY TABLE {table_name} (");
        }
        _ => {
            let _ = writeln!(buf, "CREATE TABLE {table_name} (");
        }
    }

    let cols_slice = table_info.cols();
    let mut pk_col: Option<&ColumnInfo> = None;
    let mut has_auto_inc_id = false;
    let mut need_add_comma = false;
    for (i, col_opt) in cols_slice.iter().enumerate() {
        let Some(col_arc) = col_opt else {
            continue;
        };
        let col: &ColumnInfo = col_arc;
        if col.hidden {
            continue;
        }
        if need_add_comma {
            buf.push_str(",\n");
        }
        let _ = write!(
            buf,
            "  {} {}",
            escape_ident(&col.name.o, sql_mode),
            col.get_type_desc()
        );
        if has_charset(&col.field_type) {
            if col.get_charset() != tbl_charset {
                let _ = write!(buf, " CHARACTER SET {}", col.get_charset());
            }
            if col.get_collate() != tbl_collate {
                let _ = write!(buf, " COLLATE {}", col.get_collate());
            } else if let Ok(defcol) = gocharset::get_default_collation(col.get_charset())
                && defcol != col.get_collate()
            {
                let _ = write!(buf, " COLLATE {}", col.get_collate());
            }
        }
        if col.is_generated() {
            let _ = write!(buf, " GENERATED ALWAYS AS ({})", col.generated_expr_string);
            if col.generated_stored {
                buf.push_str(" STORED");
            } else {
                buf.push_str(" VIRTUAL");
            }
        }
        if mysql::has_auto_increment_flag(col.get_flag()) {
            has_auto_inc_id = true;
            buf.push_str(" NOT NULL AUTO_INCREMENT");
        } else {
            if mysql::has_not_null_flag(col.get_flag()) {
                buf.push_str(" NOT NULL");
            }
            // default values are not shown for generated columns in MySQL
            if !mysql::has_no_default_value_flag(col.get_flag()) && !col.is_generated() {
                let default_value = col.get_default_value();
                match default_value_raw_bytes(&default_value) {
                    None => {
                        if !mysql::has_not_null_flag(col.get_flag()) {
                            if col.get_type() == mysql::TypeTimestamp {
                                buf.push_str(" NULL");
                            }
                            buf.push_str(" DEFAULT NULL");
                        }
                    }
                    Some(raw)
                        if matches!(default_value, DefaultValueRef::Value(_))
                            && raw == b"CURRENT_TIMESTAMP" =>
                    {
                        buf.push_str(" DEFAULT CURRENT_TIMESTAMP");
                        if col.get_decimal() > 0 {
                            let _ = write!(buf, "({})", col.get_decimal());
                        }
                    }
                    Some(raw)
                        if matches!(default_value, DefaultValueRef::Value(_))
                            && raw == b"CURRENT_DATE" =>
                    {
                        buf.push_str(" DEFAULT (CURRENT_DATE");
                        if col.get_decimal() > 0 {
                            let _ = write!(buf, "({})", col.get_decimal());
                        }
                        buf.push(')');
                    }
                    Some(mut raw) => {
                        // If column is timestamp, and default value is not current_timestamp,
                        // convert the default value to the current session time zone.
                        if raw != ZeroDatetimeStr.as_bytes()
                            && col.get_type() == mysql::TypeTimestamp
                        {
                            let time_value = get_col_default_value(expr_ctx, col)?;
                            raw = time_value.get_mysql_time().string();
                        }
                        if col.default_is_expr {
                            let _ = write!(buf, " DEFAULT ({})", String::from_utf8_lossy(&raw));
                        } else if col.get_type() == mysql::TypeBit {
                            let lit = BinaryLiteral(raw);
                            let _ = write!(buf, " DEFAULT {}", lit.to_bit_literal_string(true));
                        } else {
                            let _ = write!(buf, " DEFAULT '{}'", output_format(&raw));
                        }
                    }
                }
            }
            if mysql::has_on_update_now_flag(col.get_flag()) {
                buf.push_str(" ON UPDATE CURRENT_TIMESTAMP");
                buf.push_str(&optional_fsp(&col.field_type));
            }
        }
        if is_auto_random_column_id(table_info, col.id) {
            let (s, r) = (
                table_info.auto_random_bits,
                table_info.auto_random_range_bits,
            );
            if r == 0 || r == AutoRandomRangeBitsDefault as u64 {
                let _ = write!(buf, " /*T![auto_rand] AUTO_RANDOM({s}) */");
            } else {
                let _ = write!(buf, " /*T![auto_rand] AUTO_RANDOM({s}, {r}) */");
            }
        }
        if !col.comment.is_empty() {
            let _ = write!(buf, " COMMENT '{}'", output_format(col.comment.as_bytes()));
        }
        if i + 1 != cols_slice.len() {
            need_add_comma = true;
        }
        if table_info.pk_is_handle && mysql::has_pri_key_flag(col.get_flag()) {
            pk_col = Some(col);
        }
    }

    if let Some(pk) = pk_col {
        buf.push_str(",\n");
        let _ = write!(
            buf,
            "  PRIMARY KEY ({})",
            escape_ident(&pk.name.o, sql_mode)
        );
        buf.push_str(" /*T![clustered_index] CLUSTERED */");
    }

    let indices_slice = table_info.indices.as_deref().unwrap_or(&[]);
    let mut public_indices: Vec<&tidb_model::IndexInfo> = indices_slice
        .iter()
        .filter(|idx| idx.state == StatePublic)
        .map(Arc::as_ref)
        .collect();
    // consider hypo-indexes (`pkg/executor/show.go:1233-1248`)
    if let (Some(hypo_map), Some(db)) = (hypo_indexes, db_name)
        && let Some(tbl_hypos) = hypo_map
            .get(&db.l)
            .and_then(|tbls| tbls.get(&table_info.name.l))
    {
        let mut hypo_list: Vec<&tidb_model::IndexInfo> = tbl_hypos.values().collect();
        hypo_list.sort_by(|a, b| a.name.o.cmp(&b.name.o));
        public_indices.extend(hypo_list);
    }
    if !public_indices.is_empty() {
        buf.push_str(",\n");
    }

    let all_cols = table_info.columns.as_deref().unwrap_or(&[]);
    for (i, idx_info) in public_indices.iter().enumerate() {
        if idx_info.primary {
            buf.push_str("  PRIMARY KEY ");
        } else if idx_info.unique {
            let _ = write!(
                buf,
                "  UNIQUE KEY {} ",
                escape_ident(&idx_info.name.o, sql_mode)
            );
        } else if idx_info.vector_info.is_some() {
            let _ = write!(
                buf,
                "  VECTOR INDEX {}",
                escape_ident(&idx_info.name.o, sql_mode)
            );
        } else {
            let _ = write!(buf, "  KEY {} ", escape_ident(&idx_info.name.o, sql_mode));
        }

        let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);
        let mut cols = Vec::with_capacity(idx_cols.len());
        for c in idx_cols {
            let is_hidden = all_cols
                .get(c.offset as usize)
                .is_some_and(|tbl_col| tbl_col.hidden);
            let col_info = if is_hidden {
                format!("({})", all_cols[c.offset as usize].generated_expr_string)
            } else {
                let mut s = escape_ident(&c.name.o, sql_mode);
                if c.length != UnspecifiedLength {
                    let _ = write!(s, "({})", c.length);
                }
                s
            };
            cols.push(col_info);
        }
        if let Some(ref vec_info) = idx_info.vector_info {
            let func_name = tidb_model::IndexableDistanceMetricToFnName
                .iter()
                .find(|(m, _)| *m == vec_info.distance_metric)
                .map(|(_, f)| *f)
                .unwrap_or_default();
            let _ = write!(
                buf,
                "(({}({})))",
                func_name.to_ascii_uppercase(),
                cols.join(",")
            );
        } else {
            let _ = write!(buf, "({})", cols.join(","));
        }
        if !idx_info.condition_expr_string.is_empty() {
            let _ = write!(buf, " WHERE {}", idx_info.condition_expr_string);
        }
        if idx_info.invisible {
            buf.push_str(" /*!80000 INVISIBLE */");
        }
        if !idx_info.comment.is_empty() {
            let _ = write!(
                buf,
                " COMMENT '{}'",
                output_format(idx_info.comment.as_bytes())
            );
        }
        if idx_info.tp == IndexTypeHypo {
            buf.push_str(" /* HYPO INDEX */");
        }
        if idx_info.primary {
            if table_info.has_clustered_index() {
                buf.push_str(" /*T![clustered_index] CLUSTERED */");
            } else {
                buf.push_str(" /*T![clustered_index] NONCLUSTERED */");
            }
        }
        if idx_info.global {
            buf.push_str(" /*T![global_index] GLOBAL */");
        }
        if i + 1 != public_indices.len() {
            buf.push_str(",\n");
        }
    }

    if let Some(fks) = table_info.foreign_keys.as_deref() {
        for fk in fks {
            let _ = write!(
                buf,
                ",\n  CONSTRAINT {} FOREIGN KEY ",
                escape_ident(&fk.name.o, sql_mode)
            );
            let fk_cols = fk.cols.as_deref().unwrap_or(&[]);
            let col_names: Vec<String> = fk_cols
                .iter()
                .map(|c| escape_ident(&c.o, sql_mode))
                .collect();
            let _ = write!(buf, "({})", col_names.join(","));
            if !fk.ref_schema.l.is_empty()
                && let Some(db) = db_name
                && fk.ref_schema.l != db.l
            {
                let _ = write!(
                    buf,
                    " REFERENCES {}.{} ",
                    escape_ident(&fk.ref_schema.o, sql_mode),
                    escape_ident(&fk.ref_table.o, sql_mode)
                );
            } else {
                let _ = write!(
                    buf,
                    " REFERENCES {} ",
                    escape_ident(&fk.ref_table.o, sql_mode)
                );
            }
            let ref_cols = fk.ref_cols.as_deref().unwrap_or(&[]);
            let ref_col_names: Vec<String> = ref_cols
                .iter()
                .map(|c| escape_ident(&c.o, sql_mode))
                .collect();
            let _ = write!(buf, "({})", ref_col_names.join(","));
            if ReferOptionType(fk.on_delete).0 != 0 {
                let _ = write!(
                    buf,
                    " ON DELETE {}",
                    ReferOptionType(fk.on_delete).to_string()
                );
            }
            if ReferOptionType(fk.on_update).0 != 0 {
                let _ = write!(
                    buf,
                    " ON UPDATE {}",
                    ReferOptionType(fk.on_update).to_string()
                );
            }
            if fk.version < FKVersion1 {
                buf.push_str(" /* FOREIGN KEY INVALID */");
            }
        }
    }

    let constraints_slice = table_info.constraints.as_deref().unwrap_or(&[]);
    let public_constraints: Vec<_> = constraints_slice
        .iter()
        .filter(|c| c.state == StatePublic)
        .collect();
    if !public_constraints.is_empty() {
        buf.push_str(",\n");
    }
    for (i, constr_info) in public_constraints.iter().enumerate() {
        let _ = write!(
            buf,
            "  CONSTRAINT {} CHECK (({}))",
            escape_ident(&constr_info.name.o, sql_mode),
            constr_info.expr_string
        );
        if !constr_info.enforced {
            buf.push_str(" /*!80016 NOT ENFORCED */");
        }
        if i + 1 != public_constraints.len() {
            buf.push_str(",\n");
        }
    }

    buf.push('\n');
    buf.push_str(") ENGINE=InnoDB");
    if tbl_collate.is_empty() || tbl_collate == "binary" {
        let _ = write!(buf, " DEFAULT CHARSET={tbl_charset}");
    } else {
        let _ = write!(buf, " DEFAULT CHARSET={tbl_charset} COLLATE={tbl_collate}");
    }

    if !table_info.compression.is_empty() {
        let _ = write!(buf, " COMPRESSION='{}'", table_info.compression);
    }

    if has_auto_inc_id && let Some(inc_alloc) = allocators.get(AutoIncrementType) {
        let auto_inc_id = inc_alloc.next_global_auto_id().await?;
        if auto_inc_id > 1 {
            let _ = write!(buf, " AUTO_INCREMENT={auto_inc_id}");
        }
    }

    if table_info.auto_id_cache != 0 {
        let _ = write!(
            buf,
            " /*T![auto_id_cache] AUTO_ID_CACHE={} */",
            table_info.auto_id_cache
        );
    }

    if let Some(rand_alloc) = allocators.get(AutoRandomType) {
        let auto_rand_id = rand_alloc.next_global_auto_id().await?;
        if auto_rand_id > 1 {
            let _ = write!(
                buf,
                " /*T![auto_rand_base] AUTO_RANDOM_BASE={auto_rand_id} */"
            );
        }
    }

    if table_info.shard_row_id_bits > 0 {
        let _ = write!(
            buf,
            " /*T! SHARD_ROW_ID_BITS={} ",
            table_info.shard_row_id_bits
        );
        if table_info.pre_split_regions > 0 {
            let _ = write!(buf, "PRE_SPLIT_REGIONS={} ", table_info.pre_split_regions);
        }
        buf.push_str("*/");
    }

    if table_info.auto_random_bits > 0 && table_info.pre_split_regions > 0 {
        let _ = write!(
            buf,
            " /*T! PRE_SPLIT_REGIONS={} */",
            table_info.pre_split_regions
        );
    }

    if !table_info.comment.is_empty() {
        let _ = write!(
            buf,
            " COMMENT='{}'",
            output_format(table_info.comment.as_bytes())
        );
    }

    if table_info.temp_table_type == TempTableGlobal {
        buf.push_str(" ON COMMIT DELETE ROWS");
    }

    if let Some(ref policy) = table_info.placement_policy_ref {
        let _ = write!(
            buf,
            " /*T![placement] PLACEMENT POLICY={} */",
            escape_ident(&policy.name.o, sql_mode)
        );
    }

    if table_info.table_cache_status_type == TableCacheStatusEnable {
        buf.push_str(" /* CACHED ON */");
    }

    if let Some(ref ttl) = table_info.ttl_info {
        let col_escaped = ttl.column_name.o.replace('`', "``");
        let unit_str = time_unit_from_isize(ttl.interval_time_unit).as_str();
        let _ = write!(
            buf,
            " /*T![ttl] TTL=`{col_escaped}` + INTERVAL {} {unit_str} */",
            ttl.interval_expr_str
        );
        let enable_str = if ttl.enable { "ON" } else { "OFF" };
        let _ = write!(buf, " /*T![ttl] TTL_ENABLE='{enable_str}' */");
        let job_interval = if ttl.job_interval.is_empty() {
            DefaultJobIntervalStr
        } else {
            &ttl.job_interval
        };
        let _ = write!(
            buf,
            " /*T![ttl] TTL_JOB_INTERVAL='{}' */",
            job_interval.replace('\'', "''")
        );
    }

    if let Some(ref affinity) = table_info.affinity {
        let _ = write!(buf, " /*T![affinity] AFFINITY='{}' */", affinity.level);
    }

    append_partition_info(table_info.partition.as_deref(), buf, sql_mode);
    Ok(())
}

/// ConstructResultOfShowCreateSequence constructs the result for show create sequence.
// go: ConstructResultOfShowCreateSequence L1 [M-CTX]
pub fn construct_result_of_show_create_sequence(
    sql_mode: SQLMode,
    table_info: &TableInfo,
    buf: &mut String,
) {
    let _ = write!(
        buf,
        "CREATE SEQUENCE {} ",
        escape_ident(&table_info.name.o, sql_mode)
    );
    let Some(ref seq) = table_info.sequence else {
        return;
    };
    let _ = write!(buf, "start with {} ", seq.start);
    let _ = write!(buf, "minvalue {} ", seq.min_value);
    let _ = write!(buf, "maxvalue {} ", seq.max_value);
    let _ = write!(buf, "increment by {} ", seq.increment);
    if seq.cache {
        let _ = write!(buf, "cache {} ", seq.cache_value);
    } else {
        buf.push_str("nocache ");
    }
    if seq.cycle {
        buf.push_str("cycle ");
    } else {
        buf.push_str("nocycle ");
    }
    buf.push_str("ENGINE=InnoDB");
    if !seq.comment.is_empty() {
        let _ = write!(buf, " COMMENT='{}'", output_format(seq.comment.as_bytes()));
    }
}

/// Formats `SHOW CREATE VIEW` / `SHOW CREATE TABLE` DDL text for a view.
// go: fetchShowCreateTable4View L1 [M-CTX]
pub fn fetch_show_create_table4_view(sql_mode: SQLMode, tb: &TableInfo, buf: &mut String) {
    let Some(ref view) = tb.view else {
        return;
    };
    let _ = write!(buf, "CREATE ALGORITHM={} ", view.algorithm.to_string());
    let (def_user, def_host) = match view.definer.as_deref() {
        Some(d) if d.auth_username.is_empty() || d.auth_hostname.is_empty() => {
            (d.username.as_str(), d.hostname.as_str())
        }
        Some(d) => (d.auth_username.as_str(), d.auth_hostname.as_str()),
        None => ("", ""),
    };
    let _ = write!(
        buf,
        "DEFINER={}@{} ",
        escape_ident(def_user, sql_mode),
        escape_ident(def_host, sql_mode)
    );
    let _ = write!(buf, "SQL SECURITY {} ", view.security.to_string());
    let _ = write!(buf, "VIEW {} (", escape_ident(&tb.name.o, sql_mode));
    if let Some(ref cols) = tb.columns {
        for (i, col) in cols.iter().enumerate() {
            buf.push_str(&escape_ident(&col.name.o, sql_mode));
            if i + 1 < cols.len() {
                buf.push_str(", ");
            }
        }
    }
    let _ = write!(buf, ") AS {}", view.select_stmt);
}

/// ConstructResultOfShowCreateDatabase constructs the result for show create database.
// go: ConstructResultOfShowCreateDatabase L1 [M-CTX]
pub fn construct_result_of_show_create_database(
    sql_mode: SQLMode,
    db_info: &DBInfo,
    if_not_exists: bool,
    buf: &mut String,
) -> Result<(), Error> {
    let if_not_exists_str = if if_not_exists { "IF NOT EXISTS " } else { "" };
    let _ = write!(
        buf,
        "CREATE DATABASE {}{}",
        if_not_exists_str,
        escape_ident(&db_info.name.o, sql_mode)
    );
    if !db_info.charset.is_empty() {
        let _ = write!(buf, " /*!40100 DEFAULT CHARACTER SET {} ", db_info.charset);
        let default_collate = gocharset::get_default_collation(&db_info.charset)?;
        if !db_info.collate.is_empty() && db_info.collate != default_collate {
            let _ = write!(buf, "COLLATE {} ", db_info.collate);
        }
        buf.push_str("*/");
    } else if !db_info.collate.is_empty() {
        let coll_info = collate::get_collation_by_name(&db_info.collate)?;
        let _ = write!(
            buf,
            " /*!40100 DEFAULT CHARACTER SET {} ",
            coll_info.charset_name
        );
        if !coll_info.is_default() {
            let _ = write!(buf, "COLLATE {} ", db_info.collate);
        }
        buf.push_str("*/");
    }
    if let Some(ref policy_ref) = db_info.placement_policy_ref {
        let _ = write!(
            buf,
            " /*T![placement] PLACEMENT POLICY={} */",
            escape_ident(&policy_ref.name.o, sql_mode)
        );
    }
    Ok(())
}

impl ShowExec {
    // go: ShowExec.fetchShowGrants L1 [M-CTX]
    fn fetch_show_grants(&mut self) -> Result<(), Error> {
        let Some(checker) = self.privilege_manager.as_ref().map(Arc::clone) else {
            return Err(errors::new("miss privilege checker"));
        };
        let (sess_auth_user, sess_auth_host) = self
            .session_user
            .as_ref()
            .map_or((String::new(), String::new()), |u| {
                (u.auth_username.clone(), u.auth_hostname.clone())
            });
        if self.user.as_ref().is_none_or(|u| u.current_user) {
            // Input is `SHOW GRANTS` with no user or `SHOW GRANTS FOR CURRENT_USER()`:
            // include active roles when no explicit USING clause was given.
            self.user = Some(UserIdentity {
                username: sess_auth_user,
                hostname: sess_auth_host,
                ..Default::default()
            });
            if self.roles.is_empty() {
                self.roles = self.active_roles.clone();
            }
        } else if let Some(target) = &self.user
            && (sess_auth_user != target.username || sess_auth_host != target.hostname)
            && !checker.request_verification(
                &self.active_roles,
                mysql::SystemDB,
                "",
                "",
                mysql::SelectPriv,
            )
        {
            return Err(ErrDBaccessDenied.gen_with_stack_by_args(go_args![
                sess_auth_user,
                sess_auth_host,
                mysql::SystemDB
            ]));
        }
        let target_user = self.user.as_ref().expect("set above").clone();
        for r in &mut self.roles {
            if r.hostname.is_empty() {
                r.hostname = "%".to_owned();
            }
            if !checker.find_edge(r, &target_user) {
                return Err(ErrRoleNotGranted
                    .gen_with_stack_by_args(go_args![r.to_string(), target_user.to_string()]));
            }
        }
        let gs = checker.show_grants(&target_user, &self.roles, self.sql_mode)?;
        for g in gs {
            self.append_row(&[ShowCell::Str(g)]);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_collate_of_known_and_unknown_charsets() {
        assert_eq!(get_default_collate("utf8"), "utf8_bin");
        assert_eq!(get_default_collate("latin1"), "latin1_bin");
        assert_eq!(get_default_collate("no_such_charset"), "utf8mb4_bin");
    }
}
