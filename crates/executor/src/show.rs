//! go-file: pkg/executor/show.go
//!
//! `ShowExec` and `SHOW CREATE {TABLE, VIEW, SEQUENCE, DATABASE}` helpers (`D12.12`,
//! `specs/D12.12-show/spec.md`).

#![allow(non_upper_case_globals)]

use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::dbterror::exeerrors::{ErrDBaccessDenied, ErrTableaccessDenied, ErrWrongObject};
use tidb_base::gofmt;
use tidb_base::mysql::SQLMode;
use tidb_base::util_format::output_format;
use tidb_base::{Error, errors, go_args, mysql};
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::autoid::{
    Allocators, AutoIncrementType, AutoRandomRangeBitsDefault, AutoRandomType,
    table_allocators_for_read,
};
use tidb_infoschema::error::ErrDatabaseNotExists;
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_infoschema::table::TableRef;
use tidb_infoschema::table::column::{get_col_default_value, optional_fsp};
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
use tidb_sessionctx::exprctx::ExprContextRef;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::collate;
use tidb_types::enum_type::Enum;
use tidb_types::etc::is_type_varchar;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;
use tidb_types::stringutil;
use tidb_types::time::{Duration, Time, ZeroDatetimeStr};
use tidb_types::vector::VectorFloat32;

use crate::exec::ExecCtx;
use crate::glue::InfoSchemaRef;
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

    /// Read-only session snapshot captured at build time (`N2`: executors do not hold `SessionContext`).
    pub expr_ctx: ExprContextRef,
    pub sql_mode: SQLMode,
    pub session_user: Option<UserIdentity>,
    pub active_roles: Vec<RoleIdentity>,
    pub privilege_manager: Option<PrivilegeManagerRef>,

    pub count_warnings_or_errors: bool,

    result: Option<Chunk>,
    cursor: usize,

    pub full: bool,
    pub if_not_exists: bool,
    pub global_scope: bool,
    pub extended: bool,

    pub import_job_id: Option<i64>,
    pub distribution_job_id: Option<i64>,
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
            expr_ctx,
            sql_mode,
            session_user,
            active_roles,
            privilege_manager,
            count_warnings_or_errors,
            result: None,
            cursor: 0,
            full,
            if_not_exists,
            global_scope,
            extended,
            import_job_id,
            distribution_job_id,
        }
    }

    // go: ShowExec.fetchAll L2 (unported ShowStmtType variants stop at ExecutorBuilder::build before Open)
    async fn fetch_all(&mut self) -> Result<(), Error> {
        match self.tp {
            ShowStmtType::CreateTable => self.fetch_show_create_table().await,
            ShowStmtType::CreateSequence => self.fetch_show_create_sequence().await,
            ShowStmtType::CreateView => self.fetch_show_create_view().await,
            ShowStmtType::CreateDatabase => self.fetch_show_create_database(),
            _ => Ok(()),
        }
    }

    // go: ShowExec.fetchShowCreateTable L1
    async fn fetch_show_create_table(&mut self) -> Result<(), Error> {
        let tb = self.get_table().await?;
        let table_info = tb.meta();
        let allocators = table_allocators_for_read(tb.as_ref());
        let mut buf = String::new();
        construct_result_of_show_create_table_with_db(
            &*self.expr_ctx,
            self.sql_mode,
            Some(&self.db_name),
            table_info,
            &allocators,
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
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.grow_and_reset(self.max_chunk_size().max(0) as usize);
        if self.result.is_none() {
            self.result = Some(exec::new_first_chunk(self));
            self.fetch_all().await?;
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

// go: constructResultOfShowCreateTable L2 (HypoIndexes live only on Go write sessions and are skipped by tools/ab)
pub async fn construct_result_of_show_create_table_with_db(
    expr_ctx: &dyn tidb_sessionctx::exprctx::BuildContext,
    sql_mode: SQLMode,
    db_name: Option<&CIStr>,
    table_info: &TableInfo,
    allocators: &Allocators,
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
    let public_indices: Vec<_> = indices_slice
        .iter()
        .filter(|idx| idx.state == StatePublic)
        .collect();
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
            let tbl_col = &all_cols[c.offset as usize];
            let col_info = if tbl_col.hidden {
                format!("({})", tbl_col.generated_expr_string)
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
