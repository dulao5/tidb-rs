//! go-file: pkg/executor/show.go
//!
//! `ShowExec` and `SHOW CREATE {VIEW, SEQUENCE, DATABASE}` helpers (`D12.12`,
//! `specs/D12.12-show/spec.md`).

use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::dbterror::exeerrors::{ErrDBaccessDenied, ErrTableaccessDenied, ErrWrongObject};
use tidb_base::mysql::SQLMode;
use tidb_base::{Error, errors, go_args, mysql};
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::error::ErrDatabaseNotExists;
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_infoschema::table::TableRef;
use tidb_model::{DBInfo, TableInfo};
use tidb_parser::ast::ShowStmtType;
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::gocharset;
use tidb_parser::model::CIStr;
use tidb_parser::types::output_format;
use tidb_planner::core::resolve::TableNameW;
use tidb_planner::core::show_predicate_extractor::ShowBaseExtractor;
use tidb_privilege::PrivilegeManagerRef;
use tidb_types::collate;
use tidb_types::enum_type::Enum;
use tidb_types::etc::is_type_varchar;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;
use tidb_types::stringutil;
use tidb_types::time::{Duration, Time};
use tidb_types::vector::VectorFloat32;

use crate::exec::ExecCtx;
use crate::glue::InfoSchemaRef;
use crate::internal::exec::executor::{self as exec, BaseExecutorV2, Executor};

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
            ShowStmtType::CreateSequence => self.fetch_show_create_sequence().await,
            ShowStmtType::CreateView => self.fetch_show_create_view().await,
            ShowStmtType::CreateDatabase => self.fetch_show_create_database(),
            _ => Ok(()),
        }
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
