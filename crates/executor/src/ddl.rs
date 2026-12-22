//! go-file: pkg/executor/ddl.go
//! go-file: pkg/ddl/executor.go
//! go-file: pkg/ddl/index.go
//!
//! Session-local hypothetical index DDL executor (`CREATE [UNIQUE] INDEX ... TYPE HYPO` and
//! `DROP HYPO INDEX [IF EXISTS]`). Cluster DDL remains out of scope for the read-only node.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::dbterror as ddl_terror;
use tidb_base::mysql::{self, SQLMode};
use tidb_base::{Error, errors, go_args};
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::error::{ErrDatabaseNotExists, ErrTableNotExists};
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_model::{
    ColumnInfo, GlobalIndexVersionV1, IndexColumn, IndexInfo, StatePublic, TableCacheStatusDisable,
    TableInfo,
};
use tidb_parser::ast::{IndexKeyType, IndexVisibility};
use tidb_parser::gocharset;
use tidb_parser::model::{CIStr, IndexTypeHypo};
use tidb_planner::core::common_plans::{
    CreateHypoIndexSpec, DDLStmt, DropHypoIndexSpec, HypoIndexPartSpec,
};
use tidb_types::etc::{is_string, is_type_blob, is_type_char, is_type_prefixable, is_type_varchar};
use tidb_types::field_type::{ErrorLength, UnspecifiedLength};

use crate::exec::{ExecCtx, Executor};
use crate::glue::{InfoSchemaRef, SessionContext};
use crate::internal::exec::executor::{BaseExecutor, BaseExecutorV2};

/// `MaxCommentLength` (`pkg/ddl/index.go:97`).
const MAX_COMMENT_LENGTH: usize = 1024;

/// `DDLExec` executes session-local hypothetical index DDL (`pkg/executor/ddl.go:54`).
// go: DDLExec L2 (supports session-only hypothetical index CreateIndex/DropIndex; cluster DDL stays out of scope)
pub struct DDLExec {
    pub base: BaseExecutor,
    pub stmt: DDLStmt,
    pub is: Option<InfoSchemaRef>,
    done: bool,
}

impl DDLExec {
    /// Constructs a [`DDLExec`].
    // glue: constructor from ExecutorBuilder::build_ddl
    pub fn new(base: BaseExecutor, stmt: DDLStmt, is: Option<InfoSchemaRef>) -> DDLExec {
        DDLExec {
            base,
            stmt,
            is,
            done: false,
        }
    }

    /// `DDLExec.Next` (`pkg/executor/ddl.go:93`): executes session-local hypothetical index DDL
    /// on the first call with mutable session context, then returns empty.
    // go: DDLExec.Next L2 (executes session-only CreateIndex/DropIndex for hypothetical indexes; does not submit cluster DDL jobs)
    pub async fn next_with_sctx(
        &mut self,
        sctx: &mut dyn SessionContext,
        _ctx: &ExecCtx,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;

        // Go `pkg/executor/ddl.go:142`: commit any active txn and enter a new optimistic txn
        // before running the DDL statement so both succeeding and failing DDL end the prior txn.
        sctx.new_txn_in_stmt().await?;

        let stmt = self.stmt.clone();
        let is = self.is.clone();
        match stmt {
            DDLStmt::CreateHypoIndex(spec) => execute_create_hypo_index(is, sctx, &spec).await?,
            DDLStmt::DropHypoIndex(spec) => execute_drop_hypo_index(is, sctx, &spec).await?,
        }
        // Go `pkg/executor/ddl.go:237-238`: DDL forces end of in-txn status.
        sctx.get_session_vars_mut().set_in_txn(false);
        Ok(())
    }
}

// go: pkg/ddl/executor.go createIndex L2 (session-only IndexTypeHypo path)
async fn execute_create_hypo_index(
    is: Option<InfoSchemaRef>,
    sctx: &mut dyn SessionContext,
    spec: &CreateHypoIndexSpec,
) -> Result<(), Error> {
    if matches!(
        spec.key_type,
        IndexKeyType::FullText | IndexKeyType::Spatial
    ) {
        return Err(ddl_terror::ErrUnsupportedIndexType
            .gen_with_stack("FULLTEXT and SPATIAL index is not supported", Vec::new()));
    }
    if spec.key_type == IndexKeyType::Vector {
        return Err(
            ddl_terror::ErrUnsupportedAddVectorIndex.fast_gen_by_args(go_args![
                "Only support vector index with HNSW type, but it's non-vector index"
            ]),
        );
    }
    let unique = spec.key_type == IndexKeyType::Unique;

    let is = is
        .or_else(|| sctx.get_domain_info_schema())
        .or_else(|| sctx.get_info_schema())
        .ok_or_else(|| {
            ErrDatabaseNotExists.gen_with_stack_by_args(go_args![spec.schema.o.clone()])
        })?;
    if is.schema_by_name(&spec.schema).is_none() {
        return Err(ErrDatabaseNotExists.gen_with_stack_by_args(go_args![spec.schema.o.clone()]));
    }
    let tbl = is
        .table_by_name(Ctx::background(), &spec.schema, &spec.table)
        .await
        .map_err(|err| {
            if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) {
                err
            } else {
                ErrTableNotExists
                    .gen_with_stack_by_args(go_args![spec.schema.o.clone(), spec.table.o.clone()])
            }
        })?;
    let tbl_info = tbl.meta();

    if tbl_info.table_cache_status_type != TableCacheStatusDisable {
        return Err(ddl_terror::ErrOptOnCacheTable.gen_with_stack_by_args(go_args!["Create Index"]));
    }

    // `checkIndexNameAndColumns` (`pkg/ddl/executor.go:4749-4794`).
    if let Some(existing) = tbl_info.find_index_by_name(&spec.index_name.l) {
        let err = if existing.state != StatePublic {
            ddl_terror::ErrDupKeyName.gen_with_stack(
                "index already exist %s; a background job is trying to add the same index, please check by `ADMIN SHOW DDL JOBS`",
                go_args![spec.index_name.o.clone()],
            )
        } else {
            ddl_terror::ErrDupKeyName.gen_with_stack_by_args(go_args![spec.index_name.o.clone()])
        };
        if spec.if_not_exists {
            sctx.get_session_vars().stmt_ctx().append_note(err);
            return Ok(());
        }
        return Err(err);
    }
    check_too_long_index(&spec.index_name)?;

    if spec.parts.iter().any(|p| p.has_expr) {
        return Err(tidb_base::dbterror::ErrNotSupportedYet
            .gen_with_stack_by_args(go_args!["expression index on hypothetical index"]));
    }
    if spec.option.has_condition {
        return Err(tidb_base::dbterror::ErrNotSupportedYet
            .gen_with_stack_by_args(go_args!["partial index condition on hypothetical index"]));
    }

    let sql_mode = SQLMode(sctx.get_session_vars().sql_mode);
    let all_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
    let (index_columns, mv_index) = build_index_columns(sctx, sql_mode, all_cols, &spec.parts)?;

    check_create_global_index(
        tbl_info,
        &spec.index_name.o,
        &index_columns,
        unique,
        spec.option.global,
    )?;

    let mut comment = spec.option.comment.clone();
    validate_comment_length(sctx, sql_mode, &spec.index_name.o, &mut comment)?;

    let mut index_info = IndexInfo {
        id: 0,
        name: spec.index_name.clone(),
        table: tbl_info.name.clone(),
        columns: Some(index_columns),
        state: StatePublic,
        primary: false,
        unique,
        tp: IndexTypeHypo,
        comment,
        invisible: spec.option.visibility == IndexVisibility::Invisible,
        global: spec.option.global,
        mv_index,
        ..Default::default()
    };
    set_global_index_version(tbl_info, &mut index_info);

    add_hypo_index_into_ctx(sctx, &spec.schema, &spec.table, index_info)
}

// go: pkg/ddl/executor.go DropIndex L2 (session-only IsHypo path)
async fn execute_drop_hypo_index(
    is: Option<InfoSchemaRef>,
    sctx: &mut dyn SessionContext,
    spec: &DropHypoIndexSpec,
) -> Result<(), Error> {
    let is = is
        .or_else(|| sctx.get_domain_info_schema())
        .or_else(|| sctx.get_info_schema());
    let Some(is) = is else {
        if spec.if_exists {
            return Ok(());
        }
        return Err(ErrDatabaseNotExists.gen_with_stack_by_args(go_args![spec.schema.o.clone()]));
    };
    if is.schema_by_name(&spec.schema).is_none() {
        if spec.if_exists {
            return Ok(());
        }
        return Err(ErrDatabaseNotExists.gen_with_stack_by_args(go_args![spec.schema.o.clone()]));
    }
    let tbl = match is
        .table_by_name(Ctx::background(), &spec.schema, &spec.table)
        .await
    {
        Ok(t) => t,
        Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
            return Err(err);
        }
        Err(_) => {
            if spec.if_exists {
                return Ok(());
            }
            return Err(ErrTableNotExists
                .gen_with_stack_by_args(go_args![spec.schema.o.clone(), spec.table.o.clone()]));
        }
    };
    if tbl.meta().table_cache_status_type != TableCacheStatusDisable {
        return Err(ddl_terror::ErrOptOnCacheTable.gen_with_stack_by_args(go_args!["Drop Index"]));
    }

    drop_hypo_index_from_ctx(
        sctx,
        &spec.schema,
        &spec.table,
        &spec.index_name,
        spec.if_exists,
    )
}

#[async_trait]
impl Executor for DDLExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.DDLExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    // glue: M-IFACE (type assertion to *DDLExec)
    fn as_ddl_mut(&mut self) -> Option<&mut DDLExec> {
        Some(self)
    }

    // glue: Executor::next fallback for session-less DDLExec
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        self.done = true;
        Err(errors::new("DDLExec statement requires SessionContext"))
    }
}

/// `addHypoIndexIntoCtx` (`pkg/ddl/executor.go:4903-4922`): adds a hypothetical index to the
/// session's `SessionVars.hypo_indexes`, rejecting duplicate names within `(schema, table)`.
// go: pkg/ddl/executor.go executor.addHypoIndexIntoCtx L1
fn add_hypo_index_into_ctx(
    sctx: &mut dyn SessionContext,
    schema_name: &CIStr,
    table_name: &CIStr,
    index_info: IndexInfo,
) -> Result<(), Error> {
    let vars = sctx.get_session_vars_mut();
    let index_l = index_info.name.l.clone();
    let hypo = vars.hypo_indexes.get_or_insert_with(HashMap::new);
    let tbl_map = hypo
        .entry(schema_name.l.clone())
        .or_default()
        .entry(table_name.l.clone())
        .or_default();
    if tbl_map.contains_key(&index_l) {
        return Err(errors::new(format!("conflict hypo index name {index_l}")));
    }
    tbl_map.insert(index_l, index_info);
    Ok(())
}

/// `dropHypoIndexFromCtx` (`pkg/ddl/executor.go:5388-5401`): removes a hypothetical index from
/// `SessionVars.hypo_indexes`, returning `ErrCantDropFieldOrKey` if absent and `!if_exists`.
// go: pkg/ddl/executor.go executor.dropHypoIndexFromCtx L1
fn drop_hypo_index_from_ctx(
    sctx: &mut dyn SessionContext,
    schema: &CIStr,
    table: &CIStr,
    index: &CIStr,
    if_exists: bool,
) -> Result<(), Error> {
    let vars = sctx.get_session_vars_mut();
    if let Some(tbl_map) = vars
        .hypo_indexes
        .as_mut()
        .and_then(|dbs| dbs.get_mut(&schema.l))
        .and_then(|tbls| tbls.get_mut(&table.l))
        && tbl_map.remove(&index.l).is_some()
    {
        return Ok(());
    }
    if !if_exists {
        return Err(ddl_terror::ErrCantDropFieldOrKey
            .gen_with_stack("index %s doesn't exist", go_args![index.o.clone()]));
    }
    Ok(())
}

/// `checkTooLongIndex` (`pkg/ddl/executor.go:860-865`).
// go: pkg/ddl/executor.go checkTooLongIndex L1
fn check_too_long_index(index: &CIStr) -> Result<(), Error> {
    if index.l.chars().count() > mysql::MaxIndexIdentifierLen as usize {
        return Err(ddl_terror::ErrTooLongIdent.gen_with_stack_by_args(go_args![index.o.clone()]));
    }
    Ok(())
}

/// `validateCommentLength` (`pkg/ddl/executor.go:5501-5526`) for index comments.
// go: pkg/ddl/executor.go validateCommentLength L2 (index comment arm)
fn validate_comment_length(
    sctx: &dyn SessionContext,
    sql_mode: SQLMode,
    name: &str,
    comment: &mut String,
) -> Result<(), Error> {
    if comment.len() > MAX_COMMENT_LENGTH {
        let err = ddl_terror::ErrTooLongIndexComment
            .gen_with_stack_by_args(go_args![name.to_owned(), MAX_COMMENT_LENGTH as i64]);
        if sql_mode.has_strict_mode() {
            return Err(err);
        }
        sctx.get_session_vars().stmt_ctx().append_warning(err);
        let mut end = MAX_COMMENT_LENGTH;
        while end > 0 && !comment.is_char_boundary(end) {
            end -= 1;
        }
        comment.truncate(end);
    }
    Ok(())
}

/// `buildIndexColumns` (`pkg/ddl/index.go:110-175`) for non-vector hypothetical indexes.
// go: pkg/ddl/index.go buildIndexColumns L1
fn build_index_columns(
    sctx: &dyn SessionContext,
    sql_mode: SQLMode,
    columns: &[Arc<ColumnInfo>],
    parts: &[HypoIndexPartSpec],
) -> Result<(Vec<IndexColumn>, bool), Error> {
    let mut idx_parts = Vec::with_capacity(parts.len());
    let mut mv_index = false;
    let max_index_length = tidb_base::config::get_global_config().max_index_length;
    let mut sum_length: isize = 0;

    for ip in parts {
        let col_name = ip.col_name.as_deref().unwrap_or("");
        let col_lower = col_name.to_ascii_lowercase();
        let Some(col) = columns.iter().find(|c| c.name.l == col_lower) else {
            return Err(ddl_terror::ErrKeyColumnDoesNotExits
                .gen_with_stack("column does not exist: %s", go_args![col_name.to_owned()]));
        };

        check_index_column(col, ip.length as isize, !sql_mode.has_strict_mode())?;
        if col.field_type.is_array() {
            if mv_index {
                return Err(
                    tidb_base::dbterror::ErrNotSupportedYet.gen_with_stack_by_args(go_args![
                        "more than one multi-valued key part per index"
                    ]),
                );
            }
            mv_index = true;
        }

        let mut index_col_len = ip.length as isize;
        if index_col_len != UnspecifiedLength
            && is_type_char(col.field_type.get_type())
            && index_col_len == col.field_type.get_flen()
        {
            index_col_len = UnspecifiedLength;
        }
        let col_bytes = get_index_column_length(col, index_col_len)?;
        sum_length += col_bytes;

        if sum_length > max_index_length {
            if sql_mode.has_strict_mode()
                || mysql::has_uni_key_flag(col.field_type.get_flag())
                || parts.len() > 1
            {
                return Err(ddl_terror::ErrTooLongKey
                    .gen_with_stack_by_args(go_args![sum_length as i64, max_index_length as i64]));
            }
            let col_len_per_unit = get_index_column_length(col, 1)?;
            if col_len_per_unit > 0 {
                index_col_len = max_index_length / col_len_per_unit;
            }
            sctx.get_session_vars().stmt_ctx().append_warning(
                ddl_terror::ErrTooLongKey
                    .fast_gen_by_args(go_args![sum_length as i64, max_index_length as i64]),
            );
        }

        idx_parts.push(IndexColumn {
            name: col.name.clone(),
            offset: col.offset,
            length: index_col_len,
            use_changing_type: false,
        });
    }

    Ok((idx_parts, mv_index))
}

/// `checkIndexColumn` (`pkg/ddl/index.go:225-296`).
// go: pkg/ddl/index.go checkIndexColumn L1
fn check_index_column(
    col: &ColumnInfo,
    mut index_column_len: isize,
    suppress_too_long_key_err: bool,
) -> Result<(), Error> {
    let tp = col.field_type.get_type();
    if col.field_type.get_flen() == 0 && (is_type_char(tp) || is_type_varchar(tp)) {
        if col.hidden {
            return Err(ddl_terror::ErrWrongKeyColumnFunctionalIndex
                .gen_with_stack_by_args(go_args![col.generated_expr_string.clone()]));
        }
        return Err(
            ddl_terror::ErrWrongKeyColumn.gen_with_stack_by_args(go_args![col.name.o.clone()])
        );
    }
    if tp == mysql::TypeJSON && !col.field_type.is_array() {
        if col.hidden {
            return Err(ddl_terror::ErrFunctionalIndexOnJSONOrGeometryFunction.clone());
        }
        return Err(
            ddl_terror::ErrJSONUsedAsKey.gen_with_stack_by_args(go_args![col.name.o.clone()])
        );
    }
    if tp == mysql::TypeTiDBVectorFloat32 {
        if col.hidden {
            return Err(errors::new(
                "Cannot create an expression index on a function that returns a VECTOR value",
            ));
        }
        return Err(
            ddl_terror::ErrUnsupportedAddVectorIndex.fast_gen_by_args(go_args![
                "unsupported adding a general index on a vector column"
            ]),
        );
    }
    if is_type_blob(tp) {
        if index_column_len == UnspecifiedLength {
            if col.hidden {
                return Err(ddl_terror::ErrFunctionalIndexOnBlob.clone());
            }
            return Err(ddl_terror::ErrBlobKeyWithoutLength
                .gen_with_stack_by_args(go_args![col.name.o.clone()]));
        }
        if index_column_len == ErrorLength {
            return Err(
                ddl_terror::ErrKeyPart0.gen_with_stack_by_args(go_args![col.name.o.clone()])
            );
        }
    }
    if index_column_len != UnspecifiedLength && !is_type_prefixable(tp) {
        return Err(ddl_terror::ErrIncorrectPrefixKey.clone());
    }
    if index_column_len != UnspecifiedLength && is_type_char(tp) {
        if col.field_type.get_flen() < index_column_len {
            return Err(ddl_terror::ErrIncorrectPrefixKey.clone());
        }
        if index_column_len == ErrorLength {
            return Err(
                ddl_terror::ErrKeyPart0.gen_with_stack_by_args(go_args![col.name.o.clone()])
            );
        }
    }
    if is_string(tp) {
        let cs_name = col.field_type.get_charset();
        let maxlen =
            if cs_name.is_empty() {
                4
            } else {
                let (desc, err) = gocharset::get_charset_info(cs_name);
                if err.is_err() {
                    return Err(ddl_terror::ErrUnsupportedCharset.gen_with_stack_by_args(
                        go_args![cs_name.to_owned(), col.field_type.get_collate().to_owned()],
                    ));
                }
                desc.map_or(4, |d| d.maxlen)
            };
        index_column_len *= maxlen;
    }
    let max_index_length = tidb_base::config::get_global_config().max_index_length;
    if index_column_len > max_index_length && !suppress_too_long_key_err {
        return Err(ddl_terror::ErrTooLongKey
            .gen_with_stack_by_args(go_args![index_column_len as i64, max_index_length as i64]));
    }
    Ok(())
}

/// `getIndexColumnLength` (`pkg/ddl/index.go:299-336`).
// go: pkg/ddl/index.go getIndexColumnLength L1
fn get_index_column_length(col: &ColumnInfo, col_len: isize) -> Result<isize, Error> {
    let mut length = UnspecifiedLength;
    if col_len != UnspecifiedLength {
        length = col_len;
    } else if col.field_type.get_flen() != UnspecifiedLength {
        length = col.field_type.get_flen();
    }

    let tp = col.field_type.get_type();
    match tp {
        mysql::TypeTiDBVectorFloat32 => Ok(1),
        mysql::TypeBit => Ok((length + 7) >> 3),
        mysql::TypeVarchar
        | mysql::TypeString
        | mysql::TypeVarString
        | mysql::TypeTinyBlob
        | mysql::TypeMediumBlob
        | mysql::TypeBlob
        | mysql::TypeLongBlob => {
            let cs_name = col.field_type.get_charset();
            let maxlen = if cs_name.is_empty() {
                4
            } else {
                let (desc, err) = gocharset::get_charset_info(cs_name);
                if err.is_err() {
                    return Err(ddl_terror::ErrUnsupportedCharset.gen_with_stack_by_args(
                        go_args![cs_name.to_owned(), col.field_type.get_collate().to_owned()],
                    ));
                }
                desc.map_or(4, |d| d.maxlen)
            };
            Ok(maxlen * length)
        }
        mysql::TypeTiny
        | mysql::TypeInt24
        | mysql::TypeLong
        | mysql::TypeLonglong
        | mysql::TypeDouble
        | mysql::TypeShort
        | mysql::TypeYear
        | mysql::TypeDate
        | mysql::TypeDuration
        | mysql::TypeDatetime
        | mysql::TypeTimestamp => Ok(mysql::DefaultLengthOfMysqlTypes
            .get(&tp)
            .copied()
            .unwrap_or(length)),
        mysql::TypeFloat => {
            let key = if length <= mysql::MaxFloatPrecisionLength {
                mysql::TypeFloat
            } else {
                mysql::TypeDouble
            };
            Ok(mysql::DefaultLengthOfMysqlTypes
                .get(&key)
                .copied()
                .unwrap_or(length))
        }
        mysql::TypeNewDecimal => Ok((length / 9 * 4) + ((length % 9) + 1) / 2),
        _ => Ok(length),
    }
}

/// `checkCreateGlobalIndex` (`pkg/ddl/executor.go:4632-4651`).
// go: pkg/ddl/executor.go checkCreateGlobalIndex L2 (partition key column check for non-global unique index on partitioned tables)
fn check_create_global_index(
    tbl_info: &TableInfo,
    index_name: &str,
    index_columns: &[IndexColumn],
    is_unique: bool,
    is_global: bool,
) -> Result<(), Error> {
    let pi = tbl_info.get_partition_info();
    if is_global && pi.is_none() {
        return Err(ddl_terror::ErrGeneralUnsupportedDDL
            .gen_with_stack_by_args(go_args!["Global Index on non-partitioned table"]));
    }
    if is_unique
        && let Some(pi) = pi
        && !is_global
    {
        // For RANGE/LIST/KEY COLUMNS partitioned tables, verify every partition column is
        // covered by the unique index when GLOBAL is not specified.
        let all_covered = pi.columns.as_deref().unwrap_or(&[]).iter().all(|pcol| {
            index_columns
                .iter()
                .any(|ic| ic.name.l == pcol.l && ic.length == UnspecifiedLength)
        });
        if !all_covered {
            return Err(ddl_terror::ErrGlobalIndexNotExplicitlySet
                .gen_with_stack_by_args(go_args![index_name.to_owned()]));
        }
    }
    Ok(())
}

/// `setGlobalIndexVersion` (`pkg/ddl/index.go:347-366`).
// go: pkg/ddl/index.go setGlobalIndexVersion L1
fn set_global_index_version(tbl_info: &TableInfo, idx_info: &mut IndexInfo) {
    idx_info.global_index_version = 0;
    if idx_info.global && !tbl_info.has_clustered_index() {
        let mut need_partition_in_key = !idx_info.unique;
        if !need_partition_in_key {
            let cols = tbl_info.columns.as_deref().unwrap_or(&[]);
            need_partition_in_key = idx_info.columns.as_deref().unwrap_or(&[]).iter().any(|ic| {
                cols.get(ic.offset as usize)
                    .is_some_and(|c| !mysql::has_not_null_flag(c.field_type.get_flag()))
            });
        }
        if need_partition_in_key {
            idx_info.global_index_version = GlobalIndexVersionV1;
        }
    }
}
