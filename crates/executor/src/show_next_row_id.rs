//! go-file: pkg/executor/show_next_row_id.go
//!
//! `ShowNextRowIDExec` (`SHOW TABLE <tbl> NEXT_ROW_ID`, `D12.12`,
//! `specs/D12.12-show/spec.md`).

#![allow(non_upper_case_globals)]

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_infoschema::autoid::{
    AutoIncrementType, AutoRandomType, RowIDAllocType, SequenceType, err_invalid_allocator_type,
    table_allocators_for_read,
};
use tidb_infoschema::infoschema_v2::Ctx as IsCtx;
use tidb_model::ExtraHandleName;
use tidb_parser::model::CIStr;

use crate::exec::ExecCtx;
use crate::glue::InfoSchemaRef;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// Build-time preflight check invoked by `ExecutorBuilder::build_show_next_row_id` before
/// `Executor::open` so an `AUTO_ID_CACHE = 1` `SinglePointAlloc` fails before `open` and allows
/// `--new-stack=fallback` to restore `StmtCheckpoint` cleanly.
// glue: pre-open build-time preflight for ShowNextRowID
pub(crate) fn check_show_next_row_id_supported(
    tbl: &dyn tidb_infoschema::table::Table,
) -> Result<(), Error> {
    let allocators = table_allocators_for_read(tbl);
    for alloc in &allocators.allocs {
        alloc.check_read_supported()?;
    }
    Ok(())
}

/// ShowNextRowIDExec represents a show the next row ID executor.
pub struct ShowNextRowIDExec {
    pub base: BaseExecutorV2,
    pub tbl_schema: CIStr,
    pub tbl_name: CIStr,
    pub is: Option<InfoSchemaRef>,
    done: bool,
}

impl ShowNextRowIDExec {
    // glue: Go composite literal &ShowNextRowIDExec{...}
    pub fn new(
        base: BaseExecutorV2,
        tbl_schema: CIStr,
        tbl_name: CIStr,
        is: Option<InfoSchemaRef>,
    ) -> ShowNextRowIDExec {
        ShowNextRowIDExec {
            base,
            tbl_schema,
            tbl_name,
            is,
            done: false,
        }
    }
}

#[async_trait]
impl Executor for ShowNextRowIDExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShowNextRowIDExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Next implements the Executor Next interface.
    // go: ShowNextRowIDExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.done {
            return Ok(());
        }
        let Some(ref is) = self.is else {
            return Err(
                tidb_infoschema::error::ErrTableNotExists.gen_with_stack_by_args(
                    tidb_base::go_args![self.tbl_schema.o.clone(), self.tbl_name.o.clone()],
                ),
            );
        };
        let tbl = is
            .table_by_name(IsCtx::background(), &self.tbl_schema, &self.tbl_name)
            .await?;
        let tbl_meta = tbl.meta();

        let allocators = table_allocators_for_read(tbl.as_ref());
        for alloc in &allocators.allocs {
            let next_global_id = alloc.next_global_auto_id().await?;

            let (col_name, id_type) = match alloc.get_type() {
                RowIDAllocType => {
                    let col_name = if tbl_meta.pk_is_handle {
                        tbl_meta
                            .get_auto_increment_col_info()
                            .map(|c| c.name.o.clone())
                            .unwrap_or_default()
                    } else {
                        ExtraHandleName.o.clone()
                    };
                    (col_name, "_TIDB_ROWID")
                }
                AutoIncrementType => {
                    let col_name = if tbl_meta.pk_is_handle {
                        tbl_meta
                            .get_auto_increment_col_info()
                            .map(|c| c.name.o.clone())
                            .unwrap_or_default()
                    } else {
                        ExtraHandleName.o.clone()
                    };
                    (col_name, "AUTO_INCREMENT")
                }
                AutoRandomType => (tbl_meta.get_pk_name().o, "AUTO_RANDOM"),
                SequenceType => (String::new(), "SEQUENCE"),
                _ => return Err(err_invalid_allocator_type()),
            };

            req.append_string(0, self.tbl_schema.o.as_bytes());
            req.append_string(1, self.tbl_name.o.as_bytes());
            req.append_string(2, col_name.as_bytes());
            req.append_int64(3, next_global_id);
            req.append_string(4, id_type.as_bytes());
        }

        self.done = true;
        Ok(())
    }
}
