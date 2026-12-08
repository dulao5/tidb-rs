//! go-file: pkg/meta/autoid/memid.go
//!
//! In-memory auto-ID allocator for temporary tables (`TempTableGlobal` / `TempTableLocal`),
//! read-only slice (`SHOW1B`, `specs/D12.12-show/spec.md`).

use std::sync::Arc;

use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_model::TableInfo;

use super::{Allocator, AllocatorType, RowIDAllocType};

/// In-memory auto-ID allocator used for temporary tables (`pkg/meta/autoid/memid.go:52`).
pub struct InMemoryAllocator {
    base: i64,
    is_unsigned: bool,
    alloc_type: AllocatorType,
}

impl InMemoryAllocator {
    /// Rebase implements `autoid.Allocator` `Rebase` for initialization from `TableInfo.AutoIncID`.
    // go: inMemoryAllocator.Rebase L1
    pub fn rebase(&mut self, required_base: i64) {
        if self.is_unsigned {
            if (required_base as u64) > (self.base as u64) {
                self.base = required_base;
            }
        } else if required_base > self.base {
            self.base = required_base;
        }
    }
}

impl Allocator for InMemoryAllocator {
    // go: inMemoryAllocator.Base L1
    fn base(&self) -> i64 {
        self.base
    }

    // go: inMemoryAllocator.End L1
    fn end(&self) -> i64 {
        0
    }

    // go: inMemoryAllocator.GetType L1
    fn get_type(&self) -> AllocatorType {
        self.alloc_type
    }

    // go: inMemoryAllocator.NextGlobalAutoID L1
    fn next_global_auto_id(&self) -> BoxFuture<'_, Result<i64, Error>> {
        let next = if self.is_unsigned {
            (self.base as u64).wrapping_add(1) as i64
        } else {
            self.base.wrapping_add(1)
        };
        Box::pin(async move { Ok(next) })
    }

    // go: inMemoryAllocator.Transfer L1
    fn transfer(&self, _: i64, _: i64) -> Result<(), Error> {
        Ok(())
    }
}

/// NewAllocatorFromTempTblInfo creates an in-memory allocator from a temporary table info.
// go: NewAllocatorFromTempTblInfo L1
pub fn new_allocator_from_temp_tbl_info(tbl_info: &TableInfo) -> Option<Arc<dyn Allocator>> {
    let has_row_id = !tbl_info.pk_is_handle && !tbl_info.is_common_handle;
    let has_auto_inc_id = tbl_info.get_auto_increment_col_info().is_some();
    if !(has_row_id || has_auto_inc_id) {
        return None;
    }
    let mut alloc = InMemoryAllocator {
        base: 0,
        is_unsigned: tbl_info.is_auto_inc_col_unsigned(),
        alloc_type: RowIDAllocType,
    };
    if tbl_info.auto_inc_id > 1 {
        alloc.rebase(tbl_info.auto_inc_id - 1);
    }
    Some(Arc::new(alloc))
}
