//! go-file: pkg/meta/autoid/autoid_service.go
//!
//! `AUTO_ID_CACHE = 1` single-point allocator stand-in (`SHOW1B`, `specs/D12.12-show/spec.md`).
//! In Go TiDB, `singlePointAlloc` communicates over gRPC with the cluster's `autoid_service`
//! leader, which persists 4000-ID batch upper bounds in TiKV and serves IDs from leader memory
//! (so raw TiKV `IncrementID` is ahead of the next unallocated ID). Until the `autoid_service`
//! gRPC client (`ClientDiscover`) is ported, `check_read_supported` / `NextGlobalAutoID` return
//! an explicit `blocked-by:D06.2` boundary error (invoked at executor build time before `open`)
//! rather than reading an inaccurate TiKV counter.

use futures::future::BoxFuture;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked;

use super::{Allocator, AllocatorType, AutoIncrementType};

/// `singlePointAlloc` stand-in for `AUTO_ID_CACHE = 1` tables (`pkg/meta/autoid/autoid_service.go:59`).
pub struct SinglePointAlloc {
    ids: Mutex<(i64, i64)>,
    #[allow(dead_code)]
    is_unsigned: bool,
}

impl SinglePointAlloc {
    // glue: field constructor called by autoid::new_single_point_alloc
    pub(crate) fn new(db_id: i64, tbl_id: i64, is_unsigned: bool) -> Self {
        Self {
            ids: Mutex::new((db_id, tbl_id)),
            is_unsigned,
        }
    }
}

impl Allocator for SinglePointAlloc {
    // go: singlePointAlloc.Base L1
    fn base(&self) -> i64 {
        0
    }

    // go: singlePointAlloc.End L1
    fn end(&self) -> i64 {
        0
    }

    // go: singlePointAlloc.GetType L1
    fn get_type(&self) -> AllocatorType {
        AutoIncrementType
    }

    // glue: build-time + runtime stub, blocked-by:D06.2 (singlePointAlloc.NextGlobalAutoID via autoid_service gRPC)
    fn check_read_supported(&self) -> Result<(), Error> {
        Err(blocked(
            "D06.2",
            "singlePointAlloc.NextGlobalAutoID (AUTO_ID_CACHE=1 autoid_service client)",
        ))
    }

    // glue: delegates to SinglePointAlloc::check_read_supported
    fn next_global_auto_id(&self) -> BoxFuture<'_, Result<i64, Error>> {
        let res = self.check_read_supported();
        Box::pin(async move {
            res?;
            unreachable!("SinglePointAlloc::check_read_supported always returns Err")
        })
    }

    // go: singlePointAlloc.Transfer L2 (read-only node: KV CopyTo runs on Go TiDB DDL owner, X)
    fn transfer(&self, database_id: i64, table_id: i64) -> Result<(), Error> {
        let mut ids = self.ids.lock();
        if ids.0 == database_id && ids.1 == table_id {
            return Ok(());
        }
        *ids = (database_id, table_id);
        Ok(())
    }
}
