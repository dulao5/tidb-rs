//! go-file: pkg/meta/autoid/autoid.go
//!
//! Block D06.2 part 2 (read-only auto-ID allocator slice for `SHOW CREATE TABLE` and
//! `SHOW TABLE ... NEXT_ROW_ID`, `SHOW1B`, `specs/D12.12-show/spec.md`):
//! - system schema ID constants and [`is_mem_schema_id`];
//! - [`Allocator`], [`Allocators`], [`StoreAllocator`] (`allocator`), [`new_allocator`],
//!   [`new_sequence_allocator`], [`new_allocators`], and [`new_allocators_from_tbl_info`];
//! - [`memid::InMemoryAllocator`] / [`memid::new_allocator_from_temp_tbl_info`] for
//!   `TempTableGlobal` (`pkg/meta/autoid/memid.go`);
//! - [`autoid_service::SinglePointAlloc`] (`AUTO_ID_CACHE = 1`, read-only `N = 0` peek via
//!   [`autoid_service::ClientDiscover`] against the cluster's Go `autoid_service` leader).

#![allow(non_upper_case_globals)]

pub mod autoid_service;
pub mod memid;

use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::dbterror::ClassAutoid;
use tidb_base::errno;
use tidb_kv::context::{Context, with_internal_source_type};
use tidb_kv::kv::Storage;
use tidb_kv::option::InternalTxnMeta;
use tidb_kv::txn::run_in_new_txn;
use tidb_model::{SequenceInfo, TableInfo, TableInfoVersion5, TempTableGlobal};

use crate::meta::{self, AutoIDAccessor, Mutator};
use crate::table::Table;

pub use autoid_service::{
    AUTO_ID_LEADER_PATH, AutoIDLeaderDiscover, AutoIDRequest, AutoIDResponse, AutoIDRpcClient,
    AutoIDRpcDialer, AutoIDRpcError, Backoffer, ClientDiscover,
    DEFAULT_NEXT_GLOBAL_AUTO_ID_TIMEOUT, NULLSPACE_ID, SinglePointAlloc, new_client_discover,
};
pub use memid::{InMemoryAllocator, new_allocator_from_temp_tbl_info};

/// SystemSchemaIDFlag is the system schema/table id flag, uses the highest bit position as
/// system schema ID flag, it's exports for test.
pub const SystemSchemaIDFlag: i64 = 1 << 62;
/// InformationSchemaDBID is the information_schema schema id, it's exports for test.
pub const InformationSchemaDBID: i64 = SystemSchemaIDFlag | 1;
/// PerformanceSchemaDBID is the performance_schema schema id, it's exports for test.
pub const PerformanceSchemaDBID: i64 = SystemSchemaIDFlag | 10000;
/// MetricSchemaDBID is the metrics_schema schema id, it's exported for test.
pub const MetricSchemaDBID: i64 = SystemSchemaIDFlag | 20000;

/// RowIDBitLength is the bit number of a row id in TiDB.
pub const RowIDBitLength: i64 = 64;
/// AutoRandomShardBitsDefault is the default number of shard bits.
pub const AutoRandomShardBitsDefault: i64 = 5;
/// AutoRandomRangeBitsDefault is the default number of range bits.
pub const AutoRandomRangeBitsDefault: i64 = 64;
/// AutoRandomShardBitsMax is the max number of shard bits.
pub const AutoRandomShardBitsMax: i64 = 15;
/// AutoRandomRangeBitsMax is the max number of range bits.
pub const AutoRandomRangeBitsMax: i64 = 64;
/// AutoRandomRangeBitsMin is the min number of range bits.
pub const AutoRandomRangeBitsMin: i64 = 32;
/// AutoRandomIncBitsMin is the min number of auto random incremental bits.
pub const AutoRandomIncBitsMin: i64 = 27;

/// Default allocator batch step (`var step = int64(30000)` in `pkg/meta/autoid/autoid.go:118`).
const defaultStep: i64 = 30000;

/// `ErrInvalidAllocatorType` (`pkg/meta/autoid/errors.go:29`).
// glue: autoid.ErrInvalidAllocatorType
pub fn err_invalid_allocator_type() -> Error {
    ClassAutoid
        .new_std(errno::ErrUnknownAllocatorType)
        .gen_with_stack_by_args(Vec::new())
}

/// IsMemSchemaID checks whether the schema ID belongs to a memory schema.
// go: IsMemSchemaID L1
pub fn is_mem_schema_id(schema_id: i64) -> bool {
    schema_id & SystemSchemaIDFlag != 0
}

/// AllocatorType is the type of allocator for generating auto-id. Different type of
/// allocators use different key-value pairs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AllocatorType(pub u8);

/// RowIDAllocType indicates the allocator is used to allocate row id.
pub const RowIDAllocType: AllocatorType = AllocatorType(0);
/// AutoIncrementType indicates the allocator is used to allocate auto increment value.
pub const AutoIncrementType: AllocatorType = AllocatorType(1);
/// AutoRandomType indicates the allocator is used to allocated auto-shard id.
pub const AutoRandomType: AllocatorType = AllocatorType(2);
/// SequenceType indicates the allocator is used to allocated sequence value.
pub const SequenceType: AllocatorType = AllocatorType(3);

impl std::fmt::Display for AllocatorType {
    // go: AllocatorType.String L1
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match *self {
            RowIDAllocType => "_tidb_rowid",
            AutoIncrementType => "auto_increment",
            AutoRandomType => "auto_random",
            SequenceType => "sequence",
            _ => "unknown",
        };
        f.write_str(s)
    }
}

/// CustomAutoIncCacheOption customizes the allocator step length (`AUTO_ID_CACHE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CustomAutoIncCacheOption(pub i64);

impl CustomAutoIncCacheOption {
    /// ApplyOn implements the AllocOption interface.
    // go: CustomAutoIncCacheOption.ApplyOn L1
    pub fn apply_on(self, alloc: &mut StoreAllocator) {
        if self.0 == 0 {
            return;
        }
        alloc.step = self.0;
        alloc.custom_step = true;
    }
}

/// AllocOptionTableInfoVersion passes `TableInfo.Version` to the allocator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AllocOptionTableInfoVersion(pub u16);

impl AllocOptionTableInfoVersion {
    /// ApplyOn implements the AllocOption interface.
    // go: AllocOptionTableInfoVersion.ApplyOn L1
    pub fn apply_on(self, alloc: &mut StoreAllocator) {
        alloc.tb_version = self.0;
    }
}

/// Option applied during [`new_allocator`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AllocOption {
    CustomAutoIncCache(CustomAutoIncCacheOption),
    TableInfoVersion(AllocOptionTableInfoVersion),
}

impl AllocOption {
    // glue: dispatch for Go AllocOption interface
    fn apply_on(self, alloc: &mut StoreAllocator) {
        match self {
            AllocOption::CustomAutoIncCache(opt) => opt.apply_on(alloc),
            AllocOption::TableInfoVersion(opt) => opt.apply_on(alloc),
        }
    }
}

/// Requirement is the parameter required by NewAllocator.
// glue: D06.2, autoid.Requirement (Store + optional AutoIDClient + API keyspace ID)
pub trait Requirement: Send + Sync {
    // glue: interface method Requirement.Store
    fn store(&self) -> Arc<dyn Storage>;

    // glue: interface method Requirement.AutoIDClient (defaults to None for store-only tests)
    fn auto_id_client(&self) -> Option<Arc<ClientDiscover>> {
        None
    }

    // glue: API keyspace ID sent in AutoIDRequest.keyspaceID (defaults to API v1 NullspaceID)
    fn keyspace_id(&self) -> u32 {
        NULLSPACE_ID
    }
}

/// Allocator is an auto increment id generator (read-path methods + `Transfer`).
// glue: D06.2 part 2, autoid.Allocator
pub trait Allocator: Send + Sync {
    // glue: interface method Allocator.Base
    fn base(&self) -> i64 {
        0
    }
    // glue: interface method Allocator.End
    fn end(&self) -> i64 {
        0
    }
    // glue: interface method Allocator.GetType
    fn get_type(&self) -> AllocatorType;
    // glue: interface method Allocator.NextGlobalAutoID (async over tidb-kv Storage)
    fn next_global_auto_id(&self) -> BoxFuture<'_, Result<i64, Error>>;
    // glue: build-time preflight check before Executor::open so blocked allocators fail before open
    fn check_read_supported(&self) -> Result<(), Error> {
        Ok(())
    }
    // glue: interface method Allocator.Transfer
    fn transfer(&self, db_id: i64, table_id: i64) -> Result<(), Error>;
}

/// Allocators represents a set of `Allocator`s.
#[derive(Clone, Default)]
pub struct Allocators {
    pub sep_auto_inc: bool,
    pub allocs: Vec<Arc<dyn Allocator>>,
}

/// NewAllocators packs multiple `Allocator`s into [`Allocators`].
// go: NewAllocators L1
pub fn new_allocators(sep_auto_inc: bool, allocs: Vec<Arc<dyn Allocator>>) -> Allocators {
    Allocators {
        sep_auto_inc,
        allocs,
    }
}

impl Allocators {
    /// Append add an allocator to the allocators.
    // go: Allocators.Append L1
    pub fn append(&self, a: Arc<dyn Allocator>) -> Allocators {
        let mut allocs = self.allocs.clone();
        allocs.push(a);
        Allocators {
            sep_auto_inc: self.sep_auto_inc,
            allocs,
        }
    }

    /// Get returns the Allocator according to the AllocatorType.
    // go: Allocators.Get L1
    pub fn get(&self, alloc_type: AllocatorType) -> Option<&Arc<dyn Allocator>> {
        let alloc_type = if !self.sep_auto_inc && alloc_type == AutoIncrementType {
            RowIDAllocType
        } else {
            alloc_type
        };
        self.allocs.iter().find(|a| a.get_type() == alloc_type)
    }

    /// Filter filters all the allocators that match pred.
    // go: Allocators.Filter L1
    pub fn filter(&self, pred: impl Fn(&dyn Allocator) -> bool) -> Allocators {
        Allocators {
            sep_auto_inc: self.sep_auto_inc,
            allocs: self
                .allocs
                .iter()
                .filter(|a| pred(a.as_ref()))
                .cloned()
                .collect(),
        }
    }
}

/// TiKV-backed auto-ID allocator (`pkg/meta/autoid/autoid.go:265` `allocator`).
pub struct StoreAllocator {
    base: i64,
    end: i64,
    store: Option<Arc<dyn Storage>>,
    ids: Mutex<(i64, i64)>,
    tb_version: u16,
    is_unsigned: bool,
    step: i64,
    custom_step: bool,
    alloc_type: AllocatorType,
    #[allow(dead_code)]
    sequence: Option<Box<SequenceInfo>>,
}

impl StoreAllocator {
    #[allow(dead_code)]
    // go: allocator.getIDAccessor L1
    fn get_id_accessor<'a>(
        &self,
        m: &'a Mutator,
        db_id: i64,
        tb_id: i64,
    ) -> Option<AutoIDAccessor<'a>> {
        Self::id_accessor_for(self.alloc_type, self.tb_version, m, db_id, tb_id)
    }

    // glue: value-typed helper for allocator.getIDAccessor inside HRTB RunInNewTxn closure
    fn id_accessor_for<'a>(
        alloc_type: AllocatorType,
        tb_version: u16,
        m: &'a Mutator,
        db_id: i64,
        tb_id: i64,
    ) -> Option<AutoIDAccessor<'a>> {
        let acc = m.get_auto_id_accessors(db_id, tb_id);
        match alloc_type {
            RowIDAllocType => Some(acc.row_id()),
            AutoIncrementType => Some(acc.increment_id(tb_version)),
            AutoRandomType => Some(acc.random_id()),
            SequenceType => Some(acc.sequence_value()),
            _ => None,
        }
    }
}

// glue: coerces HRTB closure to Box<TxnFn> for run_in_new_txn
fn boxed_txn_fn<'f, F>(f: F) -> Box<tidb_kv::txn::TxnFn<'f>>
where
    F: for<'a> FnMut(
            &'a Context,
            &'a mut dyn tidb_kv::kv::Transaction,
        ) -> BoxFuture<'a, Result<(), Error>>
        + Send
        + 'f,
{
    Box::new(f)
}

impl Allocator for StoreAllocator {
    // go: allocator.Base L1
    fn base(&self) -> i64 {
        self.base
    }

    // go: allocator.End L1
    fn end(&self) -> i64 {
        self.end
    }

    // go: allocator.GetType L1
    fn get_type(&self) -> AllocatorType {
        self.alloc_type
    }

    /// NextGlobalAutoID reads the current global auto-ID counter from TiKV meta and adds 1.
    // go: allocator.NextGlobalAutoID L2 (async over tidb-kv Storage; AutoIDHistogram metric not ported)
    fn next_global_auto_id(&self) -> BoxFuture<'_, Result<i64, Error>> {
        Box::pin(async move {
            let Some(store) = &self.store else {
                return Ok(1);
            };
            let (db_id, tb_id) = *self.ids.lock();
            let alloc_type = self.alloc_type;
            let tb_version = self.tb_version;
            let auto_id = Arc::new(std::sync::atomic::AtomicI64::new(0));
            let auto_id_for_txn = Arc::clone(&auto_id);
            let ctx = with_internal_source_type(&Context::background(), InternalTxnMeta);
            let mut f = boxed_txn_fn(move |_ctx, txn| {
                let snap = txn.get_snapshot();
                let out = Arc::clone(&auto_id_for_txn);
                Box::pin(async move {
                    let m = meta::new_reader(snap);
                    if let Some(id_acc) =
                        StoreAllocator::id_accessor_for(alloc_type, tb_version, &m, db_id, tb_id)
                    {
                        let (val, res) = id_acc.get().await;
                        res?;
                        out.store(val, std::sync::atomic::Ordering::Relaxed);
                    }
                    Ok(())
                })
            });
            run_in_new_txn(&ctx, store.as_ref(), true, &mut *f).await?;
            let val = auto_id.load(std::sync::atomic::Ordering::Relaxed);
            if self.is_unsigned {
                Ok((val as u64).wrapping_add(1) as i64)
            } else {
                Ok(val.wrapping_add(1))
            }
        })
    }

    /// Updates `(db_id, tb_id)` in memory when `InfoSchema` builder applies a cross-schema
    /// rename diff; Go TiDB's DDL worker already copied the meta hash entry in TiKV (`X`).
    // go: allocator.Transfer L2 (read-only node: KV CopyTo runs on Go TiDB DDL owner, X)
    fn transfer(&self, database_id: i64, table_id: i64) -> Result<(), Error> {
        let mut ids = self.ids.lock();
        if ids.0 == database_id && ids.1 == table_id {
            return Ok(());
        }
        *ids = (database_id, table_id);
        Ok(())
    }
}

/// Constructs a [`SinglePointAlloc`] (`pkg/meta/autoid/autoid.go:592` `newSinglePointAlloc`).
// go: newSinglePointAlloc L2 (no MockForTest/failpoint; reads ClientDiscover + keyspace_id from Requirement)
pub fn new_single_point_alloc(
    r: Option<&Arc<dyn Requirement>>,
    db_id: i64,
    tbl_id: i64,
    is_unsigned: bool,
) -> SinglePointAlloc {
    let keyspace_id = r.map_or(NULLSPACE_ID, |req| req.keyspace_id());
    let client_discover = r.and_then(|req| req.auto_id_client());
    SinglePointAlloc::new(db_id, tbl_id, is_unsigned, keyspace_id, client_discover)
}

/// NewAllocator returns a new auto increment id generator on the store.
// go: NewAllocator L1
pub fn new_allocator(
    r: Option<&Arc<dyn Requirement>>,
    db_id: i64,
    tb_id: i64,
    is_unsigned: bool,
    alloc_type: AllocatorType,
    opts: &[AllocOption],
) -> Option<Arc<dyn Allocator>> {
    let store = r.map(|req| req.store());
    let mut alloc = StoreAllocator {
        base: 0,
        end: 0,
        store,
        ids: Mutex::new((db_id, tb_id)),
        tb_version: 0,
        is_unsigned,
        step: defaultStep,
        custom_step: false,
        alloc_type,
        sequence: None,
    };
    for opt in opts {
        opt.apply_on(&mut alloc);
    }

    // Use the MySQL compatible AUTO_INCREMENT mode (`AUTO_ID_CACHE = 1`).
    if alloc.custom_step && alloc.step == 1 && alloc.tb_version >= TableInfoVersion5 {
        if alloc_type == AutoIncrementType {
            return Some(Arc::new(new_single_point_alloc(
                r,
                db_id,
                tb_id,
                is_unsigned,
            )));
        } else if alloc_type == RowIDAllocType {
            // Now that the autoid and rowid allocator are separated, AUTO_ID_CACHE 1 does not
            // disable caching on the rowid allocator.
            alloc.custom_step = false;
            alloc.step = defaultStep;
        }
    }

    Some(Arc::new(alloc))
}

/// NewSequenceAllocator returns a new sequence value generator on the store.
// go: NewSequenceAllocator L1
pub fn new_sequence_allocator(
    store: Option<Arc<dyn Storage>>,
    db_id: i64,
    tb_id: i64,
    info: Option<Box<SequenceInfo>>,
) -> Arc<dyn Allocator> {
    Arc::new(StoreAllocator {
        base: 0,
        end: 0,
        store,
        ids: Mutex::new((db_id, tb_id)),
        tb_version: 0,
        // Sequence allocator is always signed.
        is_unsigned: false,
        step: 0,
        custom_step: false,
        alloc_type: SequenceType,
        sequence: info,
    })
}

/// NewAllocatorsFromTblInfo creates an array of allocators of different types with the
/// information of `model.TableInfo`.
// go: NewAllocatorsFromTblInfo L1
pub fn new_allocators_from_tbl_info(
    r: Option<&Arc<dyn Requirement>>,
    db_id: i64,
    tbl_info: &TableInfo,
) -> Allocators {
    let mut allocs: Vec<Arc<dyn Allocator>> = Vec::new();
    let opts = [
        AllocOption::CustomAutoIncCache(CustomAutoIncCacheOption(tbl_info.auto_id_cache)),
        AllocOption::TableInfoVersion(AllocOptionTableInfoVersion(tbl_info.version)),
    ];

    let has_row_id = !tbl_info.pk_is_handle && !tbl_info.is_common_handle;
    let has_auto_inc_id = tbl_info.get_auto_increment_col_info().is_some();
    if (has_row_id || has_auto_inc_id)
        && let Some(alloc) = new_allocator(
            r,
            db_id,
            tbl_info.id,
            tbl_info.is_auto_inc_col_unsigned(),
            RowIDAllocType,
            &opts,
        )
    {
        allocs.push(alloc);
    }
    if has_auto_inc_id
        && let Some(alloc) = new_allocator(
            r,
            db_id,
            tbl_info.id,
            tbl_info.is_auto_inc_col_unsigned(),
            AutoIncrementType,
            &opts,
        )
    {
        allocs.push(alloc);
    }
    if tbl_info.contains_auto_random_bits()
        && let Some(alloc) = new_allocator(
            r,
            db_id,
            tbl_info.id,
            tbl_info.is_auto_random_bit_col_unsigned(),
            AutoRandomType,
            &opts,
        )
    {
        allocs.push(alloc);
    }
    if tbl_info.is_sequence() {
        allocs.push(new_sequence_allocator(
            r.map(|req| req.store()),
            db_id,
            tbl_info.id,
            tbl_info.sequence.clone(),
        ));
    }
    new_allocators(tbl_info.sep_auto_inc(), allocs)
}

/// Resolves `tbl.Allocators(e.Ctx().GetTableCtx())` on a read-only node:
/// in Go `MutateContext.AlternativeAllocators` (`pkg/table/tblsession/table.go:50-61`),
/// `TempTableGlobal` always obtains the session's `TempTable` via `SessionVars.GetTemporaryTable`,
/// whose `autoIDAllocator` comes from [`new_allocator_from_temp_tbl_info`] (`SepAutoInc = false`).
// TODO(D06.4/D12): once DML runs on the new stack, a transaction that has already inserted into a
// `TempTableGlobal` must reuse the txn-cached `InMemoryAllocator` (`pkg/table/tblsession/table.go:50-58`)
// rather than constructing a fresh one per read.
// glue: Go tbl.Allocators(e.Ctx().GetTableCtx()) for read-only node
pub fn table_allocators_for_read(tbl: &dyn Table) -> Allocators {
    let meta = tbl.meta();
    if meta.temp_table_type == TempTableGlobal
        && let Some(alloc) = new_allocator_from_temp_tbl_info(meta)
    {
        return new_allocators(false, vec![alloc]);
    }
    tbl.allocators()
}
