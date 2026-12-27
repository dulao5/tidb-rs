//! go-file: pkg/executor/internal/exec/executor.go
//!
//! The executor interface and the base executor (block D12.0, VS1-13).
//!
//! - Go's `Executor` interface is the [`Executor`] trait. Open / Next / Close are async (N3
//!   §3.1 item 1) and take the statement's [`ExecCtx`]; the other methods are default methods
//!   over the embedded [`BaseExecutorV2`] (`M-SELF`: an executor implements [`Executor::base`]
//!   / [`Executor::base_mut`], as Go embeds `BaseExecutorV2`).
//! - Executors do not hold the session (N2): Go's `BaseExecutor.ctx` (`sessionctx.Context`)
//!   is not kept; what the base executor reads from the session is taken when it is built
//!   (the chunk sizes, the statement context, the SQL killer).
//! - Go's chunk allocator (`vars.GetChunkAllocator()`) is kept as the executor's `AllocPool`:
//!   its reuse pool is a GC workaround removed by `M-POOL` (every chunk is new), but the
//!   session's allocator marks the statement as having used it, which
//!   `@@last_sql_use_alloc` reports.
//! - Go recovers panics in `Open` / `Next` / `Close`; here a panic is caught at the task
//!   boundary only (`M-PANIC`).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_chunk::ColAlloc;
use tidb_chunk::alloc::{Allocator, new_empty_allocator};
use tidb_chunk::chunk::{self, Chunk};
use tidb_execdetails::execdetails::{BasicRuntimeStats, RuntimeStatsColl};
use tidb_expression::Schema;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::types::FieldType;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::SessionVars;

use crate::exec::ExecCtx;

/// Executor is the physical implementation of an algebra operator.
///
/// In TiDB, all algebra operators are implemented as iterators, i.e., they support a simple
/// Open-Next-Close protocol. See this paper for more details:
///
/// "Volcano-An Extensible and Parallel Query Evaluation System"
///
/// Different from Volcano's execution model, a "Next" function call in TiDB will return a
/// batch of rows, other than a single row in Volcano.
/// NOTE: Executors must call "chk.Reset()" before appending their results to it.
///
/// Go allows `Close` concurrently with `Next`; here `&mut self` forbids it, so an external stop
/// goes through the cancellation in [`ExecCtx`] and the owner calls `close` (N3 §2).
#[async_trait]
pub trait Executor: Send {
    /// The embedded `BaseExecutorV2` (`M-SELF`).
    // glue: M-SELF (Go struct embedding)
    fn base(&self) -> &BaseExecutorV2;
    /// The embedded `BaseExecutorV2` (`M-SELF`).
    // glue: M-SELF (Go struct embedding)
    fn base_mut(&mut self) -> &mut BaseExecutorV2;
    /// Go's `reflect.TypeOf(e).String()` (e.g. `"*executor.TableReaderExecutor"`,
    /// `"*aggregate.HashAggExec"`), used by runtime `TRACE` (`internal/exec/executor.go:452`)
    /// to name `<GoExecType>.Next` spans without a default empty fallback.
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name (D14.3 TR-4)
    fn go_type_name(&self) -> &'static str;

    // glue: Go interface method Executor.NewChunk
    fn new_chunk(&self) -> Chunk {
        self.base().alloc.new_chunk()
    }
    // glue: Go interface method Executor.NewChunkWithCapacity
    fn new_chunk_with_capacity(
        &self,
        fields: &[Arc<FieldType>],
        capacity: isize,
        max_cache_size: isize,
    ) -> Chunk {
        self.base()
            .alloc
            .new_chunk_with_capacity(fields, capacity, max_cache_size)
    }
    // glue: Go interface method Executor.RuntimeStats
    fn runtime_stats(&self) -> Option<&Arc<BasicRuntimeStats>> {
        self.base().stats.runtime_stats()
    }
    // glue: Go interface method Executor.HandleSQLKillerSignal
    fn handle_sql_killer_signal(&self) -> Result<(), Error> {
        self.base().killer.handle_sql_killer_signal()
    }
    // glue: Go interface method Executor.RegisterSQLAndPlanInExecForTopSQL
    fn register_sql_and_plan_in_exec_for_top_sql(&self) {
        self.base()
            .stats
            .register_sql_and_plan_in_exec_for_top_sql()
    }
    // glue: Go interface method Executor.AllChildren
    fn all_children(&self) -> &[Box<dyn Executor>] {
        self.base().meta.all_children()
    }
    /// `AllChildren()` for driving the children (Go calls their methods through the slice).
    // glue: Go interface method Executor.AllChildren (mutable use)
    fn all_children_mut(&mut self) -> &mut [Box<dyn Executor>] {
        &mut self.base_mut().meta.children
    }
    // glue: Go interface method Executor.SetAllChildren
    fn set_all_children(&mut self, children: Vec<Box<dyn Executor>>) {
        self.base_mut().meta.set_all_children(children)
    }
    /// `Open` initializes children recursively and "ctx" information.
    // glue: Go interface method Executor.Open
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base_mut().open(ctx).await
    }
    /// `Next` fetches the next chunk of rows into `req`; an empty chunk means the end.
    // glue: Go interface method Executor.Next
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        self.base_mut().next(ctx, req).await
    }
    /// `Close` resets "ctx" information and releases resources (joins the worker tasks).
    // glue: Go interface method Executor.Close
    async fn close(&mut self) -> Result<(), Error> {
        self.base_mut().close().await
    }
    // glue: Go interface method Executor.Schema
    fn schema(&self) -> Schema {
        self.base().meta.schema()
    }
    /// Returns the live output `Schema`, propagating dynamic `VARCHAR` `Flen` updates
    /// computed during [`Executor::next`] (`ShowExec.Next` in Go mutates shared `*FieldType`
    /// pointers in place; `N13` keeps plans immutable and propagates widened lengths through
    /// parent operators to `RecordSet::fields`).
    // glue: N13 live schema accessor for dynamic ShowExec VARCHAR flen widening
    fn runtime_schema(&self) -> Schema {
        let mut schema = self.schema();
        for child in self.all_children() {
            let child_schema = child.runtime_schema();
            for col in &mut schema.columns {
                if tidb_types::etc::is_type_varchar(col.ret_type.get_type())
                    && let Some(c_col) = child_schema
                        .columns
                        .iter()
                        .find(|c| c.unique_id == col.unique_id)
                    && c_col.ret_type.get_flen() > col.ret_type.get_flen()
                {
                    let c = Arc::make_mut(col);
                    Arc::make_mut(&mut c.ret_type).set_flen(c_col.ret_type.get_flen());
                }
            }
        }
        schema
    }
    // glue: Go interface method Executor.RetFieldTypes
    fn ret_field_types(&self) -> &[Arc<FieldType>] {
        self.base().meta.ret_field_types()
    }
    // glue: Go interface method Executor.InitCap
    fn init_cap(&self) -> isize {
        self.base().alloc.init_cap()
    }
    // glue: Go interface method Executor.MaxChunkSize
    fn max_chunk_size(&self) -> isize {
        self.base().alloc.max_chunk_size()
    }
    /// Detach detaches the current executor from the session context without considering its
    /// children. `None` is Go's `(nil, false)`.
    ///
    /// It has to make sure, no matter whether it returns true or false, both the original
    /// executor and the returning executor should be able to be used correctly.
    // glue: Go interface method Executor.Detach
    fn detach(&self) -> Option<Box<dyn Executor>> {
        self.base().detach()
    }
    /// Reports whether this executor node (excluding children) supports detaching for lazy
    /// cursor fetch without mutating live open state.
    // glue: 2-phase detachability check before transferring owned open streams
    fn can_detach(&self) -> bool {
        false
    }
    /// Transfers this already-opened executor's live runtime state (DistSQL streams / worker
    /// channels) into a detached copy once `can_detach_tree` has verified the entire tree.
    // glue: 2-phase detach moving owned open streams without duplicate RPCs
    fn detach_opened(&mut self) -> Option<Box<dyn Executor>> {
        self.detach()
    }
    /// Go's type assertion `e.(*PointGetExecutor)` (`M-IFACE`): the point get executor
    /// (D12.1) returns itself.
    // glue: M-IFACE (type assertion to *PointGetExecutor)
    fn as_point_get(&mut self) -> Option<&mut dyn crate::glue::PointGetExecutor> {
        None
    }
    /// Go's type assertion `e.(*ProjectionExec)` (`M-IFACE`): the projection executor
    /// (D12.2) returns itself.
    // glue: M-IFACE (type assertion to *ProjectionExec)
    fn as_projection(&self) -> Option<&crate::projection::ProjectionExec> {
        None
    }
    /// Go's type assertion `e.(*SimpleExec)` (`M-IFACE`): `SimpleExec` (D12.12) returns
    /// itself so `ExecStmt::handle_no_delay` can run non-write utility/transaction statements
    /// with `&mut dyn SessionContext` even inside pessimistic transactions.
    // glue: M-IFACE (type assertion to *SimpleExec)
    fn as_simple_mut(&mut self) -> Option<&mut crate::simple::SimpleExec> {
        None
    }
    /// Go's type assertion `e.(*SetExecutor)` (`M-IFACE`, D12.12): `SetExecutor` returns itself
    /// so `ExecStmt::handle_no_delay` runs pure user-variable `SET` statements with
    /// `&mut dyn SessionContext` even inside pessimistic transactions.
    // glue: M-IFACE (type assertion to *SetExecutor)
    fn as_set_mut(&mut self) -> Option<&mut crate::set::SetExecutor> {
        None
    }
    /// Go's type assertion `e.(*PrepareExec)` (`M-IFACE`, D12.12): `PrepareExec` returns itself
    /// so `ExecStmt::handle_no_delay` runs text-protocol `PREPARE` with `&mut dyn SessionContext`.
    // glue: M-IFACE (type assertion to *PrepareExec)
    fn as_prepare_mut(&mut self) -> Option<&mut crate::prepared::PrepareExec> {
        None
    }
    /// Go's type assertion `e.(*DeallocateExec)` (`M-IFACE`, D12.12): `DeallocateExec` returns
    /// itself so `ExecStmt::handle_no_delay` runs `DEALLOCATE PREPARE` with `&mut dyn SessionContext`.
    // glue: M-IFACE (type assertion to *DeallocateExec)
    fn as_deallocate_mut(&mut self) -> Option<&mut crate::prepared::DeallocateExec> {
        None
    }
    /// Go's type assertion `e.(*DDLExec)` (`M-IFACE`): `DDLExec` returns itself so
    /// `ExecStmt::handle_no_delay` runs session-only hypothetical index DDL with
    /// `&mut dyn SessionContext`.
    // glue: M-IFACE (type assertion to *DDLExec)
    fn as_ddl_mut(&mut self) -> Option<&mut crate::ddl::DDLExec> {
        None
    }
    /// Returns `true` for [`crate::bind::SQLBindExec`] so `ExecStmt::handle_no_delay`
    /// classifies it as a non-DML statement (allowed inside pessimistic transactions).
    // glue: M-IFACE (type assertion to *SQLBindExec)
    fn is_sql_bind(&self) -> bool {
        false
    }
    /// Returns `true` for the executors of `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` and `ADMIN
    /// RELOAD OPT_RULE_BLACKLIST` so `ExecStmt::handle_no_delay` runs them inside pessimistic
    /// transactions.
    // glue: M-IFACE (type assertion to the two reload executors)
    fn is_reload_blacklist(&self) -> bool {
        false
    }
    /// Returns `true` for [`crate::show::ShowExec`] so `ExecStmt::handle_no_delay`
    /// classifies 0-column `SHOW` executors (such as `SHOW PROFILE`) as non-DML statements
    /// allowed inside pessimistic transactions.
    // glue: M-IFACE (type assertion to *ShowExec)
    fn is_show(&self) -> bool {
        false
    }
    /// Returns `true` for [`crate::explain::ExplainExec`]: `EXPLAIN FOR CONNECTION` of a
    /// connection that has no plan yet has no result column, and `ExecStmt::handle_no_delay`
    /// must run it inside pessimistic transactions.
    // glue: M-IFACE (type assertion to *ExplainExec)
    fn is_explain(&self) -> bool {
        false
    }
    /// Go's type assertion `e.(*SQLBindExec)` (`M-IFACE`): `SQLBindExec` returns itself so
    /// `ExecStmt::handle_no_delay_executor` passes `&mut dyn SessionContext`.
    // glue: M-IFACE (type assertion to *SQLBindExec)
    fn as_sql_bind_mut(&mut self) -> Option<&mut crate::bind::SQLBindExec> {
        None
    }
    /// Go's type assertions `e.(*aggregate.HashAggExec)` / `e.(*aggregate.StreamAggExec)` in
    /// `aggExecutorTreeInputEmpty` (`M-IFACE`, D12.6): an aggregation executor returns its
    /// `IsChildReturnEmpty`.
    // glue: M-IFACE (type assertion to *HashAggExec / *StreamAggExec)
    fn agg_is_child_return_empty(&self) -> Option<bool> {
        None
    }
    /// Go's type assertion `e.(*unionexec.UnionExec)` in `aggExecutorTreeInputEmpty`
    /// (`M-IFACE`, D12.6). `UnionExec` is not ported yet: no executor returns true.
    // glue: M-IFACE (type assertion to *unionexec.UnionExec)
    fn is_union_exec(&self) -> bool {
        false
    }
    /// Downcast hook (`M-IFACE`) used by `UnionScanExec` / `buildUnionScanFromReader` to
    /// inspect child reader executors (`TableReaderExecutor`, `IndexReaderExecutor`,
    /// `IndexLookUpExecutor`, `IndexMergeReaderExecutor`, `SelectionExec`, etc.).
    // glue: M-IFACE (type-switch in UnionScanExec / buildUnionScanFromReader)
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }
    /// Mutable downcast hook (`M-IFACE`) used by `buildUnionScanFromReader` to call `set_dummy`
    /// on cached-table data source executors or rewrite children of `UnionExec`.
    // glue: M-IFACE (type-switch in buildUnionScanFromReader)
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        None
    }
}

/// Go's `retFieldTypes []*types.FieldType`, shared by an executor's meta and its chunk
/// allocator.
pub type RetFieldTypes = Arc<[Arc<FieldType>]>;

/// executorChunkAllocator is a helper to implement `Chunk` related methods in `Executor`
/// interface.
///
/// `retFieldTypes` is the executor meta's slice (Go assigns the same `[]*types.FieldType`
/// to both): one `Arc<[Arc<FieldType>]>`, whose types are the schema columns' `RetType`s
/// (N13 §8).
#[derive(Clone, Debug)]
pub struct ExecutorChunkAllocator {
    /// `AllocPool`: the session's chunk allocator when the executor was built (shared, as
    /// Go shares the interface value).
    alloc_pool: Arc<dyn Allocator>,
    ret_field_types: RetFieldTypes,
    init_cap: isize,
    max_chunk_size: isize,
}

impl Default for ExecutorChunkAllocator {
    /// Go's zero value has a nil `AllocPool`; an executor built without a session (tests)
    /// allocates like `emptyAllocator`.
    // glue: zero value of executorChunkAllocator
    fn default() -> Self {
        ExecutorChunkAllocator {
            alloc_pool: new_empty_allocator(),
            ret_field_types: RetFieldTypes::default(),
            init_cap: 0,
            max_chunk_size: 0,
        }
    }
}

/// newExecutorChunkAllocator creates a new `executorChunkAllocator`
// go: newExecutorChunkAllocator L1
fn new_executor_chunk_allocator(
    vars: &SessionVars,
    ret_field_types: RetFieldTypes,
) -> ExecutorChunkAllocator {
    ExecutorChunkAllocator {
        alloc_pool: vars.get_chunk_allocator(),
        init_cap: vars.init_chunk_size as isize,
        max_chunk_size: vars.max_chunk_size as isize,
        ret_field_types,
    }
}

impl ExecutorChunkAllocator {
    /// `AllocPool`: the executor's chunk allocator (Go reads the field, e.g. the hash join's
    /// `ChunkAllocPool = e.AllocPool`).
    // glue: field access to executorChunkAllocator.AllocPool
    pub fn alloc_pool(&self) -> &Arc<dyn Allocator> {
        &self.alloc_pool
    }

    /// InitCap returns the initial capacity for chunk
    // go: executorChunkAllocator.InitCap L1
    pub fn init_cap(&self) -> isize {
        self.init_cap
    }

    /// SetInitCap sets the initial capacity for chunk
    // go: executorChunkAllocator.SetInitCap L1
    pub fn set_init_cap(&mut self, c: isize) {
        self.init_cap = c;
    }

    /// MaxChunkSize returns the max chunk size.
    // go: executorChunkAllocator.MaxChunkSize L1
    pub fn max_chunk_size(&self) -> isize {
        self.max_chunk_size
    }

    /// SetMaxChunkSize sets the max chunk size.
    // go: executorChunkAllocator.SetMaxChunkSize L1
    pub fn set_max_chunk_size(&mut self, size: isize) {
        self.max_chunk_size = size;
    }

    /// NewChunk creates a new chunk according to the executor configuration
    // go: executorChunkAllocator.NewChunk L1
    pub fn new_chunk(&self) -> Chunk {
        self.new_chunk_with_capacity(
            &self.ret_field_types,
            self.init_cap(),
            self.max_chunk_size(),
        )
    }

    /// [`ExecutorChunkAllocator::new_chunk`] with the columns allocating through `col_alloc`
    /// (A1 3.3): Go's `exec.TryNewCacheChunk(e)` where the caller tracks the chunk's memory.
    // glue: A1 3.3 NewChunk with a column allocator
    pub fn new_chunk_in(&self, col_alloc: ColAlloc) -> Chunk {
        self.alloc_pool.alloc_in(
            &self.ret_field_types,
            self.init_cap().max(0) as usize,
            self.max_chunk_size().max(0) as usize,
            col_alloc,
        )
    }

    /// NewChunkWithCapacity allows the caller to allocate the chunk with any types, capacity
    /// and max size in the pool
    // go: executorChunkAllocator.NewChunkWithCapacity L1
    pub fn new_chunk_with_capacity(
        &self,
        fields: &[Arc<FieldType>],
        capacity: isize,
        max_cache_size: isize,
    ) -> Chunk {
        self.alloc_pool.alloc(
            fields,
            capacity.max(0) as usize,
            max_cache_size.max(0) as usize,
        )
    }
}

/// executorMeta is a helper to store metadata for an execturo and implement the getter
#[derive(Default)]
pub struct ExecutorMeta {
    /// `nil` is `None`.
    schema: Option<Schema>,
    children: Vec<Box<dyn Executor>>,
    ret_field_types: RetFieldTypes,
    id: isize,
}

/// newExecutorMeta creates a new `executorMeta`
// go: newExecutorMeta L1
pub(crate) fn new_executor_meta(
    schema: Option<Schema>,
    id: isize,
    children: Vec<Box<dyn Executor>>,
) -> ExecutorMeta {
    new_executor_meta_with_ret_types(schema, None, id, children)
}

/// Like [`new_executor_meta`], but reuses a pre-built immutable [`RetFieldTypes`] slice
/// (`Arc<[Arc<FieldType>]>`) from a finalized `PhysicalPlan` when provided, avoiding
/// per-column `Arc<FieldType>` refcount traffic on wide tables (`rs-native-opt`).
// glue: zero-clone RetFieldTypes path for ExecutorMeta (rs-native-opt)
pub(crate) fn new_executor_meta_with_ret_types(
    schema: Option<Schema>,
    ret_field_types: Option<RetFieldTypes>,
    id: isize,
    children: Vec<Box<dyn Executor>>,
) -> ExecutorMeta {
    let ret_field_types = match (&schema, ret_field_types) {
        (Some(s), Some(ret)) if ret.len() == s.columns.len() => ret,
        (Some(s), _) => s.columns.iter().map(|c| Arc::clone(&c.ret_type)).collect(),
        (None, _) => RetFieldTypes::default(),
    };
    ExecutorMeta {
        id,
        schema,
        children,
        ret_field_types,
    }
}

impl ExecutorMeta {
    /// NewChunkWithCapacity allows the caller to allocate the chunk with any types, capacity
    /// and max size in the pool
    // go: executorMeta.RetFieldTypes L1
    pub fn ret_field_types(&self) -> &[Arc<FieldType>] {
        &self.ret_field_types
    }

    /// Returns the shared `Arc<[Arc<FieldType>]>` handle without per-column refcount bumps
    /// (`rs-native-opt`).
    // glue: zero-clone RetFieldTypes Arc accessor (rs-native-opt)
    #[inline]
    pub fn ret_field_types_arc(&self) -> &RetFieldTypes {
        &self.ret_field_types
    }

    /// ID returns the id of an executor.
    // go: executorMeta.ID L1
    pub fn id(&self) -> isize {
        self.id
    }

    /// AllChildren returns all children.
    // go: executorMeta.AllChildren L1
    pub fn all_children(&self) -> &[Box<dyn Executor>] {
        &self.children
    }

    /// Takes the children out, for a task that owns one while it runs (Go's goroutine uses
    /// `e.Children(0)` while the executor keeps it: the parallel sort's workers, the parallel
    /// projection's fetcher); [`ExecutorMeta::set_all_children`] puts them back.
    // glue: M-GO (a child moves into the task that reads it)
    pub fn take_all_children(&mut self) -> Vec<Box<dyn Executor>> {
        std::mem::take(&mut self.children)
    }

    /// SetAllChildren sets the children for an executor.
    // go: executorMeta.SetAllChildren L1
    pub fn set_all_children(&mut self, children: Vec<Box<dyn Executor>>) {
        self.children = children;
    }

    /// ChildrenLen returns the length of children.
    // go: executorMeta.ChildrenLen L1
    pub fn children_len(&self) -> isize {
        self.children.len() as isize
    }

    /// EmptyChildren judges whether the children is empty.
    // go: executorMeta.EmptyChildren L1
    pub fn empty_children(&self) -> bool {
        self.children.is_empty()
    }

    /// SetChildren sets a child for an executor.
    // go: executorMeta.SetChildren L1
    pub fn set_children(&mut self, idx: isize, ex: Box<dyn Executor>) {
        self.children[idx as usize] = ex;
    }

    /// Children returns the children for an executor.
    // go: executorMeta.Children L1
    pub fn children(&mut self, idx: isize) -> &mut Box<dyn Executor> {
        &mut self.children[idx as usize]
    }

    /// Immutable reference to child `idx`.
    // glue: read-only child access for UnionScanExec
    pub(crate) fn child_ref(&self, idx: usize) -> Option<&dyn Executor> {
        self.children.get(idx).map(|c| c.as_ref())
    }

    /// Replaces the children list and returns the old children.
    // glue: child list swap for buildUnionScanFromReader / UnionExec wrapping
    pub(crate) fn replace_children(
        &mut self,
        children: Vec<Box<dyn Executor>>,
    ) -> Vec<Box<dyn Executor>> {
        std::mem::replace(&mut self.children, children)
    }

    /// Schema returns the current BaseExecutor's schema. If it is nil, then create and return
    /// a new one.
    // go: executorMeta.Schema L1
    pub fn schema(&self) -> Schema {
        match &self.schema {
            None => tidb_expression::schema::new_schema(Vec::new()),
            Some(s) => s.clone(),
        }
    }

    /// GetSchema gets the schema.
    // go: executorMeta.GetSchema L1
    pub fn get_schema(&self) -> Option<&Schema> {
        self.schema.as_ref()
    }

    /// Replaces the executor's private output `Schema` (used by `ShowExec::next` to widen
    /// dynamic `VARCHAR` column lengths without mutating shared `PhysicalPlan` nodes, `N13`).
    // glue: N13 private executor schema update
    pub fn set_schema(&mut self, schema: Schema) {
        self.ret_field_types = schema
            .columns
            .iter()
            .map(|c| Arc::clone(&c.ret_type))
            .collect();
        self.schema = Some(schema);
    }
}

/// executorStats is a helper to implement the stats related methods for `Executor`
///
/// The statement's normalized SQL / plan and their digests are read by the Top SQL
/// registration only (D14.2, not ported): they are not copied.
#[derive(Clone, Default)]
pub struct ExecutorStats {
    runtime_stats: Option<Arc<BasicRuntimeStats>>,
    /// The statement context, for its `IsSQLAndPlanRegistered` flag (Go keeps a pointer to
    /// the field).
    stmt_ctx: Option<Arc<StatementContext>>,
    in_restricted_sql: bool,
}

/// newExecutorStats creates a new `executorStats`
// go: newExecutorStats L2 (digests not copied: their reader is Top SQL, D14.2)
fn new_executor_stats(stmt_ctx: &Arc<StatementContext>, id: isize) -> ExecutorStats {
    let mut e = ExecutorStats {
        stmt_ctx: Some(Arc::clone(stmt_ctx)),
        in_restricted_sql: stmt_ctx.in_restricted_sql,
        runtime_stats: None,
    };

    if let Some(coll) = &stmt_ctx.runtime_stats_coll
        && id > 0
    {
        e.runtime_stats = Some(coll.get_basic_runtime_stats(id as i64));
    }

    e
}

impl ExecutorStats {
    /// Drops the statement context and the runtime stats (a kept point get executor between
    /// two executions, `glue::PointGetExecutor::release_stmt_state`).
    // glue: N3 (the statement context an executor holds)
    pub fn release_stmt_ctx(&mut self) {
        self.stmt_ctx = None;
        self.runtime_stats = None;
    }

    /// RuntimeStats returns the runtime stats of an executor.
    // go: executorStats.RuntimeStats L1
    pub fn runtime_stats(&self) -> Option<&Arc<BasicRuntimeStats>> {
        self.runtime_stats.as_ref()
    }

    // glue: field accessor for MemTableReaderExec.Close registering retriever runtime stats
    pub fn stmt_ctx(&self) -> Option<&Arc<StatementContext>> {
        self.stmt_ctx.as_ref()
    }

    /// RegisterSQLAndPlanInExecForTopSQL registers the current SQL and Plan on top sql.
    // go: executorStats.RegisterSQLAndPlanInExecForTopSQL L1
    pub fn register_sql_and_plan_in_exec_for_top_sql(&self) {
        if tidb_sessionctx::topsql_state::top_sql_enabled()
            && let Some(sc) = &self.stmt_ctx
            && sc
                .is_sql_and_plan_registered
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            let (normalized_sql, sql_digest) = sc.sql_digest();
            if !sql_digest.string().is_empty() {
                tidb_observe::topsql::register_sql(
                    normalized_sql,
                    Some(sql_digest),
                    self.in_restricted_sql,
                );
            }
            let (normalized_plan, plan_digest) = sc.get_plan_digest();
            if !normalized_plan.is_empty() {
                tidb_observe::topsql::register_plan(normalized_plan, plan_digest);
            }
        }
    }
}

/// executorKillerHandler is a helper to implement the killer related methods for `Executor`.
#[derive(Clone)]
pub struct ExecutorKillerHandler {
    handler: Arc<SqlKiller>,
}

impl ExecutorKillerHandler {
    // go: executorKillerHandler.HandleSQLKillerSignal L1
    pub fn handle_sql_killer_signal(&self) -> Result<(), Error> {
        self.handler.handle_signal()
    }
}

// go: newExecutorKillerHandler L1
fn new_executor_killer_handler(handler: Arc<SqlKiller>) -> ExecutorKillerHandler {
    ExecutorKillerHandler { handler }
}

/// BaseExecutorV2 is a simplified version of `BaseExecutor`, which doesn't contain a full
/// session context
pub struct BaseExecutorV2 {
    pub meta: ExecutorMeta,
    pub killer: ExecutorKillerHandler,
    pub stats: ExecutorStats,
    pub alloc: ExecutorChunkAllocator,
}

/// NewBaseExecutorV2 creates a new BaseExecutorV2 instance.
///
/// Go reads the SQL killer from `vars.SQLKiller`; it is the session's shared part here (N2
/// `SessionShared`), passed in.
// go: NewBaseExecutorV2 L2 (the SQL killer is passed in: it is not in SessionVars, N2)
pub fn new_base_executor_v2(
    vars: &SessionVars,
    killer: &Arc<SqlKiller>,
    schema: Option<Schema>,
    id: isize,
    children: Vec<Box<dyn Executor>>,
) -> BaseExecutorV2 {
    new_base_executor_v2_with_ret_types(vars, killer, schema, None, id, children)
}

/// Like [`new_base_executor_v2`], reusing a frozen [`RetFieldTypes`] slice from a finalized
/// `PhysicalPlan` when provided (`rs-native-opt`).
// glue: zero-clone RetFieldTypes constructor for BaseExecutorV2 (rs-native-opt)
pub fn new_base_executor_v2_with_ret_types(
    vars: &SessionVars,
    killer: &Arc<SqlKiller>,
    schema: Option<Schema>,
    ret_field_types: Option<RetFieldTypes>,
    id: isize,
    children: Vec<Box<dyn Executor>>,
) -> BaseExecutorV2 {
    let executor_meta = new_executor_meta_with_ret_types(schema, ret_field_types, id, children);
    let ret = Arc::clone(&executor_meta.ret_field_types);
    BaseExecutorV2 {
        meta: executor_meta,
        stats: new_executor_stats(&vars.stmt_ctx_arc(), id),
        alloc: new_executor_chunk_allocator(vars, ret),
        killer: new_executor_killer_handler(Arc::clone(killer)),
    }
}

impl BaseExecutorV2 {
    /// Open initializes children recursively and "childrenResults" according to children's
    /// schemas.
    // go: BaseExecutorV2.Open L1
    pub async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        for child in &mut self.meta.children {
            open(ctx, child.as_mut()).await?;
        }
        Ok(())
    }

    /// Close closes all executors and release all resources.
    // go: BaseExecutorV2.Close L1
    pub async fn close(&mut self) -> Result<(), Error> {
        let mut first_err = None;
        for src in &mut self.meta.children {
            if let Err(err) = close(src.as_mut()).await
                && first_err.is_none()
            {
                first_err = Some(err);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Next fills multiple rows into a chunk.
    // go: BaseExecutorV2.Next L1
    pub async fn next(&mut self, _ctx: &ExecCtx, _req: &mut Chunk) -> Result<(), Error> {
        Ok(())
    }

    /// Detach detaches the current executor from the session context.
    // go: BaseExecutorV2.Detach L1
    pub fn detach(&self) -> Option<Box<dyn Executor>> {
        None
    }

    /// Shallow copy of `BaseExecutorV2` without children, used by executor `Detach`
    /// implementations (`Detach` attaches detached children afterwards).
    // glue: Go struct copy `*newExec = *e` in executor Detach
    pub fn clone_without_children(&self) -> BaseExecutorV2 {
        BaseExecutorV2 {
            meta: ExecutorMeta {
                schema: self.meta.schema.clone(),
                children: Vec::new(),
                ret_field_types: Arc::clone(&self.meta.ret_field_types),
                id: self.meta.id,
            },
            stats: self.stats.clone(),
            alloc: self.alloc.clone(),
            killer: self.killer.clone(),
        }
    }

    /// BuildNewBaseExecutorV2 builds a new `BaseExecutorV2` based on the configuration of the
    /// current base executor. It's used to build a new sub-executor from an existing executor.
    /// For example, the `IndexLookUpExecutor` will use this function to build
    /// `TableReaderExecutor`
    // go: BaseExecutorV2.BuildNewBaseExecutorV2 L1
    pub fn build_new_base_executor_v2(
        &self,
        stmt_runtime_stats_coll: Option<&Arc<RuntimeStatsColl>>,
        schema: Option<Schema>,
        id: isize,
        children: Vec<Box<dyn Executor>>,
    ) -> BaseExecutorV2 {
        self.build_new_base_executor_v2_with_ret_types(
            stmt_runtime_stats_coll,
            schema,
            None,
            id,
            children,
        )
    }

    /// Like [`Self::build_new_base_executor_v2`], reusing a frozen [`RetFieldTypes`] slice when
    /// provided (`rs-native-opt`).
    // glue: zero-clone RetFieldTypes sub-executor builder (rs-native-opt)
    pub fn build_new_base_executor_v2_with_ret_types(
        &self,
        stmt_runtime_stats_coll: Option<&Arc<RuntimeStatsColl>>,
        schema: Option<Schema>,
        ret_field_types: Option<RetFieldTypes>,
        id: isize,
        children: Vec<Box<dyn Executor>>,
    ) -> BaseExecutorV2 {
        let new_executor_meta =
            new_executor_meta_with_ret_types(schema, ret_field_types, id, children);

        let mut new_executor_stats = self.stats.clone();
        if let Some(coll) = stmt_runtime_stats_coll
            && id > 0
        {
            new_executor_stats.runtime_stats = Some(coll.get_basic_runtime_stats(id as i64));
        }

        let mut new_chunk_allocator = self.alloc.clone();
        new_chunk_allocator.ret_field_types = Arc::clone(&new_executor_meta.ret_field_types);
        BaseExecutorV2 {
            meta: new_executor_meta,
            stats: new_executor_stats,
            alloc: new_chunk_allocator,
            killer: self.killer.clone(),
        }
    }
}

/// BaseExecutor holds common information for executors.
///
/// Go's `ctx sessionctx.Context` is not kept (N2): executors read what they need from the
/// session when they are built.
pub struct BaseExecutor {
    pub base: BaseExecutorV2,
}

/// NewBaseExecutor creates a new BaseExecutor instance.
// go: NewBaseExecutor L2 (no session reference, N2; the SQL killer is passed in)
pub fn new_base_executor(
    vars: &SessionVars,
    killer: &Arc<SqlKiller>,
    schema: Option<Schema>,
    id: isize,
    children: Vec<Box<dyn Executor>>,
) -> BaseExecutor {
    new_base_executor_with_ret_types(vars, killer, schema, None, id, children)
}

/// Like [`new_base_executor`], reusing a frozen [`RetFieldTypes`] slice from a finalized
/// `PhysicalPlan` when provided (`rs-native-opt`).
// glue: zero-clone RetFieldTypes constructor for BaseExecutor (rs-native-opt)
pub fn new_base_executor_with_ret_types(
    vars: &SessionVars,
    killer: &Arc<SqlKiller>,
    schema: Option<Schema>,
    ret_field_types: Option<RetFieldTypes>,
    id: isize,
    children: Vec<Box<dyn Executor>>,
) -> BaseExecutor {
    BaseExecutor {
        base: new_base_executor_v2_with_ret_types(
            vars,
            killer,
            schema,
            ret_field_types,
            id,
            children,
        ),
    }
}

impl BaseExecutor {
    /// Ctx return ```sessionctx.Context``` of Executor
    ///
    /// Executors do not hold the session (N2): the statement context is what they share
    /// with it.
    // go: BaseExecutor.Ctx L2 (the statement context, not the session: N2)
    pub fn ctx(&self) -> Option<&Arc<StatementContext>> {
        self.base.stats.stmt_ctx.as_ref()
    }

    /// UpdateDeltaForTableID updates the delta info for the table with tableID.
    ///
    /// The write path's table delta (`TransactionContext.UpdateDeltaForTable`, block X: not
    /// ported, tidb-rs is read-only).
    // go: BaseExecutor.UpdateDeltaForTableID L2 (boundary stub, blocked-by:X)
    pub fn update_delta_for_table_id(&self, id: i64) -> Result<(), Error> {
        let _ = id;
        Err(blocked("X", "table delta of the write path"))
    }

    /// GetSysSession gets a system session context from executor (block X: read-only
    /// SHOW / INFORMATION_SCHEMA executors use direct `PlanCtx` / domain readers instead of
    /// Go's internal-SQL system session pool).
    // go: BaseExecutor.GetSysSession L2 (boundary stub, blocked-by:X: Go internal-SQL system session pool not used on read-only node)
    pub fn get_sys_session(&self) -> Result<(), Error> {
        Err(blocked("X", "the domain's system session pool"))
    }

    /// ReleaseSysSession releases a system session context to executor (block X: see
    /// [`Self::get_sys_session`]).
    // go: BaseExecutor.ReleaseSysSession L2 (boundary stub, blocked-by:X: Go internal-SQL system session pool not used on read-only node)
    pub fn release_sys_session(&self) -> Result<(), Error> {
        Err(blocked("X", "the domain's system session pool"))
    }
}

/// TryNewCacheChunk tries to get a cached chunk
// go: TryNewCacheChunk L1
pub fn try_new_cache_chunk(e: &dyn Executor) -> Chunk {
    e.new_chunk()
}

/// RetTypes returns all output column types.
// go: RetTypes L1
pub fn ret_types(e: &dyn Executor) -> &[Arc<FieldType>] {
    e.ret_field_types()
}

/// NewFirstChunk creates a new chunk to buffer current executor's result.
// go: NewFirstChunk L1
pub fn new_first_chunk(e: &dyn Executor) -> Chunk {
    chunk::new(
        e.ret_field_types(),
        e.init_cap().max(0) as usize,
        e.max_chunk_size().max(0) as usize,
    )
}

/// Open is a wrapper function on e.Open(), it handles some common codes.
// go: Open L2 (panics are caught at the task boundary, M-PANIC)
pub async fn open(ctx: &ExecCtx, e: &mut dyn Executor) -> Result<(), Error> {
    e.open(ctx).await
}

/// Next is a wrapper function on e.Next(), it handles some common codes.
// go: Next L2 (panics are caught at the task boundary, M-PANIC)
pub async fn next(ctx: &ExecCtx, e: &mut dyn Executor, req: &mut Chunk) -> Result<(), Error> {
    let _trace_region = ctx
        .trace_span
        .as_ref()
        .map(|s| s.start_region(format!("{}.Next", e.go_type_name())));
    let next_ctx;
    let ctx = if let Some(span) = _trace_region.as_ref().and_then(|r| r.span_cloned()) {
        next_ctx = ctx.with_trace_span(Some(span));
        &next_ctx
    } else {
        ctx
    };
    let start = e.runtime_stats().map(|_| Instant::now());

    let result = async {
        e.handle_sql_killer_signal()?;
        ctx.checkpoint().await?;

        e.register_sql_and_plan_in_exec_for_top_sql();
        e.next(ctx, req).await?;

        // recheck whether the session/query is killed during the Next()
        e.handle_sql_killer_signal()
    }
    .await;
    if let (Some(start), Some(stats)) = (start, e.runtime_stats()) {
        stats.record(start.elapsed().as_nanos() as i64, req.num_rows() as i64);
    }
    result
}

/// Close is a wrapper function on e.Close(), it handles some common codes.
// go: Close L2 (panics are caught at the task boundary, M-PANIC)
pub async fn close(e: &mut dyn Executor) -> Result<(), Error> {
    e.close().await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::{Column, Schema};
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_sessionctx::variable::session::SessionVars;
    use tidb_types::field_type::new_field_type;

    use super::{RetFieldTypes, new_base_executor_v2, new_base_executor_v2_with_ret_types};

    /// Go assigns `cols[i].RetType` to `retFieldTypes[i]` and gives the same slice to the
    /// chunk allocator: no `FieldType` is copied (N13 §8).
    #[test]
    fn ret_field_types_share_the_schema_types() {
        let vars = SessionVars::new(Box::new(crate::adapter::tests::Acc));
        let schema = Schema {
            columns: (0..3)
                .map(|i| {
                    Arc::new(Column {
                        unique_id: i,
                        ret_type: Arc::new(new_field_type(TypeLonglong)),
                        ..Column::default()
                    })
                })
                .collect(),
            ..Schema::default()
        };
        let b = new_base_executor_v2(
            &vars,
            &SqlKiller::new(),
            Some(schema.clone()),
            1,
            Vec::new(),
        );
        assert!(Arc::ptr_eq(
            &b.meta.ret_field_types,
            &b.alloc.ret_field_types
        ));
        for (t, c) in b.meta.ret_field_types().iter().zip(&schema.columns) {
            assert!(Arc::ptr_eq(t, &c.ret_type));
        }
        let nb = b.build_new_base_executor_v2(None, Some(schema.clone()), 2, Vec::new());
        assert!(Arc::ptr_eq(
            &nb.meta.ret_field_types,
            &nb.alloc.ret_field_types
        ));
        assert!(Arc::ptr_eq(
            &nb.meta.ret_field_types()[0],
            &schema.columns[0].ret_type
        ));
        assert_eq!(b.alloc.new_chunk().num_cols(), 3);

        // Passing a frozen RetFieldTypes shares the Arc directly without rebuilding the slice.
        let sealed: RetFieldTypes = schema
            .columns
            .iter()
            .map(|c| Arc::clone(&c.ret_type))
            .collect();
        let b_sealed = new_base_executor_v2_with_ret_types(
            &vars,
            &SqlKiller::new(),
            Some(schema.clone()),
            Some(Arc::clone(&sealed)),
            3,
            Vec::new(),
        );
        assert!(Arc::ptr_eq(&b_sealed.meta.ret_field_types, &sealed));
        assert!(Arc::ptr_eq(&b_sealed.alloc.ret_field_types, &sealed));

        // Length mismatch falls back safely to deriving from schema.
        let short: RetFieldTypes = vec![Arc::clone(&schema.columns[0].ret_type)].into();
        let b_mismatch = new_base_executor_v2_with_ret_types(
            &vars,
            &SqlKiller::new(),
            Some(schema.clone()),
            Some(short),
            4,
            Vec::new(),
        );
        assert_eq!(b_mismatch.meta.ret_field_types().len(), 3);
    }
}
