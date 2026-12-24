//! go-file: pkg/server/internal/resultset/resultset.go
//!
//! The protocol's view of a statement's rows: the session's result
//! ([`tidb_session::exec_result::ExecStmtResult`], Go's `sqlexec.RecordSet`) plus the column
//! definitions derived from its fields. The record set lives in the session (D05.3 spec
//! §2.3), so every call takes the session; Go's `finishLock` (a cursor's `Finish` racing a
//! `Next`) has nothing to guard: the connection owns both.

use std::any::Any;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_executor::staticrecordset::CursorRecordSet;
use tidb_parser::types::FieldType;
use tidb_session::Session;
use tidb_session::exec_result::{ExecStmtResult, TryDetachOutcome};

use crate::column::{CachedColumnMeta, Info, convert_column_info};
use crate::driver::{self, QueryCtx, TryDetachResult};

/// `tidbResultSet`.
pub struct ResultSet {
    record_set: Option<ExecStmtResult>,
    columns: Option<Arc<Vec<Info>>>,
    cached_meta: Option<Arc<CachedColumnMeta>>,
    closed: bool,
}

impl ResultSet {
    /// New creates a new result set. Go also takes the prepared statement, whose point-get
    /// cache keeps the column definitions between executions: the plan cache's
    /// `PointGet.ColumnInfos` is D13.1 (prepared-statement planning), so nothing is cached
    /// on `PlanCacheStmt` (ruling R19/R20). Immutable `PlanCacheValue`-scoped column metadata
    /// is resolved lazily through [`ResultSet::columns`] / [`ResultSet::cached_column_meta`].
    // go: New L2 (no prepared statement: R19/R20 forbids PlanCacheStmt column cache)
    pub fn new(record_set: ExecStmtResult) -> ResultSet {
        ResultSet {
            record_set: Some(record_set),
            columns: None,
            cached_meta: None,
            closed: false,
        }
    }

    // glue: the record set until Close
    fn rs(&mut self) -> Result<&mut ExecStmtResult, Error> {
        self.record_set
            .as_mut()
            .ok_or_else(|| Error::plain("the result set is closed"))
    }

    // go: tidbResultSet.NewChunk L1
    pub fn new_chunk(&mut self) -> Result<Chunk, Error> {
        self.rs()?.new_chunk()
    }

    // glue: per-connection result chunk reuse (#1415)
    pub fn reuse_or_new_chunk(&mut self, cached: &mut Option<Chunk>) -> Result<Chunk, Error> {
        self.rs()?.reuse_or_new_chunk(cached)
    }

    // go: tidbResultSet.Next L1
    pub async fn next(&mut self, se: &mut Session, req: &mut Chunk) -> Result<(), Error> {
        self.rs()?.next(se, req).await
    }

    // go: tidbResultSet.Finish L1
    pub async fn finish(&mut self, se: &mut Session) -> Result<(), Error> {
        match self.record_set.as_mut() {
            Some(rs) => rs.finish(se).await,
            None => Ok(()),
        }
    }

    /// Close closes the result set; Go logs the record set's error (`terror.Call`), which
    /// is returned here for the caller to log.
    // go: tidbResultSet.Close L1
    pub async fn close(&mut self, se: &mut Session) -> Result<(), Error> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        match self.record_set.take() {
            Some(rs) => rs.close(se).await,
            None => Ok(()),
        }
    }

    // go: tidbResultSet.IsClosed L1
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// `OnFetchReturned` implements `FetchNotifier::on_fetch_returned`.
    // go: tidbResultSet.OnFetchReturned L2 (the session is passed in: the record set's slow log needs it)
    pub fn on_fetch_returned(&mut self, se: &mut Session) {
        if let Some(rs) = self.record_set.as_ref() {
            rs.on_fetch_returned(se);
        }
    }

    /// Resolves and memoizes `self.columns` (and `self.cached_meta` when backed by an eligible
    /// `PlanCacheValue`), validating `default_db` when any output column lacks an explicit DB.
    // glue: shared PlanCacheValue column metadata resolution (#658)
    fn resolve_columns(&mut self, se: &Session) -> Result<(), Error> {
        if self.columns.is_some() {
            return Ok(());
        }
        let current_db = se.vars().current_db.as_str();
        if let Some(slot) = self.rs()?.plan_cache_col_slot(se)? {
            if let Some(any_meta) = slot.inner.get()
                && let Some(meta) = any_meta.downcast_ref::<CachedColumnMeta>()
                && meta.matches_default_db(current_db)
            {
                let meta_arc = Arc::clone(any_meta)
                    .downcast::<CachedColumnMeta>()
                    .expect("checked downcast_ref above");
                self.columns = Some(Arc::clone(&meta_arc.columns));
                self.cached_meta = Some(meta_arc);
                return Ok(());
            }
            if slot.inner.get().is_none() {
                let fields = self.rs()?.fields_arc(se)?;
                let depends_on_default_db = self.rs()?.output_names_depend_on_default_db(se)?;
                let columns: Arc<Vec<Info>> =
                    Arc::new(fields.iter().map(convert_column_info).collect::<Vec<_>>());
                // S1 memory-accounting bound: skip populating the slot when a default-DB-dependent
                // plan runs under a DB name longer than the planner's reserved per-column padding,
                // so `PlanCacheValue::memory_usage()` stays a strict upper bound on actual heap.
                if depends_on_default_db
                    && current_db.len()
                        > tidb_sessionctx::stmtctx::PlanCacheColSlot::MAX_CACHED_DEFAULT_DB_LEN
                {
                    self.columns = Some(columns);
                    return Ok(());
                }
                let built = Arc::new(CachedColumnMeta::new(
                    if depends_on_default_db {
                        current_db.to_owned()
                    } else {
                        String::new()
                    },
                    depends_on_default_db,
                    Arc::clone(&columns),
                ));
                let stored = slot
                    .inner
                    .get_or_init(|| Arc::clone(&built) as Arc<dyn Any + Send + Sync>);
                if let Some(meta) = stored.downcast_ref::<CachedColumnMeta>()
                    && meta.matches_default_db(current_db)
                {
                    let meta_arc = Arc::clone(stored)
                        .downcast::<CachedColumnMeta>()
                        .expect("checked downcast_ref above");
                    self.columns = Some(Arc::clone(&meta_arc.columns));
                    self.cached_meta = Some(meta_arc);
                    return Ok(());
                }
                self.columns = Some(columns);
                return Ok(());
            }
        }
        let fields = self.rs()?.fields_arc(se)?;
        self.columns = Some(Arc::new(
            fields.iter().map(convert_column_info).collect::<Vec<_>>(),
        ));
        Ok(())
    }

    /// Columns gets result columns.
    // go: tidbResultSet.Columns L2 (per-PlanCacheValue Arc<Vec<Info>> cache; R19/R20: never cached on PlanCacheStmt)
    pub fn columns(&mut self, se: &Session) -> Result<&[Info], Error> {
        self.resolve_columns(se)?;
        Ok(self.columns.as_deref().map_or(&[], Vec::as_slice))
    }

    /// Returns the result columns as a shared `Arc<Vec<Info>>` without cloning (`rs-native-opt`, #658).
    // glue: zero-clone Arc accessor for ResultSet::columns
    pub fn columns_arc(&mut self, se: &Session) -> Result<Arc<Vec<Info>>, Error> {
        self.resolve_columns(se)?;
        Ok(self
            .columns
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::new(Vec::new())))
    }

    /// Returns per-`PlanCacheValue` cached column metadata and pre-serialized wire-packet cache
    /// when eligible (`rs-native-opt`, #658).
    // glue: per-PlanCacheValue CachedColumnMeta accessor for ClientConn::write_chunks_with_cancel
    pub fn cached_column_meta(
        &mut self,
        se: &Session,
    ) -> Result<Option<Arc<CachedColumnMeta>>, Error> {
        self.resolve_columns(se)?;
        Ok(self.cached_meta.as_ref().map(Arc::clone))
    }

    /// The cached column definitions, moved out without cloning when unique (empty if `columns`
    /// was never called).
    // glue: hands the definitions sent to the router (`ResultPackets.infos`) without a copy when unique
    pub fn take_columns(&mut self) -> Vec<Info> {
        self.columns
            .take()
            .map(|cols| Arc::try_unwrap(cols).unwrap_or_else(|shared| (*shared).clone()))
            .unwrap_or_default()
    }

    // go: tidbResultSet.FieldTypes L1
    pub fn field_types(&mut self, se: &Session) -> Result<Vec<FieldType>, Error> {
        Ok(self
            .rs()?
            .fields_arc(se)?
            .iter()
            .map(|f| f.column_type.clone())
            .collect())
    }

    /// TryDetach creates a session-independent [`DetachedResultSet`] for lazy cursor fetch
    /// (`COM_STMT_FETCH`) if the underlying executor supports detaching.
    // go: tidbResultSet.TryDetach L1
    pub async fn try_detach(&mut self, se: &mut Session) -> Result<TryDetachResult, Error> {
        match self.rs()?.try_detach(se).await? {
            TryDetachOutcome::NotDetached => Ok(TryDetachResult::NotDetached),
            TryDetachOutcome::Detached(crs) => {
                self.closed = true;
                self.record_set = None;
                Ok(TryDetachResult::Detached(Box::new(DetachedResultSet::new(
                    crs,
                ))))
            }
            TryDetachOutcome::DetachedFinishFailed(err) => {
                self.closed = true;
                self.record_set = None;
                Ok(TryDetachResult::DetachedFinishFailed(err))
            }
        }
    }
}

/// Session-independent [`driver::ResultSet`] wrapping a detached [`CursorRecordSet`].
pub struct DetachedResultSet {
    record_set: Option<CursorRecordSet>,
    columns: Arc<Vec<Info>>,
    field_types: Vec<FieldType>,
    closed: bool,
}

impl DetachedResultSet {
    // glue: construct DetachedResultSet from CursorRecordSet
    pub fn new(crs: CursorRecordSet) -> Self {
        let fields = crs.fields();
        let columns: Arc<Vec<Info>> = Arc::new(fields.iter().map(convert_column_info).collect());
        let field_types = fields.iter().map(|f| f.column_type.clone()).collect();
        Self {
            record_set: Some(crs),
            columns,
            field_types,
            closed: false,
        }
    }
}

#[async_trait]
impl driver::ResultSet for DetachedResultSet {
    // glue: DetachedResultSet::new_chunk
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        let rs = self
            .record_set
            .as_ref()
            .ok_or_else(|| Error::plain("the result set is closed"))?;
        rs.new_chunk(None)
    }

    // glue: DetachedResultSet::next (session-independent)
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        let rs = self
            .record_set
            .as_mut()
            .ok_or_else(|| Error::plain("the result set is closed"))?;
        rs.next(req).await
    }

    // glue: DetachedResultSet::finish (autocommit txn already finished at detach time)
    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    // glue: DetachedResultSet::close (closes cursor handle and detached executor)
    async fn close(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if let Some(mut rs) = self.record_set.take() {
            return rs.close().await;
        }
        Ok(())
    }

    // glue: DetachedResultSet::is_closed
    fn is_closed(&self) -> bool {
        self.closed
    }

    // glue: DetachedResultSet::columns
    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.columns)
    }

    // glue: DetachedResultSet::columns_arc
    fn columns_arc(&mut self, _ctx: &dyn QueryCtx) -> Result<Arc<Vec<Info>>, Error> {
        Ok(Arc::clone(&self.columns))
    }

    // glue: DetachedResultSet::field_types
    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.field_types.clone())
    }
}
