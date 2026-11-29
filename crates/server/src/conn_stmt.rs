//! go-file: pkg/server/conn_stmt.go
//!
//! Prepared statement and server-side cursor command handlers (`COM_STMT_PREPARE`,
//! `COM_STMT_EXECUTE`, `COM_STMT_SEND_LONG_DATA`, `COM_STMT_CLOSE`, `COM_STMT_RESET`,
//! `COM_STMT_FETCH`, and `COM_SET_OPTION`).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use tidb_base::{Error, errors, go_args, mysql, redact};
use tidb_execdetails::execdetails::StmtExecDetails;
use tidb_expression::param::BinaryParam;
use tidb_memory::action::{DefCursorFetchSpillPriority, new_action_with_priority};
use tidb_memory::tracker::LabelForCursorFetch;
use tidb_planner::core::plan_cache_utils::PlanCacheStmtRef;
use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;

use crate::conn::{ClientConn, should_install_connection_alive_during_execute};
use crate::cursor::{
    CursorResultSet, CursorRowContainer, CursorRowContainerReader, wrap_with_lazy_cursor,
    wrap_with_row_container_cursor,
};
use crate::driver::{PreparedStatement, ResultSet};
use crate::dump;
use crate::params::parse_binary_params;
use crate::parse;

impl ClientConn {
    /// Handles `COM_STMT_PREPARE` (`0x16`): prepares `sql` on the session context, writes the
    /// prepare OK packet followed by parameter and column metadata packets (and EOF markers for
    /// legacy clients without `CLIENT_DEPRECATE_EOF`), matching Go `conn_stmt.go:72-135`.
    // go: clientConn.HandleStmtPrepare L1
    pub async fn handle_stmt_prepare(&mut self, sql: &str) -> Result<(), Error> {
        let (stmt_id, columns, params) = match self.ctx.as_deref_mut() {
            Some(ctx) => ctx.prepare(sql).await?,
            None => return Err(errors::new("clientConn has no QueryCtx")),
        };

        let mut data = Vec::with_capacity(128);
        data.resize(4, 0);

        // status ok
        data.push(0);
        // stmt id
        dump::uint32(&mut data, stmt_id);
        // number columns
        dump::uint16(&mut data, u16::try_from(columns.len()).unwrap_or(u16::MAX));
        // number params
        dump::uint16(&mut data, u16::try_from(params.len()).unwrap_or(u16::MAX));
        // filler [00]
        data.push(0);
        // warning count
        data.extend_from_slice(&[0, 0]);

        self.write_packet(&mut data).await?;

        self.init_result_encoder();
        let write_meta: Result<(), Error> = async {
            if !params.is_empty() {
                for param in &params {
                    data.truncate(4);
                    param.dump(&mut data, self.rs_encoder.as_mut());
                    self.write_packet(&mut data).await?;
                }
                if self.capability() & mysql::ClientDeprecateEOF == 0 {
                    let status = self.ctx.as_ref().map_or(0, |c| c.status());
                    self.write_eof(status, None).await?;
                }
            }

            if !columns.is_empty() {
                for col in &columns {
                    data.truncate(4);
                    col.dump(&mut data, self.rs_encoder.as_mut());
                    self.write_packet(&mut data).await?;
                }
                if self.capability() & mysql::ClientDeprecateEOF == 0 {
                    let status = self.ctx.as_ref().map_or(0, |c| c.status());
                    self.write_eof(status, None).await?;
                }
            }
            Ok(())
        }
        .await;
        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }
        write_meta?;

        self.flush(None).await
    }

    /// Handles `COM_STMT_EXECUTE` (`0x17`): validates cursor flags, parses binary parameters
    /// (with saved `param_types` reuse and `SEND_LONG_DATA` limit checks), resets bound long data,
    /// and executes the prepared statement, matching Go `conn_stmt.go:137-233`.
    // go: clientConn.handleStmtExecute L2 (omits runtime/trace region and extension hook)
    pub async fn handle_stmt_execute(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() < 9 {
            return Err(mysql::ErrMalformPacket.clone());
        }
        let mut pos = 0usize;
        let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        pos += 4;

        let Some(mut stmt) = self
            .ctx
            .as_deref_mut()
            .and_then(|ctx| ctx.take_statement(stmt_id))
        else {
            return Err(crate::err::mysql_sql_error(mysql::new_err(
                mysql::ErrUnknownStmtHandler,
                go_args!(stmt_id.to_string(), "stmt_execute"),
            )));
        };

        let flag = data[pos] as isize;
        pos += 1;

        let mut use_cursor = false;
        let exec_res: Result<(), Error> = async {
            if flag & mysql::CursorTypeReadOnly > 0 {
                use_cursor = true;
            }
            if flag & mysql::CursorTypeForUpdate > 0 {
                return Err(crate::err::mysql_sql_error(mysql::new_errf(
                    mysql::ErrUnknown,
                    "unsupported flag: CursorTypeForUpdate",
                    &[],
                    vec![],
                )));
            }
            if flag & mysql::CursorTypeScrollable > 0 {
                return Err(crate::err::mysql_sql_error(mysql::new_errf(
                    mysql::ErrUnknown,
                    "unsupported flag: CursorTypeScrollable",
                    &[],
                    vec![],
                )));
            }

            if use_cursor && let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.set_status_flag(mysql::ServerStatusCursorExists, true);
            }
            // skip iteration-count, always 1
            pos += 4;

            self.init_input_encoder();
            let num_params = stmt.num_params();
            let mut args = vec![BinaryParam::default(); num_params];
            if num_params > 0 {
                let null_bitmap_len = (num_params + 7) >> 3;
                if data.len() < pos + null_bitmap_len + 1 {
                    return Err(mysql::ErrMalformPacket.clone());
                }
                let null_bitmaps = &data[pos..pos + null_bitmap_len];
                pos += null_bitmap_len;

                // new param bound flag
                let param_values = if data[pos] == 1 {
                    pos += 1;
                    if data.len() < pos + (num_params << 1) {
                        return Err(mysql::ErrMalformPacket.clone());
                    }
                    let param_types = &data[pos..pos + (num_params << 1)];
                    pos += num_params << 1;
                    // Save parameter types for subsequent executes with new-params-bound-flag == 0.
                    stmt.set_params_type(param_types.to_vec());
                    &data[pos..]
                } else {
                    &data[pos + 1..]
                };

                let mut parse_err = match self.ctx.as_deref() {
                    Some(ctx) => stmt.check_long_data_size(ctx),
                    None => Err(errors::new("clientConn has no QueryCtx")),
                };
                if parse_err.is_ok() {
                    parse_err = parse_binary_params(
                        &mut args,
                        stmt.bound_params(),
                        null_bitmaps,
                        stmt.get_params_type(),
                        param_values,
                        self.input_decoder.as_ref(),
                    );
                }
                // Always reset bound long data after reading it, even on error.
                if let Some(ctx) = self.ctx.as_deref_mut()
                    && let Err(err_reset) = stmt.reset(ctx).await
                {
                    tidb_base::log_warn!(
                        "fail to reset statement in EXECUTE command",
                        "conn" => self.connection_id,
                        "error" => &err_reset,
                    );
                }
                if let Err(err) = parse_err {
                    return Err(errors::annotate(
                        err,
                        self.prepared_stmt_to_string_with(stmt_id, Some(&*stmt)),
                    ));
                }
            }

            self.execute_plan_cache_stmt(&mut *stmt, args, use_cursor)
                .await
        }
        .await;

        if use_cursor && let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_status_flag(mysql::ServerStatusCursorExists, false);
        }
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.put_statement(stmt);
        }
        exec_res
    }

    /// Runs a prepared statement with per-statement execution details (`conn_stmt.go:235-269`).
    // go: clientConn.executePlanCacheStmt L2 (omits TiFlash fallback; write-txn retry delegates to OnStmtErrorForNextAction)
    pub async fn execute_plan_cache_stmt(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        args: Vec<BinaryParam>,
        use_cursor: bool,
    ) -> Result<(), Error> {
        let mut stmt_detail = StmtExecDetails::default();
        let (retryable, err) = self
            .execute_prepared_stmt_and_write_result(stmt, &args, use_cursor, &mut stmt_detail)
            .await;
        if let Err(err) = err {
            let (action, txn_res) = match self.ctx.as_deref_mut() {
                Some(ctx) => ctx.on_stmt_error_for_next_action(
                    tidb_sessiontxn::StmtErrorHandlePoint::StmtErrAfterQuery,
                    err.clone(),
                ),
                None => tidb_sessiontxn::error_action(err.clone()),
            };
            txn_res?;
            if retryable && action == tidb_sessiontxn::StmtErrorAction::StmtActionRetryReady {
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.set_retrying(true);
                }
                let (_retryable2, retry_res) = self
                    .execute_prepared_stmt_and_write_result(
                        stmt,
                        &args,
                        use_cursor,
                        &mut stmt_detail,
                    )
                    .await;
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.set_retrying(false);
                }
                return retry_res;
            }
            // TiFlash fallback on ErrTiFlashServerTimeout / IsolationReadEngines is omitted (L2 above).
            return Err(err);
        }
        Ok(())
    }

    /// Evaluates binary arguments, clears any left-over active cursor, executes `stmt`, and
    /// streams either cursor metadata or binary rows to the client (`conn_stmt.go:273-371`).
    ///
    /// Strictly obeys `R19` / `R20`: never calls `SetPreparedStmt` or caches column metadata
    /// across re-executions.
    // go: clientConn.executePreparedStmtAndWriteResult L2 (R19/R20: omits SetPreparedStmt column metadata cache)
    pub async fn execute_prepared_stmt_and_write_result(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        args: &[BinaryParam],
        use_cursor: bool,
        stmt_detail: &mut StmtExecDetails,
    ) -> (bool, Result<(), Error>) {
        let stmt_id = stmt.id();

        // First, clear any left-over cursor on this statement when opening a new cursor.
        if use_cursor && stmt.get_cursor_active() {
            if let Some(mut old_rs) = stmt.take_result_set()
                && let Some(ctx) = self.ctx.as_deref_mut()
            {
                old_rs.get_row_iterator().close(ctx).await;
            }
            if let Some(rc) = stmt.get_row_container().cloned() {
                let _ = rc.get_mem_tracker().detach();
                let _ = rc.get_disk_tracker().detach();
                if let Err(err) = rc.close() {
                    tidb_base::log_error!(
                        "Fail to close rowContainer before executing statement. May cause resource leak",
                        "conn" => self.connection_id,
                        "error" => &err,
                    );
                }
                stmt.store_row_container(None);
            }
            stmt.store_result_set(None);
            stmt.set_cursor_active(false);
        }

        // Check whether connection-alive probe should run during execution.
        let checking_alive = stmt
            .cache_stmt_id()
            .and_then(|cache_id| self.prepared_stmt_id_to_cache_prepared_stmt(cache_id).0)
            .is_some_and(|ps| {
                self.ctx
                    .as_ref()
                    .and_then(|c| c.as_tidb_session())
                    .is_some_and(|se| {
                        let guard = ps.lock();
                        should_install_connection_alive_during_execute(
                            &guard.prepared_ast.stmt,
                            se.vars(),
                        )
                    })
            });
        let mut clear_alive = if checking_alive {
            Some(self.set_sql_killer_connection_alive())
        } else {
            None
        };

        // Evaluate binary parameters into typed Datums via ExecBinaryParam.
        let type_ctx = self.ctx.as_ref().map_or_else(
            || tidb_types::context::DefaultStmtNoWarningContext.clone(),
            |c| c.type_ctx(),
        );
        let datums = match tidb_expression::util::exec_binary_param(&type_ctx, args) {
            Ok(consts) => consts.into_iter().map(|c| c.value).collect::<Vec<_>>(),
            Err(err) => {
                if let Some(clear) = clear_alive.take() {
                    clear();
                }
                if let Some(ctx) = self.ctx.as_ref() {
                    ctx.detach_mem_disk_tracker();
                }
                return (
                    true,
                    Err(errors::annotate(
                        err,
                        self.prepared_stmt_to_string_with(stmt_id, Some(&*stmt)),
                    )),
                );
            }
        };

        let exec_res = match self.ctx.as_deref_mut() {
            Some(ctx) => stmt.execute(ctx, datums).await,
            None => Err(errors::new("clientConn has no QueryCtx")),
        };

        let mut rs = match exec_res {
            Ok(Some(rs)) => {
                if !checking_alive {
                    clear_alive = Some(self.set_sql_killer_connection_alive());
                }
                rs
            }
            Ok(None) => {
                if let Some(clear) = clear_alive.take() {
                    clear();
                }
                if use_cursor && let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.set_status_flag(mysql::ServerStatusCursorExists, false);
                }
                return (false, self.write_ok(Some(stmt_detail)).await);
            }
            Err(err) => {
                if let Some(clear) = clear_alive.take() {
                    clear();
                }
                if let Some(ctx) = self.ctx.as_ref() {
                    ctx.detach_mem_disk_tracker();
                }
                return (
                    true,
                    Err(errors::annotate(
                        err,
                        self.prepared_stmt_to_string_with(stmt_id, Some(&*stmt)),
                    )),
                );
            }
        };

        // R19 / R20: deliberately do NOT call rs.SetPreparedStmt(planCacheStmt) so column
        // metadata is always freshly computed from this execution's result fields.

        if use_cursor {
            let (_lazy, res) = self.execute_with_cursor(stmt, rs).await;
            if let Some(clear) = clear_alive.take() {
                clear();
            }
            return (false, res);
        }

        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        let (retryable, write_res) = self
            .write_result_set(&mut *rs, true, status, 0, Some(stmt_detail))
            .await;
        if let Some(ctx) = self.ctx.as_deref_mut() {
            let _ = rs.close(ctx).await;
        }
        if let Some(clear) = clear_alive.take() {
            clear();
        }
        if let Err(err) = write_res {
            return (
                retryable,
                Err(errors::annotate(
                    err,
                    self.prepared_stmt_to_string_with(stmt_id, Some(&*stmt)),
                )),
            );
        }
        (false, Ok(()))
    }

    /// Opens a server-side cursor on `stmt` for `rs`: attempts lazy detached cursor fetch when
    /// `tidb_enable_lazy_cursor_fetch` is enabled, otherwise materializes all rows into a
    /// spillable [`CursorRowContainer`] and closes `rs` (`conn_stmt.go:373-460`).
    // go: clientConn.executeWithCursor L1
    pub async fn execute_with_cursor(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        mut rs: Box<dyn ResultSet>,
    ) -> (bool, Result<(), Error>) {
        let enable_lazy = self
            .ctx
            .as_ref()
            .is_some_and(|c| c.enable_lazy_cursor_fetch());
        if enable_lazy {
            let (ok, returned_rs, lazy_res) = self.execute_with_lazy_cursor(stmt, rs).await;
            if ok {
                return (true, lazy_res);
            }
            rs = returned_rs.expect("execute_with_lazy_cursor returns rs when ok is false");
        }

        self.init_result_encoder();

        let (field_types, max_chunk_size, mem_root, disk_root) = {
            let Some(ctx) = self.ctx.as_deref() else {
                if let Some(enc) = self.rs_encoder.as_mut() {
                    enc.clean();
                }
                return (false, Err(errors::new("clientConn has no QueryCtx")));
            };
            let fts = match rs.field_types(ctx) {
                Ok(fts) => fts,
                Err(err) => {
                    if let Some(ctx_mut) = self.ctx.as_deref_mut() {
                        let _ = rs.close(ctx_mut).await;
                    }
                    if let Some(enc) = self.rs_encoder.as_mut() {
                        enc.clean();
                    }
                    return (false, Err(err));
                }
            };
            (
                fts,
                ctx.max_chunk_size(),
                ctx.mem_tracker(),
                ctx.disk_tracker(),
            )
        };

        let row_container = CursorRowContainer::new(field_types.clone(), max_chunk_size);
        if let Some(mem_root) = mem_root.as_ref() {
            let _ = row_container.get_mem_tracker().attach_to(mem_root);
            let _ = row_container
                .get_mem_tracker()
                .set_label(LabelForCursorFetch);
        }
        if let Some(disk_root) = disk_root.as_ref() {
            let _ = row_container.get_disk_tracker().attach_to(disk_root);
            let _ = row_container
                .get_disk_tracker()
                .set_label(LabelForCursorFetch);
        }
        if EnableTmpStorageOnOOM.load(Ordering::SeqCst)
            && let Some(mem_root) = mem_root.as_ref()
        {
            let action =
                new_action_with_priority(row_container.action_spill(), DefCursorFetchSpillPriority);
            mem_root.fallback_old_and_set_new_action(Some(action));
        }
        // Store row_container in stmt immediately so it is cleaned up even if execution unwinds.
        stmt.store_row_container(Some(Arc::clone(&row_container)));

        let eager_res: Result<(), Error> = async {
            loop {
                let mut chk = rs.new_chunk()?;
                {
                    let Some(ctx) = self.ctx.as_deref_mut() else {
                        return Err(errors::new("clientConn has no QueryCtx"));
                    };
                    rs.next(ctx, &mut chk).await?;
                }
                if chk.num_rows() == 0 {
                    break;
                }
                row_container.add(chk)?;
            }

            let columns = {
                let Some(ctx) = self.ctx.as_deref() else {
                    return Err(errors::new("clientConn has no QueryCtx"));
                };
                rs.columns(ctx)?.to_vec()
            };

            let reader = CursorRowContainerReader::new(Arc::clone(&row_container));
            let mut crs = wrap_with_row_container_cursor(None, columns, field_types, reader);
            rs.on_fetch_returned();
            crs.on_fetch_returned();

            self.write_execute_result_with_cursor(stmt, crs).await
        }
        .await;

        if let Some(ctx) = self.ctx.as_deref_mut() {
            let _ = rs.close(ctx).await;
        }
        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }

        if let Err(err) = eager_res {
            stmt.store_row_container(None);
            let _ = row_container.get_mem_tracker().detach();
            let _ = row_container.get_disk_tracker().detach();
            if let Err(close_err) = row_container.close() {
                tidb_base::log_error!(
                    "Fail to close rowContainer in error handler. May cause resource leak",
                    "conn" => self.connection_id,
                    "original-error" => &err,
                    "close-error" => &close_err,
                );
            }
            return (false, Err(err));
        }

        (false, Ok(()))
    }

    /// Attempts to detach `rs` and wrap it in a lazy cursor (`conn_stmt.go:466-476`).
    ///
    /// Returns `(false, Some(rs), Ok(()))` when `rs` cannot detach so the caller can fall back
    /// to eager materialization, or `(true, None, res)` once `rs` has been taken for lazy cursor
    /// execution.
    // go: clientConn.executeWithLazyCursor L1
    pub async fn execute_with_lazy_cursor(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        mut rs: Box<dyn ResultSet>,
    ) -> (bool, Option<Box<dyn ResultSet>>, Result<(), Error>) {
        let detached = match self.ctx.as_deref() {
            Some(ctx) => rs.try_detach(ctx),
            None => {
                return (
                    false,
                    Some(rs),
                    Err(errors::new("clientConn has no QueryCtx")),
                );
            }
        };
        match detached {
            Ok(true) => {}
            Ok(false) => return (false, Some(rs), Ok(())),
            Err(err) => return (false, Some(rs), Err(err)),
        }

        let (columns, field_types, init_chunk_size, max_chunk_size) = {
            let Some(ctx) = self.ctx.as_deref() else {
                return (true, None, Err(errors::new("clientConn has no QueryCtx")));
            };
            let cols = match rs.columns(ctx) {
                Ok(c) => c.to_vec(),
                Err(err) => {
                    if let Some(ctx_mut) = self.ctx.as_deref_mut() {
                        let _ = rs.close(ctx_mut).await;
                    }
                    return (true, None, Err(err));
                }
            };
            let fts = match rs.field_types(ctx) {
                Ok(f) => f,
                Err(err) => {
                    if let Some(ctx_mut) = self.ctx.as_deref_mut() {
                        let _ = rs.close(ctx_mut).await;
                    }
                    return (true, None, Err(err));
                }
            };
            (cols, fts, ctx.init_chunk_size(), ctx.max_chunk_size())
        };

        self.init_result_encoder();
        let crs = wrap_with_lazy_cursor(rs, columns, field_types, init_chunk_size, max_chunk_size);
        let res = self.write_execute_result_with_cursor(stmt, crs).await;
        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }
        (true, None, res)
    }

    /// Stores `rs` on `stmt`, activates the cursor, and sends column metadata + EOF (carrying
    /// `SERVER_STATUS_CURSOR_EXISTS`) to the client (`conn_stmt.go:480-502`).
    // go: clientConn.writeExecuteResultWithCursor L1
    pub async fn write_execute_result_with_cursor(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        mut rs: Box<dyn CursorResultSet>,
    ) -> Result<(), Error> {
        let columns = match self.ctx.as_deref() {
            Some(ctx) => rs.columns(ctx)?.to_vec(),
            None => return Err(errors::new("clientConn has no QueryCtx")),
        };
        stmt.store_result_set(Some(rs));
        stmt.set_cursor_active(true);

        let write_res: Result<(), Error> = async {
            self.write_column_info(&columns).await?;
            let status = self.ctx.as_ref().map_or(0, |c| c.status());
            self.write_eof(status, None).await?;
            self.flush(None).await
        }
        .await;

        if let Err(err) = write_res {
            if let Some(mut failed_rs) = stmt.take_result_set()
                && let Some(ctx) = self.ctx.as_deref_mut()
            {
                failed_rs.get_row_iterator().close(ctx).await;
            }
            stmt.store_result_set(None);
            stmt.set_cursor_active(false);
            return Err(err);
        }
        Ok(())
    }

    /// Handles `COM_STMT_FETCH` (`0x1c`): fetches up to `fetch_size` (clamped to `1024`) rows
    /// from an active server-side cursor, transitioning `SERVER_STATUS_CURSOR_EXISTS` to
    /// `SERVER_STATUS_LAST_ROW_SEND` and resetting the cursor once exhausted
    /// (`conn_stmt.go:504-571`).
    // go: clientConn.handleStmtFetch L2 (omits TopSQL SQL-info attachment)
    pub async fn handle_stmt_fetch(&mut self, data: &[u8]) -> Result<(), Error> {
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.prepare_for_stmt_fetch();
            ctx.set_status_flag(mysql::ServerStatusCursorExists, true);
        }

        let fetch_res: Result<(), Error> = async {
            let (stmt_id, fetch_size) = parse::stmt_fetch_cmd(data)?;

            let Some(mut stmt) = self
                .ctx
                .as_deref_mut()
                .and_then(|ctx| ctx.take_statement(stmt_id))
            else {
                return Err(errors::annotate(
                    crate::err::mysql_sql_error(mysql::new_err(
                        mysql::ErrUnknownStmtHandler,
                        go_args!(stmt_id.to_string(), "stmt_fetch"),
                    )),
                    self.prepared_stmt_to_string(stmt_id),
                ));
            };

            if !stmt.get_cursor_active() {
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.put_statement(stmt);
                }
                return Err(errors::annotate(
                    crate::err::mysql_sql_error(mysql::new_err(mysql::ErrSpCursorNotOpen, vec![])),
                    self.prepared_stmt_to_string(stmt_id),
                ));
            }

            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.set_process_info(stmt.sql(), SystemTime::now(), mysql::ComStmtExecute, 0);
            }

            let Some(mut crs) = stmt.take_result_set() else {
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    let _ = stmt.reset(ctx).await;
                    ctx.put_statement(stmt);
                }
                return Err(errors::annotate(
                    crate::err::mysql_sql_error(mysql::new_err(mysql::ErrSpCursorNotOpen, vec![])),
                    self.prepared_stmt_to_string(stmt_id),
                ));
            };

            let status = self.ctx.as_ref().map_or(0, |c| c.status());
            let (_, write_res) = self
                .write_result_set(&mut *crs, true, status, fetch_size as usize, None)
                .await;

            let at_end = match self.ctx.as_deref_mut() {
                Some(ctx) => !crs.get_row_iterator().current(ctx).await,
                None => true,
            };
            stmt.store_result_set(Some(crs));

            if at_end
                && let Some(ctx) = self.ctx.as_deref_mut()
                && let Err(reset_err) = stmt.reset(ctx).await
            {
                tidb_base::log_error!(
                    "Fail to reset statement when FETCH command reaches the end. May cause resource leak",
                    "conn" => self.connection_id,
                    "error" => &reset_err,
                );
            }

            if let Err(err) = write_res {
                if let Some(ctx) = self.ctx.as_deref_mut()
                    && let Err(reset_err) = stmt.reset(ctx).await
                {
                    tidb_base::log_error!(
                        "Fail to reset statement in error handler. May cause resource leak.",
                        "conn" => self.connection_id,
                        "original-error" => &err,
                        "reset-error" => &reset_err,
                    );
                }
                let annotated = errors::annotate(
                    err,
                    self.prepared_stmt_to_string_with(stmt_id, Some(&*stmt)),
                );
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.put_statement(stmt);
                }
                return Err(annotated);
            }

            if let Some(ctx) = self.ctx.as_deref_mut() {
                ctx.put_statement(stmt);
            }
            Ok(())
        }
        .await;

        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.set_status_flag(mysql::ServerStatusCursorExists, false);
        }
        fetch_res
    }

    /// Handles `COM_STMT_CLOSE` (`0x19`): safely ignores payloads shorter than 4 bytes, closes
    /// the prepared statement and its resources without sending a response packet
    /// (`conn_stmt.go:573-589`).
    // go: clientConn.handleStmtClose L1
    pub async fn handle_stmt_close(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() < 4 {
            return Ok(());
        }

        let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        let stmt = self
            .ctx
            .as_deref_mut()
            .and_then(|ctx| ctx.take_statement(stmt_id));
        if let Some(mut stmt) = stmt {
            let err = match self.ctx.as_deref_mut() {
                Some(ctx) => stmt.close(ctx).await,
                None => Ok(()),
            };
            // TODO(audit-plugin #448): Go calls cc.audit(context.WithValue(context.Background(), plugin.PrepareStmtIDCtxKey, uint32(stmtID)), plugin.Completed) at pkg/server/conn_stmt.go:584
            return err;
        }
        Ok(())
    }

    /// Handles `COM_STMT_SEND_LONG_DATA` (`0x18`): appends payload bytes for `(stmt_id, param_id)`
    /// without sending a response packet (`conn_stmt.go:591-606`).
    // go: clientConn.handleStmtSendLongData L1
    pub fn handle_stmt_send_long_data(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() < 6 {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        let Some(mut stmt) = self
            .ctx
            .as_deref_mut()
            .and_then(|ctx| ctx.take_statement(stmt_id))
        else {
            return Err(crate::err::mysql_sql_error(mysql::new_err(
                mysql::ErrUnknownStmtHandler,
                go_args!(stmt_id.to_string(), "stmt_send_longdata"),
            )));
        };

        let param_id = usize::from(u16::from_le_bytes([data[4], data[5]]));
        let res = match self.ctx.as_deref() {
            Some(ctx) => stmt.append_param(ctx, param_id, &data[6..]),
            None => Err(errors::new("clientConn has no QueryCtx")),
        };
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.put_statement(stmt);
        }
        res
    }

    /// Handles `COM_STMT_RESET` (`0x1a`): clears bound long data and active cursor state and
    /// responds with an OK packet (logging reset errors while still returning OK per Go
    /// `conn_stmt.go:608-634`).
    // go: clientConn.handleStmtReset L1
    pub async fn handle_stmt_reset(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() < 4 {
            return Err(mysql::ErrMalformPacket.clone());
        }

        let stmt_id = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        let Some(mut stmt) = self
            .ctx
            .as_deref_mut()
            .and_then(|ctx| ctx.take_statement(stmt_id))
        else {
            return Err(crate::err::mysql_sql_error(mysql::new_err(
                mysql::ErrUnknownStmtHandler,
                go_args!(stmt_id.to_string(), "stmt_reset"),
            )));
        };

        let reset_res = match self.ctx.as_deref_mut() {
            Some(ctx) => stmt.reset(ctx).await,
            None => Ok(()),
        };
        if let Some(ctx) = self.ctx.as_deref_mut() {
            ctx.put_statement(stmt);
        }
        if let Err(err) = reset_res {
            tidb_base::log_error!(
                "Fail to close statement in error handler of RESET command. May cause resource leak",
                "conn" => self.connection_id,
                "original-error" => &err,
                "close-error" => &err,
            );
            return self.write_ok(None).await;
        }
        self.write_ok(None).await
    }

    /// Handles `COM_SET_OPTION` (`0x1b`): toggles `CLIENT_MULTI_STATEMENTS` (`0` = enable,
    /// `1` = disable) and responds with an EOF packet, matching Go `conn_stmt.go:637-658`.
    // go: clientConn.handleSetOption L1
    pub async fn handle_set_option(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() < 2 {
            return Err(mysql::ErrMalformPacket.clone());
        }

        match u16::from_le_bytes([data[0], data[1]]) {
            0 => {
                let cap = self.capability() | mysql::ClientMultiStatements;
                self.set_capability(cap);
                if let Some(ctx) = self.get_ctx_mut() {
                    ctx.set_client_capability(cap);
                }
            }
            1 => {
                let cap = self.capability() & !mysql::ClientMultiStatements;
                self.set_capability(cap);
                if let Some(ctx) = self.get_ctx_mut() {
                    ctx.set_client_capability(cap);
                }
            }
            _ => return Err(mysql::ErrMalformPacket.clone()),
        }

        let status = self.get_ctx().map_or(0, |c| c.status());
        self.write_eof(status, None).await?;
        self.flush(None).await
    }

    /// Formats a prepared statement's SQL text and redacted parameter values for error
    /// annotations and logging (`conn_stmt.go:660-670`).
    // go: clientConn.preparedStmt2String L1
    pub fn prepared_stmt_to_string(&self, stmt_id: u32) -> String {
        self.prepared_stmt_to_string_with(stmt_id, None)
    }

    // glue: formats a prepared statement even while its handle is temporarily checked out
    fn prepared_stmt_to_string_with(
        &self,
        stmt_id: u32,
        stmt: Option<&dyn PreparedStatement>,
    ) -> String {
        let Some(ctx) = self.ctx.as_ref() else {
            return String::new();
        };
        let redact_mode = ctx.enable_redact_log();
        let raw = self.prepared_stmt_to_string_no_args_with(stmt_id, stmt);
        let mut sql = tidb_parser::normalize(&raw, &redact_mode);
        if redact_mode != errors::RedactLogEnable
            && let Some(se) = ctx.as_tidb_session()
        {
            let params_bytes = se.vars().state.plan_cache_params.lock().string();
            if !params_bytes.is_empty() {
                let redacted = redact::string_bytes(&redact_mode, &params_bytes);
                sql.push_str(&String::from_utf8_lossy(&redacted));
            }
        }
        sql
    }

    /// Formats a prepared statement's raw SQL text without parameter arguments
    /// (`conn_stmt.go:672-685`).
    // go: clientConn.preparedStmt2StringNoArgs L1
    pub fn prepared_stmt_to_string_no_args(&self, stmt_id: u32) -> String {
        self.prepared_stmt_to_string_no_args_with(stmt_id, None)
    }

    // glue: resolves raw SQL text for checked-in or checked-out PreparedStatement handles
    fn prepared_stmt_to_string_no_args_with(
        &self,
        stmt_id: u32,
        stmt: Option<&dyn PreparedStatement>,
    ) -> String {
        let Some(ctx) = self.ctx.as_ref() else {
            return String::new();
        };
        let resolved = stmt.or_else(|| ctx.get_statement(stmt_id));
        if let Some(s) = resolved {
            if let Some(cache_id) = s.cache_stmt_id() {
                let (prepared_obj, invalid) =
                    self.prepared_stmt_id_to_cache_prepared_stmt(cache_id);
                if invalid {
                    return format!("invalidate PlanCacheStmt type, ID: {stmt_id}");
                }
                if let Some(ps) = prepared_obj {
                    return ps.lock().stmt_text.clone();
                }
            }
            return s.sql().to_owned();
        }
        let (prepared_obj, invalid) = self.prepared_stmt_id_to_cache_prepared_stmt(stmt_id);
        if invalid {
            return format!("invalidate PlanCacheStmt type, ID: {stmt_id}");
        }
        if let Some(ps) = prepared_obj {
            return ps.lock().stmt_text.clone();
        }
        format!("prepared statement not found, ID: {stmt_id}")
    }

    /// Looks up the `PlanCacheStmt` stored in `SessionVars.PreparedStmts[stmt_id]`
    /// (`conn_stmt.go:687-703`).
    // go: clientConn.preparedStmtID2CachePreparedStmt L1
    pub fn prepared_stmt_id_to_cache_prepared_stmt(
        &self,
        stmt_id: u32,
    ) -> (Option<PlanCacheStmtRef>, bool) {
        let Some(se) = self.ctx.as_ref().and_then(|c| c.as_tidb_session()) else {
            return (None, false);
        };
        let Some(prepared_ptr) = se.vars().state.prepared_stmts.get(&stmt_id) else {
            return (None, false);
        };
        match Arc::clone(prepared_ptr)
            .downcast::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
        {
            Ok(ps) => (Some(ps), false),
            Err(_) => (None, true),
        }
    }
}
