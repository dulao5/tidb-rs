//! go-file: pkg/server/conn_stmt.go
//!
//! Prepared statement and server-side cursor command handlers (`COM_STMT_PREPARE`,
//! `COM_STMT_EXECUTE`, `COM_STMT_SEND_LONG_DATA`, `COM_STMT_CLOSE`, `COM_STMT_RESET`,
//! `COM_STMT_FETCH`, and `COM_SET_OPTION`).

use std::sync::Arc;
use std::time::SystemTime;

use tidb_base::{Error, errors, go_args, mysql, redact};
use tidb_execdetails::execdetails::StmtExecDetails;
use tidb_expression::param::BinaryParam;
use tidb_memory::tracker::LabelForCursorFetch;
use tidb_planner::core::plan_cache_utils::PlanCacheStmtRef;

use crate::conn::{ClientConn, should_install_connection_alive_during_execute};
use crate::cursor::{
    CursorResultSet, CursorRowContainer, CursorRowContainerReader, wrap_with_lazy_cursor,
    wrap_with_row_container_cursor,
};
use crate::driver::{PreparedStatement, ResultSet, TryDetachResult};
use crate::dump;
use crate::params::parse_binary_params;
use crate::parse;

impl ClientConn {
    /// Handles `COM_STMT_PREPARE` (`0x16`): prepares `sql` on the session context, writes the
    /// prepare OK packet followed by parameter and column metadata packets (and EOF markers for
    /// legacy clients without `CLIENT_DEPRECATE_EOF`), matching Go `conn_stmt.go:72-135`.
    // glue: UTF-8 wrapper delegating to ClientConn::handle_stmt_prepare_bytes
    pub async fn handle_stmt_prepare(&mut self, sql: &str) -> Result<(), Error> {
        self.handle_stmt_prepare_bytes(sql.as_bytes()).await
    }

    /// Raw-bytes entry point for `COM_STMT_PREPARE` (`#582`): passes wire bytes directly to
    /// `QueryCtx::prepare_bytes` without whole-payload charset decoding.
    // go: clientConn.HandleStmtPrepare L2 (raw-byte entry point passing wire bytes to QueryCtx::prepare_bytes per #582)
    pub async fn handle_stmt_prepare_bytes(&mut self, sql: &[u8]) -> Result<(), Error> {
        let (stmt_id, columns, params) = match self.ctx.as_deref_mut() {
            Some(ctx) => ctx.prepare_bytes(sql).await?,
            None => return Err(errors::new("clientConn has no QueryCtx")),
        };

        let mut data = self.take_write_buf();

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

        let ok_res = self.write_packet(&mut data).await;
        if let Err(err) = ok_res {
            self.restore_write_buf(data);
            return Err(err);
        }

        self.init_result_encoder();
        let write_meta: Result<(), Error> = async {
            if !params.is_empty() {
                for param in &params {
                    data.truncate(4);
                    param.dump(&mut data, self.rs_encoder.as_mut());
                    if let Some(ctx) = self.ctx.as_deref() {
                        ctx.add_out_packet_bytes(data.len() as u64);
                    }
                    Self::write_packet_parts(self.pkt.as_mut(), &mut data).await?;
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
                    if let Some(ctx) = self.ctx.as_deref() {
                        ctx.add_out_packet_bytes(data.len() as u64);
                    }
                    Self::write_packet_parts(self.pkt.as_mut(), &mut data).await?;
                }
                if self.capability() & mysql::ClientDeprecateEOF == 0 {
                    let status = self.ctx.as_ref().map_or(0, |c| c.status());
                    self.write_eof(status, None).await?;
                }
            }
            Ok(())
        }
        .await;
        self.restore_write_buf(data);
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
                if self.shadow_sink.is_some() {
                    return Err(crate::shadow::shadow_unsupported_error(
                        "cursor execution is not allowed in COM_SHADOW_EXEC",
                    ));
                }
                use_cursor = true;
            }
            if self.shadow_sink.is_some() {
                let is_allowed_read = if let Some(cache_id) = stmt.cache_stmt_id()
                    && let (Some(ps), _) = self.prepared_stmt_id_to_cache_prepared_stmt(cache_id)
                {
                    crate::shadow::is_shadow_read_stmt(&ps.lock().prepared_ast.stmt)
                } else {
                    // Handles restored `TombstonePreparedStatement`s (e.g. DML prepared statements
                    // from `SET SESSION_STATES` whose `cache_stmt_id()` is `None`) by checking the
                    // prepared SQL text directly so DML rejects as `shadow:unsupported` rather than
                    // leaking `1836` (`ErrReadOnly`) as `mismatch_err`.
                    let sql = stmt.sql();
                    tidb_parser::Parser::new()
                        .parse(sql, &tidb_parser::ParseOptions::default())
                        .ok()
                        .is_some_and(|p| {
                            p.stmts.len() == 1 && crate::shadow::is_shadow_read_stmt(&p.stmts[0])
                        })
                };
                if !is_allowed_read {
                    return Err(crate::shadow::shadow_unsupported_error(
                        "non-read prepared statement is not allowed in COM_SHADOW_EXEC",
                    ));
                }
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

            if use_cursor {
                if let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.set_status_flag(mysql::ServerStatusCursorExists, true);
                }
            } else if let Some(ctx) = self.ctx.as_deref_mut() {
                // not using streaming ,can reuse chunk
                ctx.set_alloc(Some(Arc::clone(&self.chunk_alloc)));
            }
            // skip iteration-count, always 1
            pos += 4;

            self.init_input_encoder();
            let num_params = stmt.num_params();
            let mut args = std::mem::take(&mut self.stmt_args);
            args.resize_with(num_params, BinaryParam::default);
            let inner_res = async {
                if num_params > 0 {
                    let null_bitmap_len = (num_params + 7) >> 3;
                    let parse_err = if data.len() < pos + null_bitmap_len + 1 {
                        Err(mysql::ErrMalformPacket.clone())
                    } else {
                        let null_bitmaps = &data[pos..pos + null_bitmap_len];
                        pos += null_bitmap_len;

                        // new param bound flag
                        let param_values_res = if data[pos] == 1 {
                            pos += 1;
                            if data.len() < pos + (num_params << 1) {
                                Err(mysql::ErrMalformPacket.clone())
                            } else {
                                let param_types = &data[pos..pos + (num_params << 1)];
                                pos += num_params << 1;
                                // Save parameter types for subsequent executes with new-params-bound-flag == 0.
                                if stmt.get_params_type() != param_types {
                                    stmt.set_params_type(param_types.to_vec());
                                }
                                Ok(&data[pos..])
                            }
                        } else {
                            Ok(&data[pos + 1..])
                        };

                        match param_values_res {
                            Err(err) => Err(err),
                            Ok(param_values) => {
                                let mut res = match self.ctx.as_deref() {
                                    Some(ctx) => stmt.check_long_data_size(ctx),
                                    None => Err(errors::new("clientConn has no QueryCtx")),
                                };
                                if res.is_ok() {
                                    res = parse_binary_params(
                                        &mut args[..num_params],
                                        stmt.bound_params(),
                                        null_bitmaps,
                                        stmt.get_params_type(),
                                        param_values,
                                        self.input_decoder.as_ref(),
                                    );
                                }
                                res
                            }
                        }
                    };
                    // Always reset bound long data/error flags after reading them, even on parse error.
                    let needs_reset = parse_err.is_err()
                        || self.ctx.as_deref().is_some_and(|c| stmt.needs_reset(c));
                    if needs_reset
                        && let Some(ctx) = self.ctx.as_deref_mut()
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

                if let Some(sink) = self.shadow_sink.as_mut() {
                    let param_types = stmt.get_params_type().to_vec();
                    let bound_params = args[..num_params]
                        .iter()
                        .map(format_shadow_binary_param_preview)
                        .collect();
                    sink.set_bound_params(param_types, bound_params);
                }

                let sync_session_states = is_show_session_states_sql(stmt.sql());
                if sync_session_states && let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.sync_binary_prepared_stmts_for_session_states(Some(&*stmt));
                }
                let res = self
                    .execute_plan_cache_stmt_ref(&mut *stmt, &args[..num_params], use_cursor)
                    .await;
                if sync_session_states && let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.clear_binary_prepared_stmts_for_session_states();
                }
                res
            }
            .await;
            if args.capacity() <= 256 {
                for p in &mut args {
                    if p.val.capacity() > 4096 {
                        p.val = Vec::new();
                    }
                }
                self.stmt_args = args;
            }
            inner_res
        }
        .await;

        if exec_res.is_err()
            && self.ctx.as_deref().is_some_and(|c| stmt.needs_reset(c))
            && let Some(ctx) = self.ctx.as_deref_mut()
            && let Err(err_reset) = stmt.reset(ctx).await
        {
            tidb_base::log_warn!(
                "fail to reset statement after EXECUTE error",
                "conn" => self.connection_id,
                "error" => &err_reset,
            );
        }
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
        self.execute_plan_cache_stmt_ref(stmt, &args, use_cursor)
            .await
    }

    // glue: borrow-friendly executePlanCacheStmt reusing caller scratch params without extra Vec clone
    async fn execute_plan_cache_stmt_ref(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        args: &[BinaryParam],
        use_cursor: bool,
    ) -> Result<(), Error> {
        let mut stmt_detail = StmtExecDetails::default();
        self.set_stmt_exec_details(stmt_detail);
        let (retryable, err) = self
            .execute_prepared_stmt_and_write_result(stmt, args, use_cursor, &mut stmt_detail)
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
                if let Some(sink) = self.shadow_sink.as_mut() {
                    sink.reset();
                }
                let (_retryable2, retry_res) = self
                    .execute_prepared_stmt_and_write_result(
                        stmt,
                        args,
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

    /// Clears any left-over active cursor, executes `stmt` (evaluating `args` inside the
    /// session after `reset_context_of_stmt`), and streams either cursor metadata or binary rows
    /// to the client (`conn_stmt.go:273-371`).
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
        let checking_alive = self
            .ctx
            .as_ref()
            .is_some_and(|c| c.check_connection_alive_during_execute())
            || stmt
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
        let mut alive_guard = if checking_alive {
            self.install_connection_alive_guard()
        } else {
            None
        };

        let exec_res = match self.ctx.as_deref_mut() {
            Some(ctx) => stmt.execute_ref(ctx, args).await,
            None => Err(errors::new("clientConn has no QueryCtx")),
        };

        let mut rs = match exec_res {
            Ok(Some(rs)) => {
                if !checking_alive {
                    alive_guard = self.install_connection_alive_guard();
                }
                rs
            }
            Ok(None) => {
                drop(alive_guard.take());
                if use_cursor && let Some(ctx) = self.ctx.as_deref_mut() {
                    ctx.set_status_flag(mysql::ServerStatusCursorExists, false);
                }
                return (false, self.write_ok(Some(stmt_detail)).await);
            }
            Err(err) => {
                drop(alive_guard.take());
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
            let res = self.execute_with_cursor(stmt, rs, Some(stmt_detail)).await;
            drop(alive_guard.take());
            return (false, res);
        }

        let status = self.ctx.as_ref().map_or(0, |c| c.status());
        let (retryable, write_res) = self
            .write_result_set(&mut *rs, true, status, 0, Some(stmt_detail))
            .await;
        // The write time as the slow log reads it when the result set closes (M-GOCTX).
        self.set_stmt_exec_details(*stmt_detail);
        if !rs.is_closed()
            && let Some(ctx) = self.ctx.as_deref_mut()
        {
            let _ = rs.close(ctx).await;
        }
        drop(alive_guard.take());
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

    /// Opens a server-side cursor on `stmt` for `rs`: tries lazy cursor fetch when
    /// `@@tidb_enable_lazy_cursor_fetch` is `ON`, falling back to eager materialization into an
    /// in-memory [`CursorRowContainer`] (tracked by the session `MemTracker`) and closing `rs`
    /// (`conn_stmt.go:373-460`).
    // go: clientConn.executeWithCursor L1
    pub async fn execute_with_cursor(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        mut rs: Box<dyn ResultSet>,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        if self
            .ctx
            .as_deref()
            .is_some_and(|ctx| ctx.enable_lazy_cursor_fetch())
        {
            let (ok, err) = self
                .execute_with_lazy_cursor(stmt, &mut *rs, stmt_detail.as_deref_mut())
                .await;
            if ok {
                return err;
            }
        }

        self.init_result_encoder();

        let (field_types, max_chunk_size, mem_root) = {
            let Some(ctx) = self.ctx.as_deref() else {
                if let Some(enc) = self.rs_encoder.as_mut() {
                    enc.clean();
                }
                return Err(errors::new("clientConn has no QueryCtx"));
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
                    return Err(err);
                }
            };
            (fts, ctx.max_chunk_size(), ctx.mem_tracker())
        };

        let row_container = CursorRowContainer::new(field_types.clone(), max_chunk_size);
        // Intentional divergence from upstream Go (go-exception — do NOT revert to match Go):
        // Upstream Go TiDB v8.5.8 (`pkg/server/conn_stmt.go:398-399`) calls `AttachTo` before
        // `SetLabel`. On our `vars.MemTracker`, `Tracker::set_label` calls `detach()`, which
        // clears `action_on_exceed` on a session root tracker (`is_root_tracker_of_sess`) for
        // any non-MemDB child. Go masks that wipe when `EnableTmpStorageOnOOM` later installs
        // a spill action, whereas for our in-memory-only cursor OOM enforcement it would
        // silently disable `PanicOnExceed` (error 8175). Keep `set_label(LabelForCursorFetch)`
        // strictly before `attach_to(mem_root)`.
        let _ = row_container
            .get_mem_tracker()
            .set_label(LabelForCursorFetch);
        if let Some(mem_root) = mem_root.as_ref() {
            let _ = row_container.get_mem_tracker().attach_to(mem_root);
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
            {
                let Some(ctx) = self.ctx.as_deref_mut() else {
                    return Err(errors::new("clientConn has no QueryCtx"));
                };
                // Go `conn_stmt.go:454` asserts `crs.(resultset.FetchNotifier)`, which is always
                // false on `tidbCursorResultSet` (embeds the `ResultSet` interface without
                // `OnFetchReturned`). Call only on `crs` (a no-op on `TidbCursorResultSet`), not
                // on `rs`, so eager cursor EXECUTE emits a single `Has_more_results: false` record
                // when `rs.close(ctx)` runs below.
                crs.on_fetch_returned(ctx);
            }

            self.write_execute_result_with_cursor(stmt, crs, stmt_detail.as_deref_mut())
                .await
        }
        .await;

        // The write time as the slow log reads it when the result set closes (M-GOCTX).
        if let Some(detail) = stmt_detail {
            self.set_stmt_exec_details(*detail);
        }
        if let Some(ctx) = self.ctx.as_deref_mut() {
            let _ = rs.close(ctx).await;
        }
        if let Some(enc) = self.rs_encoder.as_mut() {
            enc.clean();
        }

        if let Err(err) = eager_res {
            stmt.store_row_container(None);
            let _ = row_container.get_mem_tracker().detach();
            if let Err(close_err) = row_container.close() {
                tidb_base::log_error!(
                    "Fail to close rowContainer in error handler. May cause resource leak",
                    "conn" => self.connection_id,
                    "original-error" => &err,
                    "close-error" => &close_err,
                );
            }
            return Err(err);
        }

        Ok(())
    }

    /// Attempts to detach `rs` and open a lazy server-side cursor (`conn_stmt.go:466-476`).
    ///
    /// Returns `(false, _)` if `rs` could not be detached and remains usable for eager cursor fetch,
    /// or `(true, res)` if detachment consumed `rs` (in which case the caller must not reuse or
    /// close `rs`).
    // go: clientConn.executeWithLazyCursor L1
    pub async fn execute_with_lazy_cursor(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        rs: &mut dyn ResultSet,
        stmt_detail: Option<&mut StmtExecDetails>,
    ) -> (bool, Result<(), Error>) {
        let detach_res = {
            let Some(ctx) = self.ctx.as_deref_mut() else {
                return (false, Err(errors::new("clientConn has no QueryCtx")));
            };
            rs.try_detach(ctx).await
        };
        let mut drs = match detach_res {
            Ok(TryDetachResult::NotDetached) => return (false, Ok(())),
            Ok(TryDetachResult::Detached(drs)) => drs,
            // Deliberately differs from Go's `executeWithLazyCursor` (which turns `(nil, true, err)`
            // into `(false, err)` and falls back to the eager path): the owned DistSQL stream has
            // already been moved into the detached record set and closed after `finishStmt` failed,
            // so returning the error avoids reading an emptied/closed original record set.
            Ok(TryDetachResult::DetachedFinishFailed(err)) => return (true, Err(err)),
            Err(err) => return (false, Err(err)),
        };

        let (field_types, init_chunk_size, max_chunk_size) = {
            let Some(ctx) = self.ctx.as_deref() else {
                return (true, Err(errors::new("clientConn has no QueryCtx")));
            };
            let fts = match drs.field_types(ctx) {
                Ok(fts) => fts,
                Err(err) => {
                    if let Some(ctx_mut) = self.ctx.as_deref_mut() {
                        let _ = drs.close(ctx_mut).await;
                    }
                    return (true, Err(err));
                }
            };
            (fts, ctx.init_chunk_size(), ctx.max_chunk_size())
        };

        let crs = wrap_with_lazy_cursor(drs, field_types, init_chunk_size, max_chunk_size);
        let res = self
            .write_execute_result_with_cursor(stmt, crs, stmt_detail)
            .await;
        (true, res)
    }

    /// Stores `rs` on `stmt`, activates the cursor, and sends column metadata + EOF (carrying
    /// `SERVER_STATUS_CURSOR_EXISTS`) to the client (`conn_stmt.go:480-502`).
    // go: clientConn.writeExecuteResultWithCursor L1
    pub async fn write_execute_result_with_cursor(
        &mut self,
        stmt: &mut dyn PreparedStatement,
        mut rs: Box<dyn CursorResultSet>,
        mut stmt_detail: Option<&mut StmtExecDetails>,
    ) -> Result<(), Error> {
        let columns = match self.ctx.as_deref() {
            Some(ctx) => rs.columns_arc(ctx)?,
            None => return Err(errors::new("clientConn has no QueryCtx")),
        };
        stmt.store_result_set(Some(rs));
        stmt.set_cursor_active(true);

        let write_res: Result<(), Error> = async {
            self.write_column_info(&columns).await?;
            let status = self.ctx.as_ref().map_or(0, |c| c.status());
            self.write_eof(status, stmt_detail.as_deref_mut()).await?;
            self.flush(stmt_detail).await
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
            ctx.clear_alloc(None, false);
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

            let _topsql_fetch_guard = if tidb_sessionctx::topsql_state::top_sql_enabled()
                && let (Some(ps), _) = self.prepared_stmt_id_to_cache_prepared_stmt(stmt_id)
            {
                let (normalized_sql, sql_digest) = {
                    let g = ps.lock();
                    (g.normalized_sql.clone(), g.sql_digest.clone())
                };
                (!sql_digest.string().is_empty()).then(|| {
                    tidb_observe::topsql::attach_and_register_sql_info(
                        &normalized_sql,
                        Some(&sql_digest),
                        false,
                    )
                })
            } else {
                None
            };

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
            // Match Go `delete(ts.ctx.stmts, id)` only on close success so a failed Reset
            // does not silently lose the statement handle from `stmts`.
            if err.is_err()
                && let Some(ctx) = self.ctx.as_deref_mut()
            {
                ctx.put_statement(stmt);
            }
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
    // go: clientConn.preparedStmt2String L2 (hides the literals of a statement that can carry a credential, R119)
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
        let raw_bytes: Vec<u8> = {
            let resolved = stmt.or_else(|| ctx.get_statement(stmt_id));
            let cache_id = resolved.and_then(|s| s.cache_stmt_id()).unwrap_or(stmt_id);
            match self.prepared_stmt_id_to_cache_prepared_stmt(cache_id) {
                (Some(ps), false) => ps.lock().stmt_raw_bytes.to_vec(),
                _ => self
                    .prepared_stmt_to_string_no_args_with(stmt_id, stmt)
                    .into_bytes(),
            }
        };
        let redact_mode = tidb_parser::failed_stmt_redact_mode(&raw_bytes, &redact_mode);
        let mut sql = tidb_parser::normalize_bytes(&raw_bytes, redact_mode);
        if redact_mode != errors::RedactLogEnable
            && let Some(se) = ctx.as_tidb_session()
        {
            let params_bytes = se.vars().state.plan_cache_params.lock().string();
            if !params_bytes.is_empty() {
                let redacted = redact::string_bytes(redact_mode, &params_bytes);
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
        if prepared_ptr
            .downcast_ref::<tidb_sessionctx::sessionstates::TombstonePreparedStmt>()
            .is_some()
        {
            return (None, false);
        }
        match Arc::clone(prepared_ptr)
            .downcast::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
        {
            Ok(ps) => (Some(ps), false),
            Err(_) => (None, true),
        }
    }
}

// glue: type-aware, UTF-8 char-boundary-safe binary parameter preview for shadow diagnostics
fn format_shadow_binary_param_preview(p: &BinaryParam) -> String {
    if p.is_null {
        return "NULL".to_owned();
    }
    match p.tp {
        mysql::TypeTiny if p.val.len() == 1 => {
            if p.is_unsigned {
                p.val[0].to_string()
            } else {
                (p.val[0] as i8).to_string()
            }
        }
        mysql::TypeShort | mysql::TypeYear if p.val.len() == 2 => {
            let bytes = [p.val[0], p.val[1]];
            if p.is_unsigned {
                u16::from_le_bytes(bytes).to_string()
            } else {
                i16::from_le_bytes(bytes).to_string()
            }
        }
        mysql::TypeLong | mysql::TypeInt24 if p.val.len() == 4 => {
            let bytes = [p.val[0], p.val[1], p.val[2], p.val[3]];
            if p.is_unsigned {
                u32::from_le_bytes(bytes).to_string()
            } else {
                i32::from_le_bytes(bytes).to_string()
            }
        }
        mysql::TypeLonglong if p.val.len() == 8 => {
            let bytes: [u8; 8] = p.val[..8].try_into().expect("8 bytes");
            if p.is_unsigned {
                u64::from_le_bytes(bytes).to_string()
            } else {
                i64::from_le_bytes(bytes).to_string()
            }
        }
        mysql::TypeFloat if p.val.len() == 4 => {
            let bytes = [p.val[0], p.val[1], p.val[2], p.val[3]];
            f32::from_le_bytes(bytes).to_string()
        }
        mysql::TypeDouble if p.val.len() == 8 => {
            let bytes: [u8; 8] = p.val[..8].try_into().expect("8 bytes");
            f64::from_le_bytes(bytes).to_string()
        }
        _ => match std::str::from_utf8(&p.val) {
            Ok(s) if s.chars().all(|c| !c.is_control()) => s.chars().take(64).collect(),
            _ => {
                let preview = &p.val[..p.val.len().min(64)];
                let mut h = String::with_capacity(2 + preview.len() * 2);
                h.push_str("0x");
                for &b in preview {
                    use std::fmt::Write as _;
                    let _ = write!(&mut h, "{b:02x}");
                }
                h
            }
        },
    }
}

/// Fast check whether a prepared SQL string may be `SHOW SESSION_STATES` (to include the
/// checked-out statement itself in `TiDBContext.EncodeSessionStates` during `COM_STMT_EXECUTE`).
// glue: cheap SQL pre-filter for binary-executed SHOW SESSION_STATES
fn is_show_session_states_sql(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    bytes.len() >= 14
        && bytes
            .windows(14)
            .any(|w| w.eq_ignore_ascii_case(b"session_states"))
}
