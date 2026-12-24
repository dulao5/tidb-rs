//! go-file: pkg/executor/coprocessor.go
//!
//! Server-side TiDB Coprocessor DAG handler (`D12.1` / `D12.13` `CSD8b`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §5.2).
//!
//! Deserializes a `kv.TiDB` `coprocessor.Request` (`tipb.DAGRequest`), applies `dagReq.User`
//! privilege binding and `ConstructTimeZone` + PB flags, builds the `PhysicalMemTable` DAG via
//! [`tidb_planner::core::pb_to_plan::PBPlanBuilder`] + [`inject_extra_projection`], executes it
//! with [`ExecutorBuilder`], and encodes results in `TypeChunk` or `TypeDefault` format.

use std::sync::Arc;

use protobuf::Message;
use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::timeutil;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::codec::new_codec;
use tidb_codec::codec::encode_value;
use tidb_kv::kv::ReqTypeDAG;
use tidb_parser::auth::UserIdentity;
use tidb_parser::types::FieldType;
use tidb_planner::core::pb_to_plan::new_pb_plan_builder;
use tidb_planner::core::rule_inject_extra_projection::inject_extra_projection;
use tikv_client::proto::coprocessor;
use tipb::{DagRequest, EncodeType, ExecutorExecutionSummary, SelectResponse};

use crate::adapter::TelemetryInfo;
use crate::builder::new_executor_builder;
use crate::exec::{ExecCtx, Executor};
use crate::glue::SessionContext;
use crate::internal::exec::executor as exec;

const ROWS_PER_CHUNK: usize = 64;

/// Attaches caller `SourceStmt` trace metadata from `req.context` onto `ctx`
/// (`pkg/executor/coprocessor.go:41` `copHandlerCtx`).
// go: copHandlerCtx L2 (attaches TraceInfo onto ExecCtx instead of Go context.Context)
pub(crate) fn cop_handler_ctx(ctx: &mut ExecCtx, req: &coprocessor::Request) {
    let Some(src) = req.context.as_ref().and_then(|c| c.source_stmt.as_ref()) else {
        return;
    };
    ctx.trace_info = Some(tidb_kv::TraceInfo {
        connection_id: src.connection_id,
        session_alias: src.session_alias.clone(),
    });
}

/// CoprocessorDAGHandler uses to handle cop dag request.
pub struct CoprocessorDAGHandler<'a> {
    sctx: &'a mut dyn SessionContext,
    dag_req: Option<DagRequest>,
}

/// NewCoprocessorDAGHandler creates a new CoprocessorDAGHandler.
// go: NewCoprocessorDAGHandler L1
pub fn new_coprocessor_dag_handler<'a>(
    sctx: &'a mut dyn SessionContext,
) -> CoprocessorDAGHandler<'a> {
    CoprocessorDAGHandler {
        sctx,
        dag_req: None,
    }
}

impl<'a> CoprocessorDAGHandler<'a> {
    /// Convenience wrapper around [`Self::handle_request`] taking raw request `(tp, data)` bytes
    /// and returning the encoded `SelectResponse` bytes (or `other_error` as an `Error`).
    // glue: raw-bytes wrapper over CoprocessorDAGHandler.HandleRequest
    pub async fn handle_request_bytes(&mut self, tp: i64, data: Vec<u8>) -> Result<Vec<u8>, Error> {
        let req = coprocessor::Request {
            tp,
            data,
            ..Default::default()
        };
        let resp = self.handle_request(&req).await;
        if !resp.other_error.is_empty() {
            return Err(Error::plain(resp.other_error));
        }
        Ok(resp.data)
    }

    /// HandleRequest handles the coprocessor request.
    // go: CoprocessorDAGHandler.HandleRequest L1
    pub async fn handle_request(&mut self, req: &coprocessor::Request) -> coprocessor::Response {
        let mut e = match self.build_dag_executor(req).await {
            Ok(e) => e,
            Err(err) => return Self::build_error_response(&err),
        };

        let stmt_ctx = self.sctx.get_session_vars().stmt_ctx_arc();
        let mem_tracker = stmt_ctx.mem_tracker.as_ref().map(Arc::clone);
        let killer = self.sctx.sql_killer();
        let cancel = tidb_runtime::KillCancel::new(killer.signal_handle());
        let mut ctx = ExecCtx::with_killer(Arc::clone(&stmt_ctx), killer, cancel);
        cop_handler_ctx(&mut ctx, req);

        if let Err(err) = exec::open(&ctx, e.as_mut()).await {
            let _ = exec::close(e.as_mut()).await;
            return Self::build_error_response(&err);
        }

        let mut chk = exec::try_new_cache_chunk(e.as_ref());
        let tps = e.ret_field_types().to_vec();
        let mut total_chunks: Vec<tipb::Chunk> = Vec::new();
        loop {
            chk.reset();
            if let Err(err) = exec::next(&ctx, e.as_mut(), &mut chk).await {
                let _ = exec::close(e.as_mut()).await;
                return Self::build_error_response(&err);
            }
            if chk.num_rows() == 0 {
                break;
            }
            let part_chunks = match self.build_chunk(&chk, &tps) {
                Ok(c) => c,
                Err(err) => {
                    let _ = exec::close(e.as_mut()).await;
                    return Self::build_error_response(&err);
                }
            };
            if let Some(mt) = &mem_tracker {
                for ch in &part_chunks {
                    if let Err(err) = mt.consume(i64::from(ch.compute_size())) {
                        let _ = exec::close(e.as_mut()).await;
                        return Self::build_error_response(&err);
                    }
                }
            }
            total_chunks.extend(part_chunks);
        }
        if let Err(err) = exec::close(e.as_mut()).await {
            return Self::build_error_response(&err);
        }
        self.build_unary_response(total_chunks)
    }

    // go: CoprocessorDAGHandler.buildDAGExecutor L1
    async fn build_dag_executor(
        &mut self,
        req: &coprocessor::Request,
    ) -> Result<Box<dyn Executor>, Error> {
        if req.tp != ReqTypeDAG {
            return Err(errors::errorf(
                "unsupported request type %d",
                &[Arg::from(req.tp)],
            ));
        }
        let dag_req: DagRequest =
            protobuf::parse_from_bytes(&req.data).map_err(|e| Error::plain(e.to_string()))?;

        if dag_req.has_user()
            && let Some(pm) = self.sctx.get_privilege_manager()
        {
            let dag_user = dag_req.get_user();
            let mut ident = UserIdentity {
                username: dag_user.get_user_name().to_owned(),
                hostname: dag_user.get_user_host().to_owned(),
                ..UserIdentity::default()
            };
            if let Some((bound_pm, auth_name, auth_host, roles)) =
                pm.bind_coprocessor_user(&ident.username, &ident.hostname)
            {
                ident.auth_username = auth_name;
                ident.auth_hostname = auth_host;
                self.sctx.set_privilege_manager(Some(bound_pm));
                self.sctx.get_session_vars_mut().active_roles = roles;
            }
            self.sctx.get_session_vars_mut().user = Some(ident);
        }

        let tz = timeutil::construct_time_zone(
            dag_req.get_time_zone_name(),
            dag_req.get_time_zone_offset() as i32,
        )?;
        {
            let vars = self.sctx.get_session_vars_mut();
            vars.time_zone = Some(Arc::clone(&tz));
            vars.stmt_ctx_mut()
                .init_from_pb_flag_and_tz(dag_req.get_flags(), tz);
        }

        let is = self
            .sctx
            .get_info_schema()
            .ok_or_else(|| Error::plain("InfoSchema is not available on CoprocessorDAGHandler"))?;

        let ranges: Vec<(Vec<u8>, Vec<u8>)> = req
            .ranges
            .iter()
            .map(|r| (r.start.clone(), r.end.clone()))
            .collect();

        let plan = {
            let spc = self.sctx.get_plan_ctx();
            let pctx = spc.plan_ctx(self.sctx.get_session_vars_mut());
            let mut bp = new_pb_plan_builder(&pctx, is.as_ref(), ranges);
            let plan = bp.build(dag_req.get_executors())?;
            inject_extra_projection(&pctx, plan)?
        };

        self.dag_req = Some(dag_req);

        let mut b = new_executor_builder(self.sctx, Some(is), Arc::new(TelemetryInfo::default()));
        let exec_opt = b.build(self.sctx, Some(&plan)).await;
        if let Some(err) = b.err {
            return Err(err);
        }
        exec_opt.ok_or_else(|| Error::plain("executorBuilder returned nil for DAG plan"))
    }

    // go: CoprocessorDAGHandler.buildChunk L1
    fn build_chunk(&self, chk: &Chunk, tps: &[Arc<FieldType>]) -> Result<Vec<tipb::Chunk>, Error> {
        let dag_req = self.dag_req.as_ref().expect("dag_req set");
        match dag_req.get_encode_type() {
            EncodeType::TypeDefault => self.encode_default(chk, tps),
            EncodeType::TypeChunk => self.encode_chunk(chk, tps),
            other => Err(errors::errorf(
                "unknown DAG encode type: %v",
                &[Arg::from(format!("{other:?}"))],
            )),
        }
    }

    // go: CoprocessorDAGHandler.buildUnaryResponse L1
    fn build_unary_response(&self, chunks: Vec<tipb::Chunk>) -> coprocessor::Response {
        let dag_req = self.dag_req.as_ref().expect("dag_req set");
        let mut sel_resp = SelectResponse::default();
        sel_resp.set_chunks(chunks.into());
        sel_resp.set_encode_type(dag_req.get_encode_type());
        if dag_req.get_collect_execution_summaries() {
            let summaries =
                vec![ExecutorExecutionSummary::default(); dag_req.get_executors().len()];
            sel_resp.set_execution_summaries(summaries.into());
        }
        match sel_resp.write_to_bytes() {
            Ok(data) => coprocessor::Response {
                data,
                ..Default::default()
            },
            Err(err) => Self::build_error_response(&Error::plain(err.to_string())),
        }
    }

    // go: CoprocessorDAGHandler.buildErrorResponse L1
    fn build_error_response(err: &Error) -> coprocessor::Response {
        coprocessor::Response {
            other_error: err.to_string(),
            ..Default::default()
        }
    }

    // go: CoprocessorDAGHandler.encodeChunk L1
    fn encode_chunk(
        &self,
        chk: &Chunk,
        col_types: &[Arc<FieldType>],
    ) -> Result<Vec<tipb::Chunk>, Error> {
        let dag_req = self.dag_req.as_ref().expect("dag_req set");
        let col_ordinal = dag_req.get_output_offsets();
        let mut resp_col_types = Vec::with_capacity(col_ordinal.len());
        for &ordinal in col_ordinal {
            let ft = col_types.get(ordinal as usize).ok_or_else(|| {
                Error::plain(format!(
                    "output offset {ordinal} out of bounds (cols={})",
                    col_types.len()
                ))
            })?;
            resp_col_types.push((**ft).clone());
        }
        let encoder = new_codec(resp_col_types);
        let mut cur = tipb::Chunk::default();
        cur.set_rows_data(encoder.encode(chk));
        Ok(vec![cur])
    }

    // go: CoprocessorDAGHandler.encodeDefault L1
    fn encode_default(
        &self,
        chk: &Chunk,
        tps: &[Arc<FieldType>],
    ) -> Result<Vec<tipb::Chunk>, Error> {
        let dag_req = self.dag_req.as_ref().expect("dag_req set");
        let col_ordinal = dag_req.get_output_offsets();
        let stmt_ctx = self.sctx.get_session_vars().stmt_ctx();
        let tz = stmt_ctx.time_zone();
        let err_ctx = stmt_ctx.err_ctx();
        let mut requested_row = Vec::new();
        let mut chunks: Vec<tipb::Chunk> = Vec::new();
        for i in 0..chk.num_rows() {
            requested_row.clear();
            let row = chk.get_row(i);
            for &ordinal in col_ordinal {
                let idx = ordinal as usize;
                let ft = tps.get(idx).ok_or_else(|| {
                    Error::plain(format!(
                        "output offset {ordinal} out of bounds (cols={})",
                        tps.len()
                    ))
                })?;
                let d = row.get_datum(idx, ft);
                let mut encoded = Vec::new();
                if let Err(err) = encode_value(&tz, &mut encoded, &[d]) {
                    err_ctx.handle_error(err)?;
                }
                requested_row.extend_from_slice(&encoded);
            }
            Self::append_row(&mut chunks, &requested_row, i);
        }
        Ok(chunks)
    }

    // go: CoprocessorDAGHandler.appendRow L1
    fn append_row(chunks: &mut Vec<tipb::Chunk>, data: &[u8], row_cnt: usize) {
        if row_cnt.is_multiple_of(ROWS_PER_CHUNK) {
            chunks.push(tipb::Chunk::default());
        }
        let cur = chunks.last_mut().expect("non-empty chunks");
        cur.mut_rows_data().extend_from_slice(data);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tidb_base::mysql::{self, PrivilegeType};
    use tidb_chunk::chunk::new_chunk_with_capacity;
    use tidb_codec::codec::decode as decode_datums;
    use tidb_infoschema::autoid::InformationSchemaDBID;
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::{InfoSchemaV2, new_data};
    use tidb_parser::auth::RoleIdentity;
    use tidb_privilege::{PrivilegeManager, PrivilegeManagerRef};
    use tidb_types::datum::Datum;
    use tidb_types::field_type::new_field_type;
    use tipb::{ColumnInfo as PbColInfo, ExecType, Limit, TableScan};

    struct MockPrivMgr {
        bound_users: Arc<Mutex<Vec<(String, String)>>>,
        allow_process: bool,
    }

    impl PrivilegeManager for MockPrivMgr {
        fn request_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _db: &str,
            _table: &str,
            _column: &str,
            priv_: PrivilegeType,
        ) -> bool {
            priv_ != mysql::ProcessPriv || self.allow_process
        }
        fn request_verification_with_user(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            _priv: PrivilegeType,
            _user: Option<&UserIdentity>,
        ) -> bool {
            self.allow_process
        }
        fn request_dynamic_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _priv_name: &str,
            _grantable: bool,
        ) -> bool {
            false
        }
        fn request_dynamic_verification_with_user(
            &self,
            _priv_name: &str,
            _grantable: bool,
            _user: Option<&UserIdentity>,
        ) -> bool {
            false
        }
        fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
            true
        }
        fn bind_coprocessor_user(
            &self,
            user: &str,
            host: &str,
        ) -> Option<(PrivilegeManagerRef, String, String, Vec<RoleIdentity>)> {
            self.bound_users
                .lock()
                .unwrap()
                .push((user.to_owned(), host.to_owned()));
            Some((
                Arc::new(MockPrivMgr {
                    bound_users: Arc::clone(&self.bound_users),
                    allow_process: self.allow_process,
                }),
                user.to_owned(),
                "%".to_owned(),
                vec![RoleIdentity {
                    username: "r_diag".to_owned(),
                    hostname: "%".to_owned(),
                }],
            ))
        }
    }

    async fn build_is() -> Arc<InfoSchemaV2> {
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        Arc::new(builder.build(u64::MAX).await)
    }

    fn make_ss_dag_req(
        encode_type: EncodeType,
        tz_name: &str,
        tz_offset: i64,
    ) -> coprocessor::Request {
        let mut ts = TableScan::default();
        // CLUSTER_STATEMENTS_SUMMARY (col 1 = INSTANCE, col 4 = STMT_TYPE, col 6 = DIGEST).
        ts.set_table_id(InformationSchemaDBID + 61);
        let mut c1 = PbColInfo::default();
        c1.set_column_id(1);
        let mut c4 = PbColInfo::default();
        c4.set_column_id(4);
        let mut c6 = PbColInfo::default();
        c6.set_column_id(6);
        ts.set_columns(vec![c1, c4, c6].into());
        let mut e_scan = tipb::Executor::default();
        e_scan.set_tp(ExecType::TypeTableScan);
        e_scan.set_tbl_scan(ts);

        let mut lim = Limit::default();
        lim.set_limit(10);
        let mut e_lim = tipb::Executor::default();
        e_lim.set_tp(ExecType::TypeLimit);
        e_lim.set_limit(lim);

        let mut dag = DagRequest::default();
        dag.set_executors(vec![e_scan, e_lim].into());
        dag.set_output_offsets(vec![0, 1, 2]);
        dag.set_encode_type(encode_type);
        dag.set_time_zone_name(tz_name.to_owned());
        dag.set_time_zone_offset(tz_offset);
        dag.set_collect_execution_summaries(true);
        let mut user = tipb::UserIdentity::default();
        user.set_user_name("alice".to_owned());
        user.set_user_host("127.0.0.1".to_owned());
        dag.set_user(user);

        coprocessor::Request {
            tp: ReqTypeDAG,
            data: dag.write_to_bytes().unwrap(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn csd8b_coprocessor_dag_handler_chunk_default_user_and_tz() {
        let is = build_is().await;
        let bound_users = Arc::new(Mutex::new(Vec::new()));
        let mut sctx = crate::adapter::tests::MockSession::new(1);
        sctx.info_schema = Some(Arc::clone(&is));
        sctx.instance_addr = Some("127.0.0.1:10081".to_owned());
        sctx.privilege_manager = Some(Arc::new(MockPrivMgr {
            bound_users: Arc::clone(&bound_users),
            allow_process: true,
        }));

        // 1. Full handle_request applies dagReq.User binding + named TZ + builds and executes
        //    CLUSTER_STATEMENTS_SUMMARY through PBPlanBuilder -> inject_extra_projection ->
        //    ExecutorBuilder -> CoprocessorDAGHandler with zero error.
        let req_chunk = make_ss_dag_req(EncodeType::TypeChunk, "Asia/Tokyo", 0);
        let resp_chunk = new_coprocessor_dag_handler(&mut sctx)
            .handle_request(&req_chunk)
            .await;
        assert!(
            resp_chunk.other_error.is_empty(),
            "expected successful CLUSTER_STATEMENTS_SUMMARY execution, got: {}",
            resp_chunk.other_error
        );
        let sel_ss: SelectResponse = protobuf::parse_from_bytes(&resp_chunk.data).unwrap();
        assert_eq!(sel_ss.get_encode_type(), EncodeType::TypeChunk);
        assert_eq!(sel_ss.get_execution_summaries().len(), 2);
        assert_eq!(
            *bound_users.lock().unwrap(),
            vec![("alice".to_owned(), "127.0.0.1".to_owned())]
        );
        let bound_u = sctx.get_session_vars().user.as_ref().unwrap();
        assert_eq!(bound_u.username, "alice");
        assert_eq!(bound_u.auth_hostname, "%");
        assert_eq!(sctx.get_session_vars().active_roles.len(), 1);
        assert_eq!(sctx.get_session_vars().location().string(), "Asia/Tokyo");

        // 2. Fixed offset TZ applied cleanly.
        let req_fixed = make_ss_dag_req(EncodeType::TypeDefault, "", 8 * 3600);
        let _ = new_coprocessor_dag_handler(&mut sctx)
            .handle_request(&req_fixed)
            .await;
        assert_eq!(
            timeutil::zone(&sctx.get_session_vars().location()).1,
            8 * 3600
        );

        // 3. Invalid timezone name returns OtherError.
        let req_bad_tz = make_ss_dag_req(EncodeType::TypeChunk, "NoSuch/Zone_XYZ", 0);
        let resp_bad_tz = new_coprocessor_dag_handler(&mut sctx)
            .handle_request(&req_bad_tz)
            .await;
        assert!(!resp_bad_tz.other_error.is_empty());

        // 4. Unsupported request type returns OtherError.
        let bad_tp_req = coprocessor::Request {
            tp: 999,
            ..Default::default()
        };
        let resp_bad_tp = new_coprocessor_dag_handler(&mut sctx)
            .handle_request(&bad_tp_req)
            .await;
        assert!(
            resp_bad_tp
                .other_error
                .contains("unsupported request type 999"),
            "{}",
            resp_bad_tp.other_error
        );

        // 5. TypeChunk and TypeDefault (with >64 rows chunk splitting) + buildUnaryResponse
        //    with execution summaries round-trip cleanly.
        let ft_int = Arc::new(new_field_type(mysql::TypeLonglong));
        let ft_str = Arc::new(new_field_type(mysql::TypeVarchar));
        let tps = vec![Arc::clone(&ft_int), Arc::clone(&ft_str)];
        let plain_tps = vec![(*ft_int).clone(), (*ft_str).clone()];
        let mut chk = new_chunk_with_capacity(&plain_tps, 70);
        for i in 0..70_i64 {
            chk.append_int64(0, i);
            chk.append_string(1, format!("row-{i}").as_bytes());
        }

        // 5a. TypeChunk round-trip via chunk::Codec::decode.
        let mut dag_chunk = DagRequest::default();
        dag_chunk.set_encode_type(EncodeType::TypeChunk);
        dag_chunk.set_output_offsets(vec![0, 1]);
        dag_chunk.set_collect_execution_summaries(true);
        dag_chunk.set_executors(vec![tipb::Executor::default(); 2].into());
        let mut handler_chunk = new_coprocessor_dag_handler(&mut sctx);
        handler_chunk.dag_req = Some(dag_chunk);
        let encoded_chunks = handler_chunk.build_chunk(&chk, &tps).unwrap();
        assert_eq!(encoded_chunks.len(), 1);
        let unary_chunk = handler_chunk.build_unary_response(encoded_chunks);
        assert!(unary_chunk.other_error.is_empty());
        let sel_chunk: SelectResponse = protobuf::parse_from_bytes(&unary_chunk.data).unwrap();
        assert_eq!(sel_chunk.get_encode_type(), EncodeType::TypeChunk);
        assert_eq!(sel_chunk.get_execution_summaries().len(), 2);
        let (decoded_chk, rem) =
            new_codec(plain_tps).decode(sel_chunk.get_chunks()[0].get_rows_data().to_vec().into());
        assert!(rem.is_empty());
        assert_eq!(decoded_chk.num_rows(), 70);
        assert_eq!(decoded_chk.get_row(0).get_int64(0), 0);
        assert_eq!(decoded_chk.get_row(69).get_string(1), b"row-69");

        // 5b. TypeDefault splits 70 rows into 64 + 6 rows across 2 tipb::Chunks.
        let mut dag_def = DagRequest::default();
        dag_def.set_encode_type(EncodeType::TypeDefault);
        dag_def.set_output_offsets(vec![0, 1]);
        let mut handler_def = new_coprocessor_dag_handler(&mut sctx);
        handler_def.dag_req = Some(dag_def);
        let def_chunks = handler_def.build_chunk(&chk, &tps).unwrap();
        assert_eq!(
            def_chunks.len(),
            2,
            "70 rows must split at ROWS_PER_CHUNK=64"
        );
        let unary_def = handler_def.build_unary_response(def_chunks);
        let sel_def: SelectResponse = protobuf::parse_from_bytes(&unary_def.data).unwrap();
        assert_eq!(sel_def.get_encode_type(), EncodeType::TypeDefault);
        let d_first: Vec<Datum> =
            decode_datums(sel_def.get_chunks()[0].get_rows_data(), 2).unwrap();
        assert_eq!(d_first[0].get_int64(), 0);
        assert_eq!(d_first[1].get_string(), b"row-0");
        let d_second: Vec<Datum> =
            decode_datums(sel_def.get_chunks()[1].get_rows_data(), 2).unwrap();
        assert_eq!(d_second[0].get_int64(), 64);
        assert_eq!(d_second[1].get_string(), b"row-64");
    }

    #[test]
    fn test_cop_handler_ctx_attaches_source_stmt_trace_info() {
        let sctx = crate::adapter::tests::MockSession::new(1);
        let stmt_ctx = sctx.get_session_vars().stmt_ctx_arc();
        let killer = sctx.sql_killer();
        let cancel = tidb_runtime::KillCancel::new(killer.signal_handle());
        let mut ctx = ExecCtx::with_killer(Arc::clone(&stmt_ctx), killer, cancel);

        // 1. Missing context / source_stmt leaves trace_info unchanged (None).
        let empty_req = coprocessor::Request::default();
        cop_handler_ctx(&mut ctx, &empty_req);
        assert!(ctx.trace_info.is_none());

        // 2. Populated SourceStmt attaches connection_id and session_alias.
        let req = coprocessor::Request {
            context: Some(tikv_client::proto::kvrpcpb::Context {
                source_stmt: Some(tikv_client::proto::kvrpcpb::SourceStmt {
                    connection_id: 4242,
                    session_alias: "diag-peer".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        cop_handler_ctx(&mut ctx, &req);
        let ti = ctx.trace_info.expect("trace_info attached");
        assert_eq!(ti.connection_id, 4242);
        assert_eq!(ti.session_alias, "diag-peer");
    }
}
