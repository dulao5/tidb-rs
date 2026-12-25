//! Router tests (VS1-02): the routing order with one case per step-0 condition, the AST
//! pre-check, fallback with state restore (§4.6), `strict`, the previous-statement state in
//! both orders (§4.5), the prepared-statement combinations and stmt-id routing (§4.7), and
//! the session-state sync (§4.1).
//!
//! The PoC is a stand-in ([`FakePoc`]: no cluster); the new stack is either the real phase-0
//! [`NewSession`] or a scripted one ([`FakeNew`]) around a real `tidb_session::Session`, so
//! that the paths the phase-0 session never takes (answers, Go-ported errors, `Blocked` after
//! writing session state) are covered too.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::executor::block_on;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::errors;
use tidb_metrics::StmtType;
use tidb_mysql_protocol::constants::cursor_type;
use tidb_mysql_protocol::{ColumnDef, ColumnType, OkInfo, Param, PreparedInfo, Response};
use tidb_mysql_protocol::{RawParams, ResultSet, SqlError, Value};
use tidb_parser::ast;
use tidb_session::Session;
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session_state::TxnReadTS;
use tidb_sql::ir::{SetAssignment, SetValue};
use tidb_sql::{Lowered, Statement};

use super::newstack::{ClusterGlobals, NewSession, compiled_defaults_cache};
use super::*;

// ---------------------------------------------------------------------------------------------
// The PoC stand-in.

/// What the stand-in PoC did.
#[derive(Default)]
struct FakePoc {
    values: PocValues,
    /// Assignments the last SET applied.
    set_applied: usize,
    schema_version: Option<i64>,
    in_txn: bool,
    /// Rows a SELECT returns.
    rows: usize,
    /// Column definitions of its results (and of its PREPARE).
    columns: Vec<ColumnDef>,
    prepare_fails: bool,
    prepared: HashMap<u32, Lowered>,
    log: Vec<String>,
    /// The last SELECT lowered & passed into `FakePoc::run`.
    last_run: Option<Lowered>,
    /// The schema sync's registry: when set, the schema version is the real PoC's
    /// computation over it, and `schema_version` is ignored.
    registry: Option<Arc<crate::poc_registry::PocRegistry>>,
    /// The plan-cache decisions handed over at PREPARE (#512), by statement id.
    cacheability: HashMap<u32, crate::plan_cache::PrepareCacheability>,
    /// How often the router cleared the PoC's warnings.
    warnings_cleared: usize,
    /// When true, `Statement::ShowWarnings` returns `warnings` instead of `Err(not_supported)`.
    show_warnings_enabled: bool,
    /// PoC statement warnings (used by `SHOW WARNINGS` and `append_error_warning`).
    warnings: Vec<tidb_base::contextutil::SQLWarn>,
    /// Optional error returned by `FakePoc::run` / `FakePoc::execute` for `SELECT` statements.
    select_err: Option<SqlError>,
    /// Resource group synced back from the new stack after `SET RESOURCE GROUP`.
    resource_group_name: String,
    /// Active roles synced back from the new stack after `SET ROLE`.
    active_roles: Vec<tidb_parser::auth::RoleIdentity>,
    /// Whether the current command already recorded a statement start (mirrors `StmtMetrics::active`).
    stmt_started: bool,
}

fn col(name: &str) -> ColumnDef {
    ColumnDef::new(name, ColumnType::LongLong)
}

fn poc() -> FakePoc {
    FakePoc {
        values: PocValues {
            current_db: None,
            collation_database: None,
            charset: "utf8mb4".into(),
            collation: "utf8mb4_bin".into(),
            results_charset: Some("utf8mb4".into()),
        },
        schema_version: Some(1),
        rows: 3,
        columns: vec![col("c")],
        ..FakePoc::default()
    }
}

impl FakePoc {
    fn result_set(&self) -> Response {
        Response::ResultSet(ResultSet {
            columns: self.columns.clone(),
            rows: vec![vec![Value::Int(1)]; self.rows],
            warnings: 0,
        })
    }
}

impl PocEngine for FakePoc {
    fn admissible_schema_version(&self) -> Option<i64> {
        match &self.registry {
            Some(r) => crate::router_schema_version(Some(r)),
            None => self.schema_version,
        }
    }
    fn in_txn(&self) -> bool {
        self.in_txn
    }
    fn txn_write_error(&mut self, stmt: &ast::Stmt) -> Option<SqlError> {
        // Like the PoC: a write in its transaction is 1792.
        (self.in_txn && tidb_sql::ir::writes_in_txn(stmt)).then(crate::read_only_txn_error)
    }
    fn values(&self) -> PocValues {
        self.values.clone()
    }
    fn set_db_from_new(&mut self, db: Option<String>, collation_database: Option<String>) {
        self.values.current_db = db;
        if collation_database.is_some() {
            self.values.collation_database = collation_database;
        }
    }
    fn set_resource_group_from_new(&mut self, name: String) {
        self.resource_group_name = name;
    }
    fn set_active_roles_from_new(&mut self, roles: Vec<tidb_parser::auth::RoleIdentity>) {
        self.active_roles = roles;
    }
    fn set_session_values_from_new(&mut self, changed: &[(String, String)]) -> Vec<String> {
        // Like the PoC: the connection charset and collation follow the new session; a
        // charset other than the prototype's is a value the PoC cannot honour.
        self.log.push(format!(
            "sync from new {}",
            changed
                .iter()
                .map(|(n, v)| format!("{n}={v}"))
                .collect::<Vec<_>>()
                .join(",")
        ));
        let mut unfit = Vec::new();
        for (name, value) in changed {
            match name.as_str() {
                "character_set_client" => self.values.charset = value.clone(),
                "collation_connection" => self.values.collation = value.clone(),
                "character_set_results" => {
                    self.values.results_charset = (!value.is_empty()).then(|| value.clone())
                }
                _ => {}
            }
            if name.starts_with("character_set_") && value == "gbk" {
                unfit.push(name.clone());
            }
        }
        unfit
    }
    fn set_applied(&self) -> usize {
        self.set_applied
    }
    fn begin_command(&mut self) {
        self.stmt_started = false;
    }
    fn start_statement(&mut self, kind: StmtType, _parse: Duration) {
        if self.stmt_started {
            return;
        }
        self.stmt_started = true;
        self.log.push(format!("start {kind:?}"));
    }
    fn start_new_stack_statement(&mut self, kind: StmtType, _parse: Duration) {
        self.stmt_started = true;
        self.log.push(format!("start_new {kind:?}"));
    }
    fn start_fallback_statement(
        &mut self,
        kind: StmtType,
        _parse: Duration,
        stmt_already_counted: bool,
        compile_already_recorded: bool,
    ) {
        self.stmt_started = true;
        self.log.push(format!(
            "start_fallback {kind:?} stmt={stmt_already_counted} compile={compile_already_recorded}"
        ));
    }
    fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
        Box::pin(async move {
            if !matches!(lowered.stmt, Statement::ShowWarnings { .. }) {
                self.warnings.clear();
            }
            match &lowered.stmt {
                Statement::Select(_) => {
                    self.log.push("run select".into());
                    self.last_run = Some(lowered.clone());
                    if let Some(err) = &self.select_err {
                        return Err(err.clone());
                    }
                    Ok(self.result_set())
                }
                Statement::Set(assignments) => {
                    self.log.push("run set".into());
                    self.set_applied = 0;
                    for a in assignments {
                        // Like the PoC: user variables and fenced system variables (`tidb_txn_mode`)
                        // are rejected with 1235, and assignments before the failing one stay applied.
                        if matches!(a, SetAssignment::UserVar { .. }) {
                            return Err(SqlError::not_supported("user variables"));
                        }
                        if let SetAssignment::SysVar { name, .. } = a
                            && name == "tidb_txn_mode"
                        {
                            return Err(SqlError::not_supported("setting system variable"));
                        }
                        self.set_applied += 1;
                        if let SetAssignment::Names { charset, collation } = a {
                            let cs = charset.clone().unwrap_or_else(|| "utf8mb4".into());
                            self.values.collation =
                                collation.clone().unwrap_or_else(|| format!("{cs}_bin"));
                            self.values.results_charset = Some(cs.clone());
                            self.values.charset = cs;
                        }
                    }
                    Ok(Response::Ok(OkInfo::default()))
                }
                Statement::Use(db) => {
                    self.log.push("run use".into());
                    self.values.current_db = Some(db.clone());
                    Ok(Response::Ok(OkInfo::default()))
                }
                Statement::ShowWarnings { errors } if self.show_warnings_enabled => {
                    self.log.push("run show warnings".into());
                    let rs = crate::warnings_result_set(&self.warnings, *errors);
                    Ok(Response::ResultSet(rs))
                }
                _ => Err(SqlError::not_supported("this statement")),
            }
        })
    }
    fn prepare(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
        Box::pin(async move {
            self.log.push(format!("prepare {stmt_id}"));
            if self.prepare_fails {
                return Err(SqlError::not_supported("this statement on the PoC"));
            }
            let param_count = lowered.param_count as u16;
            self.prepared.insert(stmt_id, lowered);
            Ok(PreparedInfo {
                param_count,
                columns: self.columns.clone(),
                ..Default::default()
            })
        })
    }
    fn execute(
        &mut self,
        stmt_id: u32,
        params: Vec<Param>,
    ) -> BoxFut<'_, Result<Response, SqlError>> {
        Box::pin(async move {
            // As the real `execute_inner`: it starts the statement itself (a no-op when
            // `start_fallback_statement` already started this command).
            if !self.stmt_started {
                self.stmt_started = true;
                self.log.push("start Select".into());
            }
            self.log.push(format!("execute {stmt_id}"));
            if !params.is_empty() {
                self.log.push(format!("params {params:?}"));
            }
            if !self.prepared.contains_key(&stmt_id) {
                return Err(SqlError::unknown_stmt(stmt_id, "stmt_execute"));
            }
            if let Some(err) = &self.select_err {
                return Err(err.clone());
            }
            Ok(self.result_set())
        })
    }
    fn close(&mut self, stmt_id: u32) {
        self.log.push(format!("close {stmt_id}"));
        self.prepared.remove(&stmt_id);
    }
    fn clear_warnings(&mut self) {
        self.warnings_cleared += 1;
        self.warnings.clear();
    }
    fn warnings(&self) -> Vec<tidb_base::contextutil::SQLWarn> {
        self.warnings.clone()
    }
    fn set_cacheability(&mut self, stmt_id: u32, c: crate::plan_cache::PrepareCacheability) {
        self.cacheability.insert(stmt_id, c);
    }
    fn append_error_warning(&mut self, warn: tidb_base::contextutil::SQLWarn) {
        self.warnings.push(warn);
    }
}

// ---------------------------------------------------------------------------------------------
// The scripted new stack.

/// What the scripted new stack answers.
#[derive(Clone, Debug, PartialEq)]
enum Answer {
    /// A result set with the given column; writes session state like Go's statement path.
    Rows,
    /// A Go-ported error (1054).
    GoError,
    /// The error distsql's select result makes of a coprocessor response whose
    /// `SelectResponse.error` TiKV set: `ClassTiKV.Synthesize(code, msg)`.
    CopError(i32, &'static str),
    /// A plain Go error (`errors.New`), not a `*terror.Error`.
    PlainError(&'static str),
    /// The 1235 of `tidb_rc_read_check_ts` (sessiontxn, N11 D11): TiDB's "not supported",
    /// not a boundary stub.
    RcReadCheckTsNotSupported,
    /// Writes session state, then hits the boundary stub of this block.
    Blocked(&'static str),
    /// Opens the executors (the executed-statement count moves), then a boundary stub: a
    /// bug of the new stack (plan §4.3).
    BlockedAfterOpen(&'static str),
    /// Mutates `@a` and adds `@b` before returning a post-open `Blocked` error.
    BlockedAfterOpenMutatingUserVars(&'static str),
}

#[derive(Default)]
struct Script {
    answer: Option<Answer>,
    prepare: Option<Answer>,
    version: Option<i64>,
    columns: Vec<ColumnDef>,
    log: Vec<String>,
    next_id: u32,
    /// The new session's executed-statement count as the router sees it.
    executed: u64,
}

struct FakeNew {
    session: Session,
    script: Arc<Mutex<Script>>,
    /// The sysvar cache behind the session's accessor (`None`: always ready).
    globals: Option<Arc<tidb_systable::sysvar_cache::SysVarCache>>,
}

/// What Go's statement path writes before it opens an executor (and a SELECT after it).
fn write_statement_state(s: &mut Session) {
    let mut sc = new_stmt_ctx();
    sc.in_select_stmt = true;
    // ResetContextOfStmt carries the previous statement's LAST_INSERT_ID() over.
    sc.prev_last_insert_id = s.vars().stmt_ctx().prev_last_insert_id;
    s.vars_mut().set_stmt_ctx(Arc::new(sc));
    let v = s.vars_mut();
    v.stmt_ctx()
        .append_warning(errors::new("new-stack warning"));
    v.stmt_ctx().append_error(errors::new("new-stack error"));
    v.stmt_ctx().set_use_chunk_alloc();
    v.found_in_plan_cache = true;
    v.found_in_binding = true;
    v.last_found_rows = 5;
    v.last_query_info.start_ts = 99;
    v.last_txn_info = "{\"start_ts\":99}".into();
    v.state.txn_ctx.start_ts = 99;
}

impl FakeNew {
    fn run(&mut self, answer: Option<Answer>, what: String) -> Result<Response, Error> {
        let mut script = self.script.lock().unwrap();
        script.log.push(what);
        match answer.expect("the scripted new stack was called unexpectedly") {
            Answer::Rows => {
                write_statement_state(&mut self.session);
                Ok(Response::ResultSet(ResultSet {
                    columns: script.columns.clone(),
                    rows: vec![vec![Value::Int(2)]],
                    warnings: 2,
                }))
            }
            Answer::GoError => Err(tidb_base::dbterror::plannererrors::ErrUnknownColumn
                .gen_with_stack_by_args(vec!["x".into(), "field list".into()])),
            Answer::CopError(code, msg) => {
                Err(tidb_base::dbterror::ClassTiKV.synthesize(code, msg))
            }
            Answer::PlainError(msg) => Err(errors::new(msg)),
            Answer::RcReadCheckTsNotSupported => {
                Err(tidb_sessiontxn::isolation::err_rc_read_check_ts_not_supported())
            }
            Answer::Blocked(block) => {
                write_statement_state(&mut self.session);
                Err(blocked(block, "something"))
            }
            Answer::BlockedAfterOpen(block) => {
                write_statement_state(&mut self.session);
                script.executed += 1;
                Err(blocked(block, "something after the executors opened"))
            }
            Answer::BlockedAfterOpenMutatingUserVars(block) => {
                write_statement_state(&mut self.session);
                let uv = &self.session.vars().state.user_vars;
                uv.set_user_var_val("a", tidb_types::datum::new_int_datum(999));
                uv.set_user_var_type(
                    "a",
                    tidb_parser::types::FieldType::new(tidb_base::mysql::TypeLonglong),
                );
                uv.set_user_var_val("b", tidb_types::datum::new_string_datum("leaked"));
                uv.set_user_var_type(
                    "b",
                    tidb_parser::types::FieldType::new(tidb_base::mysql::TypeVarString),
                );
                script.executed += 1;
                Err(blocked(block, "something after the executors opened"))
            }
        }
    }
}

impl NewStack for FakeNew {
    fn session(&self) -> &Session {
        &self.session
    }
    fn session_mut(&mut self) -> &mut Session {
        &mut self.session
    }
    fn info_schema_version(&self) -> Option<i64> {
        self.script.lock().unwrap().version
    }
    fn globals_ready(&self) -> bool {
        self.globals.as_ref().is_none_or(|c| !c.needs_rebuild())
    }
    fn executed_stmts(&self) -> u64 {
        self.script.lock().unwrap().executed
    }
    fn execute<'a>(
        &'a mut self,
        stmt: ast::Stmt,
        sql: &'a str,
    ) -> BoxFut<'a, Result<Response, Error>> {
        // A system-variable `SET` runs on the real new session (`SetExecutor`), as the
        // production new stack does (`specs/D12.12-set` §3.2), unless the script blocks it.
        let scripted_block = matches!(self.script.lock().unwrap().answer, Some(Answer::Blocked(_)));
        if let ast::Stmt::Set(set) = &stmt
            && !scripted_block
            && set.variables.iter().any(|v| {
                v.is_system
                    || v.name == tidb_parser::ast::SET_NAMES
                    || v.name == tidb_parser::ast::SET_CHARSET
            })
        {
            self.script.lock().unwrap().log.push("execute set".into());
            return Box::pin(async move {
                self.session
                    .execute_stmt(stmt, sql)
                    .await
                    .map(|_| Response::Ok(OkInfo::default()))
            });
        }
        let answer = self.script.lock().unwrap().answer.clone();
        let r = self.run(answer, "execute".into());
        Box::pin(async move { r })
    }
    fn prepare<'a>(&'a mut self, _sql: &'a str) -> BoxFut<'a, Result<NewPrepared, Error>> {
        let answer = self.script.lock().unwrap().prepare.clone();
        let r = self.run(answer, "prepare".into()).map(|_| {
            let mut script = self.script.lock().unwrap();
            script.next_id += 1;
            NewPrepared {
                stmt_id: 100 + script.next_id,
                info: PreparedInfo {
                    param_count: 0,
                    columns: script.columns.clone(),
                    ..Default::default()
                },
                column_infos: Vec::new(),
            }
        });
        Box::pin(async move { r })
    }
    fn execute_prepared<'a>(
        &'a mut self,
        stmt_id: u32,
        params: &'a [Param],
        _raw: &'a RawParams,
    ) -> BoxFut<'a, Result<Response, Error>> {
        if !params.is_empty() {
            self.script
                .lock()
                .unwrap()
                .log
                .push(format!("params {params:?}"));
        }
        let answer = self.script.lock().unwrap().answer.clone();
        let r = self.run(answer, format!("execute {stmt_id}"));
        Box::pin(async move { r })
    }
    fn execute_prepared_streaming<'a>(
        &'a mut self,
        stmt_id: u32,
        _args: Vec<tidb_expression::param::BinaryParam>,
    ) -> BoxFut<'a, Result<Option<tidb_server::resultset::ResultSet>, Error>> {
        let answer = self.script.lock().unwrap().answer.clone();
        let r = self
            .run(answer, format!("execute_streaming {stmt_id}"))
            .map(|_| None);
        Box::pin(async move { r })
    }
    fn close(&mut self, stmt_id: u32) {
        self.script
            .lock()
            .unwrap()
            .log
            .push(format!("close {stmt_id}"));
    }
}

fn scripted(mode: NewStackMode, poc: &FakePoc) -> (Router, Arc<Mutex<Script>>) {
    let script = Arc::new(Mutex::new(Script {
        columns: vec![col("c")],
        ..Script::default()
    }));
    let new = FakeNew {
        session: crate::router::newstack::new_test_session(Box::new(
            ClusterGlobals::compiled_defaults(),
        )),
        script: script.clone(),
        globals: None,
    };
    let r = Router::new(mode, Box::new(new), &poc.values());
    (r, script)
}

/// An InfoSchema with `test.sbtest1 (id BIGINT PRIMARY KEY, c CHAR(120))`, built by a full
/// load as the domain builds it.
fn sbtest_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: 110,
        // The database's id, as the InfoSchema loader sets it.
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            col(1, "id", tidb_base::mysql::TypeLonglong),
            col(2, "c", tidb_base::mysql::TypeString),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

/// The real new session, with an InfoSchema that has `test.sbtest1`.
fn real(mode: NewStackMode, poc: &FakePoc) -> Router {
    // `tidb_enable_metadata_lock` on, as on a cluster (Go's default).
    tidb_sessionctx::variable::tidb_vars::EnableMDL
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut new = NewSession::new(None, None, None, compiled_defaults_cache());
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    new.session_mut().vars_mut().user = Some(tidb_parser::auth::UserIdentity {
        username: "root".to_owned(),
        hostname: "%".to_owned(),
        auth_username: "root".to_owned(),
        auth_hostname: "%".to_owned(),
        ..Default::default()
    });
    Router::new(mode, Box::new(new), &poc.values())
}

fn parse(sql: &str) -> ast::Stmt {
    tidb_sql::ir::parse_one(sql).unwrap()
}

fn parse_with(sql: &str, r: &Router) -> ast::Stmt {
    tidb_sql::ir::parse_one_with(sql, &r.parse_options()).unwrap()
}

/// Decodes one MySQL text-protocol result row from [`EncodedResultSet`] into column byte slices.
fn decode_text_row(mut packet: &[u8], ncols: usize) -> Vec<Option<Vec<u8>>> {
    let mut out = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let (&first, rest) = packet.split_first().expect("truncated text row");
        if first == 0xfb {
            out.push(None);
            packet = rest;
            continue;
        }
        let (len, rest) = match first {
            0..=250 => (usize::from(first), rest),
            0xfc => {
                let (b, r) = rest.split_at(2);
                (usize::from(u16::from_le_bytes([b[0], b[1]])), r)
            }
            other => panic!("unexpected length-encoded prefix {other:#x}"),
        };
        let (val, next) = rest.split_at(len);
        out.push(Some(val.to_vec()));
        packet = next;
    }
    assert!(packet.is_empty(), "trailing bytes in row: {packet:?}");
    out
}

fn encoded_cell(res: &Result<Response, SqlError>) -> Vec<u8> {
    let Ok(Response::Encoded(enc)) = res else {
        panic!("expected encoded response, got {res:?}");
    };
    assert_eq!(enc.rows.len(), 1, "expected 1 row, got {:?}", enc.rows);
    decode_text_row(&enc.rows[0], enc.columns.len())
        .into_iter()
        .next()
        .flatten()
        .expect("non-NULL cell")
}

fn rows(r: &Result<Response, SqlError>) -> Option<(usize, Vec<ColumnDef>)> {
    match r {
        Ok(Response::ResultSet(rs)) => Some((rs.rows.len(), rs.columns.clone())),
        _ => None,
    }
}

fn get(router: &mut Router, var: &str) -> String {
    router
        .new
        .session_mut()
        .vars_mut()
        .get_session_or_global_system_var(var)
        .unwrap()
}

const POINT: &str = "SELECT c FROM sbtest1 WHERE id = 1";

/// The new session's snapshot, comparable across two sessions: without the random seed of
/// `RAND()` that every session draws when it opens.
fn snap(r: &Router) -> String {
    let s = r.new.session().state_snapshot();
    let Some(i) = s.find("rng: MysqlRng {") else {
        return s;
    };
    let j = i + s[i..].find('}').expect("closing brace") + 1;
    format!("{}{}", &s[..i], &s[j..])
}

// ---------------------------------------------------------------------------------------------
// Mode, steps 1 and 2.

#[test]
fn mode_parsing() {
    assert_eq!("off".parse(), Ok(NewStackMode::Off));
    assert_eq!("fallback".parse(), Ok(NewStackMode::Fallback));
    assert_eq!("strict".parse(), Ok(NewStackMode::Strict));
    assert!("on".parse::<NewStackMode>().is_err());
    assert_eq!(NewStackMode::default(), NewStackMode::Off);
}

#[test]
fn kind_and_ast_precheck() {
    let p = poc();
    let r = real(NewStackMode::Fallback, &p);
    let route = |sql: &str| r.route(&parse(sql), &p, false);
    for ok in [
        POINT,
        "SELECT 1",
        "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 10 ORDER BY c LIMIT 10",
        "SELECT id + 1, c FROM test.t WHERE id > 5 AND pad LIKE 'a%'",
        "SELECT * FROM t WHERE 1 = 0",
        "SELECT c FROM t WHERE id IN (1, 2, 3)",
        "SELECT coalesce(c, 1) FROM t",
        // VS2-04a: single-table aggregates, GROUP BY, and HAVING route to the new stack.
        "SELECT count(*) FROM t",
        "SELECT sum(k) FROM t WHERE id < 5",
        "SELECT c FROM t GROUP BY c",
        "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 1 AND 100",
        "SELECT COUNT(*), MIN(k), MAX(k), AVG(k) FROM sbtest1",
        "SELECT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > 10 ORDER BY k",
        "SELECT COUNT(DISTINCT k) FROM sbtest1",
        // VS2-04b: single-table SELECT DISTINCT routes to the new stack.
        "SELECT DISTINCT 1",
        "SELECT DISTINCT c FROM t",
        "SELECT DISTINCTROW c FROM t",
        "SELECT DISTINCT k FROM sbtest1",
        "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c",
        "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c LIMIT 10 OFFSET 2",
        "SELECT DISTINCT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > 10 ORDER BY k",
        // GROUP BY ... WITH ROLLUP (the Expand operator) and GROUPING() route to the new stack.
        "SELECT k, SUM(id) FROM t GROUP BY k WITH ROLLUP",
        "SELECT DISTINCT k FROM t GROUP BY k WITH ROLLUP",
        "SELECT k, GROUPING(k) FROM t GROUP BY k WITH ROLLUP",
        // VSJ-07 (VS-Join plan §4.1 rule b): joins of base tables route to the new stack.
        "SELECT c FROM t JOIN u ON t.id = u.id",
        "SELECT DISTINCT c FROM t JOIN u ON t.id = u.id",
        "SELECT c FROM t, u",
        "SELECT c FROM t AS x LEFT JOIN u AS y ON x.id = y.id AND y.k > 1",
        "SELECT c FROM t RIGHT JOIN u USING (id)",
        "SELECT c FROM t NATURAL JOIN u",
        "SELECT c FROM t STRAIGHT_JOIN u ON t.id = u.id",
        "SELECT c FROM t JOIN (u JOIN v ON u.id = v.id) ON t.id = u.id",
        "SELECT c FROM t CROSS JOIN u CROSS JOIN v WHERE t.id = u.id",
        // VSJ-12: derived tables route to the new stack, alone, nested, inside a join and with
        // their own clauses; their SELECT is checked like the statement.
        "SELECT c FROM (SELECT c FROM t) x",
        "SELECT DISTINCT c FROM (SELECT c FROM t) x",
        "SELECT x.c FROM (SELECT c AS c FROM t WHERE id > 1) AS x",
        "SELECT c FROM t JOIN (SELECT id FROM u) x ON t.id = x.id",
        "SELECT c FROM (SELECT id FROM u) x JOIN t ON t.id = x.id",
        "SELECT c FROM (SELECT c FROM (SELECT c FROM t) y) x",
        "SELECT k, n FROM (SELECT k, COUNT(*) AS n FROM t GROUP BY k HAVING n > 1 ORDER BY k LIMIT 3) x",
        "SELECT c FROM t LEFT JOIN (u JOIN (SELECT id FROM v) w ON u.id = w.id) ON t.id = u.id",
        // D09.6: subqueries in expressions route to the new stack; their inner SELECT is
        // checked like the statement (unported execution shapes fall back from planner/builder).
        "SELECT c FROM t JOIN u ON t.id IN (SELECT id FROM v)",
        "SELECT c FROM (SELECT c FROM t WHERE id IN (SELECT id FROM u)) x",
        "SELECT c FROM (SELECT (SELECT 1) AS c FROM t) x",
        "SELECT c FROM (SELECT c FROM (SELECT c FROM t WHERE EXISTS (SELECT 1 FROM u)) y) x",
        "SELECT c FROM (SELECT c, id FROM t) x WHERE x.id = (SELECT MAX(id) FROM u)",
        "SELECT c FROM (SELECT c, id FROM t) x WHERE x.id IN (SELECT id FROM u)",
        "SELECT c FROM t WHERE id IN (SELECT id FROM u)",
        "SELECT DISTINCT c FROM t WHERE id IN (SELECT id FROM u)",
        "SELECT c FROM t WHERE EXISTS (SELECT 1 FROM u)",
        "SELECT (SELECT 1) FROM t",
        "SELECT SUM((SELECT 1)) FROM t",
        "SELECT c FROM t GROUP BY (SELECT 1)",
        "SELECT c FROM t GROUP BY c HAVING EXISTS (SELECT 1 FROM u)",
        "SELECT GROUP_CONCAT(c ORDER BY (SELECT 1)) FROM t",
        "SELECT c FROM t WHERE id > ANY (SELECT id FROM u)",
        // D09.5: set operations (UNION / INTERSECT / EXCEPT), including derived tables and subqueries.
        "SELECT 1 UNION SELECT 2",
        "SELECT 1 UNION ALL SELECT 2",
        // D05.4 stale read SR3: `AS OF TIMESTAMP` routes to the new stack, at any depth.
        "SELECT c FROM t AS OF TIMESTAMP NOW() WHERE id = 1",
        "SELECT DISTINCT c FROM t AS OF TIMESTAMP NOW() WHERE id = 1",
        "SELECT c FROM t JOIN u AS OF TIMESTAMP NOW() ON t.id = u.id",
        "SELECT c FROM (SELECT c FROM t AS OF TIMESTAMP NOW()) x",
        "SELECT (SELECT v FROM t AS OF TIMESTAMP @a WHERE id = 1) AS v",
        "SELECT DISTINCT c FROM t UNION SELECT c FROM t",
        "SELECT c FROM t INTERSECT SELECT c FROM u",
        "SELECT c FROM t EXCEPT SELECT c FROM u",
        "SELECT c FROM (SELECT c FROM t UNION SELECT c FROM u) x",
        "SELECT c FROM t JOIN (SELECT c FROM t UNION ALL SELECT c FROM u) x ON t.c = x.c",
        "SELECT c FROM t WHERE id IN (SELECT id FROM u UNION SELECT id FROM v)",
        "EXPLAIN SELECT 1 UNION ALL SELECT 2",
        // D09.5 CTEs (non-recursive & recursive, top-level / set-op / derived / subquery).
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "WITH x AS (SELECT 1) SELECT DISTINCT * FROM x",
        "WITH c AS (SELECT 1 AS a) SELECT a FROM c UNION SELECT 2",
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) SELECT n FROM t",
        "SELECT c FROM (WITH w AS (SELECT c FROM t) SELECT c FROM w) x",
        "SELECT c FROM t WHERE id IN (WITH w AS (SELECT id FROM u) SELECT id FROM w)",
        "SELECT c FROM t WHERE EXISTS (WITH w AS (SELECT 1) SELECT * FROM w)",
        // `@@tidb_current_ts` and `TIDB_CURRENT_TSO()` without a subquery stay on the new stack.
        "SELECT @@tidb_current_ts",
        "SELECT TIDB_CURRENT_TSO()",
        "USE test",
        // D12.12 SET1: session SET of a PoC-honoured variable, NAMES and CHARSET.
        "SET NAMES utf8mb4",
        "SET CHARACTER SET utf8mb4",
        "SET @@sql_mode = ''",
        "SET @a = 1, @@sql_mode = ''",
        "SET SESSION time_zone = '+08:00', tidb_mem_quota_query = 1024",
        "SET no_such_variable = 1",
    ] {
        assert_eq!(route(ok), Route::New, "{ok}");
    }
    for (sql, want) in [
        // D12.12 SET2 + D05.4 SR4-SR6: GLOBAL / instance scope stay on the PoC;
        // all session-scope system variables (including stale-read variables) route to the new stack.
        ("SET GLOBAL sql_mode = ''", Reason::Kind),
        ("SET @@global.sql_mode = '', @a = 1", Reason::Kind),
        (
            "SET @@sql_mode = '', @@global.time_zone = '+00:00'",
            Reason::Kind,
        ),
        ("SET tidb_enable_ddl = OFF", Reason::Kind),
        (
            "WITH c AS (SELECT `nextval`() FROM t) SELECT * FROM c",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM t UNION SELECT nextval(seq) FROM u",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM t UNION SELECT c FROM u FOR UPDATE",
            Reason::Ast("locking clause"),
        ),
        // Unported functions and parameter markers in a join's ON condition stay with the
        // PoC.
        (
            "SELECT c FROM t JOIN u ON nextval(seq) = u.id",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM t JOIN u ON t.id = ?",
            Reason::Ast("parameter marker"),
        ),
        // A derived table's SELECT goes through the same checks as the statement (VSJ-12): what
        // the new stack cannot run inside it stays with the PoC, at any depth.
        (
            "SELECT c FROM (SELECT c FROM t FOR UPDATE) x",
            Reason::Ast("locking clause"),
        ),
        (
            "SELECT c FROM (SELECT nextval(seq) AS c FROM t) x",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM (SELECT c FROM t WHERE id = ?) x",
            Reason::Ast("parameter marker"),
        ),
        // `@@tidb_current_ts` combined with any subquery stays on the PoC so lazy read-TS
        // retry cannot expose an activated transaction TS to expressions planned before the
        // first KV subquery.
        (
            "SELECT @@tidb_current_ts > 0, EXISTS (SELECT 1 FROM t)",
            Reason::Ast("tidb_current_ts with subquery"),
        ),
        (
            "SELECT EXISTS (SELECT 1 FROM dual WHERE @@tidb_current_ts > 0), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("tidb_current_ts with subquery"),
        ),
        (
            "SELECT @@session.tidb_current_ts, (SELECT 1)",
            Reason::Ast("tidb_current_ts with subquery"),
        ),
        (
            "SELECT TIDB_CURRENT_TSO() > 0, EXISTS (SELECT 1 FROM t)",
            Reason::Ast("tidb_current_ts with subquery"),
        ),
        (
            "SELECT TIDB_CURRENT_TSO(), (SELECT 1)",
            Reason::Ast("tidb_current_ts with subquery"),
        ),
        // Side-effecting expressions inside subqueries must remain rejected by the router
        // precheck so compile-time retry after lazy `GetStmtReadTS` cannot replay side effects.
        (
            "SELECT EXISTS (SELECT @a := @a + 1), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("variable"),
        ),
        ("SET @v = (SELECT @a := @a + 1)", Reason::Ast("variable")),
        ("SELECT (SELECT @a := 1)", Reason::Ast("variable")),
        (
            "SET @v = (SELECT 1), @t = @@tidb_current_ts",
            Reason::Ast("tidb_current_ts with subquery"),
        ),
        (
            "SELECT EXISTS (SELECT sleep(0)), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("side-effecting function in subquery"),
        ),
        (
            "SELECT EXISTS (SELECT get_lock('k', 0)), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("side-effecting function in subquery"),
        ),
        (
            "SELECT EXISTS (SELECT release_lock('k')), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("side-effecting function in subquery"),
        ),
        (
            "SELECT EXISTS (SELECT release_all_locks()), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("side-effecting function in subquery"),
        ),
        (
            "SELECT EXISTS (SELECT nextval(seq)), EXISTS (SELECT 1 FROM t)",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM t WHERE id = (SELECT nextval(seq) FROM u)",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM t WHERE id > ANY (SELECT id FROM u FOR UPDATE)",
            Reason::Ast("locking clause"),
        ),
        (
            "SELECT c FROM t WHERE id = (SELECT id FROM u WHERE id = ?)",
            Reason::Ast("parameter marker"),
        ),
        (
            "SELECT SUM(nextval(seq)) FROM t",
            Reason::Ast("function not ported"),
        ),
        ("SELECT c FROM t FOR UPDATE", Reason::Ast("locking clause")),
        (
            "SELECT DISTINCT c FROM t FOR UPDATE",
            Reason::Ast("locking clause"),
        ),
        (
            "SELECT SUM(nextval(seq)) OVER () FROM t",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT ROW_NUMBER() OVER (ORDER BY nextval(seq)) FROM t",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT `nextval`() FROM t",
            Reason::Ast("function not ported"),
        ),
        (
            "SELECT c FROM t WHERE id = ?",
            Reason::Ast("parameter marker"),
        ),
        (
            "SELECT DISTINCT c FROM t WHERE id = ?",
            Reason::Ast("parameter marker"),
        ),
        (
            "SELECT k, SUM(id) FROM t GROUP BY k HAVING SUM(id) > ?",
            Reason::Ast("parameter marker"),
        ),
    ] {
        assert_eq!(route(sql), Route::Poc(want), "{sql}");
    }
    for ok in [
        "SELECT @@max_allowed_packet, @@wait_timeout",
        "SELECT @x",
        "SELECT c FROM t WHERE id = @x",
        "SELECT c FROM t JOIN u ON t.id = @x",
        "SELECT c FROM (SELECT c FROM t WHERE id = @x) x",
        "SELECT @a := @a + 1 FROM t",
        "SET @a = 1, @b = @a + 5",
        "SET @v = (SELECT COUNT(*) FROM t)",
        "SET tidb_opt_agg_push_down = ON",
        "SET tidb_txn_mode = 'optimistic'",
        "SET tidb_cost_model_version = 1",
        "SET tidb_enable_non_prepared_plan_cache = ON",
        "SET tidb_max_chunk_size = 64",
        "SET GLOBAL tidb_general_log = 1",
        "SET tidb_general_log = 1",
        "SET tidb_snapshot = '2020-01-01 00:00:00'",
        "SET tidb_read_staleness = -5",
        "SET tx_read_ts = '2020-01-01 00:00:00'",
        "SET tidb_enable_external_ts_read = ON",
        "SET TRANSACTION READ ONLY AS OF TIMESTAMP NOW()",
        "START TRANSACTION READ ONLY AS OF TIMESTAMP NOW()",
        "SELECT @tidb_current_ts, EXISTS (SELECT 1 FROM t)",
        "SELECT SLEEP(0)",
        "SELECT GET_LOCK('k', 0), RELEASE_LOCK('k'), RELEASE_ALL_LOCKS()",
    ] {
        assert_eq!(route(ok), Route::New, "{ok}");
    }
    // Prepared statements may have `?` (including in aggregate / GROUP BY / HAVING / DISTINCT).
    for ok in [
        "SELECT c FROM t WHERE id = ?",
        "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
        "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?",
        "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
        "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
        "SELECT DISTINCT k FROM sbtest1 WHERE id BETWEEN ? AND ? LIMIT ?",
        "SELECT COUNT(*), MIN(k), MAX(k), AVG(k) FROM sbtest1 WHERE id BETWEEN ? AND ?",
        "SELECT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > ? ORDER BY k",
    ] {
        assert_eq!(r.route(&parse(ok), &p, true), Route::New, "{ok}");
    }
}

// ---------------------------------------------------------------------------------------------
// Step 0: one case per condition.

/// Each condition sends a candidate to the PoC (`session`), and the new stack is not called.
#[test]
fn step0_each_session_condition() {
    type Setup = Box<dyn Fn(&mut Router, &mut FakePoc)>;
    let cases: Vec<(&str, Setup)> = vec![
        (
            "explicit transaction",
            Box::new(|_r: &mut Router, p: &mut FakePoc| p.in_txn = true),
        ),
        (
            "variable unknown to the new session",
            Box::new(|r: &mut Router, p: &mut FakePoc| {
                // The PoC accepts any time zone text; Go rejects this one. D12.12: outside a
                // transaction the new stack runs the SET (and fails like Go), so the PoC only
                // runs it inside its own transaction.
                p.in_txn = true;
                let res = block_on(r.query(p, "SET time_zone = 'not a zone'"));
                assert!(res.is_ok());
                p.in_txn = false;
            }),
        ),
        (
            "cursor",
            Box::new(|r: &mut Router, _: &mut FakePoc| r.set_execute_flags(cursor_type::READ_ONLY)),
        ),
    ];
    for (want, setup) in cases {
        let mut p = poc();
        let (mut r, script) = scripted(NewStackMode::Strict, &p);
        script.lock().unwrap().answer = Some(Answer::Rows);
        setup(&mut r, &mut p);
        assert_eq!(
            r.route(&parse(POINT), &p, false),
            Route::Poc(Reason::Session(want)),
            "{want}"
        );
        if want == "cursor" {
            continue;
        }
        let res = block_on(r.query(&mut p, POINT));
        // Even in strict mode the statement runs on the PoC.
        assert_eq!(rows(&res).map(|r| r.0), Some(3), "{want}");
        assert!(script.lock().unwrap().log.is_empty(), "{want}");
    }
    // D05.4 SR4-SR6: stale-read session states route to the new stack, never step-0 PoC.
    for state in ["tidb_snapshot", "tidb_read_staleness", "tx_read_ts"] {
        let p = poc();
        let (mut r, _script) = scripted(NewStackMode::Strict, &p);
        set_stale_read_state(&mut r, state);
        assert_eq!(r.session_condition(&p), None, "{state}");
        assert_eq!(r.route(&parse(POINT), &p, false), Route::New, "{state}");
    }
}

/// The stale-read state named by the router's 1235 for a table read under it, after checking
/// the whole error (code, SQLSTATE, message).
fn stale_read_error(res: &Result<Response, SqlError>) -> Option<&'static str> {
    let e = res.as_ref().err()?;
    [
        "tidb_snapshot",
        "tidb_read_staleness",
        "tx_read_ts",
        "tidb_enable_external_ts_read",
    ]
    .into_iter()
    .find(|state| {
        e.code == 1235
            && e.state == "42000"
            && e.message
                == format!("This version of TiDB doesn't yet support '{state} (stale reads)'")
    })
}

/// Sets one stale-read state on the new session: `tidb_enable_external_ts_read` is what a new
/// session inherits from the global value a Go node set (`SET GLOBAL ... = ON`).
fn set_stale_read_state(r: &mut Router, state: &str) {
    let vars = r.new.session_mut().vars_mut();
    match state {
        "tidb_snapshot" => vars.snapshot_ts = 1,
        "tidb_read_staleness" => vars.read_staleness = -5,
        "tx_read_ts" => vars.state.txn_read_ts = Some(TxnReadTS::new(7)),
        "tidb_enable_external_ts_read" => vars.enable_external_ts_read = true,
        other => panic!("not a stale-read state: {other}"),
    }
}

/// A table read under a stale-read state never runs on the PoC, which reads at the latest
/// timestamp (Go reads at the external ts / snapshot / staleness):
/// - `Route::New` candidates run on the new stack with `fallback = false`, returning the new
///   stack's 1235 on `Blocked` in both `Fallback` and `Strict` modes;
/// - `Route::Poc` table reads (e.g. unported function syntax) are refused by `stale_read_refusal`
///   with 1235 and never execute on the PoC;
/// - without the stale-read state the same blocked read falls back as before.
#[test]
fn stale_read_states_never_read_tables_on_the_poc() {
    let all = [
        "tidb_enable_external_ts_read",
        "tidb_snapshot",
        "tidb_read_staleness",
        "tx_read_ts",
    ];
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        for state in all {
            let mut p = poc();
            let (mut r, script) = scripted(mode, &p);
            script.lock().unwrap().answer = Some(Answer::Blocked("D05.4"));
            // Without a stale-read state the blocked read falls back (fallback mode).
            if mode == NewStackMode::Fallback {
                let res = block_on(r.query(&mut p, POINT));
                assert_eq!(rows(&res).map(|r| r.0), Some(3), "{state}");
                p.log.clear();
            }
            set_stale_read_state(&mut r, state);
            // 1. Route::New statements stay on the new stack and never fall back to PoC.
            for sql in [POINT, "SELECT count(*) FROM t", "BEGIN"] {
                let res = block_on(r.query(&mut p, sql));
                let e = res.as_ref().unwrap_err();
                assert_eq!(e.code, 1235, "{mode:?} {state}: {sql}: {e:?}");
                assert!(
                    !p.log.iter().any(|l| l.starts_with("run ")),
                    "{mode:?} {state}: {sql}: {:?}",
                    p.log
                );
            }
            // 2. Non-candidate table read hitting PoC path fails closed with 1235, never on PoC.
            let res = block_on(r.query(&mut p, "SELECT nextval(seq) FROM t"));
            assert_eq!(
                res.as_ref().unwrap_err().code,
                1235,
                "{mode:?} {state}: {res:?}"
            );
            assert!(
                !p.log.iter().any(|l| l.starts_with("run ")),
                "{mode:?} {state}: {:?}",
                p.log
            );
        }
    }
}

/// A statement-level stale read (`AS OF TIMESTAMP`, D05.4 stale read spec §4 SR3) routes to
/// the new stack and never falls back to the PoC: a boundary stub there is the client's 1235
/// (the new stack's own, not the PoC's refusal of `AS OF` after a fallback), also in fallback
/// mode, while the same read without `AS OF` still falls back.
#[test]
fn as_of_reads_never_fall_back_to_the_poc() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::Blocked("D05.4"));
    let res = block_on(r.query(&mut p, "SELECT c FROM test.t WHERE id = 1"));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    for sql in [
        "SELECT c FROM test.t AS OF TIMESTAMP NOW() WHERE id = 1",
        "SELECT (SELECT c FROM test.t AS OF TIMESTAMP @a WHERE id = 1) AS v",
        "SELECT c FROM (SELECT c FROM test.t AS OF TIMESTAMP NOW()) x",
    ] {
        p.log.clear();
        script.lock().unwrap().log.clear();
        assert_eq!(r.route(&parse(sql), &p, false), Route::New, "{sql}");
        let res = block_on(r.query(&mut p, sql));
        let want = sql_error(&blocked("D05.4", "this statement on the new stack"));
        assert_eq!(res.as_ref().err(), Some(&want), "{sql}");
        assert!(!script.lock().unwrap().log.is_empty(), "{sql}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run ")),
            "{sql}: {:?}",
            p.log
        );
    }
}

/// A boundary stub at PREPARE of a statement-level stale read (e.g. the metadata lock's
/// `UpdateTableInfo`, `blocked-by:D06.3`, for an `AS OF` before a schema change, D05.4 stale
/// read spec §6 item 17): `COM_STMT_PREPARE` returns the new stack's boundary error in both
/// modes (the PoC refuses `AS OF` itself and never owns the statement, so nothing can read
/// the latest rows); a text `PREPARE` falls back like other statements in fallback mode, where
/// the PoC refuses every text `PREPARE` with its own 1235, and returns the boundary error in
/// strict mode.
#[test]
fn as_of_prepare_blocked_on_the_new_stack_is_a_1235_never_a_poc_read() {
    const AS_OF: &str = "SELECT c FROM test.t AS OF TIMESTAMP NOW() WHERE id = ?";
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().prepare = Some(Answer::Blocked("D06.3"));
        let res = block_on(r.prepare(&mut p, 1, AS_OF));
        let want = sql_error(&blocked(
            "D06.3",
            "preparing this statement on the new stack",
        ));
        assert_eq!(res.err(), Some(want), "{mode:?}");
        assert!(r.owner(1).is_none(), "{mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("prepare")),
            "{mode:?}: {:?}",
            p.log
        );
        // The same blocked PREPARE without `AS OF` is still prepared by the PoC.
        block_on(r.prepare(&mut p, 2, "SELECT c FROM test.t WHERE id = ?")).unwrap();
        assert!(matches!(r.owner(2), Some(Owner::Poc(_))), "{mode:?}");

        // Text PREPARE: its statement text is not parsed before routing.
        script.lock().unwrap().answer = Some(Answer::Blocked("D06.3"));
        let res = block_on(r.query(
            &mut p,
            "PREPARE s FROM 'SELECT c FROM test.t AS OF TIMESTAMP NOW() WHERE id = 1'",
        ));
        let e = res.unwrap_err();
        assert_eq!((e.code, e.state), (1235, "42000"), "{mode:?}");
        let want = if mode == NewStackMode::Strict {
            "This version of TiDB doesn't yet support 'this statement on the new stack (blocked-by:D06.3)'"
        } else {
            "This version of TiDB doesn't yet support 'PREPARE statements (read-only prototype)'"
        };
        assert_eq!(e.message, want, "{mode:?}");
    }
}

/// The same for prepared statements the PoC executes: owned by the PoC (blocked at PREPARE),
/// or shared and falling back at EXECUTE.
#[test]
fn stale_read_states_never_execute_prepared_table_reads_on_the_poc() {
    for state in [
        "tidb_enable_external_ts_read",
        "tidb_snapshot",
        "tidb_read_staleness",
        "tx_read_ts",
    ] {
        let mut p = poc();
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        // PoC-owned.
        script.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        // Shared; EXECUTE blocked on the new stack (the stale-read stub).
        script.lock().unwrap().prepare = Some(Answer::Rows);
        script.lock().unwrap().columns = vec![col("c")];
        block_on(r.prepare(&mut p, 2, POINT)).unwrap();
        assert!(matches!(r.owner(2), Some(Owner::Both { .. })));
        // PoC-owned, reads no table.
        script.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
        block_on(r.prepare(&mut p, 3, "SELECT 1")).unwrap();
        script.lock().unwrap().answer = Some(Answer::Blocked("D05.4"));
        for id in [1, 2] {
            let res = block_on(r.execute(&mut p, id, vec![]));
            assert_eq!(rows(&res).map(|r| r.0), Some(3), "{state}: {id}");
        }
        set_stale_read_state(&mut r, state);
        p.log.clear();
        // PoC-owned table read is refused with stale_read_refusal.
        let res1 = block_on(r.execute(&mut p, 1, vec![]));
        assert_eq!(stale_read_error(&res1), Some(state), "{state}: 1");
        // Shared (Owner::Both) blocked on new stack fails closed with new stack's 1235, no PoC fallback.
        let res2 = block_on(r.execute(&mut p, 2, vec![]));
        assert_eq!(
            res2.as_ref().unwrap_err().code,
            1235,
            "{state}: 2: {res2:?}"
        );
        assert!(
            !p.log.iter().any(|l| l.starts_with("execute ")),
            "{state}: {:?}",
            p.log
        );
        let res = block_on(r.execute(&mut p, 3, vec![]));
        assert_eq!(rows(&res).map(|r| r.0), Some(3), "{state}");
    }
}

/// [`Router::stale_read_state`]: none by default; the external ts read does not count for
/// restricted (internal) SQL, as in Go's `validateStatementReadOnlyInStaleness`.
#[test]
fn stale_read_state_conditions() {
    let p = poc();
    let (mut r, _script) = scripted(NewStackMode::Fallback, &p);
    assert_eq!(r.stale_read_state(), None);
    set_stale_read_state(&mut r, "tidb_enable_external_ts_read");
    r.new.session_mut().vars_mut().in_restricted_sql = true;
    assert_eq!(r.stale_read_state(), None);
    r.new.session_mut().vars_mut().in_restricted_sql = false;
    assert_eq!(r.stale_read_state(), Some("tidb_enable_external_ts_read"));
    r.new.session_mut().vars_mut().enable_external_ts_read = false;
    r.new.session_mut().vars_mut().state.txn_ctx.is_staleness = true;
    assert_eq!(r.stale_read_state(), Some("stale read transaction"));
}

/// Step 0: once initial sync completed and both the session snapshot (`v`) and domain (`pv`)
/// are initialized (`> 0`), a concurrent DDL advancing the domain (`v < pv`) or any positive
/// version pair stays on the new stack (#1612). Uninitialized (`0`) still reports
/// `Reason::SchemaVersion`, and an unadmissible lease (`None`) reports `Reason::SchemaLease`.
#[test]
fn step0_schema_check_admits_positive_versions_and_gates_uninitialized_or_lease() {
    let p = poc();
    let (r, script) = scripted(NewStackMode::Fallback, &p);
    for (v, want) in [
        (None, Route::New),
        (Some(1), Route::New),
        (Some(0), Route::Poc(Reason::SchemaVersion)),
        (Some(2), Route::New),
    ] {
        script.lock().unwrap().version = v;
        assert_eq!(r.route(&parse(POINT), &p, false), want, "{v:?}");
    }
    // Domain advanced ahead of the statement's start snapshot (DDL between refresh & check):
    // must stay on Route::New instead of diverting to legacy PoC.
    let mut p_ahead = poc();
    p_ahead.schema_version = Some(2);
    script.lock().unwrap().version = Some(1);
    assert_eq!(r.route(&parse(POINT), &p_ahead, false), Route::New);
    // Domain version 0 (uninitialized): Reason::SchemaVersion.
    let mut p_zero = poc();
    p_zero.schema_version = Some(0);
    script.lock().unwrap().version = Some(1);
    assert_eq!(
        r.route(&parse(POINT), &p_zero, false),
        Route::Poc(Reason::SchemaVersion)
    );
    // No admissible schema lease: the PoC, with its own reason.
    let mut p = poc();
    p.schema_version = None;
    script.lock().unwrap().version = Some(1);
    assert_eq!(
        r.route(&parse(POINT), &p, false),
        Route::Poc(Reason::SchemaLease)
    );
}

/// Step 0: a statement goes to the new stack only while the synced schema is admissible.
/// Here the node is not registered in the cluster (never registered, or deregistered): the
/// DDL owner does not wait for it, so the new stack's InfoSchema may be two versions behind
/// the data. The ADR 0003 cache still holds the new stack's version, and the versions
/// compare equal; the statement must still run on the PoC, whose path checks the schema at
/// the statement's own timestamp. (The lease and the ported domain's reload are covered by
/// the registry's `new_stack_schema_version_matches_go_read_path_across_lease_expiry`.)
#[test]
fn step0_unadmissible_schema_lease_goes_to_the_poc() {
    let mut p = poc();
    p.registry = Some(crate::poc_registry::PocRegistry::new_detached());
    let (mut r, script) = scripted(NewStackMode::Strict, &p);
    script.lock().unwrap().version = Some(1);
    assert_eq!(
        r.route(&parse(POINT), &p, false),
        Route::Poc(Reason::SchemaLease)
    );
    // Even in strict mode the statement runs on the PoC.
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(script.lock().unwrap().log.is_empty());
}

/// Step 0 comes before the kind and the AST pre-check.
#[test]
fn step0_comes_first() {
    let mut p = poc();
    p.in_txn = true;
    let r = real(NewStackMode::Fallback, &p);
    assert_eq!(
        r.route(&parse("SELECT count(*) FROM t"), &p, false),
        Route::Poc(Reason::Session("explicit transaction"))
    );
}

/// A write in the PoC's read-only transaction (D05.4 spec §6.2) is the PoC's 1792, checked
/// before lowering (the write's lowering would answer the delegation fence's 1235); outside a
/// transaction the fence answers as before. The transaction goes on: the PoC runs the next
/// read.
#[test]
fn write_in_the_pocs_transaction_is_1792() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);
        let insert = "INSERT INTO t VALUES (1)";
        assert_eq!(block_on(r.query(&mut p, insert)).unwrap_err().code, 1235);
        p.in_txn = true;
        for sql in [
            insert,
            "DELETE FROM t",
            "SELECT c FROM t WHERE id = 1 FOR UPDATE",
        ] {
            let e = block_on(r.query(&mut p, sql)).unwrap_err();
            assert_eq!((e.code, e.state), (1792, "25006"), "{mode:?} {sql}");
        }
        // The prepared path too: the PoC cannot prepare a write, so 1792 comes at PREPARE.
        let e = block_on(r.prepare(&mut p, 7, insert)).unwrap_err();
        assert_eq!(
            (e.code, e.state, e.message.as_str()),
            (
                1792,
                "25006",
                "Cannot execute statement in a READ ONLY transaction."
            ),
            "{mode:?}"
        );
        // DDL keeps the fence; a read runs on the PoC.
        let e = block_on(r.query(&mut p, "CREATE TABLE u (id INT)")).unwrap_err();
        assert_eq!(e.code, 1235, "{mode:?}");
        let res = block_on(r.query(&mut p, POINT));
        assert_eq!(rows(&res).map(|r| r.0), Some(3), "{mode:?}");
    }
}

/// #509 Step 2: every `sql_mode` bit Go's parser reads (alone or in combination `ANSI`) is now
/// faithfully implemented in `tidb-parser`, so none of them triggers a step-0 PoC hold.
#[test]
fn step0_sql_mode_bits_route_with_session_sql_mode() {
    let mut p = poc();
    let (mut r, _) = scripted(NewStackMode::Fallback, &p);
    for mode in [
        "ANSI_QUOTES",
        "PIPES_AS_CONCAT",
        "HIGH_NOT_PRECEDENCE",
        "NO_BACKSLASH_ESCAPES",
        "IGNORE_SPACE",
        "REAL_AS_FLOAT",
        "STRICT_TRANS_TABLES,IGNORE_SPACE",
        "ANSI",
        "",
        "TRADITIONAL",
        "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,\
         ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION",
        "NO_UNSIGNED_SUBTRACTION,ALLOW_INVALID_DATES",
    ] {
        block_on(r.query(&mut p, &format!("SET sql_mode = '{mode}'"))).unwrap();
        assert_eq!(r.session_condition(&p), None, "{mode}");
        assert_eq!(
            r.route(&parse_with(POINT, &r), &p, false),
            Route::New,
            "{mode}"
        );
    }
}

/// The three W48 statements of #509 (Go's integration test `types/const`, lines 13, 141 and
/// 142) now parse with the active session `sql_mode`:
/// 1. `SELECT 'hello' || 'world'` under `PIPES_AS_CONCAT` parses as `CONCAT(...)` (ported in
///    D08.6 STR1), routes to `Route::New`, and returns `"helloworld"` rather than `0`.
/// 2. `SELECT * FROM sbtest1 WHERE NOT id BETWEEN 2 AND 3` under `HIGH_NOT_PRECEDENCE` parses
///    as `Between(Not2, ...)` and routes `Route::New` rather than falling behind a guard.
/// 3. `SELECT NOT 1 BETWEEN -5 AND 5` executes on the real new stack and flips from `0`
///    (default mode) to `1` (`HIGH_NOT_PRECEDENCE`) and back to `0` (`SET @@sql_mode = DEFAULT`).
#[test]
fn w48_sql_mode_cases_match_go() {
    // Case 1: PIPES_AS_CONCAT
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT 'hello' || 'world'"))),
            b"0"
        );
        block_on(r.query(&mut p, "SET sql_mode = 'PIPES_AS_CONCAT'")).unwrap();
        let stmt = parse_with("SELECT 'hello' || 'world'", &r);
        assert_eq!(r.route(&stmt, &p, false), Route::New);
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT 'hello' || 'world'"))),
            b"helloworld"
        );
        block_on(r.query(&mut p, "SET @@sql_mode = DEFAULT")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT 'hello' || 'world'"))),
            b"0"
        );
    }

    // Also verify scripted strict mode still rejects unported functions without touching the new
    // stack under PIPES_AS_CONCAT (nextval is an unported Go v8.5.8 built-in).
    {
        let mut p = poc();
        let (mut r, script) = scripted(NewStackMode::Strict, &p);
        block_on(r.query(&mut p, "SET sql_mode = 'PIPES_AS_CONCAT'")).unwrap();
        let e = block_on(r.query(&mut p, "SELECT nextval(seq), 'hello' || 'world'")).unwrap_err();
        assert_eq!(e.code, 1235, "{}", e.message);
        assert_eq!(script.lock().unwrap().log, ["execute set"]);
    }

    // Case 2: WHERE NOT id BETWEEN 2 AND 3
    {
        let mut p = poc();
        let (mut r, _) = scripted(NewStackMode::Strict, &p);
        let sql = "SELECT * FROM sbtest1 WHERE NOT id BETWEEN 2 AND 3";
        let ast::Stmt::Select(def_sel) = parse_with(sql, &r) else {
            panic!("expected SELECT");
        };
        assert!(matches!(
            def_sel.where_.as_ref(),
            Some(ast::Expr::Unary(u))
                if u.op == ast::Op::Not && matches!(&u.v, ast::Expr::Between(_))
        ));
        assert_eq!(r.route(&ast::Stmt::Select(def_sel), &p, false), Route::New);

        block_on(r.query(&mut p, "SET sql_mode = 'high_not_precedence'")).unwrap();
        let high_stmt = parse_with(sql, &r);
        let ast::Stmt::Select(high_sel) = &high_stmt else {
            panic!("expected SELECT");
        };
        assert!(matches!(
            high_sel.where_.as_ref(),
            Some(ast::Expr::Between(b))
                if !b.not
                    && matches!(&b.expr, ast::Expr::Unary(u) if u.op == ast::Op::Not2)
        ));
        assert_eq!(r.route(&high_stmt, &p, false), Route::New);
    }

    // Case 3: SELECT NOT 1 BETWEEN -5 AND 5 executed end-to-end on real NewSession.
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT NOT 1 BETWEEN -5 AND 5"))),
            b"0"
        );
        block_on(r.query(&mut p, "SET sql_mode = 'high_not_precedence'")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT NOT 1 BETWEEN -5 AND 5"))),
            b"1"
        );
        block_on(r.query(&mut p, "SET @@sql_mode = DEFAULT")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT NOT 1 BETWEEN -5 AND 5"))),
            b"0"
        );
    }
}

/// #509 Step 2: real execution and fallback re-parse respect `ANSI_QUOTES`,
/// `NO_BACKSLASH_ESCAPES`, `IGNORE_SPACE`, `REAL_AS_FLOAT`, and `ANSI`.
#[test]
fn all_sql_mode_bits_execute_and_fallback_reparse_with_session_mode() {
    // ANSI_QUOTES: real NewSession execution (literal -> 1054 unknown column) + fallback re-parse.
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, r#"SELECT "x""#))),
            b"x"
        );
        block_on(r.query(&mut p, "SET sql_mode = 'ANSI_QUOTES'")).unwrap();
        let e = block_on(r.query(&mut p, r#"SELECT "x""#)).unwrap_err();
        assert_eq!(
            (e.code, e.message.as_str()),
            (1054, "Unknown column 'x' in 'field list'")
        );

        // Fallback re-parse in Router::query_inner must pass opts (ANSI_QUOTES), so FakePoc
        // sees `Expr::Column("c")`, NOT `Expr::Literal(Str("c"))`.
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(NewStackMode::Fallback, &p);
        block_on(r.query(&mut p, "SET sql_mode = 'ANSI_QUOTES'")).unwrap();
        let res = block_on(r.query(&mut p, r#"SELECT "c" FROM sbtest1 WHERE "id" = 1"#));
        assert_eq!(rows(&res).map(|r| r.0), Some(3));
        let lowered = p.last_run.take().expect("fallback ran on PoC");
        let Statement::Select(sel) = lowered.stmt else {
            panic!("expected Select");
        };
        assert!(matches!(
            &sel.fields[0],
            tidb_sql::ir::Field::Expr {
                expr: tidb_sql::ir::Expr::Column(c),
                ..
            } if c.name == "c"
        ));
    }

    // NO_BACKSLASH_ESCAPES: `'\n'` evaluates to two bytes (`\n`) vs one newline byte.
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, r"SELECT '\n'"))),
            b"\n"
        );
        block_on(r.query(&mut p, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, r"SELECT '\n'"))),
            br"\n"
        );
        let e = block_on(r.query(&mut p, r"SELECT '\'hello'")).unwrap_err();
        assert_eq!(e.code, 1064, "{}", e.message);
    }

    // IGNORE_SPACE: `CAST (1 AS CHAR)` fails without the mode, succeeds with it;
    // `COUNT (id)` parses as an unknown FuncCall("count") (returning Go's 1305 on the new stack)
    // without IGNORE_SPACE, and as an Aggregate(Count) with IGNORE_SPACE.
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        let e = block_on(r.query(&mut p, "SELECT CAST (1 AS CHAR)")).unwrap_err();
        assert_eq!(e.code, 1064, "{}", e.message);
        let count_stmt_no_ign = parse_with("SELECT COUNT (id) FROM sbtest1", &r);
        assert_eq!(r.route(&count_stmt_no_ign, &p, false), Route::New);
        let e = block_on(r.query(&mut p, "SELECT COUNT (id) FROM sbtest1")).unwrap_err();
        assert_eq!(e.code, 1046, "{}", e.message);

        block_on(r.query(&mut p, "SET sql_mode = 'IGNORE_SPACE'")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT CAST (1 AS CHAR)"))),
            b"1"
        );
        let count_stmt_ign = parse_with("SELECT COUNT (id) FROM sbtest1", &r);
        assert_eq!(r.route(&count_stmt_ign, &p, false), Route::New);
        let ast::Stmt::Select(sel) = count_stmt_ign else {
            panic!("expected SELECT");
        };
        assert!(matches!(
            sel.fields.fields[0].expr.as_ref(),
            Some(ast::Expr::Aggregate(_))
        ));
    }

    // REAL_AS_FLOAT: `CAST(1.25 AS REAL)` reports Float instead of Double.
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        let Ok(Response::Encoded(def_rs)) = block_on(r.query(&mut p, "SELECT CAST(1.25 AS REAL)"))
        else {
            panic!("expected Encoded response");
        };
        assert_eq!(def_rs.columns[0].column_type, ColumnType::Double);

        block_on(r.query(&mut p, "SET sql_mode = 'REAL_AS_FLOAT'")).unwrap();
        let Ok(Response::Encoded(flt_rs)) = block_on(r.query(&mut p, "SELECT CAST(1.25 AS REAL)"))
        else {
            panic!("expected Encoded response");
        };
        assert_eq!(flt_rs.columns[0].column_type, ColumnType::Float);
    }

    // ANSI combination mode: REAL_AS_FLOAT + PIPES_AS_CONCAT + ANSI_QUOTES + IGNORE_SPACE.
    {
        let mut p = poc();
        let mut r = real(NewStackMode::Strict, &p);
        block_on(r.query(&mut p, "SET sql_mode = 'ANSI'")).unwrap();
        let Ok(Response::Encoded(rs)) = block_on(r.query(&mut p, "SELECT CAST (1.25 AS REAL)"))
        else {
            panic!("expected Encoded response");
        };
        assert_eq!(rs.columns[0].column_type, ColumnType::Float);
        assert_eq!(
            block_on(r.query(&mut p, r#"SELECT "x""#)).unwrap_err().code,
            1054
        );
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT 'a' || 'b'"))),
            b"ab"
        );
    }
}

/// #509 Step 2 for prepared statements: both sides parse with the `sql_mode` active at
/// PREPARE (matching Go), and changing `sql_mode` before EXECUTE keeps the prepared AST
/// and column metadata from PREPARE time.
#[test]
fn prepared_under_sql_mode_uses_prepare_time_mode() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);

    // 1. ANSI_QUOTES: PREPARE succeeds on both sides with quoted identifiers, and EXECUTE
    //    remains usable even after SET sql_mode = DEFAULT.
    block_on(r.query(&mut p, "SET sql_mode = 'ANSI_QUOTES'")).unwrap();
    let info = block_on(r.prepare(&mut p, 1, r#"SELECT "c" FROM sbtest1 WHERE "id" = ?"#)).unwrap();
    assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
    assert_eq!(info.columns.len(), 1);
    assert_eq!(info.columns[0].name, "c");
    p.columns = info.columns.clone();

    block_on(r.query(&mut p, "SET sql_mode = DEFAULT")).unwrap();
    r.set_execute_raw_params(RawParams {
        null_bitmap: vec![0],
        param_types: vec![tidb_base::mysql::TypeLonglong, 0],
        param_values: 1i64.to_le_bytes().to_vec(),
        bound: vec![None],
    });
    let res = block_on(r.execute(
        &mut p,
        1,
        vec![Param {
            ty: ColumnType::LongLong,
            unsigned: false,
            value: Value::Int(1),
        }],
    ));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));

    // 2. REAL_AS_FLOAT: PREPARE column metadata is TypeFloat vs TypeDouble under DEFAULT,
    //    and executing after SET sql_mode = DEFAULT preserves TypeFloat. (PoC IR does not lower
    //    CAST, so the new stack owns stmt 2/3 alone: Owner::New.)
    block_on(r.query(&mut p, "SET sql_mode = 'REAL_AS_FLOAT'")).unwrap();
    let real_info = block_on(r.prepare(&mut p, 2, "SELECT CAST(? AS REAL)")).unwrap();
    assert_eq!(real_info.columns[0].column_type, ColumnType::Float);
    assert!(matches!(r.owner(2), Some(Owner::New { .. })));

    block_on(r.query(&mut p, "SET sql_mode = DEFAULT")).unwrap();
    r.set_execute_raw_params(RawParams {
        null_bitmap: vec![0],
        param_types: vec![tidb_base::mysql::TypeDouble, 0],
        param_values: 1.25f64.to_le_bytes().to_vec(),
        bound: vec![None],
    });
    let Ok(Response::Encoded(exec_rs)) = block_on(r.execute(
        &mut p,
        2,
        vec![Param {
            ty: ColumnType::Double,
            unsigned: false,
            value: Value::Float(1.25),
        }],
    )) else {
        panic!("expected new-stack encoded execute result");
    };
    assert_eq!(exec_rs.columns[0].column_type, ColumnType::Float);

    let def_info = block_on(r.prepare(&mut p, 3, "SELECT CAST(? AS REAL)")).unwrap();
    assert_eq!(def_info.columns[0].column_type, ColumnType::Double);

    // 3. PIPES_AS_CONCAT: `SELECT 'hello' || 'world'` parses as CONCAT -> new-stack owned at
    //    PREPARE (D08.6 STR1), and executing after SET sql_mode = DEFAULT preserves CONCAT.
    block_on(r.query(&mut p, "SET sql_mode = 'PIPES_AS_CONCAT'")).unwrap();
    let concat_info = block_on(r.prepare(&mut p, 4, "SELECT 'hello' || 'world'")).unwrap();
    assert_eq!(concat_info.columns[0].column_type, ColumnType::VarString);
    assert!(matches!(r.owner(4), Some(Owner::New { .. })));

    block_on(r.query(&mut p, "SET sql_mode = DEFAULT")).unwrap();
    let Ok(Response::Encoded(concat_rs)) = block_on(r.execute(&mut p, 4, vec![])) else {
        panic!("expected new-stack encoded execute result");
    };
    let row = &concat_rs.rows[0];
    let len = row[2] as usize;
    assert_eq!(&row[3..3 + len], b"helloworld");
}

/// #509 / #555: `PREPARE -> EXECUTE -> SET sql_mode -> EXECUTE -> CLOSE -> re-PREPARE -> EXECUTE`
/// with the instance plan cache enabled, in both `fallback` and `strict` modes.
/// Verifies that executing a statement prepared under one `sql_mode` after `SET sql_mode = ''`
/// keeps the prepare-time AST (matching Go) without poisoning the instance plan cache entry for
/// a later `PREPARE` of the same SQL text under the new `sql_mode`.
#[test]
fn prepare_set_sql_mode_execute_reprepare_with_plan_cache() {
    let extract_str = |res: Result<Response, SqlError>| -> Vec<u8> {
        match res.expect("execute should succeed") {
            Response::Encoded(rs) => {
                // Binary protocol single VARCHAR column: 0x00 header, 1-byte null bitmap, lenenc string.
                let row = &rs.rows[0];
                let len = row[2] as usize;
                row[3..3 + len].to_vec()
            }
            Response::ResultSet(rs) => match &rs.rows[0][0] {
                Value::Bytes(b) => b.clone(),
                other => panic!("unexpected cell: {other:?}"),
            },
            other => panic!("unexpected response: {other:?}"),
        }
    };

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        let cache = Arc::new(
            tidb_planner::core::plan_cache_instance::new_instance_plan_cache(90 << 20, 100 << 20),
        );
        r.new
            .session_mut()
            .set_instance_plan_cache(Some(cache as _));
        r.new.session_mut().vars_mut().enable_prepared_plan_cache = true;

        // 1. NO_BACKSLASH_ESCAPES: `SELECT '\n'` returns 2 bytes (`\n` literal) when prepared
        //    under NO_BACKSLASH_ESCAPES, keeps returning 2 bytes when executed after
        //    `SET sql_mode = ''`, and returns 1 byte (newline) after close + re-prepare under `''`.
        block_on(r.query(&mut p, "SET sql_mode = 'NO_BACKSLASH_ESCAPES'")).unwrap();
        let sql = r"SELECT '\n'";
        let info1 = block_on(r.prepare(&mut p, 1, sql)).unwrap();
        p.columns = info1.columns.clone();
        assert_eq!(extract_str(block_on(r.execute(&mut p, 1, vec![]))), b"\\n");

        block_on(r.query(&mut p, "SET sql_mode = ''")).unwrap();
        assert_eq!(extract_str(block_on(r.execute(&mut p, 1, vec![]))), b"\\n");

        r.close(&mut p, 1);
        let info2 = block_on(r.prepare(&mut p, 2, sql)).unwrap();
        p.columns = info2.columns.clone();
        assert_eq!(
            extract_str(block_on(r.execute(&mut p, 2, vec![]))),
            b"\n",
            "mode={mode:?}: re-prepared statement must not hit stale NO_BACKSLASH_ESCAPES plan"
        );

        // 2. ANSI_QUOTES: PREPARE under ANSI_QUOTES records ModeANSIQuotes in PlanCacheStmt,
        //    whereas re-PREPARE under '' records 0, so their PlanCacheKeys do not collide even
        //    when the first statement is executed after `SET sql_mode = ''`.
        block_on(r.query(&mut p, "SET sql_mode = 'ANSI_QUOTES'")).unwrap();
        let sql_aq = r#"SELECT id FROM sbtest1 WHERE "c" = 'x'"#;
        let _ = block_on(r.prepare(&mut p, 3, sql_aq)).unwrap();
        let Owner::Both { new_id: nid3, .. } = r.owner(3).cloned().unwrap() else {
            panic!("expected Owner::Both for stmt 3");
        };
        {
            let ps_any = r
                .new
                .session()
                .vars()
                .get_prepared_stmt_by_id(nid3)
                .unwrap();
            let ps = ps_any
                .downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
                .unwrap()
                .lock();
            assert_eq!(ps.parse_sql_mode, tidb_base::mysql::ModeANSIQuotes.0);
        }

        block_on(r.query(&mut p, "SET sql_mode = ''")).unwrap();
        r.close(&mut p, 3);
        let _ = block_on(r.prepare(&mut p, 4, sql_aq)).unwrap();
        let Owner::Both { new_id: nid4, .. } = r.owner(4).cloned().unwrap() else {
            panic!("expected Owner::Both for stmt 4");
        };
        {
            let ps_any = r
                .new
                .session()
                .vars()
                .get_prepared_stmt_by_id(nid4)
                .unwrap();
            let ps = ps_any
                .downcast_ref::<parking_lot::Mutex<tidb_planner::core::plan_cache_utils::PlanCacheStmt>>()
                .unwrap()
                .lock();
            assert_eq!(ps.parse_sql_mode, 0);
        }

        // 3. REAL_AS_FLOAT: PREPARE under REAL_AS_FLOAT -> EXECUTE -> SET '' -> EXECUTE ->
        //    CLOSE -> re-PREPARE -> EXECUTE returns Float then Double (no stale plan cache hit).
        block_on(r.query(&mut p, "SET sql_mode = 'REAL_AS_FLOAT'")).unwrap();
        let sql_real = "SELECT CAST(1.25 AS REAL)";
        let _ = block_on(r.prepare(&mut p, 5, sql_real)).unwrap();
        let Ok(Response::Encoded(rs1)) = block_on(r.execute(&mut p, 5, vec![])) else {
            panic!("expected encoded result");
        };
        assert_eq!(rs1.columns[0].column_type, ColumnType::Float);

        block_on(r.query(&mut p, "SET sql_mode = ''")).unwrap();
        let Ok(Response::Encoded(rs2)) = block_on(r.execute(&mut p, 5, vec![])) else {
            panic!("expected encoded result");
        };
        assert_eq!(rs2.columns[0].column_type, ColumnType::Float);

        r.close(&mut p, 5);
        let _ = block_on(r.prepare(&mut p, 6, sql_real)).unwrap();
        let Ok(Response::Encoded(rs3)) = block_on(r.execute(&mut p, 6, vec![])) else {
            panic!("expected encoded result");
        };
        assert_eq!(
            rs3.columns[0].column_type,
            ColumnType::Double,
            "mode={mode:?}: re-prepared CAST(1.25 AS REAL) under '' must be Double, not stale Float"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Step 3: answers, Go-ported errors, fallback (§4.6), strict.

#[test]
fn new_stack_answer_is_returned() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::Rows);
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(1));
    assert!(!p.log.iter().any(|l| l.starts_with("run")));
    assert_eq!(p.log, ["start_new Select"]);
    assert_eq!(r.last_stmt().engine, Engine::New);
}

/// Any error of the new stack other than `Blocked` is Go's error: no fallback.
#[test]
fn go_ported_error_is_not_a_fallback() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::GoError);
    let e = block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(
        e,
        SqlError {
            code: 1054,
            state: "42S22",
            message: "Unknown column 'x' in 'field list'".into(),
            source_err: None,
        }
    );
    assert!(!p.log.iter().any(|l| l.starts_with("run")));
}

/// A coprocessor error TiKV returned (a pushed-down `id + 9223372036854775807 > 0`
/// overflowing) reaches the client as Go's `clientConn.writeError` sends it: TiKV's code
/// and message, and the SQLSTATE Go's `MySQLState` table gives the code (`22003` for
/// `ErrDataOutOfRange`, not `HY000`). A code `ClassTiKV` did not register becomes
/// `ErrUnknown` (`terror.ToSQLError`), as does a plain Go error.
#[test]
fn new_stack_errors_get_go_code_sqlstate_and_message() {
    const OVERFLOW: &str = "BIGINT value is out of range in '(1 + 9223372036854775807)'";
    let cases = [
        (
            Answer::CopError(1690, OVERFLOW),
            SqlError {
                code: 1690,
                state: "22003",
                message: OVERFLOW.into(),
                source_err: None,
            },
        ),
        (
            Answer::CopError(1365, "Division by 0"),
            SqlError {
                code: 1365,
                state: "22012",
                message: "Division by 0".into(),
                source_err: None,
            },
        ),
        (
            Answer::CopError(1406, "Data Too Long, field len 3"),
            SqlError {
                code: 1105,
                state: "HY000",
                message: "Data Too Long, field len 3".into(),
                source_err: None,
            },
        ),
        (
            Answer::PlainError("other error: region unavailable"),
            SqlError {
                code: 1105,
                state: "HY000",
                message: "other error: region unavailable".into(),
                source_err: None,
            },
        ),
    ];
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        for (answer, want) in &cases {
            let mut p = poc();
            let (mut r, script) = scripted(mode, &p);
            script.lock().unwrap().answer = Some(answer.clone());
            let e = block_on(r.query(&mut p, POINT)).unwrap_err();
            assert_eq!(&e, want, "{mode:?} {answer:?}");
            assert_eq!(
                e.to_string(),
                format!("ERROR {} ({}): {}", want.code, want.state, want.message)
            );
            assert!(
                !p.log.iter().any(|l| l.starts_with("run")),
                "{mode:?}: no fallback"
            );
            assert_eq!(r.last_stmt().engine, Engine::New);
        }
    }
}

/// `tidb_rc_read_check_ts` is rejected by the new stack with a real 1235 (N11 D11,
/// provisional, #146): returned to the client, never a fallback (the PoC would read at the
/// reused ts without the check).
#[test]
fn rc_read_check_ts_is_not_a_fallback() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::RcReadCheckTsNotSupported);
    let e = block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!p.log.iter().any(|l| l.starts_with("run")));
}

/// §4.6: after `Blocked`, the new session looks as if the statement never ran there. A
/// control router sends the same statement straight to the PoC (unequal schema versions,
/// which change no session state); both end with the same serialized snapshot, and only the
/// PoC's warnings (none) are left.
#[test]
fn fallback_restores_the_new_session() {
    for block in ["D05.3", "D10.2", "D09.12", "D03.1"] {
        let mut p = poc();
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        script.lock().unwrap().answer = Some(Answer::Blocked(block));
        let mut pc = poc();
        let (mut control, cscript) = scripted(NewStackMode::Fallback, &pc);
        cscript.lock().unwrap().version = Some(-1);
        for sql in [POINT, "SET NAMES latin1", POINT] {
            let a = block_on(r.query(&mut p, sql));
            let b = block_on(control.query(&mut pc, sql));
            assert_eq!(a, b, "{block}: {sql}");
            assert_eq!(snap(&r), snap(&control), "{block}: {sql}");
        }
        assert_eq!(
            rows(&block_on(r.query(&mut p, POINT))).map(|r| r.0),
            Some(3)
        );
        assert_eq!(r.new.session().vars().stmt_ctx().warning_count(), 0);
        // D12.12: the SET NAMES was tried on the new stack too.
        assert_eq!(script.lock().unwrap().log.len(), 4, "{block}");
        assert!(cscript.lock().unwrap().log.is_empty());
    }
}

/// A SET that fails at its second assignment keeps the first one, in the PoC and in the new
/// session (Go's `SetExecutor.Next` returns at the first error without undoing the others).
#[test]
fn failing_set_keeps_the_earlier_assignments_in_the_new_session() {
    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);
    assert_eq!(get(&mut r, "character_set_client"), "utf8mb4");
    let res = block_on(r.query(
        &mut p,
        "SET NAMES latin1, GLOBAL tidb_txn_mode = 'optimistic', NAMES ascii",
    ));
    assert_eq!(res.unwrap_err().code, 1235);
    assert_eq!(p.set_applied, 1);
    assert_eq!(p.values.charset, "latin1");
    for v in [
        "character_set_client",
        "character_set_connection",
        "character_set_results",
    ] {
        assert_eq!(get(&mut r, v), "latin1", "{v}");
    }
    assert_eq!(get(&mut r, "collation_connection"), "latin1_bin");
    // A SET that fails at its first assignment changes nothing.
    let res = block_on(r.query(
        &mut p,
        "SET GLOBAL tidb_txn_mode = 'optimistic', NAMES ascii",
    ));
    assert_eq!(res.unwrap_err().code, 1235);
    assert_eq!(get(&mut r, "character_set_client"), "latin1");
    // A variable only the new session models keeps its value too.
    let res = block_on(r.query(
        &mut p,
        "SET time_zone = '+01:00', GLOBAL tidb_txn_mode = 'optimistic'",
    ));
    assert_eq!(res.unwrap_err().code, 1235);
    assert_eq!(get(&mut r, "time_zone"), "+01:00");
}

/// The route trace (#260): every routing decision of the connection, with its engine and
/// reason; a statement that never reaches routing leaves it unchanged.
#[test]
fn route_trace_records_each_statement() {
    super::trace::enable();
    let conn = 7_000_001;
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    r.set_connection_id(conn);
    script.lock().unwrap().answer = Some(Answer::Rows);
    block_on(r.query(&mut p, POINT)).unwrap();
    assert_eq!(
        super::trace::get(conn),
        super::trace::Last {
            seq: 1,
            engine: "new",
            reason: "ok".into()
        }
    );
    script.lock().unwrap().answer = Some(Answer::Blocked("D05.3"));
    block_on(r.query(&mut p, POINT)).unwrap();
    assert_eq!(
        super::trace::get(conn),
        super::trace::Last {
            seq: 2,
            engine: "poc",
            reason: "D05.3".into()
        }
    );
    // D12.12: a session SET is a new-stack candidate too; the scripted stack blocks it.
    block_on(r.query(&mut p, "SET NAMES latin1")).unwrap();
    assert_eq!(
        super::trace::get(conn),
        super::trace::Last {
            seq: 3,
            engine: "poc",
            reason: "D05.3".into()
        }
    );
    // A parse error never reaches routing.
    assert!(block_on(r.query(&mut p, "SELEKT 1")).is_err());
    assert_eq!(super::trace::get(conn).seq, 3);
}

/// The real session: a text-protocol candidate is handed over to `Compile` (D05.3 spec §9.2)
/// and planned; on the stand-in store (no coprocessor client) the fast plan's push-down check
/// stops (`blocked-by:X`). `fallback` falls back with the session unchanged and the PoC
/// runs a new parse of the text; `strict` returns the 1235 error. Without a database the
/// preprocessor answers Go's 1046 itself (a Go error, no fallback).
#[test]
fn phase0_session_falls_back_or_reports_1235() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    let before = r.new.session().state_snapshot();
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(p.log.iter().any(|l| l.starts_with("run")));
    // Only the PoC's previous-statement state was written.
    let mut expected = real(NewStackMode::Fallback, &p);
    LastStmtInfo::from_poc(&LastStmtInfo::default(), &res)
        .apply_to(expected.new.session_mut().vars_mut());
    assert_eq!(snap(&r), snap(&expected));
    assert_ne!(r.new.session().state_snapshot(), before);

    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Strict, &p);
    let e = block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(e.message.contains("blocked-by:X"), "{}", e.message);
    assert!(!p.log.iter().any(|l| l.starts_with("run")));
    // Not a candidate: still the PoC in strict mode (a 0-arg unported function is rejected by
    // ast_precheck and lowered by the PoC).
    assert!(block_on(r.query(&mut p, "SET NAMES utf8mb4")).is_ok());
    assert!(block_on(r.query(&mut p, "SELECT `nextval`() FROM t")).is_ok());

    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);
    let e = block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!((e.code, e.state), (1046, "3D000"), "{}", e.message);
    assert!(!p.log.iter().any(|l| l.starts_with("run")));
}

/// The prototype's answers to a derived table and to a join: it can lower neither
/// (`crates/sql` ir).
const POC_DERIVED: &str =
    "This version of TiDB doesn't yet support 'derived tables (subqueries in FROM)'";
const POC_JOIN: &str = "This version of TiDB doesn't yet support 'joins'";

/// Derived tables pass the precheck and go to the real new session (VSJ-12). Where the new
/// stack stops (here every table read: the router's session has no store client, `blocked-by:X`)
/// it stops before anything ran, so fallback mode hands the statement to the prototype with
/// the new session as if the statement never ran there (the prototype has no derived
/// tables: it answers its own 1235), and strict mode answers the new stack's 1235. A derived
/// table without a table read runs on the new stack. Shapes the precheck rejects (a derived
/// set operation, a scalar subquery in WHERE) go to the prototype in both modes without
/// starting on the new session.
#[test]
fn derived_tables_reach_the_new_stack_and_fall_back_before_side_effects() {
    // (statement, the prototype's answer)
    let derived = [
        (
            "SELECT x.c FROM (SELECT id, c FROM sbtest1 WHERE id > 7) x",
            POC_DERIVED,
        ),
        (
            "SELECT x.c FROM (SELECT c FROM (SELECT id, c FROM sbtest1) y WHERE y.id < 3) x",
            POC_DERIVED,
        ),
        (
            "SELECT s.c FROM sbtest1 s JOIN (SELECT id FROM sbtest1 ORDER BY id LIMIT 2) x ON s.id = x.id",
            POC_JOIN,
        ),
        (
            "SELECT x.n FROM (SELECT COUNT(*) AS n FROM sbtest1 GROUP BY c) x",
            POC_DERIVED,
        ),
    ];
    for (sql, poc_answer) in derived {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(NewStackMode::Fallback, &p);
        let res = block_on(r.query(&mut p, sql));
        let e = res.clone().unwrap_err();
        assert_eq!((e.code, e.message.as_str()), (1235, poc_answer), "{sql}");
        let start_entries: Vec<&str> = p
            .log
            .iter()
            .filter(|l| l.starts_with("start"))
            .map(String::as_str)
            .collect();
        assert_eq!(
            start_entries,
            vec!["start_fallback Select stmt=false compile=false"],
            "{sql}: {:?}",
            p.log
        );
        assert_eq!(r.last_stmt().engine, Engine::Poc, "{sql}");
        assert_eq!(r.new.session().executed_stmts(), 0, "{sql}");
        assert!(r.new.session().is_idle(), "{sql}");
        // Only the prototype's previous-statement state was written.
        let mut expected = real(NewStackMode::Fallback, &p);
        LastStmtInfo::from_poc(&LastStmtInfo::default(), &res)
            .apply_to(expected.new.session_mut().vars_mut());
        assert_eq!(snap(&r), snap(&expected), "{sql}");

        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(NewStackMode::Strict, &p);
        let e = block_on(r.query(&mut p, sql)).unwrap_err();
        assert_eq!(e.code, 1235, "{sql}: {e:?}");
        assert!(e.message.contains("blocked-by:X"), "{sql}: {}", e.message);
        assert!(!p.log.iter().any(|l| l.starts_with("run")), "{sql}");
        assert_eq!(r.new.session().executed_stmts(), 0, "{sql}");
        assert!(r.new.session().is_idle(), "{sql}");
    }

    // No table read: the derived table runs on the new stack in both modes.
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        let sql = "SELECT x.a FROM (SELECT 1 AS a) x";
        let (cols, rows) = decode_encoded_rows(block_on(r.query(&mut p, sql)).unwrap());
        assert_eq!((cols[0].name.as_str(), cols[0].table.as_str()), ("a", "x"));
        assert_eq!(rows, vec![vec![Some("1".to_owned())]], "{mode:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert!(!p.log.iter().any(|l| l.starts_with("run")), "{mode:?}");
    }

    // Rejected by the precheck: the prototype's answer, also in strict mode; the new session
    // never starts the statement.
    for sql in [
        "SELECT x.c FROM (SELECT (SELECT @a := 1) AS c FROM sbtest1) x",
        "SELECT x.c FROM (SELECT id, c FROM sbtest1) x WHERE x.id = (SELECT id FROM sbtest1 FOR UPDATE)",
    ] {
        for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);
            let e = block_on(r.query(&mut p, sql)).unwrap_err();
            assert_eq!(
                (e.code, e.message.as_str()),
                (1235, POC_DERIVED),
                "{mode:?} {sql}"
            );
            assert_eq!(r.last_stmt().engine, Engine::Poc, "{mode:?} {sql}");
            assert_eq!(r.new.session().executed_stmts(), 0, "{mode:?} {sql}");
        }
    }
}

/// D09.6: subqueries in expressions enter the new stack; decorrelated and uncorrelated subqueries
/// execute on it end-to-end, while unsupported combinations (e.g. `@@tidb_current_ts` with a
/// subquery) route to PoC before opening any executor, restoring the session cleanly.
#[test]
fn subqueries_reach_the_new_stack_and_fall_back_before_side_effects() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // Decorrelated table-less EXISTS runs on the new stack in both modes.
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        let sql = "SELECT 1 FROM (SELECT 1 AS a) x WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS b) y WHERE y.b = x.a)";
        let (_cols, rows) = decode_encoded_rows(rt.block_on(r.query(&mut p, sql)).unwrap());
        assert_eq!(rows, vec![vec![Some("1".to_owned())]], "{mode:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert!(!p.log.iter().any(|l| l.starts_with("run")), "{mode:?}");
    }

    // Uncorrelated EXISTS runs end-to-end on the new stack via EvalSubqueryFirstRow (D09.6 PR 2b).
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        let (_cols, rows) = decode_encoded_rows(
            rt.block_on(r.query(&mut p, "SELECT EXISTS (SELECT 1) AS x"))
                .unwrap(),
        );
        assert_eq!(rows, vec![vec![Some("1".to_owned())]], "{mode:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert!(!p.log.iter().any(|l| l.starts_with("run")), "{mode:?}");
    }

    // `@@tidb_current_ts` combined with a subquery is rejected by the router precheck:
    // both strict and fallback modes route it off the new stack (PoC returns 1235 for
    // subqueries; new stack never runs it).
    let ts_subq_sql = "SELECT @@tidb_current_ts > 0, EXISTS (SELECT 1)";
    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        assert_eq!(
            r.route(&parse(ts_subq_sql), &p, false),
            Route::Poc(Reason::Ast("tidb_current_ts with subquery")),
            "{mode:?}"
        );
        let e = rt.block_on(r.query(&mut p, ts_subq_sql)).unwrap_err();
        assert_eq!(e.code, 1235, "{mode:?}: {e:?}");
        assert_eq!(r.last_stmt().engine, Engine::Poc, "{mode:?}");
        assert_eq!(r.new.session().executed_stmts(), 0, "{mode:?}");
        assert!(r.new.session().is_idle(), "{mode:?}");
    }

    // Uncorrelated scalar subquery evaluates end-to-end on the new stack via
    // EvalSubqueryFirstRow + D12.10 MaxOneRowExec in both modes.
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        let (_cols, rows) = decode_encoded_rows(
            rt.block_on(r.query(&mut p, "SELECT (SELECT 1) AS x"))
                .unwrap(),
        );
        assert_eq!(rows, vec![vec![Some("1".to_owned())]], "{mode:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert!(!p.log.iter().any(|l| l.starts_with("run")), "{mode:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// §4.5: the previous-statement state, every field in both orders.

/// New stack, then PoC: what the new stack's statement left is recorded for the PoC side,
/// field by field (the PoC answers none of these reads itself yet).
#[test]
fn last_stmt_new_then_poc() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    r.new
        .session_mut()
        .vars_mut()
        .stmt_ctx_mut()
        .prev_last_insert_id = 7;
    script.lock().unwrap().answer = Some(Answer::Rows);
    block_on(r.query(&mut p, POINT)).unwrap();
    let last = r.last_stmt().clone();
    assert_eq!(last.engine, Engine::New);
    assert_eq!(last.warning_count, 2, "@@warning_count");
    assert_eq!(last.error_count, 1, "@@error_count");
    assert_eq!(last.affected_rows, -1, "ROW_COUNT()");
    assert_eq!(last.found_rows, 5, "FOUND_ROWS()");
    assert_eq!(last.last_insert_id, 7, "LAST_INSERT_ID()");
    assert!(last.plan_from_cache, "@@last_plan_from_cache");
    assert!(last.plan_from_binding, "@@last_plan_from_binding");
    assert!(last.use_chunk_alloc, "@@last_sql_use_alloc");
    assert_eq!(last.query_info.start_ts, 99, "@@tidb_last_query_info");
    assert_eq!(last.txn_info, "{\"start_ts\":99}", "@@tidb_last_txn_info");
    // A PoC statement next: it sees nothing new; a SET keeps FOUND_ROWS and LAST_INSERT_ID.
    block_on(r.query(&mut p, "SET tidb_enable_ddl = OFF")).unwrap();
    let last = r.last_stmt().clone();
    assert_eq!(last.engine, Engine::Poc);
    assert_eq!((last.found_rows, last.last_insert_id), (5, 7));
    assert_eq!(last.affected_rows, 0);
    assert!(!last.plan_from_cache && !last.plan_from_binding && !last.use_chunk_alloc);
}

/// `#1627` R1-S2: `SHOW WARNINGS` and `SHOW ERRORS` execute on the new stack (`Engine::New`),
/// preserving warnings across consecutive `SHOW WARNINGS` / `SHOW ERRORS` calls and carrying
/// warnings/errors produced by a preceding PoC statement into `ResetContextOfStmt` via
/// `PocEngine::warnings()`.
#[test]
fn show_warnings_go_to_the_engine_that_ran_the_previous_statement() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);

    // 1. After a new-stack statement with warnings: two consecutive SHOW WARNINGS are identical,
    //    wire warning count is 0, and SHOW ERRORS returns empty — all on Engine::New.
    let _ = block_on(r.query(&mut p, "SELECT 1/0, 2/0")).unwrap();
    let expected_warns = vec![
        vec![
            Some("Warning".to_owned()),
            Some("1365".to_owned()),
            Some("Division by 0".to_owned()),
        ],
        vec![
            Some("Warning".to_owned()),
            Some("1365".to_owned()),
            Some("Division by 0".to_owned()),
        ],
    ];
    for _ in 0..2 {
        let resp = block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap();
        let Response::Encoded(ref enc) = resp else {
            panic!("expected Encoded for SHOW WARNINGS, got {resp:?}");
        };
        assert_eq!(enc.warnings, 0);
        let (cols, rows) = decode_encoded_rows(resp);
        let col_names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(col_names, ["Level", "Code", "Message"]);
        assert_eq!(rows, expected_warns);
        assert_eq!(r.last_stmt().engine, Engine::New);
    }
    let (_, err_rows) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW ERRORS")).unwrap());
    assert!(err_rows.is_empty());
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(
        !p.log.iter().any(|l| l.starts_with("run ")),
        "SHOW WARNINGS/ERRORS must not touch PoC: {:?}",
        p.log
    );

    // 2. After a new-stack error statement: SHOW WARNINGS, consecutive SHOW WARNINGS, and
    //    SHOW ERRORS all return identical error rows on Engine::New.
    let err = block_on(r.query(&mut p, "SELECT * FROM test.no_such_tbl_r1s2")).unwrap_err();
    assert_eq!(err.code, 1146);
    let expected_err = vec![vec![
        Some("Error".to_owned()),
        Some("1146".to_owned()),
        Some("Table 'test.no_such_tbl_r1s2' doesn't exist".to_owned()),
    ]];
    for stmt in ["SHOW WARNINGS", "SHOW WARNINGS", "SHOW ERRORS"] {
        let resp = block_on(r.query(&mut p, stmt)).unwrap();
        let Response::Encoded(ref enc) = resp else {
            panic!("expected Encoded for `{stmt}`, got {resp:?}");
        };
        assert_eq!(enc.warnings, 0);
        let (_, rows) = decode_encoded_rows(resp);
        assert_eq!(rows, expected_err, "{stmt}");
        assert_eq!(r.last_stmt().engine, Engine::New);
    }

    // 3. After a PoC-handled statement carrying warnings/errors: SHOW WARNINGS still runs on
    //    Engine::New and returns the PoC's exact warnings/errors via `PocEngine::warnings()`.
    p.warnings = vec![tidb_base::contextutil::SQLWarn {
        level: tidb_base::contextutil::WarnLevelWarning.into(),
        err: tidb_base::errors::new("poc-side warning"),
    }];
    r.record_poc_stmt(LastStmtInfo {
        engine: Engine::Poc,
        warning_count: 1,
        error_count: 0,
        ..LastStmtInfo::default()
    });
    let (_, poc_rows1) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
    let (_, poc_rows2) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
    let expected_poc = vec![vec![
        Some("Warning".to_owned()),
        Some("1105".to_owned()),
        Some("poc-side warning".to_owned()),
    ]];
    assert_eq!(poc_rows1, expected_poc);
    assert_eq!(poc_rows2, expected_poc);
    assert_eq!(r.last_stmt().engine, Engine::New);
}

/// A prepared `SHOW WARNINGS` / `SHOW ERRORS` shows the previous statement's list over both
/// protocols. As in Go, every EXECUTE first appends its own "skip prepared plan-cache" warning
/// (rows compared with Go v8.5.8).
#[test]
fn prepared_show_warnings_keep_the_previous_statement_warnings() {
    let row = |level: &str, code: &str, msg: &str| {
        vec![
            Some(level.to_owned()),
            Some(code.to_owned()),
            Some(msg.to_owned()),
        ]
    };
    let error = row("Error", "1146", "Table 'test.no_such_tbl' doesn't exist");
    let skip = row(
        "Warning",
        "1105",
        "skip prepared plan-cache: not a SELECT/UPDATE/INSERT/DELETE/SET statement",
    );
    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        for (id, name, sql) in [(1, "w", "SHOW WARNINGS"), (2, "e", "SHOW ERRORS")] {
            block_on(r.prepare(&mut p, id, sql)).unwrap();
            block_on(r.query(&mut p, &format!("PREPARE {name} FROM '{sql}'"))).unwrap();
        }
        let with_skips = |n: usize| {
            let mut rows = vec![error.clone()];
            rows.extend(std::iter::repeat_n(skip.clone(), n));
            rows
        };
        for binary in [false, true] {
            for (id, name) in [(1, "w"), (2, "e")] {
                block_on(r.query(&mut p, "SELECT * FROM test.no_such_tbl")).unwrap_err();
                for n in 1..=2 {
                    let resp = if binary {
                        block_on(r.execute(&mut p, id, vec![]))
                    } else {
                        block_on(r.query(&mut p, &format!("EXECUTE {name}")))
                    };
                    let Response::Encoded(enc) = resp.unwrap() else {
                        panic!("{mode:?} {name}: expected Encoded");
                    };
                    let want = if name == "w" {
                        with_skips(n)
                    } else {
                        with_skips(0)
                    };
                    assert_eq!(
                        enc.rows.len(),
                        want.len(),
                        "{mode:?} {name} binary={binary}"
                    );
                    if !binary {
                        let (_, rows) = decode_encoded_rows(Response::Encoded(enc));
                        assert_eq!(rows, want, "{mode:?} {name}");
                    }
                    assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?} {name}");
                }
                let (_, rows) =
                    decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
                assert_eq!(rows, with_skips(2), "{mode:?} {name} binary={binary}");
            }
        }
        assert!(!p.log.iter().any(|l| l.starts_with("run ")), "{:?}", p.log);
    }
}

/// `sql_select_limit` (Go's `TryAddExtraLimit`, `planner/core/preprocess.go:84-123`): a SET to
/// any value is accepted and reaches the new session, which applies it. A SELECT without LIMIT
/// and a UNION keep the first rows, a LIMIT of the statement wins, and `SHOW WARNINGS` after a
/// new-stack statement keeps its first rows (the `Limit` Go plans over the show,
/// `planbuilder.go:3814-3818`). With the limit 0, `select @@sql_select_limit` has no row, as in
/// Go. SET back to the maximum (or DEFAULT) lifts it.
#[test]
fn sql_select_limit_reaches_the_new_session_and_limits_its_results() {
    // The union executor spawns on the runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    let encoded = |res: Result<Response, SqlError>| {
        let Ok(Response::Encoded(enc)) = res else {
            panic!("expected encoded response, got {res:?}");
        };
        let names: Vec<_> = enc.columns.iter().map(|c| c.name.clone()).collect();
        let types: Vec<_> = enc.columns.iter().map(|c| c.column_type).collect();
        let cells: Vec<Vec<String>> = enc
            .rows
            .iter()
            .map(|row| {
                decode_text_row(row, enc.columns.len())
                    .into_iter()
                    .map(|c| c.map_or("NULL".to_owned(), |b| String::from_utf8(b).unwrap()))
                    .collect()
            })
            .collect();
        (names, types, cells)
    };

    rt.block_on(r.query(&mut p, "SET sql_select_limit = 1"))
        .unwrap();
    assert_eq!(get(&mut r, "sql_select_limit"), "1");
    assert_eq!(r.new.session().vars().select_limit, 1);
    assert_eq!(
        encoded(rt.block_on(r.query(
            &mut p,
            "select 1 union all select 2 union all select 3 order by 1"
        ))),
        (
            vec!["1".to_owned()],
            vec![ColumnType::LongLong],
            vec![vec!["1".to_owned()]]
        )
    );
    assert_eq!(
        encoded(rt.block_on(r.query(
            &mut p,
            "select 1 union all select 2 union all select 3 order by 1 limit 2"
        )))
        .2,
        [["1"], ["2"]]
    );
    assert_eq!(
        encoded(rt.block_on(r.query(&mut p, "select @@sql_select_limit limit 1"))),
        (
            vec!["@@sql_select_limit".to_owned()],
            vec![ColumnType::LongLong],
            vec![vec!["1".to_owned()]]
        )
    );

    // Two warnings on the new stack; SHOW WARNINGS keeps the first one.
    let (_, _, cells) = encoded(rt.block_on(r.query(&mut p, "SELECT 1/0, 2/0")));
    assert_eq!(cells, [["NULL", "NULL"]]);
    assert_eq!(r.new.session().vars().stmt_ctx().get_warnings().len(), 2);
    let (names, _, rows) = encoded(rt.block_on(r.query(&mut p, "SHOW WARNINGS")));
    assert_eq!(names, ["Level", "Code", "Message"]);
    assert_eq!(rows, [["Warning", "1365", "Division by 0"]]);

    // A limit of 0: no row, as in Go.
    rt.block_on(r.query(&mut p, "SET @@sql_select_limit = 0"))
        .unwrap();
    let (names, types, cells) = encoded(rt.block_on(r.query(&mut p, "select @@sql_select_limit")));
    assert_eq!(names, ["@@sql_select_limit"]);
    assert_eq!(types, [ColumnType::LongLong]);
    assert!(cells.is_empty(), "{cells:?}");
    assert_eq!(
        encoded(rt.block_on(r.query(&mut p, "select @@sql_select_limit limit 1"))).2,
        [["0"]]
    );

    // Back to the maximum, then DEFAULT: no limit.
    rt.block_on(r.query(&mut p, "SET sql_select_limit = 18446744073709551615"))
        .unwrap();
    assert_eq!(r.new.session().vars().select_limit, u64::MAX);
    assert_eq!(
        encoded(rt.block_on(r.query(
            &mut p,
            "select 1 union all select 2 union all select 3 order by 1"
        )))
        .2,
        [["1"], ["2"], ["3"]]
    );
    rt.block_on(r.query(&mut p, "SET sql_select_limit = 2"))
        .unwrap();
    rt.block_on(r.query(&mut p, "SET sql_select_limit = DEFAULT"))
        .unwrap();
    assert_eq!(get(&mut r, "sql_select_limit"), "18446744073709551615");
    let (_, _, cells) = encoded(rt.block_on(r.query(&mut p, "SELECT 1/0, 2/0")));
    assert_eq!(cells, [["NULL", "NULL"]]);
    let (_, _, rows) = encoded(rt.block_on(r.query(&mut p, "SHOW WARNINGS")));
    assert_eq!(rows.len(), 2);
}

/// `SHOW ERRORS` after a new-stack statement keeps all its rows with `sql_select_limit` set,
/// even 0: Go's `NeedLimitRSRow` (`parser/ast/dml.go:3573-3603`) lists `ShowWarnings` but not
/// `ShowErrors`, so `TryAddExtraLimit` adds no `Limit` to it; `SHOW WARNINGS` keeps none.
#[test]
fn show_errors_after_a_new_stack_statement_ignores_sql_select_limit() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "SET sql_select_limit = 0")).unwrap();
    assert_eq!(r.new.session().vars().select_limit, 0);
    let err = block_on(r.query(&mut p, "SELECT * FROM test.no_such_tbl_sel_lim")).unwrap_err();
    assert_eq!(err.code, 1146);
    let expected_err = vec![vec![
        Some("Error".to_owned()),
        Some("1146".to_owned()),
        Some("Table 'test.no_such_tbl_sel_lim' doesn't exist".to_owned()),
    ]];
    for _ in 0..2 {
        let (cols, rows) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW ERRORS")).unwrap());
        let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["Level", "Code", "Message"]);
        assert_eq!(rows, expected_err);
        assert_eq!(r.last_stmt().engine, Engine::New);
        let (_, w_rows) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
        assert!(w_rows.is_empty(), "{w_rows:?}");
        assert_eq!(r.last_stmt().engine, Engine::New);
    }
    assert!(
        !p.log.iter().any(|l| l.starts_with("run ")),
        "SHOW ERRORS/WARNINGS must run on the new stack: {:?}",
        p.log
    );
}

/// The router loads the new session's global variables when the session opens (Go loads them
/// at its first statement): e.g. the prepared plan cache is on, as in Go. Step 0 compares with
/// the loaded values: `tidb_txn_mode` keeps its default, and `tx_read_ts`, whose hook keeps a
/// read ts of 0 for the empty default, does not count until a read ts is set.
#[test]
fn global_variables_are_loaded_when_the_session_opens() {
    let p = poc();
    let (mut r, _script) = scripted(NewStackMode::Strict, &p);
    let vars = r.new.session().vars();
    assert!(vars.enable_prepared_plan_cache);
    assert_eq!(vars.txn_mode, "PESSIMISTIC");
    assert_eq!(
        vars.state
            .txn_read_ts
            .as_ref()
            .map(|t| t.peak_txn_read_ts()),
        Some(0)
    );
    assert_eq!(r.session_condition(&p), None);
    assert_eq!(r.route(&parse(POINT), &p, false), Route::New);
    r.new.session_mut().vars_mut().state.txn_read_ts = Some(TxnReadTS::new(7));
    assert_eq!(r.session_condition(&p), None);
    assert_eq!(r.stale_read_state(), Some("tx_read_ts"));
}

/// Global values the new session cannot read (a stand-in that fails).
struct FailingGlobals;

impl tidb_sessionctx::variable::session::GlobalVarAccessor for FailingGlobals {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Err(errors::new("no global values"))
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// A new session whose global variables cannot be loaded is pinned to the PoC (step 0):
/// strict mode runs the candidate on the PoC too, and the new stack is never called.
#[test]
fn failed_global_variable_load_pins_the_session_to_the_poc() {
    let mut p = poc();
    let script = Arc::new(Mutex::new(Script {
        columns: vec![col("c")],
        answer: Some(Answer::Rows),
        ..Script::default()
    }));
    let new = FakeNew {
        session: crate::router::newstack::new_test_session(Box::new(FailingGlobals)),
        script: script.clone(),
        globals: None,
    };
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());
    assert_eq!(r.session_condition(&p), Some("global variables not loaded"));
    assert_eq!(
        r.route(&parse(POINT), &p, false),
        Route::Poc(Reason::Session("global variables not loaded"))
    );
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(script.lock().unwrap().log.is_empty());
}

/// A sysvar cache built from these rows of `mysql.global_variables` (the loader's rebuild,
/// without SetGlobal hooks).
fn cluster_cache(rows: &[(&str, &str)]) -> Arc<tidb_systable::sysvar_cache::SysVarCache> {
    let table: std::collections::HashMap<String, String> = rows
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let cache = tidb_systable::sysvar_cache::SysVarCache::new();
    cache.rebuild(None, &mut || Ok(table.clone())).unwrap();
    Arc::new(cache)
}

/// A scripted router whose new session reads its global values from `cache`.
fn scripted_over(
    mode: NewStackMode,
    poc: &FakePoc,
    cache: Arc<tidb_systable::sysvar_cache::SysVarCache>,
) -> (Router, Arc<Mutex<Script>>) {
    let script = Arc::new(Mutex::new(Script {
        columns: vec![col("c")],
        ..Script::default()
    }));
    let new = FakeNew {
        session: crate::router::newstack::new_test_session(Box::new(ClusterGlobals::new(
            Arc::clone(&cache),
        ))),
        script: script.clone(),
        globals: Some(cache),
    };
    (Router::new(mode, Box::new(new), &poc.values()), script)
}

/// #521: after `SET GLOBAL sql_mode = 'ANSI_QUOTES'` (and the two SET validation switches)
/// on Go TiDB, a new session starts with the cluster's values, not the compiled defaults:
/// parsing respects the cluster's `ANSI_QUOTES` mode (candidates route to the new stack),
/// and `SET sql_mode = DEFAULT` goes back to the cluster's global value (Go
/// `SetExecutor.getVarValue` → `GetGlobalSystemVar`), not to the compiled default.
#[test]
fn cluster_global_values_reach_a_new_session() {
    let mut p = poc();
    let cache = cluster_cache(&[
        ("sql_mode", "ANSI_QUOTES"),
        ("tidb_skip_isolation_level_check", "ON"),
        ("tidb_enable_noop_functions", "ON"),
    ]);
    let (mut r, script) = scripted_over(NewStackMode::Strict, &p, cache);
    assert_eq!(r.session_condition(&p), None);
    assert_eq!(get(&mut r, "sql_mode"), "ANSI_QUOTES");
    assert_eq!(get(&mut r, "tidb_skip_isolation_level_check"), "ON");
    assert_eq!(get(&mut r, "tidb_enable_noop_functions"), "ON");
    let quoted_point = r#"SELECT "c" FROM "sbtest1" WHERE "id" = 1"#;
    assert_eq!(
        r.route(&parse_with(quoted_point, &r), &p, false),
        Route::New
    );
    let sel_x = parse_with(r#"SELECT "x""#, &r);
    assert!(matches!(
        &sel_x,
        ast::Stmt::Select(s) if matches!(
            s.fields.fields[0].expr.as_ref(),
            Some(ast::Expr::Column(_))
        )
    ));
    // The global value as the new session reads it (`@@global.sql_mode`).
    assert_eq!(
        r.new
            .session_mut()
            .vars_mut()
            .get_global_system_var("sql_mode")
            .unwrap(),
        "ANSI_QUOTES"
    );
    // A session value without the bit: `"x"` parses as a string literal again.
    block_on(r.query(&mut p, "SET sql_mode = ''")).unwrap();
    assert_eq!(get(&mut r, "sql_mode"), "");
    assert_eq!(r.route(&parse_with(POINT, &r), &p, false), Route::New);
    assert!(matches!(
        parse_with(r#"SELECT "x""#, &r),
        ast::Stmt::Select(s) if matches!(
            s.fields.fields[0].expr.as_ref(),
            Some(ast::Expr::Value(_))
        )
    ));
    // DEFAULT is the cluster's global value (`ANSI_QUOTES`).
    block_on(r.query(&mut p, "SET sql_mode = DEFAULT")).unwrap();
    assert_eq!(get(&mut r, "sql_mode"), "ANSI_QUOTES");
    assert_eq!(r.session_condition(&p), None);
    assert!(matches!(
        parse_with(r#"SELECT "x""#, &r),
        ast::Stmt::Select(s) if matches!(
            s.fields.fields[0].expr.as_ref(),
            Some(ast::Expr::Column(_))
        )
    ));
    // D12.12: the two SETs ran on the new stack, nothing else.
    assert_eq!(script.lock().unwrap().log, ["execute set", "execute set"]);
}

/// #521, fail safe: while the cluster's global values cannot be read (the loader's cache was
/// never built: TiKV unreachable at start, or no loader), a new session's statements stay on
/// the PoC, even in strict mode, and the new stack is never called; once the cache is built,
/// the session loads them at its next command (#539 review).
#[test]
fn unreadable_cluster_global_values_keep_the_session_on_the_poc_until_loaded() {
    let mut p = poc();
    let unbuilt = Arc::new(tidb_systable::sysvar_cache::SysVarCache::new());
    let (mut r, script) = scripted_over(NewStackMode::Strict, &p, Arc::clone(&unbuilt));
    script.lock().unwrap().answer = Some(Answer::Rows);
    assert_eq!(r.session_condition(&p), Some("global variables not loaded"));
    assert_eq!(
        r.route(&parse(POINT), &p, false),
        Route::Poc(Reason::Session("global variables not loaded"))
    );
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(script.lock().unwrap().log.is_empty());
    // The cache is built later: the session loads the cluster's values at its next command
    // (Go would have blocked its first statement on a rebuild) and then runs on the new
    // stack.
    unbuilt
        .rebuild(None, &mut || {
            Ok([("sql_mode".to_owned(), String::new())]
                .into_iter()
                .collect())
        })
        .unwrap();
    assert_eq!(r.session_condition(&p), Some("global variables not loaded"));
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(1));
    assert_eq!(script.lock().unwrap().log, vec!["execute".to_owned()]);
    assert_eq!(r.session_condition(&p), None);
    assert_eq!(get(&mut r, "sql_mode"), "");
}

/// #539 review: a PREPARE before the global variables are loaded stays on the PoC (step 0),
/// and its plan-cache decision reads the compiled defaults, not the unloaded session's
/// variables (whose `tidb_enable_prepared_plan_cache` is off: Go would not warn "plan cache
/// is disabled").
#[test]
fn prepare_before_the_global_variables_are_loaded_stays_on_the_poc() {
    let mut p = poc();
    let unbuilt = Arc::new(tidb_systable::sysvar_cache::SysVarCache::new());
    let (mut r, script) = scripted_over(NewStackMode::Strict, &p, Arc::clone(&unbuilt));
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert!(matches!(
        r.owner(1),
        Some(Owner::Poc(Reason::Session("global variables not loaded")))
    ));
    assert!(script.lock().unwrap().log.is_empty());
    let c = p
        .cacheability
        .get(&1)
        .expect("the PoC's plan-cache decision");
    assert_eq!(c.reason, "");
    assert!(c.warnings.is_empty(), "{:?}", c.warnings);
    // Once the cache is built, the next PREPARE runs on both sides.
    unbuilt
        .rebuild(None, &mut || Ok(std::collections::HashMap::new()))
        .unwrap();
    block_on(r.prepare(&mut p, 2, POINT)).unwrap();
    assert!(matches!(r.owner(2), Some(Owner::Both { .. })));
}

/// Go's `session.GetGlobalSysVar` over the cache: the cached value, type-validated (a value
/// that does not validate reads as the default, `ValidateFromType`); an unknown variable is
/// `ErrUnknownSystemVar`; a variable without global scope has its default; a cache that was
/// never built is an error (the read-only node does not rebuild from a session).
#[test]
fn cluster_globals_read_the_cache_as_go_reads_the_domain() {
    use tidb_sessionctx::variable::session::GlobalVarAccessor;
    let acc = ClusterGlobals::new(cluster_cache(&[
        ("max_execution_time", "1500"),
        ("tidb_enable_noop_functions", "not-a-value"),
        ("div_precision_increment", "abc"),
    ]));
    assert_eq!(
        acc.get_global_sys_var("max_execution_time").unwrap(),
        "1500"
    );
    let noop = tidb_sessionctx::variable::get_sys_var("tidb_enable_noop_functions").unwrap();
    assert_eq!(
        acc.get_global_sys_var("tidb_enable_noop_functions")
            .unwrap(),
        noop.value
    );
    assert_eq!(
        acc.get_global_sys_var("div_precision_increment").unwrap(),
        "4"
    );
    let e = acc.get_global_sys_var("no_such_variable").unwrap_err();
    assert!(
        tidb_sessionctx::variable::error::ErrUnknownSystemVar.equal(&e),
        "{e}"
    );
    // `warning_count`: session scope only, no entry in the global cache.
    assert_eq!(acc.get_global_sys_var("warning_count").unwrap(), "0");
    let unbuilt = ClusterGlobals::new(Arc::new(tidb_systable::sysvar_cache::SysVarCache::new()));
    assert!(unbuilt.get_global_sys_var("sql_mode").is_err());
    assert!(matches!(unbuilt.session_cache(), Some(Err(_))));
    let defaults = ClusterGlobals::compiled_defaults();
    let sql_mode = tidb_sessionctx::variable::get_sys_var("sql_mode").unwrap();
    assert_eq!(
        defaults.get_global_sys_var("sql_mode").unwrap(),
        sql_mode.value
    );
}

/// PoC, then new stack: the PoC's statement is written into the new session, where Go's
/// system variables read it.
#[test]
fn last_stmt_poc_then_new() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    // The new stack ran a statement before (plan from cache, warnings, ...).
    script.lock().unwrap().answer = Some(Answer::Rows);
    block_on(r.query(&mut p, POINT)).unwrap();
    r.finish_new(&mut p);
    r.last.apply_to(r.new.session_mut().vars_mut());
    assert_eq!(get(&mut r, "last_plan_from_cache"), "ON");
    // Now a PoC statement (a SELECT returning 3 rows).
    script.lock().unwrap().version = Some(-1);
    block_on(r.query(&mut p, POINT)).unwrap();
    assert_eq!(get(&mut r, "warning_count"), "0");
    assert_eq!(get(&mut r, "error_count"), "0");
    assert_eq!(r.new.session().vars().stmt_ctx().prev_affected_rows, -1);
    assert_eq!(r.new.session().vars().last_found_rows, 3);
    assert_eq!(get(&mut r, "last_plan_from_cache"), "OFF");
    assert_eq!(get(&mut r, "last_plan_from_binding"), "OFF");
    assert_eq!(get(&mut r, "last_sql_use_alloc"), "OFF");
    assert!(get(&mut r, "tidb_last_query_info").contains("\"start_ts\":0"));
    // Not changed by a read: LAST_INSERT_ID() and @@tidb_last_txn_info.
    assert_eq!(get(&mut r, "tidb_last_txn_info"), "{\"start_ts\":99}");
    assert_eq!(get(&mut r, "last_insert_id"), "0");
    // A PoC error: one error, counted as a warning too.
    assert!(block_on(r.query(&mut p, "SHOW WARNINGS")).is_err());
    assert_eq!(get(&mut r, "error_count"), "1");
    assert_eq!(get(&mut r, "warning_count"), "1");
    // A SET: ROW_COUNT() 0, FOUND_ROWS() kept.
    block_on(r.query(&mut p, "SET NAMES utf8mb4")).unwrap();
    assert_eq!(r.new.session().vars().stmt_ctx().prev_affected_rows, 0);
    assert_eq!(r.new.session().vars().last_found_rows, 3);
}

// ---------------------------------------------------------------------------------------------
// §4.1: the session-state sync.

#[test]
fn session_state_sync() {
    let mut p = poc();
    let (mut r, _) = scripted(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "SET NAMES latin1")).unwrap();
    assert_eq!(get(&mut r, "character_set_client"), "latin1");
    assert_eq!(get(&mut r, "character_set_connection"), "latin1");
    assert_eq!(get(&mut r, "character_set_results"), "latin1");
    assert_eq!(get(&mut r, "collation_connection"), "latin1_bin");
    block_on(r.query(&mut p, "SET time_zone = '+08:00'")).unwrap();
    assert_eq!(get(&mut r, "time_zone"), "+08:00");
    block_on(r.query(&mut p, "SET sql_mode = 'ANSI_QUOTES'")).unwrap();
    assert_eq!(get(&mut r, "sql_mode"), "ANSI_QUOTES");
    // What drivers SET while connecting reaches the new session too (#505); a removed
    // variable is ignored, as Go ignores it, and diverges nothing.
    block_on(r.query(
        &mut p,
        "SET SQL_SELECT_LIMIT=DEFAULT, group_concat_max_len = 1048576, sql_safe_updates = 0, \
         foreign_key_checks = 0, unique_checks = 0, innodb_lock_wait_timeout = 100, \
         max_execution_time = 2.0e3, tidb_enable_streaming = 1",
    ))
    .unwrap();
    assert_eq!(get(&mut r, "sql_select_limit"), "18446744073709551615");
    assert_eq!(get(&mut r, "group_concat_max_len"), "1048576");
    assert_eq!(get(&mut r, "sql_safe_updates"), "OFF");
    assert_eq!(get(&mut r, "foreign_key_checks"), "OFF");
    assert_eq!(get(&mut r, "unique_checks"), "OFF");
    assert_eq!(get(&mut r, "innodb_lock_wait_timeout"), "100");
    assert_eq!(get(&mut r, "max_execution_time"), "2000");
    assert_eq!(r.session_condition(&p), None);
    // Go `executeUse` sets `collation_database` (and through it `character_set_database`)
    // to the database's collation. When `USE` falls back to PoC (e.g. inside an active PoC
    // transaction), `sync_db` copies both the database name and its collation to the new
    // session and marks `current_db_changed`.
    p.in_txn = true;
    p.values.collation_database = Some("utf8_bin".into());
    block_on(r.query(&mut p, "USE test")).unwrap();
    p.in_txn = false;
    assert_eq!(r.new.session().current_db(), "test");
    assert!(r.new.session().vars().current_db_changed);
    assert_eq!(get(&mut r, "collation_database"), "utf8_bin");
    assert_eq!(get(&mut r, "character_set_database"), "utf8");
    // COM_INIT_DB via PoC path.
    p.values.current_db = Some("other".into());
    p.values.collation_database = Some("latin1_bin".into());
    r.use_db(&p);
    assert_eq!(r.new.session().current_db(), "other");
    assert!(r.new.session().vars().current_db_changed);
    assert_eq!(get(&mut r, "collation_database"), "latin1_bin");
    assert_eq!(get(&mut r, "character_set_database"), "latin1");
    // Same-DB `use_db` clears `current_db_changed` (matching Go `dbname.O != vars.CurrentDB`).
    r.use_db(&p);
    assert!(!r.new.session().vars().current_db_changed);
    // A value the new session rejects diverges, until it is set back. D12.12: outside a
    // transaction the new stack runs the SET and fails like Go; the PoC runs it in its own.
    let e = block_on(r.query(&mut p, "SET time_zone = 'not a zone'")).unwrap_err();
    assert_eq!(e.code, 1298);
    assert_eq!(r.session_condition(&p), None);
    p.in_txn = true;
    block_on(r.query(&mut p, "SET time_zone = 'not a zone'")).unwrap();
    p.in_txn = false;
    assert_eq!(
        r.session_condition(&p),
        Some("variable unknown to the new session")
    );
    block_on(r.query(&mut p, "SET time_zone = 'SYSTEM'")).unwrap();
    assert_eq!(r.session_condition(&p), None);
    // The handshake's charset reached the new session when the router was created.
    let p = FakePoc {
        values: PocValues {
            charset: "utf8".into(),
            collation: "utf8_general_ci".into(),
            ..poc().values
        },
        ..poc()
    };
    let mut r = real(NewStackMode::Fallback, &p);
    assert_eq!(get(&mut r, "collation_connection"), "utf8_general_ci");
}

// ---------------------------------------------------------------------------------------------
// §4.7: prepared statements.

#[test]
fn prepared_both() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    script.lock().unwrap().columns = vec![col("c")];
    let info = block_on(r.prepare(&mut p, 1, "SELECT c FROM t WHERE id = ?")).unwrap();
    assert_eq!(info.columns, vec![col("c")]);
    assert!(matches!(r.owner(1), Some(Owner::Both { new_id: 101, .. })));
    // EXECUTE on the new stack.
    script.lock().unwrap().answer = Some(Answer::Rows);
    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(rows(&res).map(|r| r.0), Some(1));
    assert!(!p.log.contains(&"execute 1".to_owned()));
    // Blocked this time: this execution only falls back, with matching metadata.
    script.lock().unwrap().answer = Some(Answer::Blocked("D10.2"));
    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
    // A step-0 condition: this execution on the PoC.
    script.lock().unwrap().answer = None;
    r.set_execute_flags(cursor_type::READ_ONLY);
    assert_eq!(
        rows(&block_on(r.execute(&mut p, 1, vec![]))).map(|r| r.0),
        Some(3)
    );
    // strict: Blocked is an error.
    let (mut s, sscript) = scripted(NewStackMode::Strict, &p);
    sscript.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(s.prepare(&mut p, 2, POINT)).unwrap();
    sscript.lock().unwrap().answer = Some(Answer::Blocked("D10.2"));
    let e = block_on(s.execute(&mut p, 2, vec![])).unwrap_err();
    assert_eq!(e.code, 1235);
}

/// Counter-proof of the metadata check: the PoC's column definition differs from the one
/// sent at PREPARE, and the fallback must not send it.
#[test]
fn prepared_fallback_metadata_mismatch() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    script.lock().unwrap().answer = Some(Answer::Blocked("D10.2"));
    p.columns = vec![ColumnDef {
        column_length: 11,
        ..col("c")
    }];
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert_eq!(e.code, 1105);
    assert!(
        e.message.contains("VS1 column metadata mismatch"),
        "{}",
        e.message
    );
    p.columns = vec![col("c"), col("d")];
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert!(
        e.message.contains("VS1 column metadata mismatch"),
        "{}",
        e.message
    );
}

#[test]
fn prepared_poc_only() {
    // New stack Blocked at PREPARE: the PoC owns it for good.
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
    let info = block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(info.columns, p.columns);
    assert_eq!(
        r.owner(1),
        Some(&Owner::Poc(Reason::Blocked("EXC.A3".into())))
    );
    script.lock().unwrap().answer = Some(Answer::Rows);
    assert_eq!(
        rows(&block_on(r.execute(&mut p, 1, vec![]))).map(|r| r.0),
        Some(3)
    );
    assert_eq!(script.lock().unwrap().log, ["prepare"]);
    // Not a candidate: the new stack is not asked (a 0-arg unported function is rejected by
    // ast_precheck and lowered by the PoC).
    block_on(r.prepare(&mut p, 2, "SELECT `nextval`() FROM t")).unwrap();
    assert_eq!(
        r.owner(2),
        Some(&Owner::Poc(Reason::Ast("function not ported")))
    );
    // strict: a statement blocked at PREPARE reports 1235 at EXECUTE.
    let (mut s, sscript) = scripted(NewStackMode::Strict, &p);
    sscript.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
    block_on(s.prepare(&mut p, 3, POINT)).unwrap();
    let e = block_on(s.execute(&mut p, 3, vec![])).unwrap_err();
    assert!(e.code == 1235 && e.message.contains("blocked-by:EXC.A3"));
    // ... but not one that was never a candidate.
    block_on(s.prepare(&mut p, 4, "SELECT `nextval`() FROM t")).unwrap();
    assert!(block_on(s.execute(&mut p, 4, vec![])).is_ok());
}

/// The PoC cannot prepare it, the new stack can: nothing to fall back to.
#[test]
fn prepared_new_only() {
    let mut p = poc();
    p.prepare_fails = true;
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(r.owner(1), Some(&Owner::New { new_id: 101 }));
    script.lock().unwrap().answer = Some(Answer::Rows);
    assert_eq!(
        rows(&block_on(r.execute(&mut p, 1, vec![]))).map(|r| r.0),
        Some(1)
    );
    // Blocked at EXECUTE: 1235, naming the block; same in vs1 and strict.
    script.lock().unwrap().answer = Some(Answer::Blocked("D10.4"));
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert!(
        e.code == 1235 && e.message.contains("blocked-by:D10.4"),
        "{}",
        e.message
    );
    // A step-0 condition: 1235, naming it.
    script.lock().unwrap().answer = Some(Answer::Rows);
    r.set_execute_flags(cursor_type::READ_ONLY);
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert!(
        e.code == 1235 && e.message.contains("cursor"),
        "{}",
        e.message
    );
    assert!(!p.log.iter().any(|l| l.starts_with("execute")));
}

#[test]
fn prepared_both_fail() {
    // Blocked + PoC error: the PoC's error.
    let mut p = poc();
    p.prepare_fails = true;
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
    let e = block_on(r.prepare(&mut p, 1, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(e.message.contains("on the PoC"), "{}", e.message);
    assert_eq!(r.owner(1), None);
    // A Go-ported error + PoC error: the new stack's error.
    script.lock().unwrap().prepare = Some(Answer::GoError);
    let e = block_on(r.prepare(&mut p, 2, POINT)).unwrap_err();
    assert_eq!(e.code, 1054);
    // A Go-ported error + PoC success: still the new stack's error, and the PoC's statement
    // is closed again.
    p.prepare_fails = false;
    let e = block_on(r.prepare(&mut p, 3, POINT)).unwrap_err();
    assert_eq!(e.code, 1054);
    assert!(p.log.contains(&"close 3".to_owned()));
    assert!(!p.prepared.contains_key(&3));
}

/// COM_STMT_CLOSE goes to the owner, to both when both prepared the statement.
#[test]
fn close_by_owner() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    script.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
    block_on(r.prepare(&mut p, 2, POINT)).unwrap();
    p.prepare_fails = true;
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 3, POINT)).unwrap();
    for id in [1, 2, 3] {
        r.close(&mut p, id);
        // Closed, but kept until the transaction ends (Go's DropPreparedStmt).
        assert!(r.owner(id).is_some());
    }
    let new_log = script.lock().unwrap().log.clone();
    assert!(new_log.contains(&"close 101".to_owned()));
    assert!(new_log.contains(&"close 102".to_owned()));
    assert!(!p.log.iter().any(|l| l.starts_with("close")));
    // The next statement ends the (autocommit) transaction: the PoC's copies are closed.
    script.lock().unwrap().answer = Some(Answer::Blocked("D09.1"));
    block_on(r.query(&mut p, POINT)).unwrap();
    for id in [1, 2, 3] {
        assert_eq!(r.owner(id), None);
    }
    assert!(p.log.contains(&"close 1".to_owned()));
    assert!(p.log.contains(&"close 2".to_owned()));
    assert!(!p.log.contains(&"close 3".to_owned()));
}

/// `BEGIN; PREPARE; CLOSE; EXECUTE` (Go: the closed statement stays executable until the
/// transaction ends, `DropPreparedStmt` / `cleanRetryInfo`): the EXECUTE in the transaction
/// succeeds; the statement is gone after COMMIT, on both engines.
#[test]
fn closed_stmt_lives_until_txn_end() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    p.in_txn = true; // BEGIN (on the PoC: an explicit transaction)
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
    r.close(&mut p, 1);
    assert!(script.lock().unwrap().log.contains(&"close 101".to_owned()));
    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(
        rows(&res).map(|r| r.0),
        Some(3),
        "still there inside the transaction"
    );
    assert!(!p.log.contains(&"close 1".to_owned()));
    // COMMIT ends the transaction (a statement the PoC runs).
    p.in_txn = false;
    script.lock().unwrap().answer = Some(Answer::Blocked("D09.1"));
    block_on(r.query(&mut p, POINT)).unwrap();
    assert!(p.log.contains(&"close 1".to_owned()));
    assert_eq!(r.owner(1), None);
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert_eq!(e.code, 1243, "{e:?}");
}

/// Autocommit: `CLOSE 1; PREPARE …; EXECUTE 1`. Go's `PrepareStmt` ends with
/// `rollbackOnError`, which outside a transaction runs `cleanRetryInfo`: statement 1 is gone
/// before the EXECUTE (1243), on both engines.
#[test]
fn autocommit_close_then_prepare() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    r.close(&mut p, 1);
    assert!(r.owner(1).is_some());
    block_on(r.prepare(&mut p, 2, POINT)).unwrap();
    assert!(p.log.contains(&"close 1".to_owned()));
    assert_eq!(r.owner(1), None);
    assert!(r.owner(2).is_some());
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert_eq!(e.code, 1243, "{e:?}");
}

/// Autocommit: `CLOSE` followed by a statement that the PoC runs. Go removes the closed
/// statement at the end of that statement (its autocommit transaction): the PoC's copy is
/// closed and the new session's statement removed (it no longer counts toward
/// `max_prepared_stmt_count`), not kept until the new session's own next statement.
#[test]
fn autocommit_close_then_poc_statement() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    // A statement in the new session standing for the scripted one (101).
    let vars = r.new.session_mut().vars_mut();
    let id = vars.get_next_prepared_stmt_id();
    vars.add_prepared_stmt(id, Arc::new(())).unwrap();
    r.new.session_mut().drop_prepared_stmt(id).unwrap();
    r.close(&mut p, 1);
    assert!(
        r.new
            .session()
            .vars()
            .state
            .prepared_stmts
            .contains_key(&id)
    );
    // A statement the PoC runs (SET is not a candidate for the new stack).
    block_on(r.query(&mut p, "SET NAMES utf8mb4")).unwrap();
    assert!(p.log.contains(&"close 1".to_owned()));
    assert_eq!(r.owner(1), None);
    assert!(
        !r.new
            .session()
            .vars()
            .state
            .prepared_stmts
            .contains_key(&id),
        "removed at the end of the PoC's statement, as Go"
    );
}

/// The real new session prepares a candidate (`PrepareStmt`: transaction context, statement
/// start, TSO warm-up, the prepare executor, whose `PlanBuilder.Build` runs in the planning
/// context the session hands the planner): the statement is prepared on both sides, with the
/// new stack's column definitions. EXECUTE reaches the compiler's planner, a boundary
/// ([`REAL_EXECUTE_BLOCK`]): `fallback` answers from the PoC and leaves the new session as
/// before (no trace of the attempt), `strict` reports the block (§4.7 row 2).
#[test]
fn real_prepare_builds_the_plan_and_execute_falls_back() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        // A database is selected: without one the preprocessor answers Go's 1046.
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        let Some(Owner::Both { columns, .. }) = r.owner(1).cloned() else {
            panic!("{mode:?}: {:?}", r.owner(1));
        };
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["c"], "{mode:?}");
        assert_eq!(columns[0].table, "sbtest1");
        assert!(r.new.session().is_idle());
        // The fake PoC answers with the same column definitions as a real one would (the
        // router checks a fallback's columns against the prepared ones).
        p.columns = columns.clone();
        let before = snap(&r);
        let res = block_on(r.execute(&mut p, 1, vec![]));
        match mode {
            NewStackMode::Strict => {
                let e = res.unwrap_err();
                assert!(
                    e.code == 1235
                        && e.message
                            .contains(&format!("blocked-by:{REAL_EXECUTE_BLOCK}")),
                    "{e:?}"
                );
            }
            _ => {
                assert_eq!(rows(&res).map(|r| r.0), Some(3), "{res:?}");
                // Only the PoC's previous-statement state was written (found rows).
                assert_ne!(snap(&r), before);
            }
        }
        assert!(r.new.session().is_idle(), "{mode:?}");
        assert_eq!(r.new.session().executed_stmts(), 0, "{mode:?}");
        r.close(&mut p, 1);
        // Closed at the end of the next statement (Go's cleanRetryInfo).
        let _ = block_on(r.query(&mut p, "SET NAMES utf8mb4"));
        assert!(p.log.contains(&"close 1".to_owned()));
        assert_eq!(r.owner(1), None);
    }
}

/// Where a real EXECUTE of [`POINT`] stops on the new session: the session hands the
/// statement to `ExecuteStmt` as an EXECUTE node, `ResetContextOfStmt` reads the prepared
/// statement, and `Compile` runs `planner.Optimize`, whose fast plan needs the store client
/// of the planning context (the push down checks): the router's test session runs over the
/// stand-in store, which has none (`blocked-by:X`).
const REAL_EXECUTE_BLOCK: &str = "X";

/// The real new session's `ExecutePreparedStmt` / `DropPreparedStmt` of an id it never
/// prepared: Go's `ErrStmtNotFound` (8111), not a boundary stub; with no plan cache
/// switched on, `GetSessionPlanCache` is `None`, otherwise the (empty) stand-in cache.
#[test]
fn real_session_prepared_lookup() {
    let mut s =
        crate::router::newstack::new_test_session(Box::new(ClusterGlobals::compiled_defaults()));
    let e = block_on(s.execute_prepared_stmt(7, vec![])).err().unwrap();
    assert_eq!(e.code(), 8111, "{e}");
    let e = s.drop_prepared_stmt(7).unwrap_err();
    assert_eq!(e.code(), 8111, "{e}");
    s.vars_mut().enable_prepared_plan_cache = false;
    s.vars_mut().enable_non_prepared_plan_cache = false;
    assert!(s.get_session_plan_cache().is_none());
    s.vars_mut().enable_prepared_plan_cache = true;
    assert!(s.get_session_plan_cache().unwrap().deleted_keys.is_empty());
}

/// COM_STMT_SEND_LONG_DATA (§4.7): the protocol layer folds long data into the decoded
/// parameters (ADR 0010 §4.1), and the router hands them to the engine that runs the
/// EXECUTE: the new stack, or the PoC on a fallback (owner both), or the only owner.
#[test]
fn long_data_params_reach_the_engine_that_runs() {
    let long = || {
        vec![Param {
            ty: ColumnType::VarString,
            unsigned: false,
            value: Value::Bytes(b"long data".to_vec()),
        }]
    };
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, "SELECT c FROM t WHERE id = ?")).unwrap();
    script.lock().unwrap().answer = Some(Answer::Rows);
    block_on(r.execute(&mut p, 1, long())).unwrap();
    let want = format!("params {:?}", long());
    assert!(script.lock().unwrap().log.contains(&want));
    script.lock().unwrap().answer = Some(Answer::Blocked("D10.2"));
    block_on(r.execute(&mut p, 1, long())).unwrap();
    assert!(p.log.contains(&want), "{:?}", p.log);
    // PoC-owned.
    script.lock().unwrap().prepare = Some(Answer::Blocked("D12.12"));
    p.log.clear();
    block_on(r.prepare(&mut p, 2, "SELECT c FROM t WHERE id = ?")).unwrap();
    block_on(r.execute(&mut p, 2, long())).unwrap();
    assert!(p.log.contains(&want), "{:?}", p.log);
}

/// Every COM_STMT_EXECUTE starts its statement exactly once (the statement counter feeds the
/// weekly QPS): answered by the new stack, fallen back, or 1235.
#[test]
fn execute_starts_the_statement_once() {
    fn start_entries(p: &FakePoc) -> Vec<&str> {
        p.log
            .iter()
            .filter(|l| l.starts_with("start"))
            .map(String::as_str)
            .collect()
    }
    for (mode, answer, expected_start) in [
        (NewStackMode::Fallback, Answer::Rows, "start_new Select"),
        (
            NewStackMode::Fallback,
            Answer::Blocked("D10.2"),
            "start Select",
        ),
        (NewStackMode::Fallback, Answer::GoError, "start_new Select"),
        (
            NewStackMode::Strict,
            Answer::Blocked("D10.2"),
            "start_new Select",
        ),
    ] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        script.lock().unwrap().answer = Some(answer.clone());
        p.log.clear();
        let _ = block_on(r.execute(&mut p, 1, vec![]));
        assert_eq!(
            start_entries(&p),
            vec![expected_start],
            "{mode:?} {answer:?}: {:?}",
            p.log
        );
    }
    // New-only statements too.
    let mut p = poc();
    p.prepare_fails = true;
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    for answer in [Answer::Rows, Answer::Blocked("D10.4")] {
        script.lock().unwrap().answer = Some(answer.clone());
        p.log.clear();
        let _ = block_on(r.execute(&mut p, 1, vec![]));
        assert_eq!(
            start_entries(&p),
            vec!["start_new Select"],
            "new-only {answer:?}: {:?}",
            p.log
        );
    }
}

/// PREPARE while the session's InfoSchema is uninitialized (`v == 0`) stays on the PoC;
/// once initialized (`v > 0` and `pv > 0`), a concurrent DDL advancing the domain (`v != pv`)
/// stays on the new stack (#1612).
#[test]
fn prepare_with_uninitialized_schema_is_poc_owned_and_concurrent_ddl_stays_new() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().version = Some(0);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(r.owner(1), Some(&Owner::Poc(Reason::SchemaVersion)));
    assert!(script.lock().unwrap().log.is_empty());

    // Concurrent DDL advanced Domain to v=2 while statement snapshot is v=1: stays on new stack.
    p.schema_version = Some(2);
    script.lock().unwrap().version = Some(1);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 2, POINT)).unwrap();
    assert!(matches!(r.owner(2), Some(Owner::Both { .. })));
    assert!(!script.lock().unwrap().log.is_empty());
}

/// Prepared statements: without an admissible schema lease, PREPARE stays on the PoC, an
/// EXECUTE of a statement prepared on both sides runs on the PoC, and one only the new stack
/// prepared gets the 1235 that names the lease.
#[test]
fn prepared_without_admissible_schema_lease() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().version = Some(1);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
    p.schema_version = None;
    block_on(r.prepare(&mut p, 2, POINT)).unwrap();
    assert_eq!(r.owner(2), Some(&Owner::Poc(Reason::SchemaLease)));
    script.lock().unwrap().log.clear();
    p.log.clear();
    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(p.log.contains(&"execute 1".to_owned()));
    assert!(script.lock().unwrap().log.is_empty());
    // New-only: 1235, counted with the schema lease as its reason.
    super::trace::enable();
    let conn = 7_000_475;
    let mut p = poc();
    p.prepare_fails = true;
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    r.set_connection_id(conn);
    script.lock().unwrap().version = Some(1);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(r.owner(1), Some(&Owner::New { new_id: 101 }));
    p.schema_version = None;
    let e = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert!(
        e.code == 1235 && e.message.contains("schema lease"),
        "{}",
        e.message
    );
    let last = super::trace::get(conn);
    assert_eq!(
        (last.engine, last.reason.as_str()),
        (NOWHERE, "schema_lease")
    );
    // Once the lease is admissible again, the same statement runs on the new stack: no
    // re-PREPARE.
    p.schema_version = Some(1);
    script.lock().unwrap().answer = Some(Answer::Rows);
    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(rows(&res).map(|r| r.0), Some(1));
}

/// Lucky (#235): the router checks that the new session is idle before it tries a statement
/// there. A busy session (here a pending transaction) is a router bug: the statement goes to
/// the PoC (reason `not_idle`) in both modes and the new stack is not asked, so nothing is
/// written to the new session that a restore would have to undo.
#[test]
fn not_idle_new_session_goes_to_the_poc() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().answer = Some(Answer::Rows);
        let core = r.new.session_mut().core_mut();
        block_on(core.prepare_txn_ctx()).unwrap();
        tidb_sessiontxn::TxnManager::advise_warmup(core).unwrap();
        assert!(!r.new.session().is_idle());
        let before = r.new.session().state_snapshot();
        let res = block_on(r.query(&mut p, POINT));
        assert_eq!(rows(&res).map(|r| r.0), Some(3), "{mode:?}");
        assert!(script.lock().unwrap().log.is_empty(), "{mode:?}");
        assert_eq!(Reason::NotIdle.label(), "not_idle");
        // Only the PoC's previous-statement state was written to the new session.
        let after = r.new.session().state_snapshot();
        assert!(after.contains("txn=txnFuture"), "{mode:?}");
        assert_ne!(before, after);
    }
}

/// VS1 plan §4.3: a fallback after the new stack's executors opened is detected (and logged
/// and counted as a bug by `try_new`).
#[test]
fn fallback_after_open_is_detected() {
    assert!(!fallback_after_open(3, 3));
    assert!(fallback_after_open(3, 4));
}

/// VS1 plan §4.3: a `Blocked` after the executors opened is not a fallback. The statement
/// may have read data and written session state; the PoC does not run it again. The
/// client gets the 1235 of the stub (constitution article 5), the statement ends on the
/// new stack, and `tidbrs_route_total{engine="new",reason="bug_blocked_after_open"}`
/// counts it. A `Blocked` before (the builder's stubs) still falls back.
#[test]
fn blocked_after_open_is_an_error_not_a_fallback() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().answer = Some(Answer::BlockedAfterOpen("D12.2"));
        let e = block_on(r.query(&mut p, POINT)).unwrap_err();
        assert_eq!(
            e,
            SqlError {
                code: 1235,
                state: "42000",
                message: "This version of TiDB doesn't yet support 'something after the \
                          executors opened (blocked-by:D12.2)'"
                    .into(),
                source_err: None,
            },
            "{mode:?}"
        );
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "{mode:?}: no fallback"
        );
        assert_eq!(r.last_stmt().engine, Engine::New);
        // The new session kept what the statement wrote (no checkpoint restore).
        assert_eq!(r.new.session().vars().last_found_rows, 5);
    }
    // Before the executors opened: the normal fallback.
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::Blocked("D12.2"));
    assert_eq!(
        rows(&block_on(r.query(&mut p, POINT))).map(|r| r.0),
        Some(3)
    );
    assert!(p.log.iter().any(|l| l.starts_with("run")));
}

/// `--new-stack=off` (the default) builds no ported domain; the other modes do.
#[test]
fn ported_domain_only_with_the_new_stack_on() {
    assert!(!NewStackMode::default().uses_ported_domain());
    assert!(!NewStackMode::Off.uses_ported_domain());
    assert!(NewStackMode::Fallback.uses_ported_domain());
    assert!(NewStackMode::Strict.uses_ported_domain());
}

/// `EXPLAIN [ANALYZE] <SELECT>`, `DESC <table>`, and `EXPLAIN FOR CONNECTION <id>` route to the
/// new stack when the inner `SELECT` passes `ast_precheck`, while `EXPLAIN ANALYZE` of DML stays
/// off the new stack (`Reason::Kind`).
#[test]
fn explain_routing_unlocks_select_and_keeps_dml_analyze_off() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        // EXPLAIN [ANALYZE] (and DESC <SELECT>) of a candidate SELECT, table DESC / EXPLAIN
        // (`ExplainStmt` wrapping `ShowStmt`), and EXPLAIN FOR CONNECTION route to the new stack.
        for sql in [
            format!("EXPLAIN {POINT}"),
            format!("EXPLAIN ANALYZE {POINT}"),
            format!("EXPLAIN ANALYZE FORMAT = 'brief' {POINT}"),
            format!("EXPLAIN ANALYZE FORMAT = 'tidb_json' {POINT}"),
            format!("EXPLAIN FORMAT = 'brief' {POINT}"),
            format!("EXPLAIN FORMAT = 'verbose' {POINT}"),
            format!("EXPLAIN FORMAT = 'dot' {POINT}"),
            format!("DESC {POINT}"),
            "DESC sbtest1".to_owned(),
            "DESC sbtest1 id".to_owned(),
            "EXPLAIN sbtest1".to_owned(),
            "EXPLAIN FOR CONNECTION 1".to_owned(),
        ] {
            let mut p = poc();
            let (mut r, script) = scripted(mode, &p);
            script.lock().unwrap().answer = Some(Answer::Rows);
            let res = block_on(r.query(&mut p, &sql));
            assert!(res.is_ok(), "{mode:?} {sql}: {res:?}");
            assert_eq!(
                script.lock().unwrap().log.len(),
                1,
                "{mode:?} {sql}: {:?}",
                script.lock().unwrap().log
            );
        }

        // EXPLAIN ANALYZE of DML stays off the new stack.
        for sql in [
            "EXPLAIN ANALYZE UPDATE sbtest1 SET k = k + 1 WHERE id = 1".to_owned(),
            "EXPLAIN ANALYZE DELETE FROM sbtest1 WHERE id = 1".to_owned(),
            "EXPLAIN ANALYZE INSERT INTO sbtest1 (id) VALUES (1)".to_owned(),
        ] {
            let mut p = poc();
            let (mut r, script) = scripted(mode, &p);
            script.lock().unwrap().answer = Some(Answer::Rows);
            let _ = block_on(r.query(&mut p, &sql));
            assert!(
                script.lock().unwrap().log.is_empty(),
                "{mode:?} {sql}: {:?}",
                script.lock().unwrap().log
            );
            assert_eq!(r.new.session().executed_stmts(), 0, "{mode:?} {sql}");
        }
    }
}

/// `tidb_cost_model_version = 1`: the cost model v1 is not ported (exception B5), and the
/// new stack's planner answers a SELECT with its boundary (`blocked-by:EXC.B`, pinned by the
/// planner test `select_with_cost_model_v1_is_the_cost_model_boundary`). The router falls
/// back to the prototype in `fallback` mode (the new session executed nothing) and returns
/// the 1235 of the boundary in `strict` mode.
#[test]
fn select_with_cost_model_v1_falls_back_to_the_prototype() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::Blocked("EXC.B"));
    assert_eq!(
        rows(&block_on(r.query(&mut p, POINT))).map(|r| r.0),
        Some(3)
    );
    assert!(p.log.iter().any(|l| l.starts_with("run")));
    assert_eq!(r.new.session().executed_stmts(), 0);

    let mut p = poc();
    let (mut s, sscript) = scripted(NewStackMode::Strict, &p);
    sscript.lock().unwrap().answer = Some(Answer::Blocked("EXC.B"));
    let e = block_on(s.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
}

/// An instance plan cache that counts its flushes.
#[derive(Default)]
struct CountingCache {
    flushes: std::sync::atomic::AtomicUsize,
}

impl tidb_sessionctx::context::InstancePlanCache for CountingCache {
    fn evict(&self) -> (String, usize) {
        (String::new(), 0)
    }
    fn size(&self) -> i64 {
        0
    }
    fn mem_usage(&self) -> i64 {
        0
    }
    fn get_limits(&self) -> (i64, i64) {
        (0, 0)
    }
    fn set_limits(&self, _: i64, _: i64) {}
    fn delete_all(&self) -> usize {
        self.flushes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        0
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// `ADMIN FLUSH <scope> PLAN_CACHE` runs on the new session in every routing mode (the plan
/// cache is the new stack's): INSTANCE clears the instance plan cache (the plan-cache
/// exception A3, decision 8), SESSION (and no scope) does nothing, GLOBAL is Go's error, and
/// with `tidb_enable_prepared_plan_cache` off it is Go's warning only, which SHOW WARNINGS
/// reads from the new session.
#[test]
fn admin_flush_plan_cache_clears_the_instance_cache() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);
        let cache = Arc::new(CountingCache::default());
        r.new
            .session_mut()
            .set_instance_plan_cache(Some(Arc::clone(&cache) as _));
        r.new.session_mut().vars_mut().enable_prepared_plan_cache = true;
        let flushes = || cache.flushes.load(std::sync::atomic::Ordering::SeqCst);

        let ok = block_on(r.query(&mut p, "ADMIN FLUSH INSTANCE PLAN_CACHE")).unwrap();
        assert_eq!(ok, Response::Ok(OkInfo::default()));
        assert_eq!(flushes(), 1);
        assert_eq!(r.last_stmt().engine, Engine::New);
        block_on(r.query(&mut p, "ADMIN FLUSH SESSION PLAN_CACHE")).unwrap();
        block_on(r.query(&mut p, "ADMIN FLUSH PLAN_CACHE")).unwrap();
        assert_eq!(flushes(), 1);
        let e = block_on(r.query(&mut p, "ADMIN FLUSH GLOBAL PLAN_CACHE")).unwrap_err();
        assert_eq!(
            (e.code, e.message.as_str()),
            (1105, "Do not support the 'admin flush global scope.'")
        );

        r.new.session_mut().vars_mut().enable_prepared_plan_cache = false;
        let ok = block_on(r.query(&mut p, "ADMIN FLUSH INSTANCE PLAN_CACHE")).unwrap();
        assert_eq!(
            ok,
            Response::Ok(OkInfo {
                warnings: 1,
                ..OkInfo::default()
            })
        );
        assert_eq!(flushes(), 1);
        let (_, rows) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
        assert_eq!(
            rows[0][2].as_deref(),
            Some("The plan cache is disable. So there no need to flush the plan cache")
        );
        assert_eq!(r.last_stmt().engine, Engine::New);
        // Nothing reached the PoC.
        assert!(!p.log.iter().any(|l| l.starts_with("run ")));
    }
}

/// Only `ADMIN FLUSH INSTANCE PLAN_CACHE` clears the instance plan cache. As in Go:
/// `SESSION` and no scope (`ast.StatementScopeSession`) clear only the session-level cache,
/// which tidb-rs does not have, so they return OK with no warning and leave the instance cache
/// alone; `GLOBAL` is Go's error `Do not support the 'admin flush global scope.'` (1105) and
/// clears nothing. Each runs in a fresh router.
#[test]
fn admin_flush_plan_cache_scopes_as_go() {
    type Want = Result<OkInfo, (u16, &'static str)>;
    let cases: [(&str, Want, usize); 4] = [
        ("ADMIN FLUSH SESSION PLAN_CACHE", Ok(OkInfo::default()), 0),
        ("ADMIN FLUSH PLAN_CACHE", Ok(OkInfo::default()), 0),
        (
            "ADMIN FLUSH GLOBAL PLAN_CACHE",
            Err((1105, "Do not support the 'admin flush global scope.'")),
            0,
        ),
        ("ADMIN FLUSH INSTANCE PLAN_CACHE", Ok(OkInfo::default()), 1),
    ];
    for (sql, want, want_flushes) in cases {
        let mut p = poc();
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        let cache = Arc::new(CountingCache::default());
        r.new
            .session_mut()
            .set_instance_plan_cache(Some(Arc::clone(&cache) as _));
        r.new.session_mut().vars_mut().enable_prepared_plan_cache = true;
        let got = block_on(r.query(&mut p, sql));
        match (&got, &want) {
            (Ok(Response::Ok(ok)), Ok(w)) => assert_eq!(ok, w, "{sql}"),
            (Err(e), Err((code, msg))) => {
                assert_eq!((e.code, e.message.as_str()), (*code, *msg), "{sql}")
            }
            _ => panic!("{sql}: {got:?}"),
        }
        assert_eq!(
            cache.flushes.load(std::sync::atomic::Ordering::SeqCst),
            want_flushes,
            "{sql}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "{sql}");
        assert!(script.lock().unwrap().log.is_empty(), "{sql}");
    }
}

#[test]
fn parse_error_wrapping_has_no_double_trailing_space() {
    let msg = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 3 column 7 near \"FROM nonexistent\" ";
    let err = log_and_wrap_parse_error(
        7,
        "",
        "OFF",
        "SELECT\n  1,\n  FROM nonexistent",
        SqlError::new(1064, msg),
    );
    let src = err.source_err.expect("source_err attached");
    let rendered = src.to_string();
    assert_eq!(rendered, format!("[parser:1064]{msg}"));
    assert!(
        !rendered.ends_with("  "),
        "must not append a second trailing space: {rendered:?}"
    );
}

#[test]
fn set_connection_id_propagates_to_new_stack_session_vars() {
    let p = poc();
    let (mut r, _) = scripted(NewStackMode::Fallback, &p);
    assert_eq!(r.new.session().vars().connection_id, 0);
    r.set_connection_id(2097158);
    assert_eq!(r.conn_id, 2097158);
    assert_eq!(r.new.session().vars().connection_id, 2097158);
}

// ---------------------------------------------------------------------------------------------
// #512: Go's prepare-time plan-cache decision for the statements the PoC prepared.

fn warning_texts(c: &crate::plan_cache::PrepareCacheability) -> Vec<String> {
    c.warnings
        .iter()
        .map(|w| format!("{}: {}", w.level, String::from_utf8_lossy(&w.err.error())))
        .collect()
}

/// A statement only the PoC prepares (e.g. a non-ported session function) gets Go's reason,
/// decided with the new session's variables; SHOW WARNINGS then goes to the PoC. A cacheable
/// one gets none.
#[test]
fn poc_prepare_takes_the_plan_cache_decision() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    r.last.engine = Engine::New;
    // `SELECT DATABASE()` is now ported on the new stack (D08.9 MISC5a); combine with a
    // permanently unported Go built-in (`nextval`, X) to exercise PoC-prepared
    // plan-cache warnings.
    block_on(r.prepare(&mut p, 1, "SELECT DATABASE(), `nextval`()")).unwrap();
    assert_eq!(
        r.owner(1),
        Some(&Owner::Poc(Reason::Ast("function not ported")))
    );
    assert!(script.lock().unwrap().log.is_empty());
    let c = &p.cacheability[&1];
    assert_eq!(c.reason, "query has 'database' is un-cacheable");
    assert_eq!(
        warning_texts(c),
        ["Warning: skip prepared plan-cache: query has 'database' is un-cacheable"]
    );
    assert_eq!(r.last.engine, Engine::Poc);
    // Cacheable (no InfoSchema here: the table checks are left out). A 0-arg unported function
    // stays gated by ast_precheck and is lowered by the PoC as cacheable.
    block_on(r.prepare(&mut p, 2, "SELECT `nextval`() FROM t")).unwrap();
    assert_eq!(
        p.cacheability[&2],
        crate::plan_cache::PrepareCacheability::default()
    );
}

/// The decision reads the new session's (synced) variables: with the prepared plan cache
/// switched off there, the reason is "plan cache is disabled".
#[test]
fn poc_prepare_uses_the_new_session_variables() {
    let mut p = poc();
    let (mut r, _script) = scripted(NewStackMode::Fallback, &p);
    r.new
        .session_mut()
        .vars_mut()
        .set_system_var("tidb_enable_prepared_plan_cache", "OFF")
        .unwrap();
    // A 0-arg unported function stays gated by ast_precheck and is lowered by the PoC.
    block_on(r.prepare(&mut p, 1, "SELECT `nextval`() FROM t")).unwrap();
    assert_eq!(p.cacheability[&1].reason, "plan cache is disabled");
}

/// Prepared on both sides: the PoC's copy gets the decision too (it answers a fallback
/// EXECUTE), and SHOW WARNINGS goes to the new session, which ran Go's PREPARE.
#[test]
fn both_prepared_statement_gets_the_decision_and_new_stack_warnings() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
    assert_eq!(
        p.cacheability[&1],
        crate::plan_cache::PrepareCacheability::default()
    );
    assert_eq!(r.last.engine, Engine::New);
    // New-stack Blocked at PREPARE: the PoC owns it and answers SHOW WARNINGS.
    script.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
    block_on(r.prepare(&mut p, 2, POINT)).unwrap();
    assert_eq!(r.last.engine, Engine::Poc);
    assert!(p.cacheability.contains_key(&2));
    // Prepared only by the new stack: no PoC copy, no decision for it.
    p.prepare_fails = true;
    script.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r.prepare(&mut p, 3, POINT)).unwrap();
    assert!(!p.cacheability.contains_key(&3));
    assert_eq!(r.last.engine, Engine::New);
}

/// With an admissible InfoSchema, the decision checks the statement's tables in the new
/// session's InfoSchema (a plain table: cacheable).
#[test]
fn poc_prepare_checks_tables_in_the_new_session_info_schema() {
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().version = Some(1);
    r.new
        .session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    // A 0-arg unported function stays gated by ast_precheck and is lowered by the PoC while
    // still exercising the InfoSchema table check on test.sbtest1.
    block_on(r.prepare(&mut p, 1, "SELECT `nextval`() FROM test.sbtest1")).unwrap();
    assert_eq!(
        r.owner(1),
        Some(&Owner::Poc(Reason::Ast("function not ported")))
    );
    assert_eq!(
        p.cacheability[&1],
        crate::plan_cache::PrepareCacheability::default()
    );
}

/// An error the router answers itself (strict mode, nothing to fall back to) clears the
/// PoC's warnings, so a SHOW WARNINGS after it does not show an older statement's.
#[test]
fn router_error_clears_the_poc_warnings() {
    let mut p = poc();
    let (mut s, sscript) = scripted(NewStackMode::Strict, &p);
    sscript.lock().unwrap().prepare = Some(Answer::Blocked("EXC.A3"));
    block_on(s.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(p.warnings_cleared, 0);
    block_on(s.execute(&mut p, 1, vec![])).unwrap_err();
    assert_eq!(p.warnings_cleared, 1);
    assert_eq!(s.last.engine, Engine::Poc);
    // A statement the PoC answered: the PoC cleared its own list, the router does not.
    // A 0-arg unported function stays gated by ast_precheck and is lowered by the PoC.
    block_on(s.prepare(&mut p, 2, "SELECT `nextval`() FROM t")).unwrap();
    block_on(s.execute(&mut p, 2, vec![])).unwrap();
    assert_eq!(p.warnings_cleared, 1);
}

#[derive(Default)]
struct OneShotFakePoc {
    inner: FakePoc,
    one_shot: tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot,
}

impl PocEngine for OneShotFakePoc {
    fn admissible_schema_version(&self) -> Option<i64> {
        self.inner.admissible_schema_version()
    }
    fn in_txn(&self) -> bool {
        self.inner.in_txn()
    }
    fn txn_write_error(&mut self, stmt: &ast::Stmt) -> Option<SqlError> {
        self.inner.txn_write_error(stmt)
    }
    fn values(&self) -> PocValues {
        self.inner.values()
    }
    fn set_applied(&self) -> usize {
        self.inner.set_applied()
    }
    fn begin_command(&mut self) {
        self.inner.begin_command()
    }
    fn start_statement(&mut self, kind: StmtType, parse: Duration) {
        self.inner.start_statement(kind, parse)
    }
    fn start_new_stack_statement(&mut self, kind: StmtType, parse: Duration) {
        self.inner.start_new_stack_statement(kind, parse)
    }
    fn start_fallback_statement(
        &mut self,
        kind: StmtType,
        parse: Duration,
        stmt_already_counted: bool,
        compile_already_recorded: bool,
    ) {
        self.inner.start_fallback_statement(
            kind,
            parse,
            stmt_already_counted,
            compile_already_recorded,
        )
    }
    fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
        Box::pin(async move {
            let res = match &lowered.stmt {
                Statement::Set(assignments) => {
                    let r = self.inner.run(lowered).await;
                    if r.is_ok() {
                        for a in assignments {
                            if let SetAssignment::SysVar {
                                name,
                                global: false,
                                value: SetValue::Literal(tidb_sql::ir::Literal::Str(v)),
                            } = a
                                && name == "tx_isolation_one_shot"
                            {
                                self.one_shot.state = tidb_sessionctx::variable::session_state::OneShotState::OneShotSet;
                                self.one_shot.value = v.clone();
                            }
                        }
                    }
                    r
                }
                Statement::Commit | Statement::Rollback => {
                    self.inner.in_txn = false;
                    Ok(Response::Ok(OkInfo::default()))
                }
                _ => self.inner.run(lowered).await,
            };
            if res.is_ok() && !self.inner.in_txn {
                match self.one_shot.state {
                    tidb_sessionctx::variable::session_state::OneShotState::OneShotSet => {
                        self.one_shot.state =
                            tidb_sessionctx::variable::session_state::OneShotState::OneShotUse;
                    }
                    tidb_sessionctx::variable::session_state::OneShotState::OneShotUse => {
                        self.one_shot.state =
                            tidb_sessionctx::variable::session_state::OneShotState::OneShotDef;
                        self.one_shot.value.clear();
                    }
                    tidb_sessionctx::variable::session_state::OneShotState::OneShotDef => {}
                }
            }
            res
        })
    }
    fn prepare(
        &mut self,
        stmt_id: u32,
        lowered: Lowered,
    ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
        self.inner.prepare(stmt_id, lowered)
    }
    fn execute(
        &mut self,
        stmt_id: u32,
        params: Vec<Param>,
    ) -> BoxFut<'_, Result<Response, SqlError>> {
        self.inner.execute(stmt_id, params)
    }
    fn close(&mut self, stmt_id: u32) {
        self.inner.close(stmt_id)
    }
    fn clear_warnings(&mut self) {
        self.inner.clear_warnings()
    }
    fn set_cacheability(&mut self, stmt_id: u32, c: crate::plan_cache::PrepareCacheability) {
        self.inner.set_cacheability(stmt_id, c)
    }
    fn isolation_one_shot(
        &self,
    ) -> Option<tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot> {
        Some(self.one_shot.clone())
    }
    fn set_isolation_one_shot(
        &mut self,
        one_shot: tidb_sessionctx::variable::session_state::TxnIsolationLevelOneShot,
    ) {
        self.one_shot = one_shot;
    }
}

/// Item 2 (#564): `tx_isolation_one_shot` syncs between PoC and NewSession: setting it on PoC
/// puts both at `OneShotUse` without diverging step 0, a new-stack autocommit statement
/// consumes `OneShotUse -> OneShotDef` on both sides, and `PREPARE` preserves `OneShotUse`.
#[test]
fn tx_isolation_one_shot_syncs_between_poc_and_new_stack() {
    use tidb_sessionctx::variable::session_state::OneShotState;

    let mut p = OneShotFakePoc {
        inner: poc(),
        ..Default::default()
    };
    let (mut r, script) = scripted(NewStackMode::Fallback, &p.inner);
    script.lock().unwrap().answer = Some(Answer::Rows);
    script.lock().unwrap().prepare = Some(Answer::Rows);

    block_on(r.query(&mut p, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")).unwrap();
    assert_eq!(r.session_condition(&p), None);
    assert_eq!(p.one_shot.state, OneShotState::OneShotUse);
    assert_eq!(p.one_shot.value, "READ-COMMITTED");
    assert_eq!(
        r.new.session().vars().state.txn_isolation_level_one_shot,
        p.one_shot
    );
    assert_eq!(get(&mut r, "tx_isolation_one_shot"), "READ-COMMITTED");
    assert_eq!(get(&mut r, "transaction_isolation"), "REPEATABLE-READ");

    // COM_STMT_PREPARE leaves OneShotUse intact on both sides (RollbackTxn, not CommitTxn).
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(p.one_shot.state, OneShotState::OneShotUse);
    assert_eq!(
        r.new
            .session()
            .vars()
            .state
            .txn_isolation_level_one_shot
            .state,
        OneShotState::OneShotUse
    );

    // An autocommit statement answered on the new stack consumes OneShotUse -> OneShotDef on both.
    script.lock().unwrap().log.clear();
    let res = block_on(r.query(&mut p, POINT)).unwrap();
    assert_eq!(rows(&Ok(res)).map(|x| x.0), Some(1));
    assert_eq!(script.lock().unwrap().log, vec!["execute"]);
    // `ADMIN FLUSH PLAN_CACHE` advances and syncs OneShotUse -> OneShotDef.
    block_on(r.query(&mut p, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")).unwrap();
    assert_eq!(p.one_shot.state, OneShotState::OneShotUse);
    block_on(r.query(&mut p, "ADMIN FLUSH PLAN_CACHE")).unwrap();
    assert_eq!(p.one_shot.state, OneShotState::OneShotDef);
    assert_eq!(p.one_shot.value, "");
    assert_eq!(
        r.new
            .session()
            .vars()
            .state
            .txn_isolation_level_one_shot
            .state,
        OneShotState::OneShotDef
    );

    // `SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED` stays fenced with 1235 on PoC
    // and routes to PoC (`Route::Poc(Reason::Kind)`).
    assert_eq!(
        r.route(
            &parse("SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED"),
            &p,
            false
        ),
        Route::Poc(Reason::Kind)
    );

    // Real NewSession roundtrip: an autocommit `SELECT 1` runs on NewSession, calls real
    // commit_txn -> set_txn_isolation_level_one_shot_state_for_next_txn, and syncs OneShotDef
    // back onto PoC.
    let mut p2 = OneShotFakePoc {
        inner: poc(),
        ..Default::default()
    };
    let mut real_r = real(NewStackMode::Strict, &p2.inner);
    block_on(real_r.query(&mut p2, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")).unwrap();
    assert_eq!(p2.one_shot.state, OneShotState::OneShotUse);
    assert_eq!(
        real_r
            .new
            .session()
            .vars()
            .state
            .txn_isolation_level_one_shot
            .state,
        OneShotState::OneShotUse
    );
    block_on(real_r.query(&mut p2, "SELECT 1")).unwrap();
    assert_eq!(p2.one_shot.state, OneShotState::OneShotDef);
    assert_eq!(p2.one_shot.value, "");
    assert_eq!(
        real_r
            .new
            .session()
            .vars()
            .state
            .txn_isolation_level_one_shot
            .state,
        OneShotState::OneShotDef
    );
}

#[test]
fn runtime_kill_oom_runaway_never_fallback_and_restore_preserves_kill() {
    use tidb_base::dbterror::exeerrors;

    let cases: &[(u16, Error)] = &[
        (
            1317,
            exeerrors::ErrQueryInterrupted.gen_with_stack_by_args(vec![]),
        ),
        (
            3024,
            exeerrors::ErrMaxExecTimeExceeded.gen_with_stack_by_args(vec![]),
        ),
        (
            8175,
            exeerrors::ErrMemoryExceedForQuery.gen_with_stack_by_args(tidb_base::go_args![1u64]),
        ),
        (
            8176,
            exeerrors::ErrMemoryExceedForInstance.gen_with_stack_by_args(tidb_base::go_args![1u64]),
        ),
        (
            8253,
            exeerrors::ErrResourceGroupQueryRunawayInterrupted
                .fast_gen_by_args(tidb_base::go_args!["runaway exceed tidb side"]),
        ),
    ];

    for (code, err) in cases {
        let mut p = poc();
        p.columns = vec![col("1")];
        let mut ns = NewSession::default();
        let captured = Arc::new(err.clone());
        let cap_cb = Arc::clone(&captured);
        struct ErrNew {
            inner: NewSession,
            err: Arc<Error>,
        }
        impl NewStack for ErrNew {
            fn session(&self) -> &Session {
                self.inner.session()
            }
            fn session_mut(&mut self) -> &mut Session {
                self.inner.session_mut()
            }
            fn info_schema_version(&self) -> Option<i64> {
                None
            }
            fn execute<'a>(
                &'a mut self,
                _stmt: ast::Stmt,
                _sql: &'a str,
            ) -> BoxFut<'a, Result<Response, Error>> {
                let err = (*self.err).clone();
                Box::pin(async move { Err(err) })
            }
            fn prepare<'a>(&'a mut self, _sql: &'a str) -> BoxFut<'a, Result<NewPrepared, Error>> {
                Box::pin(async { Err(blocked("EXC.A3", "prepare")) })
            }
            fn execute_prepared<'a>(
                &'a mut self,
                _stmt_id: u32,
                _params: &'a [Param],
                _raw: &'a RawParams,
            ) -> BoxFut<'a, Result<Response, Error>> {
                let err = (*self.err).clone();
                Box::pin(async move { Err(err) })
            }
            fn close(&mut self, stmt_id: u32) {
                self.inner.close(stmt_id);
            }
        }
        ns.session_mut()
            .vars_mut()
            .set_system_var("max_execution_time", "0")
            .unwrap();
        let mut r = Router::new(
            NewStackMode::Fallback,
            Box::new(ErrNew {
                inner: ns,
                err: cap_cb,
            }),
            &p.values,
        );
        let got = block_on(r.query(&mut p, "SELECT 1")).expect_err("must return kill/oom error");
        assert_eq!(got.code, *code, "code mismatch for {code}");
        assert_eq!(
            p.log,
            vec!["start_new Select".to_owned()],
            "kill/OOM/runaway ({code}) must NEVER fall back to PoC: {:?}",
            p.log
        );
    }

    // Legal Blocked fallback via StmtCheckpoint::restore() must preserve in-flight SqlKiller.
    let mut p = poc();
    p.columns = vec![col("1")];
    let (mut r, script) = scripted(NewStackMode::Fallback, &p);
    script.lock().unwrap().answer = Some(Answer::Blocked("D09.1"));
    r.new
        .session()
        .sql_killer()
        .send_kill_signal(tidb_memory::sqlkiller::QueryInterrupted);
    let _ = block_on(r.query(&mut p, "SELECT 1"));
    assert_eq!(
        r.new.session().sql_killer().get_kill_signal(),
        tidb_memory::sqlkiller::QueryInterrupted,
        "Blocked restore must preserve in-flight SqlKiller signal"
    );
}

#[test]
fn kill_stmt_routes_to_new_stack() {
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().answer = Some(Answer::Rows);
        let res = block_on(r.query(&mut p, "KILL QUERY 42"));
        assert!(
            res.is_ok(),
            "KILL must route to new stack in {mode:?}: {res:?}"
        );
        assert!(!script.lock().unwrap().log.is_empty());
    }
}

fn decode_encoded_rows(resp: Response) -> (Vec<ColumnDef>, Vec<Vec<Option<String>>>) {
    let Response::Encoded(rs) = resp else {
        panic!("expected Response::Encoded, got {resp:?}");
    };
    let rows = rs
        .rows
        .iter()
        .map(|row| {
            let mut r = tidb_mysql_protocol::codec::Reader::new(row);
            let mut out = Vec::with_capacity(rs.columns.len());
            for _ in 0..rs.columns.len() {
                let s = r
                    .lenenc_str()
                    .unwrap()
                    .map(|b| String::from_utf8_lossy(b).into_owned());
                out.push(s);
            }
            assert!(r.is_empty(), "trailing encoded bytes");
            out
        })
        .collect();
    (rs.columns, rows)
}

fn decode_binary_rows(resp: Response) -> (Vec<ColumnDef>, Vec<Vec<Option<String>>>) {
    let Response::Encoded(rs) = resp else {
        panic!("expected Response::Encoded, got {resp:?}");
    };
    let bitmap_len = (rs.columns.len() + 2).div_ceil(8);
    let rows = rs
        .rows
        .iter()
        .map(|row| {
            let mut r = tidb_mysql_protocol::codec::Reader::new(row);
            assert_eq!(r.u8().unwrap(), 0);
            let bitmap = r.take(bitmap_len).unwrap();
            let mut out = Vec::with_capacity(rs.columns.len());
            for (i, col) in rs.columns.iter().enumerate() {
                let bit_pos = i + 2;
                if bitmap[bit_pos / 8] & (1 << (bit_pos % 8)) != 0 {
                    out.push(None);
                    continue;
                }
                let val = match col.column_type {
                    ColumnType::LongLong => {
                        let v = r.u64().unwrap();
                        if col.is_unsigned() {
                            v.to_string()
                        } else {
                            (v as i64).to_string()
                        }
                    }
                    _ => String::from_utf8_lossy(r.lenenc_str().unwrap().unwrap()).into_owned(),
                };
                out.push(Some(val));
            }
            assert!(r.is_empty(), "trailing binary encoded bytes");
            out
        })
        .collect();
    (rs.columns, rows)
}

/// Real `NewSession` executes `SELECT @@...` and driver connect queries on the new stack
/// (both `Fallback` and `Strict`), reflects cluster `SysVarCache` + `mysql.tidb`, propagates
/// `SET` / `SET DEFAULT`, and reports Go scope/unknown/removed errors directly (`1238`,
/// `1193`, `8136`).
#[test]
fn new_stack_serves_system_variables_and_connect_queries() {
    tidb_sessionctx::variable::tidb_vars::EnableMDL
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let cache = cluster_cache(&[
        ("sql_mode", "STRICT_TRANS_TABLES"),
        ("time_zone", "+02:00"),
        ("div_precision_increment", "7"),
        ("group_concat_max_len", "4096"),
        ("max_execution_time", "1500"),
        ("tidb_enable_noop_functions", "ON"),
        ("tidb_skip_isolation_level_check", "ON"),
        ("tidb_enable_prepared_plan_cache", "ON"),
    ]);
    let tidb_table = Arc::new(parking_lot::RwLock::new(
        [("tikv_gc_life_time".to_owned(), "24h0m0s".to_owned())]
            .into_iter()
            .collect(),
    ));
    let mut p = poc();
    let mut new = NewSession::with_globals(
        None,
        None,
        None,
        Arc::clone(&cache),
        Some(Arc::clone(&tidb_table)),
    );
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());

    // Cluster global values are returned by the new stack.
    let (_, rows) = decode_encoded_rows(
        block_on(r.query(
            &mut p,
            "SELECT @@global.sql_mode, @@session.sql_mode, @@time_zone, @@div_precision_increment, \
             @@group_concat_max_len, @@max_execution_time, @@tidb_enable_noop_functions, \
             @@tidb_skip_isolation_level_check, @@tidb_enable_prepared_plan_cache, \
             @@tidb_gc_life_time, @@max_allowed_packet",
        ))
        .unwrap(),
    );
    assert_eq!(
        rows[0],
        vec![
            Some("STRICT_TRANS_TABLES".to_owned()),
            Some("STRICT_TRANS_TABLES".to_owned()),
            Some("+02:00".to_owned()),
            Some("7".to_owned()),
            Some("4096".to_owned()),
            Some("1500".to_owned()),
            Some("ON".to_owned()),
            Some("1".to_owned()),
            Some("1".to_owned()),
            Some("24h0m0s".to_owned()),
            Some((64u64 << 20).to_string()),
        ]
    );
    assert_eq!(r.last.engine, Engine::New);

    // Connect-time queries (#505) execute cleanly on the new stack.
    let (cols, rows) =
        decode_encoded_rows(block_on(r.query(&mut p, "SELECT @@version_comment LIMIT 1")).unwrap());
    assert_eq!(cols[0].name, "@@version_comment");
    assert!(!rows.is_empty());

    // Scope, unknown, and removed variable errors match Go without fallback (pinned by full tuple).
    for (sql, want) in [
        (
            "SELECT @@global.warning_count",
            (
                1238,
                "HY000",
                "Variable 'warning_count' is a SESSION variable",
            ),
        ),
        (
            "SELECT @@session.tidb_gc_life_time",
            (
                1238,
                "HY000",
                "Variable 'tidb_gc_life_time' is a GLOBAL variable",
            ),
        ),
        (
            "SELECT @@local.tidb_gc_life_time",
            (
                1238,
                "HY000",
                "Variable 'tidb_gc_life_time' is a GLOBAL variable",
            ),
        ),
        (
            "SELECT @@no_such_var",
            (1193, "HY000", "Unknown system variable 'no_such_var'"),
        ),
        (
            "SELECT @@tidb_enable_streaming",
            (
                8136,
                "HY000",
                "option 'tidb_enable_streaming' is no longer supported. Reason: streaming is no longer supported",
            ),
        ),
    ] {
        let e = block_on(r.query(&mut p, sql)).unwrap_err();
        assert_eq!((e.code, e.state, e.message.as_str()), want, "{sql}: {e:?}");
    }

    // Session SET updates NewSession so subsequent `SELECT @@...` sees session values and
    // `SET ... = DEFAULT` returns to cluster global values.
    block_on(r.query(
        &mut p,
        "SET div_precision_increment = 9, max_execution_time = 2500, \
         transaction_isolation = 'SERIALIZABLE', time_zone = '+08:00', sql_mode = '', \
         tidb_enable_prepared_plan_cache = OFF",
    ))
    .unwrap();
    let (_, rows) = decode_encoded_rows(
        block_on(r.query(
            &mut p,
            "SELECT @@div_precision_increment, @@max_execution_time, @@transaction_isolation, \
             @@tx_isolation, @@time_zone, @@session.sql_mode, @@global.sql_mode, \
             @@tidb_enable_prepared_plan_cache",
        ))
        .unwrap(),
    );
    assert_eq!(
        rows[0],
        vec![
            Some("9".to_owned()),
            Some("2500".to_owned()),
            Some("SERIALIZABLE".to_owned()),
            Some("SERIALIZABLE".to_owned()),
            Some("+08:00".to_owned()),
            Some(String::new()),
            Some("STRICT_TRANS_TABLES".to_owned()),
            Some("0".to_owned()),
        ]
    );
    block_on(r.query(&mut p, "SET sql_mode = DEFAULT, time_zone = DEFAULT")).unwrap();
    let (_, rows) =
        decode_encoded_rows(block_on(r.query(&mut p, "SELECT @@sql_mode, @@time_zone")).unwrap());
    assert_eq!(
        rows[0],
        vec![
            Some("STRICT_TRANS_TABLES".to_owned()),
            Some("+02:00".to_owned())
        ]
    );

    // `tidb_enable_window_function` is wired into router and PREPARE ParseOptions.
    block_on(r.query(&mut p, "SET tidb_enable_window_function = OFF")).unwrap();
    let (cols, rows) = decode_encoded_rows(block_on(r.query(&mut p, "SELECT 1 AS rank")).unwrap());
    assert_eq!(cols[0].name, "rank");
    assert_eq!(rows[0], vec![Some("1".to_owned())]);
    assert_eq!(r.last.engine, Engine::New);
    assert_eq!(
        block_on(r.query(&mut p, "SELECT ROW_NUMBER() OVER ()"))
            .unwrap_err()
            .code,
        1064
    );
    block_on(r.prepare(&mut p, 10, "SELECT 1 AS rank")).unwrap();
    block_on(r.query(&mut p, "SET tidb_enable_window_function = ON")).unwrap();
    assert_eq!(
        block_on(r.query(&mut p, "SELECT 1 AS rank"))
            .unwrap_err()
            .code,
        1064
    );

    // PREPARE + EXECUTE of `SELECT @@max_allowed_packet` runs on the new stack.
    block_on(r.prepare(&mut p, 1, "SELECT @@max_allowed_packet, @@sql_mode")).unwrap();
    let (_, rows) = decode_binary_rows(block_on(r.execute(&mut p, 1, vec![])).unwrap());
    assert_eq!(
        rows[0],
        vec![
            Some((64u64 << 20).to_string()),
            Some("STRICT_TRANS_TABLES".to_owned())
        ]
    );
    assert_eq!(r.last.engine, Engine::New);
}

/// Issuing `SET x = DEFAULT` (or `SET CHARACTER SET`) while `SysVarCache` is still unbuilt must
/// not leave `x` or its alias stuck in `self.diverged` or `pending_defaults` once globals finish loading.
#[test]
fn set_default_before_globals_loaded_resolves_without_divergence() {
    let mut p = poc();
    let unbuilt = Arc::new(tidb_systable::sysvar_cache::SysVarCache::new());
    let (mut r, _script) = scripted_over(NewStackMode::Fallback, &p, Arc::clone(&unbuilt));
    assert_eq!(r.session_condition(&p), Some("global variables not loaded"));
    block_on(r.query(
        &mut p,
        "SET sql_mode = DEFAULT, CHARACTER SET utf8mb4, tx_isolation = DEFAULT, \
         transaction_isolation = 'READ-COMMITTED'",
    ))
    .unwrap();
    assert!(r.diverged.is_empty(), "{:?}", r.diverged);
    assert!(
        !r.pending_defaults.contains_key("tx_isolation")
            && !r.pending_defaults.contains_key("transaction_isolation"),
        "{:?}",
        r.pending_defaults
    );
    unbuilt
        .rebuild(None, &mut || {
            Ok([
                ("sql_mode".to_owned(), "STRICT_TRANS_TABLES".to_owned()),
                ("tx_isolation".to_owned(), "REPEATABLE-READ".to_owned()),
                (
                    "transaction_isolation".to_owned(),
                    "REPEATABLE-READ".to_owned(),
                ),
            ]
            .into_iter()
            .collect())
        })
        .unwrap();
    r.ensure_globals();
    assert_eq!(r.session_condition(&p), None);
    assert_eq!(get(&mut r, "sql_mode"), "STRICT_TRANS_TABLES");
    assert_eq!(get(&mut r, "tx_isolation"), "READ-COMMITTED");
    assert_eq!(get(&mut r, "transaction_isolation"), "READ-COMMITTED");
}

/// Session-only `timestamp` (`!sv.has_global_scope()`) syncs through `SET @@timestamp` and
/// resolves `SET @@timestamp = DEFAULT` to `"0"` even before global variables are loaded,
/// without leaving `timestamp` in `diverged` or `pending_defaults`.
#[test]
fn set_timestamp_default_before_globals_loaded_uses_session_default() {
    let mut p = poc();
    let unbuilt = Arc::new(tidb_systable::sysvar_cache::SysVarCache::new());
    let (mut r, _script) = scripted_over(NewStackMode::Fallback, &p, Arc::clone(&unbuilt));
    assert_eq!(r.session_condition(&p), Some("global variables not loaded"));
    block_on(r.query(&mut p, "SET timestamp = 1700000000")).unwrap();
    assert!(r.diverged.is_empty(), "{:?}", r.diverged);
    assert_eq!(get(&mut r, "timestamp"), "1700000000");

    block_on(r.query(&mut p, "SET timestamp = DEFAULT")).unwrap();
    assert!(r.diverged.is_empty(), "{:?}", r.diverged);
    assert!(
        !r.pending_defaults.contains_key("timestamp"),
        "{:?}",
        r.pending_defaults
    );
    // `SET timestamp = DEFAULT` resets `timestamp` to `"0"` (live wall clock), so reading
    // `@@timestamp` returns the current Unix time rather than the pinned `1700000000`.
    let live: f64 = get(&mut r, "timestamp").parse().expect("numeric timestamp");
    assert!(live > 1_700_000_000.0, "expected live clock, got {live}");
}

/// A parse error (`1064`, `1115`, `1273`) appends to the previous statement context without
/// resetting `ROW_COUNT()`, active `Engine` (for `SHOW WARNINGS`), or accumulated warnings.
#[test]
fn parse_error_preserves_last_stmt_and_appends_error() {
    tidb_sessionctx::variable::tidb_vars::EnableMDL
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let cache = compiled_defaults_cache();
    let mut p = poc();
    p.show_warnings_enabled = true;
    let mut new = NewSession::with_globals(None, None, None, Arc::clone(&cache), None);
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());

    // 1. After SELECT 1 (Engine::New, ROW_COUNT() == -1), parse errors preserve -1, accumulate
    // warnings/errors, and SHOW WARNINGS resets ROW_COUNT() to 0 while keeping counts.
    let _ = block_on(r.query(&mut p, "SELECT 1")).unwrap();
    assert_eq!(r.last.engine, Engine::New);
    assert_eq!(r.last.affected_rows, -1);

    let err = block_on(r.query(&mut p, "SELEKT 1")).unwrap_err();
    assert_eq!(err.code, 1064);
    assert_eq!(r.last.engine, Engine::New);
    assert_eq!(r.last.affected_rows, -1);
    assert_eq!((r.last.warning_count, r.last.error_count), (1, 1));

    // Semantic parse error (1115) also preserves previous statement context and accumulates.
    let err = block_on(r.query(&mut p, "SET NAMES nosuch")).unwrap_err();
    assert_eq!(err.code, 1115);
    assert_eq!(r.last.affected_rows, -1);
    assert_eq!((r.last.warning_count, r.last.error_count), (2, 2));

    let (_, rows) = decode_encoded_rows(
        block_on(r.query(&mut p, "SELECT @@warning_count, @@error_count")).unwrap(),
    );
    assert_eq!(rows[0], vec![Some("2".to_owned()), Some("2".to_owned())]);
    assert_eq!(r.new.session().vars().stmt_ctx().prev_affected_rows, -1);

    // SHOW WARNINGS after parse error keeps counts and resets ROW_COUNT() to 0.
    let _ = block_on(r.query(&mut p, "SELECT 1")).unwrap();
    let _ = block_on(r.query(&mut p, "SELEKT 1b")).unwrap_err();
    let resp = block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap();
    let Response::Encoded(ref enc) = resp else {
        panic!("expected Encoded for SHOW WARNINGS, got {resp:?}");
    };
    assert_eq!(enc.warnings, 0);
    let (_, w_rows) = decode_encoded_rows(resp);
    assert_eq!(w_rows.len(), 1);
    assert_eq!(w_rows[0][0].as_deref(), Some("Error"));
    assert_eq!(w_rows[0][1].as_deref(), Some("1064"));
    assert_eq!(r.last.engine, Engine::New);
    assert_eq!(r.last.affected_rows, 0);
    let (_, rows) = decode_encoded_rows(
        block_on(r.query(&mut p, "SELECT @@warning_count, @@error_count")).unwrap(),
    );
    assert_eq!(rows[0], vec![Some("1".to_owned()), Some("1".to_owned())]);
    assert_eq!(r.new.session().vars().stmt_ctx().prev_affected_rows, 0);

    // 2. Existing warning + parse error appends instead of replacing.
    let _ = block_on(r.query(&mut p, "SELECT 1/0")).unwrap();
    let _ = block_on(r.query(&mut p, "SELEKT 2")).unwrap_err();
    let (_, w_rows) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
    assert_eq!(w_rows.len(), 2, "{w_rows:?}");
    assert_eq!(w_rows[0][0].as_deref(), Some("Warning"));
    assert_eq!(w_rows[0][1].as_deref(), Some("1365"));
    assert_eq!(w_rows[1][0].as_deref(), Some("Error"));
    assert_eq!(w_rows[1][1].as_deref(), Some("1064"));

    // 3. After a PoC non-SELECT statement (affected_rows == 0), parse error stays on Engine::Poc,
    // keeps affected_rows == 0, appends Error 1064 to PoC warnings, and propagates across to New
    // when SHOW WARNINGS runs on Engine::New (#1627 R1-S2).
    // (D12.12: a session SET runs on the PoC only inside its transaction.)
    p.in_txn = true;
    block_on(r.query(&mut p, "SET NAMES utf8mb4")).unwrap();
    p.in_txn = false;
    assert_eq!(r.last.engine, Engine::Poc);
    assert_eq!(r.last.affected_rows, 0);
    let _ = block_on(r.query(&mut p, "SELEKT 3")).unwrap_err();
    assert_eq!(r.last.engine, Engine::Poc);
    assert_eq!(r.last.affected_rows, 0);
    assert_eq!((r.last.warning_count, r.last.error_count), (1, 1));
    let resp = block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap();
    let Response::Encoded(ref enc) = resp else {
        panic!("expected Encoded for SHOW WARNINGS after PoC parse error, got {resp:?}");
    };
    assert_eq!(enc.warnings, 0);
    let (_, w_rows) = decode_encoded_rows(resp);
    assert_eq!(w_rows.len(), 1);
    assert_eq!(w_rows[0][0].as_deref(), Some("Error"));
    assert_eq!(w_rows[0][1].as_deref(), Some("1064"));
    assert_eq!((r.last.warning_count, r.last.error_count), (1, 1));

    let (_, rows) = decode_encoded_rows(
        block_on(r.query(&mut p, "SELECT @@warning_count, @@error_count")).unwrap(),
    );
    assert_eq!(rows[0], vec![Some("1".to_owned()), Some("1".to_owned())]);
    assert_eq!(r.new.session().vars().stmt_ctx().prev_affected_rows, 0);

    // 4. After a PoC SELECT statement (affected_rows == -1, e.g. unported function), parse error
    // preserves -1 across to NewSession. (`ROW_COUNT()` is now ported in D08.9 MISC5a.)
    let _ = block_on(r.query(&mut p, "SELECT `nextval`()")).unwrap();
    assert_eq!(r.last.engine, Engine::Poc);
    assert_eq!(r.last.affected_rows, -1);
    let _ = block_on(r.query(&mut p, "SELEKT 4")).unwrap_err();
    assert_eq!(r.last.engine, Engine::Poc);
    assert_eq!(r.last.affected_rows, -1);
    assert_eq!((r.last.warning_count, r.last.error_count), (1, 1));
    let (_, rows) = decode_encoded_rows(
        block_on(r.query(&mut p, "SELECT @@warning_count, @@error_count")).unwrap(),
    );
    assert_eq!(rows[0], vec![Some("1".to_owned()), Some("1".to_owned())]);
    assert_eq!(r.new.session().vars().stmt_ctx().prev_affected_rows, -1);
}

#[test]
fn router_refuses_all_entry_points_with_1105_when_upgrade_guard_refused() {
    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);
    let guard = Arc::new(tidb_domain::UpgradeGuard::new());
    r.set_upgrade_guard(Some(Arc::clone(&guard)));

    // Healthy state admits queries and prepared statements.
    assert!(block_on(r.query(&mut p, "SELECT 1")).is_ok());
    block_on(r.prepare(&mut p, 1, "SELECT 1")).unwrap();

    // Activate L2 node refusal: query, streaming query, prepare, and execute MUST return 1105.
    let _ = guard.trigger_diff_refusal(250, 42);
    let q_err = block_on(r.query(&mut p, "SELECT 1")).unwrap_err();
    assert_eq!(q_err.code, 1105, "{q_err:?}");
    assert!(q_err.message.contains("unknown schema diff type 250"));

    let p_err = block_on(r.prepare(&mut p, 2, "SELECT 1")).unwrap_err();
    assert_eq!(p_err.code, 1105, "{p_err:?}");

    let e_err = block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
    assert_eq!(e_err.code, 1105, "{e_err:?}");

    let stream_stmt = tidb_server::driver::QueryStmt::from_utf8(
        Box::new(parse("SELECT 1")),
        "SELECT 1".to_owned(),
    );
    match block_on(r.try_query_streaming(&mut p, stream_stmt, None, Duration::ZERO, Duration::ZERO))
    {
        crate::router::StreamingOutcome::Error(err) => {
            assert_eq!(tidb_base::terror::to_sql_error(&err).code, 1105);
        }
        _ => panic!("expected StreamingOutcome::Error"),
    }

    // Clear refusal -> admission resumes immediately for query & prepared execute.
    guard.clear_diff_refusal();
    assert!(block_on(r.query(&mut p, "SELECT 1")).is_ok());
    assert!(block_on(r.execute(&mut p, 1, vec![])).is_ok());
}

#[test]
fn router_surfaces_l3_1105_on_incompatible_table_while_allowing_other_tables() {
    tidb_sessionctx::variable::tidb_vars::EnableMDL
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let cache = compiled_defaults_cache();
    let mut p = poc();

    let data = tidb_infoschema::new_data();
    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(tidb_model::ColumnInfo {
            id,
            name: tidb_parser::model::CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: tidb_parser::types::FieldType::new(tp),
            state: tidb_model::StatePublic,
            ..Default::default()
        })
    };
    let good = tidb_model::TableInfo {
        id: 110,
        dbid: 2,
        name: tidb_parser::model::CIStr::new("sbtest1"),
        columns: Some(vec![
            col(1, "id", tidb_base::mysql::TypeLonglong),
            col(2, "c", tidb_base::mysql::TypeString),
        ]),
        pk_is_handle: true,
        state: tidb_model::StatePublic,
        version: 5,
        max_column_id: 2,
        ..Default::default()
    };
    let bad = tidb_model::TableInfo {
        id: 111,
        dbid: 2,
        name: tidb_parser::model::CIStr::new("bad_v6"),
        columns: Some(vec![col(1, "id", tidb_base::mysql::TypeLonglong)]),
        state: tidb_model::StatePublic,
        version: 6,
        max_column_id: 1,
        ..Default::default()
    };
    let mut db = tidb_model::DBInfo {
        id: 2,
        name: tidb_parser::model::CIStr::new("test"),
        state: tidb_model::StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(good), Arc::new(bad)]);
    let mut b = tidb_infoschema::new_builder(None, None, Arc::clone(&data));
    b.set_refuse_unknown_actions(true);
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    let mut new = NewSession::with_globals(None, None, None, Arc::clone(&cache), None);
    new.session_mut().set_domain_info_schema(is);
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());
    block_on(r.query(&mut p, "USE test")).unwrap();

    // Query against isolated bad_v6 returns 1105 (NOT 1146 Table doesn't exist!).
    let err = block_on(r.query(&mut p, "SELECT id FROM test.bad_v6 WHERE id = 1")).unwrap_err();
    assert_eq!(err.code, 1105, "{err:?}");
    assert!(err.message.contains("bad_v6"));

    // Prepare against isolated bad_v6 ALSO returns 1105.
    let err_prep =
        block_on(r.prepare(&mut p, 7, "SELECT id FROM test.bad_v6 WHERE id = 1")).unwrap_err();
    assert_eq!(err_prep.code, 1105, "{err_prep:?}");

    // Non-table queries and good tables continue serving normally.
    assert!(block_on(r.query(&mut p, "SELECT 42")).is_ok());
}

#[test]
fn prepare_with_uninitialized_schema_uses_schema_uninitialized_reason() {
    struct UninitSchemaNew(NewSession);
    impl NewStack for UninitSchemaNew {
        fn session(&self) -> &tidb_session::Session {
            self.0.session()
        }
        fn session_mut(&mut self) -> &mut tidb_session::Session {
            self.0.session_mut()
        }
        fn info_schema_version(&self) -> Option<i64> {
            self.0.info_schema_version()
        }
        fn refresh_info_schema(&mut self) {
            self.0.refresh_info_schema();
        }
        fn can_prepare(&self) -> bool {
            false
        }
        fn execute<'a>(
            &'a mut self,
            stmt: tidb_parser::ast::Stmt,
            sql: &'a str,
        ) -> BoxFut<'a, Result<Response, tidb_base::Error>> {
            self.0.execute(stmt, sql)
        }
        fn prepare<'a>(
            &'a mut self,
            sql: &'a str,
        ) -> BoxFut<'a, Result<NewPrepared, tidb_base::Error>> {
            self.0.prepare(sql)
        }
        fn execute_prepared<'a>(
            &'a mut self,
            stmt_id: u32,
            params: &'a [Param],
            raw: &'a RawParams,
        ) -> BoxFut<'a, Result<Response, tidb_base::Error>> {
            self.0.execute_prepared(stmt_id, params, raw)
        }
        fn close(&mut self, stmt_id: u32) {
            self.0.close(stmt_id);
        }
    }

    super::trace::enable();
    let conn = 7_000_991;
    let mut p = poc();
    let mut r = Router::new(
        NewStackMode::Fallback,
        Box::new(UninitSchemaNew(NewSession::with_globals(
            None,
            None,
            None,
            compiled_defaults_cache(),
            None,
        ))),
        &p.values(),
    );
    r.set_connection_id(conn);
    block_on(r.prepare(&mut p, 1, POINT)).unwrap();
    assert_eq!(Reason::SchemaUninitialized.label(), "schema_uninitialized");
    assert_eq!(r.owner(1), Some(&Owner::Poc(Reason::SchemaUninitialized)));

    let res = block_on(r.execute(&mut p, 1, vec![]));
    assert_eq!(rows(&res).map(|x| x.0), Some(3));
    let last = super::trace::get(conn);
    assert_eq!(
        (last.engine, last.reason.as_str()),
        (Engine::Poc.label(), "schema_uninitialized")
    );
}

/// VS2-04a: single-table non-DISTINCT aggregates, GROUP BY, and HAVING route to the new stack
/// in both `fallback` and `strict` modes (text `COM_QUERY` and prepared `COM_STMT_PREPARE` /
/// `COM_STMT_EXECUTE` with instance plan cache).
#[test]
fn vs2_04a_aggregates_route_and_execute_on_new_stack_text_and_prepared() {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // InfoSchema with `test.sbtest1 (id INT PRIMARY KEY, k INT, c CHAR(120))`.
    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: 110,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            col(1, "id", tidb_base::mysql::TypeLong),
            col(2, "k", tidb_base::mysql::TypeLong),
            col(3, "c", tidb_base::mysql::TypeString),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 3,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let sbtest_is = Arc::new(block_on(b.build(1)));

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        tidb_sessionctx::variable::tidb_vars::EnableMDL
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut()
            .set_domain_info_schema(Arc::clone(&sbtest_is));
        let cache = Arc::new(
            tidb_planner::core::plan_cache_instance::new_instance_plan_cache(90 << 20, 100 << 20),
        );
        new.session_mut().set_instance_plan_cache(Some(cache as _));
        new.session_mut().vars_mut().enable_prepared_plan_cache = true;
        let mut r = Router::new(mode, Box::new(new), &p.values());

        // 1. Text COM_QUERY execution of single-table aggregates & GROUP BY/HAVING on sbtest1
        //    routes to and executes on NewStack (never falling back to PoC).
        p.log.clear();
        for sql in [
            "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 1 AND 100",
            "SELECT COUNT(*), MIN(k), MAX(k), AVG(k) FROM sbtest1",
            "SELECT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > 10 ORDER BY k",
        ] {
            let res = rt.block_on(r.query(&mut p, sql));
            assert!(
                matches!(res, Ok(Response::Encoded(_))),
                "mode={mode:?} text {sql}: {res:?}"
            );
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?} text {sql}");
        }
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: PoC must not execute VS2-04a aggregates: {:?}",
            p.log
        );

        // 2. PREPARE + EXECUTE with instance plan cache hits on sbtest1 aggregates & GROUP BY/HAVING.
        let int_param = |n: i64| Param {
            ty: ColumnType::LongLong,
            unsigned: false,
            value: Value::Int(n),
        };
        let prep_cases = [
            (
                1,
                "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?",
                false,
                false,
            ),
            (
                2,
                "SELECT COUNT(*), MIN(k), MAX(k), AVG(k) FROM sbtest1",
                false,
                true,
            ),
            (
                3,
                "SELECT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > ? ORDER BY k",
                true,
                true,
            ),
        ];
        for (stmt_id, sql, poc_fails, expect_new_only) in prep_cases {
            p.prepare_fails = poc_fails;
            let info = rt
                .block_on(r.prepare(&mut p, stmt_id, sql))
                .unwrap_or_else(|e| panic!("mode={mode:?} PREPARE {sql}: {e:?}"));
            assert!(!info.columns.is_empty(), "mode={mode:?} {sql}");
            if expect_new_only {
                assert!(
                    matches!(r.owner(stmt_id), Some(Owner::New { .. })),
                    "mode={mode:?} {sql} owner={:?}",
                    r.owner(stmt_id)
                );
            } else {
                assert!(
                    matches!(r.owner(stmt_id), Some(Owner::Both { .. })),
                    "mode={mode:?} {sql} owner={:?}",
                    r.owner(stmt_id)
                );
            }
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?} {sql}");
        }
        p.prepare_fails = false;

        // Execute stmt 1 (`SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?`): miss then cache hit.
        for (expect_hit, lo, hi) in [(false, 1i64, 100i64), (true, 2i64, 50i64)] {
            let mut vals = Vec::with_capacity(16);
            vals.extend_from_slice(&lo.to_le_bytes());
            vals.extend_from_slice(&hi.to_le_bytes());
            r.set_execute_raw_params(RawParams {
                null_bitmap: vec![0],
                param_types: vec![
                    tidb_base::mysql::TypeLonglong,
                    0,
                    tidb_base::mysql::TypeLonglong,
                    0,
                ],
                param_values: vals,
                bound: vec![None, None],
            });
            let exec_res = rt.block_on(r.execute(&mut p, 1, vec![int_param(lo), int_param(hi)]));
            assert!(
                matches!(exec_res, Ok(Response::Encoded(_))),
                "mode={mode:?}: stmt 1 ({lo}, {hi}): {exec_res:?}"
            );
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?}");
            assert_eq!(
                r.new.session().vars().found_in_plan_cache,
                expect_hit,
                "mode={mode:?}: stmt 1 plan cache hit={expect_hit}"
            );
        }

        // Execute stmt 3 (`SELECT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > ? ORDER BY k`):
        // miss then cache hit.
        for (expect_hit, val) in [(false, 10i64), (true, 20i64)] {
            r.set_execute_raw_params(RawParams {
                null_bitmap: vec![0],
                param_types: vec![tidb_base::mysql::TypeLonglong, 0],
                param_values: val.to_le_bytes().to_vec(),
                bound: vec![None],
            });
            let exec_res = rt.block_on(r.execute(&mut p, 3, vec![int_param(val)]));
            assert!(
                matches!(exec_res, Ok(Response::Encoded(_))),
                "mode={mode:?}: stmt 3 ({val}): {exec_res:?}"
            );
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?}");
            assert_eq!(
                r.new.session().vars().found_in_plan_cache,
                expect_hit,
                "mode={mode:?}: stmt 3 plan cache hit={expect_hit}"
            );
        }
    }
}

/// VS2-04b: all 5 sysbench `oltp_read_only` SELECT shapes — including `SELECT DISTINCT c FROM
/// sbtest1 WHERE id BETWEEN ... ORDER BY c` — plus additional single-table `SELECT DISTINCT`
/// shapes (`ORDER BY`, `LIMIT`, `GROUP BY`, `HAVING`, tableless) route to `Engine::New` /
/// `Owner::Both` / `Owner::New` and execute cleanly in BOTH `Fallback` and `Strict` modes
/// (text `COM_QUERY` and prepared `COM_STMT_PREPARE`/`COM_STMT_EXECUTE` with instance plan cache
/// hits) with zero PoC fallback.
#[test]
fn vs2_04b_all_sysbench_select_shapes_and_distinct_route_and_execute_on_new_stack() {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // InfoSchema with `test.sbtest1 (id INT PRIMARY KEY, k INT, c CHAR(120), pad CHAR(60))`.
    let col = |id: i64, name: &str, tp: u8| {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset: (id - 1) as isize,
            field_type: FieldType::new(tp),
            state: StatePublic,
            ..Default::default()
        })
    };
    let t = TableInfo {
        id: 110,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![
            col(1, "id", tidb_base::mysql::TypeLong),
            col(2, "k", tidb_base::mysql::TypeLong),
            col(3, "c", tidb_base::mysql::TypeString),
            col(4, "pad", tidb_base::mysql::TypeString),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 4,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let sbtest_is = Arc::new(block_on(b.build(1)));

    let int_param = |n: i64| Param {
        ty: ColumnType::LongLong,
        unsigned: false,
        value: Value::Int(n),
    };
    let raw_i64s = |vals: &[i64]| {
        let mut param_types = Vec::with_capacity(vals.len() * 2);
        let mut param_values = Vec::with_capacity(vals.len() * 8);
        for &v in vals {
            param_types.push(tidb_base::mysql::TypeLonglong);
            param_types.push(0);
            param_values.extend_from_slice(&v.to_le_bytes());
        }
        RawParams {
            null_bitmap: vec![0; vals.len().div_ceil(8)],
            param_types,
            param_values,
            bound: vec![None; vals.len()],
        }
    };

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        tidb_sessionctx::variable::tidb_vars::EnableMDL
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut()
            .set_domain_info_schema(Arc::clone(&sbtest_is));
        let cache = Arc::new(
            tidb_planner::core::plan_cache_instance::new_instance_plan_cache(90 << 20, 100 << 20),
        );
        new.session_mut().set_instance_plan_cache(Some(cache as _));
        new.session_mut().vars_mut().enable_prepared_plan_cache = true;
        let mut r = Router::new(mode, Box::new(new), &p.values());

        // 1. Text COM_QUERY execution of ALL 5 sysbench `oltp_read_only` SELECT shapes plus
        //    extra single-table DISTINCT shapes — all execute on NewStack with zero PoC fallback.
        p.log.clear();
        for sql in [
            // All 5 sysbench oltp_read_only SELECT shapes:
            "SELECT c FROM sbtest1 WHERE id = 1",
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100",
            "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN 1 AND 100",
            "SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c",
            "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c",
            // Additional single-table DISTINCT shapes:
            "SELECT DISTINCT k FROM sbtest1",
            "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c LIMIT 10",
            "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c LIMIT 5 OFFSET 2",
            "SELECT DISTINCT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > 10 ORDER BY k",
            "SELECT DISTINCT 1",
        ] {
            let res = rt.block_on(r.query(&mut p, sql));
            assert!(
                matches!(res, Ok(Response::Encoded(_))),
                "mode={mode:?} text {sql}: {res:?}"
            );
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?} text {sql}");
        }
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: PoC must not run any sysbench/DISTINCT SELECT: {:?}",
            p.log
        );

        // 2. ONLY_FULL_GROUP_BY error on `SELECT DISTINCT c FROM sbtest1 ORDER BY k` returns
        //    Go's 3065 error directly from NewStack without falling back to PoC.
        let err = rt
            .block_on(r.query(&mut p, "SELECT DISTINCT c FROM sbtest1 ORDER BY k"))
            .expect_err("ORDER BY non-selected col in DISTINCT must return 3065");
        assert_eq!(
            err.code, 3065,
            "mode={mode:?}: expected Go 3065, got {err:?}"
        );
        assert_eq!(r.last.engine, Engine::New, "mode={mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: Go 3065 must not fall back to PoC: {:?}",
            p.log
        );

        // 3. PREPARE + EXECUTE (miss -> plan cache hit) for ALL 5 sysbench `oltp_read_only`
        //    SELECT shapes (`Owner::Both`) plus `Owner::New` shapes (`SELECT DISTINCT k`,
        //    `SELECT DISTINCT ... GROUP BY ... HAVING`).
        let sysbench_prepared: &[(u32, &str, Vec<i64>, Vec<i64>)] = &[
            (1, "SELECT c FROM sbtest1 WHERE id = ?", vec![1], vec![2]),
            (
                2,
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?",
                vec![1, 100],
                vec![5, 50],
            ),
            (
                3,
                "SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?",
                vec![1, 100],
                vec![5, 50],
            ),
            (
                4,
                "SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
                vec![1, 100],
                vec![5, 50],
            ),
            (
                5,
                "SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c",
                vec![1, 100],
                vec![5, 50],
            ),
            (6, "SELECT DISTINCT k FROM sbtest1", vec![], vec![]),
        ];

        for (stmt_id, sql, params1, params2) in sysbench_prepared {
            p.prepare_fails = false;
            let info = rt
                .block_on(r.prepare(&mut p, *stmt_id, sql))
                .unwrap_or_else(|e| panic!("mode={mode:?} PREPARE {sql}: {e:?}"));
            assert!(!info.columns.is_empty(), "mode={mode:?} {sql}");
            assert!(
                matches!(r.owner(*stmt_id), Some(Owner::Both { .. })),
                "mode={mode:?} {sql} owner={:?}",
                r.owner(*stmt_id)
            );
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?} {sql}");

            for (expect_hit, vals) in [(false, params1), (true, params2)] {
                r.set_execute_raw_params(raw_i64s(vals));
                let exec_params: Vec<Param> = vals.iter().map(|&v| int_param(v)).collect();
                let exec_res = rt.block_on(r.execute(&mut p, *stmt_id, exec_params));
                assert!(
                    matches!(exec_res, Ok(Response::Encoded(_))),
                    "mode={mode:?} EXECUTE {sql} ({vals:?}): {exec_res:?}"
                );
                assert_eq!(r.last.engine, Engine::New, "mode={mode:?} {sql}");
                assert_eq!(
                    r.new.session().vars().found_in_plan_cache,
                    expect_hit,
                    "mode={mode:?} {sql} plan cache hit={expect_hit}"
                );
            }
        }

        // 4. `Owner::New` for DISTINCT when PoC cannot lower/prepare (e.g. `HAVING`, or PoC
        //    prepare fails).
        for (stmt_id, sql, poc_fails, params1, params2) in [
            (
                7u32,
                "SELECT DISTINCT k FROM sbtest1 WHERE id BETWEEN ? AND ?",
                true,
                vec![1i64, 10],
                vec![2i64, 20],
            ),
            (
                8u32,
                "SELECT DISTINCT k, SUM(id) FROM sbtest1 GROUP BY k HAVING SUM(id) > ? ORDER BY k",
                false,
                vec![10i64],
                vec![20i64],
            ),
        ] {
            p.prepare_fails = poc_fails;
            let info = rt
                .block_on(r.prepare(&mut p, stmt_id, sql))
                .unwrap_or_else(|e| panic!("mode={mode:?} PREPARE {sql}: {e:?}"));
            assert!(!info.columns.is_empty(), "mode={mode:?} {sql}");
            assert!(
                matches!(r.owner(stmt_id), Some(Owner::New { .. })),
                "mode={mode:?} {sql} owner={:?}",
                r.owner(stmt_id)
            );
            assert_eq!(r.last.engine, Engine::New, "mode={mode:?} {sql}");

            for (expect_hit, vals) in [(false, &params1), (true, &params2)] {
                r.set_execute_raw_params(raw_i64s(vals));
                let exec_params: Vec<Param> = vals.iter().map(|&v| int_param(v)).collect();
                let exec_res = rt.block_on(r.execute(&mut p, stmt_id, exec_params));
                assert!(
                    matches!(exec_res, Ok(Response::Encoded(_))),
                    "mode={mode:?} EXECUTE {sql} ({vals:?}): {exec_res:?}"
                );
                assert_eq!(r.last.engine, Engine::New, "mode={mode:?} {sql}");
                assert_eq!(
                    r.new.session().vars().found_in_plan_cache,
                    expect_hit,
                    "mode={mode:?} {sql} plan cache hit={expect_hit}"
                );
            }
        }
        p.prepare_fails = false;

        assert!(
            !p.log.iter().any(|l| l.starts_with("execute")),
            "mode={mode:?}: PoC must never execute any VS2-04b prepared query: {:?}",
            p.log
        );
    }
}

/// VS2-04a / issue #605: `SET @@tidb_mem_quota_query = 1` followed by a `GROUP BY` aggregate
/// routes to the new stack and returns Go's `8175` (`ErrMemoryExceedForQuery`) cleanly without
/// panicking or falling back to the PoC (in both `fallback` and `strict` modes).
#[test]
fn vs2_04a_issue_605_group_by_mem_quota_query_returns_8175_without_fallback() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);

        rt.block_on(r.query(&mut p, "SET @@tidb_mem_quota_query = 1"))
            .unwrap();
        // Go TiDB clamps positive tidb_mem_quota_query < 128 to 128 with a truncation warning.
        assert_eq!(r.new.session().vars().mem_quota_query, 128);

        p.log.clear();
        let err = rt
            .block_on(r.query(&mut p, "SELECT 1 AS a, SUM(2) AS b GROUP BY a"))
            .expect_err("GROUP BY with tidb_mem_quota_query = 1 must fail with 8175");
        assert_eq!(
            err.code, 8175,
            "mode={mode:?}: expected Go 8175 OOM error, got {err:?}"
        );
        assert_eq!(
            r.last.engine,
            Engine::New,
            "mode={mode:?}: 8175 OOM must stay on new stack"
        );
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: 8175 OOM must never fall back to PoC: {:?}",
            p.log
        );

        // Restoring the quota allows subsequent GROUP BY queries to succeed on the new stack.
        rt.block_on(r.query(&mut p, "SET @@tidb_mem_quota_query = 1073741824"))
            .unwrap();
        let ok = rt.block_on(r.query(&mut p, "SELECT 1 AS a, SUM(2) AS b GROUP BY a"));
        assert!(
            matches!(ok, Ok(Response::Encoded(_))),
            "mode={mode:?}: query after restoring quota failed: {ok:?}"
        );
        assert_eq!(r.last.engine, Engine::New, "mode={mode:?}");
    }
}

/// #685 / #612 (I1): `--new-stack=strict` skips `Session::checkpoint()` in `try_new_core`
/// while cleaning up runtime state via `abort_unopened_attempt()` if a statement hits a
/// `blocked-by` boundary before executor open, leaving the session idle and trackers detached
/// for subsequent statements. Meanwhile `--new-stack=fallback` still takes and restores the
/// full checkpoint snapshot on `Blocked`.
#[test]
fn i1_strict_mode_skips_checkpoint_and_stays_clean_after_blocked() {
    // 1. Strict mode: Blocked attempt leaves session idle, detaches trackers, cleans txn_ctx,
    //    and allows subsequent valid statements to run on the new stack without NotIdle.
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Strict, &p);

    // Warm up with a successful new-stack query.
    script.lock().unwrap().answer = Some(Answer::Rows);
    let ok = block_on(r.query(&mut p, "SELECT 1"));
    assert!(ok.is_ok(), "initial strict query failed: {ok:?}");
    assert_eq!(r.last.engine, Engine::New);

    // Directly verify `abort_unopened_attempt` clears `ServerStatusInTrans`, `txn_ctx`,
    // and detaches attached `mem_tracker`/`disk_tracker` without wiping `SqlKiller`.
    {
        let sess = r.new.session_mut();
        sess.vars_mut().stmt_ctx_mut().init_mem_tracker(1, -1);
        sess.vars_mut().stmt_ctx_mut().init_disk_tracker(1, -1);
        let mt = sess.vars().stmt_ctx().mem_tracker.clone().unwrap();
        let dt = sess.vars().stmt_ctx().disk_tracker.clone().unwrap();
        mt.attach_to(&sess.vars().mem_root).unwrap();
        dt.attach_to(&sess.vars().disk_root).unwrap();
        sess.vars_mut()
            .set_status_flag(tidb_base::mysql::ServerStatusInTrans, true);
        sess.vars_mut().state.txn_ctx.start_ts = 777;
        assert!(!sess.is_idle());
        sess.abort_unopened_attempt();
        assert!(sess.is_idle());
        assert_eq!(sess.vars().state.txn_ctx.start_ts, 0);
        assert!(sess.vars().mem_root.get_children_for_test().is_empty());
        assert!(sess.vars().disk_root.get_children_for_test().is_empty());
    }

    // Now simulate a blocked attempt through `Router::query` in strict mode (no checkpoint taken).
    script.lock().unwrap().answer = Some(Answer::Blocked("D09.3"));
    let err = block_on(r.query(&mut p, "SELECT 1")).expect_err("strict blocked must return 1235");
    assert_eq!(err.code, 1235);
    assert!(
        r.new.session().is_idle(),
        "strict blocked attempt must leave session idle via abort_unopened_attempt"
    );
    assert_eq!(
        r.new.session().vars().state.txn_ctx.start_ts,
        0,
        "strict blocked attempt must clean txn_ctx"
    );
    assert!(
        r.new
            .session()
            .vars()
            .mem_root
            .get_children_for_test()
            .is_empty(),
        "strict blocked attempt must detach statement mem_tracker"
    );
    assert!(
        r.new
            .session()
            .vars()
            .disk_root
            .get_children_for_test()
            .is_empty(),
        "strict blocked attempt must detach statement disk_tracker"
    );

    // Subsequent valid query must succeed on Engine::New (no NotIdle bug).
    script.lock().unwrap().answer = Some(Answer::Rows);
    let ok2 = block_on(r.query(&mut p, "SELECT 1"));
    assert!(
        ok2.is_ok(),
        "subsequent strict query after Blocked must succeed: {ok2:?}"
    );
    assert_eq!(r.last.engine, Engine::New);

    // 2. Fallback mode: Blocked still takes and restores the full checkpoint snapshot so none
    //    of `write_statement_state`'s mutations leak into the new session after falling back.
    let mut p_fb = poc();
    let (mut r_fb, script_fb) = scripted(NewStackMode::Fallback, &p_fb);
    script_fb.lock().unwrap().answer = Some(Answer::Blocked("D09.3"));
    let res_fb = block_on(r_fb.query(&mut p_fb, "SELECT 1"));
    assert!(res_fb.is_ok(), "fallback blocked must fall back to PoC");
    assert_eq!(r_fb.last.engine, Engine::Poc);
    let fb_vars = r_fb.new.session().vars();
    assert!(
        fb_vars.stmt_ctx().get_warnings().is_empty(),
        "fallback restore must discard new-stack warnings"
    );
    assert!(
        fb_vars.stmt_ctx().get_extra_warnings().is_empty(),
        "fallback restore must discard new-stack extra warnings"
    );
    assert!(!fb_vars.found_in_plan_cache);
    assert!(!fb_vars.found_in_binding);
    assert_eq!(fb_vars.last_query_info.start_ts, 0);
    assert_eq!(fb_vars.state.txn_ctx.start_ts, 0);
    assert_eq!(
        fb_vars.last_found_rows, p_fb.rows as u64,
        "last_found_rows must come from PoC (3), not leaked new-stack state (5)"
    );
}

/// VS2-09: end-to-end router coverage for explicit read-only transactions (`BEGIN`,
/// `START TRANSACTION [READ ONLY]`, `COMMIT`, `ROLLBACK`) over both text (`COM_QUERY`) and
/// prepared (`COM_STMT_PREPARE` / `COM_STMT_EXECUTE`) paths, `autocommit=0` lazy activation +
/// `SET autocommit = 1` implicit commit, persistent `StartTsGuard` in `MinStartTsTracker` across
/// explicit/autocommit=0/RC/disconnect, no silent fallback to PoC inside an active new-stack txn
/// (both `Fallback` and `Strict` modes), 1792 writes & locking reads, deferred `COM_STMT_CLOSE`,
/// `StmtType` metrics for prepared `BEGIN`/`COMMIT`/`ROLLBACK`, and `SERVER_STATUS_IN_TRANS`.
#[test]
fn vs2_09_router_explicit_ro_txn_prepared_guards_and_no_fallback_in_txn() {
    use tidb_base::mysql::ServerStatusInTrans;
    use tidb_domain::MinStartTsTracker;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let raw_i64s = |vals: &[i64]| -> RawParams {
        let mut param_types = Vec::with_capacity(vals.len() * 2);
        let mut param_values = Vec::with_capacity(vals.len() * 8);
        for &v in vals {
            param_types.push(ColumnType::LongLong as u8);
            param_types.push(0);
            param_values.extend_from_slice(&v.to_le_bytes());
        }
        RawParams {
            null_bitmap: vec![0; vals.len().div_ceil(8)],
            param_types,
            param_values,
            bound: vec![None; vals.len()],
        }
    };
    let int_param = |n: i64| Param {
        ty: ColumnType::LongLong,
        unsigned: false,
        value: Value::Int(n),
    };

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let tracker = MinStartTsTracker::new();
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.set_min_start_ts_tracker(Some(Arc::clone(&tracker)));
        new.session_mut()
            .set_domain_info_schema(sbtest_info_schema());
        new.session_mut().vars_mut().current_db = "test".to_owned();
        new.session_mut().vars_mut().txn_mode = "PESSIMISTIC".to_owned();
        p.values.current_db = Some("test".to_owned());
        let mut r = Router::new(mode, Box::new(new), &p.values());
        r.use_db(&p);

        // 1. Prepare BEGIN, COMMIT, ROLLBACK, a supported SELECT, and an Owner::Poc SELECT
        //    BEFORE opening the transaction.
        let begin_info = rt.block_on(r.prepare(&mut p, 10, "BEGIN")).unwrap();
        let commit_info = rt.block_on(r.prepare(&mut p, 11, "COMMIT")).unwrap();
        let rollback_info = rt.block_on(r.prepare(&mut p, 12, "ROLLBACK")).unwrap();
        let sel_info = rt
            .block_on(r.prepare(&mut p, 13, "SELECT c FROM sbtest1 WHERE id = ?"))
            .unwrap();
        let poc_only_info = rt
            .block_on(r.prepare(&mut p, 14, "SELECT `nextval`() FROM sbtest1"))
            .unwrap();
        assert!(begin_info.columns.is_empty());
        assert!(commit_info.columns.is_empty());
        assert!(rollback_info.columns.is_empty());
        assert_eq!(sel_info.columns.len(), 1);
        assert!(matches!(
            r.owner(10),
            Some(Owner::Both { .. } | Owner::New { .. })
        ));
        assert!(matches!(
            r.owner(11),
            Some(Owner::Both { .. } | Owner::New { .. })
        ));
        assert!(matches!(
            r.owner(12),
            Some(Owner::Both { .. } | Owner::New { .. })
        ));
        assert!(matches!(r.owner(14), Some(Owner::Poc(_))));
        let _ = poc_only_info;
        assert_eq!(tracker.active_count(), 0);

        // 2. Execute prepared BEGIN -> new stack activates txn, SERVER_STATUS_IN_TRANS flips 0 -> 1,
        //    StartTsGuard persists in MinStartTsTracker, and metric stmt_type is StmtType::Begin.
        p.log.clear();
        let resp = rt.block_on(r.execute(&mut p, 10, vec![])).unwrap();
        assert!(matches!(resp, Response::Ok(_)), "mode={mode:?}: {resp:?}");
        assert_eq!(r.last.engine, Engine::New);
        assert_eq!(
            p.log
                .iter()
                .filter(|l| l.starts_with("start"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["start_new Begin"],
            "expected StmtType::Begin on new stack once, log={:?}",
            p.log
        );
        assert!(r.new.session().vars().in_txn());
        assert_ne!(r.new.session().vars().status() & ServerStatusInTrans, 0);
        let txn_start_ts = r.new.session().vars().state.txn_ctx.start_ts;
        assert!(txn_start_ts > 0);
        assert_eq!(
            tracker.active_count(),
            1,
            "StartTsGuard must persist after BEGIN"
        );

        // 3. Execute prepared SELECT inside the active txn -> stays on new stack, same start_ts,
        //    StartTsGuard stays held, MDL tracks table, no NotIdle error!
        p.log.clear();
        r.set_execute_raw_params(raw_i64s(&[1]));
        let sel_resp = rt
            .block_on(r.execute(&mut p, 13, vec![int_param(1)]))
            .unwrap();
        assert!(matches!(sel_resp, Response::Encoded(_)));
        assert_eq!(r.last.engine, Engine::New);
        assert_eq!(
            p.log
                .iter()
                .filter(|l| l.starts_with("start"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["start_new Select"],
            "expected StmtType::Select on new stack once, log={:?}",
            p.log
        );
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);
        assert_eq!(tracker.active_count(), 1);

        // 4. Deferred COM_STMT_CLOSE inside active txn: stmt 13 stays executable until COMMIT.
        r.close(&mut p, 13);
        assert!(
            r.owner(13).is_some(),
            "closed stmt must stay registered until txn ends"
        );
        r.set_execute_raw_params(raw_i64s(&[1]));
        assert!(
            rt.block_on(r.execute(&mut p, 13, vec![int_param(1)]))
                .is_ok()
        );

        // 5. Active txn allows preparing a supported SELECT (is_idle split -> no NotIdle).
        let in_txn_prep = rt
            .block_on(r.prepare(&mut p, 15, "SELECT id FROM sbtest1 WHERE id = ?"))
            .unwrap();
        assert_eq!(in_txn_prep.columns.len(), 1);
        assert!(r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);

        // 6. NEVER silently fall back to PoC inside an active new-stack txn (Fallback & Strict):
        //    - Unsupported COM_QUERY (derived table with a subquery `@var :=`) -> 1235, PoC never runs, txn stays intact!
        //    - Unsupported COM_STMT_PREPARE (derived table with a subquery `@var :=`) -> 1235, PoC never prepares, txn stays intact!
        //    - COM_STMT_EXECUTE of Owner::Poc stmt 14 -> 1235, PoC never executes, txn stays intact!
        p.log.clear();
        let e_q = rt
            .block_on(r.query(
                &mut p,
                "SELECT a.id FROM (SELECT (SELECT @a := 1) AS id FROM sbtest1) a",
            ))
            .unwrap_err();
        assert_eq!(e_q.code, 1235, "mode={mode:?}: {e_q:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: PoC must not run unsupported query inside new-stack txn: {:?}",
            p.log
        );
        assert!(r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);
        assert_eq!(tracker.active_count(), 1);

        let e_p = rt
            .block_on(r.prepare(
                &mut p,
                16,
                "SELECT a.id FROM (SELECT (SELECT @a := 1) AS id FROM sbtest1) a",
            ))
            .unwrap_err();
        assert_eq!(e_p.code, 1235, "mode={mode:?}: {e_p:?}");
        assert!(r.owner(16).is_none());
        assert!(r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);

        let e_exec_poc = rt.block_on(r.execute(&mut p, 14, vec![])).unwrap_err();
        assert_eq!(e_exec_poc.code, 1235, "mode={mode:?}: {e_exec_poc:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("execute")),
            "mode={mode:?}: PoC must not execute Owner::Poc inside new-stack txn: {:?}",
            p.log
        );
        assert!(r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);

        // 7. Writes and locking reads inside new-stack txn return 1792 (SQLSTATE 25006)
        //    without ending or corrupting the active txn.
        for bad_sql in [
            "INSERT INTO sbtest1 VALUES (1, 1, 'a', 'b')",
            "UPDATE sbtest1 SET k = 2 WHERE id = 1",
            "DELETE FROM sbtest1 WHERE id = 1",
            "SELECT c FROM sbtest1 WHERE id = 1 FOR UPDATE",
            "SELECT c FROM sbtest1 WHERE id = 1 LOCK IN SHARE MODE",
        ] {
            let e = rt.block_on(r.query(&mut p, bad_sql)).unwrap_err();
            assert_eq!(
                (e.code, e.state),
                (1792, "25006"),
                "mode={mode:?} {bad_sql}"
            );
            assert!(r.new.session().vars().in_txn());
            assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);
        }
        // Inside an active new-stack read-only txn, COM_STMT_PREPARE of DML and locking reads
        // succeeds (matching Go v8.5.8, #978), and COM_STMT_EXECUTE returns 1792 (SQLSTATE 25006)
        // without ending or corrupting the active transaction.
        let prep_ins = rt
            .block_on(r.prepare(&mut p, 17, "INSERT INTO sbtest1 VALUES (?, ?, ?, ?)"))
            .unwrap();
        assert_eq!(prep_ins.param_count, 4);
        assert!(prep_ins.columns.is_empty());
        assert!(r.new.session().vars().in_txn());
        r.set_execute_raw_params(raw_i64s(&[1, 1, 2, 3]));
        let e_exec_ins = rt
            .block_on(r.execute(
                &mut p,
                17,
                vec![int_param(1), int_param(1), int_param(2), int_param(3)],
            ))
            .unwrap_err();
        assert_eq!((e_exec_ins.code, e_exec_ins.state), (1792, "25006"));
        assert!(r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);

        let prep_lock = rt
            .block_on(r.prepare(
                &mut p,
                18,
                "SELECT id, c FROM sbtest1 WHERE id = ? FOR UPDATE",
            ))
            .unwrap();
        assert_eq!(prep_lock.param_count, 1);
        assert_eq!(prep_lock.columns.len(), 2);
        r.set_execute_raw_params(raw_i64s(&[1]));
        let e_exec_lock = rt
            .block_on(r.execute(&mut p, 18, vec![int_param(1)]))
            .unwrap_err();
        assert_eq!((e_exec_lock.code, e_exec_lock.state), (1792, "25006"));
        assert!(r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, txn_start_ts);

        // 8. Execute prepared COMMIT -> SERVER_STATUS_IN_TRANS flips 1 -> 0, StartTsGuard drops,
        //    deferred closed stmt 13 is cleaned up, and metric stmt_type is StmtType::Commit.
        p.log.clear();
        let commit_resp = rt.block_on(r.execute(&mut p, 11, vec![])).unwrap();
        assert!(matches!(commit_resp, Response::Ok(_)));
        assert_eq!(
            p.log
                .iter()
                .filter(|l| l.starts_with("start"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["start_new Commit"],
            "expected StmtType::Commit on new stack once, log={:?}",
            p.log
        );
        assert!(!r.new.session().vars().in_txn());
        assert_eq!(r.new.session().vars().status() & ServerStatusInTrans, 0);
        assert_eq!(
            tracker.active_count(),
            0,
            "StartTsGuard must be released on COMMIT"
        );
        assert!(
            r.owner(13).is_none(),
            "deferred COM_STMT_CLOSE must be cleaned up after prepared COMMIT"
        );

        // 9. Prepared BEGIN + prepared ROLLBACK releases StartTsGuard & records StmtType::Rollback.
        rt.block_on(r.execute(&mut p, 10, vec![])).unwrap();
        assert_eq!(tracker.active_count(), 1);
        p.log.clear();
        rt.block_on(r.execute(&mut p, 12, vec![])).unwrap();
        assert_eq!(
            p.log
                .iter()
                .filter(|l| l.starts_with("start"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["start_new Rollback"],
            "expected StmtType::Rollback on new stack once, log={:?}",
            p.log
        );
        assert!(!r.new.session().vars().in_txn());
        assert_eq!(tracker.active_count(), 0);

        // 10. autocommit=0 lazy activation + SET autocommit = 1 implicit commit + StartTsGuard.
        rt.block_on(r.query(&mut p, "SET autocommit = 0")).unwrap();
        assert!(!r.new.session().vars().is_autocommit());
        assert!(!r.new.session().vars().in_txn());
        assert_eq!(tracker.active_count(), 0);

        // SELECT 1 stays lazy.
        rt.block_on(r.query(&mut p, "SELECT 1")).unwrap();
        assert!(!r.new.session().vars().in_txn());
        assert_eq!(tracker.active_count(), 0);

        // Table read activates lazy txn on the new stack & retains StartTsGuard.
        rt.block_on(r.query(&mut p, "SELECT c FROM sbtest1 WHERE id = 1"))
            .unwrap();
        assert!(r.new.session().vars().in_txn());
        assert_eq!(tracker.active_count(), 1);

        // SET autocommit = 1 implicitly commits the new-stack txn and releases StartTsGuard!
        rt.block_on(r.query(&mut p, "SET autocommit = 1")).unwrap();
        assert!(r.new.session().vars().is_autocommit());
        assert!(!r.new.session().vars().in_txn());
        assert_eq!(tracker.active_count(), 0);

        // 11. Pessimistic RC keeps O(1) StartTsGuard (pruning per-statement guards) &
        //     dropping the Router/NewSession releases the active txn's StartTsGuard.
        rt.block_on(r.query(&mut p, "SET transaction_isolation = 'READ-COMMITTED'"))
            .unwrap();
        rt.block_on(r.query(&mut p, "BEGIN")).unwrap();
        assert_eq!(tracker.active_count(), 1);
        let rc_txn_ts = r.new.session().vars().state.txn_ctx.start_ts;
        for _ in 0..3 {
            rt.block_on(r.query(&mut p, "SELECT c FROM sbtest1 WHERE id = 1"))
                .unwrap();
            assert_eq!(
                tracker.active_count(),
                1,
                "RC per-statement guards must be pruned on statement exit"
            );
            assert_eq!(r.new.session().vars().state.txn_ctx.start_ts, rc_txn_ts);
        }
        drop(r);
        assert_eq!(
            tracker.active_count(),
            0,
            "dropping NewSession on disconnect must release StartTsGuard"
        );
    }
}

/// VS2-09: under default `--schema-sync-engine=domain`, `Domain` reloads `v = V+1` via
/// `SchemaDiff` slightly ahead of legacy `poc-domain`'s full scan (`pv = V`) during rapid
/// concurrent DDLs. While `vars.in_txn() == true` on the new stack (where PoC fallback is
/// forbidden), `Router::schema_check` must NOT divert or `1235`-reject statements (`COM_QUERY`,
/// `COM_STMT_PREPARE`, `COM_STMT_EXECUTE`, `COMMIT`) due to `Reason::SchemaVersion`, while
/// continuing to gate on `Reason::SchemaVersion` outside transactions and `Reason::SchemaLease`
/// if `poc.admissible_schema_version()` becomes `None`.
#[test]
fn vs2_09_active_new_txn_survives_poc_schema_version_lag() {
    use tidb_base::mysql::ServerStatusInTrans;

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().version = Some(1);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        script.lock().unwrap().answer = Some(Answer::Rows);
        p.schema_version = Some(1);

        // Prepare a SELECT while versions match (`Owner::Both`).
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        assert!(matches!(r.owner(1), Some(Owner::Both { .. })));

        // Both autocommit and active new-stack transactions keep Route::New when both sides
        // have positive initialized schema versions (#1612), while uninitialized version 0 still
        // reports Reason::SchemaVersion.
        script.lock().unwrap().version = Some(0);
        assert_eq!(
            r.route(&parse(POINT), &p, false),
            Route::Poc(Reason::SchemaVersion),
            "mode={mode:?}: uninitialized v=0 must still report Reason::SchemaVersion"
        );
        script.lock().unwrap().version = Some(2);
        assert_eq!(
            r.route(&parse(POINT), &p, false),
            Route::New,
            "mode={mode:?}: autocommit with positive v=2 and pv=1 must stay Route::New (#1612)"
        );

        // Enter an active new-stack explicit transaction (`vars.in_txn() == true`).
        r.new
            .session_mut()
            .vars_mut()
            .set_status_flag(ServerStatusInTrans, true);
        assert!(r.new.session().vars().in_txn());

        // Inside the active new-stack txn, Domain leading PoC (v=2 vs pv=1) MUST stay Route::New
        // across COM_QUERY, COM_STMT_PREPARE, COM_STMT_EXECUTE, and COMMIT — zero fallback/1235!
        assert_eq!(
            r.route(&parse(POINT), &p, false),
            Route::New,
            "mode={mode:?}: active new-stack txn must not suffer Reason::SchemaVersion"
        );
        assert_eq!(r.route(&parse("COMMIT"), &p, false), Route::New);

        let q = block_on(r.query(&mut p, POINT));
        assert!(q.is_ok(), "mode={mode:?}: text SELECT in txn failed: {q:?}");
        assert_eq!(r.last.engine, Engine::New, "mode={mode:?}");

        let prep2 = block_on(r.prepare(&mut p, 2, POINT));
        assert!(
            prep2.is_ok(),
            "mode={mode:?}: PREPARE in txn during PoC lag failed: {prep2:?}"
        );
        assert!(matches!(r.owner(2), Some(Owner::Both { .. })));

        let exec1 = block_on(r.execute(&mut p, 1, vec![]));
        assert!(
            exec1.is_ok(),
            "mode={mode:?}: EXECUTE in txn during PoC lag failed: {exec1:?}"
        );
        assert_eq!(r.last.engine, Engine::New, "mode={mode:?}");

        // Loss of admissible schema lease (`None`) still reports `Reason::SchemaLease` for reads,
        // while plain COMMIT / ROLLBACK still route to `Route::New` so an open new-stack txn can
        // always release MDL and `StartTsGuard` (`[MUST-2]`).
        p.schema_version = None;
        assert_eq!(
            r.route(&parse(POINT), &p, false),
            Route::Poc(Reason::SchemaLease),
            "mode={mode:?}: missing admissible lease must still be Reason::SchemaLease for SELECT"
        );
        assert_eq!(
            r.route(&parse("COMMIT"), &p, false),
            Route::New,
            "mode={mode:?}: COMMIT must bypass Reason::SchemaLease while new-stack txn is active"
        );
        assert_eq!(
            r.route(&parse("ROLLBACK"), &p, false),
            Route::New,
            "mode={mode:?}: ROLLBACK must bypass Reason::SchemaLease while new-stack txn is active"
        );
    }
}

/// `[MUST-2]` + `[SHOULD-2]` (`M5b`):
/// 1. Inside an active new-stack txn, both text and prepared `COMMIT` / `ROLLBACK` bypass
///    `Reason::SchemaLease` and `self.diverged` (except under `COM_SHADOW_EXEC`), and a cursor
///    flag on a rejected `COM_STMT_EXECUTE` is cleared so subsequent statements are not trapped.
/// 2. In `NewStackMode::Fallback`, an active new-stack txn hitting `NotRun::Blocked` on either
///    `Route::New` (`COM_QUERY`) or `Owner::Both` (`COM_STMT_EXECUTE`) returns `1235` with
///    `poc_runs == 0` and keeps the transaction intact (never falls back to PoC, killing `M5b`).
#[test]
fn vs2_09_in_txn_commit_rollback_bypass_step0_and_fallback_blocked_never_runs_poc() {
    use tidb_base::mysql::ServerStatusInTrans;

    // Part 1: COMMIT / ROLLBACK escape under schema lease loss & diverged var + cursor cleanup.
    let mut p = poc();
    let (mut r, script) = scripted(NewStackMode::Strict, &p);
    script.lock().unwrap().version = Some(1);
    script.lock().unwrap().prepare = Some(Answer::Rows);
    script.lock().unwrap().answer = Some(Answer::Rows);
    p.schema_version = Some(1);

    block_on(r.prepare(&mut p, 10, "COMMIT")).unwrap();
    block_on(r.prepare(&mut p, 11, "ROLLBACK")).unwrap();
    assert!(matches!(r.owner(10), Some(Owner::Both { .. })));
    assert!(matches!(r.owner(11), Some(Owner::Both { .. })));

    r.new
        .session_mut()
        .vars_mut()
        .set_status_flag(ServerStatusInTrans, true);
    p.schema_version = None;
    r.diverged.insert("unknown_var".to_owned());

    // Text COMMIT & ROLLBACK bypass step-0 guards when in_txn.
    assert_eq!(r.route(&parse("COMMIT"), &p, false), Route::New);
    assert_eq!(r.route(&parse("ROLLBACK"), &p, false), Route::New);
    block_on(r.query(&mut p, "COMMIT")).unwrap();
    assert_eq!(r.last.engine, Engine::New);
    block_on(r.query(&mut p, "ROLLBACK")).unwrap();
    assert_eq!(r.last.engine, Engine::New);

    // Prepared COMMIT & ROLLBACK also bypass step-0 guards when in_txn.
    block_on(r.execute(&mut p, 10, vec![])).unwrap();
    assert_eq!(r.last.engine, Engine::New);
    block_on(r.execute(&mut p, 11, vec![])).unwrap();
    assert_eq!(r.last.engine, Engine::New);

    // A rejected cursor EXECUTE on an unknown/PoC/Both stmt clears `self.cursor`.
    r.diverged.clear();
    p.schema_version = Some(1);
    r.set_execute_flags(tidb_mysql_protocol::constants::cursor_type::READ_ONLY);
    let _ = block_on(r.execute(&mut p, 10, vec![]));
    assert_eq!(
        r.session_condition(&p),
        None,
        "self.cursor must be cleared after execute_inner_core returns"
    );

    // Part 2 (`[SHOULD-2]` / `M5b`): In `NewStackMode::Fallback`, `NotRun::Blocked` on `Route::New`
    // and `Owner::Both` inside an active new-stack txn returns 1235 with `poc_runs == 0`.
    let mut p2 = poc();
    let (mut r2, script2) = scripted(NewStackMode::Fallback, &p2);
    script2.lock().unwrap().prepare = Some(Answer::Rows);
    block_on(r2.prepare(&mut p2, 1, POINT)).unwrap();
    assert!(matches!(r2.owner(1), Some(Owner::Both { .. })));

    r2.new
        .session_mut()
        .vars_mut()
        .set_status_flag(ServerStatusInTrans, true);
    script2.lock().unwrap().answer = Some(Answer::Blocked("D99"));
    p2.log.clear();

    let err_q = block_on(r2.query(&mut p2, POINT)).unwrap_err();
    assert_eq!(
        err_q.code, 1235,
        "Fallback in-txn query Blocked must return 1235"
    );
    assert!(
        !p2.log.iter().any(|l| l.starts_with("run ")),
        "Fallback in-txn query Blocked must never fall back to PoC: {:?}",
        p2.log
    );
    assert!(
        r2.new.session().vars().in_txn(),
        "Fallback in-txn query Blocked must keep active txn intact"
    );

    p2.log.clear();
    let err_e = block_on(r2.execute(&mut p2, 1, vec![])).unwrap_err();
    assert_eq!(
        err_e.code, 1235,
        "Fallback in-txn prepared EXECUTE Blocked must return 1235"
    );
    assert!(
        !p2.log.iter().any(|l| l.starts_with("execute ")),
        "Fallback in-txn prepared EXECUTE Blocked must never fall back to PoC: {:?}",
        p2.log
    );
    assert!(
        r2.new.session().vars().in_txn(),
        "Fallback in-txn prepared EXECUTE Blocked must keep active txn intact"
    );
}

/// A binary-protocol PREPARE of `IN (?, ?)`: the PoC lowering rejects `IN` (`ir.rs`, frozen),
/// and the new stack prepares it now that the IN function class is ported, so the statement
/// is the new stack's alone (`Owner::New`) and its EXECUTE runs there; no change to the PoC is
/// needed for the prepared IN path.
#[test]
fn prepared_in_list_is_owned_by_the_new_stack() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);

    block_on(r.prepare(&mut p, 1, "SELECT c FROM sbtest1 WHERE id IN (?, ?)")).unwrap();
    assert!(matches!(r.owner(1), Some(Owner::New { .. })));

    let info = block_on(r.prepare(&mut p, 2, "SELECT ? IN (1, 2)")).unwrap();
    assert!(matches!(r.owner(2), Some(Owner::New { .. })));
    assert_eq!(info.columns[0].column_type, ColumnType::LongLong);
    r.set_execute_raw_params(RawParams {
        null_bitmap: vec![0],
        param_types: vec![tidb_base::mysql::TypeLonglong, 0],
        param_values: 2i64.to_le_bytes().to_vec(),
        bound: vec![None],
    });
    let Ok(Response::Encoded(rs)) = block_on(r.execute(
        &mut p,
        2,
        vec![Param {
            ty: ColumnType::LongLong,
            unsigned: false,
            value: Value::Int(2),
        }],
    )) else {
        panic!("expected new-stack encoded execute result");
    };
    // One binary-protocol row: header 0x00, the NULL bitmap, the BIGINT 1.
    assert_eq!(rs.rows, vec![vec![0, 0, 1, 0, 0, 0, 0, 0, 0, 0]]);
}

/// `USE <db>` executes on the new stack (`SimpleExec::execute_use`) and syncs `current_db`
/// and `collation_database` back to the PoC so subsequent PoC fallbacks and `COM_FIELD_LIST`
/// observe the switched database.
#[test]
fn new_stack_use_syncs_db_and_collation_to_poc() {
    let mut p = poc();
    let cache = compiled_defaults_cache();
    let data = tidb_infoschema::new_data();
    let db_test = tidb_model::DBInfo {
        id: 1,
        name: tidb_parser::model::CIStr::new("test"),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: tidb_model::StatePublic,
        ..Default::default()
    };
    let db_other = tidb_model::DBInfo {
        id: 2,
        name: tidb_parser::model::CIStr::new("other"),
        charset: "latin1".into(),
        collate: "latin1_bin".into(),
        state: tidb_model::StatePublic,
        ..Default::default()
    };
    let mut b = tidb_infoschema::new_builder(None, None, Arc::clone(&data));
    block_on(b.init_with_db_infos(vec![db_test, db_other], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    let mut new = NewSession::with_globals(None, None, None, cache, None);
    new.session_mut().set_domain_info_schema(is);
    let mut r = Router::new(NewStackMode::Fallback, Box::new(new), &p.values());

    block_on(r.query(&mut p, "USE other")).unwrap();
    assert!(
        !p.log.iter().any(|l| l == "run use"),
        "USE must run on the new stack, not PoC: {:?}",
        p.log
    );
    assert_eq!(r.new.session().current_db(), "other");
    assert!(r.new.session().vars().current_db_changed);
    assert_eq!(get(&mut r, "collation_database"), "latin1_bin");
    assert_eq!(get(&mut r, "character_set_database"), "latin1");
    assert_eq!(p.values.current_db.as_deref(), Some("other"));
    assert_eq!(p.values.collation_database.as_deref(), Some("latin1_bin"));

    // Repeating USE on the same DB clears `current_db_changed`.
    block_on(r.query(&mut p, "USE other")).unwrap();
    assert!(!r.new.session().vars().current_db_changed);

    // Prepared `USE <db>` (`COM_STMT_PREPARE` + `COM_STMT_EXECUTE`) also executes on the new
    // stack and mirrors `current_db` / `collation_database` back to PoC (both `Owner::Both`
    // and `Owner::New`).
    let err_empty = block_on(r.prepare(&mut p, 1, "USE ``")).unwrap_err();
    assert_eq!(err_empty.code, tidb_base::errno::ErrNoDB, "{err_empty:?}");

    block_on(r.prepare(&mut p, 2, "USE test")).unwrap();
    assert!(matches!(r.owner(2), Some(Owner::Both { .. })));
    block_on(r.execute(&mut p, 2, vec![])).unwrap();
    assert!(
        !p.log.iter().any(|l| l.starts_with("execute ")),
        "prepared USE (Owner::Both) must run on the new stack, not PoC: {:?}",
        p.log
    );
    assert_eq!(r.new.session().current_db(), "test");
    assert!(r.new.session().vars().current_db_changed);
    assert_eq!(p.values.current_db.as_deref(), Some("test"));
    assert_eq!(p.values.collation_database.as_deref(), Some("utf8mb4_bin"));

    p.prepare_fails = true;
    block_on(r.prepare(&mut p, 3, "USE other")).unwrap();
    assert!(matches!(r.owner(3), Some(Owner::New { .. })));
    block_on(r.execute(&mut p, 3, vec![])).unwrap();
    assert!(
        !p.log.iter().any(|l| l.starts_with("execute ")),
        "prepared USE (Owner::New) must run on the new stack, not PoC: {:?}",
        p.log
    );
    assert_eq!(r.new.session().current_db(), "other");
    assert!(r.new.session().vars().current_db_changed);
    assert_eq!(p.values.current_db.as_deref(), Some("other"));
    assert_eq!(p.values.collation_database.as_deref(), Some("latin1_bin"));
}

/// SHOW1A + SHOW1B (`specs/D12.12-show/spec.md`):
/// - `SHOW CREATE {TABLE, VIEW, SEQUENCE, DATABASE}` execute on the new stack in `Strict` and `Fallback`,
///   returning widened wire `ColumnDef.column_length` (> 20) without invoking PoC.
/// - `SHOW WARNINGS` runs on the new stack in `Strict` mode.
/// - Unported `SHOW ENGINES` returns `1235` (`blocked-by:D12.12`) in `Strict` mode, restores
///   `StmtCheckpoint` (`state_snapshot()` unchanged) and falls back to PoC in `Fallback` mode,
///   and never touches the new stack in `Off` mode.
#[test]
fn show_spine_routing_strict_fallback_and_checkpoint() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    use tidb_base::mysql::{
        AutoIncrementFlag, NotNullFlag, PriKeyFlag, TypeLong, TypeLonglong, TypeTimestamp,
        TypeVarchar,
    };
    use tidb_infoschema::autoid::new_allocators_from_tbl_info;
    use tidb_infoschema::infoschema_v2::TableItem;
    use tidb_infoschema::tables::table_from_meta;
    use tidb_model::{
        AnyValue, ColumnInfo, DBInfo, SequenceInfo, StatePublic, TableCacheStatusDisable,
        TableInfo, TableInfoVersion5, ViewInfo,
    };
    use tidb_parser::auth::UserIdentity;
    use tidb_parser::model::{AlgorithmUndefined, CIStr, SecurityDefiner};
    use tidb_types::field_type::new_field_type;

    let build_is = || {
        let data = tidb_infoschema::new_data();
        let db_test = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        let db_mysql = DBInfo {
            id: 2,
            name: CIStr::new("mysql"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            ..Default::default()
        };
        let mut b = tidb_infoschema::new_builder(None, None, Arc::clone(&data));
        block_on(b.init_with_db_infos(vec![db_test, db_mysql], vec![], vec![], 1)).unwrap();
        let col = |id: i64, name: &str, offset: isize, tp: u8| {
            Arc::new(ColumnInfo {
                id,
                name: CIStr::new(name),
                offset,
                state: StatePublic,
                field_type: new_field_type(tp),
                ..Default::default()
            })
        };
        let tbl = Arc::new(TableInfo {
            id: 10,
            name: CIStr::new("t1"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            columns: Some(vec![col(1, "a", 0, TypeLong)]),
            ..Default::default()
        });
        let view = Arc::new(TableInfo {
            id: 11,
            name: CIStr::new("v1"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            columns: Some(vec![col(1, "a", 0, TypeVarchar)]),
            view: Some(Box::new(ViewInfo {
                algorithm: AlgorithmUndefined,
                definer: Some(Box::new(UserIdentity {
                    username: "root".into(),
                    hostname: "localhost".into(),
                    ..Default::default()
                })),
                security: SecurityDefiner,
                select_stmt: "SELECT 'hello' AS `a`".into(),
                ..Default::default()
            })),
            ..Default::default()
        });
        let seq = Arc::new(TableInfo {
            id: 12,
            name: CIStr::new("seq1"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            columns: Some(vec![col(1, "next_not_cached_value", 0, TypeLonglong)]),
            sequence: Some(Box::new(SequenceInfo {
                start: 1,
                increment: 1,
                min_value: 1,
                max_value: 1000,
                cache: true,
                cache_value: 10,
                cycle: false,
                comment: String::new(),
            })),
            ..Default::default()
        });
        let mut auto_pk_ft = new_field_type(TypeLong);
        auto_pk_ft.add_flag(PriKeyFlag | NotNullFlag | AutoIncrementFlag);
        let tbl_cache1 = Arc::new(TableInfo {
            id: 13,
            name: CIStr::new("t_cache1"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            pk_is_handle: true,
            auto_id_cache: 1,
            version: TableInfoVersion5,
            table_cache_status_type: TableCacheStatusDisable,
            columns: Some(vec![
                Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("a"),
                    offset: 0,
                    state: StatePublic,
                    field_type: auto_pk_ft,
                    ..Default::default()
                }),
                col(2, "b", 1, TypeLong),
            ]),
            ..Default::default()
        });
        let tbl_ts_expr = Arc::new(TableInfo {
            id: 14,
            name: CIStr::new("t_ts_expr"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            table_cache_status_type: TableCacheStatusDisable,
            columns: Some(vec![
                col(1, "c", 0, TypeLong),
                Arc::new(ColumnInfo {
                    id: 2,
                    name: CIStr::new("c2"),
                    offset: 1,
                    state: StatePublic,
                    field_type: new_field_type(TypeTimestamp),
                    default_is_expr: true,
                    default_value: AnyValue::Value(tidb_base::gostd::json::Value::String(
                        "str_to_date('1980-01-01','%Y-%m-%d')".into(),
                    )),
                    ..Default::default()
                }),
            ]),
            ..Default::default()
        });
        for mut ti in [tbl, view, seq, tbl_cache1, tbl_ts_expr] {
            Arc::make_mut(&mut ti).table_cache_status_type = TableCacheStatusDisable;
            let item = TableItem {
                db_name: CIStr::new("test"),
                db_id: 1,
                table_name: ti.name.clone(),
                table_id: ti.id,
                schema_version: 1,
                tomb: false,
            };
            let allocs = if ti.auto_id_cache == 1 {
                struct MockDiscover;
                impl tidb_infoschema::autoid::AutoIDLeaderDiscover for MockDiscover {
                    fn get_first_create<'a>(
                        &'a self,
                        _key: &'a str,
                        _timeout: std::time::Duration,
                    ) -> futures::future::BoxFuture<'a, Result<Option<String>, tidb_base::Error>>
                    {
                        Box::pin(async { Ok(Some("127.0.0.1:10080".to_owned())) })
                    }
                }
                struct MockClient;
                impl tidb_infoschema::autoid::AutoIDRpcClient for MockClient {
                    fn alloc_auto_id<'a>(
                        &'a self,
                        _req: tidb_infoschema::autoid::AutoIDRequest,
                        _timeout: std::time::Duration,
                    ) -> futures::future::BoxFuture<
                        'a,
                        Result<
                            tidb_infoschema::autoid::AutoIDResponse,
                            tidb_infoschema::autoid::AutoIDRpcError,
                        >,
                    > {
                        Box::pin(async {
                            Ok(tidb_infoschema::autoid::AutoIDResponse {
                                min: 41,
                                max: 41,
                                errmsg: Vec::new(),
                            })
                        })
                    }
                }
                struct MockDialer;
                impl tidb_infoschema::autoid::AutoIDRpcDialer for MockDialer {
                    fn dial(
                        &self,
                        _addr: &str,
                    ) -> Result<Arc<dyn tidb_infoschema::autoid::AutoIDRpcClient>, tidb_base::Error>
                    {
                        Ok(Arc::new(MockClient))
                    }
                }
                struct DummyStore;
                impl tidb_kv::kv::Storage for DummyStore {
                    fn begin<'a>(
                        &'a self,
                        _: &'a [tidb_kv::kv::TxnOption],
                    ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>>
                    {
                        unimplemented!()
                    }
                    fn get_snapshot(
                        &self,
                        _: tidb_kv::version::Version,
                    ) -> Arc<dyn tidb_kv::kv::Snapshot> {
                        unimplemented!()
                    }
                    fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
                        unimplemented!()
                    }
                    fn close(&self) -> Result<(), tidb_base::Error> {
                        Ok(())
                    }
                    fn uuid(&self) -> String {
                        "dummy".to_owned()
                    }
                    fn current_version<'a>(
                        &'a self,
                        _: &'a str,
                    ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
                        unimplemented!()
                    }
                    fn name(&self) -> String {
                        "dummy".to_owned()
                    }
                    fn describe(&self) -> String {
                        "dummy".to_owned()
                    }
                    fn get_min_safe_ts(&self, _: &str) -> u64 {
                        0
                    }
                }
                struct Cache1Req(Arc<tidb_infoschema::autoid::ClientDiscover>);
                impl tidb_infoschema::autoid::Requirement for Cache1Req {
                    fn store(&self) -> Arc<dyn tidb_kv::kv::Storage> {
                        Arc::new(DummyStore)
                    }
                    fn auto_id_client(
                        &self,
                    ) -> Option<Arc<tidb_infoschema::autoid::ClientDiscover>> {
                        Some(Arc::clone(&self.0))
                    }
                }
                let cd = Arc::new(tidb_infoschema::autoid::new_client_discover(
                    Arc::new(MockDiscover),
                    Arc::new(MockDialer),
                ));
                let req: Arc<dyn tidb_infoschema::autoid::Requirement> = Arc::new(Cache1Req(cd));
                // Build RowID allocator without a backing KV store (returns 1) and AutoIncrement
                // allocator via SinglePointAlloc backed by our mock ClientDiscover (returns 42).
                let row_alloc = tidb_infoschema::autoid::new_allocator(
                    None,
                    1,
                    ti.id,
                    ti.is_auto_inc_col_unsigned(),
                    tidb_infoschema::autoid::RowIDAllocType,
                    &[
                        tidb_infoschema::autoid::AllocOption::CustomAutoIncCache(
                            tidb_infoschema::autoid::CustomAutoIncCacheOption(ti.auto_id_cache),
                        ),
                        tidb_infoschema::autoid::AllocOption::TableInfoVersion(
                            tidb_infoschema::autoid::AllocOptionTableInfoVersion(ti.version),
                        ),
                    ],
                )
                .unwrap();
                let inc_alloc = tidb_infoschema::autoid::new_allocator(
                    Some(&req),
                    1,
                    ti.id,
                    ti.is_auto_inc_col_unsigned(),
                    tidb_infoschema::autoid::AutoIncrementType,
                    &[
                        tidb_infoschema::autoid::AllocOption::CustomAutoIncCache(
                            tidb_infoschema::autoid::CustomAutoIncCacheOption(ti.auto_id_cache),
                        ),
                        tidb_infoschema::autoid::AllocOption::TableInfoVersion(
                            tidb_infoschema::autoid::AllocOptionTableInfoVersion(ti.version),
                        ),
                    ],
                )
                .unwrap();
                tidb_infoschema::autoid::new_allocators(
                    ti.sep_auto_inc(),
                    vec![row_alloc, inc_alloc],
                )
            } else {
                new_allocators_from_tbl_info(None, 1, &ti)
            };
            data.add(item, table_from_meta(allocs, ti).unwrap());
        }
        let tbl_stats_meta = Arc::new(TableInfo {
            id: 201,
            name: CIStr::new("stats_meta"),
            charset: "utf8mb4".into(),
            collate: "utf8mb4_bin".into(),
            state: StatePublic,
            table_cache_status_type: TableCacheStatusDisable,
            columns: Some(vec![col(1, "table_id", 0, TypeLonglong)]),
            ..Default::default()
        });
        let allocs_sm = new_allocators_from_tbl_info(None, 2, &tbl_stats_meta);
        data.add(
            TableItem {
                db_name: CIStr::new("mysql"),
                db_id: 2,
                table_name: tbl_stats_meta.name.clone(),
                table_id: tbl_stats_meta.id,
                schema_version: 1,
                tomb: false,
            },
            table_from_meta(allocs_sm, tbl_stats_meta).unwrap(),
        );
        Arc::new(block_on(b.build(1)))
    };

    let make_router = |mode: NewStackMode, p: &FakePoc| {
        let cache = compiled_defaults_cache();
        let mut new = NewSession::with_globals(None, None, None, cache, None);
        new.session_mut().set_domain_info_schema(build_is());
        Router::new(mode, Box::new(new), &p.values())
    };

    // 1. Strict mode: SHOW CREATE {TABLE, VIEW, SEQUENCE, DATABASE} run on new stack with widened wire
    //    column_length, and so does SHOW WARNINGS; unported SHOW TRIGGERS returns blocked-by:D12.12.
    {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        p.show_warnings_enabled = true;
        let mut r = make_router(NewStackMode::Strict, &p);

        for sql in [
            "SHOW CREATE TABLE t1",
            "SHOW CREATE VIEW v1",
            "SHOW CREATE SEQUENCE seq1",
            "SHOW CREATE DATABASE IF NOT EXISTS test",
        ] {
            p.log.clear();
            let res = block_on(r.query(&mut p, sql));
            let Ok(Response::Encoded(rs)) = res else {
                panic!("expected new-stack encoded response for `{sql}`, got {res:?}");
            };
            assert_eq!(
                p.log,
                vec!["start_new Show"],
                "PoC::run must not execute for `{sql}`: {:?}",
                p.log
            );
            assert_eq!(rs.rows.len(), 1, "`{sql}` must return 1 row");
            assert!(
                rs.columns[1].column_length > 20,
                "wire column_length must widen beyond placeholder VARCHAR(5)=20 for `{sql}`: {}",
                rs.columns[1].column_length
            );
        }

        // SHOW2 catalog & metadata variants + DESC/DESCRIBE/EXPLAIN <tbl> [col] + virtual schemas.
        for (sql, min_rows) in [
            ("SHOW DATABASES", 4usize),
            ("SHOW OPEN TABLES", 0),
            ("SHOW TABLES", 5),
            ("SHOW FULL TABLES LIKE 'v%'", 1),
            ("SHOW TABLES FROM metrics_schema LIKE 'tidb_qps'", 1),
            (
                "SHOW FULL TABLES FROM information_schema LIKE 'STATEMENTS\\_SUMMARY'",
                1,
            ),
            ("SHOW COLUMNS FROM t1", 1),
            ("SHOW EXTENDED FULL COLUMNS FROM t_cache1", 2),
            ("DESC t1", 1),
            ("DESCRIBE t_cache1 b", 1),
            ("DESC t_ts_expr c", 1),
            ("SHOW INDEX FROM t_cache1", 1),
            (
                "SHOW INDEX FROM performance_schema.events_statements_summary_by_digest",
                2,
            ),
            ("SHOW CHARACTER SET", 5),
            ("SHOW MASTER STATUS", 1),
            ("SHOW BINARY LOG STATUS", 1),
            ("SHOW COLLATION LIKE 'utf8mb4%'", 2),
            ("SHOW PRIVILEGES", 50),
            ("SHOW BUILTINS", 50),
            ("SHOW BINDINGS", 0),
            ("SHOW SESSION BINDINGS", 0),
            ("SHOW GLOBAL BINDINGS", 0),
            ("SHOW STATUS", 1),
            ("SHOW GLOBAL STATUS", 1),
            ("SHOW PROCESSLIST", 0),
            ("SHOW FULL PROCESSLIST", 0),
            ("SHOW COUNT(*) WARNINGS", 1),
            ("SHOW COUNT(*) ERRORS", 1),
            ("SHOW SESSION_STATES", 1),
            ("SHOW TRIGGERS", 0),
            ("SHOW PROCEDURE STATUS", 0),
            ("SHOW FUNCTION STATUS", 0),
            ("SHOW EVENTS", 0),
            ("SHOW PROFILES", 0),
            ("SHOW PLUGINS", 0),
            ("SHOW ENGINES", 1),
            ("SHOW TABLE STATUS", 5),
            ("SHOW TABLE STATUS LIKE 't%'", 2),
            ("SHOW BINDING_CACHE STATUS", 1),
            ("SHOW STATS_META", 0),
            ("SHOW STATS_HEALTHY", 0),
            ("SHOW STATS_EXTENDED", 0),
            ("SHOW HISTOGRAMS_IN_FLIGHT", 1),
            ("SHOW ANALYZE STATUS", 0),
            ("SHOW COLUMN_STATS_USAGE", 0),
            ("SHOW COLUMNS FROM v1", 1),
            ("DESC v1", 1),
        ] {
            p.log.clear();
            let res = block_on(r.query(&mut p, sql));
            let Ok(Response::Encoded(rs)) = res else {
                panic!("expected new-stack encoded response for `{sql}`, got {res:?}");
            };
            assert!(
                rs.rows.len() >= min_rows,
                "`{sql}` expected >= {min_rows} rows, got {}",
                rs.rows.len()
            );
        }

        // SHOW PROFILE returns OK (0 columns, 0 rows) on the new stack without PoC fallback.
        for sql in [
            "SHOW PROFILE",
            "SHOW PROFILE CPU, MEMORY FOR QUERY 1 LIMIT 5",
        ] {
            p.log.clear();
            let res = block_on(r.query(&mut p, sql));
            assert!(
                matches!(res, Ok(Response::Ok(_))),
                "expected new-stack Ok response for `{sql}`, got {res:?}"
            );
            assert_eq!(
                p.log,
                vec!["start_new Show"],
                "`{sql}` must execute on the new stack without PoC fallback"
            );
        }

        p.log.clear();
        let Ok(Response::Encoded(w_rs)) = block_on(r.query(&mut p, "SHOW WARNINGS")) else {
            panic!("SHOW WARNINGS must execute on the new stack in Strict mode (#1627 R1-S2)");
        };
        assert_eq!(w_rs.columns[0].name, "Level");
        assert_eq!(r.last_stmt().engine, Engine::New);
        assert_eq!(p.log, vec!["start_new Show"]);

        // SHOW [GLOBAL|SESSION] VARIABLES routes to the new stack (`ShowExec::fetch_show_variables`).
        for sql in [
            "SHOW VARIABLES",
            "SHOW GLOBAL VARIABLES LIKE 'tidb_cost_model_version'",
            "SHOW SESSION VARIABLES WHERE Variable_name = 'tidb_max_chunk_size'",
        ] {
            let res = block_on(r.query(&mut p, sql));
            let Ok(Response::Encoded(rs)) = res else {
                panic!("expected new-stack encoded response for `{sql}`, got {res:?}");
            };
            assert!(
                !rs.rows.is_empty(),
                "`{sql}` must return variables from the new stack"
            );
        }

        // SHOW PLACEMENT is now ported (D12.15 P2) and executes on the new stack in Strict mode.
        let placement_res = block_on(r.query(&mut p, "SHOW PLACEMENT"));
        let Ok(Response::Encoded(placement_rs)) = placement_res else {
            panic!(
                "expected new-stack encoded response for `SHOW PLACEMENT`, got {placement_res:?}"
            );
        };
        assert_eq!(r.last_stmt().engine, Engine::New);
        let placement_cols: Vec<&str> = placement_rs
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(placement_cols, ["Target", "Placement", "Scheduling_State"]);
        assert!(placement_rs.rows.is_empty());

        // TIMESTAMP column with expression default (`t_ts_expr`, D09.2) now evaluates via
        // `eval_simple_ast` on the new stack.
        for (sql, expected_rows) in [
            ("SHOW CREATE TABLE t_ts_expr", 1usize),
            ("SHOW COLUMNS FROM t_ts_expr", 2),
            ("DESC t_ts_expr", 2),
        ] {
            let res = block_on(r.query(&mut p, sql)).unwrap();
            let Response::Encoded(rs) = res else {
                panic!("expected new-stack encoded response for `{sql}`, got {res:?}");
            };
            assert_eq!(r.last_stmt().engine, Engine::New, "`{sql}`");
            assert_eq!(rs.rows.len(), expected_rows, "`{sql}`");
        }

        // AUTO_ID_CACHE=1 (`t_cache1`, D06.2) now runs on the new stack via SinglePointAlloc
        // N=0 peek for both `SHOW CREATE TABLE` and `SHOW TABLE ... NEXT_ROW_ID`.
        let Ok(Response::Encoded(cache1_create)) =
            block_on(r.query(&mut p, "SHOW CREATE TABLE t_cache1"))
        else {
            panic!("expected new-stack SHOW CREATE TABLE t_cache1");
        };
        assert_eq!(r.last_stmt().engine, Engine::New);
        let create_ddl = String::from_utf8_lossy(&cache1_create.rows[0]);
        assert!(
            create_ddl.contains("AUTO_INCREMENT=42") && create_ddl.contains("AUTO_ID_CACHE=1"),
            "unexpected SHOW CREATE TABLE t_cache1: {create_ddl}"
        );
        let Ok(Response::Encoded(cache1_next)) =
            block_on(r.query(&mut p, "SHOW TABLE t_cache1 NEXT_ROW_ID"))
        else {
            panic!("expected new-stack SHOW TABLE t_cache1 NEXT_ROW_ID");
        };
        assert_eq!(r.last_stmt().engine, Engine::New);
        assert!(
            cache1_next.rows.iter().any(|row| {
                let text = String::from_utf8_lossy(row);
                text.contains("42") && text.contains("AUTO_INCREMENT")
            }),
            "expected AUTO_INCREMENT next id 42 in SHOW TABLE t_cache1 NEXT_ROW_ID"
        );

        // Out-of-scope SHOW variant (`SHOW BACKUPS`, X) + unsupported virtual table must stop
        // BEFORE Executor::open (`executed_stmts` unchanged) in Strict mode.
        let exec_before = r.new.session().executed_stmts();
        for (sql, expected_block) in [
            ("SHOW BACKUPS", "blocked-by:X"),
            (
                "SELECT * FROM information_schema.tidb_index_usage",
                "blocked-by:X",
            ),
        ] {
            let err = block_on(r.query(&mut p, sql)).unwrap_err();
            assert_eq!(err.code, 1235, "`{sql}`: {err:?}");
            assert!(
                err.message.contains(expected_block),
                "Strict mode must report `{expected_block}` for `{sql}`: {err:?}"
            );
            assert_eq!(
                r.new.session().executed_stmts(),
                exec_before,
                "`{sql}` must fail before Executor::open so fallback can restore cleanly"
            );
            assert!(r.new.session().is_idle(), "`{sql}`");
        }
    }

    // 2. Fallback mode: unported SHOW BACKUPS stops before Executor::open
    //    (`executed_stmts` unchanged), restores StmtCheckpoint on the new stack (rolling back
    //    plan_id / plan_column_id / session state), and delegates cleanly to PoC (returning PoC's
    //    unsupported response with zero `blocked-by:` tag and `Engine::Poc`).
    {
        use std::sync::atomic::Ordering::SeqCst;
        const POC_SHOW: &str = "This version of TiDB doesn't yet support 'SHOW statements other than SHOW VARIABLES/WARNINGS/ERRORS'";
        let (sql, expected_poc_msg) = ("SHOW BACKUPS", POC_SHOW);
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = make_router(NewStackMode::Fallback, &p);
            let mut expected = make_router(NewStackMode::Fallback, &p);

            let res = block_on(r.query(&mut p, sql));
            let err_poc = res.clone().unwrap_err();
            assert_eq!(
                (err_poc.code, err_poc.message.as_str()),
                (1235, expected_poc_msg),
                "Fallback mode must delegate `{sql}` to PoC without surfacing blocked-by: {err_poc:?}"
            );
            assert_eq!(r.last_stmt().engine, Engine::Poc, "`{sql}`");
            assert_eq!(
                r.new.session().executed_stmts(),
                0,
                "`{sql}` must not open any new-stack executor before falling back"
            );
            assert!(r.new.session().is_idle(), "`{sql}`");
            LastStmtInfo::from_poc(&LastStmtInfo::default(), &res)
                .apply_to(expected.new.session_mut().vars_mut());
            assert_eq!(
                snap(&r),
                snap(&expected),
                "Full session snapshot must match untouched new-stack session after fallback of `{sql}`"
            );

            // Also verify non-zero plan_id / plan_column_id / executed_stmts after a prior new-stack
            // statement roll back cleanly via StmtCheckpoint.
            let _ = block_on(r.query(&mut p, "SHOW CREATE DATABASE test")).unwrap();
            let exec_before = r.new.session().executed_stmts();
            let plan_id_before = r.new.session().vars().state.plan_id.0.load(SeqCst);
            let col_id_before = r.new.session().vars().state.plan_column_id.0.load(SeqCst);
            let err_poc2 = block_on(r.query(&mut p, sql)).unwrap_err();
            assert_eq!(
                (err_poc2.code, err_poc2.message.as_str()),
                (1235, expected_poc_msg)
            );
            assert_eq!(r.new.session().executed_stmts(), exec_before, "`{sql}`");
            assert_eq!(
                r.new.session().vars().state.plan_id.0.load(SeqCst),
                plan_id_before,
                "StmtCheckpoint must roll back plan_id for `{sql}`"
            );
            assert_eq!(
                r.new.session().vars().state.plan_column_id.0.load(SeqCst),
                col_id_before,
                "StmtCheckpoint must roll back plan_column_id for `{sql}`"
            );
        }
    }

    // 3. Off mode: builds no ported domain / router (`NewStackMode::Off.uses_ported_domain() == false`).
    assert!(!NewStackMode::Off.uses_ported_domain());

    // 4. All 93 INFORMATION_SCHEMA tables (including SHOW TABLES/TABLE STATUS, DESC,
    //    SESSION_VARIABLES, the 12 MySQL-compat empty virtual tables, and metadata of
    //    TIDB_INDEX_USAGE / CLUSTER_TIDB_INDEX_USAGE) now execute on the new stack (D06.6-S1),
    //    while genuinely nonexistent tables (`information_schema.no_such_table`) return 1146.
    {
        let mut p = poc();
        p.values.current_db = Some("information_schema".into());
        let mut r_strict = make_router(NewStackMode::Strict, &p);

        let Ok(Response::Encoded(show_tables)) =
            block_on(r_strict.query(&mut p, "SHOW TABLES FROM information_schema"))
        else {
            panic!("SHOW TABLES FROM information_schema must execute on the new stack");
        };
        assert_eq!(show_tables.rows.len(), 93);

        let Ok(Response::Encoded(show_status)) =
            block_on(r_strict.query(&mut p, "SHOW TABLE STATUS FROM information_schema"))
        else {
            panic!("SHOW TABLE STATUS FROM information_schema must execute on the new stack");
        };
        assert_eq!(show_status.rows.len(), 93);

        let Ok(Response::Encoded(show_full_like)) = block_on(r_strict.query(
            &mut p,
            "SHOW FULL TABLES FROM information_schema LIKE 'STATEMENTS_SUMMARY'",
        )) else {
            panic!(
                "SHOW FULL TABLES FROM information_schema LIKE ... must execute on the new stack"
            );
        };
        assert_eq!(show_full_like.rows.len(), 1);

        for (sql, min_rows) in [
            ("DESC information_schema.statements_summary", 1usize),
            ("SHOW COLUMNS FROM information_schema.triggers", 22),
            ("SHOW FULL COLUMNS FROM triggers IN INFORMATION_SCHEMA", 22),
            ("SHOW INDEX FROM information_schema.routines", 0),
            ("SHOW CREATE TABLE information_schema.triggers", 1),
            ("DESC information_schema.triggers", 22),
            ("DESC triggers", 22),
            ("DESC information_schema.tidb_index_usage", 14),
            ("DESC information_schema.cluster_tidb_index_usage", 15),
        ] {
            let Ok(Response::Encoded(rs)) = block_on(r_strict.query(&mut p, sql)) else {
                panic!("`{sql}` must execute on the new stack");
            };
            assert!(
                rs.rows.len() >= min_rows,
                "`{sql}` returned {} rows, expected >= {min_rows}",
                rs.rows.len()
            );
            assert_eq!(r_strict.last_stmt().engine, Engine::New, "`{sql}`");
        }

        let (_, sv_rows) = decode_encoded_rows(
            block_on(r_strict.query(
                &mut p,
                "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM information_schema.session_variables WHERE VARIABLE_NAME = 'autocommit'",
            ))
            .expect("SELECT FROM information_schema.session_variables must execute on the new stack"),
        );
        assert_eq!(sv_rows.len(), 1);
        assert_eq!(sv_rows[0][0].as_deref(), Some("autocommit"));
        assert_eq!(sv_rows[0][1].as_deref(), Some("ON"));

        for tbl in tidb_infoschema::memtables::EMPTY_INFORMATION_SCHEMA_TABLES {
            let sql = format!("SELECT * FROM information_schema.{tbl}");
            let Ok(Response::Encoded(rs)) = block_on(r_strict.query(&mut p, &sql)) else {
                panic!("`{sql}` must execute on the new stack");
            };
            assert_eq!(rs.rows.len(), 0, "`{sql}` must return 0 rows");
            assert_eq!(r_strict.last_stmt().engine, Engine::New, "`{sql}`");
        }

        let err_missing =
            block_on(r_strict.query(&mut p, "DESC information_schema.no_such_table")).unwrap_err();
        assert_eq!(err_missing.code, 1146, "{err_missing:?}");
    }
}

/// Null-aware anti join (`NOT IN (SELECT ...)` and `!= ALL (SELECT ...)`, both `AntiSemiJoin`
/// and `AntiLeftOuterSemiJoin`, single-column and multi-column, with NULLs on either side)
/// must run end-to-end on the new stack without returning a post-`open()` `blocked` error.
#[test]
fn naaj_subqueries_run_end_to_end_on_new_stack_without_post_open_block() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    type NaajCase<'a> = (&'a str, &'a [&'a [Option<&'a str>]], &'a str);
    // `MAX(N)` over a single-row derived table produces a nullable, non-constant `Column`
    // (because `MAX` can return NULL on empty input), forcing `Null-aware anti [left outer] semi
    // join` HashJoinV1 plans through the real Router in both Fallback and Strict modes.
    let new_stack_cases: &[NaajCase<'_>] = &[
        // 1. Single-column AntiSemiJoin: right has NULL -> rejected.
        (
            "SELECT x.a FROM (SELECT MAX(1) AS a) x WHERE x.a NOT IN (SELECT y.a FROM (SELECT CAST(NULL AS SIGNED) AS a) y)",
            &[],
            "Null-aware anti semi join",
        ),
        // 2. Single-column AntiSemiJoin: right has non-matching nullable value (2) -> accepted.
        (
            "SELECT x.a FROM (SELECT MAX(1) AS a) x WHERE x.a NOT IN (SELECT y.a FROM (SELECT MAX(2) AS a) y)",
            &[&[Some("1")]],
            "Null-aware anti semi join",
        ),
        // 3. Single-column AntiSemiJoin: right is empty -> NULL probe row accepted!
        (
            "SELECT x.a FROM (SELECT CAST(NULL AS SIGNED) AS a) x WHERE x.a NOT IN (SELECT y.a FROM (SELECT MAX(1) AS a) y WHERE 0)",
            &[&[None]],
            "Null-aware anti semi join",
        ),
        // 4. Single-column AntiLeftOuterSemiJoin: probe 1 vs build NULL -> NULL.
        (
            "SELECT x.a NOT IN (SELECT y.a FROM (SELECT CAST(NULL AS SIGNED) AS a) y) FROM (SELECT MAX(1) AS a) x",
            &[&[None]],
            "Null-aware anti left outer semi join",
        ),
        // 5. Single-column AntiLeftOuterSemiJoin: probe 1 vs build 1 -> 0.
        (
            "SELECT x.a NOT IN (SELECT y.a FROM (SELECT MAX(1) AS a) y) FROM (SELECT MAX(1) AS a) x",
            &[&[Some("0")]],
            "Null-aware anti left outer semi join",
        ),
        // 6. Single-column AntiLeftOuterSemiJoin: probe NULL vs build 1 -> NULL.
        (
            "SELECT x.a NOT IN (SELECT y.a FROM (SELECT MAX(1) AS a) y) FROM (SELECT CAST(NULL AS SIGNED) AS a) x",
            &[&[None]],
            "Null-aware anti left outer semi join",
        ),
        // 7. Single-column AntiLeftOuterSemiJoin: probe NULL vs empty build -> 1.
        (
            "SELECT x.a NOT IN (SELECT y.a FROM (SELECT MAX(1) AS a) y WHERE 0) FROM (SELECT CAST(NULL AS SIGNED) AS a) x",
            &[&[Some("1")]],
            "Null-aware anti left outer semi join",
        ),
        // 8. Multi-column tuple `!= ALL` AntiLeftOuterSemiJoin: (1, 1) vs (2, NULL) -> 1 (col0 mismatch filters null bucket).
        (
            "SELECT (x.a, x.b) != ALL (SELECT y.a, y.b FROM (SELECT MAX(2) AS a, CAST(NULL AS SIGNED) AS b) y) FROM (SELECT MAX(1) AS a, MAX(1) AS b) x",
            &[&[Some("1")]],
            "Null-aware anti left outer semi join",
        ),
        // 9. Multi-column tuple `!= ALL` AntiLeftOuterSemiJoin: (1, 1) vs (1, NULL) -> NULL.
        (
            "SELECT (x.a, x.b) != ALL (SELECT y.a, y.b FROM (SELECT MAX(1) AS a, CAST(NULL AS SIGNED) AS b) y) FROM (SELECT MAX(1) AS a, MAX(1) AS b) x",
            &[&[None]],
            "Null-aware anti left outer semi join",
        ),
        // 10. Multi-column tuple `NOT IN` AntiSemiJoin: (1, NULL) vs (2, 2) -> accepted (col0 mismatch filters all-matched rows).
        (
            "SELECT x.a, x.b FROM (SELECT MAX(1) AS a, CAST(NULL AS SIGNED) AS b) x WHERE (x.a, x.b) NOT IN (SELECT y.a, y.b FROM (SELECT MAX(2) AS a, MAX(2) AS b) y)",
            &[&[Some("1"), None]],
            "Null-aware anti semi join",
        ),
        // 11. Multi-column tuple `NOT IN` AntiSemiJoin: (1, NULL) vs (1, 2) -> rejected.
        (
            "SELECT x.a, x.b FROM (SELECT MAX(1) AS a, CAST(NULL AS SIGNED) AS b) x WHERE (x.a, x.b) NOT IN (SELECT y.a, y.b FROM (SELECT MAX(1) AS a, MAX(2) AS b) y)",
            &[],
            "Null-aware anti semi join",
        ),
    ];

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        for (sql, expected_rows, expected_join_label) in new_stack_cases {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);

            // Confirm EXPLAIN uses HashJoin with NA anti join (proving NAAJ probe path is exercised).
            let explain_sql = format!("EXPLAIN FORMAT='brief' {sql}");
            let (_ecols, erows) =
                decode_encoded_rows(rt.block_on(r.query(&mut p, &explain_sql)).unwrap());
            let explain_text = erows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|c| c.as_deref().unwrap_or("NULL"))
                        .collect::<Vec<_>>()
                        .join("\t")
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                explain_text.contains("HashJoin") && explain_text.contains(expected_join_label),
                "expected HashJoin + `{expected_join_label}` in EXPLAIN for `{sql}` ({mode:?}):\n{explain_text}"
            );

            // Execute and verify exact rows on the new stack with zero PoC fallback.
            let (_cols, rows) = decode_encoded_rows(rt.block_on(r.query(&mut p, sql)).unwrap());
            let expected: Vec<Vec<Option<String>>> = expected_rows
                .iter()
                .map(|row| row.iter().map(|c| c.map(str::to_owned)).collect())
                .collect();
            assert_eq!(rows, expected, "row mismatch for `{sql}` ({mode:?})");
            assert_eq!(r.last_stmt().engine, Engine::New, "`{sql}` ({mode:?})");
            assert!(
                !p.log.iter().any(|l| l.starts_with("run")),
                "must not fall back for `{sql}` ({mode:?}): {:?}",
                p.log
            );
        }
    }
}

#[test]
fn set_operations_route_and_execute_end_to_end_on_new_stack() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    type SetOprCase = (&'static str, Vec<Vec<Option<&'static str>>>);
    let cases: &[SetOprCase] = &[
        // Basic UNION ALL + ORDER BY
        (
            "SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 1 ORDER BY a",
            vec![vec![Some("1")], vec![Some("1")], vec![Some("2")]],
        ),
        // UNION (distinct) + ORDER BY
        (
            "SELECT 1 AS a UNION SELECT 2 UNION SELECT 1 ORDER BY a",
            vec![vec![Some("1")], vec![Some("2")]],
        ),
        // Mixed UNION ALL + UNION + UNION ALL (DISTINCT overrides ALL to its left)
        (
            "SELECT 1 AS a UNION ALL SELECT 1 UNION SELECT 2 UNION ALL SELECT 1 ORDER BY a",
            vec![vec![Some("1")], vec![Some("1")], vec![Some("2")]],
        ),
        // INTERSECT & EXCEPT (including NULLs via NullEQ)
        (
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT NULL) l INTERSECT SELECT a FROM (SELECT 2 AS a UNION ALL SELECT NULL UNION ALL SELECT 3) r ORDER BY a",
            vec![vec![None], vec![Some("2")]],
        ),
        (
            "SELECT a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 1 UNION ALL SELECT NULL) l EXCEPT SELECT a FROM (SELECT 2 AS a UNION ALL SELECT 3) r ORDER BY a",
            vec![vec![None], vec![Some("1")]],
        ),
        // Precedence: INTERSECT binds tighter than UNION
        (
            "SELECT 1 AS a UNION SELECT 2 INTERSECT SELECT 3 ORDER BY a",
            vec![vec![Some("1")]],
        ),
        // Type coercion across branches (INT + VARCHAR -> VARCHAR) & LIMIT
        (
            "SELECT 1 AS a UNION ALL SELECT '2' UNION ALL SELECT 10 ORDER BY a LIMIT 2",
            vec![vec![Some("1")], vec![Some("10")]],
        ),
        // Parenthesized per-branch ORDER BY + LIMIT
        (
            "(SELECT a FROM (SELECT 3 AS a UNION ALL SELECT 1 UNION ALL SELECT 2) x ORDER BY a LIMIT 1) UNION ALL (SELECT a FROM (SELECT 9 AS a UNION ALL SELECT 7) y ORDER BY a DESC LIMIT 1) ORDER BY a",
            vec![vec![Some("1")], vec![Some("9")]],
        ),
        // Derived table UNION with WHERE predicate pushdown
        (
            "SELECT u.a FROM (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 5, 'y' UNION ALL SELECT 2, 'z') u WHERE u.a >= 2 ORDER BY u.a",
            vec![vec![Some("2")], vec![Some("5")]],
        ),
        // Subquery containing UNION (IN)
        (
            "SELECT t.a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) t WHERE t.a IN (SELECT 1 UNION SELECT 3) ORDER BY t.a",
            vec![vec![Some("1")], vec![Some("3")]],
        ),
    ];

    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    new.session_mut().vars_mut().current_db = "test".to_owned();
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());
    r.use_db(&p);

    for (sql, want) in cases {
        p.log.clear();
        let resp = rt
            .block_on(r.query(&mut p, sql))
            .unwrap_or_else(|e| panic!("strict query failed for `{sql}`: {e:?}"));
        let (_, rows) = decode_encoded_rows(resp);
        let expected: Vec<Vec<Option<String>>> = want
            .iter()
            .map(|row| row.iter().map(|c| c.map(str::to_owned)).collect())
            .collect();
        assert_eq!(rows, expected, "sql: {sql}");
        assert_eq!(r.last_stmt().engine, Engine::New, "sql: {sql}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "PoC must not execute `{sql}`: {:?}",
            p.log
        );
    }

    // EXPLAIN of UNION ALL runs on new stack and includes Union operator.
    let exp = rt
        .block_on(r.query(&mut p, "EXPLAIN SELECT 1 UNION ALL SELECT 2"))
        .unwrap();
    let (_, exp_rows) = decode_encoded_rows(exp);
    assert!(
        exp_rows
            .iter()
            .any(|row| row[0].as_deref().is_some_and(|s| s.contains("Union"))),
        "EXPLAIN must include Union operator: {exp_rows:?}"
    );
    assert_eq!(r.last_stmt().engine, Engine::New);

    // PREPARE + EXECUTE of a parameterized UNION ALL runs on new stack.
    let prep = rt
        .block_on(r.prepare(&mut p, 77, "SELECT ? AS a UNION ALL SELECT ? ORDER BY a"))
        .unwrap();
    assert_eq!(prep.columns.len(), 1);
    let raw = {
        let mut param_types = Vec::new();
        let mut param_values = Vec::new();
        for v in [20i64, 10i64] {
            param_types.push(ColumnType::LongLong as u8);
            param_types.push(0);
            param_values.extend_from_slice(&v.to_le_bytes());
        }
        RawParams {
            null_bitmap: vec![0],
            param_types,
            param_values,
            bound: vec![None, None],
        }
    };
    r.set_execute_raw_params(raw);
    let exec_resp = rt
        .block_on(r.execute(
            &mut p,
            77,
            vec![
                Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(20),
                },
                Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(10),
                },
            ],
        ))
        .unwrap();
    let (_, exec_rows) = decode_binary_rows(exec_resp);
    assert_eq!(
        exec_rows,
        vec![vec![Some("10".to_owned())], vec![Some("20".to_owned())]]
    );
    assert_eq!(r.last_stmt().engine, Engine::New);
}

#[test]
fn cte_end_to_end_execution_recursion_limit_no_fallback_and_sysvars() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut()
            .set_domain_info_schema(sbtest_info_schema());
        new.session_mut().vars_mut().current_db = "test".to_owned();
        let mut r = Router::new(mode, Box::new(new), &p.values());
        r.use_db(&p);

        // 1. Non-recursive single-ref (inlined) & multi-ref (materialized CTEExec) CTEs.
        let (_, rows) = decode_encoded_rows(
            rt.block_on(r.query(
                &mut p,
                "WITH c(a) AS (SELECT 1 UNION ALL SELECT 2) \
                 SELECT c1.a, c2.a FROM c c1 JOIN c c2 ON c1.a = c2.a ORDER BY c1.a",
            ))
            .unwrap(),
        );
        assert_eq!(
            rows,
            vec![
                vec![Some("1".to_owned()), Some("1".to_owned())],
                vec![Some("2".to_owned()), Some("2".to_owned())],
            ],
            "mode={mode:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        assert!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .take_cte_storage_map()
                .is_none(),
            "CTEStorageMap must be cleared after statement finish (mode={mode:?})"
        );

        // 2. Recursive CTE: UNION ALL, UNION DISTINCT, and LIMIT.
        let (_, rec_rows) = decode_encoded_rows(
            rt.block_on(r.query(
                &mut p,
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
                 SELECT n FROM t",
            ))
            .unwrap(),
        );
        assert_eq!(
            rec_rows,
            vec![
                vec![Some("1".to_owned())],
                vec![Some("2".to_owned())],
                vec![Some("3".to_owned())],
                vec![Some("4".to_owned())],
                vec![Some("5".to_owned())],
            ],
            "mode={mode:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");

        let (_, dist_rows) = decode_encoded_rows(
            rt.block_on(r.query(
                &mut p,
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT (n % 3) + 1 FROM t) \
                 SELECT n FROM t ORDER BY n",
            ))
            .unwrap(),
        );
        assert_eq!(
            dist_rows,
            vec![
                vec![Some("1".to_owned())],
                vec![Some("2".to_owned())],
                vec![Some("3".to_owned())],
            ],
            "mode={mode:?}"
        );

        // Inner CTE LIMIT terminates an otherwise infinite recursive CTE at 4 rows.
        let (_, lim_rows) = decode_encoded_rows(
            rt.block_on(r.query(
                &mut p,
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t LIMIT 4) \
                 SELECT n FROM t",
            ))
            .unwrap(),
        );
        assert_eq!(
            lim_rows,
            vec![
                vec![Some("1".to_owned())],
                vec![Some("2".to_owned())],
                vec![Some("3".to_owned())],
                vec![Some("4".to_owned())],
            ],
            "mode={mode:?}"
        );

        // Outer LIMIT on a CTE exercises `LogicalCTE::push_down_top_n`.
        let (_, outer_lim_rows) = decode_encoded_rows(
            rt.block_on(r.query(
                &mut p,
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 10) \
                 SELECT n FROM t LIMIT 3",
            ))
            .unwrap(),
        );
        assert_eq!(
            outer_lim_rows,
            vec![
                vec![Some("1".to_owned())],
                vec![Some("2".to_owned())],
                vec![Some("3".to_owned())],
            ],
            "mode={mode:?}"
        );

        // 3. NO FALLBACK AFTER `open()` on recursion-depth error (3636) in BOTH Fallback & Strict!
        //    First set `cte_max_recursion_depth = 3` via synced session var.
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("cte_max_recursion_depth", "3")
            .unwrap();
        p.log.clear();
        let err_3636 = rt
            .block_on(r.query(
                &mut p,
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT n FROM t",
            ))
            .unwrap_err();
        assert_eq!(err_3636.code, 3636, "mode={mode:?}: {err_3636:?}");
        assert!(
            err_3636.message.contains("after 4 iterations"),
            "mode={mode:?}: {err_3636:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: 3636 after open() must NEVER fall back to PoC: {:?}",
            p.log
        );
        assert!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .take_cte_storage_map()
                .is_none(),
            "CTEStorageMap must be cleared after 3636 error (mode={mode:?})"
        );

        // 4. Exact Go v8.5.8 error order: depth=0 with inner LIMIT 1 still errors 3636 (after 1 iterations), no fallback.
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("cte_max_recursion_depth", "0")
            .unwrap();
        p.log.clear();
        let err_depth0 = rt
            .block_on(r.query(
                &mut p,
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t LIMIT 1) SELECT n FROM t",
            ))
            .unwrap_err();
        assert_eq!(err_depth0.code, 3636, "mode={mode:?}: {err_depth0:?}");
        assert!(
            err_depth0.message.contains("after 1 iterations"),
            "mode={mode:?}: {err_depth0:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: depth=0 3636 must NEVER fall back to PoC"
        );

        // Restore default depth and verify memory-quota error (8175) after open() does NOT fall back.
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("cte_max_recursion_depth", "1000")
            .unwrap();
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("tidb_mem_quota_query", "1024")
            .unwrap();
        p.log.clear();
        let pad = "a".repeat(256);
        let oom_sql = format!(
            "WITH RECURSIVE t(n, s) AS (SELECT 1, '{pad}' UNION ALL SELECT n + 1, s FROM t WHERE n < 200) SELECT COUNT(*) FROM t"
        );
        let err_oom = rt.block_on(r.query(&mut p, &oom_sql)).unwrap_err();
        assert_eq!(err_oom.code, 8175, "mode={mode:?}: {err_oom:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: OOM 8175 after open() must NEVER fall back to PoC: {:?}",
            p.log
        );
        assert!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .take_cte_storage_map()
                .is_none(),
            "CTEStorageMap must be cleared after 8175 OOM error (mode={mode:?})"
        );
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("tidb_mem_quota_query", "1073741824")
            .unwrap();

        let (_, exp_rows) = decode_encoded_rows(
            rt.block_on(r.query(
                &mut p,
                "EXPLAIN WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t",
            ))
            .unwrap(),
        );
        assert!(
            exp_rows
                .iter()
                .any(|row| row[0].as_deref().is_some_and(|s| s.contains("CTEFullScan"))),
            "expected CTEFullScan in EXPLAIN (mode={mode:?}): {exp_rows:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");

        let prep = rt
            .block_on(r.prepare(
                &mut p,
                88,
                "WITH c(a) AS (SELECT ? UNION ALL SELECT ?) SELECT a FROM c ORDER BY a",
            ))
            .unwrap();
        assert_eq!(prep.columns.len(), 1);
        let raw = {
            let mut param_types = Vec::new();
            let mut param_values = Vec::new();
            for v in [30i64, 10i64] {
                param_types.push(ColumnType::LongLong as u8);
                param_types.push(0);
                param_values.extend_from_slice(&v.to_le_bytes());
            }
            RawParams {
                null_bitmap: vec![0],
                param_types,
                param_values,
                bound: vec![None, None],
            }
        };
        r.set_execute_raw_params(raw);
        let exec_resp = rt
            .block_on(r.execute(
                &mut p,
                88,
                vec![
                    Param {
                        ty: ColumnType::LongLong,
                        unsigned: false,
                        value: Value::Int(30),
                    },
                    Param {
                        ty: ColumnType::LongLong,
                        unsigned: false,
                        value: Value::Int(10),
                    },
                ],
            ))
            .unwrap();
        let (_, exec_rows) = decode_binary_rows(exec_resp);
        assert_eq!(
            exec_rows,
            vec![vec![Some("10".to_owned())], vec![Some("30".to_owned())]],
            "mode={mode:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
    }
}

/// CTE storage over `tidb_mem_quota_query` spills to disk and succeeds when
/// `tidb_enable_tmp_storage_on_oom` is ON (default, reporting non-zero `disk` in `EXPLAIN ANALYZE`),
/// and returns 8175 directly after `open()` with no PoC fallback when OFF.
#[test]
fn cte_storage_over_quota_spills_when_enabled_and_returns_8175_when_disabled() {
    struct RestoreOomFlag(bool);
    impl Drop for RestoreOomFlag {
        fn drop(&mut self) {
            tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM
                .store(self.0, std::sync::atomic::Ordering::SeqCst);
        }
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pad = "a".repeat(1024);

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut()
            .set_domain_info_schema(sbtest_info_schema());
        new.session_mut().vars_mut().current_db = "test".to_owned();
        let mut r = Router::new(mode, Box::new(new), &p.values());
        r.use_db(&p);

        // 1 MiB quota: plenty for open() and small CTEs, exceeded by CTE StorageRC mid-recursion.
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("tidb_mem_quota_query", "1048576")
            .unwrap();
        r.new
            .session_mut()
            .vars_mut()
            .set_system_var("cte_max_recursion_depth", "10000")
            .unwrap();

        // 1. Small recursive CTE succeeds under the same 1 MiB quota (proving open() does not OOM).
        let small_sql = format!(
            "WITH RECURSIVE r(n, s) AS (SELECT 1, '{pad}' UNION ALL SELECT n + 1, s FROM r WHERE n < 5) SELECT COUNT(*) FROM r"
        );
        let (_, small_rows) =
            decode_encoded_rows(rt.block_on(r.query(&mut p, &small_sql)).unwrap());
        assert_eq!(
            small_rows,
            vec![vec![Some("5".to_owned())]],
            "mode={mode:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");

        // 2. Large recursive CTE exceeds 1 MiB in CTE StorageRC: with spill ON (default), it
        // spills to disk and returns all 4000 rows on the new stack with no PoC fallback.
        p.log.clear();
        let large_sql = format!(
            "WITH RECURSIVE r(n, s) AS (SELECT 1, '{pad}' UNION ALL SELECT n + 1, s FROM r WHERE n < 4000) SELECT COUNT(*) FROM r"
        );
        let (_, large_rows) =
            decode_encoded_rows(rt.block_on(r.query(&mut p, &large_sql)).unwrap());
        assert_eq!(
            large_rows,
            vec![vec![Some("4000".to_owned())]],
            "mode={mode:?}: spilled recursive CTE must return all 4000 rows"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: spilled CTE must run on new stack without PoC fallback: {:?}",
            p.log
        );
        assert!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .take_cte_storage_map()
                .is_none(),
            "CTEStorageMap must be cleared after spilled CTE completes (mode={mode:?})"
        );

        // 3. EXPLAIN ANALYZE reports non-zero spilled disk usage for the CTE operator.
        let explain_sql = format!("EXPLAIN ANALYZE {large_sql}");
        let (cols, explain_rows) =
            decode_encoded_rows(rt.block_on(r.query(&mut p, &explain_sql)).unwrap());
        let disk_col = cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case("disk"))
            .expect("EXPLAIN ANALYZE must have disk column");
        let has_nonzero_disk = explain_rows.iter().any(|row| {
            row.get(disk_col)
                .and_then(|v| v.as_deref())
                .is_some_and(|d| d != "N/A" && d != "0 Bytes" && !d.is_empty())
        });
        assert!(
            has_nonzero_disk,
            "mode={mode:?}: EXPLAIN ANALYZE must show non-zero disk usage: {explain_rows:?}"
        );

        // 4. With EnableTmpStorageOnOOM=OFF, the same large recursive CTE fails cleanly with 8175,
        // no PoC fallback, and clears CTEStorageMap.
        {
            let prev = tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM
                .swap(false, std::sync::atomic::Ordering::SeqCst);
            let _restore = RestoreOomFlag(prev);
            p.log.clear();
            let err = rt.block_on(r.query(&mut p, &large_sql)).unwrap_err();
            assert_eq!(err.code, 8175, "mode={mode:?}: {err:?}");
            assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
            assert!(
                !p.log.iter().any(|l| l.starts_with("run")),
                "mode={mode:?}: 8175 after open() must NEVER fall back to PoC: {:?}",
                p.log
            );
            assert!(
                r.new
                    .session()
                    .vars()
                    .stmt_ctx()
                    .take_cte_storage_map()
                    .is_none(),
                "CTEStorageMap must be cleared after 8175 OOM error (mode={mode:?})"
            );
        }
    }
}

fn partitioned_info_schema() -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{
        ColumnInfo, DBInfo, IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo,
        StatePublic, TableInfo,
    };
    use tidb_parser::model::{CIStr, PartitionTypeRange};
    use tidb_parser::types::FieldType;

    tidb_planner::register_expression_hooks();

    let col = |id: i64, name: &str, offset: isize, tp: u8, pk: bool| {
        let mut ft = FieldType::new(tp);
        if pk {
            ft.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
        }
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            offset,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })
    };
    let def = |id: i64, name: &str, lt: &str| PartitionDefinition {
        id,
        name: CIStr::new(name),
        less_than: Some(vec![lt.to_owned()]),
        ..Default::default()
    };

    let t_part = Arc::new(TableInfo {
        id: 210,
        dbid: 2,
        name: CIStr::new("t_part"),
        columns: Some(vec![
            col(1, "a", 0, tidb_base::mysql::TypeLong, false),
            col(2, "b", 1, tidb_base::mysql::TypeLong, false),
        ]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`a`".to_owned(),
            enable: true,
            num: 3,
            definitions: Some(vec![
                def(211, "p0", "10"),
                def(212, "p1", "20"),
                def(213, "p2", "MAXVALUE"),
            ]),
            ..Default::default()
        })),
        ..Default::default()
    });

    let t_part_pk = Arc::new(TableInfo {
        id: 220,
        dbid: 2,
        name: CIStr::new("t_part_pk"),
        columns: Some(vec![
            col(1, "id", 0, tidb_base::mysql::TypeLong, true),
            col(2, "v", 1, tidb_base::mysql::TypeLong, false),
        ]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`id`".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![def(221, "p0", "10"), def(222, "p1", "MAXVALUE")]),
            ..Default::default()
        })),
        ..Default::default()
    });

    let t_part_global = Arc::new(TableInfo {
        id: 230,
        dbid: 2,
        name: CIStr::new("t_part_global"),
        columns: Some(vec![
            col(1, "a", 0, tidb_base::mysql::TypeLong, false),
            col(2, "g", 1, tidb_base::mysql::TypeLong, false),
        ]),
        indices: Some(vec![Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("idx_g"),
            table: CIStr::new("t_part_global"),
            columns: Some(vec![IndexColumn {
                name: CIStr::new("g"),
                offset: 1,
                length: tidb_parser::types::UnspecifiedLength,
                ..Default::default()
            }]),
            state: StatePublic,
            global: true,
            unique: true,
            ..Default::default()
        })]),
        state: StatePublic,
        version: 5,
        max_column_id: 2,
        partition: Some(Box::new(PartitionInfo {
            type_: PartitionTypeRange,
            expr: "`a`".to_owned(),
            enable: true,
            num: 2,
            definitions: Some(vec![def(231, "p0", "10"), def(232, "p1", "MAXVALUE")]),
            ..Default::default()
        })),
        ..Default::default()
    });

    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![t_part, t_part_pk, t_part_global]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    Arc::new(block_on(b.build(1)))
}

#[test]
fn partitioned_router_pre_open_guards_fallback_and_strict() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let is = partitioned_info_schema();

    let make_router = |mode: NewStackMode| {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut().set_domain_info_schema(Arc::clone(&is));
        new.session_mut().vars_mut().current_db = "test".to_owned();
        let mut r = Router::new(mode, Box::new(new), &p.values());
        r.use_db(&p);
        (p, r)
    };

    // 1. Dynamic EXPLAIN with skip_missing_partition_stats=ON succeeds on new stack with partition:p0.
    {
        let (mut p, mut r) = make_router(NewStackMode::Strict);
        r.new.session_mut().vars_mut().skip_missing_partition_stats = true;
        let resp = rt
            .block_on(r.query(&mut p, "EXPLAIN SELECT * FROM t_part WHERE a = 5"))
            .unwrap();
        let (_, rows) = decode_encoded_rows(resp);
        assert!(
            rows.iter()
                .flatten()
                .flatten()
                .any(|cell| cell.contains("partition:p0")),
            "expected partition:p0 in EXPLAIN rows: {rows:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New);
    }

    // 2. Unknown partition name (1735) is a real Go error: no fallback in either mode.
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let (mut p, mut r) = make_router(mode);
        r.new.session_mut().vars_mut().skip_missing_partition_stats = true;
        p.log.clear();
        let err = rt
            .block_on(r.query(&mut p, "SELECT * FROM t_part PARTITION (no_such_p)"))
            .unwrap_err();
        assert_eq!(err.code, 1735, "mode={mode:?}: {err:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "mode={mode:?}: 1735 must not fall back to PoC: {:?}",
            p.log
        );
        // Dynamic EXPLAIN on PointGet / BatchPointGet runs on Engine::New with partition:p0 / dual.
        p.log.clear();
        let res = rt
            .block_on(r.query(&mut p, "EXPLAIN SELECT * FROM t_part_pk WHERE id = 5"))
            .expect("dynamic PointGet EXPLAIN");
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        let (_, rows) = decode_encoded_rows(res);
        let joined = format!("{rows:?}");
        assert!(
            joined.contains("Point_Get") && joined.contains("partition:p0"),
            "mode={mode:?}: expected Point_Get + partition:p0 in {joined}"
        );

        p.log.clear();
        let res = rt
            .block_on(r.query(
                &mut p,
                "EXPLAIN SELECT * FROM t_part_pk PARTITION (p0) WHERE id = 15",
            ))
            .expect("dynamic PointGet dual EXPLAIN");
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        let (_, rows) = decode_encoded_rows(res);
        let joined = format!("{rows:?}");
        assert!(
            joined.contains("Point_Get") && joined.contains("partition:dual"),
            "mode={mode:?}: expected Point_Get + partition:dual in {joined}"
        );

        p.log.clear();
        let res = rt
            .block_on(r.query(
                &mut p,
                "EXPLAIN SELECT * FROM t_part_pk WHERE id IN (5, 15)",
            ))
            .expect("dynamic BatchPointGet EXPLAIN");
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}");
        let (_, rows) = decode_encoded_rows(res);
        let joined = format!("{rows:?}");
        assert!(
            joined.contains("Batch_Point_Get") && joined.contains("partition:p0,p1"),
            "mode={mode:?}: expected Batch_Point_Get + partition:p0,p1 in {joined}"
        );
    }

    // 3. Pre-open blocked cases: Fallback cleanly routes to PoC; Strict returns the blocked error.
    let blocked_cases: &[(&str, &str, bool, &str, bool)] = &[
        // (prune_mode, sql, skip_missing_stats, expected_block_tag, poc_rejects_syntax)
        (
            "static",
            "SELECT * FROM t_part WHERE a = 5",
            true,
            "EXC.B",
            false,
        ),
        (
            "dynamic",
            "SELECT /*+ SET_VAR(tidb_partition_prune_mode='static') */ * FROM t_part WHERE a = 5",
            true,
            "EXC.B",
            true,
        ),
        (
            "dynamic",
            "SELECT * FROM t_part WHERE a = 5",
            false,
            "EXC.B",
            false,
        ),
        (
            "static",
            "EXPLAIN SELECT * FROM t_part_pk WHERE id = 5",
            true,
            "EXC.B",
            true,
        ),
        (
            "static",
            "SELECT * FROM t_part_pk WHERE id = 5",
            true,
            "EXC.B",
            false,
        ),
    ];

    // PART5: Global index on partitioned tables now executes on Engine::New in dynamic mode
    // (no longer blocked-by:D09.12).
    for sql in [
        "EXPLAIN SELECT * FROM t_part_global USE INDEX (idx_g) WHERE g = 5",
        "SELECT * FROM t_part_global USE INDEX (idx_g) WHERE g = 5",
        "SELECT * FROM t_part_global USE INDEX (idx_g) WHERE g > 5",
    ] {
        let (mut p, mut r) = make_router(NewStackMode::Strict);
        r.new.session_mut().vars_mut().state.partition_prune_mode = "dynamic".to_owned();
        r.new.session_mut().vars_mut().skip_missing_partition_stats = true;
        let res = rt.block_on(r.query(&mut p, sql));
        assert!(
            res.is_ok(),
            "strict global index `{sql}` should succeed on Engine::New, got: {res:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "strict `{sql}`");
    }

    for &(prune_mode, sql, skip_missing, want_block, poc_rejects_syntax) in blocked_cases {
        // Strict mode: returns blocked error containing the block tag.
        {
            let (mut p, mut r) = make_router(NewStackMode::Strict);
            r.new.session_mut().vars_mut().state.partition_prune_mode = prune_mode.to_owned();
            r.new.session_mut().vars_mut().skip_missing_partition_stats = skip_missing;
            let err = rt.block_on(r.query(&mut p, sql)).unwrap_err();
            assert!(
                err.message.contains(want_block),
                "strict `{sql}` ({prune_mode}, skip={skip_missing}): expected `{want_block}` in `{}`",
                err.message
            );
        }

        // Fallback mode: cleanly falls back to PoC without session contamination.
        {
            let (mut p, mut r) = make_router(NewStackMode::Fallback);
            r.new.session_mut().vars_mut().state.partition_prune_mode = prune_mode.to_owned();
            r.new.session_mut().vars_mut().skip_missing_partition_stats = skip_missing;
            p.log.clear();
            let res = rt.block_on(r.query(&mut p, sql));
            if poc_rejects_syntax {
                // FakePoc rejects EXPLAIN/hints with 1235 before `run`; verify the router fell back to PoC.
                assert_eq!(res.unwrap_err().code, 1235, "fallback `{sql}`");
            } else {
                assert!(
                    res.is_ok(),
                    "fallback `{sql}` ({prune_mode}, skip={skip_missing}): {res:?}"
                );
                assert!(
                    p.log.iter().any(|l| l.starts_with("run")),
                    "fallback `{sql}` must run on PoC: {:?}",
                    p.log
                );
            }
            assert_eq!(r.last_stmt().engine, Engine::Poc, "fallback `{sql}`");
            assert_eq!(
                r.new.session().vars().stmt_ctx().warning_count(),
                0,
                "fallback `{sql}` must not leave warnings on new session"
            );
        }
    }
}

/// Pure user-variable `SET @var = expr` and `SELECT @var` / `SELECT @var := expr` execute
/// end-to-end on the new stack with matching column metadata and values.
#[test]
fn user_vars_and_set_end_to_end() {
    use tidb_sessionctx::exprctx::UserVarsReader as _;

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);

        // Multi-assignment SET with sequential reference (@b reads @a written in same SET).
        // Because @a is unset at compile time, @a + 5 infers TypeDouble (Go plusReal) while
        // still reading @a = 1 at execution time; a subsequent SET sees @a as LongLong.
        let res = block_on(r.query(&mut p, "SET @a = 1, @b = @a + 5")).unwrap();
        assert!(matches!(res, Response::Ok { .. }), "{mode:?}: {res:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");

        let res = block_on(r.query(&mut p, "SET @c = @a + 5")).unwrap();
        assert!(matches!(res, Response::Ok { .. }), "{mode:?}: {res:?}");

        let res = block_on(r.query(&mut p, "SELECT @a, @b, @c")).unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        let Response::Encoded(enc) = res else {
            panic!("expected Encoded result set, got {res:?}");
        };
        assert_eq!(enc.columns.len(), 3);
        assert_eq!(enc.columns[0].name, "@a");
        assert_eq!(enc.columns[0].column_type, ColumnType::LongLong);
        assert_eq!(enc.columns[1].name, "@b");
        assert_eq!(enc.columns[1].column_type, ColumnType::Double);
        assert_eq!(enc.columns[2].name, "@c");
        assert_eq!(enc.columns[2].column_type, ColumnType::LongLong);
        assert_eq!(
            decode_text_row(&enc.rows[0], 3),
            vec![
                Some(b"1".to_vec()),
                Some(b"6".to_vec()),
                Some(b"6".to_vec())
            ]
        );

        // Case-insensitivity of user variable names.
        block_on(r.query(&mut p, "SET @MixedCase = 42")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @mixedcase"))),
            b"42"
        );
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @MIXEDCASE"))),
            b"42"
        );

        // SET @var = NULL unsets the user variable; SELECT @var returns NULL with TypeVarString.
        block_on(r.query(&mut p, "SET @a = NULL")).unwrap();
        assert!(
            r.new
                .session()
                .vars()
                .state
                .user_vars
                .get_user_var_val("a")
                .is_none(),
            "SET @a = NULL must unset @a"
        );
        let Response::Encoded(enc) = block_on(r.query(&mut p, "SELECT @a")).unwrap() else {
            panic!("expected Encoded");
        };
        assert_eq!(enc.columns[0].name, "@a");
        assert_eq!(enc.columns[0].column_type, ColumnType::VarString);
        assert_eq!(decode_text_row(&enc.rows[0], 1), vec![None]);

        // SELECT @u3 := NULL returns NULL and leaves existing @u3 untouched (Go evalString no-op).
        block_on(r.query(&mut p, "SET @u3 = 'keep'")).unwrap();
        let Response::Encoded(enc) = block_on(r.query(&mut p, "SELECT @u3 := NULL")).unwrap()
        else {
            panic!("expected Encoded");
        };
        assert_eq!(decode_text_row(&enc.rows[0], 1), vec![None]);
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @u3"))),
            b"keep"
        );

        // Hex literal stored in user var + numeric coercion via convertReadonlyVarToConst.
        block_on(r.query(&mut p, "SET @bi = 0x6162")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @bi + 0"))),
            b"24930"
        );

        // Bare identifier RHS in SET @id = bare_ident is rewritten to string constant.
        block_on(r.query(&mut p, "SET @id = bare_ident")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @id"))),
            b"bare_ident"
        );

        // SET @sm = @@sql_mode reads session system variable.
        block_on(r.query(&mut p, "SET @sm = @@sql_mode")).unwrap();
        let expected_sm = r
            .new
            .session()
            .vars()
            .get_system_var("sql_mode")
            .0
            .into_bytes();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @sm"))),
            expected_sm
        );

        // SELECT @acc := @acc + 1 mutates @acc on the new stack.
        block_on(r.query(&mut p, "SET @acc = 10")).unwrap();
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @acc := @acc + 5"))),
            b"15"
        );
        assert_eq!(
            encoded_cell(&block_on(r.query(&mut p, "SELECT @acc"))),
            b"15"
        );

        // `SET @x = ?` in COM_QUERY returns Go's exact 1149 (no PoC fallback to 1235).
        let err = block_on(r.query(&mut p, "SET @x = ?")).unwrap_err();
        assert_eq!(err.code, 1149, "{mode:?}: {err:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
    }
}

/// When a statement hits a `Blocked` boundary (in `Fallback` or `Strict` mode, before or after
/// executor open, or inside an active new-stack transaction), any user-variable mutations (values
/// and types) are rolled back so `@var` keeps its prior state and newly written vars do not leak.
#[test]
fn fallback_and_strict_rollback_preserves_user_vars() {
    use tidb_sessionctx::exprctx::UserVarsReader as _;

    // 1. Pre-open Blocked in real NewSession (both Fallback and Strict modes):
    //    `SET @a = 99, @b = 1 + VALUES(id)` and `SELECT @a := 'str', VALUES(id)` hit D09.15
    //    before open; rollback preserves @a = 10 (Int) and leaves @b unset.
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);
        block_on(r.query(&mut p, "SET @a = 10")).unwrap();
        let orig_val = r
            .new
            .session()
            .vars()
            .state
            .user_vars
            .get_user_var_val("a")
            .expect("@a must be set");
        let orig_tp = r
            .new
            .session()
            .vars()
            .state
            .user_vars
            .get_user_var_type("a");
        assert_eq!(orig_val.get_int64(), 10);

        for sql in [
            "SET @a = 99, @b = 1 + VALUES(id)",
            "SELECT @a := 'str', VALUES(id)",
        ] {
            let _ = block_on(r.query(&mut p, sql));
            if mode == NewStackMode::Fallback {
                assert_eq!(r.last_stmt().engine, Engine::Poc, "{sql}");
            }
            let val = r
                .new
                .session()
                .vars()
                .state
                .user_vars
                .get_user_var_val("a")
                .expect("@a must remain set");
            assert_eq!(
                val.get_int64(),
                10,
                "{mode:?} {sql}: @a value must be preserved"
            );
            assert_eq!(
                r.new
                    .session()
                    .vars()
                    .state
                    .user_vars
                    .get_user_var_type("a"),
                orig_tp,
                "{mode:?} {sql}: @a type must be preserved"
            );
            assert!(
                r.new
                    .session()
                    .vars()
                    .state
                    .user_vars
                    .get_user_var_val("b")
                    .is_none(),
                "{mode:?} {sql}: @b must remain unset"
            );
        }
    }

    // 2. Post-open Blocked in both Fallback and Strict modes:
    //    Even when a statement mutates `@a` and creates `@b` after executors opened before
    //    hitting a `Blocked` boundary, rollback restores both `@a` and `@b`.
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        let orig_tp = tidb_parser::types::FieldType::new(tidb_base::mysql::TypeLonglong);
        let uv = &r.new.session().vars().state.user_vars;
        uv.set_user_var_val("a", tidb_types::datum::new_int_datum(10));
        uv.set_user_var_type("a", orig_tp.clone());
        script.lock().unwrap().answer = Some(Answer::BlockedAfterOpenMutatingUserVars("D12.2"));

        let err = block_on(r.query(&mut p, "SELECT @a := @a + 1")).unwrap_err();
        assert_eq!(err.code, 1235, "{mode:?}");
        assert!(err.message.contains("blocked-by:D12.2"), "{mode:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert!(
            !p.log.iter().any(|l| l.starts_with("run")),
            "{mode:?}: post-open Blocked must not fall back to PoC"
        );

        let val = r
            .new
            .session()
            .vars()
            .state
            .user_vars
            .get_user_var_val("a")
            .expect("@a must remain set after post-open rollback");
        assert_eq!(
            val.get_int64(),
            10,
            "{mode:?}: @a must roll back from 999 to 10"
        );
        assert_eq!(
            r.new
                .session()
                .vars()
                .state
                .user_vars
                .get_user_var_type("a"),
            Some(orig_tp),
            "{mode:?}: @a FieldType must be preserved"
        );
        assert!(
            r.new
                .session()
                .vars()
                .state
                .user_vars
                .get_user_var_val("b")
                .is_none(),
            "{mode:?}: newly written @b must be removed on post-open rollback"
        );
    }
}

#[test]
fn binary_prepare_and_execute_set_user_var() {
    use tidb_sessionctx::exprctx::UserVarsReader as _;

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);

        // 1. COM_STMT_PREPARE("SET @v = ?") must report 1 parameter and 0 result columns,
        //    execute on the new stack, and store `"abc"` with `utf8mb4` / `utf8mb4_bin`.
        let info = block_on(r.prepare(&mut p, 1, "SET @v = ?")).unwrap();
        assert_eq!(info.param_count, 1, "{mode:?}");
        assert!(info.columns.is_empty(), "{mode:?}");
        assert!(
            matches!(r.owner(1), Some(Owner::New { .. } | Owner::Both { .. })),
            "{mode:?}: expected new-stack ownership, got {:?}",
            r.owner(1)
        );

        let mut str_payload = Vec::new();
        str_payload.push(3); // lenenc length of "abc"
        str_payload.extend_from_slice(b"abc");
        r.set_execute_raw_params(RawParams {
            null_bitmap: vec![0],
            param_types: vec![tidb_base::mysql::TypeVarString, 0],
            param_values: str_payload,
            bound: vec![None],
        });
        let exec_res = block_on(r.execute(
            &mut p,
            1,
            vec![Param {
                ty: ColumnType::VarString,
                unsigned: false,
                value: Value::Bytes(b"abc".to_vec()),
            }],
        ))
        .unwrap();
        assert!(
            matches!(exec_res, Response::Ok { .. }),
            "{mode:?}: {exec_res:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");

        let Response::Encoded(enc) = block_on(r.query(&mut p, "SELECT @v")).unwrap() else {
            panic!("expected Encoded result set");
        };
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(enc.columns.len(), 1);
        assert_eq!(enc.columns[0].name, "@v");
        assert_eq!(enc.columns[0].column_type, ColumnType::VarString);
        assert_eq!(
            enc.columns[0].charset,
            tidb_mysql_protocol::constants::collation::UTF8MB4_BIN
        );
        assert_eq!(
            decode_text_row(&enc.rows[0], 1),
            vec![Some(b"abc".to_vec())]
        );
        let stored_tp = r
            .new
            .session()
            .vars()
            .state
            .user_vars
            .get_user_var_type("v")
            .expect("@v FieldType must be recorded");
        assert_eq!(stored_tp.get_charset(), "utf8mb4", "{mode:?}");
        assert_eq!(stored_tp.get_collate(), "utf8mb4_bin", "{mode:?}");

        // 2. Multi-parameter `SET @i = ?, @j = ? + 1` must report 2 parameters and write both.
        let info2 = block_on(r.prepare(&mut p, 2, "SET @i = ?, @j = ? + 1")).unwrap();
        assert_eq!(info2.param_count, 2, "{mode:?}");
        assert!(info2.columns.is_empty(), "{mode:?}");

        let mut int_payload = Vec::new();
        int_payload.extend_from_slice(&10i64.to_le_bytes());
        int_payload.extend_from_slice(&20i64.to_le_bytes());
        r.set_execute_raw_params(RawParams {
            null_bitmap: vec![0],
            param_types: vec![
                tidb_base::mysql::TypeLonglong,
                0,
                tidb_base::mysql::TypeLonglong,
                0,
            ],
            param_values: int_payload,
            bound: vec![None, None],
        });
        let exec_res2 = block_on(r.execute(
            &mut p,
            2,
            vec![
                Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(10),
                },
                Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(20),
                },
            ],
        ))
        .unwrap();
        assert!(
            matches!(exec_res2, Response::Ok { .. }),
            "{mode:?}: {exec_res2:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");

        let Response::Encoded(enc2) = block_on(r.query(&mut p, "SELECT @i, @j")).unwrap() else {
            panic!("expected Encoded result set");
        };
        assert_eq!(
            decode_text_row(&enc2.rows[0], 2),
            vec![Some(b"10".to_vec()), Some(b"21".to_vec())]
        );
    }
}

#[test]
fn prepare2_router_precheck_and_unported_inner_stmt_clean_fallback() {
    // 1. Text-protocol PREPARE / EXECUTE / DEALLOCATE route to New.
    for ok in [
        "PREPARE s1 FROM 'SELECT 1'",
        "PREPARE s1 FROM 'SELECT ? + ?'",
        "PREPARE s1 FROM @sql",
        "EXECUTE s1",
        "EXECUTE s1 USING @a, @b",
        "DEALLOCATE PREPARE s1",
        "DROP PREPARE s1",
    ] {
        let stmt = tidb_parser::parse(ok, &tidb_parser::ParseOptions::default())
            .unwrap()
            .stmts
            .remove(0);
        assert_eq!(Router::candidate(&stmt, false, ""), Ok(()), "{ok}");
    }

    // 2. Unported inner SQL (e.g. DDL CREATE TABLE) stops inside PrepareExec::next before
    //    registering `id`, resets `executor_opened = false`, and returns clean 1235 in both
    //    Fallback and Strict modes without triggering `"VS1 router bug"`.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        let mut r = real(mode, &p);
        let err = rt
            .block_on(r.query(
                &mut p,
                "PREPARE s_ddl FROM 'CREATE TABLE sbtest_unported (id INT)'",
            ))
            .expect_err("PREPARE DDL must fail with 1235");
        assert_eq!(err.code, 1235, "{mode:?}: {err:?}");
        assert!(
            !err.message.contains("VS1 router bug"),
            "{mode:?}: must not report post-open router bug: {err:?}"
        );
        assert!(
            !r.new
                .session()
                .vars()
                .state
                .prepared_stmt_name_to_id
                .contains_key("s_ddl"),
            "{mode:?}: blocked PREPARE must not leave s_ddl registered"
        );

        // 3. End-to-end text PREPARE / EXECUTE ... USING / DEALLOCATE through Router.
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SET @k_arg = 2")).unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(&mut p, "PREPARE s_sel FROM 'SELECT ? + 40'"))
                .unwrap(),
            Response::Ok { .. }
        ));
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");

        let Response::Encoded(enc) = rt
            .block_on(r.query(&mut p, "EXECUTE s_sel USING @k_arg"))
            .unwrap()
        else {
            panic!("expected Encoded result set");
        };
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(decode_text_row(&enc.rows[0], 1), vec![Some(b"42".to_vec())]);

        assert!(matches!(
            rt.block_on(r.query(&mut p, "DEALLOCATE PREPARE s_sel"))
                .unwrap(),
            Response::Ok { .. }
        ));
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");

        // 4. Prepared statement with `@a := @a + 1` inside a subquery body is guarded on
        //    EXECUTE by `check_prepared_inner_stmt` (routes to Poc -> 1235, never double-inc).
        assert!(matches!(
            rt.block_on(r.query(
                &mut p,
                "PREPARE s_subq_setvar FROM 'SELECT EXISTS(SELECT @a := @a + 1)'"
            ))
            .unwrap(),
            Response::Ok { .. }
        ));
        let err_subq = rt
            .block_on(r.query(&mut p, "EXECUTE s_subq_setvar"))
            .expect_err("EXECUTE with SetVar in subquery must be guarded");
        assert_eq!(err_subq.code, 1235, "{mode:?}: {err_subq:?}");
        assert!(matches!(
            rt.block_on(r.query(&mut p, "DEALLOCATE PREPARE s_subq_setvar"))
                .unwrap(),
            Response::Ok { .. }
        ));
    }
}

/// Regression test for `#965`: `SHOW WARNINGS` / `SHOW ERRORS` after a new-stack statement
/// resets `@@last_plan_from_cache`, `@@last_plan_from_binding`, `@@last_sql_use_alloc`, and
/// `@@tidb_last_query_info` (both on `LastStmtInfo` and on `SessionVars` inputs to the next
/// `ResetContextOfStmt`) while keeping the previous statement's warnings intact.
#[test]
fn show_warnings_resets_last_plan_from_cache_and_binding() {
    // 1. Direct router check: all per-statement flags reset while warnings stay readable on Engine::New.
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    write_statement_state(r.new.session_mut());
    r.finish_new(&mut p);
    assert!(r.last_stmt().plan_from_cache);
    assert!(r.last_stmt().plan_from_binding);
    assert!(r.last_stmt().use_chunk_alloc);
    assert_eq!(r.last_stmt().query_info.start_ts, 99);

    let (_, rows) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
    assert_eq!(rows.len(), 2);
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(r.last_stmt().warning_count, 2);
    assert_eq!(r.last_stmt().error_count, 1);
    assert_eq!(r.last_stmt().affected_rows, 0);
    assert_eq!(r.last_stmt().found_rows, 2);
    assert!(!r.last_stmt().plan_from_cache, "@@last_plan_from_cache");
    assert!(!r.last_stmt().plan_from_binding, "@@last_plan_from_binding");
    assert!(!r.last_stmt().use_chunk_alloc, "@@last_sql_use_alloc");
    assert_eq!(r.last_stmt().query_info.txn_scope, "global");
    assert_eq!(r.last_stmt().query_info.start_ts, 0);
    assert!(r.last_stmt().query_info.err_msg.is_empty());
    // Underlying SessionVars inputs for the next new-stack ResetContextOfStmt are also cleared.
    let vars = r.new.session().vars();
    assert!(!vars.found_in_plan_cache);
    assert!(!vars.found_in_binding);
    assert!(!vars.stmt_ctx().get_use_chunk_alloc_status());
    assert!(!vars.stmt_ctx().in_select_stmt);

    // A second SHOW WARNINGS still sees the same warnings.
    let (_, rows2) = decode_encoded_rows(block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap());
    assert_eq!(rows2, rows);

    // 2. Real NewStack end-to-end repro from #965 (both Strict and Fallback modes):
    //    `PREPARE z; EXECUTE z; EXECUTE z; SHOW WARNINGS; SELECT @@last_plan_from_cache` -> 0.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let sbtest_is = sbtest_info_schema();
    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        tidb_sessionctx::variable::tidb_vars::EnableMDL
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut()
            .set_domain_info_schema(Arc::clone(&sbtest_is));
        let cache = Arc::new(
            tidb_planner::core::plan_cache_instance::new_instance_plan_cache(90 << 20, 100 << 20),
        );
        new.session_mut().set_instance_plan_cache(Some(cache as _));
        new.session_mut().vars_mut().enable_prepared_plan_cache = true;
        let mut r = Router::new(mode, Box::new(new), &p.values());

        assert!(matches!(
            rt.block_on(r.query(&mut p, "SET @a = 1")).unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(
                &mut p,
                "PREPARE z FROM 'SELECT id FROM test.sbtest1 WHERE id = ?'"
            ))
            .unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(&mut p, "EXECUTE z USING @a")).unwrap(),
            Response::Encoded(_)
        ));
        // Second EXECUTE hits the prepared plan cache.
        assert!(matches!(
            rt.block_on(r.query(&mut p, "EXECUTE z USING @a")).unwrap(),
            Response::Encoded(_)
        ));
        assert!(
            r.last_stmt().plan_from_cache,
            "{mode:?}: second EXECUTE must hit plan cache"
        );
        // Directly after EXECUTE, SELECT @@last_plan_from_cache returns 1.
        let Response::Encoded(enc_hit) = rt
            .block_on(r.query(&mut p, "SELECT @@last_plan_from_cache"))
            .unwrap()
        else {
            panic!("{mode:?}: expected Encoded for SELECT @@last_plan_from_cache");
        };
        assert_eq!(
            decode_text_row(&enc_hit.rows[0], 1),
            vec![Some(b"1".to_vec())],
            "{mode:?}: before SHOW WARNINGS"
        );

        // Execute again (plan cache hit), run SHOW WARNINGS / SHOW ERRORS, then read
        // @@last_plan_from_cache -> must be 0, matching Go v8.5.8.
        for diag_stmt in ["SHOW WARNINGS", "SHOW ERRORS"] {
            assert!(matches!(
                rt.block_on(r.query(&mut p, "EXECUTE z USING @a")).unwrap(),
                Response::Encoded(_)
            ));
            assert!(r.last_stmt().plan_from_cache, "{mode:?} ({diag_stmt})");
            assert!(matches!(
                rt.block_on(r.query(&mut p, diag_stmt)).unwrap(),
                Response::Encoded(_)
            ));
            let Response::Encoded(enc_after) = rt
                .block_on(r.query(
                    &mut p,
                    "SELECT @@last_plan_from_cache, @@tidb_last_query_info",
                ))
                .unwrap()
            else {
                panic!("{mode:?}: expected Encoded after {diag_stmt}");
            };
            let row = decode_text_row(&enc_after.rows[0], 2);
            assert_eq!(row[0], Some(b"0".to_vec()), "{mode:?}: after {diag_stmt}");
            let qi_str = String::from_utf8(row[1].clone().unwrap()).unwrap();
            assert!(
                qi_str.contains("\"txn_scope\":\"global\"") && qi_str.contains("\"start_ts\":0"),
                "{mode:?}: after {diag_stmt}, unexpected @@tidb_last_query_info: {qi_str}"
            );
        }

        // Inside an explicit transaction, SHOW WARNINGS preserves `txn_scope` and the active
        // transaction's `start_ts` in `@@tidb_last_query_info`, matching Go's `recordLastQueryInfo`.
        assert!(matches!(
            rt.block_on(r.query(&mut p, "BEGIN")).unwrap(),
            Response::Ok { .. }
        ));
        let txn_start_ts = r.new.session().vars().state.txn_ctx.start_ts;
        assert!(txn_start_ts > 0, "{mode:?}: BEGIN must assign start_ts");
        assert!(matches!(
            rt.block_on(r.query(&mut p, "EXECUTE z USING @a")).unwrap(),
            Response::Encoded(_)
        ));
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SHOW WARNINGS")).unwrap(),
            Response::Encoded(_)
        ));
        let Response::Encoded(enc_txn) = rt
            .block_on(r.query(
                &mut p,
                "SELECT @@last_plan_from_cache, @@tidb_last_query_info",
            ))
            .unwrap()
        else {
            panic!("{mode:?}: expected Encoded in txn after SHOW WARNINGS");
        };
        let row_txn = decode_text_row(&enc_txn.rows[0], 2);
        assert_eq!(row_txn[0], Some(b"0".to_vec()), "{mode:?}: in txn");
        let qi_txn = String::from_utf8(row_txn[1].clone().unwrap()).unwrap();
        assert!(
            qi_txn.contains("\"txn_scope\":\"global\"")
                && qi_txn.contains(&format!("\"start_ts\":{txn_start_ts}")),
            "{mode:?}: in txn after SHOW WARNINGS, unexpected @@tidb_last_query_info: {qi_txn}"
        );
        assert!(matches!(
            rt.block_on(r.query(&mut p, "COMMIT")).unwrap(),
            Response::Ok { .. }
        ));
    }
}

/// Regression & E2E test for `#978` / `#979`:
/// - `COM_STMT_PREPARE` and SQL-text `PREPARE` of `SELECT ... FOR UPDATE` (both PointGet and
///   non-PointGet shapes, plus `NOWAIT`/`WAIT n`/`OF tbl`) succeed with Go-exact column/param
///   metadata, fail with `1235` at `EXECUTE` outside a txn (and `1792` inside a read-only txn),
///   and leave the connection usable.
/// - `COM_STMT_PREPARE` and SQL-text `PREPARE` of parsed DML (`INSERT`/`REPLACE`/`UPDATE`/`DELETE`)
///   succeed with `columns = []`, exact `param_count`, and `0` warnings, fail with `1235` at
///   `EXECUTE` outside a txn (`1210` on wrong param count, `1792` inside a read-only txn), and
///   leave the connection usable.
#[test]
fn prepare_locking_reads_and_dml_succeed_with_metadata_and_reject_at_execute() {
    let int_param = |n: i64| Param {
        ty: ColumnType::LongLong,
        unsigned: false,
        value: Value::Int(n),
    };
    let raw_i64s = |vals: &[i64]| {
        let mut param_types = Vec::with_capacity(vals.len() * 2);
        let mut param_values = Vec::with_capacity(vals.len() * 8);
        for &v in vals {
            param_types.push(tidb_base::mysql::TypeLonglong);
            param_types.push(0);
            param_values.extend_from_slice(&v.to_le_bytes());
        }
        RawParams {
            null_bitmap: vec![0; vals.len().div_ceil(8)],
            param_types,
            param_values,
            bound: vec![None; vals.len()],
        }
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let sbtest_is = sbtest_info_schema();
    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        tidb_sessionctx::variable::tidb_vars::EnableMDL
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
        new.session_mut()
            .set_domain_info_schema(Arc::clone(&sbtest_is));
        let mut r = Router::new(mode, Box::new(new), &p.values());

        // 1. Baseline plain SELECT metadata vs SELECT ... FOR UPDATE (PointGet + non-PointGet +
        //    NOWAIT / WAIT / OF tbl): column metadata and param_count must match byte-for-byte.
        let plain_pg = rt
            .block_on(r.prepare(&mut p, 100, "SELECT id, c FROM sbtest1 WHERE id = ?"))
            .unwrap();
        for (idx, sql) in [
            "SELECT id, c FROM sbtest1 WHERE id = ? FOR UPDATE",
            "SELECT id, c FROM sbtest1 WHERE id = ? FOR UPDATE NOWAIT",
            "SELECT id, c FROM sbtest1 WHERE id = ? FOR UPDATE WAIT 5",
            "SELECT id, c FROM sbtest1 WHERE id = ? FOR UPDATE OF sbtest1",
        ]
        .into_iter()
        .enumerate()
        {
            let stmt_id = 101 + idx as u32;
            let lock_info = rt.block_on(r.prepare(&mut p, stmt_id, sql)).unwrap();
            assert_eq!(
                lock_info.param_count, plain_pg.param_count,
                "{mode:?} {sql}"
            );
            assert_eq!(lock_info.columns, plain_pg.columns, "{mode:?} {sql}");
            assert_eq!(r.last_stmt().warning_count, 0, "{mode:?} {sql}");

            // EXECUTE outside a transaction must return 1235 (even for PointGet shape).
            r.set_execute_raw_params(raw_i64s(&[1]));
            let err = rt
                .block_on(r.execute(&mut p, stmt_id, vec![int_param(1)]))
                .unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?} execute {sql}: {err:?}");
            r.close(&mut p, stmt_id);
        }

        // Non-PointGet locking read (ORDER BY ... LIMIT 1 FOR UPDATE, TPC-C Delivery shape).
        let plain_scan = rt
            .block_on(r.prepare(
                &mut p,
                110,
                "SELECT id, c FROM sbtest1 WHERE id > ? ORDER BY id ASC LIMIT 1",
            ))
            .unwrap();
        let lock_scan = rt
            .block_on(r.prepare(
                &mut p,
                111,
                "SELECT id, c FROM sbtest1 WHERE id > ? ORDER BY id ASC LIMIT 1 FOR UPDATE",
            ))
            .unwrap();
        assert_eq!(lock_scan.param_count, plain_scan.param_count, "{mode:?}");
        assert_eq!(lock_scan.columns, plain_scan.columns, "{mode:?}");
        r.set_execute_raw_params(raw_i64s(&[0]));
        let err = rt
            .block_on(r.execute(&mut p, 111, vec![int_param(0)]))
            .unwrap_err();
        assert_eq!(err.code, 1235, "{mode:?} non-PointGet execute: {err:?}");
        r.close(&mut p, 111);

        // Locking read PREPARE still validates tables/columns & LOCK IN SHARE MODE noop as Go does.
        let e_notbl = rt
            .block_on(r.prepare(
                &mut p,
                112,
                "SELECT id FROM no_such_tbl WHERE id = ? FOR UPDATE",
            ))
            .unwrap_err();
        assert_eq!(e_notbl.code, 1146, "{mode:?}: {e_notbl:?}");
        let e_share = rt
            .block_on(r.prepare(
                &mut p,
                113,
                "SELECT id FROM sbtest1 WHERE id = ? LOCK IN SHARE MODE",
            ))
            .unwrap_err();
        assert_eq!(e_share.code, 1235, "{mode:?}: {e_share:?}");

        // 2. Binary COM_STMT_PREPARE of INSERT / REPLACE / UPDATE / DELETE: 0 columns, exact
        //    param_count, 0 warnings; EXECUTE -> 1235 outside txn; syntax error -> 1064.
        let dml_cases = [
            (
                120u32,
                "UPDATE sbtest1 SET c = ? WHERE id = ?",
                2u16,
                vec![1i64, 1],
            ),
            (
                121,
                "INSERT INTO sbtest1 (id, c) VALUES (?, ?), (?, ?)",
                4,
                vec![1, 2, 3, 4],
            ),
            (
                122,
                "REPLACE INTO sbtest1 (id, c) VALUES (?, ?)",
                2,
                vec![1, 2],
            ),
            (
                123,
                "DELETE FROM sbtest1 WHERE (id, c) IN ((?, ?), (?, ?))",
                4,
                vec![1, 2, 3, 4],
            ),
        ];
        for (stmt_id, sql, want_params, args) in dml_cases {
            let info = rt.block_on(r.prepare(&mut p, stmt_id, sql)).unwrap();
            assert_eq!(info.param_count, want_params, "{mode:?} {sql}");
            assert!(info.columns.is_empty(), "{mode:?} {sql}");
            assert_eq!(r.last_stmt().warning_count, 0, "{mode:?} {sql}");

            r.set_execute_raw_params(raw_i64s(&args));
            let params: Vec<Param> = args.iter().map(|&v| int_param(v)).collect();
            let err = rt.block_on(r.execute(&mut p, stmt_id, params)).unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?} execute {sql}: {err:?}");
            r.close(&mut p, stmt_id);
        }
        let e_syn = rt
            .block_on(r.prepare(&mut p, 124, "UPDATE sbtest1 SET"))
            .unwrap_err();
        assert_eq!(e_syn.code, 1064, "{mode:?}: {e_syn:?}");

        // R66 (#979): syntactically valid DML referencing a nonexistent table/column defers
        // table/column/privilege checks from PREPARE (Go 1146/1054/1142) to EXECUTE (1235).
        let deferred = rt
            .block_on(r.prepare(
                &mut p,
                125,
                "UPDATE no_such_tbl SET no_such_col = ? WHERE id = ?",
            ))
            .unwrap();
        assert_eq!(deferred.param_count, 2, "{mode:?}");
        assert!(deferred.columns.is_empty(), "{mode:?}");
        r.set_execute_raw_params(raw_i64s(&[1, 2]));
        let deferred_err = rt
            .block_on(r.execute(&mut p, 125, vec![int_param(1), int_param(2)]))
            .unwrap_err();
        assert_eq!(deferred_err.code, 1235, "{mode:?}: {deferred_err:?}");
        r.close(&mut p, 125);

        // 3. Connection stays completely usable after rejected executes (plain SELECT + prepared).
        r.set_execute_raw_params(raw_i64s(&[1]));
        let ok_exec = rt
            .block_on(r.execute(&mut p, 100, vec![int_param(1)]))
            .unwrap();
        assert!(matches!(ok_exec, Response::Encoded(_)), "{mode:?}");
        let ok_q = rt
            .block_on(r.query(&mut p, "SELECT id FROM sbtest1 WHERE id = 1"))
            .unwrap();
        assert!(matches!(ok_q, Response::Encoded(_)), "{mode:?}");

        // 4. SQL-text PREPARE / EXECUTE ... USING / DEALLOCATE for locking read & DML, both
        //    outside and inside a read-only transaction (1235 outside, 1792 inside, 1210 on bad
        //    param count).
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SET @p1 = 1, @p2 = 2"))
                .unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(
                &mut p,
                "PREPARE s_lock FROM 'SELECT id, c FROM sbtest1 WHERE id = ? FOR UPDATE'"
            ))
            .unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(
                &mut p,
                "PREPARE s_upd FROM 'UPDATE sbtest1 SET c = ? WHERE id = ?'"
            ))
            .unwrap(),
            Response::Ok { .. }
        ));
        let e_lock_txt = rt
            .block_on(r.query(&mut p, "EXECUTE s_lock USING @p1"))
            .unwrap_err();
        assert_eq!(e_lock_txt.code, 1235, "{mode:?}: {e_lock_txt:?}");
        let e_upd_cnt = rt
            .block_on(r.query(&mut p, "EXECUTE s_upd USING @p1"))
            .unwrap_err();
        assert_eq!(e_upd_cnt.code, 8112, "{mode:?}: {e_upd_cnt:?}");
        let e_upd_txt = rt
            .block_on(r.query(&mut p, "EXECUTE s_upd USING @p1, @p2"))
            .unwrap_err();
        assert_eq!(e_upd_txt.code, 1235, "{mode:?}: {e_upd_txt:?}");

        assert!(matches!(
            rt.block_on(r.query(&mut p, "BEGIN")).unwrap(),
            Response::Ok { .. }
        ));
        let e_lock_ro = rt
            .block_on(r.query(&mut p, "EXECUTE s_lock USING @p1"))
            .unwrap_err();
        assert_eq!(
            (e_lock_ro.code, e_lock_ro.state),
            (1792, "25006"),
            "{mode:?}"
        );
        let e_upd_ro = rt
            .block_on(r.query(&mut p, "EXECUTE s_upd USING @p1, @p2"))
            .unwrap_err();
        assert_eq!((e_upd_ro.code, e_upd_ro.state), (1792, "25006"), "{mode:?}");
        assert!(r.new.session().vars().in_txn(), "{mode:?}");
        assert!(matches!(
            rt.block_on(r.query(&mut p, "COMMIT")).unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(&mut p, "DEALLOCATE PREPARE s_lock"))
                .unwrap(),
            Response::Ok { .. }
        ));
        assert!(matches!(
            rt.block_on(r.query(&mut p, "DEALLOCATE PREPARE s_upd"))
                .unwrap(),
            Response::Ok { .. }
        ));
        // Connection still usable after all of the above.
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SELECT 42")).unwrap(),
            Response::Encoded(_)
        ));
    }
}

/// Regression test for `#1030` W4 (`sessionctx/setvar:26`): `SHOW WARNINGS` (and any other
/// PoC-routed statement such as `SET`) after a new-stack `SELECT /*+ set_var(...) */` must
/// first flush `stmt_ctx.set_var_hint_restore` just like Go's `ResetContextOfStmt`
/// (`pkg/executor/select.go:934-940`).
#[test]
fn show_warnings_and_poc_set_flush_set_var_hint_restore() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.show_warnings_enabled = true;
        p.values.current_db = Some("test".into());
        let new = NewSession::new_with_empty_store(compiled_defaults_cache());
        let mut r = Router::new(mode, Box::new(new), &p.values());

        // 1. `set_var(tidb_partition_prune_mode="static")` transitions dynamic -> static
        //    (emitting 2 warnings) and records the restore entry `-> dynamic`.
        let Ok(Response::Encoded(enc)) = rt.block_on(r.query(
            &mut p,
            "select /*+ set_var(tidb_partition_prune_mode=\"static\") */ @@tidb_partition_prune_mode",
        )) else {
            panic!("{mode:?}: expected Encoded result from set_var SELECT");
        };
        assert_eq!(
            enc.warnings, 2,
            "{mode:?}: EOF warning count before restore"
        );

        // 2. `SHOW WARNINGS` must restore `tidb_partition_prune_mode` -> `dynamic` first
        //    (emitting 2 more warnings) and return all 4 warnings, updating `@@warning_count`.
        let (_, w_rows) = decode_encoded_rows(
            rt.block_on(r.query(&mut p, "SHOW WARNINGS"))
                .unwrap_or_else(|e| panic!("{mode:?}: SHOW WARNINGS failed: {e:?}")),
        );
        assert_eq!(
            w_rows.len(),
            4,
            "{mode:?}: SHOW WARNINGS should include restore warnings: {w_rows:?}"
        );
        assert_eq!(r.last_stmt().warning_count, 4, "{mode:?}");
        assert_eq!(
            r.new
                .session()
                .vars()
                .get_system_var("tidb_partition_prune_mode")
                .0,
            "dynamic",
            "{mode:?}: variable must be restored after SHOW WARNINGS"
        );
        assert!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .set_var_hint_restore
                .is_none(),
            "{mode:?}: restore map must be cleared"
        );

        // 3. A second `SHOW WARNINGS` must return the exact same 4 warnings (no duplicate restore).
        let (_, w_rows2) = decode_encoded_rows(
            rt.block_on(r.query(&mut p, "SHOW WARNINGS"))
                .unwrap_or_else(|e| panic!("{mode:?}: second SHOW WARNINGS failed: {e:?}")),
        );
        assert_eq!(w_rows2, w_rows, "{mode:?}");

        // 4. `set_var(...)` followed immediately by PoC `SET` must flush the restore BEFORE
        //    applying `SET`, so a subsequent new-stack statement does not clobber the `SET`.
        assert!(matches!(
            rt.block_on(r.query(
                &mut p,
                "select /*+ set_var(tidb_partition_prune_mode=\"static\") */ @@tidb_partition_prune_mode",
            ))
            .unwrap(),
            Response::Encoded(_)
        ));
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SET @@tidb_partition_prune_mode = 'static'"))
                .unwrap(),
            Response::Ok { .. }
        ));
        assert!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .set_var_hint_restore
                .is_none(),
            "{mode:?}: PoC SET must have cleared set_var_hint_restore"
        );
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SELECT @@tidb_partition_prune_mode"))
                .unwrap(),
            Response::Encoded(_)
        ));
        assert_eq!(
            r.new
                .session()
                .vars()
                .get_system_var("tidb_partition_prune_mode")
                .0,
            "static",
            "{mode:?}: explicit SET after set_var must not be overwritten by stale restore"
        );

        // Reset back to dynamic before testing failing PoC-path statements.
        assert!(matches!(
            rt.block_on(r.query(&mut p, "SET @@tidb_partition_prune_mode = 'dynamic'"))
                .unwrap(),
            Response::Ok { .. }
        ));

        // 5. `set_var(...)` SELECT followed by a failing PoC-path statement (early return in
        //    `run_poc_stmt` such as `param_in_query` or `lower_statement_bytes` error, or
        //    strict-mode `NotRun::Blocked`): must flush the restore immediately so
        //    the variable does not stay overridden, and a subsequent `SHOW WARNINGS` /
        //    `@@warning_count` must not overwrite `self.last` with stale new-stack counts (4).
        let failing_stmts: &[&str] = match mode {
            NewStackMode::Strict => &["SELECT ?", "INSERT INTO t VALUES (1)", "SHOW BACKUPS"],
            NewStackMode::Fallback | NewStackMode::Off => &["SELECT ?", "INSERT INTO t VALUES (1)"],
        };
        for bad_sql in failing_stmts {
            assert!(matches!(
                rt.block_on(r.query(
                    &mut p,
                    "select /*+ set_var(tidb_partition_prune_mode=\"static\") */ @@tidb_partition_prune_mode",
                ))
                .unwrap(),
                Response::Encoded(_)
            ));
            assert!(
                rt.block_on(r.query(&mut p, bad_sql)).is_err(),
                "{mode:?}: expected error for {bad_sql}"
            );
            assert_eq!(
                r.new
                    .session()
                    .vars()
                    .get_system_var("tidb_partition_prune_mode")
                    .0,
                "dynamic",
                "{mode:?}: {bad_sql} must flush set_var restore even when failing early"
            );
            assert!(
                r.new
                    .session()
                    .vars()
                    .stmt_ctx()
                    .set_var_hint_restore
                    .is_none(),
                "{mode:?}: {bad_sql} must clear set_var_hint_restore"
            );
            assert_eq!(r.last_stmt().engine, Engine::Poc, "{mode:?} {bad_sql}");
            let failed_warn_cnt = r.last_stmt().warning_count;
            let failed_err_cnt = r.last_stmt().error_count;
            // `SHOW WARNINGS` runs on the PoC engine and must preserve the failed statement's
            // counts rather than clobbering `self.last` with the previous new-stack's 4 warnings.
            assert!(
                rt.block_on(r.query(&mut p, "SHOW WARNINGS")).is_ok(),
                "{mode:?} {bad_sql}"
            );
            assert_eq!(
                (r.last_stmt().warning_count, r.last_stmt().error_count),
                (failed_warn_cnt, failed_err_cnt),
                "{mode:?} {bad_sql}: SHOW WARNINGS must not overwrite self.last with stale new-stack counts"
            );
            assert_ne!(
                r.last_stmt().warning_count,
                4,
                "{mode:?} {bad_sql}: stale new-stack warning count leaked"
            );
            assert!(matches!(
                rt.block_on(r.query(&mut p, "SELECT @@warning_count"))
                    .unwrap(),
                Response::Encoded(_)
            ));
            assert_eq!(
                r.new.session().vars().sys_warning_count,
                failed_warn_cnt,
                "{mode:?} {bad_sql}: @@warning_count must reflect the failed statement, not stale new-stack restore"
            );
        }
    }
}

/// The two `SET_VAR` statements of the imported differential corpus (#1027): the statement
/// itself carries the warnings of Go's two `SetSystemVarWithOldValAsRet` calls (the body of
/// `Optimize` and its deferred "SetVars hints for cached plans" loop,
/// `pkg/planner/optimize.go:195-201, 220-227`), and `SHOW WARNINGS` adds those of the restore
/// that `ResetContextOfStmt` runs first (`pkg/executor/select.go:934-940, 1171-1174`):
/// Go v8.5.8 shows 4 and 3 warnings.
#[test]
fn set_var_hint_warning_counts_of_imported_corpus() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // (statement, warnings of the statement, rows of the SHOW WARNINGS after it)
    let cases: &[(&str, u16, &[&str])] = &[
        (
            "select /*+ set_var(tidb_partition_prune_mode=static) */ 1",
            2,
            &[
                "static prune mode is deprecated and will be removed in the future release.",
                "static prune mode is deprecated and will be removed in the future release.",
                "Please analyze all partition tables again for consistency between partition and global stats",
                "Please avoid setting partition prune mode to dynamic at session level and set partition prune mode to dynamic at global level",
            ],
        ),
        (
            "select /*+ set_var(tidb_index_merge_intersection_concurrency=2) */ @@tidb_index_merge_intersection_concurrency",
            2,
            &[
                "'tidb_index_merge_intersection_concurrency' is deprecated and will be removed in a future release. Please use tidb_executor_concurrency instead",
                "'tidb_index_merge_intersection_concurrency' is deprecated and will be removed in a future release. Please use tidb_executor_concurrency instead",
                "'tidb_index_merge_intersection_concurrency' is deprecated and will be removed in a future release. Please use tidb_executor_concurrency instead",
            ],
        ),
    ];
    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        for (sql, stmt_warnings, shown) in cases {
            let mut p = poc();
            p.show_warnings_enabled = true;
            p.values.current_db = Some("test".into());
            let new = NewSession::new_with_empty_store(compiled_defaults_cache());
            let mut r = Router::new(mode, Box::new(new), &p.values());

            let Ok(Response::Encoded(enc)) = rt.block_on(r.query(&mut p, sql)) else {
                panic!("{mode:?}: expected an encoded result from {sql}");
            };
            assert_eq!(enc.warnings, *stmt_warnings, "{mode:?}: {sql}");
            assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}: {sql}");

            let (_, w_rows) = decode_encoded_rows(
                rt.block_on(r.query(&mut p, "SHOW WARNINGS"))
                    .unwrap_or_else(|e| panic!("{mode:?}: SHOW WARNINGS after {sql}: {e:?}")),
            );
            let msgs: Vec<String> = w_rows
                .iter()
                .map(|row| {
                    row[2]
                        .clone()
                        .unwrap_or_else(|| panic!("{mode:?}: NULL message column"))
                })
                .collect();
            assert_eq!(msgs, *shown, "{mode:?}: SHOW WARNINGS after {sql}");
            assert_eq!(
                r.last_stmt().warning_count,
                i64::try_from(shown.len()).unwrap(),
                "{mode:?}: {sql}"
            );
        }
    }
}

/// Nested unported functions rejected by `ast_precheck` (issue #983): the 1235 error must name
/// the actual unported inner function rather than an already-ported outer function or a PoC
/// lowering gap, while preserving routing (still `Route::Poc(Reason::Ast("function not ported"))`,
/// no new-stack execution, PoC-supported 0-arg functions still succeed, non-1235 and Go-ported
/// 1235 errors stay untouched).
#[test]
fn nested_unported_function_1235_names_inner_function() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    for mode in [NewStackMode::Fallback, NewStackMode::Strict] {
        // 1. Nested unported functions in COM_QUERY (buffered) across SELECT / EXPLAIN / SET / SHOW.
        let cases = [
            ("SELECT coercibility(nextval(seq))", "function nextval"),
            ("SELECT coercibility(NEXTVAL(seq))", "function nextval"),
            ("SELECT collation(nextval(seq))", "function nextval"),
            (
                "SELECT coercibility(lower(nextval(seq)))",
                "function nextval",
            ),
            ("SELECT coercibility(1 + nextval(seq))", "function nextval"),
            (
                "EXPLAIN SELECT coercibility(nextval(seq))",
                "function nextval",
            ),
            ("SET @v = coercibility(nextval(seq))", "function nextval"),
            (
                "SHOW TABLES WHERE coercibility(nextval(seq)) = 1",
                "function nextval",
            ),
        ];
        for (sql, expected_what) in cases {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);

            // Routing result is unchanged: precheck still returns Reason::Ast("function not ported").
            let stmt = parse(sql);
            assert_eq!(
                r.route(&stmt, &p, false),
                Route::Poc(Reason::Ast("function not ported")),
                "{mode:?}: {sql}"
            );

            let err = rt.block_on(r.query(&mut p, sql)).unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: {sql}: {err:?}");
            assert_eq!(
                err.message,
                format!("This version of TiDB doesn't yet support '{expected_what}'"),
                "{mode:?}: {sql}"
            );
            assert_eq!(
                r.new_stack().executed_stmts(),
                0,
                "{mode:?}: must not execute on new stack: {sql}"
            );
        }

        // 2. Streaming COM_QUERY path produces the exact same 1235 attribution.
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);
            let sql = "SELECT coercibility(nextval(seq))";
            let stmt = parse(sql);
            let qstmt = tidb_server::driver::QueryStmt {
                node: Box::new(stmt),
                raw_sql: sql.to_owned(),
                orig_bytes: sql.as_bytes().to_vec(),
                client_enc: tidb_parser::gocharset::encoding::Encoding::UTF8,
            };
            let outcome = rt.block_on(r.try_query_streaming(
                &mut p,
                qstmt,
                None,
                Duration::ZERO,
                Duration::ZERO,
            ));
            let StreamingOutcome::Poc(Err(err)) = outcome else {
                panic!("{mode:?}: expected StreamingOutcome::Poc(Err(..))");
            };
            assert_eq!(err.code, 1235, "{mode:?}: {err:?}");
            assert_eq!(
                err.message, "This version of TiDB doesn't yet support 'function nextval'",
                "{mode:?}: streaming path"
            );
            assert_eq!(r.new_stack().executed_stmts(), 0);
        }

        // 3. Ported 0-arg info functions (e.g. SELECT USER(), DATABASE(), FORMAT_BYTES(1024))
        //    now execute on the new stack; PoC-rejected unported known functions attribute their
        //    PoC 1235 to the function name; unknown functions return 1305; non-1235 and Go-ported
        //    1235 errors stay untouched.
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);
            assert!(
                rt.block_on(r.query(&mut p, "SELECT USER(), CURRENT_USER(), DATABASE(), FORMAT_BYTES(1024), LAST_INSERT_ID()")).is_ok(),
                "{mode:?}: ported MISC5a info functions must succeed on the new stack"
            );
            assert_eq!(
                r.new_stack().executed_stmts(),
                1,
                "{mode:?}: MISC5a info functions must execute on the new stack"
            );

            // PoC-originated 1235 (`source_err: None`) from `poc.run` is attributed to the function.
            p.select_err = Some(SqlError::not_supported(
                "this expression in a SELECT without FROM",
            ));
            let err = rt
                .block_on(r.query(&mut p, "SELECT `nextval`()"))
                .unwrap_err();
            assert_eq!(err.code, 1235);
            assert_eq!(
                err.message, "This version of TiDB doesn't yet support 'function nextval'",
                "{mode:?}: PoC 1235 from poc.run"
            );

            // Non-1235 error from PoC is preserved untouched.
            p.select_err = Some(SqlError::new(1146, "Table 'test.t' doesn't exist"));
            let err = rt
                .block_on(r.query(&mut p, "SELECT `nextval`() FROM t"))
                .unwrap_err();
            assert_eq!(err.code, 1146);
            assert_eq!(err.message, "Table 'test.t' doesn't exist");

            // Go-ported 1235 (`source_err: Some(..)`) is preserved untouched.
            let go_1235 = tidb_base::dbterror::plannererrors::ErrNotSupportedYet
                .gen_with_stack_by_args(vec![tidb_base::gofmt::Arg::from("go-ported feature")]);
            p.select_err = Some(sql_error(&go_1235));
            let err = rt
                .block_on(r.query(&mut p, "SELECT `nextval`()"))
                .unwrap_err();
            assert_eq!(err.code, 1235);
            assert_eq!(
                err.message,
                "This version of TiDB doesn't yet support 'go-ported feature'"
            );
            assert!(err.source_err.is_some());
        }

        // 4. Non-function AST precheck rejections keep PoC's original 1235 message.
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);
            let err = rt
                .block_on(r.query(&mut p, "SELECT c FROM t FOR UPDATE"))
                .unwrap_err();
            assert_eq!(err.code, 1235);
            assert_eq!(
                err.message,
                "This version of TiDB doesn't yet support 'locking reads (FOR UPDATE/SHARE)'"
            );
        }

        // 5. Binary COM_STMT_PREPARE and COM_STMT_EXECUTE paths.
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);

            let err = rt
                .block_on(r.prepare(&mut p, 1, "SELECT coercibility(nextval(seq))"))
                .unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: COM_STMT_PREPARE");
            assert_eq!(
                err.message, "This version of TiDB doesn't yet support 'function nextval'",
                "{mode:?}: COM_STMT_PREPARE"
            );

            // 0-arg unported function prepared on PoC succeeds at PREPARE; PoC 1235 at EXECUTE
            // attributes the refusal to the unported function.
            rt.block_on(r.prepare(&mut p, 2, "SELECT `nextval`()"))
                .unwrap();
            assert_eq!(
                r.owner(2),
                Some(&Owner::Poc(Reason::Ast("function not ported")))
            );
            p.select_err = Some(SqlError::not_supported(
                "this expression in a SELECT without FROM",
            ));
            let err = rt.block_on(r.execute(&mut p, 2, vec![])).unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: COM_STMT_EXECUTE");
            assert_eq!(
                err.message, "This version of TiDB doesn't yet support 'function nextval'",
                "{mode:?}: COM_STMT_EXECUTE"
            );
        }

        // 6. Binary COM_STMT_PREPARE for an unported inner function (`nextval`) and ported SELECT DATABASE().
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let mut r = real(mode, &p);

            let err = rt
                .block_on(r.prepare(&mut p, 1, "SELECT collation(nextval(seq))"))
                .unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: COM_STMT_PREPARE nextval");
            assert_eq!(
                err.message, "This version of TiDB doesn't yet support 'function nextval'",
                "{mode:?}: COM_STMT_PREPARE nextval"
            );

            // Ported `SELECT DATABASE()` prepares and executes on the new stack cleanly
            // (`Owner::Both` because both the new stack and PoC can prepare it).
            rt.block_on(r.prepare(&mut p, 2, "SELECT DATABASE()"))
                .unwrap();
            assert!(matches!(
                r.owner(2),
                Some(Owner::New { .. } | Owner::Both { .. })
            ));
            assert!(rt.block_on(r.execute(&mut p, 2, vec![])).is_ok());
        }

        // 7. Inside an active new-stack transaction, 1235 on COM_QUERY, COM_STMT_PREPARE, and
        //    COM_STMT_EXECUTE (Owner::Poc) names the inner unported function and keeps the txn
        //    intact without falling back to PoC.
        {
            let mut p = poc();
            p.values.current_db = Some("test".into());
            let new = NewSession::new_with_empty_store(compiled_defaults_cache());
            let mut r = Router::new(mode, Box::new(new), &p.values());

            // Prepare a PoC-owned 0-arg unported function before BEGIN.
            rt.block_on(r.prepare(&mut p, 1, "SELECT `nextval`()"))
                .unwrap();
            assert_eq!(
                r.owner(1),
                Some(&Owner::Poc(Reason::Ast("function not ported")))
            );

            rt.block_on(r.query(&mut p, "BEGIN")).unwrap();
            assert!(r.new_stack().session().vars().in_txn());

            let err = rt
                .block_on(r.query(&mut p, "SELECT coercibility(nextval(seq))"))
                .unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: in_new_txn query");
            assert_eq!(
                err.message,
                "This version of TiDB doesn't yet support 'function nextval inside an active read-only transaction on the new stack'",
                "{mode:?}: in_new_txn query"
            );

            let err = rt
                .block_on(r.prepare(&mut p, 2, "SELECT coercibility(nextval(seq))"))
                .unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: in_new_txn prepare");
            assert_eq!(
                err.message,
                "This version of TiDB doesn't yet support 'function nextval inside an active read-only transaction on the new stack'",
                "{mode:?}: in_new_txn prepare"
            );

            let err = rt.block_on(r.execute(&mut p, 1, vec![])).unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?}: in_new_txn execute");
            assert_eq!(
                err.message,
                "This version of TiDB doesn't yet support 'function nextval inside an active read-only transaction on the new stack'",
                "{mode:?}: in_new_txn execute"
            );
            assert!(
                r.new_stack().session().vars().in_txn(),
                "{mode:?}: active txn must remain intact"
            );
        }
    }
}

/// Regression test: `ast_precheck` must only reject a function call as `"function not ported"`
/// when it is an unported Go v8.5.8 built-in (`builtin_registry::lookup(&name).is_some()` and
/// `function_class(&name).is_none()` and unqualified).
/// - `NULLIF` (already ported in `expression_rewriter`) routes to the new stack and evaluates.
/// - Non-existent Go v8.5.8 functions (e.g. `uuid_version`, `uuid_timestamp`, `no_such_function`)
///   and schema-qualified calls (`test.database()`) route to the new stack and return Go's exact
///   1305 (`FUNCTION <db>.<name> does not exist`) or 1046 (`No database selected`) error instead of
///   1235.
/// - Genuinely unported Go v8.5.8 built-ins (e.g. `nextval`, `setval`) still route
///   to PoC with `Reason::Ast("function not ported")`, including when nested inside `NULLIF(...)`.
#[test]
fn precheck_admits_nullif_and_nonexistent_functions_for_new_stack() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);

        // 1. NULLIF routes to new stack and evaluates correctly (both COM_QUERY and PREPARE/EXECUTE).
        for sql in [
            "SELECT nullif(3.14, 3.14)",
            "SELECT nullif(3.14, 3.15)",
            "SELECT coalesce(nullif(2, 2), 9)",
        ] {
            assert_eq!(
                r.route(&parse(sql), &p, false),
                Route::New,
                "{mode:?}: {sql}"
            );
        }
        let res_eq = rt
            .block_on(r.query(&mut p, "SELECT nullif(3.14, 3.14)"))
            .unwrap();
        let Response::Encoded(ref rs) = res_eq else {
            panic!("expected Encoded response, got {res_eq:?}");
        };
        assert_eq!(decode_text_row(&rs.rows[0], rs.columns.len()), vec![None]);
        let res_ne = rt
            .block_on(r.query(&mut p, "SELECT coalesce(nullif(2, 2), 9)"))
            .unwrap();
        assert_eq!(encoded_cell(&Ok(res_ne)), b"9");

        rt.block_on(r.prepare(&mut p, 10, "SELECT nullif(3, 4)"))
            .unwrap();
        assert!(matches!(r.owner(10), Some(Owner::New { .. })));
        let ps_res = rt.block_on(r.execute(&mut p, 10, vec![])).unwrap();
        assert!(matches!(ps_res, Response::Encoded(ref enc) if enc.rows.len() == 1));

        // COM_STMT_PREPARE of a non-existent Go v8.5.8 function also returns Go's exact 1305.
        let prep_err = rt
            .block_on(r.prepare(&mut p, 11, "SELECT uuid_version('abc')"))
            .unwrap_err();
        assert_eq!(prep_err.code, 1305, "{mode:?}: {}", prep_err.message);
        assert_eq!(
            prep_err.message, "FUNCTION test.uuid_version does not exist",
            "{mode:?}: COM_STMT_PREPARE 1305"
        );

        // 2. Non-existent Go v8.5.8 functions route to new stack and return Go's exact 1305.
        for (sql, expected_fn) in [
            ("SELECT uuid_version('abc')", "test.uuid_version"),
            ("SELECT UUID_TIMESTAMP('abc')", "test.uuid_timestamp"),
            ("SELECT no_such_function()", "test.no_such_function"),
            ("SELECT test.database()", "test.database"),
        ] {
            assert_eq!(
                r.route(&parse(sql), &p, false),
                Route::New,
                "{mode:?}: {sql}"
            );
            let err = rt.block_on(r.query(&mut p, sql)).unwrap_err();
            assert_eq!(err.code, 1305, "{mode:?}: {sql} -> {}", err.message);
            assert_eq!(
                err.message,
                format!("FUNCTION {expected_fn} does not exist"),
                "{mode:?}: {sql}"
            );
        }

        // 3. Without a selected database, unknown unqualified function returns 1046 (Go parity).
        let mut p_nodb = poc();
        p_nodb.values.current_db = None;
        let new_nodb = NewSession::new_with_empty_store(compiled_defaults_cache());
        let mut r_nodb = Router::new(mode, Box::new(new_nodb), &p_nodb.values());
        let err_nodb = rt
            .block_on(r_nodb.query(&mut p_nodb, "SELECT uuid_version('abc')"))
            .unwrap_err();
        assert_eq!(err_nodb.code, 1046, "{mode:?}: {}", err_nodb.message);

        // 4. Genuinely unported Go v8.5.8 built-ins remain Route::Poc("function not ported"),
        //    including when nested inside NULLIF(...).
        for sql in ["SELECT nextval(seq)", "SELECT nullif(nextval(seq), 1)"] {
            assert_eq!(
                r.route(&parse(sql), &p, false),
                Route::Poc(Reason::Ast("function not ported")),
                "{mode:?}: {sql}"
            );
        }
        // When PoC rejects `SELECT nullif(nextval(seq), 1)` with `'function nullif'`,
        // `attribute_unported_fn_err` must overwrite it with `'function nextval'` since
        // `nullif` is not an unported Go built-in.
        let err_nested = rt
            .block_on(r.query(&mut p, "SELECT nullif(nextval(seq), 1)"))
            .unwrap_err();
        assert_eq!(err_nested.code, 1235, "{mode:?}: {}", err_nested.message);
        assert_eq!(
            err_nested.message, "This version of TiDB doesn't yet support 'function nextval'",
            "{mode:?}: nested unported inside NULLIF"
        );
    }
}

/// Regression test for `bind_new_session_identity` (`poc/session/src/lib.rs`): even when no
/// `PrivilegeManager` is loaded (`privilege_manager = None`), the new-stack session receives
/// `user` and `active_roles` so `CURRENT_USER()`, `USER()`, and `CURRENT_ROLE()` succeed on
/// the strict new stack instead of failing with "Missing session variable".
#[test]
fn router_evaluates_user_and_role_without_privilege_manager() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Case 1: no privilege manager, no active roles -> CURRENT_ROLE() is "NONE".
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut new = NewSession::new(None, None, None, compiled_defaults_cache());
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    crate::bind_new_session_identity(
        new.session_mut(),
        "alice",
        "127.0.0.1",
        "alice_auth".to_owned(),
        "%".to_owned(),
        Vec::new(),
        None,
    );
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());
    let resp = rt
        .block_on(r.query(&mut p, "SELECT CURRENT_USER(), USER(), CURRENT_ROLE()"))
        .unwrap();
    assert_eq!(r.new_stack().executed_stmts(), 1);
    let (_, rows) = decode_encoded_rows(resp);
    assert_eq!(
        rows,
        vec![vec![
            Some("alice_auth@%".to_owned()),
            Some("alice@127.0.0.1".to_owned()),
            Some("NONE".to_owned()),
        ]]
    );

    // Case 2: no privilege manager, active roles populated -> CURRENT_ROLE() returns sorted roles.
    let mut p2 = poc();
    p2.values.current_db = Some("test".into());
    let mut new2 = NewSession::new(None, None, None, compiled_defaults_cache());
    new2.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    crate::bind_new_session_identity(
        new2.session_mut(),
        "bob",
        "localhost",
        "bob".to_owned(),
        "%".to_owned(),
        vec![
            tidb_parser::auth::RoleIdentity {
                username: "r_b".to_owned(),
                hostname: "%".to_owned(),
            },
            tidb_parser::auth::RoleIdentity {
                username: "r_a".to_owned(),
                hostname: "localhost".to_owned(),
            },
        ],
        None,
    );
    let mut r2 = Router::new(NewStackMode::Strict, Box::new(new2), &p2.values());
    let resp2 = rt
        .block_on(r2.query(&mut p2, "SELECT CURRENT_USER(), USER(), CURRENT_ROLE()"))
        .unwrap();
    assert_eq!(r2.new_stack().executed_stmts(), 1);
    let (_, rows2) = decode_encoded_rows(resp2);
    assert_eq!(
        rows2,
        vec![vec![
            Some("bob@%".to_owned()),
            Some("bob@localhost".to_owned()),
            Some("`r_a`@`localhost`,`r_b`@`%`".to_owned()),
        ]]
    );
}

// ---------------------------------------------------------------------------------------------
// D12.12 SET1 (`specs/D12.12-set` §3.2-§3.3): session SET on the new stack, written back to the
// PoC.

/// A session `SET` runs on the new stack; every PoC-visible variable it changed is written back
/// to the PoC, including the ones a single assignment changes together (`SET NAMES`), and the
/// ones a later failing assignment leaves applied (Go's `SetExecutor.Next` returns at the first
/// error without undoing the earlier ones).
#[test]
fn set1_new_stack_set_is_written_back_to_the_poc() {
    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "SET NAMES latin1")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(p.values.charset, "latin1");
    assert_eq!(p.values.collation, "latin1_bin");
    assert_eq!(p.values.results_charset.as_deref(), Some("latin1"));
    assert!(!p.log.iter().any(|l| l == "run set"), "{:?}", p.log);
    assert_eq!(
        p.log.last().map(String::as_str),
        Some(
            "sync from new character_set_client=latin1,character_set_connection=latin1,\
             character_set_results=latin1,collation_connection=latin1_bin"
        )
    );
    // One variable whose hook changes another one.
    block_on(r.query(&mut p, "SET collation_connection = 'utf8mb4_general_ci'")).unwrap();
    assert_eq!(get(&mut r, "character_set_connection"), "utf8mb4");
    assert_eq!(p.values.collation, "utf8mb4_general_ci");
    assert_eq!(
        p.log.last().map(String::as_str),
        Some(
            "sync from new character_set_connection=utf8mb4,collation_connection=utf8mb4_general_ci"
        )
    );
    // Aliases: both names change.
    block_on(r.query(&mut p, "SET tx_isolation = 'READ-COMMITTED'")).unwrap();
    assert_eq!(get(&mut r, "transaction_isolation"), "READ-COMMITTED");
    assert_eq!(
        p.log.last().map(String::as_str),
        Some("sync from new transaction_isolation=READ-COMMITTED,tx_isolation=READ-COMMITTED")
    );
    // A SET that changes nothing writes nothing back.
    let syncs = |p: &FakePoc| {
        p.log
            .iter()
            .filter(|l| l.starts_with("sync from new"))
            .count()
    };
    let n = syncs(&p);
    block_on(r.query(&mut p, "SET tx_isolation = 'READ-COMMITTED'")).unwrap();
    assert_eq!(syncs(&p), n, "{:?}", p.log);
    // Partial failure: the first assignment stays, on both sides.
    let e = block_on(r.query(&mut p, "SET NAMES ascii, time_zone = 'not a zone'")).unwrap_err();
    assert_eq!(e.code, 1298);
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(get(&mut r, "character_set_client"), "ascii");
    assert_eq!(p.values.charset, "ascii");
    assert_eq!(r.session_condition(&p), None);
    // A failure at the first assignment changes nothing.
    let n = syncs(&p);
    let e = block_on(r.query(&mut p, "SET no_such_variable = 1, NAMES utf8mb4")).unwrap_err();
    assert_eq!(e.code, 1193);
    assert_eq!(p.values.charset, "ascii");
    assert_eq!(syncs(&p), n);
}

/// A prepared `SET` (text `EXECUTE` and `COM_STMT_EXECUTE`) is written back like a plain one,
/// on success and on a partial failure.
#[test]
fn set1_prepared_set_is_written_back_to_the_poc() {
    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "PREPARE s FROM 'SET NAMES latin1'")).unwrap();
    assert_eq!(p.values.charset, "utf8mb4");
    block_on(r.query(&mut p, "EXECUTE s")).unwrap();
    assert_eq!(get(&mut r, "character_set_client"), "latin1");
    assert_eq!(p.values.charset, "latin1");
    block_on(r.query(&mut p, "PREPARE f FROM 'SET NAMES ascii, time_zone = ?'")).unwrap();
    block_on(r.query(&mut p, "SET @tz = 'not a zone'")).unwrap();
    let e = block_on(r.query(&mut p, "EXECUTE f USING @tz")).unwrap_err();
    assert_eq!(e.code, 1298);
    assert_eq!(get(&mut r, "character_set_client"), "ascii");
    assert_eq!(p.values.charset, "ascii");
    // COM_STMT_EXECUTE.
    block_on(r.prepare(&mut p, 9, "SET NAMES utf8mb4")).unwrap();
    block_on(r.execute(&mut p, 9, vec![])).unwrap();
    assert_eq!(get(&mut r, "character_set_client"), "utf8mb4");
    assert_eq!(p.values.charset, "utf8mb4");
    assert_eq!(r.session_condition(&p), None);
}

/// A value the PoC cannot honour (here: a charset the fake PoC refuses) keeps every later
/// statement off the PoC with 1235 instead of running it with a stale setting; `SET` and
/// `SHOW WARNINGS` still run, and a `SET` back to an honoured value lifts the guard.
#[test]
fn set1_a_value_the_poc_cannot_honour_guards_the_poc() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    p.show_warnings_enabled = true;
    let mut r = real(NewStackMode::Fallback, &p);
    // Prepare a PoC-only statement (`SET GLOBAL` -> Owner::Poc).
    block_on(r.prepare(&mut p, 78, "SET @@global.tidb_opt_agg_push_down = 1")).unwrap();
    block_on(r.query(&mut p, "SET NAMES gbk")).unwrap();
    assert_eq!(get(&mut r, "character_set_client"), "gbk");
    // 1. New-stack Blocked (POINT on stand-in store): fail closed with try_new's real Blocked
    //    error rather than falling back to PoC or masking it as `D06.5` (D06.5 §8.4.3).
    let e = block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!e.message.contains("D06.5"), "{}", e.message);
    assert!(e.message.contains("blocked-by:"), "{}", e.message);
    assert!(!p.log.iter().any(|l| l == "run select"), "{:?}", p.log);
    // 2. PoC-owned prepared statement (and PoC-routed query): fail closed with the exact locked
    //    non-`D06.5` message naming the unfit variable.
    let e_poc = block_on(r.execute(&mut p, 78, vec![])).unwrap_err();
    assert_eq!(e_poc.code, 1235);
    assert!(!e_poc.message.contains("blocked-by:"), "{}", e_poc.message);
    assert!(
        e_poc.message.contains("has a value the PoC cannot honour"),
        "{}",
        e_poc.message
    );
    assert!(
        e_poc.message.contains("character_set_"),
        "{}",
        e_poc.message
    );
    assert!(block_on(r.query(&mut p, "SHOW WARNINGS")).is_ok());
    block_on(r.query(&mut p, "SET NAMES utf8mb4")).unwrap();
    assert_eq!(p.values.charset, "utf8mb4");
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
}

/// Without a `SET`, a session whose PoC starts from non-default values (here: the handshake's
/// charset) falls back to the PoC as before: the guard only follows new-stack `SET`s.
#[test]
fn set1_no_set_under_non_default_values_still_falls_back() {
    let mut p = FakePoc {
        values: PocValues {
            charset: "latin1".into(),
            collation: "latin1_swedish_ci".into(),
            results_charset: Some("latin1".into()),
            ..poc().values
        },
        ..poc()
    };
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    assert!(p.log.iter().any(|l| l == "run select"));
}

/// D05.4 SR4-SR6: stale-read variable SETs route to the new stack in both strict and fallback
/// modes, execute past `PlanBuilder::build_set` (no `blocked-by:D05.4` 1235), and never fall
/// back to the PoC.
#[test]
fn set1_stale_read_variables_route_to_the_new_stack() {
    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        for (sql, needs_oracle) in [
            ("SET @@session.tidb_enable_external_ts_read = ON", false),
            ("SET tidb_read_staleness = -5", false),
            ("SET tidb_snapshot = '2020-01-01 00:00:00'", true),
            ("SET tx_read_ts = '2020-01-01 00:00:00'", true),
            (
                "SET TRANSACTION READ ONLY AS OF TIMESTAMP '2020-01-01 00:00:00'",
                true,
            ),
        ] {
            let mut p = poc();
            let (mut r, script) = scripted(mode, &p);
            script.lock().unwrap().answer = Some(Answer::Rows);
            assert_eq!(
                r.route(&parse(sql), &p, false),
                Route::New,
                "{mode:?} {sql}"
            );
            let res = block_on(r.query(&mut p, sql));
            if needs_oracle {
                // `FakeNew` uses a no-oracle dummy store, so reaching `ValidateSnapshotReadTS`
                // proves `PlanBuilder::build_set` accepted the stale-read variable and ran
                // `SetExecutor` on the new stack (never 1235, never PoC).
                let e = res.as_ref().unwrap_err();
                assert_ne!(e.code, 1235, "{mode:?} {sql}: {e:?}");
                assert!(
                    e.message.contains("storage provides no oracle"),
                    "{mode:?} {sql}: {e:?}"
                );
            } else {
                assert!(res.is_ok(), "{mode:?} {sql}: {res:?}");
            }
            assert!(!p.log.iter().any(|l| l == "run set"), "{mode:?} {sql}");
            assert_eq!(
                script.lock().unwrap().log,
                vec!["execute set"],
                "{mode:?} {sql}"
            );
        }
    }
}

/// `SET autocommit` runs on the new stack (whose `autocommit` hook commits an open new-stack
/// transaction, as Go's does; the unit router has no store to open one) and the PoC receives
/// each value.
#[test]
fn set1_autocommit_runs_on_the_new_stack_and_reaches_the_poc() {
    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "SET autocommit = 0")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(
        p.log.iter().any(|l| l == "sync from new autocommit=OFF"),
        "{:?}",
        p.log
    );
    block_on(r.query(&mut p, "SET autocommit = 1")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(
        p.log.iter().any(|l| l == "sync from new autocommit=ON"),
        "{:?}",
        p.log
    );
}

/// `tidb_opt_partial_ordered_index_for_topn` (read by the new stack's planner, rank top-n): its
/// session SET runs on the new stack, Go's validation answers a bad value, and the PoC (whose
/// plans it does not change) receives the value.
#[test]
fn set1_partial_ordered_index_for_topn_is_a_session_set() {
    let mut p = poc();
    let mut r = real(NewStackMode::Strict, &p);
    block_on(r.query(
        &mut p,
        "SET @@tidb_opt_partial_ordered_index_for_topn = 'COST'",
    ))
    .unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(
        get(&mut r, "tidb_opt_partial_ordered_index_for_topn"),
        "COST"
    );
    assert!(
        p.log
            .iter()
            .any(|l| l == "sync from new tidb_opt_partial_ordered_index_for_topn=COST"),
        "{:?}",
        p.log
    );
    let e = block_on(r.query(
        &mut p,
        "SET tidb_opt_partial_ordered_index_for_topn = 'BAD'",
    ))
    .unwrap_err();
    assert_eq!(e.code, 1231);
    assert_eq!(
        get(&mut r, "tidb_opt_partial_ordered_index_for_topn"),
        "COST"
    );
    assert_eq!(r.session_condition(&p), None);
}

/// A value beyond the PoC stops guarding once the PoC writes the variable itself: its own
/// `SET` (here the first assignment of a SET that fails later, which stays applied) holds a
/// value it honours, and the forward sync drops the guard entry.
#[test]
fn set1_a_poc_set_of_the_variable_lifts_the_guard() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "SET NAMES gbk")).unwrap();
    assert_eq!(block_on(r.query(&mut p, POINT)).unwrap_err().code, 1235);
    // `GLOBAL tidb_txn_mode` keeps the statement on the PoC, which applies NAMES and then fails.
    let e = block_on(r.query(
        &mut p,
        "SET NAMES utf8mb4, GLOBAL tidb_txn_mode = 'optimistic'",
    ))
    .unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(p.log.iter().any(|l| l == "run set"), "{:?}", p.log);
    assert_eq!(get(&mut r, "character_set_client"), "utf8mb4");
    assert!(r.poc_unfit.is_empty(), "{:?}", r.poc_unfit);
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
}

/// `SET SESSION_STATES` replaces the session's values: the guard entries go with them.
#[test]
fn set1_session_states_reset_clears_the_guard() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);
    block_on(r.query(&mut p, "SET NAMES gbk")).unwrap();
    assert!(!r.poc_unfit.is_empty());
    r.reset_after_set_session_states(&mut p);
    assert!(r.poc_unfit.is_empty());
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
}

#[test]
fn admin_show_routes_to_new_stack_and_non_show_stays_on_poc() {
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let new = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());

    for sql in [
        "ADMIN SHOW DDL",
        "ADMIN SHOW DDL JOBS",
        "ADMIN SHOW DDL JOBS 5 WHERE JOB_ID > 1",
        "ADMIN SHOW DDL JOB QUERIES 1, 2",
        "ADMIN SHOW DDL JOB QUERIES LIMIT 5",
        "ADMIN SHOW DDL JOB QUERIES LIMIT 2 OFFSET 1",
        "ADMIN SHOW BDR ROLE",
    ] {
        // Real `NewSession` with `UnwiredStore`: reaching `unwired test store` proves the
        // statement passed precheck, planner, and executor construction on `Engine::New`
        // (rather than `Blocked` or falling back to PoC) and reached KV snapshot acquisition.
        let err = block_on(r.query(&mut p, sql)).unwrap_err();
        assert_eq!(
            err.message, "unwired test store",
            "expected `{sql}` to reach new-stack executor KV read, got {err:?}"
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "{sql}");
    }

    // Write / unported ADMIN statements are not admitted to the new stack.
    let parsed_cancel = tidb_parser::parse("ADMIN CANCEL DDL JOBS 1", &Default::default()).unwrap();
    assert!(matches!(parsed_cancel.stmts[0], ast::Stmt::Unported { .. }));

    // Prepared ADMIN SHOW / ADMIN RELOAD BINDINGS are admitted to the new stack (#1627 R1-S1).
    for admin_sql in [
        "ADMIN SHOW DDL",
        "ADMIN SHOW DDL JOBS WHERE DB_NAME = ?",
        "ADMIN RELOAD BINDINGS",
    ] {
        let parsed_admin = tidb_parser::parse(admin_sql, &Default::default()).unwrap();
        let ast::Stmt::Admin(ref admin) = parsed_admin.stmts[0] else {
            panic!("expected Stmt::Admin for `{admin_sql}`");
        };
        assert_eq!(
            precheck::admin_precheck(admin, false).is_ok(),
            !admin_sql.contains('?')
        );
        assert!(precheck::admin_precheck(admin, true).is_ok());
        assert!(precheck::check_prepared_inner_stmt(&parsed_admin.stmts[0]).is_ok());
    }
}

/// SET2 (`specs/D12.12-set` §3.4, `specs/D06.5-domain` §8.4): all remaining session-scoped
/// system variables run on the new stack; any unsynced non-noop variable whose value differs
/// from its compile-time default prevents silent PoC fallback:
/// - statements that hit a real new-stack `Blocked(<owner>, <what>)` return that real `1235`
///   directly (never `blocked-by:D06.5`);
/// - statements stopped by precheck or PoC-owned prepared statements return the exact locked
///   non-`D06.5` `1235` message naming the variable;
/// - `SHOW [GLOBAL|SESSION] VARIABLES`, `KILL`, `SET`, and `SHOW WARNINGS` continue to run;
/// - setting the variable back to its default (or `DEFAULT`) lifts the guard automatically.
#[test]
fn set2_unsynced_session_vars_run_on_new_stack_and_guard_poc_fallback() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let mut p = poc();
    p.values.current_db = Some("test".into());
    p.show_warnings_enabled = true;
    let mut r = real(NewStackMode::Fallback, &p);

    // Prepare both an `Owner::Both` statement (`POINT`) and a PoC-owned statement (`SET GLOBAL`).
    rt.block_on(r.prepare(&mut p, 77, POINT)).unwrap();
    if let Some(Owner::Both { columns, .. }) = r.owner(77).cloned() {
        p.columns = columns;
    }
    rt.block_on(r.prepare(&mut p, 78, "SET @@global.tidb_opt_agg_push_down = 1"))
        .unwrap();

    // Unsynced session variables execute on the new stack (not PoC).
    rt.block_on(r.query(&mut p, "SET tidb_max_chunk_size = 64"))
        .unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(get(&mut r, "tidb_max_chunk_size"), "64");
    assert!(!p.log.iter().any(|l| l == "run set"), "{:?}", p.log);

    // SHOW VARIABLES runs directly on the new stack and reflects the updated session value.
    let show_res = rt
        .block_on(r.query(&mut p, "SHOW VARIABLES LIKE 'tidb_max_chunk_size'"))
        .unwrap();
    let (_, show_rows) = decode_encoded_rows(show_res);
    assert_eq!(
        show_rows,
        vec![vec![
            Some("tidb_max_chunk_size".to_owned()),
            Some("64".to_owned()),
        ]]
    );

    // COM_QUERY blocked inside try_new returns the real Blocked error directly (no PoC fallback,
    // no `blocked-by:D06.5`).
    let e = rt.block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!e.message.contains("D06.5"), "{}", e.message);
    assert!(e.message.contains("blocked-by:"), "{}", e.message);
    assert!(!p.log.iter().any(|l| l == "run select"), "{:?}", p.log);

    // PoC-owned prepared statement returns the exact locked non-`D06.5` message naming the variable.
    let e_poc = rt.block_on(r.execute(&mut p, 78, vec![])).unwrap_err();
    assert_eq!(e_poc.code, 1235);
    assert_eq!(
        e_poc.message,
        "This version of TiDB doesn't yet support 'this statement on the PoC while the session variable 'tidb_max_chunk_size' has a value the PoC cannot honour'"
    );

    // COM_STMT_EXECUTE on `Owner::Both` likewise refuses PoC fallback and returns the real Blocked
    // error directly (no `blocked-by:D06.5`).
    let e = rt.block_on(r.execute(&mut p, 77, vec![])).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!e.message.contains("D06.5"), "{}", e.message);
    assert!(e.message.contains("blocked-by:"), "{}", e.message);

    // SHOW WARNINGS still runs while guarded.
    assert!(rt.block_on(r.query(&mut p, "SHOW WARNINGS")).is_ok());

    // Setting back to compile-time default lifts the guard immediately.
    rt.block_on(r.query(&mut p, "SET tidb_max_chunk_size = DEFAULT"))
        .unwrap();
    assert_eq!(get(&mut r, "tidb_max_chunk_size"), "1024");
    let res = rt.block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));
    let exec_res = rt.block_on(r.execute(&mut p, 77, vec![]));
    assert_eq!(
        rows(&exec_res).map(|r| r.0),
        Some(3),
        "exec_res={exec_res:?}"
    );
}

/// SET2 (`specs/D12.12-set` §3.4, `specs/D06.5-domain` §8.4): a non-default cluster global value
/// (e.g. Go TiDB ran `SET GLOBAL tidb_cost_model_version = 1`) loads into the new session and
/// guards PoC fallback even without a session `SET`; `SHOW VARIABLES` runs on the new stack;
/// overriding back to the compile-time default (`2`) lifts the guard, and `SET ... = DEFAULT`
/// (restoring the non-default global `1`) re-arms it.
#[test]
fn set2_non_default_global_value_guards_poc_fallback() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let cache = tidb_systable::sysvar_cache::SysVarCache::new();
    cache
        .rebuild(None, &mut || {
            Ok(std::collections::HashMap::from([(
                "tidb_cost_model_version".to_owned(),
                "1".to_owned(),
            )]))
        })
        .unwrap();
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut new = NewSession::new(None, None, None, Arc::new(cache));
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    let mut r = Router::new(NewStackMode::Fallback, Box::new(new), &p.values());
    assert_eq!(get(&mut r, "tidb_cost_model_version"), "1");
    rt.block_on(r.prepare(&mut p, 78, "SET @@global.tidb_opt_agg_push_down = 1"))
        .unwrap();

    // SHOW [GLOBAL|SESSION] VARIABLES runs on the new stack and reflects global `1` even under
    // `tidb_cost_model_version = 1` (pure metadata SHOW plan does not depend on cost model v1).
    let show_res = rt
        .block_on(r.query(&mut p, "SHOW VARIABLES LIKE 'tidb_cost_model_version'"))
        .expect("SHOW VARIABLES must succeed on new stack");
    let (_, show_rows) = decode_encoded_rows(show_res);
    assert_eq!(
        show_rows,
        vec![vec![
            Some("tidb_cost_model_version".to_owned()),
            Some("1".to_owned()),
        ]]
    );

    // Fallback refused without any session SET (try_new Blocked -> real Blocked; PoC-owned -> exact locked 1235).
    let e = rt.block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!e.message.contains("D06.5"), "{}", e.message);
    assert!(e.message.contains("blocked-by:"), "{}", e.message);
    let e_poc = rt.block_on(r.execute(&mut p, 78, vec![])).unwrap_err();
    assert_eq!(
        e_poc.message,
        "This version of TiDB doesn't yet support 'this statement on the PoC while the session variable 'tidb_cost_model_version' has a value the PoC cannot honour'"
    );

    // Overriding to compile-time default (2) lifts the guard.
    rt.block_on(r.query(&mut p, "SET tidb_cost_model_version = 2"))
        .unwrap();
    let res = rt.block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));

    // `SET ... = DEFAULT` restores global value `1`, re-arming the guard.
    rt.block_on(r.query(&mut p, "SET tidb_cost_model_version = DEFAULT"))
        .unwrap();
    assert_eq!(get(&mut r, "tidb_cost_model_version"), "1");
    let e = rt.block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!e.message.contains("D06.5"), "{}", e.message);
    let e_poc = rt.block_on(r.execute(&mut p, 78, vec![])).unwrap_err();
    assert!(
        e_poc.message.contains("tidb_cost_model_version"),
        "{}",
        e_poc.message
    );
}

/// SET2: TiKV bootstrap `GlobalSystemVariableInitialValue` defaults (the 6 write-path variables
/// whose initial table rows differ from `SysVar.value`) and `USE <db>` database collations synced
/// to the PoC must NOT spuriously trip the guard, whereas an explicit `SET collation_database`
/// that diverges from the PoC's database collation MUST trip it.
#[test]
fn set2_tikv_bootstrap_defaults_and_use_db_collation_do_not_trip_guard() {
    let cache = tidb_systable::sysvar_cache::SysVarCache::new();
    cache
        .rebuild(None, &mut || {
            Ok(std::collections::HashMap::from([
                ("tidb_enable_async_commit".to_owned(), "ON".to_owned()),
                ("tidb_enable_1pc".to_owned(), "ON".to_owned()),
                ("tidb_row_format_version".to_owned(), "2".to_owned()),
                ("tidb_txn_assertion_level".to_owned(), "FAST".to_owned()),
                ("tidb_enable_mutation_checker".to_owned(), "ON".to_owned()),
                (
                    "tidb_pessimistic_txn_fair_locking".to_owned(),
                    "ON".to_owned(),
                ),
            ]))
        })
        .unwrap();
    let mut p = poc();
    p.values.current_db = Some("test".into());
    p.values.collation_database = Some("latin1_bin".into());
    let mut new = NewSession::new(None, None, None, Arc::new(cache));
    new.session_mut()
        .set_domain_info_schema(sbtest_info_schema());
    let mut r = Router::new(NewStackMode::Fallback, Box::new(new), &p.values());
    // Mirror `USE` having set `collation_database` + `character_set_database` to match `poc`.
    tidb_executor::simple::set_use_db_collation(r.new.session_mut().vars_mut(), "latin1_bin")
        .unwrap();
    assert_eq!(get(&mut r, "collation_database"), "latin1_bin");
    assert_eq!(get(&mut r, "character_set_database"), "latin1");

    // Neither TiKV bootstrap defaults nor PoC-synced `collation_database` trip the guard.
    let res = block_on(r.query(&mut p, POINT));
    assert_eq!(rows(&res).map(|r| r.0), Some(3));

    // Explicit `SET collation_database` diverging from PoC DOES trip the guard.
    block_on(r.prepare(&mut p, 78, "SET @@global.tidb_opt_agg_push_down = 1")).unwrap();
    block_on(r.query(&mut p, "SET collation_database = 'utf8_bin'")).unwrap();
    let e = block_on(r.query(&mut p, POINT)).unwrap_err();
    assert_eq!(e.code, 1235);
    assert!(!e.message.contains("D06.5"), "{}", e.message);
    let e_poc = block_on(r.execute(&mut p, 78, vec![])).unwrap_err();
    assert_eq!(e_poc.code, 1235);
    assert!(
        e_poc.message.contains("character_set_database")
            || e_poc.message.contains("collation_database"),
        "{}",
        e_poc.message
    );
}

/// Regression test for #1337: under `NewStackMode::Strict` with MDL and prepared plan cache on,
/// binary `COM_STMT_PREPARE` + `COM_STMT_EXECUTE` on a global temporary table (`TempTableGlobal`)
/// must stay on the new stack (`Owner::New`) even when the PoC rejects the table/syntax with 1235,
/// return 0 rows, and emit Go's warning
/// `skip prepared plan-cache: query accesses temporary tables is un-cacheable`.
#[test]
fn strict_binary_prepare_global_temporary_table_runs_on_new_stack_with_plan_cache_warning() {
    use std::sync::atomic::Ordering::SeqCst;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let mut db = tidb_model::DBInfo {
        id: 2,
        name: tidb_parser::model::CIStr::new("test"),
        state: tidb_model::StatePublic,
        ..Default::default()
    };
    let tg = Arc::new(tidb_model::TableInfo {
        id: 130,
        dbid: 2,
        name: tidb_parser::model::CIStr::new("tg"),
        state: tidb_model::StatePublic,
        temp_table_type: tidb_model::TempTableGlobal,
        columns: Some(vec![Arc::new(tidb_model::ColumnInfo {
            id: 1,
            name: tidb_parser::model::CIStr::new("a"),
            offset: 0,
            field_type: tidb_types::field_type::new_field_type(tidb_base::mysql::TypeLong),
            state: tidb_model::StatePublic,
            ..Default::default()
        })]),
        ..Default::default()
    });
    db.deprecated.tables = Some(vec![tg]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    block_on(b.init_with_db_infos(vec![db], vec![], vec![], 1)).unwrap();
    let is = Arc::new(block_on(b.build(1)));

    tidb_sessionctx::variable::tidb_vars::EnableMDL.store(true, SeqCst);
    let mut p = poc();
    p.values.current_db = Some("test".into());
    p.prepare_fails = true;
    let mut new = NewSession::new_with_empty_store(compiled_defaults_cache());
    new.session_mut().set_domain_info_schema(is);
    new.session_mut().vars_mut().enable_prepared_plan_cache = true;
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());

    let expected_warn = "skip prepared plan-cache: query accesses temporary tables is un-cacheable";
    for (stmt_id, sql) in [
        (1, "SELECT * FROM tg"),
        (2, "SELECT * FROM tg WHERE a > 1"),
        (3, "SELECT * FROM tg TABLESAMPLE REGIONS()"),
    ] {
        let info = block_on(r.prepare(&mut p, stmt_id, sql))
            .unwrap_or_else(|e| panic!("strict prepare `{sql}` failed: {e:?}"));
        assert_eq!(info.columns.len(), 1, "{sql}");
        assert_eq!(info.columns[0].name, "a", "{sql}");
        assert!(
            matches!(r.owner(stmt_id), Some(Owner::New { .. })),
            "expected Owner::New for `{sql}`, got {:?}",
            r.owner(stmt_id)
        );
        assert_eq!(r.last_stmt().engine, Engine::New, "{sql}");
        assert_eq!(r.last_stmt().warning_count, 1, "{sql}");
        assert_eq!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .get_warnings()
                .into_iter()
                .map(|w| w.err.to_string())
                .collect::<Vec<_>>(),
            vec![expected_warn.to_owned()],
            "PREPARE `{sql}` warning"
        );

        let res = block_on(r.execute(&mut p, stmt_id, vec![]))
            .unwrap_or_else(|e| panic!("strict execute `{sql}` failed: {e:?}"));
        match res {
            Response::Encoded(rs) => {
                assert!(rs.rows.is_empty(), "{sql}: expected 0 rows");
                assert_eq!(rs.warnings, 1, "{sql}: expected 1 wire warning");
            }
            other => panic!("expected Encoded result set for `{sql}`, got {other:?}"),
        }
        assert_eq!(r.last_stmt().engine, Engine::New, "{sql}");
        assert_eq!(r.last_stmt().warning_count, 1, "{sql}");
        assert_eq!(
            r.new
                .session()
                .vars()
                .stmt_ctx()
                .get_warnings()
                .into_iter()
                .map(|w| w.err.to_string())
                .collect::<Vec<_>>(),
            vec![expected_warn.to_owned()],
            "EXECUTE `{sql}` warning"
        );
    }
}

/// D13.2 Slice 5: `CREATE/DROP/SET BINDING` and `ADMIN FLUSH/EVOLVE/RELOAD BINDINGS` route to the
/// new stack (non-prepared only), while `ADMIN CAPTURE BINDINGS` stays off the new stack until S6.
#[test]
fn d132_s5_binding_ddl_and_admin_bindings_routing() {
    use tidb_parser::ast;

    for sql in [
        "CREATE SESSION BINDING FOR SELECT * FROM t USING SELECT * FROM t",
        "CREATE GLOBAL BINDING USING SELECT * FROM t",
        "DROP SESSION BINDING FOR SELECT * FROM t",
        "DROP GLOBAL BINDING FOR SQL DIGEST 'deadbeef'",
        "SET BINDING DISABLED FOR SELECT * FROM t",
        "SET BINDING ENABLED FOR SQL DIGEST 'deadbeef'",
    ] {
        let parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
        let stmt = &parsed.stmts[0];
        assert!(
            matches!(
                stmt,
                ast::Stmt::CreateBinding(_) | ast::Stmt::DropBinding(_) | ast::Stmt::SetBinding(_)
            ),
            "expected typed binding AST for `{sql}`"
        );
        assert!(
            precheck::check_prepared_inner_stmt(stmt).is_err(),
            "`{sql}` must not be admitted as prepared statement"
        );
    }

    for (sql, want_ok) in [
        ("ADMIN FLUSH BINDINGS", true),
        ("ADMIN EVOLVE BINDINGS", true),
        ("ADMIN RELOAD BINDINGS", true),
        ("ADMIN CAPTURE BINDINGS", true),
    ] {
        let parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
        let ast::Stmt::Admin(ref admin) = parsed.stmts[0] else {
            panic!("expected Stmt::Admin for `{sql}`");
        };
        assert_eq!(
            precheck::admin_precheck(admin, false).is_ok(),
            want_ok,
            "admin_precheck(false) mismatch for `{sql}`"
        );
        assert!(
            precheck::admin_precheck(admin, true).is_ok(),
            "admin_precheck(true) must admit `{sql}` (#1627 R1-S1)"
        );
    }

    // End-to-end router check in Strict mode: `ADMIN EVOLVE BINDINGS` runs on `Engine::New`
    // and surfaces Go's exact not-GA planner error rather than falling back to PoC.
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let new = NewSession::with_globals(None, None, None, compiled_defaults_cache(), None);
    let mut r = Router::new(NewStackMode::Strict, Box::new(new), &p.values());
    let err = block_on(r.query(&mut p, "ADMIN EVOLVE BINDINGS")).unwrap_err();
    assert_eq!(
        err.message,
        "Cannot enable baseline evolution feature, it is not generally available now"
    );
    assert_eq!(r.last_stmt().engine, Engine::New);

    // `ADMIN CAPTURE BINDINGS` stays rejected in Strict mode (falls back to PoC in Fallback) until S6.
    let err = block_on(r.query(&mut p, "ADMIN CAPTURE BINDINGS")).unwrap_err();
    assert!(
        err.message.contains("unported")
            || err.message.contains("strict")
            || err.message.contains("ADMIN")
            || err.code == 1235,
        "expected strict-mode rejection for ADMIN CAPTURE BINDINGS, got {err:?}"
    );
}

/// D06.5 S2 (§8.6.2 #2): full unsynced-sysvar matrix across both `Strict` and `Fallback` modes
/// verifying `SET tidb_max_chunk_size = 64`, `SET tidb_cost_model_version = 1`,
/// `SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'`, and `SET NAMES latin1`:
/// - `SELECT`, `SHOW [GLOBAL|SESSION] VARIABLES LIKE/WHERE`, `EXPLAIN`, `PREPARE`/`EXECUTE`,
///   and `KILL [QUERY|CONNECTION]` route to `Engine::New` with zero `D06.5` 1235s;
/// - Under `tidb_cost_model_version = 1`, `SHOW VARIABLES` succeeds on the new stack while
///   `SELECT`/`EXPLAIN` over a table return `EXC.B` (never falling back to PoC and never `D06.5`);
/// - Unported features (`D09.15`) in `Fallback` return their real owning block's `1235`;
/// - Restoring defaults lifts the guard and restores normal PoC fallback.
#[test]
fn d065_s2_unsynced_sysvar_matrix_strict_and_fallback_parity() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);

        // 1. `SET tidb_max_chunk_size = 64`, `SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'`, `SET NAMES latin1`
        for set_sql in [
            "SET tidb_max_chunk_size = 64",
            "SET sql_mode = 'PAD_CHAR_TO_FULL_LENGTH'",
            "SET NAMES latin1",
        ] {
            rt.block_on(r.query(&mut p, set_sql)).unwrap();
            assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?} {set_sql}");
        }

        // SELECT, SHOW [GLOBAL|SESSION] VARIABLES LIKE/WHERE, EXPLAIN, PREPARE/EXECUTE, KILL all route to Engine::New.
        assert!(rt.block_on(r.query(&mut p, "SELECT 1")).is_ok());
        assert_eq!(r.last_stmt().engine, Engine::New);

        let show_like = rt
            .block_on(r.query(&mut p, "SHOW VARIABLES LIKE 'tidb_max_chunk_size'"))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New);
        let (_, rows_like) = decode_encoded_rows(show_like);
        assert_eq!(
            rows_like,
            vec![vec![
                Some("tidb_max_chunk_size".to_owned()),
                Some("64".to_owned()),
            ]]
        );

        let show_where = rt
            .block_on(r.query(
                &mut p,
                "SHOW SESSION VARIABLES WHERE Variable_name = 'sql_mode'",
            ))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New);
        let (_, rows_where) = decode_encoded_rows(show_where);
        assert_eq!(
            rows_where,
            vec![vec![
                Some("sql_mode".to_owned()),
                Some("PAD_CHAR_TO_FULL_LENGTH".to_owned()),
            ]]
        );

        let show_global = rt
            .block_on(r.query(&mut p, "SHOW GLOBAL VARIABLES LIKE 'tidb_max_chunk_size'"))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New);
        let (_, rows_global) = decode_encoded_rows(show_global);
        assert_eq!(rows_global.len(), 1);

        assert!(rt.block_on(r.query(&mut p, "EXPLAIN SELECT 1")).is_ok());
        assert_eq!(r.last_stmt().engine, Engine::New);

        rt.block_on(r.prepare(&mut p, 91, "SELECT ? + 1")).unwrap();
        r.set_execute_raw_params(RawParams {
            null_bitmap: vec![0],
            param_types: vec![ColumnType::LongLong as u8, 0],
            param_values: 41i64.to_le_bytes().to_vec(),
            bound: vec![None],
        });
        let exec_res = rt
            .block_on(r.execute(
                &mut p,
                91,
                vec![Param {
                    ty: ColumnType::LongLong,
                    unsigned: false,
                    value: Value::Int(41),
                }],
            ))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New);
        let (_, exec_rows) = decode_binary_rows(exec_res);
        assert_eq!(exec_rows, vec![vec![Some("42".to_owned())]]);

        // KILL [QUERY|CONNECTION] routes to Engine::New (never 1235, never falls back to PoC).
        for kill_sql in [
            "KILL QUERY 999999",
            "KILL CONNECTION 999999",
            "KILL TIDB QUERY 999999",
        ] {
            if let Err(err) = rt.block_on(r.query(&mut p, kill_sql)) {
                assert_ne!(err.code, 1235, "{kill_sql} must not 1235: {err:?}");
            }
            assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?} {kill_sql}");
        }

        // Unported feature (`D09.15`) returns real owning block's 1235, never `D06.5` and never PoC fallback.
        let unported_err = rt
            .block_on(r.query(&mut p, "SELECT VALUES(c) FROM sbtest1"))
            .unwrap_err();
        assert_eq!(unported_err.code, 1235);
        assert!(
            unported_err.message.contains("blocked-by:D09.15"),
            "expected D09.15 attribution, got: {}",
            unported_err.message
        );
        assert!(!unported_err.message.contains("D06.5"));

        // 2. `SET tidb_cost_model_version = 1`: `SHOW VARIABLES` still succeeds on new stack,
        // while table `SELECT`/`EXPLAIN` return `EXC.B` (no PoC fallback, no `D06.5`).
        rt.block_on(r.query(&mut p, "SET tidb_cost_model_version = 1"))
            .unwrap();
        let show_cmv = rt
            .block_on(r.query(&mut p, "SHOW VARIABLES LIKE 'tidb_cost_model_version'"))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New);
        let (_, cmv_rows) = decode_encoded_rows(show_cmv);
        assert_eq!(
            cmv_rows,
            vec![vec![
                Some("tidb_cost_model_version".to_owned()),
                Some("1".to_owned()),
            ]]
        );
        for table_sql in ["SELECT 1", "EXPLAIN SELECT 1"] {
            let err = rt.block_on(r.query(&mut p, table_sql)).unwrap_err();
            assert_eq!(err.code, 1235, "{mode:?} {table_sql}: {err:?}");
            assert!(
                err.message.contains("blocked-by:EXC.B"),
                "{mode:?} {table_sql}: expected EXC.B, got {}",
                err.message
            );
            assert!(!err.message.contains("D06.5"));
        }

        // 3. Restoring all defaults lifts the guard in Fallback mode.
        if mode == NewStackMode::Fallback {
            for reset_sql in [
                "SET tidb_max_chunk_size = DEFAULT",
                "SET tidb_cost_model_version = DEFAULT",
                "SET sql_mode = DEFAULT",
                "SET NAMES utf8mb4 COLLATE utf8mb4_bin",
            ] {
                rt.block_on(r.query(&mut p, reset_sql)).unwrap();
            }
            let res = rt.block_on(r.query(&mut p, POINT));
            assert_eq!(rows(&res).map(|r| r.0), Some(3));
        }
    }
}

/// Regression test for #1453 B2 (`executor/set:23`): when cluster-global
/// `tidb_enable_noop_variables = OFF` is propagated via `sync_readonly_memory_globals`,
/// `SHOW VARIABLES LIKE 'query_cache_type'` on the new stack must return 0 rows, and
/// return 1 row once re-enabled.
#[test]
fn d065_s2_show_variables_honors_global_enable_noop_variables_off() {
    use std::sync::atomic::Ordering;
    use tidb_sessionctx::variable::session::sync_readonly_memory_globals;
    use tidb_sessionctx::variable::tidb_vars::EnableNoopVariables;

    struct NoopGuard(bool);
    impl Drop for NoopGuard {
        fn drop(&mut self) {
            EnableNoopVariables.store(self.0, Ordering::SeqCst);
        }
    }
    let _guard = NoopGuard(EnableNoopVariables.load(Ordering::SeqCst));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let mut p = poc();
    p.values.current_db = Some("test".into());
    let mut r = real(NewStackMode::Fallback, &p);

    sync_readonly_memory_globals(|name| {
        (name == "tidb_enable_noop_variables").then(|| "OFF".to_owned())
    });
    assert!(!EnableNoopVariables.load(Ordering::SeqCst));
    let off_res = rt
        .block_on(r.query(&mut p, "SHOW VARIABLES LIKE 'query_cache_type'"))
        .unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    let (_, off_rows) = decode_encoded_rows(off_res);
    assert!(
        off_rows.is_empty(),
        "expected 0 rows when tidb_enable_noop_variables=OFF, got: {off_rows:?}"
    );

    sync_readonly_memory_globals(|name| {
        (name == "tidb_enable_noop_variables").then(|| "ON".to_owned())
    });
    assert!(EnableNoopVariables.load(Ordering::SeqCst));
    let on_res = rt
        .block_on(r.query(&mut p, "SHOW VARIABLES LIKE 'query_cache_type'"))
        .unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    let (_, on_rows) = decode_encoded_rows(on_res);
    assert_eq!(
        on_rows.len(),
        1,
        "expected 1 row when tidb_enable_noop_variables=ON, got: {on_rows:?}"
    );
    assert_eq!(on_rows[0][0].as_deref(), Some("query_cache_type"));
}

/// Regression test for #1496: `SET ROLE` (direct, text `EXECUTE`, binary `COM_STMT_EXECUTE`,
/// and streaming query/execute paths) must sync `active_roles` back into the PoC engine so a
/// subsequent PoC fallback SELECT checks privileges against the updated role list, while a
/// failed `SET ROLE` (3530) leaves the PoC role list unchanged.
#[test]
fn set_role_syncs_active_roles_back_to_poc() {
    use tidb_base::mysql::{PrivilegeType, SelectPriv};
    use tidb_parser::auth::{RoleIdentity, UserIdentity};
    use tidb_privilege::{
        Handle as PrivHandle, MySQLPrivilege, TablesPrivRecord, UserPrivileges, UserRecord,
    };

    let mut mp = MySQLPrivilege::new();
    mp.add_user(UserRecord::new("%", "u1", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r1", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r2", PrivilegeType(0)));
    mp.add_user(UserRecord::new("%", "r_ungranted", PrivilegeType(0)));
    mp.add_table_priv(TablesPrivRecord::new("r1", "%", "test", "t", SelectPriv));
    mp.add_table_priv(TablesPrivRecord::new("r2", "%", "test", "t2", SelectPriv));
    mp.add_role_edge("r1", "%", "u1", "%");
    mp.add_role_edge("r2", "%", "u1", "%");
    mp.add_default_role("u1", "%", "r1", "%");
    mp.sort_all();

    let priv_handle = Arc::new(PrivHandle::new(mp));
    let pm = Arc::new(UserPrivileges::new("u1", "%", Arc::clone(&priv_handle)));

    let role = |name: &str| RoleIdentity {
        username: name.to_owned(),
        hostname: "%".to_owned(),
    };
    let r1 = role("r1");
    let r2 = role("r2");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let mut p = poc();
    p.values.current_db = Some("test".into());
    p.active_roles = vec![r1.clone()];
    let mut r = real(NewStackMode::Fallback, &p);
    {
        let sess = r.new_stack_mut().session_mut();
        sess.set_privilege_manager(Some(Arc::clone(&pm) as tidb_privilege::PrivilegeManagerRef));
        sess.vars_mut().user = Some(UserIdentity {
            username: "u1".to_owned(),
            hostname: "127.0.0.1".to_owned(),
            current_user: false,
            auth_username: "u1".to_owned(),
            auth_hostname: "%".to_owned(),
            auth_plugin: String::new(),
        });
        sess.vars_mut().active_roles = vec![r1.clone()];
    }

    let db = tidb_meta::model::DbInfo {
        id: 1,
        name: tidb_meta::model::CIStr {
            o: "test".to_owned(),
            l: "test".to_owned(),
        },
        state: tidb_meta::model::SchemaState::Public,
        ..Default::default()
    };
    let make_tbl = |id: i64, name: &str| tidb_meta::model::TableInfo {
        id,
        name: tidb_meta::model::CIStr {
            o: name.to_owned(),
            l: name.to_owned(),
        },
        columns: vec![tidb_meta::model::ColumnInfo {
            id: 1,
            name: tidb_meta::model::CIStr {
                o: "id".to_owned(),
                l: "id".to_owned(),
            },
            offset: 0,
            field_type: tidb_meta::model::FieldType {
                tp: 3,
                flag: 1,
                ..Default::default()
            },
            state: tidb_meta::model::SchemaState::Public,
            ..Default::default()
        }],
        pk_is_handle: true,
        state: tidb_meta::model::SchemaState::Public,
        ..Default::default()
    };
    let is = tidb_meta::InfoSchema::new(1, vec![(db, vec![make_tbl(10, "t"), make_tbl(11, "t2")])]);
    let sel_t = match tidb_sql::parse_and_lower("SELECT id FROM test.t")
        .unwrap()
        .stmt
    {
        tidb_sql::Statement::Select(s) => s,
        other => panic!("expected Select, got {other:?}"),
    };
    let sel_t2 = match tidb_sql::parse_and_lower("SELECT id FROM test.t2")
        .unwrap()
        .stmt
    {
        tidb_sql::Statement::Select(s) => s,
        other => panic!("expected Select, got {other:?}"),
    };
    let poc_can_select =
        |poc_roles: &[RoleIdentity], sel: &tidb_sql::ir::Select| -> Result<(), u16> {
            crate::privilege::check_poc_select_privilege(
                pm.as_ref(),
                poc_roles,
                "u1",
                "%",
                Some("test"),
                sel,
                &is,
            )
            .map_err(|e| e.code)
        };

    // Baseline: default role r1 grants SELECT on test.t, not test.t2.
    assert_eq!(poc_can_select(&p.active_roles, &sel_t), Ok(()));
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Err(1142));

    // 1. Direct SET ROLE NONE -> PoC loses r1 and denies SELECT on test.t.
    rt.block_on(r.query(&mut p, "SET ROLE NONE")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(p.active_roles.is_empty());
    assert_eq!(poc_can_select(&p.active_roles, &sel_t), Err(1142));
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Err(1142));

    // Direct SET ROLE r2 -> PoC gains r2 (t2 allowed, t denied).
    rt.block_on(r.query(&mut p, "SET ROLE r2")).unwrap();
    assert_eq!(p.active_roles, vec![r2.clone()]);
    assert_eq!(poc_can_select(&p.active_roles, &sel_t), Err(1142));
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Ok(()));

    // Failed SET ROLE (ungranted role -> 3530) must leave PoC active_roles unchanged.
    let err = rt
        .block_on(r.query(&mut p, "SET ROLE r_ungranted"))
        .unwrap_err();
    assert_eq!(err.code, 3530);
    assert_eq!(p.active_roles, vec![r2.clone()]);
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Ok(()));

    // 2. Text PREPARE / EXECUTE of SET ROLE.
    rt.block_on(r.query(&mut p, "PREPARE sr_none FROM 'SET ROLE NONE'"))
        .unwrap();
    rt.block_on(r.query(&mut p, "EXECUTE sr_none")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(p.active_roles.is_empty());
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Err(1142));

    rt.block_on(r.query(&mut p, "PREPARE sr_all FROM 'SET ROLE ALL'"))
        .unwrap();
    rt.block_on(r.query(&mut p, "EXECUTE sr_all")).unwrap();
    assert_eq!(p.active_roles, vec![r1.clone(), r2.clone()]);
    assert_eq!(poc_can_select(&p.active_roles, &sel_t), Ok(()));
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Ok(()));

    // 3. Binary COM_STMT_PREPARE / COM_STMT_EXECUTE of SET ROLE.
    rt.block_on(r.prepare(&mut p, 1, "SET ROLE DEFAULT"))
        .unwrap();
    rt.block_on(r.execute(&mut p, 1, vec![])).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(p.active_roles, vec![r1.clone()]);
    assert_eq!(poc_can_select(&p.active_roles, &sel_t), Ok(()));
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Err(1142));

    rt.block_on(r.prepare(&mut p, 2, "SET ROLE NONE")).unwrap();
    rt.block_on(r.execute(&mut p, 2, vec![])).unwrap();
    assert!(p.active_roles.is_empty());
    assert_eq!(poc_can_select(&p.active_roles, &sel_t), Err(1142));

    // 4. Streaming query & prepared execute paths.
    let raw_sql = "SET ROLE r2";
    let q = tidb_server::driver::QueryStmt {
        node: Box::new(parse(raw_sql)),
        raw_sql: raw_sql.to_owned(),
        orig_bytes: raw_sql.as_bytes().to_vec(),
        client_enc: tidb_parser::gocharset::encoding::Encoding::UTF8,
    };
    let outcome =
        rt.block_on(r.try_query_streaming(&mut p, q, None, Duration::ZERO, Duration::ZERO));
    assert!(matches!(outcome, StreamingOutcome::Ok));
    assert_eq!(p.active_roles, vec![r2.clone()]);
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Ok(()));

    let exec_outcome = rt.block_on(r.try_execute_prepared_streaming(&mut p, 2, &[]));
    assert!(matches!(exec_outcome, StreamingOutcome::Ok));
    assert!(p.active_roles.is_empty());
    assert_eq!(poc_can_select(&p.active_roles, &sel_t2), Err(1142));
}

#[test]
fn set_resource_group_syncs_back_to_poc() {
    use tidb_model::{ResourceGroupInfo, ResourceGroupSettings, StatePublic};
    use tidb_parser::model::CIStr;

    let make_rg = |id: i64, name: &str| ResourceGroupInfo {
        id,
        name: CIStr::new(name),
        resource_group_settings: Some(Box::new(ResourceGroupSettings {
            ru_rate: 1000,
            priority: tidb_parser::model::MediumPriorityValue,
            ..Default::default()
        })),
        state: StatePublic,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let mut p = poc();
    p.values.current_db = Some("test".into());
    p.resource_group_name = "default".to_owned();
    let mut r = real(NewStackMode::Fallback, &p);
    {
        let sess = r.new_stack_mut().session_mut();
        let db_test = tidb_model::DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        rt.block_on(b.init_with_db_infos(
            vec![db_test],
            vec![],
            vec![make_rg(1, "default"), make_rg(2, "rg1"), make_rg(3, "rg2")],
            1,
        ))
        .unwrap();
        let is = Arc::new(rt.block_on(b.build(1)));
        sess.set_domain_info_schema(is);
    }

    // 1. Direct SET RESOURCE GROUP rg1.
    rt.block_on(r.query(&mut p, "SET RESOURCE GROUP rg1"))
        .unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(p.resource_group_name, "rg1");

    // Failed SET RESOURCE GROUP (8249) must leave PoC resource_group_name unchanged.
    let err = rt
        .block_on(r.query(&mut p, "SET RESOURCE GROUP missing_rg"))
        .unwrap_err();
    assert_eq!(err.code, 8249);
    assert_eq!(p.resource_group_name, "rg1");

    // 2. Text PREPARE / EXECUTE.
    rt.block_on(r.query(&mut p, "PREPARE srg FROM 'SET RESOURCE GROUP rg2'"))
        .unwrap();
    rt.block_on(r.query(&mut p, "EXECUTE srg")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(p.resource_group_name, "rg2");

    // 3. Binary COM_STMT_PREPARE / COM_STMT_EXECUTE.
    rt.block_on(r.prepare(&mut p, 1, "SET RESOURCE GROUP default"))
        .unwrap();
    rt.block_on(r.execute(&mut p, 1, vec![])).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(p.resource_group_name, "default");

    // 4. Streaming query & prepared execute paths.
    let raw_sql = "SET RESOURCE GROUP rg1";
    let q = tidb_server::driver::QueryStmt {
        node: Box::new(parse(raw_sql)),
        raw_sql: raw_sql.to_owned(),
        orig_bytes: raw_sql.as_bytes().to_vec(),
        client_enc: tidb_parser::gocharset::encoding::Encoding::UTF8,
    };
    let outcome =
        rt.block_on(r.try_query_streaming(&mut p, q, None, Duration::ZERO, Duration::ZERO));
    assert!(matches!(outcome, StreamingOutcome::Ok));
    assert_eq!(p.resource_group_name, "rg1");

    let exec_outcome = rt.block_on(r.try_execute_prepared_streaming(&mut p, 1, &[]));
    assert!(matches!(exec_outcome, StreamingOutcome::Ok));
    assert_eq!(p.resource_group_name, "default");
}

#[test]
fn d066_s2_performance_schema_tables_end_to_end() {
    let mut p = poc();
    p.values.current_db = Some("performance_schema".into());
    let mut r = real(NewStackMode::Strict, &p);

    // 1. PERFORMANCE_SCHEMA.SESSION_VARIABLES returns real sysvars.
    let (_, sv_rows) = decode_encoded_rows(
        block_on(r.query(
            &mut p,
            "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'autocommit'",
        ))
        .expect("performance_schema.session_variables must succeed"),
    );
    assert_eq!(sv_rows.len(), 1);
    assert_eq!(sv_rows[0][0].as_deref(), Some("autocommit"));
    assert_eq!(sv_rows[0][1].as_deref(), Some("ON"));
    assert_eq!(r.last_stmt().engine, Engine::New);

    // 2. Empty PERFORMANCE_SCHEMA tables & session_connect_attrs without SessionManager return 0 rows.
    for sql in [
        "SELECT * FROM performance_schema.session_connect_attrs",
        "SELECT * FROM performance_schema.session_account_connect_attrs",
        "SELECT * FROM performance_schema.events_statements_summary_by_digest",
        "SELECT * FROM performance_schema.global_status",
        "SELECT * FROM performance_schema.setup_actors",
    ] {
        let (_, rows) = decode_encoded_rows(
            block_on(r.query(&mut p, sql)).unwrap_or_else(|e| panic!("`{sql}` failed: {e:?}")),
        );
        assert!(rows.is_empty(), "`{sql}` must return 0 rows");
        assert_eq!(r.last_stmt().engine, Engine::New, "`{sql}`");
    }

    // 3. The 4 Go-runtime-only local profile tables return Go's "cannot retrieve <name> profile" error (R11).
    for (tbl, expected) in [
        ("tidb_profile_mutex", "cannot retrieve mutex profile"),
        ("tidb_profile_allocs", "cannot retrieve allocs profile"),
        ("tidb_profile_block", "cannot retrieve block profile"),
        (
            "tidb_profile_goroutines",
            "cannot retrieve goroutine profile",
        ),
    ] {
        let sql = format!("SELECT * FROM performance_schema.{tbl}");
        let err = block_on(r.query(&mut p, &sql)).unwrap_err();
        assert!(
            err.message.contains(expected),
            "`{sql}` error `{}` did not contain `{expected}`",
            err.message
        );
    }
}

#[test]
fn d0916_do_and_explain_for_route_to_new_stack() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();
    let mut p = poc();
    let mut r = real(NewStackMode::Fallback, &p);

    // 1. DO routes to the new stack, evaluates user variable side effect, returns OK packet (no rows).
    let res = rt.block_on(r.query(&mut p, "DO 1, @d0916 := 77")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(matches!(res, Response::Ok(_)), "expected Ok, got {res:?}");

    let res = rt.block_on(r.query(&mut p, "SELECT @d0916")).unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    let Response::Encoded(rs) = res else {
        panic!("expected Encoded result set, got {res:?}");
    };
    assert_eq!(rs.rows, vec![vec![2, b'7', b'7']]);

    // 2. Text PREPARE / EXECUTE of DO routes to the new stack.
    rt.block_on(r.query(&mut p, "PREPARE pdo FROM 'DO @d0916_p := ?'"))
        .unwrap();
    rt.block_on(r.query(&mut p, "SET @d0916_v = 88")).unwrap();
    let res = rt
        .block_on(r.query(&mut p, "EXECUTE pdo USING @d0916_v"))
        .unwrap();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert!(matches!(res, Response::Ok(_)), "expected Ok, got {res:?}");
    let res = rt.block_on(r.query(&mut p, "SELECT @d0916_p")).unwrap();
    let Response::Encoded(rs) = res else {
        panic!("expected Encoded result set, got {res:?}");
    };
    assert_eq!(rs.rows, vec![vec![2, b'8', b'8']]);

    // 3. EXPLAIN FOR CONNECTION routes to the new stack and returns 1094 (not PoC 1235).
    let err = rt
        .block_on(r.query(&mut p, "EXPLAIN FOR CONNECTION 999999"))
        .unwrap_err();
    assert_eq!(r.last_stmt().engine, Engine::New);
    assert_eq!(err.code, 1094);
}

/// Exhaustive D10.11 regression test: after removing the `allow_mem_table` allowlist,
/// iterate over EVERY registered memory table across `INFORMATION_SCHEMA` (93),
/// `PERFORMANCE_SCHEMA` (33), and `METRICS_SCHEMA` (all registered metric tables):
/// 1. Every non-cluster table plans cleanly via `EXPLAIN SELECT *` on `Engine::New`.
/// 2. `EXPLAIN SELECT * FROM information_schema.tidb_index_usage WHERE ...` exercises the newly
///    wired `InfoSchemaTiDBIndexUsageExtractor` pushdown.
/// 3. Executing `SELECT *` asserts every table's exact expected outcome:
///    - Expected-success tables assert column count and column names match `TableInfo` metadata;
///      Go fixed-empty tables (12 `INFORMATION_SCHEMA` + 17 `PERFORMANCE_SCHEMA`) assert 0 rows;
///      populated tables assert non-empty rows.
///    - Blocked / permanently-X tables assert exact error code (`1235`) and `blocked-by:` tag.
///    - Go-only R11 profile tables and store-less PD/TiKV tables assert exact error code and text.
#[test]
fn d1011_all_memory_tables_plan_and_execute_without_panic() {
    use std::collections::BTreeSet;

    #[derive(Clone, Copy, Debug)]
    enum Expected {
        /// Must succeed with column count & names matching metadata, and >= 1 row.
        OkNonEmpty,
        /// Must succeed with column count & names matching metadata, and 0 rows.
        OkEmpty,
        /// Must fail with exact MySQL error code and message substring.
        Err { code: u16, needle: &'static str },
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    let mut p = poc();
    p.values.current_db = Some("information_schema".into());
    let mut r = real(NewStackMode::Strict, &p);

    // 1. Verify InfoSchemaTiDBIndexUsageExtractor is wired in PlanBuilder.buildMemTable.
    let (_, explain_rows) = decode_encoded_rows(
        rt.block_on(r.query(
            &mut p,
            "EXPLAIN SELECT * FROM information_schema.tidb_index_usage WHERE table_schema = 'test' AND index_name = 'idx_a'",
        ))
        .expect("EXPLAIN on tidb_index_usage must succeed"),
    );
    assert_eq!(r.last_stmt().engine, Engine::New);
    let explain_text: String = explain_rows
        .iter()
        .flat_map(|row| row.iter().filter_map(|c| c.as_deref()))
        .collect::<Vec<_>>()
        .join(" | ");
    assert!(
        explain_text.contains(r#"table_schema:["test"]"#)
            && explain_text.contains(r#"index_name:["idx_a"]"#),
        "EXPLAIN for tidb_index_usage must show pushed-down predicates, got: {explain_text}"
    );

    // 2. Collect every registered table via SQL `SHOW TABLES FROM <db>` across all 3 memory DBs.
    let mut collect_tables = |db: &str| -> Vec<String> {
        let sql = format!("SHOW TABLES FROM {db}");
        let (_, rows) = decode_encoded_rows(
            rt.block_on(r.query(&mut p, &sql))
                .unwrap_or_else(|e| panic!("`{sql}` failed: {e:?}")),
        );
        let mut names: Vec<String> = rows
            .into_iter()
            .map(|row| row[0].as_deref().unwrap_or_default().to_ascii_lowercase())
            .collect();
        names.sort();
        names
    };

    let is_tables = collect_tables("information_schema");
    let ps_tables = collect_tables("performance_schema");
    let ms_tables = collect_tables("metrics_schema");
    assert_eq!(
        is_tables.len(),
        93,
        "INFORMATION_SCHEMA must have 93 tables"
    );
    assert_eq!(
        ps_tables.len(),
        33,
        "PERFORMANCE_SCHEMA must have 33 tables"
    );
    assert!(
        ms_tables.len() >= 200,
        "METRICS_SCHEMA must have >= 200 tables, got {}",
        ms_tables.len()
    );

    // Tables in INFORMATION_SCHEMA that always return >= 1 row on a fresh local session.
    const IS_NON_EMPTY: &[&str] = &[
        "character_sets",
        "collation_character_set_applicability",
        "collations",
        "columns",
        "engines",
        "inspection_rules",
        "key_column_usage",
        "keywords",
        "memory_usage",
        "metrics_tables",
        "partitions",
        "schemata",
        "session_variables",
        "statements_summary",
        "statements_summary_history",
        "statistics",
        "table_constraints",
        "tables",
        "tidb_indexes",
        "tidb_servers_info",
        "variables_info",
    ];
    // Tables in INFORMATION_SCHEMA that return a specific error on a store-less / mock-store session
    // (or are explicitly blocked-by:X).
    const IS_EXPECTED_ERRORS: &[(&str, u16, &str)] = &[
        ("attributes", 1105, "pd http client is not initialized"),
        ("cluster_config", 1105, "storage is not an etcd backend"),
        ("cluster_hardware", 1105, "storage is not an etcd backend"),
        ("cluster_info", 1105, "storage is not an etcd backend"),
        ("cluster_load", 1105, "storage is not an etcd backend"),
        ("cluster_log", 1105, "storage is not an etcd backend"),
        ("cluster_systeminfo", 1105, "storage is not an etcd backend"),
        ("data_lock_waits", 8026, "not implemented"),
        ("ddl_jobs", 1105, "unwired test store"),
        ("inspection_summary", 1105, "infoSyncer is not initialized"),
        ("metrics_summary", 1105, "infoSyncer is not initialized"),
        (
            "metrics_summary_by_label",
            1105,
            "infoSyncer is not initialized",
        ),
        (
            "resource_groups",
            1105,
            "resource group client is not initialized",
        ),
        (
            "table_storage_stats",
            1105,
            "Please add where clause to filter the column TABLE_SCHEMA",
        ),
        ("tidb_hot_regions", 1105, "storage"),
        ("tidb_hot_regions_history", 1105, "storage"),
        ("tidb_index_usage", 1235, "blocked-by:X"),
        (
            "tiflash_indexes",
            1105,
            "not an TiKV or TiFlash store instance",
        ),
        (
            "tiflash_segments",
            1105,
            "not an TiKV or TiFlash store instance",
        ),
        (
            "tiflash_tables",
            1105,
            "not an TiKV or TiFlash store instance",
        ),
        ("tikv_region_peers", 1105, "storage"),
        ("tikv_region_status", 1105, "storage"),
        ("tikv_store_status", 1105, "storage"),
    ];
    // Explicit PERFORMANCE_SCHEMA profile tables that error on a store-less / profiler-less test.
    const PS_EXPECTED_ERRORS: &[(&str, u16, &str)] = &[
        ("tidb_profile_mutex", 1105, "cannot retrieve mutex profile"),
        (
            "tidb_profile_allocs",
            1105,
            "cannot retrieve allocs profile",
        ),
        ("tidb_profile_block", 1105, "cannot retrieve block profile"),
        (
            "tidb_profile_goroutines",
            1105,
            "cannot retrieve goroutine profile",
        ),
        (
            "tidb_profile_cpu",
            1105,
            "CPU profiling is not enabled in this build",
        ),
        (
            "tidb_profile_memory",
            1105,
            "heap profiling is not enabled in this build",
        ),
        (
            "tikv_profile_cpu",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
        (
            "pd_profile_cpu",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
        (
            "pd_profile_memory",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
        (
            "pd_profile_mutex",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
        (
            "pd_profile_allocs",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
        (
            "pd_profile_block",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
        (
            "pd_profile_goroutines",
            1105,
            "storage is not an etcd/TiKV backend",
        ),
    ];

    let expected_for = |db: &str, tbl: &str| -> Expected {
        if db == "metrics_schema" {
            // Queried with LIMIT 0: exact column metadata + 0 rows.
            return Expected::OkEmpty;
        }
        if db == "performance_schema" {
            if tbl == "session_variables" {
                return Expected::OkNonEmpty;
            }
            if let Some(&(_, code, needle)) = PS_EXPECTED_ERRORS.iter().find(|(t, _, _)| *t == tbl)
            {
                return Expected::Err { code, needle };
            }
            // All remaining 19 PERFORMANCE_SCHEMA tables (17 Go fixed-empty + 2 session_connect_attrs
            // without SessionManager) must succeed with 0 rows and exact metadata columns.
            return Expected::OkEmpty;
        }
        // information_schema
        if tidb_infoschema::memtables::is_empty_information_schema_table(tbl) {
            return Expected::OkEmpty;
        }
        if let Some(&(_, code, needle)) = IS_EXPECTED_ERRORS.iter().find(|(t, _, _)| *t == tbl) {
            return Expected::Err { code, needle };
        }
        if IS_NON_EMPTY.contains(&tbl) {
            return Expected::OkNonEmpty;
        }
        // Remaining INFORMATION_SCHEMA runtime tables (empty on a fresh store-less test session).
        Expected::OkEmpty
    };

    let mut cluster_table_count = 0usize;
    let mut mem_table_count = 0usize;
    let mut seen_non_empty_is = BTreeSet::new();
    let mut seen_err_is = BTreeSet::new();
    let mut seen_err_ps = BTreeSet::new();
    let mut fixed_empty_is_count = 0usize;
    let mut mismatches: Vec<String> = Vec::new();

    for (db, tables) in [
        ("information_schema", is_tables),
        ("performance_schema", ps_tables),
        ("metrics_schema", ms_tables),
    ] {
        for tbl in tables {
            if tidb_infoschema::cluster::is_cluster_table_by_name(db, &tbl) {
                cluster_table_count += 1;
                let explain_sql = format!("EXPLAIN SELECT * FROM {db}.`{tbl}`");
                match rt.block_on(r.query(&mut p, &explain_sql)) {
                    Err(err) if err.code == 1235 && err.message.contains("blocked-by:X") => {}
                    other => {
                        mismatches.push(format!(
                            "cluster `{explain_sql}` expected Err(code=1235, blocked-by:X), got {other:?}"
                        ));
                    }
                }
                continue;
            }
            mem_table_count += 1;

            // Fetch expected column names from TableInfo metadata via SHOW COLUMNS.
            let cols_sql = format!("SHOW COLUMNS FROM {db}.`{tbl}`");
            let (_, col_rows) = decode_encoded_rows(
                rt.block_on(r.query(&mut p, &cols_sql))
                    .unwrap_or_else(|e| panic!("`{cols_sql}` failed: {e:?}")),
            );
            let expected_col_names: Vec<String> = col_rows
                .into_iter()
                .map(|row| row[0].as_deref().unwrap_or_default().to_owned())
                .collect();
            assert!(
                !expected_col_names.is_empty(),
                "`{db}.{tbl}` metadata must declare at least 1 column"
            );

            // (a) EXPLAIN SELECT * must always plan cleanly via buildMemTable on Engine::New.
            let explain_sql = format!("EXPLAIN SELECT * FROM {db}.`{tbl}`");
            rt.block_on(r.query(&mut p, &explain_sql))
                .unwrap_or_else(|e| {
                    panic!("`{explain_sql}` failed to plan: {e:?}");
                });
            assert_eq!(r.last_stmt().engine, Engine::New, "`{explain_sql}`");

            // (b) Execute SELECT * and assert exact expected outcome for every single table.
            let exec_sql = if db == "metrics_schema" {
                format!("SELECT * FROM {db}.`{tbl}` LIMIT 0")
            } else {
                format!("SELECT * FROM {db}.`{tbl}`")
            };
            let expected = expected_for(db, &tbl);
            if db == "information_schema"
                && tidb_infoschema::memtables::is_empty_information_schema_table(&tbl)
            {
                fixed_empty_is_count += 1;
            }

            match (expected, rt.block_on(r.query(&mut p, &exec_sql))) {
                (Expected::OkNonEmpty | Expected::OkEmpty, Ok(resp)) => {
                    assert_eq!(r.last_stmt().engine, Engine::New, "`{exec_sql}`");
                    let (actual_cols, rows) = decode_encoded_rows(resp);
                    let actual_col_names: Vec<String> =
                        actual_cols.into_iter().map(|c| c.name).collect();
                    assert_eq!(
                        actual_col_names, expected_col_names,
                        "`{exec_sql}` result columns must match TableInfo metadata"
                    );
                    match expected {
                        Expected::OkNonEmpty => {
                            if rows.is_empty() {
                                mismatches.push(format!(
                                    "`{exec_sql}` expected OkNonEmpty, got Ok(0 rows)"
                                ));
                            } else if db == "information_schema" {
                                seen_non_empty_is.insert(tbl.clone());
                            }
                        }
                        Expected::OkEmpty => {
                            if !rows.is_empty() {
                                mismatches.push(format!(
                                    "`{exec_sql}` expected OkEmpty, got Ok({} rows)",
                                    rows.len()
                                ));
                            }
                        }
                        Expected::Err { .. } => unreachable!(),
                    }
                }
                (Expected::OkNonEmpty | Expected::OkEmpty, Err(err)) => {
                    mismatches.push(format!(
                        "`{exec_sql}` expected {expected:?}, got Err(code={}, msg={:?})",
                        err.code, err.message
                    ));
                }
                (Expected::Err { code, needle }, Ok(resp)) => {
                    let (_, rows) = decode_encoded_rows(resp);
                    mismatches.push(format!(
                        "`{exec_sql}` expected Err(code={code}, needle={needle:?}), got Ok({} rows)",
                        rows.len()
                    ));
                }
                (Expected::Err { code, needle }, Err(err)) => {
                    if err.code != code
                        || !err
                            .message
                            .to_ascii_lowercase()
                            .contains(&needle.to_ascii_lowercase())
                    {
                        mismatches.push(format!(
                            "`{exec_sql}` expected Err(code={code}, needle={needle:?}), got Err(code={}, msg={:?})",
                            err.code, err.message
                        ));
                    } else {
                        assert!(
                            !err.message.contains("D10.11")
                                && !err.message.contains("unknown memory table"),
                            "`{exec_sql}` unexpected error: {err:?}"
                        );
                        if db == "information_schema" {
                            seen_err_is.insert(tbl.clone());
                        } else if db == "performance_schema" {
                            seen_err_ps.insert(tbl.clone());
                        }
                    }
                }
            }
        }
    }

    assert!(
        mismatches.is_empty(),
        "memory-table expectation mismatches ({}):\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );

    assert_eq!(
        fixed_empty_is_count, 12,
        "all 12 Go fixed-empty INFORMATION_SCHEMA tables must be verified"
    );
    assert_eq!(seen_non_empty_is.len(), IS_NON_EMPTY.len());
    assert_eq!(seen_err_is.len(), IS_EXPECTED_ERRORS.len());
    assert_eq!(seen_err_ps.len(), PS_EXPECTED_ERRORS.len());
    assert_eq!(
        cluster_table_count, 12,
        "INFORMATION_SCHEMA must have 12 ClusterTables (11 CLUSTER_* + TIFLASH_REPLICA)"
    );
    assert!(
        mem_table_count >= 81 + 33 + 200,
        "expected >= 314 non-cluster memory tables exercised, got {mem_table_count}"
    );
}

/// Follow-up regression test for `#1589` review (Lucky): verifies that `Owner::New` and
/// `Owner::Both` `COM_STMT_EXECUTE` error exits on the streaming (`try_execute_prepared_streaming`)
/// and buffered (`execute`) paths call `PocEngine::start_new_stack_statement` exactly once across:
/// - `Owner::New` streaming `NotRun::Blocked` (`external_shadow = false` and `true`)
/// - `Owner::New` streaming `NotRun::NotIdle` (`external_shadow = false` and `true`)
/// - `Owner::New` buffered `NotRun::NotIdle`
/// - `Owner::Both` streaming `NotRun::Blocked` (`Strict` and `external_shadow = true`) and
///   `NotRun::NotIdle` (`external_shadow = true`)
///
/// Note on `NotRun::Unrestorable`: `try_new_core` passes `fallback = false` for `Owner::New` (so
/// `cp` is `None` at `router/mod.rs:2337`), and even when `fallback = true`, the `not_ready` check
/// returns `NotRun::NotIdle` before taking `checkpoint()`, so `Session::restore` (`checkpoint.rs:114`)
/// cannot fail through `try_new_core`.
#[test]
fn execute_streaming_owner_new_and_both_blocked_and_not_idle_start_statement_once() {
    fn start_entries(p: &FakePoc) -> Vec<&str> {
        p.log
            .iter()
            .filter(|l| l.starts_with("start"))
            .map(String::as_str)
            .collect()
    }

    let make_non_idle = |r: &mut Router| {
        let core = r.new.session_mut().core_mut();
        block_on(core.prepare_txn_ctx()).unwrap();
        tidb_sessiontxn::TxnManager::advise_warmup(core).unwrap();
        assert!(!r.new.session().is_idle());
    };

    let enable_shadow = |r: &mut Router| {
        r.new.session_mut().set_external_read_config(
            tidb_session::external_read_ts::ExternalReadConfig::new(
                tidb_sessiontxn::sctx::ExternalReadTs::Pinned(42),
                Duration::ZERO,
            ),
        );
    };

    // 1. Owner::New streaming `Blocked` (both external_shadow=false and external_shadow=true).
    for shadow in [false, true] {
        let mut p = poc();
        p.prepare_fails = true;
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        assert!(matches!(r.owner(1), Some(Owner::New { .. })));
        if shadow {
            enable_shadow(&mut r);
        }
        script.lock().unwrap().answer = Some(Answer::Blocked("D10.4"));
        p.log.clear();
        let outcome = block_on(r.try_execute_prepared_streaming(&mut p, 1, &[]));
        if shadow {
            assert!(matches!(outcome, StreamingOutcome::Error(_)), "shadow=true");
        } else {
            assert!(
                matches!(outcome, StreamingOutcome::Poc(Err(_))),
                "shadow=false"
            );
        }
        assert_eq!(
            start_entries(&p),
            vec!["start_new Select"],
            "Owner::New streaming Blocked (shadow={shadow}): {:?}",
            p.log
        );
    }

    // 2. Owner::New streaming `NotIdle` (both external_shadow=false and external_shadow=true).
    for shadow in [false, true] {
        let mut p = poc();
        p.prepare_fails = true;
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        assert!(matches!(r.owner(1), Some(Owner::New { .. })));
        if shadow {
            enable_shadow(&mut r);
        }
        make_non_idle(&mut r);
        p.log.clear();
        let outcome = block_on(r.try_execute_prepared_streaming(&mut p, 1, &[]));
        if shadow {
            assert!(matches!(outcome, StreamingOutcome::Error(_)), "shadow=true");
        } else {
            assert!(
                matches!(outcome, StreamingOutcome::Poc(Err(_))),
                "shadow=false"
            );
        }
        assert_eq!(
            start_entries(&p),
            vec!["start_new Select"],
            "Owner::New streaming NotIdle (shadow={shadow}): {:?}",
            p.log
        );
    }

    // 3. Owner::New buffered `NotIdle`.
    {
        let mut p = poc();
        p.prepare_fails = true;
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        assert!(matches!(r.owner(1), Some(Owner::New { .. })));
        make_non_idle(&mut r);
        p.log.clear();
        let res = block_on(r.execute(&mut p, 1, vec![]));
        assert!(res.is_err());
        assert_eq!(
            start_entries(&p),
            vec!["start_new Select"],
            "Owner::New buffered NotIdle: {:?}",
            p.log
        );
    }

    // 4. Owner::Both streaming `Blocked` (Strict & shadow) and `NotIdle` (shadow).
    for (mode, shadow) in [
        (NewStackMode::Strict, false),
        (NewStackMode::Fallback, true),
    ] {
        let mut p = poc();
        let (mut r, script) = scripted(mode, &p);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
        if shadow {
            enable_shadow(&mut r);
        }
        script.lock().unwrap().answer = Some(Answer::Blocked("D10.4"));
        p.log.clear();
        let outcome = block_on(r.try_execute_prepared_streaming(&mut p, 1, &[]));
        assert!(matches!(outcome, StreamingOutcome::Error(_)));
        assert_eq!(
            start_entries(&p),
            vec!["start_new Select"],
            "Owner::Both streaming Blocked ({mode:?}, shadow={shadow}): {:?}",
            p.log
        );
    }
    {
        let mut p = poc();
        let (mut r, script) = scripted(NewStackMode::Fallback, &p);
        script.lock().unwrap().prepare = Some(Answer::Rows);
        block_on(r.prepare(&mut p, 1, POINT)).unwrap();
        assert!(matches!(r.owner(1), Some(Owner::Both { .. })));
        enable_shadow(&mut r);
        make_non_idle(&mut r);
        p.log.clear();
        let outcome = block_on(r.try_execute_prepared_streaming(&mut p, 1, &[]));
        assert!(matches!(outcome, StreamingOutcome::Error(_)));
        assert_eq!(
            start_entries(&p),
            vec!["start_new Select"],
            "Owner::Both streaming NotIdle (shadow=true): {:?}",
            p.log
        );
    }
}

/// Deterministic regression test for `#1612`:
/// Injects a DDL advancing a real `Domain` from schema version `v` to `v + 1` deterministically
/// *inside* `NewStack::refresh_info_schema()` (after the session pins statement-start `v`, before
/// `Router::schema_check()` reads `PocRegistry::new_stack_schema_version()`).
///
/// Asserts across both `NewStackMode::Strict` and `NewStackMode::Fallback` that `SELECT`, `USE`,
/// `COM_STMT_PREPARE`, and `COM_STMT_EXECUTE`:
/// 1. Stay on `Engine::New` (never falling back to PoC with `Reason::SchemaVersion`).
/// 2. Route `COM_STMT_PREPARE` through `prepare_standby` (not full PoC `prepare`).
/// 3. Keep `tidbrs_poc_schema_full_load_total` delta == 0.
#[test]
fn issue_1612_concurrent_ddl_between_refresh_and_schema_check_stays_on_new_stack_with_zero_poc_full_loads()
 {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tidb_domain::{DomainInitConfig, GlobalVersionEvent, InfoSyncer, SchemaSyncer, ServerInfo};
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tokio::sync::watch;

    struct DummySyncer {
        done_tx: watch::Sender<bool>,
    }
    impl DummySyncer {
        fn new() -> Arc<Self> {
            let (done_tx, _) = watch::channel(false);
            Arc::new(Self { done_tx })
        }
    }
    impl SchemaSyncer for DummySyncer {
        fn init(&self) -> BoxFut<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn recv_global_version(&self) -> BoxFut<'_, GlobalVersionEvent> {
            Box::pin(std::future::pending())
        }
        fn watch_global_schema_ver(&self) {}
        fn update_self_version(&self, _: i64, _: i64) -> BoxFut<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn done(&self) -> watch::Receiver<bool> {
            self.done_tx.subscribe()
        }
        fn restart(&self) -> BoxFut<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn remove_self_version_path(&self) -> BoxFut<'_, Result<(), tidb_base::Error>> {
            Box::pin(async { Ok(()) })
        }
        fn revoke_session(&self) -> BoxFut<'_, ()> {
            Box::pin(async {})
        }
        fn close(&self) -> BoxFut<'_, ()> {
            Box::pin(async {})
        }
    }

    /// Wrapper that deterministically advances `domain` by +1 version immediately *after*
    /// `inner.refresh_info_schema()` pins statement-start version `N`, so `Router::schema_check`
    /// always sees `self.new.info_schema_version() == Some(N)` while
    /// `poc.admissible_schema_version() == Some(N + 1)`.
    struct DdlOnRefreshNewStack {
        inner: NewSession,
        domain: Arc<tidb_domain::Domain>,
        next_ver: Arc<AtomicI64>,
        next_ts: Arc<std::sync::atomic::AtomicU64>,
        injected_ddls: Arc<AtomicUsize>,
    }

    impl NewStack for DdlOnRefreshNewStack {
        fn session(&self) -> &tidb_session::Session {
            self.inner.session()
        }
        fn session_mut(&mut self) -> &mut tidb_session::Session {
            self.inner.session_mut()
        }
        fn info_schema_version(&self) -> Option<i64> {
            self.inner.info_schema_version()
        }
        fn refresh_info_schema(&mut self) {
            self.inner.refresh_info_schema();
            let v = self.next_ver.fetch_add(1, Ordering::SeqCst);
            let ts = self.next_ts.fetch_add(1 << 18, Ordering::SeqCst);
            // Build an InfoSchemaV2 at version `v` and publish it to `domain` right before
            // `Router::schema_check()` runs.
            let mut id_ft = FieldType::new(tidb_base::mysql::TypeLonglong);
            id_ft.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
            let t = TableInfo {
                id: 110,
                dbid: 2,
                name: CIStr::new("sbtest1"),
                columns: Some(vec![Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("id"),
                    offset: 0,
                    field_type: id_ft,
                    state: StatePublic,
                    ..Default::default()
                })]),
                pk_is_handle: true,
                state: StatePublic,
                version: 5,
                max_column_id: 1,
                ..Default::default()
            };
            let mut db = DBInfo {
                id: 2,
                name: CIStr::new("test"),
                charset: "utf8mb4".to_owned(),
                collate: "utf8mb4_bin".to_owned(),
                state: StatePublic,
                ..Default::default()
            };
            db.deprecated.tables = Some(vec![Arc::new(t)]);
            let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
            let is = futures::executor::block_on(async {
                b.init_with_db_infos(vec![db], vec![], vec![], v)
                    .await
                    .unwrap();
                Arc::new(b.build(v as u64).await)
            });
            self.domain.info_cache().insert(is, ts);
            self.domain.schema_validator().update(ts, v - 1, v, None);
            self.injected_ddls.fetch_add(1, Ordering::SeqCst);
        }
        fn can_prepare(&self) -> bool {
            self.inner.can_prepare()
        }
        fn execute<'a>(
            &'a mut self,
            stmt: tidb_parser::ast::Stmt,
            sql: &'a str,
        ) -> BoxFut<'a, Result<Response, tidb_base::Error>> {
            self.inner.execute(stmt, sql)
        }
        fn prepare<'a>(
            &'a mut self,
            sql: &'a str,
        ) -> BoxFut<'a, Result<NewPrepared, tidb_base::Error>> {
            self.inner.prepare(sql)
        }
        fn execute_prepared<'a>(
            &'a mut self,
            stmt_id: u32,
            params: &'a [Param],
            raw: &'a RawParams,
        ) -> BoxFut<'a, Result<Response, tidb_base::Error>> {
            self.inner.execute_prepared(stmt_id, params, raw)
        }
        fn close(&mut self, stmt_id: u32) {
            self.inner.close(stmt_id);
        }
    }

    struct TrackingPoc {
        inner: FakePoc,
        standby_prepares: usize,
        full_prepares: usize,
        poc_runs: usize,
        poc_executes: usize,
    }
    impl PocEngine for TrackingPoc {
        fn admissible_schema_version(&self) -> Option<i64> {
            self.inner.admissible_schema_version()
        }
        fn in_txn(&self) -> bool {
            self.inner.in_txn()
        }
        fn values(&self) -> PocValues {
            self.inner.values()
        }
        fn set_applied(&self) -> usize {
            self.inner.set_applied()
        }
        fn begin_command(&mut self) {
            self.inner.begin_command();
        }
        fn start_statement(&mut self, kind: StmtType, parse: Duration) {
            self.inner.start_statement(kind, parse);
        }
        fn start_new_stack_statement(&mut self, kind: StmtType, parse: Duration) {
            self.inner.start_new_stack_statement(kind, parse);
        }
        fn start_fallback_statement(&mut self, kind: StmtType, parse: Duration, s: bool, c: bool) {
            self.inner.start_fallback_statement(kind, parse, s, c);
        }
        fn run<'a>(&'a mut self, lowered: &'a Lowered) -> BoxFut<'a, Result<Response, SqlError>> {
            self.poc_runs += 1;
            self.inner.run(lowered)
        }
        fn prepare(
            &mut self,
            stmt_id: u32,
            lowered: Lowered,
        ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
            self.full_prepares += 1;
            self.inner.prepare(stmt_id, lowered)
        }
        fn prepare_standby(
            &mut self,
            stmt_id: u32,
            lowered: Lowered,
        ) -> BoxFut<'_, Result<PreparedInfo, SqlError>> {
            self.standby_prepares += 1;
            self.inner.prepare(stmt_id, lowered)
        }
        fn execute(
            &mut self,
            stmt_id: u32,
            params: Vec<Param>,
        ) -> BoxFut<'_, Result<Response, SqlError>> {
            self.poc_executes += 1;
            self.inner.execute(stmt_id, params)
        }
        fn close(&mut self, stmt_id: u32) {
            self.inner.close(stmt_id);
        }
        fn clear_warnings(&mut self) {
            self.inner.clear_warnings();
        }
        fn warning_count(&self) -> i64 {
            self.inner.warning_count()
        }
        fn set_cacheability(&mut self, stmt_id: u32, c: crate::plan_cache::PrepareCacheability) {
            self.inner.set_cacheability(stmt_id, c);
        }
        fn set_db_from_new(&mut self, db: Option<String>, collation: Option<String>) {
            self.inner.set_db_from_new(db, collation);
        }
        fn set_session_values_from_new(&mut self, changed: &[(String, String)]) -> Vec<String> {
            self.inner.set_session_values_from_new(changed)
        }
        fn set_prev_stmt(&mut self, last: &LastStmtInfo) {
            self.inner.set_prev_stmt(last);
        }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    struct EmptyIter(tidb_kv::Key);
    impl tidb_kv::kv::Iterator for EmptyIter {
        fn valid(&self) -> bool {
            false
        }
        fn key(&self) -> &tidb_kv::Key {
            &self.0
        }
        fn value(&self) -> &[u8] {
            &[]
        }
        fn next(&mut self) -> tidb_kv::kv::KvFuture<'_, ()> {
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {}
    }

    struct EmptyMetaSnap;
    impl tidb_kv::kv::Getter for EmptyMetaSnap {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a tidb_kv::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }
    impl tidb_kv::kv::Retriever for EmptyMetaSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async {
                Ok(Box::new(EmptyIter(tidb_kv::Key::from(Vec::new())))
                    as Box<dyn tidb_kv::kv::Iterator + 'a>)
            })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> tidb_kv::kv::KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async {
                Ok(Box::new(EmptyIter(tidb_kv::Key::from(Vec::new())))
                    as Box<dyn tidb_kv::kv::Iterator + 'a>)
            })
        }
    }
    impl tidb_kv::kv::BatchGetter for EmptyMetaSnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [tidb_kv::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> tidb_kv::kv::KvFuture<'a, HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Ok(HashMap::new()) })
        }
    }
    impl tidb_kv::kv::Snapshot for EmptyMetaSnap {
        fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
    }

    struct EmptyMetaStorage(Arc<dyn tidb_kv::kv::Storage>);
    impl tidb_kv::kv::Storage for EmptyMetaStorage {
        fn begin<'a>(
            &'a self,
            opts: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            self.0.begin(opts)
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            Arc::new(EmptyMetaSnap)
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            self.0.get_client()
        }
        fn close(&self) -> Result<(), tidb_base::Error> {
            self.0.close()
        }
        fn uuid(&self) -> String {
            self.0.uuid()
        }
        fn current_version<'a>(
            &'a self,
            scope: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            self.0.current_version(scope)
        }
        fn name(&self) -> String {
            self.0.name()
        }
        fn describe(&self) -> String {
            self.0.describe()
        }
        fn get_min_safe_ts(&self, scope: &str) -> u64 {
            self.0.get_min_safe_ts(scope)
        }
    }

    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut new_sess = NewSession::new_with_empty_store(compiled_defaults_cache());
        let storage = Arc::new(EmptyMetaStorage(new_sess.session().sctx().get_store()));
        let domain = Arc::new(tidb_domain::new_domain_with_lease(
            storage,
            Duration::from_secs(45),
        ));
        let _ = rt.block_on(domain.init(DomainInitConfig {
            info_syncer: Some(InfoSyncer::new_unregistered(
                ServerInfo::new("127.0.0.1".to_owned(), 4000, 10080),
                None,
                None,
                None,
            )),
            schema_syncer: Some(DummySyncer::new()),
            skip_register_to_dashboard: true,
            ..Default::default()
        }));
        rt.block_on(domain.reload()).unwrap();
        assert!(domain.ever_synced());

        let base_ts = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64)
            << 18;
        let is_v1 = build_is(&rt, 1);
        domain.info_cache().insert(Arc::clone(&is_v1), base_ts);
        domain.schema_validator().update(base_ts, 0, 1, None);
        let registry = crate::poc_registry::PocRegistry::attach(Arc::clone(&domain));
        assert_eq!(registry.new_stack_schema_version(), Ok(1));

        let mut base_poc = poc();
        base_poc.values.current_db = Some("test".into());
        base_poc.registry = Some(Arc::clone(&registry));
        let mut p = TrackingPoc {
            inner: base_poc,
            standby_prepares: 0,
            full_prepares: 0,
            poc_runs: 0,
            poc_executes: 0,
        };

        new_sess.set_domain_for_test(Arc::clone(&domain));
        new_sess.session_mut().set_domain_info_schema(is_v1);
        new_sess.session_mut().vars_mut().current_db = "test".to_owned();

        let injected_ddls = Arc::new(AtomicUsize::new(0));
        let wrapper = DdlOnRefreshNewStack {
            inner: new_sess,
            domain: Arc::clone(&domain),
            next_ver: Arc::new(AtomicI64::new(2)),
            next_ts: Arc::new(std::sync::atomic::AtomicU64::new(base_ts + (1 << 18))),
            injected_ddls: Arc::clone(&injected_ddls),
        };
        let mut r = Router::new(mode, Box::new(wrapper), &p.values());
        let loads_before = tidb_metrics::poc_schema_full_load_total();

        // 1. SELECT with concurrent DDL advancing Domain between refresh and schema_check.
        rt.block_on(r.query(&mut p, "SELECT id FROM sbtest1 WHERE id = 1"))
            .unwrap_or_else(|e| panic!("mode={mode:?}: SELECT failed: {e:?}"));
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}: SELECT");
        assert_eq!(
            p.poc_runs, 0,
            "mode={mode:?}: SELECT must not fall back to PoC"
        );

        // 2. USE with concurrent DDL advancing Domain between refresh and schema_check.
        rt.block_on(r.query(&mut p, "USE test"))
            .unwrap_or_else(|e| panic!("mode={mode:?}: USE failed: {e:?}"));
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}: USE");
        assert_eq!(
            p.poc_runs, 0,
            "mode={mode:?}: USE must not fall back to PoC"
        );

        // 3. COM_STMT_PREPARE with concurrent DDL advancing Domain between refresh and schema_check.
        rt.block_on(r.prepare(&mut p, 1, "SELECT id FROM sbtest1 WHERE id = ?"))
            .unwrap_or_else(|e| panic!("mode={mode:?}: PREPARE failed: {e:?}"));
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}: PREPARE");
        assert_eq!(
            p.full_prepares, 0,
            "mode={mode:?}: PREPARE on ported query must not call full PoC prepare"
        );
        assert_eq!(
            p.standby_prepares, 1,
            "mode={mode:?}: PREPARE must use standby prepare path"
        );

        // 4. COM_STMT_EXECUTE with concurrent DDL advancing Domain between refresh and schema_check.
        r.set_execute_raw_params(RawParams {
            null_bitmap: vec![0],
            param_types: vec![tidb_base::mysql::TypeLonglong, 0],
            param_values: 1i64.to_le_bytes().to_vec(),
            bound: vec![None],
        });
        rt.block_on(r.execute(
            &mut p,
            1,
            vec![Param {
                ty: tidb_mysql_protocol::ColumnType::LongLong,
                unsigned: false,
                value: tidb_mysql_protocol::Value::Int(1),
            }],
        ))
        .unwrap_or_else(|e| panic!("mode={mode:?}: EXECUTE failed: {e:?}"));
        assert_eq!(r.last_stmt().engine, Engine::New, "mode={mode:?}: EXECUTE");
        assert_eq!(
            p.poc_executes, 0,
            "mode={mode:?}: EXECUTE must not fall back to PoC"
        );

        assert!(
            injected_ddls.load(Ordering::SeqCst) >= 4,
            "mode={mode:?}: test must have injected a DDL on every statement"
        );
        assert_eq!(
            tidb_metrics::poc_schema_full_load_total(),
            loads_before,
            "mode={mode:?}: tidbrs_poc_schema_full_load_total must remain unchanged"
        );
    }
}

fn build_is(rt: &tokio::runtime::Runtime, version: i64) -> Arc<tidb_infoschema::InfoSchemaV2> {
    use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    let mut id_ft = FieldType::new(tidb_base::mysql::TypeLonglong);
    id_ft.add_flag(tidb_base::mysql::PriKeyFlag | tidb_base::mysql::NotNullFlag);
    let t = TableInfo {
        id: 110,
        dbid: 2,
        name: CIStr::new("sbtest1"),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: id_ft,
            state: StatePublic,
            ..Default::default()
        })]),
        pk_is_handle: true,
        state: StatePublic,
        version: 5,
        max_column_id: 1,
        ..Default::default()
    };
    let mut db = DBInfo {
        id: 2,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    db.deprecated.tables = Some(vec![Arc::new(t)]);
    let mut b = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
    rt.block_on(b.init_with_db_infos(vec![db], vec![], vec![], version))
        .unwrap();
    Arc::new(rt.block_on(b.build(version as u64)))
}

/// A session reads its own copy of the domain's InfoSchema: statements must not write the
/// reference count of the one object that every session shares, and a new version still reaches
/// the session at the next refresh.
#[test]
fn sessions_hold_their_own_copy_of_the_domain_info_schema() {
    use std::time::Duration;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let mut new_sess = NewSession::new_with_empty_store(compiled_defaults_cache());
    let domain = Arc::new(tidb_domain::new_domain_with_lease(
        new_sess.session().sctx().get_store(),
        Duration::from_secs(45),
    ));
    let shared = build_is(&rt, 1);
    domain.info_cache().insert(Arc::clone(&shared), 1 << 18);
    new_sess.set_domain_for_test(Arc::clone(&domain));

    let idle_count = Arc::strong_count(&shared);
    new_sess.refresh_info_schema();
    let copy = new_sess.session().sctx().get_domain_info_schema();
    assert!(copy.is_same_snapshot(&shared));
    assert_eq!(copy.schema_meta_version(), 1);
    assert_eq!(Arc::strong_count(&shared), idle_count);

    // An unchanged schema keeps the copy, so what is cached per InfoSchema stays valid.
    new_sess.refresh_info_schema();
    assert!(Arc::ptr_eq(
        &copy,
        &new_sess.session().sctx().get_domain_info_schema()
    ));

    // The domain publishes an unchanged schema again with a newer read timestamp. A session that
    // kept the old one would load tables below the GC safe point.
    let refreshed = Arc::new(shared.clone_and_update_ts(9 << 18));
    assert!(!refreshed.is_same_snapshot(&shared));
    domain.info_cache().insert(Arc::clone(&refreshed), 1 << 18);
    new_sess.refresh_info_schema();
    let copy = new_sess.session().sctx().get_domain_info_schema();
    assert!(copy.is_same_snapshot(&refreshed));
    assert_eq!(copy.schema_meta_version(), 1);

    let newer = build_is(&rt, 2);
    domain.info_cache().insert(Arc::clone(&newer), 2 << 18);
    new_sess.refresh_info_schema();
    let copy = new_sess.session().sctx().get_domain_info_schema();
    assert!(copy.is_same_snapshot(&newer) && !copy.is_same_snapshot(&shared));
    assert_eq!(copy.schema_meta_version(), 2);
}

/// `#1627` R1-S1: prepared `SHOW`, `DESC`/`EXPLAIN <tbl>`, and `ADMIN SHOW` statements route
/// exclusively to `Engine::New` across both text (`PREPARE`/`EXECUTE`) and binary
/// (`COM_STMT_PREPARE`/`COM_STMT_EXECUTE`) protocols, in both `Strict` and `Fallback` modes,
/// including `WHERE`/`LIKE` parameters and repeated executions with changing parameter values.
#[test]
fn r1_s1_prepared_show_and_admin_show_route_to_new_stack() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _enter = rt.enter();

    // Precheck checks: allow_params=true admits SHOW/DESC/ADMIN SHOW with `?` while
    // allow_params=false still rejects raw `?`.
    for (sql, want_direct, want_prepared) in [
        ("SHOW VARIABLES", true, true),
        ("SHOW VARIABLES LIKE ?", false, true),
        ("SHOW VARIABLES WHERE Variable_name = ?", false, true),
        ("SHOW COLUMNS FROM sbtest1 WHERE Field = ?", false, true),
        ("DESC sbtest1", true, true),
        ("EXPLAIN sbtest1", true, true),
        ("ADMIN SHOW DDL", true, true),
        ("ADMIN SHOW DDL JOBS WHERE DB_NAME = ?", false, true),
        ("SHOW WARNINGS", true, true),
        ("SHOW ERRORS", true, true),
        ("SHOW COUNT(*) WARNINGS", true, true),
    ] {
        let parsed = tidb_parser::parse(sql, &Default::default()).unwrap();
        let stmt = &parsed.stmts[0];
        assert_eq!(
            Router::candidate(stmt, false, "test").is_ok(),
            want_direct,
            "direct candidate mismatch for `{sql}`"
        );
        assert_eq!(
            Router::candidate(stmt, true, "test").is_ok(),
            want_prepared,
            "prepared candidate mismatch for `{sql}`"
        );
        assert_eq!(
            precheck::check_prepared_inner_stmt(stmt).is_ok(),
            want_prepared,
            "check_prepared_inner_stmt mismatch for `{sql}`"
        );
    }

    for mode in [NewStackMode::Strict, NewStackMode::Fallback] {
        let mut p = poc();
        p.values.current_db = Some("test".into());
        let mut r = real(mode, &p);

        // 1. Text protocol PREPARE + EXECUTE with WHERE/LIKE `?` and changing parameters.
        rt.block_on(r.query(
            &mut p,
            "PREPARE p_var FROM 'SHOW VARIABLES WHERE Variable_name = ?'",
        ))
        .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        rt.block_on(r.query(&mut p, "SET @v = 'autocommit'"))
            .unwrap();
        let res1 = rt
            .block_on(r.query(&mut p, "EXECUTE p_var USING @v"))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(
            decode_encoded_rows(res1).1,
            vec![vec![Some("autocommit".to_owned()), Some("ON".to_owned())]]
        );

        rt.block_on(r.query(&mut p, "SET @v = 'tidb_max_chunk_size'"))
            .unwrap();
        let res2 = rt
            .block_on(r.query(&mut p, "EXECUTE p_var USING @v"))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(
            decode_encoded_rows(res2).1,
            vec![vec![
                Some("tidb_max_chunk_size".to_owned()),
                Some("1024".to_owned())
            ]]
        );

        // Text protocol: SHOW COLUMNS FROM sbtest1 WHERE Field = ? and DESC sbtest1.
        rt.block_on(r.query(
            &mut p,
            "PREPARE p_col FROM 'SHOW COLUMNS FROM sbtest1 WHERE Field = ?'",
        ))
        .unwrap();
        rt.block_on(r.query(&mut p, "SET @c = 'id'")).unwrap();
        let col_res = rt
            .block_on(r.query(&mut p, "EXECUTE p_col USING @c"))
            .unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(decode_encoded_rows(col_res).1[0][0].as_deref(), Some("id"));

        rt.block_on(r.query(&mut p, "PREPARE p_desc FROM 'DESC sbtest1'"))
            .unwrap();
        let desc_res = rt.block_on(r.query(&mut p, "EXECUTE p_desc")).unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert!(!decode_encoded_rows(desc_res).1.is_empty());

        // 2. Binary protocol COM_STMT_PREPARE + COM_STMT_EXECUTE: SHOW VARIABLES LIKE ?
        let prep_info = rt
            .block_on(r.prepare(&mut p, 101, "SHOW VARIABLES LIKE ?"))
            .unwrap();
        assert_eq!(prep_info.param_count, 1);
        assert_eq!(prep_info.columns.len(), 2);
        assert!(
            matches!(r.owner(101), Some(Owner::New { .. } | Owner::Both { .. })),
            "{mode:?}: expected New/Both owner for prepared SHOW, got {:?}",
            r.owner(101)
        );

        let bin_str_param = |s: &str| {
            let mut vals = Vec::new();
            vals.push(s.len() as u8);
            vals.extend_from_slice(s.as_bytes());
            (
                RawParams {
                    null_bitmap: vec![0],
                    param_types: vec![tidb_base::mysql::TypeVarString, 0],
                    param_values: vals,
                    bound: vec![None],
                },
                vec![Param {
                    ty: tidb_mysql_protocol::ColumnType::VarString,
                    unsigned: false,
                    value: tidb_mysql_protocol::Value::Bytes(s.as_bytes().to_vec()),
                }],
            )
        };
        let (raw1, p1) = bin_str_param("autocommit");
        r.set_execute_raw_params(raw1);
        let b1 = rt.block_on(r.execute(&mut p, 101, p1)).unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(
            decode_binary_rows(b1).1,
            vec![vec![Some("autocommit".to_owned()), Some("ON".to_owned())]]
        );

        let (raw2, p2) = bin_str_param("tidb_max_chunk_size");
        r.set_execute_raw_params(raw2);
        let b2 = rt.block_on(r.execute(&mut p, 101, p2)).unwrap();
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");
        assert_eq!(
            decode_binary_rows(b2).1,
            vec![vec![
                Some("tidb_max_chunk_size".to_owned()),
                Some("1024".to_owned())
            ]]
        );

        // 3. Binary protocol COM_STMT_PREPARE of ADMIN SHOW DDL JOBS WHERE DB_NAME = ?.
        let admin_prep = rt
            .block_on(r.prepare(&mut p, 102, "ADMIN SHOW DDL JOBS WHERE DB_NAME = ?"))
            .unwrap();
        assert_eq!(admin_prep.param_count, 1);
        assert!(!admin_prep.columns.is_empty());
        assert!(
            matches!(r.owner(102), Some(Owner::New { .. } | Owner::Both { .. })),
            "{mode:?}: expected New/Both owner for prepared ADMIN SHOW, got {:?}",
            r.owner(102)
        );
        // Reaching `unwired test store` proves execution ran on Engine::New rather than PoC.
        let (raw3, p3) = bin_str_param("test");
        r.set_execute_raw_params(raw3);
        let admin_err = rt.block_on(r.execute(&mut p, 102, p3)).unwrap_err();
        assert_eq!(admin_err.message, "unwired test store", "{mode:?}");
        assert_eq!(r.last_stmt().engine, Engine::New, "{mode:?}");

        assert!(
            !p.log
                .iter()
                .any(|l| l.starts_with("run ") || l == "execute"),
            "{mode:?}: PoC must not execute any prepared SHOW/ADMIN SHOW: {:?}",
            p.log
        );
    }
}

/// `#1627` R1-S1: retry-unsafe subqueries inside `ADMIN SHOW` (`@@tidb_current_ts` with a
/// subquery) and prepared `SHOW` (`sleep(?)` inside a subquery) remain rejected by precheck
/// rather than admitted to the new stack.
#[test]
fn r1_s1_prepared_show_and_admin_reject_retry_unsafe_subqueries() {
    let p = poc();
    let r = real(NewStackMode::Fallback, &p);

    let admin_stmt = parse("ADMIN SHOW DDL JOBS WHERE JOB_ID = (SELECT @@tidb_current_ts)");
    let ast::Stmt::Admin(ref admin) = admin_stmt else {
        panic!("expected Stmt::Admin");
    };
    for allow_params in [false, true] {
        let err = precheck::admin_precheck(admin, allow_params).unwrap_err();
        assert_eq!(err.reason, Reason::Ast("tidb_current_ts with subquery"));
        assert_eq!(
            r.route(&admin_stmt, &p, allow_params),
            Route::Poc(Reason::Ast("tidb_current_ts with subquery"))
        );
    }
    assert_eq!(
        precheck::check_prepared_inner_stmt(&admin_stmt)
            .unwrap_err()
            .reason,
        Reason::Ast("tidb_current_ts with subquery")
    );

    let show_stmt = parse("SHOW TABLES WHERE Tables_in_test IN (SELECT sleep(?))");
    let ast::Stmt::Show(ref show) = show_stmt else {
        panic!("expected Stmt::Show");
    };
    assert_eq!(
        precheck::show_precheck(show, true).unwrap_err().reason,
        Reason::Ast("side-effecting function in subquery")
    );
    assert_eq!(
        precheck::check_prepared_inner_stmt(&show_stmt)
            .unwrap_err()
            .reason,
        Reason::Ast("side-effecting function in subquery")
    );
    assert_eq!(
        r.route(&show_stmt, &p, true),
        Route::Poc(Reason::Ast("side-effecting function in subquery"))
    );
}
