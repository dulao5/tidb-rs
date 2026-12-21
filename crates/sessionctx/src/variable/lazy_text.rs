//! go-file: pkg/sessionctx/variable/session.go
//!
//! `LazyStmtText`, the parse/plan/execute duration helpers, the parser configuration, the
//! session statement caches and the session-state encoding of `SessionVars` (block D05.2,
//! PR F).

use tidb_base::gostd::time::{self as gotime, Duration, Time};

use super::names::CharacterSetClient;
use super::plan_cache_params::PlanCacheParamList;
use super::session::{SessionVars, StmtCacheValue};
use super::session_methods::PlanCacheStmtKey;
use crate::kvcache::new_simple_lru_cache;
use crate::sessionstates::SessionStates;
use tidb_base::Error;

/// The formatter of [`LazyStmtText`] (Go `func(string) string` on Go string bytes).
pub type LazyTextFormat = Box<dyn Fn(Vec<u8>) -> Vec<u8> + Send + Sync>;

/// LazyStmtText represents the sql text of a stmt that used in log. It's lazily evaluated to
/// reduce the mem allocs. Texts are Go string bytes.
#[derive(Default)]
pub struct LazyStmtText {
    text: Option<Vec<u8>>,
    /// SQL is the statement text.
    pub sql: Vec<u8>,
    /// Redact is the `tidb_redact_log` mode applied by `String`.
    pub redact: String,
    /// Params are the statement's parameters.
    pub params: PlanCacheParamList,
    /// Format post-processes the text.
    pub format: Option<LazyTextFormat>,
}

impl std::fmt::Debug for LazyStmtText {
    // glue: Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyStmtText")
            .field("text", &self.text)
            .field("sql", &self.sql)
            .field("redact", &self.redact)
            .finish_non_exhaustive()
    }
}

impl LazyStmtText {
    /// SetText sets the text directly.
    // go: LazyStmtText.SetText L1
    pub fn set_text(&mut self, text: &[u8]) {
        self.text = Some(text.to_vec());
    }

    /// Update resets the lazy text and leads to re-eval for next `s.String()`. It copies
    /// params so it's safe to use `SessionVars.PlanCacheParams` directly without worrying
    /// about the params get reset later.
    // go: LazyStmtText.Update L1
    pub fn update(&mut self, redact: &str, sql: &[u8], params: Option<&PlanCacheParamList>) {
        self.text = None;
        self.sql = sql.to_vec();
        self.redact = redact.to_owned();
        self.params.reset();
        if let Some(params) = params {
            self.params
                .set_for_non_prep_cache(params.for_non_prep_cache());
            self.params.append(params.all_param_values());
        }
    }

    /// String implements fmt.Stringer. `None` (Go's nil receiver) gives "".
    // go: LazyStmtText.String L1
    pub fn string(this: Option<&mut LazyStmtText>) -> Vec<u8> {
        let Some(s) = this else {
            return Vec::new();
        };
        if s.text.is_none() {
            let mut input = s.sql.clone();
            input.extend_from_slice(&s.params.string());
            let mut text = tidb_base::redact::string_bytes(&s.redact, &input);
            if let Some(format) = &s.format {
                text = format(text);
            }
            s.text = Some(text);
        }
        s.text.clone().unwrap_or_default()
    }
}

/// `parser.ParserConfig`, as built by [`SessionVars::build_parser_config`].
// glue: carrier of pkg/parser ParserConfig (the Rust parser takes `ParseOptions`)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ParserConfig {
    /// EnableWindowFunction.
    pub enable_window_function: bool,
    /// EnableStrictDoubleTypeCheck.
    pub enable_strict_double_type_check: bool,
    /// SkipPositionRecording.
    pub skip_position_recording: bool,
}

/// `parser.ParseParam`: the charset parameters `GetParseParams` returns.
// glue: carrier of pkg/parser ParseParam (CharsetConnection, CollationConnection, CharsetClient)
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseParam {
    /// `parser.CharsetConnection`.
    CharsetConnection(String),
    /// `parser.CollationConnection`.
    CollationConnection(String),
    /// `parser.CharsetClient`.
    CharsetClient(String),
}

impl SessionVars {
    /// BuildParserConfig generate parser.ParserConfig for initial parser
    // go: SessionVars.BuildParserConfig L1
    pub fn build_parser_config(&self) -> ParserConfig {
        ParserConfig {
            enable_window_function: self.enable_window_function,
            enable_strict_double_type_check: self.enable_strict_double_type_check,
            skip_position_recording: true,
        }
    }

    /// GetParseParams gets the parse parameters from session variables.
    // go: SessionVars.GetParseParams L1
    pub fn get_parse_params(&mut self) -> Vec<ParseParam> {
        let (chs, coll) = self.get_charset_info();
        let cli = self
            .get_session_or_global_system_var(CharacterSetClient)
            .unwrap_or_default();
        vec![
            ParseParam::CharsetConnection(chs),
            ParseParam::CollationConnection(coll),
            ParseParam::CharsetClient(cli),
        ]
    }

    /// Builds [`tidb_parser::ParseOptions`] from the session's `sql_mode`, window-function flag,
    /// and charset/collation variables (`GetParseParams()`).
    ///
    /// When `include_client_charset` is `false` (text `PREPARE stmt FROM '...'`), keeps UTF-8
    /// `charset_client` while applying `character_set_connection` and `collation_connection`.
    // go-part: SessionVars.GetParseParams L1
    pub fn parse_options(&self, include_client_charset: bool) -> tidb_parser::ParseOptions {
        let (conn_cs_str, conn_coll_str) = self.get_charset_info();
        let cli_str = if include_client_charset {
            let (val, ok) = self.get_system_var(CharacterSetClient);
            let s = if ok && !val.is_empty() {
                val
            } else {
                self.global_vars_accessor
                    .get_global_sys_var(CharacterSetClient)
                    .unwrap_or_default()
            };
            if s.is_empty() {
                tidb_parser::gocharset::CharsetUTF8MB4.to_owned()
            } else {
                s
            }
        } else {
            tidb_parser::gocharset::CharsetUTF8MB4.to_owned()
        };
        tidb_parser::ParseOptions {
            window_functions: self.enable_window_function,
            sql_mode: tidb_base::mysql::SQLMode(self.sql_mode),
            ..tidb_parser::ParseOptions::default()
        }
        .with_charsets(&cli_str, &conn_cs_str, &conn_coll_str)
    }

    /// GetTotalCostDuration returns the total cost duration of the last statement in the
    /// current session.
    // Note: time.Since(s.StartTime) is `now - StartTime`; `_at` takes `now` so tests do not
    // read the clock.
    // go: SessionVars.GetTotalCostDuration L1
    pub fn get_total_cost_duration(&self) -> Duration {
        self.get_total_cost_duration_at(&gotime::now())
    }

    /// [`Self::get_total_cost_duration`] at `now`.
    // glue: clock injection for GetTotalCostDuration
    pub fn get_total_cost_duration_at(&self, now: &Time) -> Duration {
        now.sub(&self.start_time).wrapping_add(self.duration_parse)
    }

    /// GetExecuteDuration returns the execute duration of the last statement in the current
    /// session.
    // go: SessionVars.GetExecuteDuration L1
    pub fn get_execute_duration(&self) -> Duration {
        self.get_execute_duration_at(&gotime::now())
    }

    /// [`Self::get_execute_duration`] at `now`.
    // glue: clock injection for GetExecuteDuration
    pub fn get_execute_duration_at(&self, now: &Time) -> Duration {
        now.sub(&self.start_time)
            .wrapping_sub(self.duration_compile)
    }

    /// Builds the `R111` (`#1393`) composite key for `non_prepared_plan_cache_stmts`:
    /// `(param_sql, sql_mode, charset_client, charset_connection, collation_connection)`.
    /// Length-prefixed so arbitrary raw bytes (including `0x00` or non-UTF-8 `latin1`/`gbk`)
    /// cannot collide across fields.
    // glue: R111 (#1393) composite key for SessionVars.non_prepared_plan_cache_stmts
    fn non_prepared_plan_cache_stmt_key(&self, sql: &[u8]) -> PlanCacheStmtKey {
        let (conn_cs, conn_coll) = self.get_charset_info_ref();
        // Match `parse_options(true)` fallback (`systems` -> `global_vars_accessor` -> `"utf8mb4"`)
        // so cache keys never diverge from the client charset used by `parse_parameterized_sql`.
        let owned_cli;
        let cli_cs: &str = match self.systems.get(CharacterSetClient) {
            Some(s) if !s.is_empty() => s.as_str(),
            _ => {
                owned_cli = self
                    .global_vars_accessor
                    .get_global_sys_var(CharacterSetClient)
                    .unwrap_or_default();
                if owned_cli.is_empty() {
                    tidb_parser::gocharset::CharsetUTF8MB4
                } else {
                    owned_cli.as_str()
                }
            }
        };
        let mut key =
            Vec::with_capacity(sql.len() + cli_cs.len() + conn_cs.len() + conn_coll.len() + 24);
        key.extend_from_slice(&(sql.len() as u32).to_le_bytes());
        key.extend_from_slice(sql);
        key.extend_from_slice(&(self.sql_mode as u64).to_le_bytes());
        key.extend_from_slice(&(cli_cs.len() as u32).to_le_bytes());
        key.extend_from_slice(cli_cs.as_bytes());
        key.extend_from_slice(&(conn_cs.len() as u32).to_le_bytes());
        key.extend_from_slice(conn_cs.as_bytes());
        key.extend_from_slice(&(conn_coll.len() as u32).to_le_bytes());
        key.extend_from_slice(conn_coll.as_bytes());
        PlanCacheStmtKey(key)
    }

    /// AddNonPreparedPlanCacheStmt adds this PlanCacheStmt into non-preapred plan-cache stmt
    /// cache
    // Note: panics like Go when SessionPlanCacheSize is 0 (NewSimpleLRUCache requires a
    // positive capacity). Keys by `(sql, sql_mode, charset_client, charset_connection,
    // collation_connection)` per R111 (#1393) to prevent Go v8.5.8 wrong rows across
    // `ANSI_QUOTES` / `PIPES_AS_CONCAT` changes on verbatim `SelectField.text`.
    // go: SessionVars.AddNonPreparedPlanCacheStmt L2 (R111 / #1393: composite key includes sql_mode and client/connection charset & collation)
    pub fn add_non_prepared_plan_cache_stmt(&mut self, sql: &[u8], stmt: StmtCacheValue) {
        let size = self.session_plan_cache_size as usize;
        let key = self.non_prepared_plan_cache_stmt_key(sql);
        self.non_prepared_plan_cache_stmts
            .get_or_insert_with(|| new_simple_lru_cache(size, 0.0, 0))
            .put(key, stmt);
    }

    /// GetNonPreparedPlanCacheStmt gets the PlanCacheStmt.
    // go: SessionVars.GetNonPreparedPlanCacheStmt L2 (R111 / #1393: composite key includes sql_mode and client/connection charset & collation)
    pub fn get_non_prepared_plan_cache_stmt(&mut self, sql: &[u8]) -> Option<StmtCacheValue> {
        let key = self.non_prepared_plan_cache_stmt_key(sql);
        self.non_prepared_plan_cache_stmts
            .as_mut()?
            .get(&key)
            .cloned()
    }

    /// GetPrepareStmtDedupCache returns the cached PrepareStmtCacheEntry for the given key,
    /// or nil when the cache is empty or the key is not found.
    // go: SessionVars.GetPrepareStmtDedupCache L1
    pub fn get_prepare_stmt_dedup_cache(&mut self, key: &[u8]) -> Option<StmtCacheValue> {
        self.prepare_stmt_dedup_cache
            .as_mut()?
            .get(&PlanCacheStmtKey(key.to_vec()))
            .cloned()
    }

    /// SetPrepareStmtDedupCache stores a PrepareStmtCacheEntry under the given key.
    /// The cache is lazily initialized and bounded by SessionPlanCacheSize (LRU eviction).
    // go: SessionVars.SetPrepareStmtDedupCache L1
    pub fn set_prepare_stmt_dedup_cache(&mut self, key: &[u8], val: StmtCacheValue) {
        let size = self.session_plan_cache_size as usize;
        self.prepare_stmt_dedup_cache
            .get_or_insert_with(|| new_simple_lru_cache(size, 0.0, 0))
            .put(PlanCacheStmtKey(key.to_vec()), val);
    }
}

impl SessionVars {
    /// EncodeSessionStates saves session states into SessionStates.
    // Note: no context argument (unused in Go).
    // go: SessionVars.EncodeSessionStates L1
    pub fn encode_session_states(&self, session_states: &mut SessionStates) -> Result<(), Error> {
        // Encode user-defined variables.
        let (values, types) = self.state.user_vars.snapshot();
        session_states.user_vars = Some(values);
        session_states.user_var_types = Some(types);

        // Encode other session contexts.
        session_states.prepared_stmt_id = self.prepared_stmt_id;
        session_states.status = self.state.status;
        session_states.current_db = self.current_db.clone();
        session_states.last_txn_info = self.last_txn_info.clone();
        if self.last_query_info.start_ts != 0 {
            session_states.last_query_info = Some(self.last_query_info.clone());
        }
        if self.last_ddl_info.seq_num != 0 {
            session_states.last_ddl_info = Some(self.last_ddl_info.clone());
        }
        session_states.last_found_rows = self.last_found_rows;
        session_states.sequence_latest_values = Some(self.sequence_state.get_all_states());
        session_states.found_in_plan_cache = self.prev_found_in_plan_cache;
        session_states.found_in_binding = self.prev_found_in_binding;
        session_states.resource_group_name = self.resource_group_name.clone();
        session_states.hypo_indexes = self.hypo_indexes.clone();
        session_states.hypo_tiflash_replicas = self.hypo_tiflash_replicas.clone();

        // Encode StatementContext. We encode it here to avoid circle dependency.
        let sc = self.stmt_ctx();
        session_states.last_affected_rows = sc.prev_affected_rows;
        session_states.last_insert_id = sc.prev_last_insert_id;
        session_states.warnings = sc.get_warnings();
        Ok(())
    }

    /// DecodeSessionStates restores session states from SessionStates.
    // Note: no context argument (unused in Go). Go ranges over the maps; the order is not
    // observable (each entry is set independently).
    // go: SessionVars.DecodeSessionStates L1
    pub fn decode_session_states(&mut self, session_states: &SessionStates) -> Result<(), Error> {
        // Decode user-defined variables.
        for (name, user_var) in session_states.user_vars.iter().flatten() {
            self.set_user_var_val(name, user_var.clone());
        }
        for (name, user_var_type) in session_states.user_var_types.iter().flatten() {
            self.state
                .user_vars
                .set_user_var_type(name, user_var_type.clone());
        }

        // Decode other session contexts.
        self.prepared_stmt_id = session_states.prepared_stmt_id;
        self.state.status = session_states.status;
        self.current_db = session_states.current_db.clone();
        self.last_txn_info = session_states.last_txn_info.clone();
        if let Some(q) = &session_states.last_query_info {
            self.last_query_info = q.clone();
        }
        if let Some(d) = &session_states.last_ddl_info {
            self.last_ddl_info = d.clone();
        }
        self.last_found_rows = session_states.last_found_rows;
        if let Some(m) = &session_states.sequence_latest_values {
            self.sequence_state.set_all_states(m);
        }
        self.found_in_plan_cache = session_states.found_in_plan_cache;
        self.found_in_binding = session_states.found_in_binding;
        self.set_resource_group_name(&session_states.resource_group_name);
        self.hypo_indexes = session_states.hypo_indexes.clone();
        self.hypo_tiflash_replicas = session_states.hypo_tiflash_replicas.clone();

        // Decode StatementContext.
        let sc = self.stmt_ctx();
        sc.set_affected_rows(session_states.last_affected_rows as u64);
        self.stmt_ctx_mut().prev_last_insert_id = session_states.last_insert_id;
        self.stmt_ctx()
            .set_warnings(session_states.warnings.clone());
        Ok(())
    }
}

#[cfg(test)]
mod non_prep_stmt_key_tests {
    use std::sync::Arc;

    use tidb_base::mysql::ModeANSIQuotes;

    use crate::variable::names::{CharacterSetClient, CharacterSetConnection, CollationConnection};
    use crate::variable::session::{DefaultOnlyGlobalAccessor, SessionVars};

    #[test]
    fn r111_non_prepared_plan_cache_stmt_key_isolates_sql_mode_and_charsets() {
        let mut vars = SessionVars::new(Box::new(DefaultOnlyGlobalAccessor));
        vars.session_plan_cache_size = 100;
        let sql = br#"SELECT "a" FROM `test`.`t` WHERE `id`>?"#;

        // 1. Store under default sql_mode = 0.
        vars.sql_mode = 0;
        vars.systems
            .insert(CharacterSetClient.to_owned(), "utf8mb4".to_owned());
        vars.systems
            .insert(CharacterSetConnection.to_owned(), "utf8mb4".to_owned());
        vars.systems
            .insert(CollationConnection.to_owned(), "utf8mb4_bin".to_owned());
        vars.add_non_prepared_plan_cache_stmt(sql, Arc::new(1i64));
        assert_eq!(
            vars.get_non_prepared_plan_cache_stmt(sql)
                .and_then(|v| v.downcast_ref::<i64>().copied()),
            Some(1)
        );

        // 2. Toggle ANSI_QUOTES: must NOT hit the entry parsed under sql_mode = 0 (R111 / #1393).
        vars.sql_mode = ModeANSIQuotes.0;
        assert!(vars.get_non_prepared_plan_cache_stmt(sql).is_none());
        vars.add_non_prepared_plan_cache_stmt(sql, Arc::new(2i64));
        assert_eq!(
            vars.get_non_prepared_plan_cache_stmt(sql)
                .and_then(|v| v.downcast_ref::<i64>().copied()),
            Some(2)
        );

        // Switching back to sql_mode = 0 retrieves entry 1.
        vars.sql_mode = 0;
        assert_eq!(
            vars.get_non_prepared_plan_cache_stmt(sql)
                .and_then(|v| v.downcast_ref::<i64>().copied()),
            Some(1)
        );

        // 3. Changing character_set_client / character_set_connection / collation_connection isolates.
        vars.systems
            .insert(CharacterSetClient.to_owned(), "latin1".to_owned());
        assert!(vars.get_non_prepared_plan_cache_stmt(sql).is_none());
        vars.systems
            .insert(CharacterSetClient.to_owned(), "utf8mb4".to_owned());
        vars.systems
            .insert(CharacterSetConnection.to_owned(), "gbk".to_owned());
        assert!(vars.get_non_prepared_plan_cache_stmt(sql).is_none());
        vars.systems
            .insert(CharacterSetConnection.to_owned(), "utf8mb4".to_owned());
        vars.systems.insert(
            CollationConnection.to_owned(),
            "utf8mb4_general_ci".to_owned(),
        );
        assert!(vars.get_non_prepared_plan_cache_stmt(sql).is_none());

        // 4. Raw bytes containing NUL and non-UTF-8 bytes do not collide across length-prefixed fields.
        vars.systems
            .insert(CollationConnection.to_owned(), "utf8mb4_bin".to_owned());
        let raw_a = b"SELECT '\xff\x00' FROM `t` WHERE `id`=?";
        let raw_b = b"SELECT '\xff' FROM `t` WHERE `id`=?";
        vars.add_non_prepared_plan_cache_stmt(raw_a, Arc::new(10i64));
        assert!(vars.get_non_prepared_plan_cache_stmt(raw_b).is_none());
        assert_eq!(
            vars.get_non_prepared_plan_cache_stmt(raw_a)
                .and_then(|v| v.downcast_ref::<i64>().copied()),
            Some(10)
        );
    }

    #[test]
    #[should_panic]
    fn non_prepared_plan_cache_stmt_zero_size_panics_like_go() {
        let mut vars = SessionVars::new(Box::new(DefaultOnlyGlobalAccessor));
        assert_eq!(vars.session_plan_cache_size, 0);
        vars.add_non_prepared_plan_cache_stmt(b"SELECT * FROM `t`", Arc::new(1i64));
    }
}
