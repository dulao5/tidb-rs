//! go-file: pkg/resourcegroup/runaway/checker.go
//!
//! Full 1:1 port of Go TiDB v8.5.8 `pkg/resourcegroup/runaway/checker.go` (18/18 functions).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::time::Duration;

use tidb_base::dbterror::exeerrors;
use tidb_base::gostd::time::{self as gotime, utc};
use tidb_base::{Error, go_args};
use tidb_execdetails::clientgo::RUDetails;
use tidb_kv::copr::{RunawayAction, RunawayChecker, RunawayCopRequestMut};
use tikv_client::proto::resource_manager;

use super::manager::Manager;
use super::record::null_time;

/// Matches `client-go/tikv/kv.go:ReadTimeoutMedium = 60 * time.Second`.
const READ_TIMEOUT_MEDIUM_NS: i64 = 60 * 1_000_000_000;

/// Checks whether a single statement is runaway according to watch rules and/or resource-group
/// `RunawaySettings` (`pkg/resourcegroup/runaway/checker.go:Checker`).
pub struct Checker {
    manager: Arc<Manager>,
    resource_group_name: String,
    original_sql: String,
    sql_digest: String,
    plan_digest: String,

    deadline: gotime::Time,
    ru_threshold: i64,
    processed_keys_threshold: i64,
    settings: Option<resource_manager::RunawaySettings>,

    watch_action: AtomicI32,
    total_processed_keys: AtomicI64,
    marked_by_identify_in_runaway_settings: AtomicBool,
    marked_by_query_watch_rule: AtomicBool,
}

impl std::fmt::Debug for Checker {
    // glue: Debug impl for Arc<dyn RunawayChecker>
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("runaway::Checker")
            .field("resource_group_name", &self.resource_group_name)
            .field("ru_threshold", &self.ru_threshold)
            .field("processed_keys_threshold", &self.processed_keys_threshold)
            .field("action", &self.check_action())
            .finish()
    }
}

/// Creates a new runaway [`Checker`] (`pkg/resourcegroup/runaway/checker.go:65-89`).
// go: NewChecker L1
pub fn new_checker(
    manager: Arc<Manager>,
    resource_group_name: String,
    settings: Option<resource_manager::RunawaySettings>,
    original_sql: String,
    sql_digest: String,
    plan_digest: String,
    start_time: gotime::Time,
) -> Arc<Checker> {
    let mut deadline = null_time();
    let mut ru_threshold = 0i64;
    let mut processed_keys_threshold = 0i64;
    if let Some(ref s) = settings
        && let Some(ref rule) = s.rule
    {
        if rule.exec_elapsed_time_ms != 0 {
            let ms_ns = i64::try_from(rule.exec_elapsed_time_ms)
                .unwrap_or(i64::MAX / 1_000_000)
                .saturating_mul(1_000_000);
            deadline = start_time.add(ms_ns);
        }
        ru_threshold = rule.request_unit;
        processed_keys_threshold = rule.processed_keys;
    }
    Arc::new(Checker {
        manager,
        resource_group_name,
        original_sql,
        sql_digest,
        plan_digest,
        deadline,
        ru_threshold,
        processed_keys_threshold,
        settings,
        watch_action: AtomicI32::new(RunawayAction::NoneAction as i32),
        total_processed_keys: AtomicI64::new(0),
        marked_by_identify_in_runaway_settings: AtomicBool::new(false),
        marked_by_query_watch_rule: AtomicBool::new(false),
    })
}

impl Manager {
    /// Derives a [`Checker`] for a statement if its resource group has `RunawaySettings` or any
    /// active watch rule (`pkg/resourcegroup/runaway/checker.go:92-112`).
    ///
    /// Hot-path fast return: returns `None` immediately without locking the watch list when
    /// `plan_digest` is empty or both `group.runaway_settings` is `None` and
    /// `activeGroup[rg] == 0`.
    // go: Manager.DeriveChecker L1
    pub async fn derive_checker(
        self: &Arc<Self>,
        resource_group_name: &str,
        original_sql: &str,
        sql_digest: &str,
        plan_digest: &str,
        start_time: gotime::Time,
    ) -> Option<Arc<Checker>> {
        let Some(group) = self.lookup_resource_group_async(resource_group_name).await else {
            tidb_base::log_warn!(
                "cannot setup up runaway checker",
                "resource_group" => resource_group_name,
            );
            return None;
        };
        // Only check normal statements with a non-empty plan digest.
        if plan_digest.is_empty() {
            return None;
        }
        if group.runaway_settings.is_none() && self.get_active_watch_count(resource_group_name) == 0
        {
            return None;
        }
        self.checker_hit_counter(resource_group_name).inc();
        // Warm any SwitchGroup target into the PD controller cache asynchronously so the sync
        // `before_executor` / `before_cop_request` hooks do not miss on a newly created group.
        if let Some(ref s) = group.runaway_settings
            && RunawayAction::from_i32(s.action) == RunawayAction::SwitchGroup
            && !s.switch_group_name.is_empty()
        {
            let _ = self.lookup_resource_group_async(&s.switch_group_name).await;
        }
        if self.get_active_watch_count(resource_group_name) > 0 {
            for convict in [original_sql, sql_digest, plan_digest] {
                let (watched, action, switch_target, _) =
                    self.examine_watch_list(resource_group_name, convict);
                if watched && action == RunawayAction::SwitchGroup && !switch_target.is_empty() {
                    let _ = self.lookup_resource_group_async(&switch_target).await;
                }
            }
        }
        Some(new_checker(
            Arc::clone(self),
            resource_group_name.to_owned(),
            group.runaway_settings,
            original_sql.to_owned(),
            sql_digest.to_owned(),
            plan_digest.to_owned(),
            start_time,
        ))
    }
}

#[derive(Clone, Debug)]
enum ExceedCause {
    Time { actual: String, threshold: String },
    Ru { actual: String, threshold: i64 },
    ProcessedKeys { actual: i64, threshold: i64 },
}

impl ExceedCause {
    /// Formats the exceed cause exactly like Go `exceedCause.String()` (`checker.go:383-394`).
    // go: exceedCause.String L1
    fn format_cause(&self) -> String {
        match self {
            ExceedCause::Time { actual, threshold } => {
                format!("ElapsedTime = {actual}({threshold})")
            }
            ExceedCause::Ru { actual, threshold } => {
                format!("RequestUnit = {actual}({threshold})")
            }
            ExceedCause::ProcessedKeys { actual, threshold } => {
                format!("ProcessedKeys = {actual}({threshold})")
            }
        }
    }
}

/// Formats `t` in Go `time.RFC3339` layout (`"2006-01-02T15:04:05Z07:00"`).
// glue: Go time.Time.Format(time.RFC3339)
fn format_rfc3339(t: &gotime::Time) -> String {
    let (year, month, day) = t.date();
    let (hour, min, sec) = t.clock();
    let (_, offset) = t.zone();
    if offset == 0 {
        return format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z");
    }
    let sign = if offset < 0 { '-' } else { '+' };
    let abs_min = offset.unsigned_abs() / 60;
    let zh = abs_min / 60;
    let zm = abs_min % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}{sign}{zh:02}:{zm:02}")
}

impl Checker {
    // glue: getters for Manager::mark_runaway
    pub(crate) fn resource_group_name(&self) -> &str {
        &self.resource_group_name
    }

    pub(crate) fn original_sql(&self) -> &str {
        &self.original_sql
    }

    pub(crate) fn sql_digest(&self) -> &str {
        &self.sql_digest
    }

    pub(crate) fn plan_digest(&self) -> &str {
        &self.plan_digest
    }

    // go: Checker.isMarkedByIdentifyInRunawaySettings L1
    fn is_marked_by_identify_in_runaway_settings(&self) -> bool {
        self.marked_by_identify_in_runaway_settings
            .load(Ordering::SeqCst)
    }

    /// Checks whether the query matches any watch rule before executing and after compiling
    /// (`pkg/resourcegroup/runaway/checker.go:122-164`).
    // go: Checker.BeforeExecutor L1
    pub fn before_executor(&self) -> Result<String, Error> {
        for convict in self.get_convict_identifiers() {
            let (watched, mut action, mut switch_group_name, exceed_cause) = self
                .manager
                .examine_watch_list(&self.resource_group_name, convict);
            if !watched {
                continue;
            }
            if action == RunawayAction::NoneAction
                && let Some(ref s) = self.settings
            {
                action = RunawayAction::from_i32(s.action);
                switch_group_name = s.switch_group_name.clone();
            }
            self.mark_runaway_by_query_watch_rule(action, &switch_group_name, &exceed_cause);
            match action {
                RunawayAction::Kill => {
                    return Err(exeerrors::ErrResourceGroupQueryRunawayQuarantine.clone());
                }
                RunawayAction::CoolDown => {
                    // Handled in BeforeCopRequest.
                    return Ok(String::new());
                }
                RunawayAction::DryRun => {
                    return Ok(String::new());
                }
                RunawayAction::SwitchGroup => {
                    return Ok(self.check_switch_group_name(&switch_group_name));
                }
                RunawayAction::NoneAction => {
                    // Continue examining other convicts.
                }
            }
        }
        Ok(String::new())
    }

    // go: Checker.checkSwitchGroupName L1
    fn check_switch_group_name(&self, group_name: &str) -> String {
        if group_name.is_empty() {
            return String::new();
        }
        if self
            .manager
            .lookup_resource_group_sync(group_name)
            .is_none()
        {
            tidb_base::log_debug!(
                "invalid switch resource group",
                "switch-group-name" => group_name,
            );
            return String::new();
        }
        group_name.to_owned()
    }

    /// Checks runaway state and modifies the outbound coprocessor request before dispatch
    /// (`pkg/resourcegroup/runaway/checker.go:179-224`).
    // go: Checker.BeforeCopRequest L1
    pub fn before_cop_request(&self, req: &mut RunawayCopRequestMut<'_>) -> Result<(), Error> {
        if self.marked_by_query_watch_rule.load(Ordering::SeqCst)
            && RunawayAction::from_i32(self.watch_action.load(Ordering::SeqCst))
                == RunawayAction::CoolDown
        {
            *req.override_priority = 1;
        }
        if let Some(ref settings) = self.settings {
            let now = gotime::now();
            let exceed_cause = self.exceeds_thresholds(&now, None, 0);
            if !self.is_marked_by_identify_in_runaway_settings() && exceed_cause.is_empty() {
                if RunawayAction::from_i32(settings.action) == RunawayAction::Kill
                    && !super::record::is_zero_time(&self.deadline)
                {
                    let until_ns = self.deadline.sub(&now);
                    if until_ns < READ_TIMEOUT_MEDIUM_NS {
                        *req.max_execution_duration_ms = (until_ns.max(0) / 1_000_000) as u64;
                    }
                }
                return Ok(());
            }
            self.mark_runaway_by_identify_in_runaway_settings(&now, &exceed_cause);
            match RunawayAction::from_i32(settings.action) {
                RunawayAction::Kill => {
                    return Err(exeerrors::ErrResourceGroupQueryRunawayInterrupted
                        .fast_gen_by_args(go_args![exceed_cause]));
                }
                RunawayAction::CoolDown => {
                    *req.override_priority = 1;
                    return Ok(());
                }
                RunawayAction::SwitchGroup => {
                    let target = self.check_switch_group_name(&settings.switch_group_name);
                    if !target.is_empty() {
                        *req.resource_group_name = target;
                    }
                    return Ok(());
                }
                RunawayAction::NoneAction | RunawayAction::DryRun => {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Returns the currently triggered action (safe to call concurrently).
    // go: Checker.CheckAction L1
    pub fn check_action(&self) -> RunawayAction {
        if self.marked_by_query_watch_rule.load(Ordering::SeqCst) {
            return RunawayAction::from_i32(self.watch_action.load(Ordering::SeqCst));
        }
        if self.is_marked_by_identify_in_runaway_settings()
            && let Some(ref s) = self.settings
        {
            return RunawayAction::from_i32(s.action);
        }
        RunawayAction::NoneAction
    }

    /// Checks whether the query should be killed per group runaway settings (called by
    /// `expensive_query`).
    // go: Checker.CheckRuleKillAction L1
    pub fn check_rule_kill_action(&self) -> (String, bool) {
        if self.settings.is_none() && !self.marked_by_query_watch_rule.load(Ordering::SeqCst) {
            return (String::new(), false);
        }
        if let Some(ref settings) = self.settings
            && !self.is_marked_by_identify_in_runaway_settings()
        {
            let now = gotime::now();
            let exceed_cause = self.exceeds_thresholds(&now, None, 0);
            if exceed_cause.is_empty() {
                return (String::new(), false);
            }
            self.mark_runaway_by_identify_in_runaway_settings(&now, &exceed_cause);
            return (
                exceed_cause,
                RunawayAction::from_i32(settings.action) == RunawayAction::Kill,
            );
        }
        (String::new(), false)
    }

    // go: Checker.markQuarantine L1
    fn mark_quarantine(&self, now: &gotime::Time, exceed_cause: &str) {
        let Some(ref settings) = self.settings else {
            return;
        };
        let Some(ref watch) = settings.watch else {
            return;
        };
        // If latest group settings changed, skip quarantine (matching Go proto.Equal check).
        let Some(group) = self
            .manager
            .lookup_resource_group_sync(&self.resource_group_name)
        else {
            return;
        };
        if group.runaway_settings.as_ref() != Some(settings) {
            return;
        }
        let ttl = Duration::from_millis(watch.lasting_duration_ms.max(0) as u64);
        let convict = self.get_setting_convict_identifier();
        self.manager.mark_quarantine(
            &self.resource_group_name,
            convict,
            watch.r#type,
            RunawayAction::from_i32(settings.action),
            &settings.switch_group_name,
            ttl,
            now,
            exceed_cause,
        );
    }

    // go: Checker.markRunawayByIdentifyInRunawaySettings L1
    fn mark_runaway_by_identify_in_runaway_settings(&self, now: &gotime::Time, exceed_cause: &str) {
        let swapped = self
            .marked_by_identify_in_runaway_settings
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        if swapped && let Some(ref settings) = self.settings {
            self.mark_runaway(
                "identify",
                RunawayAction::from_i32(settings.action),
                &settings.switch_group_name,
                now,
                exceed_cause,
            );
            if !self.marked_by_query_watch_rule.load(Ordering::SeqCst) {
                self.mark_quarantine(now, exceed_cause);
            }
        }
    }

    // go: Checker.markRunawayByQueryWatchRule L1
    fn mark_runaway_by_query_watch_rule(
        &self,
        action: RunawayAction,
        switch_group_name: &str,
        exceed_cause: &str,
    ) {
        self.watch_action.store(action as i32, Ordering::SeqCst);
        self.marked_by_query_watch_rule
            .store(true, Ordering::SeqCst);
        let now = gotime::now().in_loc(&utc());
        self.mark_runaway("watch", action, switch_group_name, &now, exceed_cause);
    }

    // go: Checker.markRunaway L1
    fn mark_runaway(
        &self,
        match_type: &str,
        action: RunawayAction,
        switch_group_name: &str,
        now: &gotime::Time,
        exceed_cause: &str,
    ) {
        let action_str = match action {
            RunawayAction::SwitchGroup => {
                format!("{}({})", action.as_str(), switch_group_name).to_lowercase()
            }
            _ => action.as_str().to_lowercase(),
        };
        tidb_metrics::runaway_checker_counter(&self.resource_group_name, match_type, &action_str)
            .inc();
        self.manager
            .mark_runaway(self, &action_str, match_type, now, exceed_cause);
    }

    // go: Checker.getSettingConvictIdentifier L1
    fn get_setting_convict_identifier(&self) -> &str {
        let Some(ref settings) = self.settings else {
            return "";
        };
        let Some(ref watch) = settings.watch else {
            return "";
        };
        match watch.r#type {
            3 => &self.plan_digest,  // RunawayWatchType_Plan
            2 => &self.sql_digest,   // RunawayWatchType_Similar
            1 => &self.original_sql, // RunawayWatchType_Exact
            _ => "",
        }
    }

    // go: Checker.getConvictIdentifiers L1
    fn get_convict_identifiers(&self) -> [&str; 3] {
        [&self.original_sql, &self.sql_digest, &self.plan_digest]
    }

    /// Checks thresholds after receiving a coprocessor response or error
    /// (`pkg/resourcegroup/runaway/checker.go:327-368`).
    ///
    /// Returns `Err(ErrResourceGroupQueryRunawayInterrupted)` when a runaway `KILL` threshold is
    /// exceeded, or `Ok(())` otherwise (callers with an original `err` keep their error).
    // go: Checker.CheckThresholds L1
    pub fn check_thresholds(
        &self,
        ru_detail: Option<&RUDetails>,
        process_keys: i64,
        err: Option<&Error>,
    ) -> Result<(), Error> {
        let Some(ref settings) = self.settings else {
            return Ok(());
        };
        let now = gotime::now();
        let check_time = match err {
            Some(e)
                if e.to_string()
                    .starts_with("Coprocessor task terminated due to exceeding the deadline") =>
            {
                now.clone()
            }
            _ => null_time(),
        };
        let total_processed_keys = self
            .total_processed_keys
            .fetch_add(process_keys, Ordering::SeqCst)
            + process_keys;
        let exceed_cause = self.exceeds_thresholds(&check_time, ru_detail, total_processed_keys);
        if exceed_cause.is_empty() {
            return Ok(());
        }
        self.mark_runaway_by_identify_in_runaway_settings(&now, &exceed_cause);
        if RunawayAction::from_i32(settings.action) == RunawayAction::Kill {
            return Err(exeerrors::ErrResourceGroupQueryRunawayInterrupted
                .fast_gen_by_args(go_args![exceed_cause]));
        }
        Ok(())
    }

    // go: Checker.exceedsThresholds L1
    pub(crate) fn exceeds_thresholds(
        &self,
        now: &gotime::Time,
        ru: Option<&RUDetails>,
        processed_keys: i64,
    ) -> String {
        if !super::record::is_zero_time(&self.deadline)
            && !super::record::is_zero_time(now)
            && self.deadline.sub(now) <= 0
        {
            return ExceedCause::Time {
                actual: format_rfc3339(now),
                threshold: format_rfc3339(&self.deadline),
            }
            .format_cause();
        }
        if let Some(ru) = ru
            && self.ru_threshold != 0
            && ((ru.wru() + ru.rru()) as i64 >= self.ru_threshold)
        {
            return ExceedCause::Ru {
                actual: ru.string(),
                threshold: self.ru_threshold,
            }
            .format_cause();
        }
        if processed_keys != 0
            && self.processed_keys_threshold != 0
            && processed_keys >= self.processed_keys_threshold
        {
            return ExceedCause::ProcessedKeys {
                actual: processed_keys,
                threshold: self.processed_keys_threshold,
            }
            .format_cause();
        }
        String::new()
    }

    /// Resets the accumulated processed keys count (`pkg/resourcegroup/runaway/checker.go:426-431`).
    // go: Checker.ResetTotalProcessedKeys L1
    pub fn reset_total_processed_keys(&self) {
        self.total_processed_keys.store(0, Ordering::SeqCst);
    }
}

impl RunawayChecker for Checker {
    // glue: tidb_kv::copr::RunawayChecker trait delegation
    fn before_executor(&self) -> Result<String, Error> {
        Checker::before_executor(self)
    }

    fn before_cop_request(&self, req: &mut RunawayCopRequestMut<'_>) -> Result<(), Error> {
        Checker::before_cop_request(self, req)
    }

    fn check_thresholds(
        &self,
        ru_detail: Option<&RUDetails>,
        process_keys: i64,
        err: Option<&Error>,
    ) -> Result<(), Error> {
        Checker::check_thresholds(self, ru_detail, process_keys, err)
    }

    fn reset_total_processed_keys(&self) {
        Checker::reset_total_processed_keys(self);
    }

    fn check_action(&self) -> RunawayAction {
        Checker::check_action(self)
    }

    fn check_rule_kill_action(&self) -> (String, bool) {
        Checker::check_rule_kill_action(self)
    }
}
