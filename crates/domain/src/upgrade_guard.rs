//! Mixed-cluster rolling upgrade 4-layer protection (D06.5 Part 2d, spec §2.4, D7 = (a1)).
//!
//! Layers:
//! - L1 (`bootstrap`, `peer`): warn-only baseline detection (`tidb_server_version > 232` or peer
//!   `/tidb/server/info/*` version major/minor `> v8.5.x`); never blocks queries.
//! - L2 (`diff`): unknown DDL `ActionType` + unified strict full reload guard; recovers if clean,
//!   otherwise triggers node-level refusal (`1105 (HY000)`) and dual etcd lease revocation.
//! - L3 (`table`): per-table metadata incompatibility (`TableInfo.Version > 5` or strict JSON
//!   non-zero unknown field); isolated strictly per table while other tables continue serving.
//! - L4 (`systable`): core system table metadata incompatibility (`mysql.global_variables`,
//!   `mysql.tidb`, 8 privilege tables, `mysql.tidb_mdl_info`); distinguishes transient KV/network
//!   errors from genuine schema/column/JSON incompatibility and triggers node-level refusal.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::incompatible_metadata::{
    CORE_SYSTABLE_NAMES, DedupLogSet, IncompatibleMetadataKind, bare_detail, bare_msg,
    incompatible_systable_err, is_core_systable, is_incompatible_metadata,
    is_strict_json_metadata_error, node_refusal_err, strip_incompat_detail,
    unknown_schema_diff_err,
};
use tidb_base::mysql;
use tidb_infoschema::infoschema_v2::log_incompatible_table_once;
use tidb_model::{ColumnInfo, TableInfo, TableInfoVersion5};
use tokio::sync::Notify;

/// Current Go TiDB v8.5.8 bootstrap schema version (`currentBootstrapVersion = version232`).
const EXPECTED_MAX_BOOTSTRAP_VERSION: i64 = 232;
/// Expected maximum TiDB major version supported without L1 peer warning.
const EXPECTED_MAX_TIDB_MAJOR: u64 = 8;
/// Expected maximum TiDB minor version within major `8` supported without L1 peer warning.
const EXPECTED_MAX_TIDB_MINOR: u64 = 5;
/// Expected maximum TiDB version label logged in L1 peer warnings.
const EXPECTED_MAX_TIDB_VERSION_LABEL: &str = "v8.5.x";

static WARNED_L1_METADATA: LazyLock<DedupLogSet<(String, String)>> =
    LazyLock::new(DedupLogSet::new);
static LOGGED_DIFF_REFUSALS: LazyLock<DedupLogSet<(i64, i64)>> = LazyLock::new(DedupLogSet::new);

/// Emits a process-deduplicated L1 `"detected newer cluster metadata"` WARN log.
// glue: D06.5 Part 2d L1 process-deduplicated WARN logger
fn warn_l1_once(kind: &str, version_str: &str, emit: impl FnOnce()) {
    let key = (kind.to_owned(), version_str.to_owned());
    if WARNED_L1_METADATA.should_log(key, "l1_metadata_warnings") {
        emit();
    }
}

/// Emits a process-deduplicated L2 `"cannot read metadata written by a newer TiDB: unknown schema diff type"` ERROR log.
// glue: D06.5 Part 2d L2 process-deduplicated ERROR logger
fn log_diff_refusal_once(diff_type: i64, schema_version: i64) {
    if LOGGED_DIFF_REFUSALS.should_log((diff_type, schema_version), "l2_diff_refusals") {
        tidb_base::log_error!(
            "cannot read metadata written by a newer TiDB: unknown schema diff type",
            "diffType" => diff_type,
            "schemaVersion" => schema_version,
        );
    }
}

/// Parses `(major, minor)` from a TiDB server version string containing `"-TiDB-"` (such as
/// `"8.0.11-TiDB-v8.5.8"` or `"8.0.11-TiDB-v8.6.0-alpha"`). Strings without `"-TiDB-"` return
/// `None` so custom non-TiDB `server-version` banners never cause L1 false positives.
// glue: D06.5 Part 2d L1 TiDB release version parser
fn parse_tidb_major_minor(version: &str) -> Option<(u64, u64)> {
    let trimmed = version.trim();
    let (_, tidb_part) = trimmed.split_once("-TiDB-")?;
    let rest = tidb_part.trim_start().trim_start_matches(['v', 'V']);
    let mut parts = rest.split('.');
    let maj_str = parts.next()?;
    let min_raw = parts.next()?;
    let maj_digits: String = maj_str.chars().take_while(char::is_ascii_digit).collect();
    let min_digits: String = min_raw.chars().take_while(char::is_ascii_digit).collect();
    if maj_digits.is_empty() || min_digits.is_empty() {
        return None;
    }
    let maj = maj_digits.parse::<u64>().ok()?;
    let min = min_digits.parse::<u64>().ok()?;
    Some((maj, min))
}

/// Returns `true` when `version` represents a TiDB major.minor release newer than `v8.5.x`.
// glue: D06.5 Part 2d L1 major/minor comparison
fn is_newer_tidb_version(version: &str) -> bool {
    parse_tidb_major_minor(version)
        .is_some_and(|(maj, min)| (maj, min) > (EXPECTED_MAX_TIDB_MAJOR, EXPECTED_MAX_TIDB_MINOR))
}

/// Callback invoked synchronously whenever [`UpgradeGuard`] transitions into node-level refusal.
pub type OnNodeRefusalFn = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct RefusalSlots {
    diff: Option<Error>,
    systable_schema: Option<Error>,
    systable_sysvar: Option<Error>,
    systable_privilege: Option<Error>,
    systable_mdl: Option<Error>,
}

impl RefusalSlots {
    // glue: returns whether any L4 core systable refusal slot is currently active
    fn has_systable_refusal(&self) -> bool {
        self.systable_schema.is_some()
            || self.systable_sysvar.is_some()
            || self.systable_privilege.is_some()
            || self.systable_mdl.is_some()
    }

    // glue: returns whether any refusal slot needing background sync/MDL probe is active
    fn needs_any_recovery_probe(&self) -> bool {
        self.diff.is_some() || self.systable_schema.is_some() || self.systable_mdl.is_some()
    }

    // glue: returns whether any L2 or L4 node refusal slot is active
    fn is_refused(&self) -> bool {
        self.diff.is_some() || self.has_systable_refusal()
    }

    // glue: returns the highest-priority active refusal error
    fn active_error(&self) -> Option<Error> {
        self.diff
            .as_ref()
            .or(self.systable_schema.as_ref())
            .or(self.systable_sysvar.as_ref())
            .or(self.systable_privilege.as_ref())
            .or(self.systable_mdl.as_ref())
            .cloned()
    }
}

/// Identifies which subsystem reported an L1 bootstrap schema version (`mysql.tidb` or meta).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootstrapSource {
    Meta,
    DomainTidbTable,
    SysVarLoader,
    ServerStart,
}

impl BootstrapSource {
    // glue: maps BootstrapSource to fixed array slot index
    fn idx(self) -> usize {
        match self {
            Self::Meta => 0,
            Self::DomainTidbTable => 1,
            Self::SysVarLoader => 2,
            Self::ServerStart => 3,
        }
    }
}

/// Process/node coordinator for D06.5 Part 2d L1–L4 mixed-cluster rolling upgrade protection.
pub struct UpgradeGuard {
    slots: RwLock<RefusalSlots>,
    bootstrap_sources: Mutex<[bool; 4]>,
    refusal_gen: AtomicU64,
    refusal_notify: Notify,
    recovery_notify: Notify,
    on_refusal: Mutex<Option<OnNodeRefusalFn>>,
}

impl Default for UpgradeGuard {
    // glue: Default constructor for UpgradeGuard
    fn default() -> Self {
        Self::new()
    }
}

impl UpgradeGuard {
    /// Creates an empty, admissible [`UpgradeGuard`].
    // glue: UpgradeGuard constructor
    pub fn new() -> Self {
        Self {
            slots: RwLock::new(RefusalSlots::default()),
            bootstrap_sources: Mutex::new([false; 4]),
            refusal_gen: AtomicU64::new(0),
            refusal_notify: Notify::new(),
            recovery_notify: Notify::new(),
            on_refusal: Mutex::new(None),
        }
    }

    /// Registers an optional synchronous notification hook called whenever node-level refusal activates.
    // glue: registers optional node refusal callback for immediate lease revocation
    pub fn set_on_refusal(&self, cb: Option<OnNodeRefusalFn>) {
        *self.on_refusal.lock() = cb;
    }

    /// Evaluates L1 bootstrap version from `mysql.tidb.tidb_server_version` for a named source
    /// and publishes the logical OR across all sources to `tidbrs_unknown_metadata{kind="bootstrap"}`.
    // glue: D06.5 Part 2d L1 source-scoped raw string bootstrap version observer
    pub fn observe_bootstrap_version_for(&self, source: BootstrapSource, raw: &str) {
        if let Ok(ver) = raw.trim().parse::<i64>() {
            self.observe_bootstrap_version_i64_for(source, ver);
        }
    }

    /// Evaluates L1 bootstrap version integer for a named source and sets
    /// `tidbrs_unknown_metadata{kind="bootstrap"}` to the logical OR across all sources.
    // glue: D06.5 Part 2d L1 source-scoped bootstrap version observer
    fn observe_bootstrap_version_i64_for(&self, source: BootstrapSource, ver: i64) {
        let is_newer = ver > EXPECTED_MAX_BOOTSTRAP_VERSION;
        if is_newer {
            let ver_str = ver.to_string();
            warn_l1_once(tidb_metrics::UNKNOWN_META_BOOTSTRAP, &ver_str, || {
                tidb_base::log_warn!(
                    "detected newer cluster metadata",
                    "kind" => tidb_metrics::UNKNOWN_META_BOOTSTRAP,
                    "version" => ver,
                    "expectedMax" => EXPECTED_MAX_BOOTSTRAP_VERSION,
                );
            });
        }
        let any_newer = {
            let mut flags = self.bootstrap_sources.lock();
            flags[source.idx()] = is_newer;
            flags.iter().any(|&b| b)
        };
        tidb_metrics::unknown_metadata_set(
            tidb_metrics::UNKNOWN_META_BOOTSTRAP,
            i64::from(any_newer),
        );
    }

    /// Evaluates L1 meta bootstrap version only when non-zero (avoids overwriting live
    /// observations when KV `mBootstrapKey` is unset/`0`).
    // glue: D06.5 Part 2d L1 meta bootstrap key observer
    pub fn observe_meta_bootstrap_version_if_set(&self, ver: i64) {
        if ver > 0 {
            self.observe_bootstrap_version_i64_for(BootstrapSource::Meta, ver);
        }
    }

    /// Evaluates L1 peer `/tidb/server/info/*` `version` strings and sets
    /// `tidbrs_unknown_metadata{kind="peer"}`.
    // glue: D06.5 Part 2d L1 peer version observer
    pub fn observe_peer_versions<'a>(&self, versions: impl IntoIterator<Item = &'a str>) {
        let mut found_newer = false;
        for ver in versions {
            if is_newer_tidb_version(ver) {
                found_newer = true;
                warn_l1_once(tidb_metrics::UNKNOWN_META_PEER, ver, || {
                    tidb_base::log_warn!(
                        "detected newer cluster metadata",
                        "kind" => tidb_metrics::UNKNOWN_META_PEER,
                        "version" => ver,
                        "expectedMax" => EXPECTED_MAX_TIDB_VERSION_LABEL,
                    );
                });
            }
        }
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_PEER, i64::from(found_newer));
    }

    /// Triggers L2 node-level refusal (`kind="diff"`, MySQL `1105`).
    // glue: D06.5 Part 2d L2 node-level refusal trigger
    pub fn trigger_diff_refusal(&self, diff_type: i64, schema_version: i64) -> Error {
        log_diff_refusal_once(diff_type, schema_version);
        let err = unknown_schema_diff_err(diff_type);
        let (was_refused, newly_needs_probe) = {
            let mut slots = self.slots.write();
            let prev = slots.is_refused();
            let prev_probe = slots.needs_any_recovery_probe();
            slots.diff = Some(err.clone());
            (prev, !prev_probe && slots.needs_any_recovery_probe())
        };
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_DIFF, 1);
        if !was_refused {
            self.fire_refusal_notifications();
        } else if newly_needs_probe {
            self.refusal_notify.notify_waiters();
        }
        err
    }

    /// Clears L2 diff refusal after strict full reload succeeds cleanly.
    // glue: D06.5 Part 2d L2 node-level refusal clear
    pub fn clear_diff_refusal(&self) {
        let recovered = {
            let mut slots = self.slots.write();
            if slots.diff.take().is_none() {
                false
            } else {
                !slots.is_refused()
            }
        };
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_DIFF, 0);
        if recovered {
            self.recovery_notify.notify_waiters();
        }
    }

    /// Triggers L4 core system table node-level refusal for the specified subsystem source,
    /// preserving the typed `Error` cleanly without nested `[rfc]` prefixes.
    // glue: D06.5 Part 2d L4 typed systable node-level refusal trigger
    pub fn trigger_systable_refusal_error(
        &self,
        source: SystableSource,
        table_hint: Option<&str>,
        table_id: i64,
        table_version: u16,
        src_err: &Error,
    ) -> Error {
        let detail = bare_detail(src_err);
        let tbl_name = table_hint
            .filter(|s| !s.is_empty())
            .or_else(|| extract_core_systable_from_error(&bare_msg(src_err)))
            .unwrap_or("<scan>");
        if is_incompatible_metadata(src_err) {
            log_incompatible_table_once(
                tidb_metrics::UNKNOWN_META_SYSTABLE,
                "mysql",
                tbl_name,
                table_id,
                table_version,
                &detail,
            );
            let node_err = node_refusal_err(IncompatibleMetadataKind::SysTable, &bare_msg(src_err));
            return self.record_systable_slot(source, node_err);
        }
        self.trigger_systable_refusal(source, "mysql", tbl_name, table_id, table_version, &detail)
    }

    /// Triggers L4 core system table node-level refusal for the specified subsystem source.
    // glue: D06.5 Part 2d L4 systable node-level refusal trigger
    pub fn trigger_systable_refusal(
        &self,
        source: SystableSource,
        db: &str,
        table: &str,
        table_id: i64,
        table_version: u16,
        detail: &str,
    ) -> Error {
        let clean_detail = strip_incompat_detail(detail);
        let version_opt = (table_version > TableInfoVersion5).then_some(table_version);
        log_incompatible_table_once(
            tidb_metrics::UNKNOWN_META_SYSTABLE,
            db,
            table,
            table_id,
            table_version,
            &clean_detail,
        );
        let inner = incompatible_systable_err(db, table, version_opt, &clean_detail);
        let err = node_refusal_err(IncompatibleMetadataKind::SysTable, &bare_msg(&inner));
        self.record_systable_slot(source, err)
    }

    // glue: stores active refusal into subsystem slot and notifies only on admissible -> refused transition
    fn record_systable_slot(&self, source: SystableSource, err: Error) -> Error {
        let (was_refused, newly_needs_probe) = {
            let mut slots = self.slots.write();
            let prev = slots.is_refused();
            let prev_probe = slots.needs_any_recovery_probe();
            match source {
                SystableSource::Schema => slots.systable_schema = Some(err.clone()),
                SystableSource::SysVar => slots.systable_sysvar = Some(err.clone()),
                SystableSource::Privilege => slots.systable_privilege = Some(err.clone()),
                SystableSource::Mdl => slots.systable_mdl = Some(err.clone()),
            }
            (prev, !prev_probe && slots.needs_any_recovery_probe())
        };
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_SYSTABLE, 1);
        if !was_refused {
            self.fire_refusal_notifications();
        } else if newly_needs_probe {
            self.refusal_notify.notify_waiters();
        }
        err
    }

    /// Clears one L4 subsystem refusal slot; clears `tidbrs_unknown_metadata{kind="systable"}` when
    /// all L4 subsystem slots are clean.
    // glue: D06.5 Part 2d L4 systable refusal clear
    pub fn clear_systable_refusal(&self, source: SystableSource) {
        let (has_sys, recovered) = {
            let mut slots = self.slots.write();
            let was_refused = slots.is_refused();
            match source {
                SystableSource::Schema => {
                    slots.systable_schema = None;
                }
                SystableSource::SysVar => {
                    slots.systable_sysvar = None;
                }
                SystableSource::Privilege => {
                    slots.systable_privilege = None;
                }
                SystableSource::Mdl => {
                    slots.systable_mdl = None;
                }
            }
            (
                slots.has_systable_refusal(),
                was_refused && !slots.is_refused(),
            )
        };
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_SYSTABLE, i64::from(has_sys));
        if recovered {
            self.recovery_notify.notify_waiters();
        }
    }

    /// Returns `true` if the node is currently refusing admission due to L2 or L4 incompatibility.
    // glue: checks whether node-level refusal is active
    pub fn is_refused(&self) -> bool {
        self.slots.read().is_refused()
    }

    /// Returns `true` when an L2 unknown schema diff refusal is currently active.
    // glue: checks whether L2 unknown diff refusal is active
    pub fn has_diff_refusal(&self) -> bool {
        self.slots.read().diff.is_some()
    }

    /// Returns `true` when L2 diff or L4 `Schema` systable refusal requires periodic strict full
    /// reload probes (excluding pure `SysVar`/`Privilege`/`Mdl` slots).
    // glue: checks whether schema-level strict recovery probe is needed during refusal
    pub fn needs_schema_recovery_probe(&self) -> bool {
        let slots = self.slots.read();
        slots.diff.is_some() || slots.systable_schema.is_some()
    }

    /// Returns `true` when the `mysql.tidb_mdl_info` L4 slot is currently refused.
    // glue: checks whether L4 MDL systable refusal is active
    pub fn has_mdl_refusal(&self) -> bool {
        self.slots.read().systable_mdl.is_some()
    }

    /// Returns the active node-level refusal generation counter (incremented on every refusal event).
    // glue: returns refusal generation counter for change detection
    pub fn refusal_generation(&self) -> u64 {
        self.refusal_gen.load(Ordering::Acquire)
    }

    /// Returns the active `1105 (HY000)` node-level refusal error, if any.
    // glue: returns active node refusal error
    pub fn refusal_error(&self) -> Option<Error> {
        self.slots.read().active_error()
    }

    /// Statement admission check wired into `DomainAccessor`, `Session`, `Router`, and `PocState`.
    // glue: D06.5 Part 2d L2/L4 statement admission guard
    pub fn check_admission(&self) -> Result<(), Error> {
        if let Some(err) = self.refusal_error() {
            return Err(err);
        }
        Ok(())
    }

    /// Returns a `Notified` future resolved when node-level refusal is triggered.
    /// Callers should pin and call `.enable()` before inspecting refusal state to prevent missed wakeups.
    // glue: async wakeup for refusal lease revocation listeners
    pub fn notified_refusal(&self) -> tokio::sync::futures::Notified<'_> {
        self.refusal_notify.notified()
    }

    /// Returns a `Notified` future resolved when all active node-level refusals have cleared.
    /// Callers should pin and call `.enable()` before inspecting refusal state to prevent missed wakeups.
    // glue: async wakeup for post-refusal recovery listeners
    pub fn notified_recovered(&self) -> tokio::sync::futures::Notified<'_> {
        self.recovery_notify.notified()
    }

    // glue: bumps generation, notifies async listeners, and runs registered refusal callback
    fn fire_refusal_notifications(&self) {
        self.refusal_gen.fetch_add(1, Ordering::AcqRel);
        self.refusal_notify.notify_waiters();
        let cb = self.on_refusal.lock().as_ref().map(Arc::clone);
        if let Some(cb) = cb {
            cb();
        }
    }
}

/// Exponential refusal recovery backoff shared across `Domain::load_schema_in_loop` and
/// `poc_domain::SchemaSync`.
///
/// Keeps the current backoff exponent when a node rapidly flaps (`recover -> re-refuse` within
/// one `schema_lease`), resets to `base` once non-refused for `>= schema_lease`, and arms a
/// `max` (`max(schema_lease, 60s)`) defense-in-depth fallback timer whenever no active recovery
/// probe is needed so loops can never park forever.
// glue: D06.5 Part 2d shared refusal backoff and flapping retention state machine
#[derive(Debug, Clone)]
pub struct RefusalBackoff {
    base: std::time::Duration,
    max: std::time::Duration,
    current: std::time::Duration,
    next_deadline: Option<tokio::time::Instant>,
    armed_active_probe: bool,
    was_in_refusal: bool,
    last_recovered_at: Option<tokio::time::Instant>,
}

impl RefusalBackoff {
    /// Creates a refusal backoff tracker anchored to `schema_lease`.
    // glue: RefusalBackoff constructor
    pub fn new(schema_lease: std::time::Duration) -> Self {
        let base = schema_lease.max(std::time::Duration::from_millis(1));
        let max = base.max(std::time::Duration::from_secs(60));
        Self {
            base,
            max,
            current: base,
            next_deadline: None,
            armed_active_probe: false,
            was_in_refusal: false,
            last_recovered_at: None,
        }
    }

    /// Returns the currently armed probe/fallback deadline, if any.
    // glue: next probe deadline accessor
    pub fn next_deadline(&self) -> Option<tokio::time::Instant> {
        self.next_deadline
    }

    /// Returns whether the currently armed deadline is an active recovery probe (`true`) vs
    /// a `probe_max` defense-in-depth fallback wakeup (`false`).
    // glue: active probe mode accessor
    pub fn armed_active_probe(&self) -> bool {
        self.armed_active_probe
    }

    /// Returns the current backoff interval (useful for diagnostics and tests).
    // glue: current backoff interval accessor
    pub fn current_backoff(&self) -> std::time::Duration {
        self.current
    }

    /// Returns `true` when an active probe is now required while only the `probe_max` fallback
    /// timer is armed.
    // glue: detects escalation from non-probe refusal to active-probe refusal
    pub fn needs_rearm(&self, need_active_probe: bool) -> bool {
        need_active_probe && !self.armed_active_probe
    }

    /// Records that the node is currently non-refused at `now`.
    /// Preserves the backoff exponent until the node has remained non-refused for `>= schema_lease`.
    // glue: non-refused transition & flapping cooldown update
    pub fn on_non_refused(&mut self, now: tokio::time::Instant) {
        if self.was_in_refusal {
            self.was_in_refusal = false;
            self.last_recovered_at = Some(now);
            self.next_deadline = None;
            self.armed_active_probe = false;
        }
        if self
            .last_recovered_at
            .is_some_and(|t| now.saturating_duration_since(t) >= self.base)
        {
            self.current = self.base;
            self.last_recovered_at = None;
        }
    }

    /// Updates armed probe/fallback deadline while the node is refused at `now`.
    // glue: refused state deadline setup (active probe vs probe_max fallback)
    pub fn on_refused(&mut self, now: tokio::time::Instant, need_active_probe: bool) {
        if !self.was_in_refusal {
            self.was_in_refusal = true;
            if self
                .last_recovered_at
                .is_none_or(|t| now.saturating_duration_since(t) >= self.base)
            {
                self.current = self.base;
            }
            self.last_recovered_at = None;
        }
        if need_active_probe {
            if !self.armed_active_probe {
                self.armed_active_probe = true;
                self.next_deadline = Some(now + self.current);
            }
        } else if self.armed_active_probe || self.next_deadline.is_none() {
            self.armed_active_probe = false;
            self.next_deadline = Some(now + self.max);
        }
    }

    /// Advances backoff after an active recovery probe completes at `now`.
    // glue: post-probe exponential backoff step
    pub fn on_probe_finished(
        &mut self,
        now: tokio::time::Instant,
        still_refused: bool,
        still_need_active_probe: bool,
    ) {
        if !still_refused {
            self.on_non_refused(now);
            return;
        }
        let was_active = self.armed_active_probe;
        if still_need_active_probe {
            if was_active {
                self.current = self.current.saturating_mul(2).min(self.max);
            }
            self.armed_active_probe = true;
            self.next_deadline = Some(now + self.current);
        } else {
            self.armed_active_probe = false;
            self.next_deadline = Some(now + self.max);
        }
    }

    /// Re-arms the `probe_max` fallback timer after a fallback wakeup.
    // glue: fallback timer re-arm
    pub fn on_fallback_fired(&mut self, now: tokio::time::Instant) {
        self.armed_active_probe = false;
        self.next_deadline = Some(now + self.max);
    }
}

/// Identifies which subsystem reported or cleared an L4 core system table refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SystableSource {
    Schema,
    SysVar,
    Privilege,
    Mdl,
}

#[derive(Clone, Copy)]
enum ExpectedColKind {
    Str,
    JsonOrStr,
    EnumOrStr,
    SetOrStr,
    Int,
}

impl ExpectedColKind {
    // glue: validates whether MySQL field type satisfies expected L4 core column category
    fn matches(self, tp: u8) -> bool {
        let is_str = matches!(
            tp,
            mysql::TypeVarchar
                | mysql::TypeVarString
                | mysql::TypeString
                | mysql::TypeTinyBlob
                | mysql::TypeBlob
                | mysql::TypeMediumBlob
                | mysql::TypeLongBlob
        );
        match self {
            Self::Str => is_str,
            Self::JsonOrStr => is_str || tp == mysql::TypeJSON,
            Self::EnumOrStr => is_str || tp == mysql::TypeEnum,
            Self::SetOrStr => is_str || tp == mysql::TypeSet,
            Self::Int => matches!(
                tp,
                mysql::TypeTiny
                    | mysql::TypeShort
                    | mysql::TypeInt24
                    | mysql::TypeLong
                    | mysql::TypeLonglong
            ),
        }
    }
}

// glue: returns whether `tp` is a known TiDB v8.5.8 MySQL column type decodable by rowcodec
fn is_supported_v858_field_type(tp: u8) -> bool {
    matches!(
        tp,
        mysql::TypeTiny
            | mysql::TypeShort
            | mysql::TypeLong
            | mysql::TypeFloat
            | mysql::TypeDouble
            | mysql::TypeNull
            | mysql::TypeTimestamp
            | mysql::TypeLonglong
            | mysql::TypeInt24
            | mysql::TypeDate
            | mysql::TypeDuration
            | mysql::TypeDatetime
            | mysql::TypeYear
            | mysql::TypeNewDate
            | mysql::TypeVarchar
            | mysql::TypeBit
            | mysql::TypeTiDBVectorFloat32
            | mysql::TypeJSON
            | mysql::TypeNewDecimal
            | mysql::TypeEnum
            | mysql::TypeSet
            | mysql::TypeTinyBlob
            | mysql::TypeMediumBlob
            | mysql::TypeLongBlob
            | mysql::TypeBlob
            | mysql::TypeVarString
            | mysql::TypeString
            | mysql::TypeGeometry
    )
}

// glue: finds column by lowercase/case-insensitive name in TableInfo
fn find_col_ci<'a>(cols: &'a [Arc<ColumnInfo>], lower_name: &str) -> Option<&'a ColumnInfo> {
    cols.iter()
        .find(|c| c.name.l == lower_name || c.name.o.eq_ignore_ascii_case(lower_name))
        .map(Arc::as_ref)
}

// glue: required column schema spec for each Layer 4 core system table
fn required_columns_for_core_systable(
    table_lower: &str,
) -> &'static [(&'static str, ExpectedColKind)] {
    use ExpectedColKind::{EnumOrStr, Int, JsonOrStr, SetOrStr, Str};
    match table_lower {
        "global_variables" | "tidb" => &[("variable_name", Str), ("variable_value", Str)],
        "user" => &[("host", Str), ("user", Str), ("authentication_string", Str)],
        "db" => &[("host", Str), ("db", Str), ("user", Str)],
        "tables_priv" => &[
            ("host", Str),
            ("db", Str),
            ("user", Str),
            ("table_name", Str),
            ("table_priv", SetOrStr),
            ("column_priv", SetOrStr),
        ],
        "columns_priv" => &[
            ("host", Str),
            ("db", Str),
            ("user", Str),
            ("table_name", Str),
            ("column_name", Str),
            ("column_priv", SetOrStr),
        ],
        "global_priv" => &[("host", Str), ("user", Str), ("priv", JsonOrStr)],
        "role_edges" => &[
            ("from_host", Str),
            ("from_user", Str),
            ("to_host", Str),
            ("to_user", Str),
        ],
        "default_roles" => &[
            ("host", Str),
            ("user", Str),
            ("default_role_host", Str),
            ("default_role_user", Str),
        ],
        "global_grants" => &[
            ("user", Str),
            ("host", Str),
            ("priv", Str),
            ("with_grant_option", EnumOrStr),
        ],
        "tidb_mdl_info" => &[("job_id", Int), ("version", Int), ("table_ids", Str)],
        _ => &[],
    }
}

/// Validates that a Layer 4 core `mysql.*` system table (`global_variables`, `tidb`, 8 privilege
/// tables, `tidb_mdl_info`) has a compatible `TableInfo.Version`, known column types, and all
/// required columns with compatible types. Non-core `mysql.*` tables return `Ok(())` so they
/// remain isolated under Layer 3.
// glue: D06.5 Part 2d L4 core system table schema validator
pub fn validate_core_systable_schema(tbl: &TableInfo) -> Result<(), Error> {
    let tbl_lower = tbl.name.l.to_ascii_lowercase();
    let tbl_lower = if tbl_lower.is_empty() {
        tbl.name.o.to_ascii_lowercase()
    } else {
        tbl_lower
    };
    if !is_core_systable("mysql", &tbl_lower) {
        return Ok(());
    }
    let tbl_display = if tbl.name.o.is_empty() {
        tbl_lower.as_str()
    } else {
        tbl.name.o.as_str()
    };
    if tbl.version > TableInfoVersion5 {
        return Err(incompatible_systable_err(
            "mysql",
            tbl_display,
            Some(tbl.version),
            "",
        ));
    }
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    if cols.is_empty() {
        return Err(incompatible_systable_err(
            "mysql",
            tbl_display,
            None,
            "missing column definitions",
        ));
    }
    for col in cols {
        let tp = col.field_type.get_type();
        if !is_supported_v858_field_type(tp) {
            let detail = format!(
                "unsupported column field type {} on column {}",
                tp, col.name.o
            );
            return Err(incompatible_systable_err(
                "mysql",
                tbl_display,
                None,
                &detail,
            ));
        }
    }
    for &(col_name, kind) in required_columns_for_core_systable(&tbl_lower) {
        let Some(col) = find_col_ci(cols, col_name) else {
            let detail = format!("required column '{col_name}' missing");
            return Err(incompatible_systable_err(
                "mysql",
                tbl_display,
                None,
                &detail,
            ));
        };
        let tp = col.field_type.get_type();
        if !kind.matches(tp) {
            let detail = format!("incompatible core column '{}' field type {}", col_name, tp);
            return Err(incompatible_systable_err(
                "mysql",
                tbl_display,
                None,
                &detail,
            ));
        }
    }
    Ok(())
}

/// Strictly decodes and schema-validates a Layer 4 core `mysql.*` `TableInfo` JSON payload
/// (`D7 = (a1)` zero-value tolerance + `TableInfoVersion5` + required columns/types), logging
/// deduplicated `WARN`s for tolerated unknown zero-value fields.
// glue: D06.5 Part 2d L4 strict TableInfo decode and schema validation shared with poc-domain
pub fn decode_and_validate_core_systable(
    raw: &[u8],
    table_id: i64,
    tbl_hint: Option<&str>,
) -> Result<TableInfo, Error> {
    let mut t = TableInfo::default();
    let warns = t.unmarshal_json_strict(raw).map_err(|e| {
        let name = if !t.name.o.is_empty() {
            t.name.o.clone()
        } else if !t.name.l.is_empty() {
            t.name.l.clone()
        } else {
            tbl_hint
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| format!("(Table ID {table_id})"))
        };
        let detail = bare_detail(&e);
        incompatible_systable_err(
            "mysql",
            &name,
            (t.version > TableInfoVersion5).then_some(t.version),
            &detail,
        )
    })?;
    for w in warns {
        tidb_infoschema::meta::log_unknown_zero_field_once(&t, &w);
    }
    validate_core_systable_schema(&t)?;
    Ok(t)
}

/// Extracts a matching Layer 4 core system table name referenced in an error message
/// (e.g. `mysql.user` -> `"user"`, case-insensitive on the table suffix).
// glue: D06.5 Part 2d L4 error table name extractor
pub fn extract_core_systable_from_error(msg: &str) -> Option<&'static str> {
    let lower = msg.to_ascii_lowercase();
    for &name in CORE_SYSTABLE_NAMES {
        let needle = format!("mysql.{name}");
        for (idx, _) in lower.match_indices(&needle) {
            let after = idx + needle.len();
            let boundary_ok = lower[after..]
                .chars()
                .next()
                .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
            if boundary_ok {
                return Some(name);
            }
        }
    }
    None
}

/// Distinguishes genuine L4 schema/metadata incompatibility on a core system table from transient
/// KV/network errors. Returns `Some(err)` ONLY when the error indicates schema/metadata/JSON
/// incompatibility (never for transient TiKV/network/timeout/row-decode errors).
// glue: D06.5 Part 2d L4 transient vs metadata incompatibility error classifier
pub fn classify_systable_error(db: &str, table: &str, err: &Error) -> Option<Error> {
    if !is_core_systable(db, table) {
        return None;
    }
    if is_incompatible_metadata(err) {
        return Some(err.clone());
    }
    if is_strict_json_metadata_error(err) {
        return Some(incompatible_systable_err(
            db,
            table,
            None,
            &bare_detail(err),
        ));
    }
    classify_systable_error_msg(db, table, &bare_msg(err))
}

/// Message-based L4 schema/metadata incompatibility classifier for callers using wrapped string
/// errors (`poc_domain::Error`). Row/handle decode errors are treated as transient (not refusal).
// glue: D06.5 Part 2d L4 string error classifier
pub fn classify_systable_error_msg(db: &str, table: &str, msg: &str) -> Option<Error> {
    if !is_core_systable(db, table) {
        return None;
    }
    let mdl_col_err = table.eq_ignore_ascii_case("tidb_mdl_info")
        && (msg.contains("Unknown column") || msg.contains("doesn't exist"));
    let is_meta_incompat = msg.contains("cannot read metadata written by a newer TiDB")
        || msg.contains("unknown field")
        || msg.contains("unknown non-zero metadata field")
        || msg.contains("TableInfo version")
        || msg.contains("corrupted TableInfo JSON")
        || msg.contains("missing column definitions")
        || msg.contains("required column")
        || msg.contains("has no variable_name")
        || msg.contains("incompatible core column")
        || msg.contains("unsupported column field type")
        || mdl_col_err;
    if is_meta_incompat {
        let clean = strip_incompat_detail(msg);
        Some(incompatible_systable_err(db, table, None, &clean))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;

    fn col(id: i64, name: &str, tp: u8) -> Arc<ColumnInfo> {
        Arc::new(ColumnInfo {
            id,
            name: CIStr::new(name),
            field_type: FieldType::new(tp),
            ..Default::default()
        })
    }

    #[test]
    fn parse_tidb_versions_for_l1() {
        assert_eq!(parse_tidb_major_minor("8.0.11-TiDB-v8.5.8"), Some((8, 5)));
        assert_eq!(
            parse_tidb_major_minor("8.0.11-TiDB-v8.5.8+tidb-rs.deadbeef"),
            Some((8, 5))
        );
        assert_eq!(
            parse_tidb_major_minor("8.0.11-TiDB-v8.6.0-alpha"),
            Some((8, 6))
        );
        assert_eq!(parse_tidb_major_minor("8.0.11-TiDB-v9.0.0"), Some((9, 0)));
        assert_eq!(parse_tidb_major_minor("9.0.1-custom-mysql"), None);
        assert_eq!(parse_tidb_major_minor("v9.0.0"), None);
        assert!(!is_newer_tidb_version("9.0.1-custom-mysql"));
        assert!(!is_newer_tidb_version("8.0.11-TiDB-v8.5.8"));
        assert!(!is_newer_tidb_version("8.0.11-TiDB-v8.5.99"));
        assert!(is_newer_tidb_version("8.0.11-TiDB-v8.6.0"));
        assert!(is_newer_tidb_version("8.0.11-TiDB-v9.0.0"));
    }

    #[test]
    fn core_systable_validator_checks_schema_and_leaves_unrelated_mysql_alone() {
        let valid_gv = TableInfo {
            id: 10,
            name: CIStr::new("global_variables"),
            version: 5,
            columns: Some(vec![
                col(1, "VARIABLE_NAME", mysql::TypeVarchar),
                col(2, "VARIABLE_VALUE", mysql::TypeVarchar),
            ]),
            ..Default::default()
        };
        assert!(validate_core_systable_schema(&valid_gv).is_ok());

        let missing_col_gv = TableInfo {
            id: 10,
            name: CIStr::new("global_variables"),
            version: 5,
            columns: Some(vec![col(1, "VARIABLE_NAME", mysql::TypeVarchar)]),
            ..Default::default()
        };
        assert!(validate_core_systable_schema(&missing_col_gv).is_err());

        let bad_type_mdl = TableInfo {
            id: 11,
            name: CIStr::new("tidb_mdl_info"),
            version: 5,
            columns: Some(vec![
                col(1, "job_id", mysql::TypeVarchar),
                col(2, "version", mysql::TypeLonglong),
                col(3, "table_ids", mysql::TypeBlob),
            ]),
            ..Default::default()
        };
        assert!(validate_core_systable_schema(&bad_type_mdl).is_err());

        let unrelated_mysql = TableInfo {
            id: 12,
            name: CIStr::new("stats_meta"),
            version: 6,
            columns: None,
            ..Default::default()
        };
        assert!(validate_core_systable_schema(&unrelated_mysql).is_ok());
    }

    #[test]
    fn transient_vs_metadata_error_classification() {
        assert!(classify_systable_error_msg("mysql", "user", "TiKV region timeout").is_none());
        // Row/handle decode failures are transient (keep previous snapshot, no L4 refusal).
        assert!(
            classify_systable_error_msg("mysql", "user", "decode row of mysql.user: invalid datum")
                .is_none()
        );
        assert!(
            classify_systable_error_msg(
                "mysql",
                "user",
                "decode handle of mysql.user: short handle"
            )
            .is_none()
        );
        assert!(
            classify_systable_error_msg(
                "mysql",
                "user",
                "required column 'authentication_string' missing from mysql.user"
            )
            .is_some()
        );
        // Non-core mysql tables are never promoted to L4 node refusal.
        assert!(
            classify_systable_error_msg(
                "mysql",
                "stats_meta",
                "TableInfo version 6 exceeds supported maximum 5"
            )
            .is_none()
        );
    }

    #[test]
    fn bootstrap_gauge_ors_across_sources_and_no_bump_when_already_refused() {
        let _metric_lock = crate::TEST_GLOBAL_LOCK.blocking_lock();
        let g = UpgradeGuard::new();
        g.observe_bootstrap_version_i64_for(BootstrapSource::Meta, 233);
        // Stale 232 from DomainTidbTable MUST NOT clear Meta's 233!
        g.observe_bootstrap_version_i64_for(BootstrapSource::DomainTidbTable, 232);
        let text = tidb_metrics::gather_text();
        assert!(
            text.contains(r#"tidbrs_unknown_metadata{kind="bootstrap"} 1"#),
            "{text}"
        );
        // Clearing Meta as well brings the OR back to 0.
        g.observe_bootstrap_version_i64_for(BootstrapSource::Meta, 232);
        let text = tidb_metrics::gather_text();
        assert!(
            text.contains(r#"tidbrs_unknown_metadata{kind="bootstrap"} 0"#),
            "{text}"
        );

        // Refusal generation bumps ONLY on admissible -> refused transition.
        let _ = g.trigger_diff_refusal(250, 1);
        assert_eq!(g.refusal_generation(), 1);
        let _ = g.trigger_diff_refusal(251, 2);
        let _ = g.trigger_systable_refusal(SystableSource::Schema, "mysql", "user", 4, 6, "");
        assert_eq!(g.refusal_generation(), 1);
    }

    #[tokio::test]
    async fn notified_recovered_enable_prevents_lost_wakeup() {
        let g = UpgradeGuard::new();
        let _ = g.trigger_systable_refusal(
            SystableSource::SysVar,
            "mysql",
            "global_variables",
            1,
            6,
            "",
        );
        let recovered = g.notified_recovered();
        tokio::pin!(recovered);
        recovered.as_mut().enable();
        assert!(g.is_refused());

        // Clear BEFORE polling `recovered`; because `.enable()` ran before clearing, it must
        // wake up immediately instead of parking forever.
        g.clear_systable_refusal(SystableSource::SysVar);
        tokio::time::timeout(std::time::Duration::from_millis(100), recovered)
            .await
            .expect("enabled Notified must not miss recovery wakeup");
    }

    #[test]
    fn refusal_backoff_retains_exponent_when_flapping_within_schema_lease() {
        use std::time::Duration;

        let lease = Duration::from_millis(80);
        let mut backoff = RefusalBackoff::new(lease);
        assert_eq!(backoff.current_backoff(), lease);

        // Escalate backoff across two failed probes: 80ms -> 160ms -> 320ms.
        let t0 = tokio::time::Instant::now();
        backoff.on_refused(t0, true);
        assert!(backoff.armed_active_probe());
        assert_eq!(
            backoff.next_deadline(),
            Some(t0 + Duration::from_millis(80))
        );

        let t1 = t0 + Duration::from_millis(80);
        backoff.on_probe_finished(t1, true, true);
        assert_eq!(backoff.current_backoff(), Duration::from_millis(160));

        let t2 = t1 + Duration::from_millis(160);
        backoff.on_probe_finished(t2, true, true);
        assert_eq!(backoff.current_backoff(), Duration::from_millis(320));

        // Recover, then re-refuse within one schema_lease (20ms < 80ms): exponent must stay 320ms.
        let t3 = t2 + Duration::from_millis(10);
        backoff.on_non_refused(t3);
        assert_eq!(backoff.next_deadline(), None);
        assert_eq!(backoff.current_backoff(), Duration::from_millis(320));

        let t4 = t3 + Duration::from_millis(20);
        backoff.on_refused(t4, true);
        assert_eq!(backoff.current_backoff(), Duration::from_millis(320));
        assert_eq!(
            backoff.next_deadline(),
            Some(t4 + Duration::from_millis(320))
        );

        // Recover and stay healthy for >= schema_lease: exponent resets back to base (80ms).
        let t5 = t4 + Duration::from_millis(50);
        backoff.on_probe_finished(t5, false, false);
        let t6 = t5 + Duration::from_millis(85);
        backoff.on_non_refused(t6);
        assert_eq!(backoff.current_backoff(), Duration::from_millis(80));
        backoff.on_refused(t6, true);
        assert_eq!(backoff.current_backoff(), Duration::from_millis(80));

        // Non-probe refusal arms probe_max fallback timer and escalates immediately if active probe is added.
        let mut fb = RefusalBackoff::new(Duration::from_millis(80));
        let now = tokio::time::Instant::now();
        fb.on_refused(now, false);
        assert!(!fb.armed_active_probe());
        assert_eq!(fb.next_deadline(), Some(now + Duration::from_secs(60)));
        assert!(fb.needs_rearm(true));
        fb.on_refused(now, true);
        assert!(fb.armed_active_probe());
        assert_eq!(fb.next_deadline(), Some(now + Duration::from_millis(80)));
    }
}
