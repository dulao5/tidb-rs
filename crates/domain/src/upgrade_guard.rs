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

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::{Mutex, RwLock};
use tidb_base::Error;
use tidb_base::incompatible_metadata::{
    CORE_SYSTABLE_NAMES, IncompatibleMetadataKind, incompatible_systable_err, is_core_systable,
    is_incompatible_metadata, is_strict_json_metadata_error, node_refusal_err,
    unknown_schema_diff_err,
};
use tidb_base::mysql;
use tidb_infoschema::infoschema_v2::log_incompatible_table_once;
use tidb_model::{ColumnInfo, TableInfo, TableInfoVersion5};
use tokio::sync::Notify;

/// Current Go TiDB v8.5.8 bootstrap schema version (`currentBootstrapVersion = version232`).
pub const EXPECTED_MAX_BOOTSTRAP_VERSION: i64 = 232;
/// Expected maximum TiDB major version supported without L1 peer warning.
pub const EXPECTED_MAX_TIDB_MAJOR: u64 = 8;
/// Expected maximum TiDB minor version within major `8` supported without L1 peer warning.
pub const EXPECTED_MAX_TIDB_MINOR: u64 = 5;
/// Expected maximum TiDB version label logged in L1 peer warnings.
pub const EXPECTED_MAX_TIDB_VERSION_LABEL: &str = "v8.5.x";

const MAX_DEDUP_ENTRIES: usize = 4096;

static WARNED_L1_METADATA: LazyLock<Mutex<HashSet<(String, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));
static LOGGED_DIFF_REFUSALS: LazyLock<Mutex<HashSet<(i64, i64)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

/// Emits a process-deduplicated L1 `"detected newer cluster metadata"` WARN log.
// glue: D06.5 Part 2d L1 process-deduplicated WARN logger
fn warn_l1_once(kind: &str, version_str: &str, emit: impl FnOnce()) {
    let key = (kind.to_owned(), version_str.to_owned());
    let should_log = {
        let mut set = WARNED_L1_METADATA.lock();
        if set.len() >= MAX_DEDUP_ENTRIES {
            !set.contains(&key)
        } else {
            set.insert(key)
        }
    };
    if should_log {
        emit();
    }
}

/// Emits a process-deduplicated L2 `"cannot read metadata written by a newer TiDB: unknown schema diff type"` ERROR log.
// glue: D06.5 Part 2d L2 process-deduplicated ERROR logger
fn log_diff_refusal_once(diff_type: i64, schema_version: i64) {
    let key = (diff_type, schema_version);
    let should_log = {
        let mut set = LOGGED_DIFF_REFUSALS.lock();
        if set.len() >= MAX_DEDUP_ENTRIES {
            !set.contains(&key)
        } else {
            set.insert(key)
        }
    };
    if should_log {
        tidb_base::log_error!(
            "cannot read metadata written by a newer TiDB: unknown schema diff type",
            "diffType" => diff_type,
            "schemaVersion" => schema_version,
        );
    }
}

/// Parses `(major, minor)` from a TiDB version string such as `"8.0.11-TiDB-v8.5.8"`,
/// `"8.0.11-TiDB-v8.6.0-alpha"`, or `"v9.0.0"`.
// glue: D06.5 Part 2d L1 TiDB release version parser
pub fn parse_tidb_major_minor(version: &str) -> Option<(u64, u64)> {
    let trimmed = version.trim();
    if trimmed.is_empty() {
        return None;
    }
    let tidb_part = match trimmed.split_once("-TiDB-") {
        Some((_, suffix)) => suffix,
        None => trimmed,
    };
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
pub fn is_newer_tidb_version(version: &str) -> bool {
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

/// Process/node coordinator for D06.5 Part 2d L1–L4 mixed-cluster rolling upgrade protection.
pub struct UpgradeGuard {
    slots: RwLock<RefusalSlots>,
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

    /// Evaluates L1 bootstrap version from `mysql.tidb.tidb_server_version`.
    // glue: D06.5 Part 2d L1 raw string bootstrap version observer
    pub fn observe_bootstrap_version(&self, raw: &str) {
        if let Ok(ver) = raw.trim().parse::<i64>() {
            self.observe_bootstrap_version_i64(ver);
        }
    }

    /// Evaluates L1 bootstrap version integer and sets `tidbrs_unknown_metadata{kind="bootstrap"}`.
    // glue: D06.5 Part 2d L1 bootstrap version observer
    pub fn observe_bootstrap_version_i64(&self, ver: i64) {
        if ver > EXPECTED_MAX_BOOTSTRAP_VERSION {
            tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_BOOTSTRAP, 1);
            let ver_str = ver.to_string();
            warn_l1_once(tidb_metrics::UNKNOWN_META_BOOTSTRAP, &ver_str, || {
                tidb_base::log_warn!(
                    "detected newer cluster metadata",
                    "kind" => tidb_metrics::UNKNOWN_META_BOOTSTRAP,
                    "version" => ver,
                    "expectedMax" => EXPECTED_MAX_BOOTSTRAP_VERSION,
                );
            });
        } else {
            tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_BOOTSTRAP, 0);
        }
    }

    /// Evaluates L1 meta bootstrap version only when non-zero (avoids clobbering live `mysql.tidb`
    /// observation when KV `mBootstrapKey` is unset/`0`).
    // glue: D06.5 Part 2d L1 meta bootstrap key observer
    pub fn observe_meta_bootstrap_version_if_set(&self, ver: i64) {
        if ver > 0 {
            self.observe_bootstrap_version_i64(ver);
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
        {
            let mut slots = self.slots.write();
            slots.diff = Some(err.clone());
        }
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_DIFF, 1);
        self.fire_refusal_notifications();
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
        log_incompatible_table_once(
            tidb_metrics::UNKNOWN_META_SYSTABLE,
            db,
            table,
            table_id,
            table_version,
            detail,
        );
        let err = node_refusal_err(
            IncompatibleMetadataKind::SysTable,
            &incompatible_systable_err(
                db,
                table,
                (table_version > 0).then_some(table_version),
                detail,
            )
            .to_string(),
        );
        {
            let mut slots = self.slots.write();
            match source {
                SystableSource::Schema => slots.systable_schema = Some(err.clone()),
                SystableSource::SysVar => slots.systable_sysvar = Some(err.clone()),
                SystableSource::Privilege => slots.systable_privilege = Some(err.clone()),
                SystableSource::Mdl => slots.systable_mdl = Some(err.clone()),
            }
        }
        tidb_metrics::unknown_metadata_set(tidb_metrics::UNKNOWN_META_SYSTABLE, 1);
        self.fire_refusal_notifications();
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

    /// Returns a future resolved when node-level refusal is triggered.
    // glue: async wakeup for refusal lease revocation listeners
    pub async fn notified_refusal(&self) {
        self.refusal_notify.notified().await;
    }

    /// Returns a future resolved when all active node-level refusals have cleared.
    // glue: async wakeup for post-refusal recovery listeners
    pub async fn notified_recovered(&self) {
        self.recovery_notify.notified().await;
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
    if tbl.version > TableInfoVersion5 {
        let detail = format!(
            "TableInfo version {} exceeds supported maximum {}",
            tbl.version, TableInfoVersion5
        );
        return Err(incompatible_systable_err(
            "mysql",
            &tbl_lower,
            Some(tbl.version),
            &detail,
        ));
    }
    let cols = tbl.columns.as_deref().unwrap_or(&[]);
    if cols.is_empty() {
        return Err(incompatible_systable_err(
            "mysql",
            &tbl_lower,
            Some(tbl.version),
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
                &tbl_lower,
                Some(tbl.version),
                &detail,
            ));
        }
    }
    for &(col_name, kind) in required_columns_for_core_systable(&tbl_lower) {
        let Some(col) = find_col_ci(cols, col_name) else {
            let detail = format!("required column '{col_name}' missing");
            return Err(incompatible_systable_err(
                "mysql",
                &tbl_lower,
                Some(tbl.version),
                &detail,
            ));
        };
        let tp = col.field_type.get_type();
        if !kind.matches(tp) {
            let detail = format!("incompatible core column '{}' field type {}", col_name, tp);
            return Err(incompatible_systable_err(
                "mysql",
                &tbl_lower,
                Some(tbl.version),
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
        let name = if !t.name.l.is_empty() {
            t.name.l.clone()
        } else {
            tbl_hint.unwrap_or("(unknown)").to_owned()
        };
        incompatible_systable_err(
            "mysql",
            &name,
            (t.version > 0).then_some(t.version),
            &format!("corrupted TableInfo JSON in mysql.{name} (table_id={table_id}): {e}"),
        )
    })?;
    for w in warns {
        tidb_infoschema::meta::log_unknown_zero_field_once(&t, &w);
    }
    validate_core_systable_schema(&t)?;
    Ok(t)
}

/// Extracts a matching Layer 4 core system table name referenced in an error message
/// (e.g. `mysql.user` -> `"user"`).
// glue: D06.5 Part 2d L4 error table name extractor
pub fn extract_core_systable_from_error(msg: &str) -> Option<&'static str> {
    for &name in CORE_SYSTABLE_NAMES {
        let needle = format!("mysql.{name}");
        for (idx, _) in msg.match_indices(&needle) {
            let after = idx + needle.len();
            let boundary_ok = msg[after..]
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
/// incompatibility (never for transient TiKV/network/timeout errors).
// glue: D06.5 Part 2d L4 transient vs metadata incompatibility error classifier
pub fn classify_systable_error(db: &str, table: &str, err: &Error) -> Option<Error> {
    if !is_core_systable(db, table) {
        return None;
    }
    if is_incompatible_metadata(err) || is_strict_json_metadata_error(err) {
        return Some(err.clone());
    }
    classify_systable_error_msg(db, table, &err.to_string())
}

/// Message-based L4 schema/metadata incompatibility classifier for callers using wrapped string
/// errors (`poc_domain::Error`).
// glue: D06.5 Part 2d L4 string error classifier
pub fn classify_systable_error_msg(db: &str, table: &str, msg: &str) -> Option<Error> {
    if !is_core_systable(db, table) {
        return None;
    }
    let mdl_col_err = table.eq_ignore_ascii_case("tidb_mdl_info")
        && (msg.contains("Unknown column") || msg.contains("doesn't exist"));
    let is_meta_incompat = msg.contains("cannot read metadata written by a newer TiDB")
        || msg.contains("unknown field")
        || msg.contains("TableInfo version")
        || msg.contains("corrupted TableInfo JSON")
        || msg.contains("missing column definitions")
        || msg.contains("required column")
        || msg.contains("has no variable_name")
        || msg.contains("incompatible core column")
        || msg.contains("unsupported column field type")
        || msg.contains("decode row of mysql.")
        || msg.contains("decode handle of mysql.")
        || msg.contains("decode handle datums of mysql.")
        || mdl_col_err;
    if is_meta_incompat {
        Some(incompatible_systable_err(db, table, None, msg))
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
        assert_eq!(parse_tidb_major_minor("v9.0.0"), Some((9, 0)));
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
}
