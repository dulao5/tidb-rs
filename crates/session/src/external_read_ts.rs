//! External read-timestamp execution state and diagnostics (N11 §4.4).
//!
//! Provides session-level configuration, bidirectional DDL drift / schema lag
//! classification, and `9006` (`ErrGCTooEarly`) classification for statements
//! executed against a primary-supplied read timestamp. Layer-neutral: contains no
//! protocol or wire framing.

use std::time::Duration;

use tidb_base::Error;
use tidb_base::errno::{ErrBadDB, ErrBadField, ErrGCTooEarly, ErrNoSuchTable};
use tidb_sessiontxn::sctx::{ExternalReadTs, InfoSchemaRef, ReadTsSource};

/// Per-statement external read-TS execution configuration (N11 §4.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExternalReadConfig {
    /// How the statement resolves its read timestamp (`Pinned(ts)`, `UnpinnedFresh`, or `ZeroNonKv`).
    pub mode: ExternalReadTs,
    /// Maximum duration to wait for a single bounded schema reload when `mode` is
    /// `Pinned(ts)` and compilation hits a missing-object error (`1054`/`1146`/`1049`)
    /// while `ts > domain.synced_ts()`. `Duration::ZERO` skips waiting and classifies the
    /// error as [`ExternalReadClassification::SkippedSchemaLag`] immediately.
    pub schema_wait_timeout: Duration,
}

impl ExternalReadConfig {
    /// Creates an external read-TS configuration with an explicit mode and schema wait timeout.
    // glue: constructor for external read-TS execution config (no Go counterpart)
    pub fn new(mode: ExternalReadTs, schema_wait_timeout: Duration) -> Self {
        Self {
            mode,
            schema_wait_timeout,
        }
    }

    /// Creates an external read-TS configuration from wire `(read_ts, ts_pinned)` values,
    /// validating the legal timestamp range and flag contract.
    // glue: validated constructor from wire external read-TS metadata (no Go counterpart)
    pub fn from_wire(
        read_ts: u64,
        ts_pinned: bool,
        schema_wait_timeout: Duration,
    ) -> Result<Self, Error> {
        let mode = ExternalReadTs::from_wire(read_ts, ts_pinned)?;
        Ok(Self {
            mode,
            schema_wait_timeout,
        })
    }
}

/// Diagnostic classification of a statement executed under [`ExternalReadConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalReadClassification {
    /// No external read-TS anomaly occurred.
    Normal,
    /// `ExternalReadTs::ZeroNonKv` (`read_ts == 0`) produced a physical plan that reads
    /// from TiKV (or requested a read TS). Execution never sends `ts = 0` to TiKV and
    /// safely falls back to a local fresh snapshot.
    MismatchPlanKvUnderZeroTs,
    /// `ExternalReadTs::Pinned(ts)` was earlier than the node's latest synced schema and
    /// the historical `InfoSchemaV2` at `ts` was no longer resident in `InfoCache`.
    SkippedSchemaDrift {
        external_ts: u64,
        latest_schema_ts: u64,
        latest_version: i64,
    },
    /// `ExternalReadTs::Pinned(ts)` was ahead of the node's synced schema watermark
    /// (`external_ts > synced_ts`) when compilation failed with `1054`/`1146`/`1049`.
    SkippedSchemaLag {
        external_ts: u64,
        synced_ts: u64,
        err_code: u16,
    },
    /// Execution or streaming row reads hit TiKV / safepoint `9006` (`ErrGCTooEarly`).
    SkippedGc { external_ts: Option<u64> },
}

/// Per-statement diagnostic report captured when [`ExternalReadConfig`] is active.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExternalReadReport {
    pub mode: ExternalReadTs,
    pub read_ts_source: Option<ReadTsSource>,
    pub used_cached_snapshot_schema: bool,
    pub schema_reload_attempted: bool,
    /// Schema metadata version of the `InfoSchema` used to compile the statement (if compiled),
    /// enabling downstream comparators (Workstream B3) to re-check non-missing-object schema lag
    /// (such as `ADD COLUMN` + `SELECT *`) after a reload.
    pub compiled_schema_version: Option<i64>,
    pub classification: ExternalReadClassification,
    pub tso_requests: u32,
}

/// Internal per-session external read-TS state stored on [`crate::SessCtx`].
#[derive(Clone, Default)]
pub(crate) struct ExternalReadState {
    pub(crate) config: Option<ExternalReadConfig>,
    pub(crate) cached_info_schema: Option<InfoSchemaRef>,
    pub(crate) used_cached_snapshot_schema: bool,
    pub(crate) schema_reload_attempted: bool,
    pub(crate) compiled_schema_version: Option<i64>,
    pub(crate) classification: Option<ExternalReadClassification>,
    pub(crate) captured_read_ts_source: Option<ReadTsSource>,
    pub(crate) captured_tso_requests: Option<u32>,
    pub(crate) last_report: Option<ExternalReadReport>,
}

impl ExternalReadState {
    /// Installs a new configuration and clears per-statement transient state.
    // glue: external read-TS session configuration setter (no Go counterpart)
    pub(crate) fn set_config(&mut self, config: ExternalReadConfig) {
        self.config = Some(config);
        self.begin_stmt();
    }

    /// Clears the active configuration (preserves `last_report` for post-statement inspection).
    // glue: external read-TS session configuration clearer (no Go counterpart)
    pub(crate) fn clear_config(&mut self) {
        self.config = None;
        self.cached_info_schema = None;
        self.used_cached_snapshot_schema = false;
        self.schema_reload_attempted = false;
        self.compiled_schema_version = None;
        self.classification = None;
        self.captured_read_ts_source = None;
        self.captured_tso_requests = None;
    }

    /// Resets per-statement transient fields at the start of `execute_stmt`.
    // glue: per-statement external read-TS reset (no Go counterpart)
    pub(crate) fn begin_stmt(&mut self) {
        self.cached_info_schema = None;
        self.used_cached_snapshot_schema = false;
        self.schema_reload_attempted = false;
        self.compiled_schema_version = None;
        self.classification = None;
        self.captured_read_ts_source = None;
        self.captured_tso_requests = None;
        self.last_report = None;
    }

    /// Records the statement's classification, preserving `MismatchPlanKvUnderZeroTs` as the
    /// highest-precedence anomaly (`specs/tiproxy-shadow-reads/brief.md` §3.3.3 #1).
    // glue: external read-TS classification recorder (no Go counterpart)
    pub(crate) fn record_classification(&mut self, classification: ExternalReadClassification) {
        if matches!(
            self.classification,
            Some(ExternalReadClassification::MismatchPlanKvUnderZeroTs)
        ) {
            return;
        }
        if self.classification.is_none()
            || matches!(
                classification,
                ExternalReadClassification::MismatchPlanKvUnderZeroTs
                    | ExternalReadClassification::SkippedGc { .. }
                    | ExternalReadClassification::SkippedSchemaDrift { .. }
                    | ExternalReadClassification::SkippedSchemaLag { .. }
            )
        {
            self.classification = Some(classification);
        }
    }

    /// Captures provider metrics before transaction cleanup drops the provider.
    // glue: external read-TS provider metric capture (no Go counterpart)
    pub(crate) fn capture_provider_metrics(
        &mut self,
        read_ts_source: Option<ReadTsSource>,
        tso_requests: u32,
    ) {
        if let Some(src) = read_ts_source {
            self.captured_read_ts_source = Some(src);
        }
        self.captured_tso_requests = Some(
            self.captured_tso_requests
                .map_or(tso_requests, |prev| prev.max(tso_requests)),
        );
    }

    /// Materializes `last_report` from the current statement's accumulated state.
    // glue: external read-TS statement report finalizer (no Go counterpart)
    pub(crate) fn finalize_report(
        &mut self,
        provider_source: Option<ReadTsSource>,
        provider_tso_requests: u32,
        err: Option<&Error>,
        domain_synced_ts: Option<u64>,
    ) {
        let Some(cfg) = self.config else {
            return;
        };
        if let Some(err) = err
            && let Some(c) = classify_external_read_error(cfg.mode, domain_synced_ts, err)
        {
            self.record_classification(c);
        }
        let read_ts_source = provider_source.or(self.captured_read_ts_source);
        let tso_requests = self
            .captured_tso_requests
            .map_or(provider_tso_requests, |prev| {
                prev.max(provider_tso_requests)
            });
        self.last_report = Some(ExternalReadReport {
            mode: cfg.mode,
            read_ts_source,
            used_cached_snapshot_schema: self.used_cached_snapshot_schema,
            schema_reload_attempted: self.schema_reload_attempted,
            compiled_schema_version: self.compiled_schema_version,
            classification: self
                .classification
                .unwrap_or(ExternalReadClassification::Normal),
            tso_requests,
        });
    }

    /// Updates `last_report` if a streaming row read (`ExecStmtResult::next`) encounters
    /// `9006` (`ErrGCTooEarly`), without overriding `MismatchPlanKvUnderZeroTs`.
    // glue: external read-TS streaming runtime error classifier (no Go counterpart)
    pub(crate) fn record_runtime_error(&mut self, err: &Error) {
        if !is_gc_too_early_error(err) {
            return;
        }
        if matches!(
            self.classification,
            Some(ExternalReadClassification::MismatchPlanKvUnderZeroTs)
        ) || self.last_report.is_some_and(|r| {
            r.classification == ExternalReadClassification::MismatchPlanKvUnderZeroTs
        }) {
            return;
        }
        let external_ts = self
            .last_report
            .map(|r| r.mode.pinned_ts())
            .or_else(|| self.config.map(|c| c.mode.pinned_ts()))
            .flatten();
        let gc = ExternalReadClassification::SkippedGc { external_ts };
        self.classification = Some(gc);
        if let Some(report) = &mut self.last_report {
            report.classification = gc;
        }
    }
}

/// Extracts the MySQL error code from `err` (checking both `err.code()` and `to_sql_error`).
// glue: MySQL error code helper for external read-TS classification (no Go counterpart)
fn mysql_err_code(err: &Error) -> Option<u16> {
    let raw = err.code();
    if let Ok(code) = u16::try_from(raw)
        && code != 0
    {
        return Some(code);
    }
    let sql_code = tidb_base::terror::to_sql_error(err).code;
    (sql_code != 0).then_some(sql_code)
}

/// Returns `true` if `err` is `9006` (`ErrGCTooEarly`), whether produced by TiKV RPCs
/// or the local `SafePointCache`.
// glue: external read-TS 9006 GC-too-early detector (no Go counterpart)
pub fn is_gc_too_early_error(err: &Error) -> bool {
    err.code() == ErrGCTooEarly as isize
        || tidb_base::terror::to_sql_error(err).code == ErrGCTooEarly
}

/// Returns `Some(code)` if `err` is a schema missing-object compile error
/// (`1054` Unknown column, `1146` Table doesn't exist, or `1049` Unknown database).
// glue: external read-TS schema-lag missing-object detector (no Go counterpart)
#[allow(non_upper_case_globals)] // M-GONAME: ErrBadField / ErrNoSuchTable / ErrBadDB patterns
pub fn schema_missing_object_error_code(err: &Error) -> Option<u16> {
    match mysql_err_code(err) {
        Some(code @ (ErrBadField | ErrNoSuchTable | ErrBadDB)) => Some(code),
        _ => None,
    }
}

/// Classifies an error encountered under external read-TS mode (`9006` → `SkippedGc`;
/// pinned `external_ts > synced_ts` + `1054`/`1146`/`1049` → `SkippedSchemaLag`).
// glue: external read-TS error classifier (no Go counterpart)
pub fn classify_external_read_error(
    mode: ExternalReadTs,
    domain_synced_ts: Option<u64>,
    err: &Error,
) -> Option<ExternalReadClassification> {
    if is_gc_too_early_error(err) {
        return Some(ExternalReadClassification::SkippedGc {
            external_ts: mode.pinned_ts(),
        });
    }
    if let ExternalReadTs::Pinned(external_ts) = mode
        && let Some(synced_ts) = domain_synced_ts
        && external_ts > synced_ts
        && let Some(err_code) = schema_missing_object_error_code(err)
    {
        return Some(ExternalReadClassification::SkippedSchemaLag {
            external_ts,
            synced_ts,
            err_code,
        });
    }
    None
}
