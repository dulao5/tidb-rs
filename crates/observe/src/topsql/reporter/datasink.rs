//! go-file: pkg/util/topsql/reporter/datasink.go
//!
//! `DataSink`, `DataSinkRegisterer`, `ReportData`, and `DefaultDataSinkRegisterer` —
//! the sole controller of `topsql_state::enable_top_sql()` / `disable_top_sql()`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use parking_lot::Mutex;
use tidb_sessionctx::topsql_state;

/// Maximum number of concurrent registered [`DataSink`]s (Go `datasink.go:83`).
pub const MAX_DATA_SINKS: usize = 10;

/// DataSink collects and sends [`ReportData`] batches to a target.
pub trait DataSink: Send + Sync {
    /// TrySend pushes report data into the sink to be sent before `deadline`.
    /// Returns an error if the sink is full or closed.
    // glue: DataSink trait method
    fn try_send(&self, data: Arc<ReportData>, deadline: Instant) -> Result<(), String>;

    /// OnReporterClosing notifies the sink that the reporter is shutting down.
    // glue: DataSink trait method
    fn on_reporter_closing(&self);
}

/// DataSinkRegisterer registers and deregisters [`DataSink`]s.
pub trait DataSinkRegisterer: Send + Sync {
    /// Registers a data sink.
    // glue: DataSinkRegisterer trait method
    fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String>;

    /// Deregisters a previously registered data sink.
    // glue: DataSinkRegisterer trait method
    fn deregister(&self, data_sink: &Arc<dyn DataSink>);
}

/// ReportData contains data that the reporter sends to a target agent or PubSub subscriber.
#[derive(Clone, Debug, Default)]
pub struct ReportData {
    /// Top-N records of each second plus the aggregated `others` record.
    pub data_records: Vec<tipb::TopSqlRecord>,
    pub sql_metas: Vec<tipb::SqlMeta>,
    pub plan_metas: Vec<tipb::PlanMeta>,
}

impl ReportData {
    /// Reports whether any record, SQL meta, or plan meta is present.
    // go: ReportData.hasData L1
    pub fn has_data(&self) -> bool {
        !self.data_records.is_empty() || !self.sql_metas.is_empty() || !self.plan_metas.is_empty()
    }
}

/// DefaultDataSinkRegisterer implements [`DataSinkRegisterer`] and drives
/// `topsql_state::enable_top_sql()` / `disable_top_sql()` based on active sink count.
pub struct DefaultDataSinkRegisterer {
    closed: Arc<AtomicBool>,
    data_sinks: Mutex<HashMap<usize, Arc<dyn DataSink>>>,
}

/// NewDefaultDataSinkRegisterer creates a new [`DefaultDataSinkRegisterer`].
// go: NewDefaultDataSinkRegisterer L1
pub fn new_default_data_sink_registerer(closed: Arc<AtomicBool>) -> DefaultDataSinkRegisterer {
    DefaultDataSinkRegisterer {
        closed,
        data_sinks: Mutex::new(HashMap::with_capacity(MAX_DATA_SINKS)),
    }
}

impl DefaultDataSinkRegisterer {
    // glue: pointer identity key for Arc<dyn DataSink>
    fn sink_key(data_sink: &Arc<dyn DataSink>) -> usize {
        Arc::as_ptr(data_sink) as *const () as usize
    }

    /// Registers `data_sink`, enabling Top SQL when at least one sink is registered.
    // go: DefaultDataSinkRegisterer.Register L1
    pub fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String> {
        let mut sinks = self.data_sinks.lock();
        if self.closed.load(Ordering::SeqCst) {
            return Err("DefaultDataSinkRegisterer closed".to_owned());
        }
        if sinks.len() >= MAX_DATA_SINKS {
            return Err("too many datasinks".to_owned());
        }
        sinks.insert(Self::sink_key(&data_sink), data_sink);
        if !sinks.is_empty() {
            topsql_state::enable_top_sql();
        }
        Ok(())
    }

    /// Deregisters `data_sink`, disabling Top SQL when no sinks remain.
    // go: DefaultDataSinkRegisterer.Deregister L1
    pub fn deregister(&self, data_sink: &Arc<dyn DataSink>) {
        let mut sinks = self.data_sinks.lock();
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        sinks.remove(&Self::sink_key(data_sink));
        if sinks.is_empty() {
            topsql_state::disable_top_sql();
        }
    }

    /// Snapshots all currently registered sinks without holding the lock across sends.
    // glue: snapshot sinks for RemoteTopSqlReporter::try_send
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn snapshot_sinks(&self) -> Vec<Arc<dyn DataSink>> {
        let sinks = self.data_sinks.lock();
        sinks.values().cloned().collect()
    }

    /// Drains all registered sinks on reporter shutdown.
    // glue: take all sinks for RemoteTopSqlReporter::on_reporter_closing
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn take_all_sinks(&self) -> Vec<Arc<dyn DataSink>> {
        let mut sinks = self.data_sinks.lock();
        sinks.drain().map(|(_, sink)| sink).collect()
    }

    /// Current number of registered sinks (tests / diagnostics).
    // glue: sink count accessor
    pub fn len(&self) -> usize {
        self.data_sinks.lock().len()
    }

    /// Returns whether no sinks are currently registered.
    // glue: empty predicate
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl DataSinkRegisterer for DefaultDataSinkRegisterer {
    // glue: DataSinkRegisterer trait impl
    fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String> {
        DefaultDataSinkRegisterer::register(self, data_sink)
    }

    // glue: DataSinkRegisterer trait impl
    fn deregister(&self, data_sink: &Arc<dyn DataSink>) {
        DefaultDataSinkRegisterer::deregister(self, data_sink);
    }
}
