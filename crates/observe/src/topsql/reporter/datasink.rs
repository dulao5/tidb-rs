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

/// Wire-exact representation of `tipb.SQLMeta` (`topsql_agent.proto`).
///
/// Go TiDB v8.5.8 slices `normalizedSQL[:4096]` by raw byte index (`pkg/util/topsql/topsql.go:187`)
/// and marshals it via gogoproto without UTF-8 validation. Because protobuf `string` and `bytes`
/// share wire type 2 (length-delimited), storing raw bytes here and encoding the 4 fields directly
/// matches Go's wire bytes bit-for-bit without modifying generated `tipb` code.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SqlMetaItem {
    pub sql_digest: Vec<u8>,
    pub normalized_sql: Vec<u8>,
    pub is_internal_sql: bool,
    pub keyspace_name: Vec<u8>,
}

// glue: base-128 varint encoder for protobuf wire encoding
fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        buf.push((val as u8 & 0x7f) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

// glue: length-delimited field encoder matching Go gogoproto MarshalToSizedBuffer
fn push_bytes_field(buf: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    buf.push(tag);
    push_varint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

impl SqlMetaItem {
    /// Marshals this item into exact `tipb.SQLMeta` protobuf wire bytes matching Go gogoproto
    /// (`go-tipb/topsql_agent.pb.go:1596-1633`).
    // glue: wire-exact SQLMeta protobuf encoder preserving Go raw-byte [:4096] truncation
    pub fn write_to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            self.sql_digest.len() + self.normalized_sql.len() + self.keyspace_name.len() + 16,
        );
        // Field 1: bytes sql_digest = 1 (tag = (1 << 3) | 2 = 0x0a)
        push_bytes_field(&mut buf, 0x0a, &self.sql_digest);
        // Field 2: string normalized_sql = 2 (tag = (2 << 3) | 2 = 0x12)
        push_bytes_field(&mut buf, 0x12, &self.normalized_sql);
        // Field 3: bool is_internal_sql = 3 (tag = (3 << 3) | 0 = 0x18)
        if self.is_internal_sql {
            buf.push(0x18);
            buf.push(1);
        }
        // Field 4: bytes keyspace_name = 4 (tag = (4 << 3) | 2 = 0x22)
        push_bytes_field(&mut buf, 0x22, &self.keyspace_name);
        buf
    }

    /// Marshals this item wrapped as `tipb.TopSQLSubResponse { sql_meta = ... }`
    /// matching Go gogoproto (`go-tipb/topsql_agent.pb.go:1848-1863`).
    // glue: wire-exact TopSQLSubResponse.sql_meta (field 2, tag 0x12) encoder
    pub fn write_sub_response_bytes(&self) -> Vec<u8> {
        let inner = self.write_to_bytes();
        let mut out = Vec::with_capacity(inner.len() + 6);
        out.push(0x12);
        push_varint(&mut out, inner.len() as u64);
        out.extend_from_slice(&inner);
        out
    }
}

/// ReportData contains data that the reporter sends to a target agent or PubSub subscriber.
#[derive(Clone, Debug, Default)]
pub struct ReportData {
    /// Top-N records of each second plus the aggregated `others` record.
    pub data_records: Vec<tipb::TopSqlRecord>,
    pub sql_metas: Vec<SqlMetaItem>,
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
    pub(crate) fn snapshot_sinks(&self) -> Vec<Arc<dyn DataSink>> {
        let sinks = self.data_sinks.lock();
        sinks.values().cloned().collect()
    }

    /// Drains all registered sinks on reporter shutdown.
    // glue: take all sinks for RemoteTopSqlReporter::on_reporter_closing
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
