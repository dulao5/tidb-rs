//! Top SQL reporter core: data model, data sink registry, background reporter, and metrics
//! (`D14.3` Slice T-3, Go `pkg/util/topsql/reporter`).

pub mod datamodel;
pub mod datasink;
pub mod metrics;
#[allow(clippy::module_inception)]
pub mod reporter;

#[cfg(test)]
mod tests;

pub use datamodel::{PlanBinaryCompressFunc, PlanBinaryDecodeFunc};
pub use datasink::{
    DataSink, DataSinkRegisterer, DefaultDataSinkRegisterer, MAX_DATA_SINKS, ReportData,
};
pub use reporter::{RemoteTopSqlReporter, TopSqlReporter, new_remote_top_sql_reporter};
