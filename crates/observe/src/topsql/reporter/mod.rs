//! Top SQL reporter core: data model, data sink registry, and metrics
//! (`D14.3` Slice T-3a, Go `pkg/util/topsql/reporter`).

pub mod datamodel;
pub mod datasink;
pub mod metrics;

#[cfg(test)]
mod tests;

pub use datamodel::{PlanBinaryCompressFunc, PlanBinaryDecodeFunc};
pub use datasink::{
    DataSink, DataSinkRegisterer, DefaultDataSinkRegisterer, MAX_DATA_SINKS, ReportData,
};
