//! Top SQL reporter core: data model, data sink registry, background reporter, PubSub service,
//! and metrics (`D14.3` Slices T-3 & T-4b, Go `pkg/util/topsql/reporter`).

pub mod datamodel;
pub mod datasink;
pub mod metrics;
pub mod pubsub;
#[allow(clippy::module_inception)]
pub mod reporter;

#[cfg(test)]
mod tests;

pub use datamodel::{PlanBinaryCompressFunc, PlanBinaryDecodeFunc};
pub use datasink::{
    DataSink, DataSinkRegisterer, DefaultDataSinkRegisterer, MAX_DATA_SINKS, ReportData,
    SqlMetaItem,
};
pub use pubsub::{
    PubSubMessage, PubSubSubscribeError, PubSubSubscription, TopSqlPubSubService,
    new_top_sql_pub_sub_service,
};
pub use reporter::{RemoteTopSqlReporter, TopSqlReporter, new_remote_top_sql_reporter};
