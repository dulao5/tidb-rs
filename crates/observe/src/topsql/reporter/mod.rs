//! Top SQL reporter core: data model, data sink registry, background reporter, PubSub service,
//! SingleTarget HTTP/2 push sink, and metrics (`D14.3` Slices T-3 & T-4b/c, Go `pkg/util/topsql/reporter`).

pub mod datamodel;
pub mod datasink;
pub mod metrics;
pub mod pubsub;
#[allow(clippy::module_inception)]
pub mod reporter;
pub mod single_target;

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
pub use single_target::{SingleTargetDataSink, new_single_target_data_sink};
