//! go-file: pkg/util/topsql/reporter/pubsub.go
//!
//! `TopSqlPubSubService` and `PubSubDataSink` for gRPC server-streaming
//! `/tipb.TopSQLPubSub/Subscribe` (`D14.3` Slice T-4b).

use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use protobuf::Message as _;
use tokio::sync::{mpsc, watch};

use super::datasink::{DataSink, DataSinkRegisterer, ReportData, SqlMetaItem};
use super::metrics::reporter_metrics;

/// One item emitted on the `/tipb.TopSQLPubSub/Subscribe` server stream.
///
/// [`Self::write_to_bytes`] encodes the exact `tipb.TopSQLSubResponse` wire bytes matching Go
/// gogoproto, including raw-byte `SQLMeta.normalized_sql` truncation at 4096 bytes.
#[derive(Clone, Debug)]
pub enum PubSubMessage {
    Record(tipb::TopSqlRecord),
    SqlMeta(SqlMetaItem),
    PlanMeta(tipb::PlanMeta),
}

impl PubSubMessage {
    /// Serializes this message as a `tipb.TopSQLSubResponse` protobuf payload.
    // glue: wire-exact TopSQLSubResponse serializer for poc-server gRPC framing
    pub fn write_to_bytes(&self) -> Result<Vec<u8>, String> {
        match self {
            Self::Record(record) => {
                let mut resp = tipb::TopSqlSubResponse::new();
                resp.set_record(record.clone());
                resp.write_to_bytes()
                    .map_err(|e| format!("protobuf encode TopSqlRecord failed: {e}"))
            }
            Self::SqlMeta(meta) => Ok(meta.write_sub_response_bytes()),
            Self::PlanMeta(meta) => {
                let mut resp = tipb::TopSqlSubResponse::new();
                resp.set_plan_meta(meta.clone());
                resp.write_to_bytes()
                    .map_err(|e| format!("protobuf encode PlanMeta failed: {e}"))
            }
        }
    }
}

/// Error returned by [`TopSqlPubSubService::subscribe`] before or during streaming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PubSubSubscribeError {
    /// Client requested only `COLLECTOR_TYPE_TOPRU`, which is not yet supported (see N10).
    Unimplemented(String),
    /// `DataSinkRegisterer::register` failed (e.g., `"too many datasinks"`).
    RegisterFailed(String),
    /// Deadline exceeded while flushing a batch to a slow subscriber.
    DeadlineExceeded,
    /// Subscriber disconnected or reporter closed.
    Canceled(String),
}

impl fmt::Display for PubSubSubscribeError {
    // glue: Display for PubSubSubscribeError
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unimplemented(msg) | Self::RegisterFailed(msg) | Self::Canceled(msg) => {
                f.write_str(msg)
            }
            Self::DeadlineExceeded => f.write_str("context deadline exceeded"),
        }
    }
}

impl std::error::Error for PubSubSubscribeError {}

/// Active PubSub subscription already registered with [`DataSinkRegisterer`].
///
/// Calling [`Self::run`] drives delivery until the stream closes, times out, or the reporter
/// shuts down. Dropping this value without calling [`Self::run`] still deregisters the sink
/// via its RAII guard so sinks can never leak.
pub struct PubSubSubscription {
    sink: Arc<PubSubDataSink>,
    send_task_rx: mpsc::Receiver<SendTask>,
    stop_rx: watch::Receiver<bool>,
    _guard: DeregisterGuard,
}

impl PubSubSubscription {
    /// Drives the subscription loop, forwarding [`ReportData`] batches to the subscriber stream
    /// until disconnect, deadline timeout, or reporter close.
    // glue: public entry to drive the registered pubSubDataSink
    pub async fn run(self) -> Result<(), PubSubSubscribeError> {
        let PubSubSubscription {
            sink,
            send_task_rx,
            stop_rx,
            _guard,
        } = self;
        sink.run(send_task_rx, stop_rx).await
    }
}

struct SendTask {
    data: Arc<ReportData>,
    deadline: Instant,
}

struct DeregisterGuard {
    registerer: Arc<dyn DataSinkRegisterer>,
    sink: Arc<PubSubDataSink>,
}

impl Drop for DeregisterGuard {
    // glue: RAII guard ensuring deregister + cancel on every exit path (normal, timeout, abort)
    fn drop(&mut self) {
        let ds: Arc<dyn DataSink> = Arc::clone(&self.sink) as _;
        self.registerer.deregister(&ds);
        let _ = self.sink.stop_tx.send(true);
    }
}

/// TopSQLPubSubService implements `tipb.TopSQLPubSub` subscription management.
///
/// Registers a per-subscriber [`PubSubDataSink`] with the reporter's [`DataSinkRegisterer`]
/// and streams [`PubSubMessage`] items (`DataRecords` -> `SQLMetas` -> `PlanMetas`).
pub struct TopSqlPubSubService {
    data_sink_registerer: Arc<dyn DataSinkRegisterer>,
}

/// NewTopSQLPubSubService creates a new [`TopSqlPubSubService`].
// go: NewTopSQLPubSubService L1
pub fn new_top_sql_pub_sub_service(
    data_sink_registerer: Arc<dyn DataSinkRegisterer>,
) -> TopSqlPubSubService {
    TopSqlPubSubService {
        data_sink_registerer,
    }
}

impl TopSqlPubSubService {
    /// Validates the `collectors` field of `TopSQLSubRequest` (spec §6.3):
    /// - Empty `collectors` or containing `CollectorTypeTopsql` / `CollectorTypeUnspecified`
    ///   subscribes to Top SQL.
    /// - Non-empty `collectors` without Top SQL (e.g., `CollectorTypeTopru` only) returns
    ///   [`PubSubSubscribeError::Unimplemented`] (TopRU is out of scope until N10).
    // glue: TopSQLSubRequest collector filter validation
    pub fn validate_collectors(req: &tipb::TopSqlSubRequest) -> Result<(), PubSubSubscribeError> {
        let collectors = req.get_collectors();
        if collectors.is_empty()
            || collectors.iter().any(|c| {
                matches!(
                    c,
                    tipb::CollectorType::CollectorTypeTopsql
                        | tipb::CollectorType::CollectorTypeUnspecified
                )
            })
        {
            return Ok(());
        }
        Err(PubSubSubscribeError::Unimplemented(
            "TopRU collector is not supported".to_owned(),
        ))
    }

    /// Registers a [`PubSubDataSink`] synchronously and returns a [`PubSubSubscription`] handle
    /// that can be driven on a background task (used by `poc-server::rpc` to reject errors like
    /// `"too many datasinks"` or `UNIMPLEMENTED` before sending HTTP/2 response headers).
    // glue: split registration step so status-port gRPC returns status-only errors before streaming
    pub fn start_subscription(
        &self,
        req: &tipb::TopSqlSubRequest,
        stream: mpsc::Sender<PubSubMessage>,
    ) -> Result<PubSubSubscription, PubSubSubscribeError> {
        Self::validate_collectors(req)?;
        let (sink, send_task_rx, stop_rx) =
            new_pub_sub_data_sink(stream, Arc::clone(&self.data_sink_registerer));
        let ds: Arc<dyn DataSink> = Arc::clone(&sink) as _;
        if let Err(err) = self.data_sink_registerer.register(ds) {
            return Err(PubSubSubscribeError::RegisterFailed(err));
        }
        let guard = DeregisterGuard {
            registerer: Arc::clone(&self.data_sink_registerer),
            sink: Arc::clone(&sink),
        };
        Ok(PubSubSubscription {
            sink,
            send_task_rx,
            stop_rx,
            _guard: guard,
        })
    }

    /// Subscribe registers a [`PubSubDataSink`] to the reporter and forwards data batches to
    /// `stream` until disconnect, deadline timeout, or reporter shutdown.
    // go: TopSQLPubSubService.Subscribe L2 (async Tokio channel stream + TopRU UNIMPLEMENTED check per spec §6.3)
    pub async fn subscribe(
        &self,
        req: &tipb::TopSqlSubRequest,
        stream: mpsc::Sender<PubSubMessage>,
    ) -> Result<(), PubSubSubscribeError> {
        let sub = self.start_subscription(req, stream)?;
        sub.run().await
    }
}

struct PubSubDataSink {
    stop_tx: watch::Sender<bool>,
    stream: mpsc::Sender<PubSubMessage>,
    send_task_tx: mpsc::Sender<SendTask>,
    // Retained for parity with Go's `registerer` field (deregistration itself runs in DeregisterGuard).
    _registerer: Arc<dyn DataSinkRegisterer>,
}

// go: newPubSubDataSink L1
fn new_pub_sub_data_sink(
    stream: mpsc::Sender<PubSubMessage>,
    registerer: Arc<dyn DataSinkRegisterer>,
) -> (
    Arc<PubSubDataSink>,
    mpsc::Receiver<SendTask>,
    watch::Receiver<bool>,
) {
    let (stop_tx, stop_rx) = watch::channel(false);
    let (send_task_tx, send_task_rx) = mpsc::channel(1);
    let sink = Arc::new(PubSubDataSink {
        stop_tx,
        stream,
        send_task_tx,
        _registerer: registerer,
    });
    (sink, send_task_rx, stop_rx)
}

impl DataSink for PubSubDataSink {
    // go: pubSubDataSink.TrySend L1
    fn try_send(&self, data: Arc<ReportData>, deadline: Instant) -> Result<(), String> {
        if *self.stop_tx.borrow() {
            return Err("context canceled".to_owned());
        }
        match self.send_task_tx.try_send(SendTask { data, deadline }) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err("context canceled".to_owned()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                reporter_metrics().ignore_report_channel_full_counter.inc();
                Err("the channel of pubsub dataSink is full".to_owned())
            }
        }
    }

    // go: pubSubDataSink.OnReporterClosing L1
    fn on_reporter_closing(&self) {
        let _ = self.stop_tx.send(true);
    }
}

/// RAII metric recorder for `send_top_sql_records`, `send_sql_meta`, and `send_plan_meta`
/// so metrics are observed even when a send future is cancelled by timeout or disconnect.
struct SendPhaseMetrics {
    start: Instant,
    sent_count: usize,
    succeeded: bool,
    count_hist: &'static prometheus::Histogram,
    succ_hist: &'static prometheus::Histogram,
    failed_hist: &'static prometheus::Histogram,
}

impl Drop for SendPhaseMetrics {
    // glue: Go defer metric observation on phase exit or cancellation
    fn drop(&mut self) {
        self.count_hist.observe(self.sent_count as f64);
        let elapsed = self.start.elapsed().as_secs_f64();
        if self.succeeded {
            self.succ_hist.observe(elapsed);
        } else {
            self.failed_hist.observe(elapsed);
        }
    }
}

impl PubSubDataSink {
    // go: pubSubDataSink.run L2 (uses tokio::select! + timeout_at instead of Go per-task goroutine; RAII DeregisterGuard guarantees cleanup)
    async fn run(
        self: Arc<Self>,
        mut send_task_rx: mpsc::Receiver<SendTask>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<(), PubSubSubscribeError> {
        loop {
            tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return Err(PubSubSubscribeError::Canceled("context canceled".to_owned()));
                    }
                }
                _ = self.stream.closed() => {
                    return Err(PubSubSubscribeError::Canceled("subscriber stream closed".to_owned()));
                }
                maybe_task = send_task_rx.recv() => {
                    let Some(task) = maybe_task else {
                        return Err(PubSubSubscribeError::Canceled("context canceled".to_owned()));
                    };
                    let start = Instant::now();
                    let deadline = tokio::time::Instant::from_std(task.deadline);
                    let res = tokio::select! {
                        biased;
                        _ = stop_rx.changed() => {
                            Err(PubSubSubscribeError::Canceled("context canceled".to_owned()))
                        }
                        timed = tokio::time::timeout_at(deadline, self.do_send(&task.data)) => {
                            match timed {
                                Ok(Ok(())) => Ok(()),
                                Ok(Err(err)) => Err(PubSubSubscribeError::Canceled(err)),
                                Err(_) => Err(PubSubSubscribeError::DeadlineExceeded),
                            }
                        }
                    };
                    let elapsed = start.elapsed().as_secs_f64();
                    match res {
                        Ok(()) => {
                            reporter_metrics()
                                .report_all_duration_succ_histogram
                                .observe(elapsed);
                        }
                        Err(PubSubSubscribeError::DeadlineExceeded) => {
                            reporter_metrics()
                                .report_all_duration_failed_histogram
                                .observe(elapsed);
                            let deadline_str = format!("{:?}", task.deadline);
                            tidb_base::log_warn!(
                                "[top-sql] pubsub datasink failed to send data to subscriber due to deadline exceeded",
                                "deadline" => deadline_str.as_str(),
                            );
                            return Err(PubSubSubscribeError::DeadlineExceeded);
                        }
                        Err(err) => {
                            reporter_metrics()
                                .report_all_duration_failed_histogram
                                .observe(elapsed);
                            let err_str = err.to_string();
                            tidb_base::log_warn!(
                                "[top-sql] pubsub datasink failed to send data to subscriber",
                                "error" => err_str.as_str(),
                            );
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    // go: pubSubDataSink.doSend L1
    async fn do_send(&self, data: &ReportData) -> Result<(), String> {
        self.send_top_sql_records(&data.data_records).await?;
        self.send_sql_meta(&data.sql_metas).await?;
        self.send_plan_meta(&data.plan_metas).await
    }

    // go: pubSubDataSink.sendTopSQLRecords L1
    async fn send_top_sql_records(&self, records: &[tipb::TopSqlRecord]) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }
        let metrics = reporter_metrics();
        let mut guard = SendPhaseMetrics {
            start: Instant::now(),
            sent_count: 0,
            succeeded: false,
            count_hist: &metrics.topsql_report_record_counter_histogram,
            succ_hist: &metrics.report_record_duration_succ_histogram,
            failed_hist: &metrics.report_record_duration_failed_histogram,
        };
        for record in records {
            self.stream
                .send(PubSubMessage::Record(record.clone()))
                .await
                .map_err(|_| "subscriber stream closed".to_owned())?;
            guard.sent_count += 1;
        }
        guard.succeeded = true;
        Ok(())
    }

    // go: pubSubDataSink.sendSQLMeta L1
    async fn send_sql_meta(&self, sql_metas: &[SqlMetaItem]) -> Result<(), String> {
        if sql_metas.is_empty() {
            return Ok(());
        }
        let metrics = reporter_metrics();
        let mut guard = SendPhaseMetrics {
            start: Instant::now(),
            sent_count: 0,
            succeeded: false,
            count_hist: &metrics.topsql_report_sql_count_histogram,
            succ_hist: &metrics.report_sql_duration_succ_histogram,
            failed_hist: &metrics.report_sql_duration_failed_histogram,
        };
        for meta in sql_metas {
            self.stream
                .send(PubSubMessage::SqlMeta(meta.clone()))
                .await
                .map_err(|_| "subscriber stream closed".to_owned())?;
            guard.sent_count += 1;
        }
        guard.succeeded = true;
        Ok(())
    }

    // go: pubSubDataSink.sendPlanMeta L1
    async fn send_plan_meta(&self, plan_metas: &[tipb::PlanMeta]) -> Result<(), String> {
        if plan_metas.is_empty() {
            return Ok(());
        }
        let metrics = reporter_metrics();
        let mut guard = SendPhaseMetrics {
            start: Instant::now(),
            sent_count: 0,
            succeeded: false,
            count_hist: &metrics.topsql_report_plan_count_histogram,
            succ_hist: &metrics.report_plan_duration_succ_histogram,
            failed_hist: &metrics.report_plan_duration_failed_histogram,
        };
        for meta in plan_metas {
            self.stream
                .send(PubSubMessage::PlanMeta(meta.clone()))
                .await
                .map_err(|_| "subscriber stream closed".to_owned())?;
            guard.sent_count += 1;
        }
        guard.succeeded = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use parking_lot::Mutex;

    use super::*;

    /// Isolated `DataSinkRegisterer` that does not mutate process-global `topsql_state`.
    #[derive(Default)]
    struct TestRegisterer {
        sinks: Mutex<Vec<Arc<dyn DataSink>>>,
    }

    impl TestRegisterer {
        fn len(&self) -> usize {
            self.sinks.lock().len()
        }

        fn snapshot_sinks(&self) -> Vec<Arc<dyn DataSink>> {
            self.sinks.lock().clone()
        }
    }

    impl DataSinkRegisterer for TestRegisterer {
        fn register(&self, data_sink: Arc<dyn DataSink>) -> Result<(), String> {
            self.sinks.lock().push(data_sink);
            Ok(())
        }

        fn deregister(&self, data_sink: &Arc<dyn DataSink>) {
            let key = Arc::as_ptr(data_sink) as *const () as usize;
            self.sinks
                .lock()
                .retain(|s| Arc::as_ptr(s) as *const () as usize != key);
        }
    }

    fn sample_report_data() -> Arc<ReportData> {
        let mut rec = tipb::TopSqlRecord::new();
        rec.set_sql_digest(b"sql-1".to_vec());
        let sql_meta = SqlMetaItem {
            sql_digest: b"sql-1".to_vec(),
            normalized_sql: b"select ?".to_vec(),
            is_internal_sql: true,
            keyspace_name: Vec::new(),
        };
        let mut plan_meta = tipb::PlanMeta::new();
        plan_meta.set_plan_digest(b"plan-1".to_vec());
        plan_meta.set_normalized_plan("Point_Get".to_owned());
        Arc::new(ReportData {
            data_records: vec![rec],
            sql_metas: vec![sql_meta],
            plan_metas: vec![plan_meta],
        })
    }

    #[test]
    fn sql_meta_wire_encoding_matches_tipb_bit_for_bit() {
        let item = SqlMetaItem {
            sql_digest: b"digest-abc".to_vec(),
            normalized_sql: b"select * from t where a = ?".to_vec(),
            is_internal_sql: true,
            keyspace_name: Vec::new(),
        };
        let mut pb = tipb::SqlMeta::new();
        pb.set_sql_digest(item.sql_digest.clone());
        pb.set_normalized_sql(String::from_utf8(item.normalized_sql.clone()).unwrap());
        pb.set_is_internal_sql(item.is_internal_sql);

        assert_eq!(item.write_to_bytes(), pb.write_to_bytes().unwrap());

        let mut expected_sub = tipb::TopSqlSubResponse::new();
        expected_sub.set_sql_meta(pb);
        assert_eq!(
            item.write_sub_response_bytes(),
            expected_sub.write_to_bytes().unwrap()
        );
        assert_eq!(
            PubSubMessage::SqlMeta(item).write_to_bytes().unwrap(),
            expected_sub.write_to_bytes().unwrap()
        );
    }

    #[test]
    fn validate_collectors_accepts_empty_and_topsql_rejects_topru_only() {
        let empty = tipb::TopSqlSubRequest::new();
        assert!(TopSqlPubSubService::validate_collectors(&empty).is_ok());

        let mut topsql = tipb::TopSqlSubRequest::new();
        topsql
            .mut_collectors()
            .push(tipb::CollectorType::CollectorTypeTopsql);
        assert!(TopSqlPubSubService::validate_collectors(&topsql).is_ok());

        let mut unspecified = tipb::TopSqlSubRequest::new();
        unspecified
            .mut_collectors()
            .push(tipb::CollectorType::CollectorTypeUnspecified);
        assert!(TopSqlPubSubService::validate_collectors(&unspecified).is_ok());

        let mut both = tipb::TopSqlSubRequest::new();
        both.mut_collectors()
            .push(tipb::CollectorType::CollectorTypeTopru);
        both.mut_collectors()
            .push(tipb::CollectorType::CollectorTypeTopsql);
        assert!(TopSqlPubSubService::validate_collectors(&both).is_ok());

        let mut topru_only = tipb::TopSqlSubRequest::new();
        topru_only
            .mut_collectors()
            .push(tipb::CollectorType::CollectorTypeTopru);
        assert!(matches!(
            TopSqlPubSubService::validate_collectors(&topru_only),
            Err(PubSubSubscribeError::Unimplemented(_))
        ));
    }

    #[tokio::test]
    async fn pubsub_streams_in_go_order_and_deregisters_on_disconnect() {
        let reg = Arc::new(TestRegisterer::default());
        let service = new_top_sql_pub_sub_service(Arc::clone(&reg) as _);
        let (tx, mut rx) = mpsc::channel(8);
        let sub = service
            .start_subscription(&tipb::TopSqlSubRequest::new(), tx)
            .expect("subscribe");
        assert_eq!(reg.len(), 1);

        let task = tokio::spawn(sub.run());

        // Deliver one batch through the registered sink.
        let sinks = reg.snapshot_sinks();
        assert_eq!(sinks.len(), 1);
        sinks[0]
            .try_send(
                sample_report_data(),
                Instant::now() + Duration::from_secs(5),
            )
            .expect("try_send");

        // Must arrive in Go order: DataRecords -> SQLMetas -> PlanMetas, and decode cleanly.
        let m1 = rx.recv().await.expect("record");
        let r1 =
            protobuf::parse_from_bytes::<tipb::TopSqlSubResponse>(&m1.write_to_bytes().unwrap())
                .unwrap();
        assert!(r1.has_record());
        assert_eq!(r1.get_record().get_sql_digest(), b"sql-1");

        let m2 = rx.recv().await.expect("sql_meta");
        let r2 =
            protobuf::parse_from_bytes::<tipb::TopSqlSubResponse>(&m2.write_to_bytes().unwrap())
                .unwrap();
        assert!(r2.has_sql_meta());
        assert_eq!(r2.get_sql_meta().get_normalized_sql(), "select ?");
        assert!(r2.get_sql_meta().get_is_internal_sql());

        let m3 = rx.recv().await.expect("plan_meta");
        let r3 =
            protobuf::parse_from_bytes::<tipb::TopSqlSubResponse>(&m3.write_to_bytes().unwrap())
                .unwrap();
        assert!(r3.has_plan_meta());
        assert_eq!(r3.get_plan_meta().get_normalized_plan(), "Point_Get");

        // Disconnect client -> loop exits and RAII guard deregisters sink.
        drop(rx);
        let res = task.await.expect("join");
        assert!(matches!(res, Err(PubSubSubscribeError::Canceled(_))));
        assert_eq!(reg.len(), 0);
    }

    #[tokio::test]
    async fn pubsub_deadline_exceeded_exits_and_deregisters() {
        let reg = Arc::new(TestRegisterer::default());
        let service = new_top_sql_pub_sub_service(Arc::clone(&reg) as _);
        // Channel capacity 1; pre-fill it so send blocks until deadline expires.
        let (tx, _rx) = mpsc::channel(1);
        tx.send(PubSubMessage::Record(tipb::TopSqlRecord::new()))
            .await
            .unwrap();
        let sub = service
            .start_subscription(&tipb::TopSqlSubRequest::new(), tx)
            .expect("subscribe");
        assert_eq!(reg.len(), 1);
        let task = tokio::spawn(sub.run());

        let sinks = reg.snapshot_sinks();
        sinks[0]
            .try_send(
                sample_report_data(),
                Instant::now() + Duration::from_millis(50),
            )
            .expect("try_send");

        let res = task.await.expect("join");
        assert_eq!(res, Err(PubSubSubscribeError::DeadlineExceeded));
        assert_eq!(reg.len(), 0);
    }

    #[tokio::test]
    async fn pubsub_on_reporter_closing_terminates_and_deregisters() {
        let reg = Arc::new(TestRegisterer::default());
        let service = new_top_sql_pub_sub_service(Arc::clone(&reg) as _);
        let (tx, _rx) = mpsc::channel(4);
        let sub = service
            .start_subscription(&tipb::TopSqlSubRequest::new(), tx)
            .expect("subscribe");
        let task = tokio::spawn(sub.run());

        let sinks = reg.snapshot_sinks();
        sinks[0].on_reporter_closing();
        let res = task.await.expect("join");
        assert!(matches!(res, Err(PubSubSubscribeError::Canceled(_))));
        assert_eq!(reg.len(), 0);
    }
}
