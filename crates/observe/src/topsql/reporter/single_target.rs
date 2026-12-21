//! go-file: pkg/util/topsql/reporter/single_target.go
//!
//! Legacy push-mode `SingleTargetDataSink` reporting Top SQL batches to
//! `[top-sql] receiver-address` over plaintext HTTP/2 gRPC (`D14.3` Slice T-4b).
//!
//! Preserves Go v8.5.8 `go-bug-kept` quirks (spec §6.4):
//! - `single_target.go:199`: `do_send` bounds each send solely by `task.deadline` (40s)
//!   rather than cancelling with `ds.ctx`.
//! - `single_target.go:342-345`: `try_establish_connection` logs a WARN when closing an
//!   existing connection even when close succeeds cleanly.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use hyper::client::conn::http2;
use hyper::header::{CONTENT_TYPE, HeaderValue, TE};
use hyper::{Method, Request, StatusCode, Version};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;

use super::datasink::{DataSink, DataSinkRegisterer, ReportData, SqlMetaItem};
use super::metrics::reporter_metrics;

const DIAL_TIMEOUT: Duration = Duration::from_secs(5);
const GRPC_INITIAL_WINDOW_SIZE: u32 = 1 << 30;
const GRPC_INITIAL_CONN_WINDOW_SIZE: u32 = 1 << 30;
const BACKOFF_BASE_DELAY: Duration = Duration::from_millis(100);
const BACKOFF_MAX_DELAY: Duration = Duration::from_secs(3);

const REPORT_TOP_SQL_RECORDS_PATH: &str = "/tipb.TopSQLAgent/ReportTopSQLRecords";
const REPORT_SQL_META_PATH: &str = "/tipb.TopSQLAgent/ReportSQLMeta";
const REPORT_PLAN_META_PATH: &str = "/tipb.TopSQLAgent/ReportPlanMeta";

type AddrProvider = Arc<dyn Fn() -> String + Send + Sync>;

struct SendTask {
    data: Arc<ReportData>,
    deadline: Instant,
}

/// Streaming HTTP/2 request body driven by a bounded `mpsc::Receiver<Bytes>` so each
/// protobuf gRPC frame is streamed incrementally and dropping the sender sends END_STREAM.
struct GrpcStreamBody {
    rx: mpsc::Receiver<Bytes>,
}

impl Body for GrpcStreamBody {
    type Data = Bytes;
    type Error = Infallible;

    // glue: hyper::body::Body poll impl for streaming gRPC request frames
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[derive(Clone)]
struct H2GrpcConn {
    sender: http2::SendRequest<GrpcStreamBody>,
    authority: String,
    driver_handle: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

impl H2GrpcConn {
    // glue: returns whether the underlying HTTP/2 connection is closed
    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    // glue: aborts the HTTP/2 connection driver task on explicit close
    fn close(&self) {
        if let Some(handle) = self.driver_handle.lock().take() {
            handle.abort();
        }
    }
}

struct ConnState {
    cur_rpc_addr: String,
    conn: Option<H2GrpcConn>,
}

/// SingleTargetDataSink reports Top SQL batches to a configured gRPC receiver address
/// (`[top-sql] receiver-address`).
pub struct SingleTargetDataSink {
    registerer: Arc<dyn DataSinkRegisterer>,
    stop_tx: watch::Sender<bool>,
    send_task_tx: mpsc::Sender<SendTask>,
    worker_init: Mutex<Option<(mpsc::Receiver<SendTask>, watch::Receiver<bool>)>>,
    worker_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    registered: AtomicBool,
    conn_state: Mutex<ConnState>,
    addr_provider: AddrProvider,
    tick_interval_override: Mutex<Option<Duration>>,
}

/// NewSingleTargetDataSink creates a new [`SingleTargetDataSink`].
// go: NewSingleTargetDataSink L1
pub fn new_single_target_data_sink(
    registerer: Arc<dyn DataSinkRegisterer>,
) -> Arc<SingleTargetDataSink> {
    new_single_target_data_sink_with_provider(
        registerer,
        Arc::new(|| {
            tidb_base::config::get_global_config()
                .top_sql
                .receiver_address
                .clone()
        }),
    )
}

// glue: constructor allowing tests to inject a dynamic receiver-address provider
fn new_single_target_data_sink_with_provider(
    registerer: Arc<dyn DataSinkRegisterer>,
    addr_provider: AddrProvider,
) -> Arc<SingleTargetDataSink> {
    let (stop_tx, stop_rx) = watch::channel(false);
    let (send_task_tx, send_task_rx) = mpsc::channel(1);
    Arc::new(SingleTargetDataSink {
        registerer,
        stop_tx,
        send_task_tx,
        worker_init: Mutex::new(Some((send_task_rx, stop_rx))),
        worker_handle: Mutex::new(None),
        registered: AtomicBool::new(false),
        conn_state: Mutex::new(ConnState {
            cur_rpc_addr: String::new(),
            conn: None,
        }),
        addr_provider,
        tick_interval_override: Mutex::new(None),
    })
}

/// Encodes raw protobuf bytes into one uncompressed gRPC length-prefixed frame (`[0, be_u32(len), payload]`).
// glue: gRPC wire framing helper
fn encode_grpc_frame_bytes(payload: &[u8]) -> Result<Bytes, String> {
    let len = u32::try_from(payload.len())
        .map_err(|_| format!("gRPC frame exceeds u32::MAX ({})", payload.len()))?;
    let mut buf = BytesMut::with_capacity(5 + payload.len());
    buf.put_u8(0);
    buf.put_u32(len);
    buf.put_slice(payload);
    Ok(buf.freeze())
}

// glue: gRPC wire framing helper for protobuf::Message values
#[cfg(test)]
fn encode_grpc_frame<M: protobuf::Message>(msg: &M) -> Result<Bytes, String> {
    let payload = msg
        .write_to_bytes()
        .map_err(|e| format!("protobuf encode error: {e}"))?;
    encode_grpc_frame_bytes(&payload)
}

/// Validates HTTP status, trailers/headers `grpc-status`, and optional `EmptyResponse` body.
// glue: gRPC client response status verification
async fn finish_grpc_response(
    resp: hyper::Response<Incoming>,
    deadline: Instant,
) -> Result<(), String> {
    let status = resp.status();
    let header_grpc_status = resp
        .headers()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let header_grpc_msg = resp
        .headers()
        .get("grpc-message")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    let collected = tokio::time::timeout_at(
        tokio::time::Instant::from_std(deadline),
        resp.into_body().collect(),
    )
    .await
    .map_err(|_| "context deadline exceeded".to_owned())?
    .map_err(|e| format!("gRPC response read error: {e}"))?;

    let trailer_grpc_status = collected
        .trailers()
        .and_then(|t| t.get("grpc-status"))
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let trailer_grpc_msg = collected
        .trailers()
        .and_then(|t| t.get("grpc-message"))
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    if status != StatusCode::OK {
        return Err(format!("gRPC HTTP status {status}"));
    }

    let grpc_status = trailer_grpc_status.or(header_grpc_status);
    let grpc_msg = trailer_grpc_msg.or(header_grpc_msg).unwrap_or_default();
    match grpc_status.as_deref() {
        Some("0") => {}
        Some(code) => {
            return Err(format!("gRPC error status={code} message={grpc_msg}"));
        }
        None => {
            return Err("gRPC response missing grpc-status trailer".to_owned());
        }
    }

    let body = collected.to_bytes();
    if body.len() >= 5 {
        let compressed = body[0];
        if compressed != 0 {
            return Err(format!(
                "unsupported compressed gRPC response flag: {compressed}"
            ));
        }
        let msg_len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
        if body.len() < 5 + msg_len {
            return Err("truncated gRPC EmptyResponse frame".to_owned());
        }
        let _ = protobuf::parse_from_bytes::<tipb::EmptyResponse>(&body[5..5 + msg_len])
            .map_err(|e| format!("invalid EmptyResponse protobuf: {e}"))?;
    }
    Ok(())
}

/// Streams a batch of encoded items to a client-streaming gRPC method on `conn`.
///
/// Note: grpc-go derives a `grpc-timeout` HTTP/2 header from the context deadline, whereas this
/// client enforces `deadline` locally via `tokio::time::timeout_at` (`ng-monitoring` does not
/// require the `grpc-timeout` header).
// glue: shared client-streaming RPC helper for ReportTopSQLRecords / ReportSQLMeta / ReportPlanMeta
async fn send_client_stream<T>(
    conn: &H2GrpcConn,
    path: &str,
    items: &[T],
    encode_item: impl Fn(&T) -> Result<Vec<u8>, String>,
    deadline: Instant,
    sent_count: &mut usize,
) -> Result<(), String> {
    let mut sender = conn.sender.clone();
    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), sender.ready())
        .await
        .map_err(|_| "context deadline exceeded".to_owned())?
        .map_err(|e| format!("gRPC connection not ready: {e}"))?;

    let uri = format!("http://{}{}", conn.authority, path);
    let (body_tx, body_rx) = mpsc::channel(16);
    let req = Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(uri)
        .header(CONTENT_TYPE, HeaderValue::from_static("application/grpc"))
        .header(TE, HeaderValue::from_static("trailers"))
        .body(GrpcStreamBody { rx: body_rx })
        .map_err(|e| format!("failed to build gRPC request: {e}"))?;

    let resp_fut = sender.send_request(req);
    let send_body = async {
        for item in items {
            let payload = encode_item(item)?;
            let frame = encode_grpc_frame_bytes(&payload)?;
            tokio::time::timeout_at(
                tokio::time::Instant::from_std(deadline),
                body_tx.send(frame),
            )
            .await
            .map_err(|_| "context deadline exceeded".to_owned())?
            .map_err(|_| "gRPC request stream closed prematurely".to_owned())?;
            *sent_count += 1;
        }
        // Close request stream (END_STREAM) (Go stream.CloseAndRecv).
        drop(body_tx);
        Ok::<(), String>(())
    };
    let recv_resp = async {
        let resp = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), resp_fut)
            .await
            .map_err(|_| "context deadline exceeded".to_owned())?
            .map_err(|e| format!("gRPC send_request error: {e}"))?;
        finish_grpc_response(resp, deadline).await
    };

    let (send_res, recv_res) = tokio::join!(send_body, recv_resp);
    send_res?;
    recv_res
}

impl SingleTargetDataSink {
    /// Starts the background loop on the current Tokio runtime (`Handle::try_current`).
    /// Production callers should prefer [`Self::start_on`] with `ControlRuntime`.
    // go: SingleTargetDataSink.Start L2 (spawns async Tokio task instead of Go goroutine)
    pub fn start(self: &Arc<Self>) {
        match Handle::try_current() {
            Ok(handle) => self.start_on(&handle),
            Err(_) => {
                // log-skip: Rust-only warning when start() is invoked outside a Tokio runtime
                tidb_base::log_warn!(
                    "single target datasink start called without active tokio runtime; use start_on",
                    "category" => "top-sql",
                );
            }
        }
    }

    /// Starts the background loop on an explicit Tokio runtime handle (`ControlRuntime`).
    // glue: ControlRuntime handle injection for SingleTargetDataSink
    pub fn start_on(self: &Arc<Self>, handle: &Handle) {
        let Some((send_task_rx, stop_rx)) = self.worker_init.lock().take() else {
            return;
        };
        let addr = (self.addr_provider)();
        if !addr.is_empty() {
            self.conn_state.lock().cur_rpc_addr = addr;
            let ds: Arc<dyn DataSink> = Arc::clone(self) as _;
            match self.registerer.register(ds) {
                Ok(()) => self.registered.store(true, Ordering::SeqCst),
                Err(err) => {
                    tidb_base::log_warn!(
                        "failed to register single target datasink",
                        "error" => err.as_str(),
                    );
                }
            }
        }

        let this = Arc::clone(self);
        let join = handle.spawn(async move {
            this.recover_run(send_task_rx, stop_rx).await;
        });
        *self.worker_handle.lock() = Some(join);
    }

    // go: SingleTargetDataSink.recoverRun L1
    async fn recover_run(
        self: Arc<Self>,
        mut send_task_rx: mpsc::Receiver<SendTask>,
        mut stop_rx: watch::Receiver<bool>,
    ) {
        loop {
            match tidb_base::panic_guard::catch_unwind_future(
                self.run(&mut send_task_rx, &mut stop_rx),
            )
            .await
            {
                Ok(true) => continue,
                Ok(false) => break,
                Err((payload, bt)) => {
                    let r = tidb_base::panic_guard::panic_payload_message(payload.as_ref());
                    let stack = bt
                        .unwrap_or_else(|| std::backtrace::Backtrace::force_capture().to_string());
                    tidb_base::log_error!(
                        "panic in SingleTargetDataSink, rerun",
                        "r" => r.as_str(),
                        "stack trace" => stack.as_str(),
                    );
                    if *stop_rx.borrow() {
                        break;
                    }
                    continue;
                }
            }
        }
        let conn = self.conn_state.lock().conn.take();
        if let Some(c) = conn {
            c.close();
        }
    }

    // go: SingleTargetDataSink.run L2 (async tokio::select! loop instead of Go select/recover)
    async fn run(
        self: &Arc<Self>,
        send_task_rx: &mut mpsc::Receiver<SendTask>,
        stop_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        let tick_dur = self
            .tick_interval_override
            .lock()
            .unwrap_or(Duration::from_secs(1));
        let mut ticker = tokio::time::interval(tick_dur);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticker.tick().await;

        loop {
            let target_rpc_addr = tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        return false;
                    }
                    continue;
                }
                maybe_task = send_task_rx.recv() => {
                    let Some(task) = maybe_task else {
                        return false;
                    };
                    let addr = (self.addr_provider)();
                    self.do_send(&addr, task).await;
                    addr
                }
                _ = ticker.tick() => {
                    (self.addr_provider)()
                }
            };

            if self.try_switch_registration(&target_rpc_addr).is_err() {
                return false;
            }
        }
    }

    // go: SingleTargetDataSink.trySwitchRegistration L1
    fn try_switch_registration(self: &Arc<Self>, addr: &str) -> Result<(), String> {
        if addr.is_empty() && self.registered.load(Ordering::SeqCst) {
            let ds: Arc<dyn DataSink> = Arc::clone(self) as _;
            self.registerer.deregister(&ds);
            self.registered.store(false, Ordering::SeqCst);
            return Ok(());
        }

        if !addr.is_empty() && !self.registered.load(Ordering::SeqCst) {
            let ds: Arc<dyn DataSink> = Arc::clone(self) as _;
            if let Err(err) = self.registerer.register(ds) {
                tidb_base::log_warn!(
                    "failed to register the single target datasink",
                    "error" => err.as_str(),
                );
                return Err(err);
            }
            self.registered.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Closes the data sink, cancelling the background loop and deregistering if active.
    // go: SingleTargetDataSink.Close L1
    pub fn close(self: &Arc<Self>) {
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.worker_handle.lock().take() {
            handle.abort();
        }
        if let Some(conn) = self.conn_state.lock().conn.take() {
            conn.close();
        }
        if self.registered.swap(false, Ordering::SeqCst) {
            let ds: Arc<dyn DataSink> = Arc::clone(self) as _;
            self.registerer.deregister(&ds);
        }
    }

    /// Async counterpart to [`Self::close`] awaiting full background loop shutdown.
    // glue: async shutdown helper for ControlRuntime callers
    pub async fn close_async(self: &Arc<Self>) {
        let _ = self.stop_tx.send(true);
        let handle = self.worker_handle.lock().take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        if let Some(conn) = self.conn_state.lock().conn.take() {
            conn.close();
        }
        if self.registered.swap(false, Ordering::SeqCst) {
            let ds: Arc<dyn DataSink> = Arc::clone(self) as _;
            self.registerer.deregister(&ds);
        }
    }

    // go: SingleTargetDataSink.doSend L1
    async fn do_send(&self, addr: &str, task: SendTask) {
        if addr.is_empty() {
            return;
        }

        let start = Instant::now();
        // go-bug-kept (single_target.go:199, spec §6.4): Go bounds doSend solely by
        // `context.WithDeadline(context.Background(), task.deadline)` rather than `ds.ctx`.
        let conn = match self.try_establish_connection(addr, task.deadline).await {
            Ok(c) => c,
            Err(err) => {
                tidb_base::log_warn!(
                    "single target data sink failed to send data to receiver",
                    "category" => "top-sql",
                    "error" => err.as_str(),
                );
                reporter_metrics()
                    .report_all_duration_failed_histogram
                    .observe(start.elapsed().as_secs_f64());
                return;
            }
        };

        let (r_sql, r_plan, r_rec) = tokio::join!(
            self.send_batch_sql_meta(&conn, &task.data.sql_metas, task.deadline),
            self.send_batch_plan_meta(&conn, &task.data.plan_metas, task.deadline),
            self.send_batch_top_sql_record(&conn, &task.data.data_records, task.deadline),
        );

        let first_err = r_sql.err().or_else(|| r_plan.err()).or_else(|| r_rec.err());
        let elapsed = start.elapsed().as_secs_f64();
        if let Some(err) = first_err {
            tidb_base::log_warn!(
                "single target data sink failed to send data to receiver",
                "category" => "top-sql",
                "error" => err.as_str(),
            );
            reporter_metrics()
                .report_all_duration_failed_histogram
                .observe(elapsed);
        } else {
            reporter_metrics()
                .report_all_duration_succ_histogram
                .observe(elapsed);
        }
    }

    // go: SingleTargetDataSink.sendBatchTopSQLRecord L2 (hyper HTTP/2 client stream instead of grpc-go)
    async fn send_batch_top_sql_record(
        &self,
        conn: &H2GrpcConn,
        records: &[tipb::TopSqlRecord],
        deadline: Instant,
    ) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let mut sent_count = 0usize;
        let res = send_client_stream(
            conn,
            REPORT_TOP_SQL_RECORDS_PATH,
            records,
            |r| {
                protobuf::Message::write_to_bytes(r)
                    .map_err(|e| format!("protobuf encode error: {e}"))
            },
            deadline,
            &mut sent_count,
        )
        .await;
        let metrics = reporter_metrics();
        metrics
            .topsql_report_record_counter_histogram
            .observe(sent_count as f64);
        let elapsed = start.elapsed().as_secs_f64();
        if res.is_err() {
            metrics
                .report_record_duration_failed_histogram
                .observe(elapsed);
        } else {
            metrics
                .report_record_duration_succ_histogram
                .observe(elapsed);
        }
        res
    }

    // go: SingleTargetDataSink.sendBatchSQLMeta L2 (hyper HTTP/2 client stream instead of grpc-go)
    async fn send_batch_sql_meta(
        &self,
        conn: &H2GrpcConn,
        sql_metas: &[SqlMetaItem],
        deadline: Instant,
    ) -> Result<(), String> {
        if sql_metas.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let mut sent_count = 0usize;
        let res = send_client_stream(
            conn,
            REPORT_SQL_META_PATH,
            sql_metas,
            |m| Ok(m.write_to_bytes()),
            deadline,
            &mut sent_count,
        )
        .await;
        let metrics = reporter_metrics();
        metrics
            .topsql_report_sql_count_histogram
            .observe(sent_count as f64);
        let elapsed = start.elapsed().as_secs_f64();
        if res.is_err() {
            metrics
                .report_sql_duration_failed_histogram
                .observe(elapsed);
        } else {
            metrics.report_sql_duration_succ_histogram.observe(elapsed);
        }
        res
    }

    // go: SingleTargetDataSink.sendBatchPlanMeta L2 (hyper HTTP/2 client stream instead of grpc-go)
    async fn send_batch_plan_meta(
        &self,
        conn: &H2GrpcConn,
        plan_metas: &[tipb::PlanMeta],
        deadline: Instant,
    ) -> Result<(), String> {
        if plan_metas.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let mut sent_count = 0usize;
        let res = send_client_stream(
            conn,
            REPORT_PLAN_META_PATH,
            plan_metas,
            |p| {
                protobuf::Message::write_to_bytes(p)
                    .map_err(|e| format!("protobuf encode error: {e}"))
            },
            deadline,
            &mut sent_count,
        )
        .await;
        let metrics = reporter_metrics();
        metrics
            .topsql_report_plan_count_histogram
            .observe(sent_count as f64);
        let elapsed = start.elapsed().as_secs_f64();
        if res.is_err() {
            metrics
                .report_plan_duration_failed_histogram
                .observe(elapsed);
        } else {
            metrics.report_plan_duration_succ_histogram.observe(elapsed);
        }
        res
    }

    // go: SingleTargetDataSink.tryEstablishConnection L1
    async fn try_establish_connection(
        &self,
        target_rpc_addr: &str,
        deadline: Instant,
    ) -> Result<H2GrpcConn, String> {
        let (old_conn, addr_changed) = {
            let mut state = self.conn_state.lock();
            let addr_changed = state.cur_rpc_addr != target_rpc_addr;
            if !addr_changed
                && let Some(conn) = state.conn.as_ref()
                && !conn.is_closed()
            {
                return Ok(conn.clone());
            }
            (state.conn.take(), addr_changed)
        };

        if let Some(old) = old_conn {
            let was_closed = old.is_closed();
            old.close();
            if addr_changed || !was_closed {
                // go-bug-kept (single_target.go:342-345, spec §6.4): Go logs WARN even when
                // `conn.Close()` returns nil when switching receiver addresses / closing a live
                // connection. Skip this WARN when silently replacing an already-closed connection
                // on the same address (where grpc-go reconnects internally without `conn.Close()`).
                tidb_base::log_warn!(
                    "grpc dataSink close connection failed",
                    "category" => "top-sql",
                    "error" => "<nil>",
                );
            }
        }

        let conn = self.dial(target_rpc_addr, deadline).await?;
        let mut state = self.conn_state.lock();
        state.cur_rpc_addr = target_rpc_addr.to_owned();
        state.conn = Some(conn.clone());
        Ok(conn)
    }

    // go: SingleTargetDataSink.dial L2 (hyper HTTP/2 cleartext dial with exponential backoff matching Go grpc.DialContext)
    async fn dial(&self, target_rpc_addr: &str, deadline: Instant) -> Result<H2GrpcConn, String> {
        let dial_deadline = Instant::now()
            .checked_add(DIAL_TIMEOUT)
            .map_or(deadline, |d| d.min(deadline));
        let mut delay = BACKOFF_BASE_DELAY;
        let mut last_err = String::new();

        loop {
            let now = Instant::now();
            if now >= dial_deadline {
                return Err(if last_err.is_empty() {
                    "context deadline exceeded".to_owned()
                } else {
                    last_err
                });
            }
            let attempt =
                tokio::time::timeout_at(tokio::time::Instant::from_std(dial_deadline), async {
                    let stream = TcpStream::connect(target_rpc_addr)
                        .await
                        .map_err(|e| format!("tcp connect {target_rpc_addr} failed: {e}"))?;
                    let _ = stream.set_nodelay(true);
                    let io = TokioIo::new(stream);
                    let mut builder = http2::Builder::new(TokioExecutor::new());
                    builder
                        .initial_stream_window_size(GRPC_INITIAL_WINDOW_SIZE)
                        .initial_connection_window_size(GRPC_INITIAL_CONN_WINDOW_SIZE);
                    let (sender, conn) = builder
                        .handshake(io)
                        .await
                        .map_err(|e| format!("http2 handshake {target_rpc_addr} failed: {e}"))?;
                    let driver = tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    Ok::<H2GrpcConn, String>(H2GrpcConn {
                        sender,
                        authority: target_rpc_addr.to_owned(),
                        driver_handle: Arc::new(Mutex::new(Some(driver))),
                    })
                })
                .await;

            match attempt {
                Ok(Ok(conn)) => return Ok(conn),
                Ok(Err(err)) => {
                    last_err = err;
                }
                Err(_) => {
                    return Err(if last_err.is_empty() {
                        "context deadline exceeded".to_owned()
                    } else {
                        last_err
                    });
                }
            }

            let remaining = dial_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(last_err);
            }
            tokio::time::sleep(delay.min(remaining)).await;
            let next_ms = ((delay.as_secs_f64() * 1.6) * 1000.0) as u64;
            delay = Duration::from_millis(next_ms).min(BACKOFF_MAX_DELAY);
        }
    }
}

impl DataSink for SingleTargetDataSink {
    // go: SingleTargetDataSink.TrySend L1
    fn try_send(&self, data: Arc<ReportData>, deadline: Instant) -> Result<(), String> {
        if *self.stop_tx.borrow() {
            return Err("context canceled".to_owned());
        }
        match self.send_task_tx.try_send(SendTask { data, deadline }) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err("context canceled".to_owned()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                reporter_metrics().ignore_report_channel_full_counter.inc();
                Err("the channel of single target dataSink is full".to_owned())
            }
        }
    }

    // go: SingleTargetDataSink.OnReporterClosing L1
    fn on_reporter_closing(&self) {
        let _ = self.stop_tx.send(true);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicUsize;

    use http_body_util::Full;
    use hyper::Response;
    use hyper::server::conn::http2 as h2_server;
    use hyper::service::service_fn;
    use tokio::net::TcpListener;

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

    struct MockAgentState {
        records: Mutex<Vec<tipb::TopSqlRecord>>,
        sql_metas: Mutex<Vec<tipb::SqlMeta>>,
        raw_sql_meta_frames: Mutex<Vec<Vec<u8>>>,
        plan_metas: Mutex<Vec<tipb::PlanMeta>>,
        status_override: Mutex<HashMap<String, (&'static str, &'static str)>>,
        call_count: AtomicUsize,
    }

    fn decode_grpc_frames(mut buf: &[u8]) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        while buf.len() >= 5 {
            assert_eq!(buf[0], 0);
            let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
            assert!(buf.len() >= 5 + len);
            frames.push(buf[5..5 + len].to_vec());
            buf = &buf[5 + len..];
        }
        frames
    }

    async fn spawn_mock_agent() -> (SocketAddr, Arc<MockAgentState>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(MockAgentState {
            records: Mutex::new(Vec::new()),
            sql_metas: Mutex::new(Vec::new()),
            raw_sql_meta_frames: Mutex::new(Vec::new()),
            plan_metas: Mutex::new(Vec::new()),
            status_override: Mutex::new(HashMap::new()),
            call_count: AtomicUsize::new(0),
        });
        let st = Arc::clone(&state);
        let handle = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let st_conn = Arc::clone(&st);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let st_req = Arc::clone(&st_conn);
                        async move {
                            let path = req.uri().path().to_owned();
                            let bytes = req.into_body().collect().await.unwrap().to_bytes();
                            let frames = decode_grpc_frames(&bytes);
                            st_req.call_count.fetch_add(1, Ordering::SeqCst);

                            if let Some((code, msg)) =
                                st_req.status_override.lock().get(&path).copied()
                            {
                                let resp = Response::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/grpc")
                                    .header("grpc-status", code)
                                    .header("grpc-message", msg)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap();
                                return Ok::<_, Infallible>(resp);
                            }

                            match path.as_str() {
                                REPORT_TOP_SQL_RECORDS_PATH => {
                                    let mut guard = st_req.records.lock();
                                    for f in frames {
                                        guard.push(
                                            protobuf::parse_from_bytes::<tipb::TopSqlRecord>(&f)
                                                .unwrap(),
                                        );
                                    }
                                }
                                REPORT_SQL_META_PATH => {
                                    let mut raw_guard = st_req.raw_sql_meta_frames.lock();
                                    let mut guard = st_req.sql_metas.lock();
                                    for f in frames {
                                        if let Ok(parsed) =
                                            protobuf::parse_from_bytes::<tipb::SqlMeta>(&f)
                                        {
                                            guard.push(parsed);
                                        }
                                        raw_guard.push(f);
                                    }
                                }
                                REPORT_PLAN_META_PATH => {
                                    let mut guard = st_req.plan_metas.lock();
                                    for f in frames {
                                        guard.push(
                                            protobuf::parse_from_bytes::<tipb::PlanMeta>(&f)
                                                .unwrap(),
                                        );
                                    }
                                }
                                other => panic!("unexpected path: {other}"),
                            }

                            let empty_frame =
                                encode_grpc_frame(&tipb::EmptyResponse::new()).unwrap();
                            let resp = Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/grpc")
                                .header("grpc-status", "0")
                                .body(Full::new(empty_frame))
                                .unwrap();
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = h2_server::Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        (addr, state, handle)
    }

    fn make_batch(tag: &str) -> Arc<ReportData> {
        let mut rec = tipb::TopSqlRecord::new();
        rec.set_sql_digest(format!("sql-{tag}").into_bytes());
        let sql = SqlMetaItem {
            sql_digest: format!("sql-{tag}").into_bytes(),
            normalized_sql: format!("select {tag}").into_bytes(),
            is_internal_sql: false,
            keyspace_name: Vec::new(),
        };
        let mut plan = tipb::PlanMeta::new();
        plan.set_plan_digest(format!("plan-{tag}").into_bytes());
        plan.set_normalized_plan(format!("Plan_{tag}"));
        Arc::new(ReportData {
            data_records: vec![rec],
            sql_metas: vec![sql],
            plan_metas: vec![plan],
        })
    }

    #[tokio::test]
    async fn single_target_reports_all_three_streams_and_switches_a_to_b() {
        let (addr_a, state_a, srv_a) = spawn_mock_agent().await;
        let (addr_b, state_b, srv_b) = spawn_mock_agent().await;

        let reg = Arc::new(TestRegisterer::default());
        let current_addr = Arc::new(Mutex::new(addr_a.to_string()));
        let provider_addr = Arc::clone(&current_addr);
        let sink = new_single_target_data_sink_with_provider(
            Arc::clone(&reg) as _,
            Arc::new(move || provider_addr.lock().clone()),
        );
        *sink.tick_interval_override.lock() = Some(Duration::from_millis(20));
        sink.start();
        assert_eq!(reg.len(), 1);

        // Send batch 1 to receiver A.
        sink.try_send(make_batch("A"), Instant::now() + Duration::from_secs(5))
            .unwrap();
        for _ in 0..100 {
            if state_a.call_count.load(Ordering::SeqCst) >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(state_a.records.lock().len(), 1);
        assert_eq!(state_a.sql_metas.lock().len(), 1);
        assert_eq!(state_a.plan_metas.lock().len(), 1);
        assert_eq!(state_a.sql_metas.lock()[0].get_normalized_sql(), "select A");

        // Switch receiver address A -> B (both non-empty) and send batch 2.
        *current_addr.lock() = addr_b.to_string();
        sink.try_send(make_batch("B"), Instant::now() + Duration::from_secs(5))
            .unwrap();
        for _ in 0..100 {
            if state_b.call_count.load(Ordering::SeqCst) >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(state_b.records.lock().len(), 1);
        assert_eq!(state_b.sql_metas.lock().len(), 1);
        assert_eq!(state_b.plan_metas.lock().len(), 1);
        assert_eq!(state_b.sql_metas.lock()[0].get_normalized_sql(), "select B");

        // Switch receiver address B -> "" -> auto-deregisters on ticker.
        *current_addr.lock() = String::new();
        for _ in 0..100 {
            if reg.len() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(reg.len(), 0);

        sink.close_async().await;
        srv_a.abort();
        srv_b.abort();
    }

    #[tokio::test]
    async fn single_target_handles_non_zero_grpc_status_without_crashing() {
        let (addr, state, srv) = spawn_mock_agent().await;
        state
            .status_override
            .lock()
            .insert(REPORT_SQL_META_PATH.to_owned(), ("14", "unavailable"));

        let reg = Arc::new(TestRegisterer::default());
        let sink = new_single_target_data_sink_with_provider(
            Arc::clone(&reg) as _,
            Arc::new(move || addr.to_string()),
        );
        sink.start();

        let conn = sink
            .try_establish_connection(&addr.to_string(), Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        let batch = make_batch("err");
        let err = sink
            .send_batch_sql_meta(
                &conn,
                &batch.sql_metas,
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .expect_err("non-zero grpc-status must error");
        assert!(err.contains("status=14"), "unexpected error: {err}");

        sink.close_async().await;
        assert_eq!(reg.len(), 0);
        srv.abort();
    }

    #[tokio::test]
    async fn single_target_sends_split_utf8_sql_meta_raw_wire_bytes_intact() {
        let (addr, state, srv) = spawn_mock_agent().await;

        let reg = Arc::new(TestRegisterer::default());
        let sink = new_single_target_data_sink_with_provider(
            Arc::clone(&reg) as _,
            Arc::new(move || addr.to_string()),
        );
        sink.start();

        let conn = sink
            .try_establish_connection(&addr.to_string(), Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();

        // Construct a 4096-byte raw slice ending on a split 3-byte UTF-8 sequence (matches Go
        // `normalizedSQL[:4096]`), verifying `send_batch_sql_meta` streams `SqlMetaItem` raw wire
        // bytes directly without going through UTF-8-validating `tipb::SqlMeta`.
        let mut raw_sql = vec![b'a'; 4095];
        raw_sql.push("中".as_bytes()[0]);
        assert_eq!(raw_sql.len(), 4096);
        assert!(std::str::from_utf8(&raw_sql).is_err());

        let item = SqlMetaItem {
            sql_digest: b"split-utf8-digest".to_vec(),
            normalized_sql: raw_sql,
            is_internal_sql: true,
            keyspace_name: b"ks1".to_vec(),
        };
        let expected_wire = item.write_to_bytes();

        sink.send_batch_sql_meta(&conn, &[item], Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();

        let received = state.raw_sql_meta_frames.lock().clone();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0], expected_wire);

        sink.close_async().await;
        assert_eq!(reg.len(), 0);
        srv.abort();
    }

    #[test]
    fn single_target_recovers_from_panic_and_continues_reporting() {
        let _topsql_lock = crate::TOPSQL_STATE_TEST_LOCK.lock();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (addr, state, srv) = spawn_mock_agent().await;
            let reg = Arc::new(TestRegisterer::default());
            let addr_str = addr.to_string();
            let calls = Arc::new(AtomicUsize::new(0));
            let calls_for_provider = Arc::clone(&calls);

            // First call during `start_on` returns the address cleanly; the next call (inside
            // `run()` when processing the first send task) injects a panic; all subsequent calls
            // return `addr_str` so the restarted loop delivers the next report batch.
            let sink = new_single_target_data_sink_with_provider(
                Arc::clone(&reg) as _,
                Arc::new(move || {
                    let n = calls_for_provider.fetch_add(1, Ordering::SeqCst);
                    if n == 1 {
                        panic!("injected single-target panic");
                    }
                    addr_str.clone()
                }),
            );
            *sink.tick_interval_override.lock() = Some(Duration::from_secs(60));

            let panics_before = tidb_metrics::panic_total("top-sql");
            sink.start();
            assert_eq!(reg.len(), 1);

            // Batch 1 triggers the injected panic inside `run()`; `recover_run()` catches it,
            // logs ERROR without incrementing `tidb_server_panic_total` (matching Go
            // `single_target.go:102-110`), and restarts `run()`.
            let mut r1 = tipb::TopSqlRecord::new();
            r1.set_sql_digest(b"panic-trigger".to_vec());
            sink.try_send(
                Arc::new(ReportData {
                    data_records: vec![r1],
                    sql_metas: Vec::new(),
                    plan_metas: Vec::new(),
                }),
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();

            let deadline = Instant::now() + Duration::from_secs(3);
            while calls.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                calls.load(Ordering::SeqCst) >= 2,
                "Batch 1 must have reached addr_provider and triggered the injected panic"
            );

            // Batch 2 must still be delivered by the restarted loop, and `SingleTargetDataSink`
            // must not touch `tidb_server_panic_total{type="top-sql"}`.
            let mut r2 = tipb::TopSqlRecord::new();
            r2.set_sql_digest(b"after-panic-recovered".to_vec());
            sink.try_send(
                Arc::new(ReportData {
                    data_records: vec![r2],
                    sql_metas: Vec::new(),
                    plan_metas: Vec::new(),
                }),
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();

            let deadline = Instant::now() + Duration::from_secs(5);
            while state.records.lock().is_empty() && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let recs = state.records.lock().clone();
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].get_sql_digest(), b"after-panic-recovered");
            assert_eq!(
                tidb_metrics::panic_total("top-sql"),
                panics_before,
                "SingleTargetDataSink panic must not increment tidb_server_panic_total (Go single_target.go:102-110)"
            );

            sink.close_async().await;
            assert_eq!(reg.len(), 0);
            srv.abort();
        });
    }

    #[tokio::test]
    async fn single_target_channel_full_drops_and_increments_metric() {
        let reg = Arc::new(TestRegisterer::default());
        // Do not call `start()` so the 1-slot `send_task_tx` channel stays undrained.
        let sink = new_single_target_data_sink_with_provider(
            Arc::clone(&reg) as _,
            Arc::new(|| "127.0.0.1:0".to_owned()),
        );
        let data = Arc::new(ReportData {
            data_records: Vec::new(),
            sql_metas: Vec::new(),
            plan_metas: Vec::new(),
        });
        let deadline = Instant::now() + Duration::from_secs(5);

        let before = reporter_metrics().ignore_report_channel_full_counter.get();
        assert!(sink.try_send(Arc::clone(&data), deadline).is_ok());

        let err = sink
            .try_send(data, deadline)
            .expect_err("second send into full 1-slot channel must fail");
        assert_eq!(err, "the channel of single target dataSink is full");
        assert!(
            reporter_metrics().ignore_report_channel_full_counter.get() > before,
            "ignore_report_channel_full_counter must increment on channel-full drop"
        );
    }

    #[tokio::test]
    async fn single_target_dial_timeout_returns_error_on_unreachable_address() {
        // Reserve an ephemeral localhost port and drop the listener immediately so connects fail.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = listener.local_addr().unwrap().to_string();
        drop(listener);

        let reg = Arc::new(TestRegisterer::default());
        let sink = new_single_target_data_sink_with_provider(
            Arc::clone(&reg) as _,
            Arc::new(move || closed_addr.clone()),
        );

        let start = Instant::now();
        let err = sink
            .dial(&(sink.addr_provider)(), start + Duration::from_millis(120))
            .await
            .err()
            .expect("dialing a closed port past deadline must fail");
        assert!(
            !err.is_empty(),
            "dial error message should describe connection refusal or deadline"
        );
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "dial should respect the short deadline instead of waiting DIAL_TIMEOUT"
        );
    }
}
