//! The values of Go's `context.Context` that `pkg/kv` reads (mapping rule M-GOCTX).
//!
//! Go threads a `context.Context` through every KV call; `pkg/kv` reads the request
//! source (`util.RequestSourceKey`, set by `util.WithInternalSourceType`) and carries an
//! optional [`KillCancel`] handle so async RPC and backoff futures are dropped immediately
//! when killed (N3 3.1 item 6, §3.3). [`Context`] is cheap to clone, as Go's derived
//! contexts are cheap to create.

use std::fmt;
use std::sync::Arc;

use tidb_execdetails::clientgo::{AtomicExecDetails, AtomicRUDetails};
use tidb_execdetails::tracing::util::SpanHandle;
use tidb_runtime::KillCancel;

use crate::option::KvExecCounterHook;

/// RequestSource contains the source label of the request, used for tracking resource
/// consuming.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestSource {
    pub request_source_internal: bool,
    pub request_source_type: String,
    /// ExplicitRequestSourceType is a type that is set from the session variable and may
    /// specified by the client or users. It is a complement to the RequestSourceType and
    /// provides additional information about how a request was initiated.
    pub explicit_request_source_type: String,
}

/// TraceInfo carried on [`Context`] (Go `tracing.TraceInfo`, `M-GOCTX`), injected into outbound
/// TiKV `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` (mirroring
/// `pkg/store/driver/tikv_driver.go:416-446` `injectTraceClient`).
// glue: Go tracing.TraceInfo carrier on tidb-kv Context (M-GOCTX, #1454)
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceInfo {
    pub connection_id: u64,
    pub session_alias: String,
}

/// The values of a Go `context.Context` that the KV layer reads.
#[derive(Clone, Default)]
pub struct Context {
    /// `ctx.Value(util.RequestSourceKey)`.
    request_source: Option<RequestSource>,
    /// Session-level cancellation wakeup bound to `SqlKiller.signal`.
    kill_cancel: Option<KillCancel>,
    /// `ctx.Value(oracles.ValidateReadTSForTidbSnapshot{}) != nil`.
    validate_read_ts_for_tidb_snapshot: bool,
    /// `ctx.Value(util.ExecDetailsKey)`.
    exec_details: Option<Arc<AtomicExecDetails>>,
    /// `ctx.Value(util.RUDetailsCtxKey)`.
    ru_details: Option<Arc<AtomicRUDetails>>,
    /// `interceptor.WithRPCInterceptor(ctx, ...)` (Top SQL `KvExecCounter`).
    rpc_interceptor: Option<Arc<dyn KvExecCounterHook>>,
    /// Active `TRACE` span handle (`opentracing.ContextWithSpan`, D14.3).
    trace_span: Option<SpanHandle>,
    /// `tracing.ContextWithTraceInfo(ctx, &tracing.TraceInfo{...})` (`#1454`).
    trace_info: Option<TraceInfo>,
}

impl fmt::Debug for Context {
    // glue: Debug for Context holding trait object rpc_interceptor
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("request_source", &self.request_source)
            .field("kill_cancel", &self.kill_cancel)
            .field(
                "validate_read_ts_for_tidb_snapshot",
                &self.validate_read_ts_for_tidb_snapshot,
            )
            .field("exec_details", &self.exec_details)
            .field("ru_details", &self.ru_details)
            .field("has_rpc_interceptor", &self.rpc_interceptor.is_some())
            .field("has_trace_span", &self.trace_span.is_some())
            .field("trace_info", &self.trace_info)
            .finish()
    }
}

impl Context {
    /// `context.Background()`.
    // glue: Go context.Background (M-GOCTX)
    pub fn background() -> Context {
        Context::default()
    }

    /// `context.WithValue(ctx, util.RequestSourceKey, source)`.
    // glue: Go context.WithValue for RequestSourceKey (M-GOCTX)
    pub fn with_request_source(&self, source: RequestSource) -> Context {
        let mut next = self.clone();
        next.request_source = Some(source);
        next
    }

    /// Attaches a session-level [`KillCancel`] handle (Go `context.WithCancel`, M-GOCTX).
    // glue: N3 §3.3 session cancellation propagation into tidb-kv
    pub fn with_kill_cancel(&self, cancel: KillCancel) -> Context {
        let mut next = self.clone();
        next.kill_cancel = Some(cancel);
        next
    }

    /// `context.WithValue(ctx, oracles.ValidateReadTSForTidbSnapshot{}, struct{}{})`
    /// (M-GOCTX).
    // go-dep: github.com/tikv/client-go/v2/oracle/oracles.ValidateReadTSForTidbSnapshot L1 [M-GOCTX]
    pub fn with_validate_read_ts_for_tidb_snapshot(&self, enabled: bool) -> Context {
        let mut next = self.clone();
        next.validate_read_ts_for_tidb_snapshot = enabled;
        next
    }

    /// `context.WithValue(ctx, util.ExecDetailsKey, details)` (M-GOCTX).
    // glue: Go context.WithValue for util.ExecDetailsKey (M-GOCTX)
    pub fn with_exec_details(&self, details: Arc<AtomicExecDetails>) -> Context {
        let mut next = self.clone();
        next.exec_details = Some(details);
        next
    }

    /// `context.WithValue(ctx, util.RUDetailsCtxKey, details)` (M-GOCTX).
    // glue: Go context.WithValue for util.RUDetailsCtxKey (M-GOCTX)
    pub fn with_ru_details(&self, details: Arc<AtomicRUDetails>) -> Context {
        let mut next = self.clone();
        next.ru_details = Some(details);
        next
    }

    /// `interceptor.WithRPCInterceptor(ctx, hook)` (M-GOCTX).
    // glue: Go interceptor.WithRPCInterceptor for Top SQL KvExecCounter (M-GOCTX)
    pub fn with_rpc_interceptor(&self, interceptor: Option<Arc<dyn KvExecCounterHook>>) -> Context {
        let mut next = self.clone();
        next.rpc_interceptor = interceptor;
        next
    }

    /// `opentracing.ContextWithSpan(ctx, span)` (M-GOCTX, D14.3).
    // glue: Go opentracing.ContextWithSpan for TRACE propagation into tidb-kv (M-GOCTX)
    pub fn with_trace_span(&self, span: Option<SpanHandle>) -> Context {
        let mut next = self.clone();
        next.trace_span = span;
        next
    }

    /// `tracing.ContextWithTraceInfo(ctx, info)` (`M-GOCTX`, `#1454`).
    // glue: Go tracing.ContextWithTraceInfo for TiKV SourceStmt propagation into tidb-kv (M-GOCTX)
    pub fn with_trace_info(&self, info: Option<TraceInfo>) -> Context {
        let mut next = self.clone();
        next.trace_info = info;
        next
    }

    /// `ctx.Value(util.RequestSourceKey)`.
    // glue: Go ctx.Value(RequestSourceKey) (M-GOCTX)
    pub fn request_source(&self) -> Option<&RequestSource> {
        self.request_source.as_ref()
    }

    /// Session-level [`KillCancel`] handle if attached.
    // glue: N3 §3.3 session cancellation propagation
    pub fn kill_cancel(&self) -> Option<&KillCancel> {
        self.kill_cancel.as_ref()
    }

    /// `ctx.Value(oracles.ValidateReadTSForTidbSnapshot{}) != nil` (M-GOCTX).
    // glue: Go ctx.Value(ValidateReadTSForTidbSnapshot{}) reader (M-GOCTX)
    pub fn validate_read_ts_for_tidb_snapshot(&self) -> bool {
        self.validate_read_ts_for_tidb_snapshot
    }

    /// `ctx.Value(util.ExecDetailsKey)` (M-GOCTX).
    // glue: Go ctx.Value(util.ExecDetailsKey) reader (M-GOCTX)
    pub fn exec_details(&self) -> Option<&Arc<AtomicExecDetails>> {
        self.exec_details.as_ref()
    }

    /// `ctx.Value(util.RUDetailsCtxKey)` (M-GOCTX).
    // glue: Go ctx.Value(util.RUDetailsCtxKey) reader (M-GOCTX)
    pub fn ru_details(&self) -> Option<&Arc<AtomicRUDetails>> {
        self.ru_details.as_ref()
    }

    /// `interceptor.GetRPCInterceptor(ctx)` (M-GOCTX).
    // glue: Go interceptor.GetRPCInterceptor reader (M-GOCTX)
    pub fn rpc_interceptor(&self) -> Option<&Arc<dyn KvExecCounterHook>> {
        self.rpc_interceptor.as_ref()
    }

    /// `opentracing.SpanFromContext(ctx)` (M-GOCTX, D14.3).
    // glue: Go opentracing.SpanFromContext reader (M-GOCTX)
    pub fn trace_span(&self) -> Option<&SpanHandle> {
        self.trace_span.as_ref()
    }

    /// `tracing.TraceInfoFromContext(ctx)` (`M-GOCTX`, `#1454`).
    // glue: Go tracing.TraceInfoFromContext reader (M-GOCTX)
    pub fn trace_info(&self) -> Option<&TraceInfo> {
        self.trace_info.as_ref()
    }
}

/// WithInternalSourceType create context with internal source.
// go-dep: client-go util.WithInternalSourceType L1
pub fn with_internal_source_type(ctx: &Context, source: &str) -> Context {
    ctx.with_request_source(RequestSource {
        request_source_internal: true,
        request_source_type: source.to_owned(),
        ..Default::default()
    })
}
