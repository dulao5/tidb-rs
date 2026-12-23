//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! HTTP handler for `GET /metrics/profile` (`pkg/server/handler/tikvhandler/tikv_handler.go`,
//! block `D03.2` S4b, `specs/D03.2-http-status/spec.md` §5.4).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location, MINUTE};
use tidb_executor::inspection_profile::new_profile_builder;
use tidb_sessionctx::expropt::SQLExecutorRef;

use super::util::{self, CONTENT_TYPE_TEXT, HttpRequest, HttpResponse};

/// Factory returning an isolated internal-session [`SQLExecutorRef`] and the session's
/// effective [`Location`] (`sctx.GetSessionVars().Location()`).
pub type MetricsProfileSessionFactory =
    Arc<dyn Fn() -> Result<(SQLExecutorRef, Arc<Location>), Error> + Send + Sync>;

/// Go `tikvhandler.ProfileHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:187-193, 1847-1887`).
pub struct ProfileHandler {
    session_factory: MetricsProfileSessionFactory,
}

/// NewProfileHandler creates a new [`ProfileHandler`].
// go: pkg/server/handler/tikvhandler/tikv_handler.go NewProfileHandler L2 (accepts MetricsProfileSessionFactory instead of TikvHandlerTool)
pub fn new_profile_handler(session_factory: MetricsProfileSessionFactory) -> ProfileHandler {
    ProfileHandler { session_factory }
}

// glue: Go time.ParseInLocation(time.RFC3339, s, loc)
fn parse_rfc3339_in_location(s: &str, loc: &Arc<Location>) -> Result<gotime::Time, String> {
    let mut t = gotime::Time::parse_strict_rfc3339(s)?;
    if !s.ends_with('Z') && !s.ends_with('z') {
        let (_, parsed_off) = t.zone();
        let in_loc = t.in_loc(loc);
        let (_, loc_off) = in_loc.zone();
        if parsed_off == loc_off {
            t = in_loc;
        }
    }
    Ok(t)
}

impl ProfileHandler {
    /// Serves `GET /metrics/profile` returning the Graphviz `.dot` profile text.
    // go: pkg/server/handler/tikvhandler/tikv_handler.go ProfileHandler.ServeHTTP L1
    pub async fn serve_http(&self, req: &HttpRequest<'_>) -> HttpResponse {
        let (exec, loc) = match (self.session_factory)() {
            Ok(pair) => pair,
            Err(err) => return util::write_error(&err.to_string()),
        };

        let params = util::parse_form_values(req.query, req.content_type, req.body);
        let end_str = util::form_get(&params, "end");
        let end = if !end_str.is_empty() {
            match parse_rfc3339_in_location(end_str, &loc) {
                Ok(t) => t,
                Err(err) => return util::write_error(&err),
            }
        } else {
            gotime::now().in_loc(&loc)
        };

        let start_str = util::form_get(&params, "start");
        let start = if !start_str.is_empty() {
            match parse_rfc3339_in_location(start_str, &loc) {
                Ok(t) => t,
                Err(err) => return util::write_error(&err),
            }
        } else {
            end.add(-10 * MINUTE)
        };

        let value_tp = util::form_get(&params, "type");
        let mut pb = match new_profile_builder(exec, start, end, value_tp) {
            Ok(pb) => pb,
            Err(err) => return util::write_error(&err.to_string()),
        };
        if let Err(err) = pb.collect().await {
            return util::write_error(&err.to_string());
        }
        HttpResponse::with_bytes(200, CONTENT_TYPE_TEXT, pb.build())
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;

    use tidb_base::gostd::time::utc;
    use tidb_sessionctx::expropt::{
        RestrictedSqlArg, RestrictedSqlOptions, RestrictedSqlResult, SQLExecutor,
    };

    use super::*;

    struct EmptyOrErrExec {
        err: Option<&'static str>,
    }

    impl SQLExecutor for EmptyOrErrExec {
        fn exec_restricted_sql_async<'a>(
            &'a self,
            _sql: &'a str,
            _args: &'a [RestrictedSqlArg<'a>],
            _opts: RestrictedSqlOptions,
        ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
            let err = self.err.map(tidb_base::errors::new);
            Box::pin(async move {
                match err {
                    Some(e) => Err(e),
                    None => Ok(RestrictedSqlResult::default()),
                }
            })
        }
    }

    #[tokio::test]
    async fn profile_handler_validates_params_and_returns_dot_or_write_error() {
        let factory: MetricsProfileSessionFactory = Arc::new(|| {
            Ok((
                Arc::new(EmptyOrErrExec { err: None }) as SQLExecutorRef,
                utc(),
            ))
        });
        let handler = new_profile_handler(factory);

        // Invalid `type` -> 400 WriteError
        let bad_type_req = HttpRequest {
            method: "GET",
            path: "/metrics/profile",
            query: Some("type=invalid"),
            content_type: None,
            body: &[],
        };
        let resp = handler.serve_http(&bad_type_req).await;
        assert_eq!(resp.status, 400);
        assert_eq!(resp.header("Content-Type"), Some(CONTENT_TYPE_TEXT));
        assert!(
            resp.body_str()
                .contains("unknown metric profile type: invalid")
        );

        // Invalid `end` timestamp -> 400 WriteError
        let bad_end_req = HttpRequest {
            method: "GET",
            path: "/metrics/profile",
            query: Some("end=not-rfc3339"),
            content_type: None,
            body: &[],
        };
        let resp = handler.serve_http(&bad_end_req).await;
        assert_eq!(resp.status, 400);

        // Valid RFC3339 range -> 200 text/plain DOT graph
        let ok_req = HttpRequest {
            method: "GET",
            path: "/metrics/profile",
            query: Some("start=2026-12-23T00:00:00Z&end=2026-12-23T00:10:00Z&type=sum"),
            content_type: None,
            body: &[],
        };
        let resp = handler.serve_http(&ok_req).await;
        assert_eq!(resp.status, 200);
        assert_eq!(resp.header("Content-Type"), Some(CONTENT_TYPE_TEXT));
        assert!(resp.body_str().starts_with("digraph \"tidb_profile\" {\n"));
        assert!(resp.body_str().contains("Duration: 10m0s\\l"));
        assert!(resp.body_str().ends_with('}'));

        // Valid RFC3339 range with malformed sibling query param still preserves start/end/type.
        let partial_req = HttpRequest {
            query: Some("start=2026-12-23T00:00:00Z&end=2026-12-23T00:05:00Z&type=sum&x=%zz"),
            ..ok_req
        };
        let resp = handler.serve_http(&partial_req).await;
        assert_eq!(resp.status, 200);
        assert!(resp.body_str().contains("Duration: 5m0s\\l"));

        // No Prometheus error 9009 -> 400 WriteError
        let err_factory: MetricsProfileSessionFactory = Arc::new(|| {
            Ok((
                Arc::new(EmptyOrErrExec {
                    err: Some("[domain:9009]Prometheus address is not set in PD and etcd"),
                }) as SQLExecutorRef,
                utc(),
            ))
        });
        let err_handler = new_profile_handler(err_factory);
        let resp = err_handler.serve_http(&ok_req).await;
        assert_eq!(resp.status, 400);
        assert_eq!(
            resp.body_str(),
            "[domain:9009]Prometheus address is not set in PD and etcd"
        );
    }
}
