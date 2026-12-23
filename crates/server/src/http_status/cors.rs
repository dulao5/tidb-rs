//! go-file: pkg/server/internal/util/util.go
//!
//! CORS response-header middleware (`pkg/server/internal/util/util.go:202-220`, block `D03.1`).

use tidb_base::config::Config;

use super::util::HttpResponse;

/// Wraps an HTTP status response with CORS headers when `cfg.cors` is non-empty,
/// matching Go `CorsHandler` (`pkg/server/internal/util/util.go:203-220`).
#[derive(Clone, Debug)]
pub struct CorsHandler {
    cors: String,
}

/// Go `NewCorsHandler` (`pkg/server/internal/util/util.go:209-211`).
// go: NewCorsHandler L1
pub fn new_cors_handler(cfg: &Config) -> CorsHandler {
    CorsHandler {
        cors: cfg.cors.clone(),
    }
}

impl CorsHandler {
    /// Go `CorsHandler.ServeHTTP` (`pkg/server/internal/util/util.go:214-220`):
    /// when `cfg.cors != ""`, injects `Access-Control-Allow-Origin: <cfg.cors>` and
    /// `Access-Control-Allow-Methods: GET` (matching Go's exact hardcoded `"GET"`).
    // go: CorsHandler.ServeHTTP L1
    pub fn apply(&self, resp: &mut HttpResponse) {
        if !self.cors.is_empty() {
            resp.set_header("Access-Control-Allow-Origin", self.cors.clone());
            resp.set_header("Access-Control-Allow-Methods", "GET");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cors_headers_injected_only_when_configured() {
        let mut cfg = Config::default();
        let mut resp = HttpResponse::empty(200);
        new_cors_handler(&cfg).apply(&mut resp);
        assert_eq!(resp.header("Access-Control-Allow-Origin"), None);
        assert_eq!(resp.header("Access-Control-Allow-Methods"), None);

        cfg.cors = "https://dashboard.example.com".to_owned();
        new_cors_handler(&cfg).apply(&mut resp);
        assert_eq!(
            resp.header("Access-Control-Allow-Origin"),
            Some("https://dashboard.example.com")
        );
        assert_eq!(resp.header("Access-Control-Allow-Methods"), Some("GET"));
    }
}
