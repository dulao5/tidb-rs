//! go-file: pkg/store/etcd.go
//!
//! Etcd client discovery & connection construction from a [`tidb_kv::kv::Storage`] backend.

use std::time::Duration;

use etcd_client::{Certificate, Client as EtcdClient, ConnectOptions, Identity, TlsOptions};
use tidb_base::Error;
use tidb_base::config;
use tidb_base::errors;
use tidb_kv::kv::{EtcdBackend, Storage, TlsConfig};

/// NewEtcdCli creates a new etcd client from store if the store supports it.
/// Returns `Ok(None)` when the storage does not expose an [`EtcdBackend`] or discovers no etcd
/// endpoints (matching Go returning `nil, nil`).
// go: NewEtcdCli L1
pub async fn new_etcd_cli(store: &dyn Storage) -> Result<Option<EtcdClient>, Error> {
    let (Some(etcd_store), addrs) = get_etcd_addrs(store).await? else {
        return Ok(None);
    };
    if addrs.is_empty() {
        return Ok(None);
    }
    let cli = new_etcd_cli_with_addrs(&addrs, etcd_store).await?;
    Ok(Some(cli))
}

/// GetEtcdAddrs gets the etcd addrs from store if the store supports it.
// go: GetEtcdAddrs L1
pub async fn get_etcd_addrs(
    store: &dyn Storage,
) -> Result<(Option<&dyn EtcdBackend>, Vec<String>), Error> {
    let Some(etcd_store) = store.as_etcd_backend() else {
        return Ok((None, Vec::new()));
    };
    let addrs = etcd_store.etcd_addrs().await?;
    Ok((Some(etcd_store), addrs))
}

/// NewEtcdCliWithAddrs creates a new etcd client with specified addrs and etcd backend.
// go: NewEtcdCliWithAddrs L1
pub async fn new_etcd_cli_with_addrs(
    addrs: &[String],
    ebd: &dyn EtcdBackend,
) -> Result<EtcdClient, Error> {
    let cfg = config::get_global_config();
    let tls = ebd.tls_config();
    let normalized = normalize_etcd_endpoints(addrs, tls.is_some());
    let opts = build_connect_options(&cfg, tls);
    EtcdClient::connect(&normalized, Some(opts))
        .await
        .map_err(|e| errors::new(e.to_string()))
}

/// Connects an `etcd_client::Client` using the current global TiDB configuration
/// (`[tikv-client]` keepalive and `[security]` cluster TLS — CA-only or mTLS).
// glue: shared etcd client factory for poc-domain and poc-kv control-plane callers
pub async fn connect_etcd_with_global_config(
    addrs: &[String],
    connect_timeout: Duration,
    request_timeout: Option<Duration>,
) -> Result<EtcdClient, Error> {
    let cfg = config::get_global_config();
    let tls = crate::driver::security_to_tls_config(&cfg.security.cluster_security())?;
    connect_etcd_with_config(addrs, &cfg, tls, connect_timeout, request_timeout).await
}

/// Connects an `etcd_client::Client` using explicit `Config` and optional `TlsConfig`.
// glue: shared etcd client factory used by connect_etcd_with_global_config and poc-kv
pub async fn connect_etcd_with_config(
    addrs: &[String],
    cfg: &config::Config,
    tls: Option<TlsConfig>,
    connect_timeout: Duration,
    request_timeout: Option<Duration>,
) -> Result<EtcdClient, Error> {
    let normalized = normalize_etcd_endpoints(addrs, tls.is_some());
    let opts = build_connect_options_with_timeouts(cfg, tls, connect_timeout, request_timeout);
    EtcdClient::connect(&normalized, Some(opts))
        .await
        .map_err(|e| errors::new(e.to_string()))
}

/// Strips `http://` / `https://` prefixes when TLS is enabled so `etcd-client` uniformly
/// dials `https://` endpoints without failing on `http://` PD URLs.
// glue: normalizes etcd endpoint URLs for TLS vs plaintext
pub fn normalize_etcd_endpoints(addrs: &[String], has_tls: bool) -> Vec<String> {
    if !has_tls {
        return addrs.to_vec();
    }
    addrs
        .iter()
        .map(|a| {
            let trimmed = a.trim();
            trimmed
                .strip_prefix("http://")
                .or_else(|| trimmed.strip_prefix("https://"))
                .unwrap_or(trimmed)
                .to_owned()
        })
        .collect()
}

/// Resolves etcd gRPC keepalive `(time, timeout)` from `[tikv-client]`, matching Go
/// `pkg/store/etcd.go:77-80` (`time.Duration(cfg.TiKVClient.GrpcKeepAliveTime) * time.Second`,
/// `time.Duration(cfg.TiKVClient.GrpcKeepAliveTimeout) * time.Second`):
/// - `time` is clamped to at least 10 s (`grpc-go` `KeepaliveMinPingTime`).
/// - `timeout` truncates `f64` to whole seconds; values truncating to `<= 0` fall back to
///   `grpc-go`'s `defaultClientKeepaliveTimeout` (20 s).
// glue: matches Go pkg/store/etcd.go:77-80 integer-second truncation for etcd keepalive timeout
fn resolve_etcd_grpc_keepalive(tikv_cfg: &config::TikvTiKVClient) -> (Duration, Duration) {
    const MIN_KEEPALIVE_TIME_SECS: usize = 10;
    const DEFAULT_GRPC_KEEPALIVE_TIMEOUT_SECS: u64 = 20;

    let time =
        Duration::from_secs(tikv_cfg.grpc_keep_alive_time.max(MIN_KEEPALIVE_TIME_SECS) as u64);
    let timeout_secs = tidb_base::gostd::conv::f64_to_i64(tikv_cfg.grpc_keep_alive_timeout);
    let timeout = if timeout_secs > 0 {
        Duration::from_secs(timeout_secs as u64)
    } else {
        Duration::from_secs(DEFAULT_GRPC_KEEPALIVE_TIMEOUT_SECS)
    };
    (time, timeout)
}

/// Translates pure-Rust `TlsConfig` and `TiKVClient` keepalive config into
/// `etcd_client::ConnectOptions` with explicit connect and optional request timeouts.
// glue: translates pure-Rust TlsConfig and TiKVClient keepalive config into etcd_client::ConnectOptions
pub fn build_connect_options_with_timeouts(
    cfg: &config::Config,
    tls: Option<TlsConfig>,
    connect_timeout: Duration,
    request_timeout: Option<Duration>,
) -> ConnectOptions {
    let (keepalive_time, keepalive_timeout) = resolve_etcd_grpc_keepalive(&cfg.tikv_client);
    let mut opts = ConnectOptions::new()
        .with_connect_timeout(connect_timeout)
        .with_keep_alive(keepalive_time, keepalive_timeout)
        .with_keep_alive_while_idle(false);
    if let Some(req_timeout) = request_timeout {
        opts = opts.with_timeout(req_timeout);
    }
    if let Some(tls_cfg) = to_etcd_tls_options(tls) {
        opts = opts.with_tls(tls_cfg);
    }
    opts
}

// glue: default 5s connect + 5s unary request timeout ConnectOptions for NewEtcdCliWithAddrs
fn build_connect_options(cfg: &config::Config, tls: Option<TlsConfig>) -> ConnectOptions {
    build_connect_options_with_timeouts(
        cfg,
        tls,
        Duration::from_secs(5),
        Some(Duration::from_secs(5)),
    )
}

// glue: converts tidb_kv::kv::TlsConfig to etcd_client::TlsOptions
fn to_etcd_tls_options(tls: Option<TlsConfig>) -> Option<TlsOptions> {
    let tls = tls?;
    let mut opts = TlsOptions::new().ca_certificate(Certificate::from_pem(tls.ca_pem));
    if let Some((cert, key)) = tls.cert_and_key_pem {
        opts = opts.identity(Identity::from_pem(cert, key));
    }
    Some(opts)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tidb_kv::kv::{Client, KvFuture, Snapshot, Transaction, TxnOption};
    use tidb_kv::version::Version;

    use super::*;

    struct PlainStorage;

    impl Storage for PlainStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "plain".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            "plain".to_owned()
        }
        fn describe(&self) -> String {
            "plain".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    struct MockEtcdStorage {
        addrs: Result<Vec<String>, &'static str>,
        tls: Option<TlsConfig>,
    }

    impl Storage for MockEtcdStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock-etcd".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn as_etcd_backend(&self) -> Option<&dyn EtcdBackend> {
            Some(self)
        }
    }

    impl EtcdBackend for MockEtcdStorage {
        fn etcd_addrs<'a>(&'a self) -> KvFuture<'a, Vec<String>> {
            let res = match &self.addrs {
                Ok(v) => Ok(v.clone()),
                Err(msg) => Err(errors::new(*msg)),
            };
            Box::pin(async move { res })
        }

        fn tls_config(&self) -> Option<TlsConfig> {
            self.tls.clone()
        }
    }

    #[tokio::test]
    async fn non_etcd_and_empty_addrs_return_none() {
        let plain = PlainStorage;
        let (ebd, addrs) = get_etcd_addrs(&plain).await.unwrap();
        assert!(ebd.is_none());
        assert!(addrs.is_empty());
        assert!(new_etcd_cli(&plain).await.unwrap().is_none());

        let empty = MockEtcdStorage {
            addrs: Ok(Vec::new()),
            tls: None,
        };
        let (ebd, addrs) = get_etcd_addrs(&empty).await.unwrap();
        assert!(ebd.is_some());
        assert!(addrs.is_empty());
        assert!(new_etcd_cli(&empty).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn error_from_etcd_addrs_propagates_and_tls_maps() {
        let failing = MockEtcdStorage {
            addrs: Err("pd members failed"),
            tls: None,
        };
        let err = match new_etcd_cli(&failing).await {
            Ok(_) => panic!("expected etcd_addrs error"),
            Err(e) => e,
        };
        assert_eq!(err.to_string(), "pd members failed");

        assert!(to_etcd_tls_options(None).is_none());
        let tls = TlsConfig {
            ca_pem: b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".to_vec(),
            cert_and_key_pem: Some((
                b"-----BEGIN CERTIFICATE-----\nBBBB\n-----END CERTIFICATE-----\n".to_vec(),
                b"-----BEGIN PRIVATE KEY-----\nCCCC\n-----END PRIVATE KEY-----\n".to_vec(),
            )),
            verify_cn: vec!["pd".to_owned()],
        };
        assert!(to_etcd_tls_options(Some(tls.clone())).is_some());

        let ca_only = TlsConfig {
            ca_pem: tls.ca_pem.clone(),
            cert_and_key_pem: None,
            verify_cn: Vec::new(),
        };
        assert!(to_etcd_tls_options(Some(ca_only)).is_some());

        assert_eq!(
            normalize_etcd_endpoints(
                &[
                    "http://127.0.0.1:2379".to_owned(),
                    "https://127.0.0.2:2379".to_owned(),
                    "127.0.0.3:2379".to_owned(),
                ],
                true
            ),
            vec!["127.0.0.1:2379", "127.0.0.2:2379", "127.0.0.3:2379"]
        );
        assert_eq!(
            normalize_etcd_endpoints(&["http://127.0.0.1:2379".to_owned()], false),
            vec!["http://127.0.0.1:2379"]
        );
    }

    #[test]
    fn etcd_keepalive_truncates_timeout_to_whole_seconds() {
        let mut cfg = config::new_config().tikv_client;
        cfg.grpc_keep_alive_time = 0;
        cfg.grpc_keep_alive_timeout = 0.2;
        assert_eq!(
            resolve_etcd_grpc_keepalive(&cfg),
            (Duration::from_secs(10), Duration::from_secs(20))
        );

        cfg.grpc_keep_alive_time = 10;
        cfg.grpc_keep_alive_timeout = 3.9;
        assert_eq!(
            resolve_etcd_grpc_keepalive(&cfg),
            (Duration::from_secs(10), Duration::from_secs(3))
        );

        cfg.grpc_keep_alive_time = 30;
        cfg.grpc_keep_alive_timeout = 0.0;
        assert_eq!(
            resolve_etcd_grpc_keepalive(&cfg),
            (Duration::from_secs(30), Duration::from_secs(20))
        );

        cfg.grpc_keep_alive_time = 5;
        cfg.grpc_keep_alive_timeout = 5.0;
        assert_eq!(
            resolve_etcd_grpc_keepalive(&cfg),
            (Duration::from_secs(10), Duration::from_secs(5))
        );
    }
}
