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
    let opts = build_connect_options(&cfg, ebd.tls_config());
    EtcdClient::connect(addrs, Some(opts))
        .await
        .map_err(|e| errors::new(e.to_string()))
}

// glue: translates pure-Rust TlsConfig and TiKVClient keepalive config into etcd_client::ConnectOptions
fn build_connect_options(cfg: &config::Config, tls: Option<TlsConfig>) -> ConnectOptions {
    let keepalive_time = Duration::from_secs(cfg.tikv_client.grpc_keep_alive_time as u64);
    let keepalive_timeout = Duration::from_secs(cfg.tikv_client.grpc_keep_alive_timeout as u64);
    let mut opts = ConnectOptions::new()
        .with_connect_timeout(Duration::from_secs(5))
        .with_timeout(Duration::from_secs(5))
        .with_keep_alive(keepalive_time, keepalive_timeout);
    if let Some(tls_cfg) = to_etcd_tls_options(tls) {
        opts = opts.with_tls(tls_cfg);
    }
    opts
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
        assert!(to_etcd_tls_options(Some(tls)).is_some());
    }
}
