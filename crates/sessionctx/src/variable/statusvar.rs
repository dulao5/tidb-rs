//! go-file: pkg/sessionctx/variable/statusvar.go
//!
//! Status variables (SHOW STATUS): providers register themselves; the default provider
//! reports the TLS state of the connection and the connection-attribute counters.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;

use parking_lot::RwLock;

use super::session::SessionVars;
use super::tidb_vars::{ConnectAttrsLongestSeen, ConnectAttrsLost};
use super::variable::{ScopeFlag, ScopeGlobal, ScopeSession};

/// DefaultStatusVarScopeFlag is the default scope of status variables (`ScopeGlobal | ScopeSession`).
#[allow(non_upper_case_globals)]
pub const DefaultStatusVarScopeFlag: ScopeFlag = ScopeFlag(ScopeGlobal.0 | ScopeSession.0);

/// A status value (Go `any`): the kinds the providers produce.
#[derive(Clone, Debug, PartialEq)]
pub enum StatusValue {
    /// A string.
    Str(String),
    /// An int.
    Int(i64),
}

impl std::fmt::Display for StatusValue {
    // go-std: fmt.Sprint of the value L1
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StatusValue::Str(s) => f.write_str(s),
            StatusValue::Int(i) => write!(f, "{i}"),
        }
    }
}

/// StatusVal is the value of the corresponding status variable.
#[derive(Clone, Debug, PartialEq)]
pub struct StatusVal {
    /// Scope of the status variable.
    pub scope: ScopeFlag,
    /// The value.
    pub value: StatusValue,
}

/// Statistics is the interface of statistics.
pub trait Statistics: Send + Sync {
    /// GetScope gets the status variables scope.
    // go-part: Statistics.GetScope (interface method)
    fn get_scope(&self, status: &str) -> ScopeFlag;
    /// Stats returns the statistics status variables.
    // go-part: Statistics.Stats (interface method)
    fn stats(
        &self,
        vars: Option<&SessionVars>,
    ) -> Result<HashMap<String, StatusValue>, tidb_base::Error>;
}

#[allow(non_upper_case_globals)]
static statisticsList: LazyLock<RwLock<Vec<Arc<dyn Statistics>>>> =
    LazyLock::new(|| RwLock::new(vec![Arc::new(DefaultStatusStat) as Arc<dyn Statistics>]));

/// RegisterStatistics registers statistics.
// go: RegisterStatistics L1
pub fn register_statistics(s: Arc<dyn Statistics>) {
    statisticsList.write().push(s);
}

/// UnregisterStatistics unregisters statistics.
// go: UnregisterStatistics L1
pub fn unregister_statistics(s: &Arc<dyn Statistics>) {
    let mut list = statisticsList.write();
    let mut idx: Option<usize> = None;
    for (i, x) in list.iter().enumerate() {
        if Arc::ptr_eq(x, s) {
            idx = Some(i);
        }
    }
    let Some(idx) = idx else { return };
    list.swap_remove(idx);
}

/// GetStatusVars gets registered statistics status variables.
// go: GetStatusVars L1
pub fn get_status_vars(
    vars: Option<&SessionVars>,
) -> Result<HashMap<String, StatusVal>, tidb_base::Error> {
    let mut status_vars = HashMap::new();
    for statistics in statisticsList.read().iter() {
        let vals = statistics.stats(vars)?;
        for (name, val) in vals {
            let scope = statistics.get_scope(&name);
            status_vars.insert(name, StatusVal { value: val, scope });
        }
    }
    Ok(status_vars)
}

/// tlsSupportedCiphers: every cipher name supported by `rustls` followed by ':' (ruling `R38`:
/// TLS 1.2 AEAD + ECDHE suites and TLS 1.3 suites only; legacy AES-CBC / static-RSA excluded).
// go: pkg/sessionctx/variable/statusvar.go init L2 (ruling R38: reflects the 9 rustls AEAD+ECDHE TLS 1.2 & TLS 1.3 suites; default provider is registered in statisticsList's initializer)
#[allow(non_upper_case_globals)]
static tlsSupportedCiphers: LazyLock<String> = LazyLock::new(|| {
    let mut b = String::new();
    for &id in tidb_base::tls::RUSTLS_SUPPORTED_CIPHER_IDS {
        b.push_str(tidb_base::tls::tls_cipher_to_string(id));
        b.push(':');
    }
    b
});

/// defaultStatus: the status variables of the default provider and their initial values.
// glue: defaultStatus (Go package variable)
fn default_status() -> Vec<(&'static str, ScopeFlag, StatusValue)> {
    let gs = ScopeFlag(ScopeGlobal.0 | ScopeSession.0);
    vec![
        ("Ssl_cipher", gs, StatusValue::Str(String::new())),
        ("Ssl_cipher_list", gs, StatusValue::Str(String::new())),
        ("Ssl_verify_mode", gs, StatusValue::Int(0)),
        ("Ssl_version", gs, StatusValue::Str(String::new())),
        (
            "Performance_schema_session_connect_attrs_longest_seen",
            ScopeGlobal,
            StatusValue::Int(0),
        ),
        (
            "Performance_schema_session_connect_attrs_lost",
            ScopeGlobal,
            StatusValue::Int(0),
        ),
    ]
}

/// The default status provider.
pub struct DefaultStatusStat;

impl Statistics for DefaultStatusStat {
    // go: defaultStatusStat.GetScope L1
    fn get_scope(&self, status: &str) -> ScopeFlag {
        default_status()
            .into_iter()
            .find(|(n, _, _)| *n == status)
            .map(|(_, s, _)| s)
            .expect("known status variable")
    }

    // go: defaultStatusStat.Stats L2 (ruling R38: Ssl_cipher_list reflects the 9 rustls TLS 1.2 AEAD+ECDHE & TLS 1.3 suites)
    fn stats(
        &self,
        vars: Option<&SessionVars>,
    ) -> Result<HashMap<String, StatusValue>, tidb_base::Error> {
        let mut status_vars: HashMap<String, StatusValue> = default_status()
            .into_iter()
            .map(|(n, _, v)| (n.to_owned(), v))
            .collect();
        status_vars.insert(
            "Performance_schema_session_connect_attrs_longest_seen".to_owned(),
            StatusValue::Int(ConnectAttrsLongestSeen.load(std::sync::atomic::Ordering::SeqCst)),
        );
        status_vars.insert(
            "Performance_schema_session_connect_attrs_lost".to_owned(),
            StatusValue::Int(ConnectAttrsLost.load(std::sync::atomic::Ordering::SeqCst)),
        );
        if let Some(vars) = vars
            && let Some(tls_state) = vars.tls_connection_state.as_deref()
        {
            status_vars.insert(
                "Ssl_cipher".to_owned(),
                StatusValue::Str(
                    tidb_base::tls::tls_cipher_to_string(tls_state.cipher_suite).to_owned(),
                ),
            );
            status_vars.insert(
                "Ssl_cipher_list".to_owned(),
                StatusValue::Str(tlsSupportedCiphers.clone()),
            );
            status_vars.insert("Ssl_verify_mode".to_owned(), StatusValue::Int(0x01 | 0x04));
            status_vars.insert(
                "Ssl_version".to_owned(),
                StatusValue::Str(
                    tidb_base::tls::tls_version_to_string(tls_state.version).to_owned(),
                ),
            );
        }
        Ok(status_vars)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::variable::session::GlobalVarAccessor;
    use tidb_base::tls::{TLS_VERSION_12, TLS_VERSION_13, TlsConnectionState};

    struct DummyGlobalAccessor;
    impl GlobalVarAccessor for DummyGlobalAccessor {
        fn get_global_sys_var(&self, _name: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(
            &mut self,
            _name: &str,
            _val: &str,
            _update_local: bool,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _name: &str) -> Result<String, tidb_base::Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(
            &mut self,
            _name: &str,
            _val: &str,
            _comment: &str,
        ) -> Result<(), tidb_base::Error> {
            Ok(())
        }
    }

    #[test]
    fn r38_tls_status_vars_report_cipher_version_and_rustls_cipher_list() {
        let mut vars = SessionVars::new(Box::new(DummyGlobalAccessor));
        let plain = get_status_vars(Some(&vars)).unwrap();
        assert_eq!(plain["Ssl_cipher"].value, StatusValue::Str(String::new()));
        assert_eq!(
            plain["Ssl_cipher_list"].value,
            StatusValue::Str(String::new())
        );
        assert_eq!(plain["Ssl_verify_mode"].value, StatusValue::Int(0));
        assert_eq!(plain["Ssl_version"].value, StatusValue::Str(String::new()));

        vars.tls_connection_state = Some(Arc::new(TlsConnectionState {
            handshake_complete: true,
            version: TLS_VERSION_13,
            cipher_suite: 0x1301,
            verified_chains_der: vec![],
        }));
        let tls13 = get_status_vars(Some(&vars)).unwrap();
        assert_eq!(
            tls13["Ssl_cipher"].value,
            StatusValue::Str("TLS_AES_128_GCM_SHA256".to_owned())
        );
        assert_eq!(
            tls13["Ssl_version"].value,
            StatusValue::Str("TLSv1.3".to_owned())
        );
        assert_eq!(tls13["Ssl_verify_mode"].value, StatusValue::Int(5));
        let StatusValue::Str(list) = &tls13["Ssl_cipher_list"].value else {
            panic!("Ssl_cipher_list must be a string");
        };
        let entries: Vec<&str> = list.split(':').filter(|s| !s.is_empty()).collect();
        assert_eq!(entries.len(), 9, "R38: exactly 9 rustls suites");
        assert!(entries.contains(&"ECDHE-RSA-AES128-GCM-SHA256"));
        assert!(entries.contains(&"TLS_AES_128_GCM_SHA256"));
        // Legacy AES-CBC and static-RSA suites must not be advertised under R38.
        assert!(!entries.contains(&"AES128-SHA"));
        assert!(!entries.contains(&"AES128-GCM-SHA256"));
        assert!(!entries.contains(&"RC4-SHA"));

        vars.tls_connection_state = Some(Arc::new(TlsConnectionState {
            handshake_complete: true,
            version: TLS_VERSION_12,
            cipher_suite: 0xc02b,
            verified_chains_der: vec![],
        }));
        let tls12 = get_status_vars(Some(&vars)).unwrap();
        assert_eq!(
            tls12["Ssl_cipher"].value,
            StatusValue::Str("ECDHE-ECDSA-AES128-GCM-SHA256".to_owned())
        );
        assert_eq!(
            tls12["Ssl_version"].value,
            StatusValue::Str("TLSv1.2".to_owned())
        );
    }
}
