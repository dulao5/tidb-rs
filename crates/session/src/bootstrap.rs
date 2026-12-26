//! The parameters a server start reads from `mysql.tidb`: what Go's `BootstrapSession` reads
//! once the cluster is bootstrapped, before the domain starts and any session is served.

use std::collections::HashMap;

use tidb_base::Error;
use tidb_base::dbterror::exeerrors::ErrResultIsEmpty;
use tidb_domain::{BootstrapSource, UpgradeGuard};
use tidb_kv::kv::Storage;

/// The variable name in mysql.TiDB table to indicate if new collations are enabled.
const TIDB_NEW_COLLATION_ENABLED: &str = "new_collation_enabled";
/// The variable name in mysql.TiDB table: the system time zone, inferred at bootstrap.
const TIDB_SYSTEM_TZ: &str = "system_tz";
/// The variable name in mysql.TiDB table: the version of the bootstrap data.
const TIDB_SERVER_VERSION: &str = "tidb_server_version";
const VAR_TRUE: &str = "True";
const VAR_FALSE: &str = "False";

/// The rows of `mysql.tidb` (`VARIABLE_NAME` to `VARIABLE_VALUE`) at one timestamp.
#[derive(Debug)]
pub struct BootstrapParameters {
    /// A NULL value is "", as Go's `Datum.ToString` of it.
    values: HashMap<String, String>,
}

impl BootstrapParameters {
    /// Reads `mysql.tidb` at a fresh timestamp, retrying transient failures.
    // glue: the mysql.tidb reads of BootstrapSession in one scan
    pub async fn read(store: &dyn Storage) -> Result<BootstrapParameters, Error> {
        Ok(BootstrapParameters {
            values: tidb_domain::sysvar_sync::load_mysql_tidb(store).await?,
        })
    }

    /// The value of row `name`; a missing row is `errResultIsEmpty` (8117).
    // glue: session.getTableValue(mysql.tidb, name) over the rows already read
    fn table_value(&self, name: &str) -> Result<&str, Error> {
        self.values
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| ErrResultIsEmpty.clone())
    }

    /// The system time zone, for `timeutil::set_system_tz`. A cluster without the row fails
    /// the server start, as in Go.
    // glue: BootstrapSession's getTableValue(mysql.tidb, system_tz)
    pub fn system_tz(&self) -> Result<&str, Error> {
        self.table_value(TIDB_SYSTEM_TZ)
    }

    /// loadCollationParameter loads collation parameter from mysql.tidb
    ///
    /// Only the exact values `True` and `False` are accepted.
    // go: loadCollationParameter L2 (over the rows already read instead of a restricted SQL)
    pub fn load_collation_parameter(&self) -> Result<bool, Error> {
        let para = self.table_value(TIDB_NEW_COLLATION_ENABLED)?;
        if para == VAR_TRUE {
            return Ok(true);
        } else if para == VAR_FALSE {
            return Ok(false);
        }
        tidb_base::log_warn!(
            "Unexpected value of 'new_collation_enabled' in 'mysql.tidb', use 'False' instead",
            "value" => para
        );
        Ok(false)
    }

    /// Hands `tidb_server_version` to the upgrade guard, which warns about a cluster
    /// bootstrapped by a newer TiDB.
    // glue: the startup observation of UpgradeGuard's bootstrap version
    pub fn observe_upgrade_guard(&self, guard: &UpgradeGuard) {
        if let Some(ver) = self.values.get(TIDB_SERVER_VERSION) {
            guard.observe_bootstrap_version_for(BootstrapSource::ServerStart, ver);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(rows: &[(&str, &str)]) -> BootstrapParameters {
        BootstrapParameters {
            values: rows
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        }
    }

    #[test]
    fn collation_parameter_accepts_only_go_exact_values() {
        let flag = |v: &str| {
            params(&[("new_collation_enabled", v)])
                .load_collation_parameter()
                .unwrap()
        };
        assert!(flag("True"));
        assert!(!flag("False"));
        // Go compares with varTrue / varFalse exactly; anything else, also a NULL read as "",
        // warns and is false.
        for v in ["TRUE", "true", "1", ""] {
            assert!(!flag(v), "{v:?}");
        }
    }

    /// A missing row is Go's `errResultIsEmpty` (`getTableValue`), which `BootstrapSession`
    /// returns, failing the server start.
    #[test]
    fn missing_rows_are_result_is_empty() {
        let p = params(&[("bootstrapped", "True")]);
        for err in [
            p.load_collation_parameter().unwrap_err(),
            p.system_tz().unwrap_err(),
        ] {
            let e = tidb_base::terror::to_sql_error(&err);
            assert_eq!(e.code, tidb_base::errno::ErrResultIsEmpty);
            assert_eq!(String::from_utf8_lossy(&e.message), "Result is empty");
        }
        assert_eq!(
            params(&[("system_tz", "Asia/Tokyo")]).system_tz().unwrap(),
            "Asia/Tokyo"
        );
        assert_eq!(params(&[("system_tz", "")]).system_tz().unwrap(), "");
    }
}
