//! go-file: pkg/privilege/privilege.go
//!
//! Block D04.1 core: `PrivilegeManager` trait (Go `privilege.Manager` verification surface),
//! in-memory `MySQLPrivilege` matching engine (`cache.rs`), and `UserPrivileges` (`privileges.rs`).
//! System-table loading (`LoadAll` via `sqlexec`), connection authentication plugins, LDAP, and
//! session tokens belong to later D04.1 parts.

#![deny(unsafe_code)]
#![warn(clippy::clone_on_ref_ptr)]
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::mysql::PrivilegeType;
use tidb_parser::auth::{RoleIdentity, UserIdentity};

pub mod auth_crypto;
pub mod cache;
pub mod privileges;
pub mod session_token;
pub mod tidb_auth_token;
pub mod user_attributes_filter;

pub use cache::{
    BaseRecord, ColumnsPrivRecord, DbRecord, DynamicPrivRecord, GlobalPrivRecord, GlobalPrivValue,
    Handle, MySQLPrivilege, PasswordExpireStatus, SslType, TablesPrivRecord, UserRecord,
    parse_global_priv_value_json,
};
pub use privileges::{
    ErrAccessDenied, ErrAccountHasBeenLocked, ErrMustChangePasswordLogin, ErrNonexistingGrant,
    UserPrivileges, VerificationInfo, get_dynamic_privileges, register_dynamic_privilege,
    remove_dynamic_privilege,
};
pub use session_token::{
    ErrCannotMigrateSession, GLOBAL_SESSION_TOKEN_CERT, LOAD_CERT_INTERVAL, OLD_CERT_VALID_TIME,
    SessionToken, SessionTokenCertStore, TOKEN_LIFETIME, create_session_token, reload_signing_cert,
    set_cert_path, set_key_path, validate_session_token,
};
pub use tidb_auth_token::{GLOBAL_JWKS, JwksImpl};
pub use user_attributes_filter::{UserAttrFilter, new_user_attr_filter};

/// Go `privilege.Manager` verification surface read by the planner, preprocessor, and session.
// glue: interface privilege.Manager (verification subset for D04.1 R29-R32)
pub trait PrivilegeManager: Send + Sync {
    /// RequestVerification verifies user privilege for the request.
    ///
    /// - `column == ""`: requires global, database, or table-level privilege (rejects column-only
    ///   grants such as `SELECT(a)`).
    /// - `column == "*"`: satisfied by global, database, table-level `SELECT`, or column-level
    ///   `SELECT(col)` on at least one column of the table.
    /// - `column == "<name>"`: satisfied by global, database, table-level, or matching column-level
    ///   privilege.
    // glue: interface method Manager.RequestVerification
    fn request_verification(
        &self,
        active_roles: &[RoleIdentity],
        db: &str,
        table: &str,
        column: &str,
        priv_: PrivilegeType,
    ) -> bool;

    /// RequestVerificationWithUser verifies specific user privilege for the request.
    // glue: interface method Manager.RequestVerificationWithUser
    fn request_verification_with_user(
        &self,
        db: &str,
        table: &str,
        column: &str,
        priv_: PrivilegeType,
        user: Option<&UserIdentity>,
    ) -> bool;

    /// RequestDynamicVerification verifies user privilege for a DYNAMIC privilege.
    // glue: interface method Manager.RequestDynamicVerification
    fn request_dynamic_verification(
        &self,
        active_roles: &[RoleIdentity],
        priv_name: &str,
        grantable: bool,
    ) -> bool;

    /// HasExplicitlyGrantedDynamicPrivilege verifies an explicitly granted DYNAMIC privilege
    /// (without falling back to `SUPER`).
    // glue: interface method Manager.HasExplicitlyGrantedDynamicPrivilege
    fn has_explicitly_granted_dynamic_privilege(
        &self,
        _active_roles: &[RoleIdentity],
        _priv_name: &str,
        _grantable: bool,
    ) -> bool {
        false
    }

    /// RequestDynamicVerificationWithUser verifies a DYNAMIC privilege for a specific user.
    // glue: interface method Manager.RequestDynamicVerificationWithUser
    fn request_dynamic_verification_with_user(
        &self,
        priv_name: &str,
        grantable: bool,
        user: Option<&UserIdentity>,
    ) -> bool;

    /// DBIsVisible returns true if the database is visible to the current user.
    // glue: interface method Manager.DBIsVisible
    fn db_is_visible(&self, active_roles: &[RoleIdentity], db: &str) -> bool;

    /// GetUserResources returns `mysql.user.max_user_connections` for `(user, host)`.
    // glue: interface method Manager.GetUserResources
    fn get_user_resources(&self, _user: &str, _host: &str) -> Result<i64, tidb_base::Error> {
        Ok(0)
    }

    /// ShowGrants shows grants for `user` (including effective privileges from `roles`).
    // glue: interface method Manager.ShowGrants
    fn show_grants(
        &self,
        _user: &UserIdentity,
        _roles: &[RoleIdentity],
        _sql_mode: tidb_base::mysql::SQLMode,
    ) -> Result<Vec<String>, tidb_base::Error> {
        Ok(Vec::new())
    }

    /// FindEdge checks whether `role` is directly granted to `user` in `mysql.role_edges`.
    // glue: interface method Manager.FindEdge
    fn find_edge(&self, _role: &RoleIdentity, _user: &UserIdentity) -> bool {
        false
    }

    /// ActiveRoles validates `role_list` against the authenticated user's direct role edges and
    /// updates `active_roles` on success, returning `(false, role.to_string())` on the first
    /// ungranted role (`privilege.Manager.ActiveRoles`).
    ///
    /// Fails closed by default: any non-empty `role_list` is rejected without mutating
    /// `active_roles`, while an empty list (`SET ROLE NONE`) clears `active_roles`.
    // glue: interface method Manager.ActiveRoles
    fn active_roles(
        &self,
        active_roles: &mut Vec<RoleIdentity>,
        role_list: Vec<RoleIdentity>,
    ) -> (bool, String) {
        if let Some(first) = role_list.first() {
            return (false, first.to_string());
        }
        active_roles.clear();
        (true, String::new())
    }

    /// GetAllRoles returns all roles directly granted to `(user, host)` (`Manager.GetAllRoles`).
    // glue: interface method Manager.GetAllRoles
    fn get_all_roles(&self, _user: &str, _host: &str) -> Vec<RoleIdentity> {
        Vec::new()
    }

    /// GetDefaultRoles returns all default roles configured for `(user, host)` (`Manager.GetDefaultRoles`).
    // glue: interface method Manager.GetDefaultRoles
    fn get_default_roles(&self, _user: &str, _host: &str) -> Vec<RoleIdentity> {
        Vec::new()
    }

    /// IsDynamicPrivilege returns true if `priv_name` is a registered dynamic privilege.
    // glue: interface method Manager.IsDynamicPrivilege
    fn is_dynamic_privilege(&self, priv_name: &str) -> bool {
        privileges::is_registered_dynamic_privilege(priv_name)
    }

    /// UserPrivilegesTable returns rows for `INFORMATION_SCHEMA.USER_PRIVILEGES`.
    // glue: interface method Manager.UserPrivilegesTable
    fn user_privileges_table(
        &self,
        _active_roles: &[RoleIdentity],
        _user: &str,
        _host: &str,
    ) -> Vec<Vec<tidb_types::datum::Datum>> {
        Vec::new()
    }

    /// FetchSchemaPrivileges returns rows for `INFORMATION_SCHEMA.SCHEMA_PRIVILEGES`.
    // glue: interface method Manager.FetchSchemaPrivileges
    fn fetch_schema_privileges(
        &self,
        _active_roles: &[RoleIdentity],
        _user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<tidb_types::datum::Datum>>, tidb_base::Error> {
        Ok(Vec::new())
    }

    /// FetchTablePrivileges returns rows for `INFORMATION_SCHEMA.TABLE_PRIVILEGES`.
    // glue: interface method Manager.FetchTablePrivileges
    fn fetch_table_privileges(
        &self,
        _active_roles: &[RoleIdentity],
        _user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<tidb_types::datum::Datum>>, tidb_base::Error> {
        Ok(Vec::new())
    }

    /// FetchColumnPrivileges returns rows for `INFORMATION_SCHEMA.COLUMN_PRIVILEGES`.
    // glue: interface method Manager.FetchColumnPrivileges
    fn fetch_column_privileges(
        &self,
        _active_roles: &[RoleIdentity],
        _user: Option<&UserIdentity>,
    ) -> Result<Vec<Vec<tidb_types::datum::Datum>>, tidb_base::Error> {
        Ok(Vec::new())
    }

    /// Builds a [`UserAttrFilter`] for `INFORMATION_SCHEMA.USER_ATTRIBUTES`.
    // glue: interface hook for NewUserAttrFilter concrete-type dispatch
    fn new_user_attr_filter(
        &self,
        _active_roles: &[RoleIdentity],
        _viewer_user: &str,
        _viewer_host: &str,
    ) -> Box<dyn UserAttrFilter> {
        Box::new(user_attributes_filter::UserAttrFilterImpl::allow_all())
    }

    /// Binds a remote `dagReq.User` identity onto a cloned [`PrivilegeManager`]
    /// (`MatchIdentity`, `GetAuthWithoutVerification`, and `GetDefaultRoles` in Go
    /// `CoprocessorDAGHandler`), returning `(bound_pm, auth_user, auth_host, default_roles)`.
    // glue: immutable Arc equivalent of MatchIdentity + GetAuthWithoutVerification + GetDefaultRoles
    fn bind_coprocessor_user(
        &self,
        _user: &str,
        _host: &str,
    ) -> Option<(PrivilegeManagerRef, String, String, Vec<RoleIdentity>)> {
        None
    }
}

/// Shared reference to a [`PrivilegeManager`].
pub type PrivilegeManagerRef = Arc<dyn PrivilegeManager>;

#[cfg(test)]
mod tests {
    use super::*;

    struct DefaultPm;
    impl PrivilegeManager for DefaultPm {
        fn request_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _db: &str,
            _table: &str,
            _column: &str,
            _priv_: PrivilegeType,
        ) -> bool {
            false
        }
        fn request_verification_with_user(
            &self,
            _db: &str,
            _table: &str,
            _column: &str,
            _priv_: PrivilegeType,
            _user: Option<&UserIdentity>,
        ) -> bool {
            false
        }
        fn request_dynamic_verification(
            &self,
            _active_roles: &[RoleIdentity],
            _priv_name: &str,
            _grantable: bool,
        ) -> bool {
            false
        }
        fn request_dynamic_verification_with_user(
            &self,
            _priv_name: &str,
            _grantable: bool,
            _user: Option<&UserIdentity>,
        ) -> bool {
            false
        }
        fn db_is_visible(&self, _active_roles: &[RoleIdentity], _db: &str) -> bool {
            false
        }
    }

    #[test]
    fn default_active_roles_fails_closed() {
        let pm = DefaultPm;
        let initial = RoleIdentity {
            username: "existing".to_owned(),
            hostname: "%".to_owned(),
        };
        let mut active = vec![initial.clone()];
        let candidate = RoleIdentity {
            username: "r1".to_owned(),
            hostname: "%".to_owned(),
        };
        let (ok, failed) = pm.active_roles(&mut active, vec![candidate.clone()]);
        assert!(!ok, "default active_roles must reject non-empty role list");
        assert_eq!(failed, candidate.to_string());
        assert_eq!(
            active,
            vec![initial],
            "rejected active_roles must leave existing active_roles unchanged"
        );

        let (ok, failed) = pm.active_roles(&mut active, Vec::new());
        assert!(
            ok,
            "default active_roles must allow clearing via SET ROLE NONE"
        );
        assert!(failed.is_empty());
        assert!(active.is_empty());
    }
}
