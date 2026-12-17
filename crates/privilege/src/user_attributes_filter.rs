//! go-file: pkg/privilege/privileges/user_attributes_filter.go

use std::sync::Arc;

use tidb_base::mysql;
use tidb_parser::auth::RoleIdentity;

use crate::PrivilegeManager;
use crate::cache::MySQLPrivilege;
use crate::privileges::UserPrivileges;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttrVisMode {
    All,
    NonSystem,
    SelfOnly,
}

/// UserAttrFilter filters `INFORMATION_SCHEMA.USER_ATTRIBUTES` rows by MySQL 8.0.22+ visibility
/// rules.
// glue: interface privileges.UserAttrFilter
pub trait UserAttrFilter: Send + Sync {
    /// Returns whether the viewer may see the `USER_ATTRIBUTES` row for `(user, host)`.
    // glue: interface method UserAttrFilter.Visible
    fn visible(&self, user: &str, host: &str) -> bool;
}

pub(crate) struct UserAttrFilterImpl {
    priv_: Option<Arc<MySQLPrivilege>>,
    viewer_user: String,
    viewer_host: String,
    mode: AttrVisMode,
}

impl UserAttrFilterImpl {
    // glue: allow-all UserAttrFilter constructor
    pub(crate) fn allow_all() -> Self {
        Self {
            priv_: None,
            viewer_user: String::new(),
            viewer_host: String::new(),
            mode: AttrVisMode::All,
        }
    }
}

impl UserAttrFilter for UserAttrFilterImpl {
    // go: userAttrFilter.Visible L1
    fn visible(&self, user: &str, host: &str) -> bool {
        match self.mode {
            AttrVisMode::All => true,
            AttrVisMode::SelfOnly | AttrVisMode::NonSystem => {
                let Some(priv_) = &self.priv_ else {
                    return false;
                };
                if let Some(record) = priv_.match_user(user, host)
                    && record.base.matches(&self.viewer_user, &self.viewer_host)
                {
                    return true;
                }
                if self.mode == AttrVisMode::SelfOnly {
                    return false;
                }
                !priv_.request_dynamic_verification(&[], user, host, "SYSTEM_USER", false)
            }
        }
    }
}

/// Builds a [`UserAttrFilter`] from a concrete [`UserPrivileges`] instance.
// glue: UserPrivileges-backed UserAttrFilter construction
pub(crate) fn new_user_attr_filter_for_user_privs(
    active_roles: &[RoleIdentity],
    viewer_user: &str,
    viewer_host: &str,
    user_priv: &UserPrivileges,
) -> Box<dyn UserAttrFilter> {
    if user_priv.skip_with_grant || (viewer_user.is_empty() && viewer_host.is_empty()) {
        return Box::new(UserAttrFilterImpl::allow_all());
    }
    let priv_ = user_priv.handle.get();

    // If the viewer has SELECT or UPDATE privileges on the "user" table, return a filter that allows all rows.
    if priv_.request_verification(
        active_roles,
        viewer_user,
        viewer_host,
        mysql::SystemDB,
        "user",
        "",
        mysql::SelectPriv,
    ) || priv_.request_verification(
        active_roles,
        viewer_user,
        viewer_host,
        mysql::SystemDB,
        "user",
        "",
        mysql::UpdatePriv,
    ) {
        return Box::new(UserAttrFilterImpl {
            priv_: Some(priv_),
            viewer_user: String::new(),
            viewer_host: String::new(),
            mode: AttrVisMode::All,
        });
    }

    if priv_.request_verification(
        active_roles,
        viewer_user,
        viewer_host,
        "",
        "",
        "",
        mysql::CreateUserPriv,
    ) {
        // If the viewer has CREATE_USER and SYSTEM_USER privileges, return a filter that allows all rows.
        if priv_.request_dynamic_verification(
            active_roles,
            viewer_user,
            viewer_host,
            "SYSTEM_USER",
            false,
        ) {
            return Box::new(UserAttrFilterImpl {
                priv_: Some(priv_),
                viewer_user: String::new(),
                viewer_host: String::new(),
                mode: AttrVisMode::All,
            });
        }
        // If the viewer has CREATE_USER but no SYSTEM_USER privileges, return a filter that allows rows for non-system users.
        return Box::new(UserAttrFilterImpl {
            priv_: Some(priv_),
            viewer_user: viewer_user.to_owned(),
            viewer_host: viewer_host.to_owned(),
            mode: AttrVisMode::NonSystem,
        });
    }

    // If the viewer has no privileges above, return a filter that allows self-only.
    Box::new(UserAttrFilterImpl {
        priv_: Some(priv_),
        viewer_user: viewer_user.to_owned(),
        viewer_host: viewer_host.to_owned(),
        mode: AttrVisMode::SelfOnly,
    })
}

/// NewUserAttrFilter builds a row filter for `INFORMATION_SCHEMA.USER_ATTRIBUTES`.
// go: NewUserAttrFilter L1
pub fn new_user_attr_filter(
    active_roles: &[RoleIdentity],
    viewer_user: &str,
    viewer_host: &str,
    pm: Option<&dyn PrivilegeManager>,
) -> Box<dyn UserAttrFilter> {
    if viewer_user.is_empty() && viewer_host.is_empty() {
        return Box::new(UserAttrFilterImpl::allow_all());
    }
    let Some(pm) = pm else {
        return Box::new(UserAttrFilterImpl::allow_all());
    };
    pm.new_user_attr_filter(active_roles, viewer_user, viewer_host)
}
