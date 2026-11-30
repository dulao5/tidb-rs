//! go-file: pkg/server/user_connections.go
//!
//! Per-user connection count enforcement (`@@global.max_user_connections` and per-account
//! `mysql.user.max_user_connections` via `PrivilegeManager::get_user_resources`).

use std::sync::atomic::Ordering;

use tidb_base::{Error, go_args};
use tidb_parser::auth::UserIdentity;
use tidb_sessionctx::variable::tidb_vars::MaxUserConnectionsValue;

use crate::conn::ClientConn;
use crate::err::ErrTooManyUserConnections;

/// Active connection counter for one `user.String()` key in `Server::user_resource`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UserResourceLimits {
    pub connections: usize,
}

/// Returns the effective connection limit for a user: the per-account `user_limit` takes priority
/// over `global_limit` when non-zero; `0` means unlimited (Go `calculateConnectionLimit`).
// go: calculateConnectionLimit L1
pub fn calculate_connection_limit(global_limit: u32, user_limit: u32) -> u32 {
    if user_limit > 0 {
        return user_limit;
    }
    global_limit
}

impl ClientConn {
    /// Increments the active connection count for the authenticated user on initial login
    /// (never called during `COM_CHANGE_USER`, matching Go `user_connections.go:39-67`).
    ///
    /// Keyed by `user.to_string()` (Go `user.String()`). The first connection for a given key is
    /// always admitted; subsequent connections exceeding the effective limit return
    /// `ErrTooManyUserConnections` (`1203`), which `Server::on_conn` logs as WARN and closes
    /// without writing a wire ERR packet after the handshake OK.
    // go: clientConn.increaseUserConnectionsCount L1
    pub fn increase_user_connections_count(&mut self) -> Result<(), Error> {
        let Some(server) = self.server.as_ref() else {
            return Ok(());
        };
        let Some(ctx) = self.ctx.as_ref() else {
            return Ok(());
        };
        let Some(user) = ctx.user() else {
            return Ok(());
        };
        let target_user = user.to_string();
        let global_limit = MaxUserConnectionsValue.load(Ordering::SeqCst);

        let user_limit = ctx.get_user_resources(&user.auth_username, &user.auth_hostname)?;
        let limit = calculate_connection_limit(global_limit, user_limit.max(0) as u32);

        {
            let mut map = server.user_resource_map().write();
            if let Some(ur) = map.get_mut(&target_user) {
                if limit > 0 && ur.connections >= limit as usize {
                    return Err(
                        ErrTooManyUserConnections.gen_with_stack_by_args(go_args!(target_user))
                    );
                }
                ur.connections += 1;
            } else {
                // First connection for this user key is always admitted, matching Go user_connections.go:54-58.
                map.insert(target_user.clone(), UserResourceLimits { connections: 1 });
            }
        }
        self.set_counted_user(target_user);
        Ok(())
    }

    /// Idempotently decrements the active connection count for this connection's `counted_user`
    /// when the connection closes (Go `user_connections.go:70-86`).
    // go: clientConn.decreaseUserConnectionCount L1
    pub fn decrease_user_connection_count(&mut self) {
        let target_user = self.take_counted_user();
        if target_user.is_empty() {
            return;
        }
        let Some(server) = self.server.as_ref() else {
            return;
        };
        let mut map = server.user_resource_map().write();
        let remove = if let Some(ur) = map.get_mut(&target_user) {
            if ur.connections > 0 {
                ur.connections -= 1;
            }
            ur.connections == 0
        } else {
            false
        };
        if remove {
            map.remove(&target_user);
        }
    }

    /// Returns the current tracked connection count for `user` (Go `user_connections.go:89-100`).
    // go: clientConn.getUserConnectionCount L1
    pub fn get_user_connection_count(&self, user: &UserIdentity) -> usize {
        let Some(server) = self.server.as_ref() else {
            return 0;
        };
        let target_user = user.to_string();
        let map = server.user_resource_map().read();
        map.get(&target_user).map_or(0, |ur| ur.connections)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculate_connection_limit_precedence() {
        assert_eq!(calculate_connection_limit(0, 0), 0);
        assert_eq!(calculate_connection_limit(5, 0), 5);
        assert_eq!(calculate_connection_limit(5, 2), 2);
        assert_eq!(calculate_connection_limit(0, 3), 3);
        assert_eq!(calculate_connection_limit(2, 10), 10);
    }
}
