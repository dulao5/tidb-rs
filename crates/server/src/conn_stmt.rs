//! go-file: pkg/server/conn_stmt.go
//!
//! `COM_SET_OPTION` (Part 2c) and prepared statement / cursor command handlers (Part 2d).

use tidb_base::{Error, mysql};

use crate::conn::ClientConn;

impl ClientConn {
    /// Handles `COM_SET_OPTION` (`0x1b`): toggles `CLIENT_MULTI_STATEMENTS` (`0` = enable,
    /// `1` = disable) and responds with an EOF packet, matching Go `conn_stmt.go:637-658`.
    // go: clientConn.handleSetOption L1
    pub async fn handle_set_option(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() < 2 {
            return Err(mysql::ErrMalformPacket.clone());
        }

        match u16::from_le_bytes([data[0], data[1]]) {
            0 => {
                let cap = self.capability() | mysql::ClientMultiStatements;
                self.set_capability(cap);
                if let Some(ctx) = self.get_ctx_mut() {
                    ctx.set_client_capability(cap);
                }
            }
            1 => {
                let cap = self.capability() & !mysql::ClientMultiStatements;
                self.set_capability(cap);
                if let Some(ctx) = self.get_ctx_mut() {
                    ctx.set_client_capability(cap);
                }
            }
            _ => return Err(mysql::ErrMalformPacket.clone()),
        }

        let status = self.get_ctx().map_or(0, |c| c.status());
        self.write_eof(status, None).await?;
        self.flush(None).await
    }
}
