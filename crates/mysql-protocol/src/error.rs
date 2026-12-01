//! SQL errors as sent in ERR packets.

use std::fmt;

/// Error codes used by the protocol layer (values from TiDB's `pkg/errno`).
pub mod code {
    pub const ER_NET_PACKET_TOO_LARGE: u16 = 1153;
    pub const ER_DBACCESS_DENIED: u16 = 1044;
    pub const ER_ACCESS_DENIED: u16 = 1045;
    pub const ER_NO_DB: u16 = 1046;
    pub const ER_BAD_DB: u16 = 1049;
    pub const ER_UNKNOWN: u16 = 1105;
    pub const ER_TABLEACCESS_DENIED: u16 = 1142;
    pub const ER_COLUMNACCESS_DENIED: u16 = 1143;
    pub const ER_WRONG_ARGUMENTS: u16 = 1210;
    pub const ER_NOT_SUPPORTED_YET: u16 = 1235;
    pub const ER_UNKNOWN_STMT_HANDLER: u16 = 1243;
    pub const ER_NOT_SUPPORTED_AUTH_MODE: u16 = 1251;
    pub const ER_QUERY_INTERRUPTED: u16 = 1317;
    pub const ER_MUST_CHANGE_PASSWORD_LOGIN: u16 = 1862;
    pub const ER_MAX_EXECUTION_TIME_EXCEEDED: u16 = 3024;
    pub const ER_ACCOUNT_HAS_BEEN_LOCKED: u16 = 3118;
    pub const ER_INVALID_SEQUENCE: u16 = 8052;
    pub const ER_UNKNOWN_FIELD_TYPE: u16 = 8051;
    pub const ER_INVALID_TYPE: u16 = 8057;
    pub const ER_MEMORY_EXCEED_FOR_QUERY: u16 = 8175;
    pub const ER_MEMORY_EXCEED_FOR_INSTANCE: u16 = 8176;
    pub const ER_RESOURCE_GROUP_QUERY_RUNAWAY_INTERRUPTED: u16 = 8253;
}

/// An error reported to the client as an ERR packet: MySQL error code, SQLSTATE and message.
///
/// Optionally carries the originating [`tidb_base::Error`] so `command dispatched failed`
/// (`err_str_for_log`) can emit the exact Go RFC code and stack trace (`ErrorStack`).
#[derive(Clone, Debug)]
pub struct SqlError {
    pub code: u16,
    /// Five-character SQLSTATE.
    pub state: &'static str,
    pub message: String,
    /// Optional underlying `tidb_base::Error` preserving RFC prefix & stack trace.
    pub source_err: Option<tidb_base::Error>,
}

impl PartialEq for SqlError {
    fn eq(&self, other: &Self) -> bool {
        self.code == other.code && self.state == other.state && self.message == other.message
    }
}

impl Eq for SqlError {}

impl SqlError {
    /// Builds an error with the SQLSTATE Go gives `code` ([`sql_state`]: `HY000` when it has
    /// no entry).
    pub fn new(code: u16, message: impl Into<String>) -> Self {
        SqlError {
            code,
            state: sql_state(code),
            message: message.into(),
            source_err: None,
        }
    }

    /// Attach the originating `tidb_base::Error` for structured logging (`err_str_for_log`).
    pub fn with_source_err(mut self, err: tidb_base::Error) -> Self {
        self.source_err = Some(err);
        self
    }

    /// Builds a [`SqlError`] from a [`tidb_base::Error`], preserving both direct MySQL errors
    /// (`rfc_code = "mysql:<code>"`) and registered `terror` codes (`terror::to_sql_error`, e.g.
    /// `9001`, `9006`, `1317`, `1227`) while attaching `source_err`.
    pub fn from_tidb_error(e: &tidb_base::Error) -> Self {
        if e.is_normalized() && e.rfc_code().starts_with("mysql:") {
            let code = u16::try_from(e.code()).unwrap_or(tidb_base::mysql::ErrUnknown);
            return Self::new(code, String::from_utf8_lossy(&e.get_msg()).into_owned())
                .with_source_err(e.clone());
        }
        if e.is_normalized() {
            let m = tidb_base::terror::to_sql_error(e);
            return Self::new(m.code, String::from_utf8_lossy(&m.message).into_owned())
                .with_source_err(e.clone());
        }
        Self::unknown(String::from_utf8_lossy(&e.error()).into_owned()).with_source_err(e.clone())
    }

    /// Error 1105, used for errors without a specific code (e.g. TiDB's `ErrMalformPacket`).
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new(code::ER_UNKNOWN, message)
    }

    /// TiDB's `mysql.ErrMalformPacket`, which reaches clients as error 1105.
    pub fn malformed() -> Self {
        Self::unknown("malform packet error")
    }

    /// Error 1235 `ER_NOT_SUPPORTED_YET` with TiDB's message format.
    pub fn not_supported(what: impl fmt::Display) -> Self {
        Self::new(
            code::ER_NOT_SUPPORTED_YET,
            format!("This version of TiDB doesn't yet support '{what}'"),
        )
    }

    /// Error 1045 with TiDB's message format.
    pub fn access_denied(user: &str, host: &str, using_password: bool) -> Self {
        let yes_no = if using_password { "YES" } else { "NO" };
        Self::new(
            code::ER_ACCESS_DENIED,
            format!("Access denied for user '{user}'@'{host}' (using password: {yes_no})"),
        )
    }

    /// Error 3118 (`ER_ACCOUNT_HAS_BEEN_LOCKED`, SQLSTATE `HY000`) with TiDB's exact message format
    /// (`pkg/privilege/privileges/privileges.go`: `errAccountHasBeenLocked`).
    pub fn account_locked(user: &str, host: &str) -> Self {
        Self::new(
            code::ER_ACCOUNT_HAS_BEEN_LOCKED,
            format!("Access denied for user '{user}'@'{host}'. Account is locked."),
        )
    }

    /// Error 1862 (`ER_MUST_CHANGE_PASSWORD_LOGIN`, SQLSTATE `HY000`) with TiDB's exact message
    /// format (`pkg/privilege/privileges/errors.go`: `ErrMustChangePasswordLogin`).
    pub fn password_expired() -> Self {
        Self::new(
            code::ER_MUST_CHANGE_PASSWORD_LOGIN,
            "Your password has expired. To log in you must change it using a client that supports expired passwords.",
        )
    }

    /// Error 1044 (`ER_DBACCESS_DENIED_ERROR`) with TiDB's message format and `ClassExecutor`
    /// `terror` (Go `exeerrors.ErrDBaccessDenied` -> `[executor:1044]`).
    pub fn db_access_denied(user: &str, host: &str, db: &str) -> Self {
        let src = tidb_base::dbterror::exeerrors::ErrDBaccessDenied.gen_with_stack_by_args(
            tidb_base::go_args![user.to_owned(), host.to_owned(), db.to_owned()],
        );
        Self::new(
            code::ER_DBACCESS_DENIED,
            format!("Access denied for user '{user}'@'{host}' to database '{db}'"),
        )
        .with_source_err(src)
    }

    /// Error 1142 (`ER_TABLEACCESS_DENIED_ERROR`) with TiDB's message format.
    pub fn table_access_denied(cmd: &str, user: &str, host: &str, table: &str) -> Self {
        Self::new(
            code::ER_TABLEACCESS_DENIED,
            format!("{cmd} command denied to user '{user}'@'{host}' for table '{table}'"),
        )
    }

    /// Error 1143 (`ER_COLUMNACCESS_DENIED_ERROR`) with TiDB's message format.
    pub fn column_access_denied(
        cmd: &str,
        user: &str,
        host: &str,
        column: &str,
        table: &str,
    ) -> Self {
        Self::new(
            code::ER_COLUMNACCESS_DENIED,
            format!(
                "{cmd} command denied to user '{user}'@'{host}' for column '{column}' in table '{table}'"
            ),
        )
    }

    /// Error 1049.
    pub fn bad_db(db: &str) -> Self {
        Self::new(code::ER_BAD_DB, format!("Unknown database '{db}'"))
    }

    /// Error 1243.
    pub fn unknown_stmt(stmt_id: u32, command: &str) -> Self {
        Self::new(
            code::ER_UNKNOWN_STMT_HANDLER,
            format!("Unknown prepared statement handler ({stmt_id}) given to {command}"),
        )
    }

    /// Format this error the way Go `zap.Error(err)` formats a `terror` (with `[class:code]`
    /// RFC prefix when known, matching `pkg/server/conn.go:677` and `server.go:712`).
    pub fn error_for_log(&self) -> String {
        if let Some(src) = &self.source_err {
            return String::from_utf8_lossy(&src.error()).into_owned();
        }
        match self.code {
            code::ER_DBACCESS_DENIED => format!("[executor:{}]{}", self.code, self.message),
            code::ER_ACCESS_DENIED
            | code::ER_MUST_CHANGE_PASSWORD_LOGIN
            | code::ER_ACCOUNT_HAS_BEEN_LOCKED => {
                format!("[privilege:{}]{}", self.code, self.message)
            }
            code::ER_BAD_DB => format!("[schema:{}]{}", self.code, self.message),
            code::ER_NOT_SUPPORTED_AUTH_MODE => format!("[server:{}]{}", self.code, self.message),
            _ => self.message.clone(),
        }
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ERROR {} ({}): {}", self.code, self.state, self.message)
    }
}

impl std::error::Error for SqlError {}

/// SQLSTATE for an error code: Go's `mysql.MySQLState` entry for the code, `HY000`
/// (`mysql.DefaultMySQLState`) when it has none. Go derives the SQLSTATE of every ERR packet
/// this way: `clientConn.writeError` builds the packet from `terror.ToSQLError` /
/// `mysql.NewErrf`, which look the code up in that table (pkg/parser/mysql/state.go).
// glue: the SQLSTATE step of mysql.NewErr / mysql.NewErrf (pkg/parser/mysql/error.go), over the generated MySQLState table
pub fn sql_state(code: u16) -> &'static str {
    match tidb_base::mysql::MySQLState.get(&code) {
        Some(s) => s,
        None => tidb_base::mysql::DefaultMySQLState,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Codes with their SQLSTATE in Go v8.5.8 (pkg/parser/mysql/state.go), including the
    /// coprocessor errors TiKV returns (out of range, division by zero, truncation).
    #[test]
    fn sql_state_follows_go_state_table() {
        for (code, state) in [
            (1690, "22003"), // ErrDataOutOfRange
            (1365, "22012"), // ErrDivisionByZero
            (1292, "22007"), // ErrTruncatedWrongValue
            (1062, "23000"), // ErrDupEntry
            (1065, "42000"), // ErrEmptyQuery
            (1096, "HY000"), // ErrNoTablesUsed
            (1044, "42000"), // ErrDBaccessDenied
            (1045, "28000"),
            (1046, "3D000"),
            (1049, "42000"),
            (1054, "42S22"),
            (1064, "42000"),
            (1142, "42000"), // ErrTableaccessDenied
            (1143, "42000"), // ErrColumnaccessDenied
            (1146, "42S02"),
            (1153, "08S01"),
            (1235, "42000"),
            (1251, "08004"),
            (1792, "25006"), // ErrCantExecuteInReadOnlyTransaction
            // No entry: HY000.
            (1105, "HY000"),
            (1193, "HY000"),
            (1243, "HY000"),
            (1862, "HY000"), // ErrMustChangePasswordLogin
            (3118, "HY000"), // ErrAccountHasBeenLocked
            (9001, "HY000"),
        ] {
            assert_eq!(sql_state(code), state, "code {code}");
            assert_eq!(SqlError::new(code, "m").state, state, "code {code}");
        }
    }
}
