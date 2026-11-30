//! go-file: pkg/server/err/error.go
//!
//! Server error definitions (`dbterror.ClassServer`), matching Go TiDB v8.5.8
//! `pkg/server/err/error.go`.

#![allow(non_upper_case_globals)]

use std::sync::LazyLock;

use tidb_base::Error;
use tidb_base::dbterror::ClassServer;
use tidb_base::errno;

/// ErrInvalidType is returned when the type of a value is not expected.
pub static ErrInvalidType: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrInvalidType));

/// ErrInvalidSequence is returned when the sequence of method invocations is not correct.
pub static ErrInvalidSequence: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrInvalidSequence));

/// ErrNotAllowedCommand is returned when the used command is not in the expected list.
pub static ErrNotAllowedCommand: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrNotAllowedCommand));

/// ErrAccessDenied is returned when the user does not have sufficient privileges.
pub static ErrAccessDenied: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrAccessDenied));

/// ErrAccessDeniedNoPassword is returned when trying to use an anonymous user without password is not allowed.
pub static ErrAccessDeniedNoPassword: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrAccessDeniedNoPassword));

/// ErrConCount is returned when too many connections are established by the user.
pub static ErrConCount: LazyLock<Error> = LazyLock::new(|| ClassServer.new_std(errno::ErrConCount));

/// ErrTooManyUserConnections is returned when too many user connections are established.
pub static ErrTooManyUserConnections: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrTooManyUserConnections));

/// ErrSecureTransportRequired is returned when the user tries to connect without SSL.
pub static ErrSecureTransportRequired: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrSecureTransportRequired));

/// ErrMultiStatementDisabled is returned when the user tries to send multiple statements in one statement.
pub static ErrMultiStatementDisabled: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrMultiStatementDisabled));

/// ErrNewAbortingConnection is returned when the user tries to connect with an aborting connection.
pub static ErrNewAbortingConnection: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrNewAbortingConnection));

/// ErrNotSupportedAuthMode is returned when the user uses an unsupported authentication method.
pub static ErrNotSupportedAuthMode: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrNotSupportedAuthMode));

/// ErrNetPacketTooLarge is returned when the user sends a packet too large.
pub static ErrNetPacketTooLarge: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrNetPacketTooLarge));

/// ErrMustChangePassword is returned when the user must change the password.
pub static ErrMustChangePassword: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrMustChangePassword));

/// ErrServerShutdown is returned when the server is shutting down.
pub static ErrServerShutdown: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrServerShutdown));

/// Wraps a `mysql::SQLError` (Go `mysql.NewErr` / `mysql.NewErrf`) as a normalized
/// `tidb_base::Error` carrying `rfc_code = "mysql:<code>"` so `ClientConn::write_error`
/// emits its exact MySQL error code, SQLSTATE, and message (matching Go's
/// `originErr.(*mysql.SQLError)` check before `terror.ToSQLError`).
// glue: Go `*mysql.SQLError` carrier inside `tidb_base::Error`
pub fn mysql_sql_error(sql_err: tidb_base::mysql::SQLError) -> Error {
    let code = sql_err.code;
    tidb_base::errors::normalize(
        sql_err.message,
        [
            tidb_base::errors::mysql_error_code(code as isize),
            tidb_base::errors::rfc_code_text(format!("mysql:{code}")),
        ],
    )
}
