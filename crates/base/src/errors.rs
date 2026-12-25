//! The error type of tidb-rs: `github.com/pingcap/errors.Error` (`normalize.go`) and the
//! parts of `pingcap/errors` that TiDB relies on (mapping rule `M-ERR`).
//!
//! go-file: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee/normalize.go
//! go-file: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee/compatible_shim.go
//! go-file: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee/errors.go
//!
//! Go TiDB returns the `error` interface everywhere; almost all values are `*errors.Error`
//! (`terror.Error` is an alias), created from a package-level prototype with
//! `GenWithStackByArgs`, and wrapped on the way up with `errors.Trace` / `errors.Annotate`
//! (which add a stack and are transparent to `Error()`, `Cause` and `Equal`).
//!
//! `M-ERR` (block D00.2 spec): the Rust carrier is this one concrete type, [`Error`]:
//! the error code, RFC code, message template and arguments, an optional cause, annotations
//! added by [`annotate`], and the creation site (file/line of `#[track_caller]`, plus a
//! `Backtrace`). [`cause`] returns the error without outer annotations. A plain Go error
//! (`errors.New`, `errors.Errorf`, `fmt.Errorf`, errors of the standard library) is an
//! `Error` without code ([`Error::plain`]); its `Error()` is the message alone.
//!
//! Go strings are byte strings: the message template, `Error()` and `GetMsg()` are bytes
//! (`Vec<u8>`, as `M-NAME`'s `to_string() -> Vec<u8>`); arguments are [`Arg`]s over bytes.
//! `Display` (for logs) converts lossily.

#![allow(non_upper_case_globals)]

use std::backtrace::Backtrace;
use std::borrow::Cow;
use std::fmt;
use std::panic::Location;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::gofmt::{self, Arg};
use crate::gostd::json::{self, DecodeError, Decoder, Raw};

/// `ErrCode` represents a specific error type in a error class.
/// Same error code can be used in different error classes.
pub type ErrCode = isize;

/// Go converts untyped error-code constants to `ErrCode` implicitly; the port's codes are
/// `u16` constants (`mysql::ErrDupEntry`), so constructors take `impl IntoErrCode`.
pub trait IntoErrCode {
    /// `ErrCode(x)`.
    // glue: Go conversion ErrCode(x) (M-INT)
    fn into_err_code(self) -> ErrCode;
}
macro_rules! into_err_code {
    ($($t:ty),*) => {$(
        impl IntoErrCode for $t {
            // glue: Go conversion ErrCode(x) (M-INT)
            fn into_err_code(self) -> ErrCode {
                self as ErrCode
            }
        }
    )*};
}
into_err_code!(u8, u16, u32, i16, i32, i64, isize);

/// `RedactLogEnabled` values.
pub const RedactLogEnable: &str = "ON";
/// `RedactLogEnabled` values.
pub const RedactLogDisable: &str = "OFF";
/// `RedactLogEnabled` values.
pub const RedactLogMarker: &str = "MARKER";

/// `RedactLogEnabled` defines whether the arguments of Error need to be redacted
/// (Go: an `atomic.String`; only "ON" and "MARKER" have an effect, anything else is "OFF").
static REDACT_LOG_ENABLED: AtomicU8 = AtomicU8::new(0);

/// `RedactLogEnabled.Store(v)`.
// glue: Go atomic.String RedactLogEnabled.Store (values other than ON/MARKER behave as OFF)
pub fn redact_log_enabled_store(v: &str) {
    let n = match v {
        RedactLogEnable => 1,
        RedactLogMarker => 2,
        _ => 0,
    };
    REDACT_LOG_ENABLED.store(n, Ordering::Relaxed);
}

/// `RedactLogEnabled.Load()`.
// glue: Go atomic.String RedactLogEnabled.Load
pub fn redact_log_enabled_load() -> &'static str {
    match REDACT_LOG_ENABLED.load(Ordering::Relaxed) {
        1 => RedactLogEnable,
        2 => RedactLogMarker,
        _ => RedactLogDisable,
    }
}

/// Whether the error came from `Normalize` (a `*errors.Error`) or is a plain Go error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// `*errors.Error`.
    Normalized,
    /// Any other Go `error` (`errors.New`, `fmt.Errorf`, standard library errors).
    Plain,
}

/// `Error` is the 'prototype' of a type of errors (pingcap/errors `Error`).
///
/// Prototypes are package-level `LazyLock<Error>` statics (Go: package-level vars
/// initialised by `Normalize` / `ErrClass.NewStd`); `gen_with_stack_by_args` & co. return a
/// copy with arguments and creation site.
#[derive(Clone)]
pub struct Error(Repr);

/// Where the fields live: a heap copy, or a prototype shared by reference
/// ([`Error::share`]). A shared prototype is copied on the first mutation (`DerefMut`).
#[derive(Clone)]
enum Repr {
    Owned(Box<Inner>),
    Shared(&'static Inner),
}

// `Result<i64, Error>` is two words: the error is a tagged pointer (owned or shared). A
// change that grows it shows up on every fallible hot path (D01.1 review).
const _: () = assert!(std::mem::size_of::<Result<i64, Error>>() == 16);

/// The fields of [`Error`] (boxed: `Result<T, Error>` stays small). Not part of the API:
/// the fields are private, use the methods of [`Error`].
#[doc(hidden)]
#[derive(Clone)]
pub struct Inner {
    kind: Kind,
    code: ErrCode,
    /// codeText is the textual describe of the error code
    code_text: Cow<'static, str>,
    /// message is a template of the description of this error.
    /// printf-style formatting is enabled.
    message: Cow<'static, [u8]>,
    /// redactArgsPos defines the positions of arguments in message that need to be redacted.
    /// And it is controlled by the global var RedactLogEnabled.
    redact_args_pos: Cow<'static, [usize]>,
    /// Cause is used to warp some third party error.
    cause: Option<Arc<Error>>,
    args: Vec<Arg>,
    file: &'static str,
    line: i32,
    /// `AddStack`: captured via `Backtrace::force_capture()` on `gen_with_stack*` / `plain` /
    /// `trace` / `annotate` (owner decision D4 = B, `specs/D00.3-logging/spec.md` §2.2).
    stack: Option<Arc<Backtrace>>,
    /// Whether this error carries a stack (`false` for `FastGen*` / `Synthesize` / prototypes,
    /// `true` for `GenWithStack*` / `New` / `Errorf` / `plain` or after `trace` / `annotate`).
    has_stack: bool,
    /// Annotations added by `annotate`: `(message_bytes, after_stack)`.
    /// `after_stack` is `true` when the error already carried a stack before `annotate` (Go
    /// `pingcap/errors` prints pre-stack annotations before frames and post-stack annotations
    /// after frames).
    annotations: Vec<(Vec<u8>, bool)>,
}

impl std::ops::Deref for Error {
    type Target = Inner;
    // glue: field access through the box
    fn deref(&self) -> &Inner {
        match &self.0 {
            Repr::Owned(b) => b,
            Repr::Shared(r) => r,
        }
    }
}

impl std::ops::DerefMut for Error {
    // glue: field access through the box
    fn deref_mut(&mut self) -> &mut Inner {
        if let Repr::Shared(r) = self.0 {
            self.0 = Repr::Owned(Box::new(r.clone()));
        }
        match &mut self.0 {
            Repr::Owned(b) => b,
            Repr::Shared(_) => unreachable!("copied above"),
        }
    }
}

impl fmt::Debug for Error {
    // glue: Debug for tests and logs: the Go Error() text
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&String::from_utf8_lossy(&self.error()))
    }
}

impl fmt::Display for Error {
    // glue: Display delegates to Error() (M-NAME), lossy for non-UTF-8 bytes (logs only)
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&String::from_utf8_lossy(&self.error()))
    }
}

impl std::error::Error for Error {
    // glue: the cause (Unwrap) for Rust error chains
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

/// A Go `string` value for the error API: string literals, `String`, bytes.
pub trait IntoGoString {
    /// The bytes of the Go string.
    // glue: Go string conversion
    fn into_go_string(self) -> Cow<'static, [u8]>;
}
impl IntoGoString for &'static str {
    // glue: Go string from a literal
    fn into_go_string(self) -> Cow<'static, [u8]> {
        Cow::Borrowed(self.as_bytes())
    }
}
impl IntoGoString for String {
    // glue: Go string from a Rust string
    fn into_go_string(self) -> Cow<'static, [u8]> {
        Cow::Owned(self.into_bytes())
    }
}
impl IntoGoString for &'static [u8] {
    // glue: Go string from bytes
    fn into_go_string(self) -> Cow<'static, [u8]> {
        Cow::Borrowed(self)
    }
}
impl IntoGoString for Vec<u8> {
    // glue: Go string from bytes
    fn into_go_string(self) -> Cow<'static, [u8]> {
        Cow::Owned(self)
    }
}
impl IntoGoString for Cow<'static, [u8]> {
    // glue: Go string from bytes
    fn into_go_string(self) -> Cow<'static, [u8]> {
        self
    }
}

/// `NormalizeOption`.
pub enum NormalizeOption {
    /// `RedactArgs(pos)`.
    RedactArgs(Cow<'static, [usize]>),
    /// `RFCCodeText(codeText)`.
    RFCCodeText(Cow<'static, str>),
    /// `MySQLErrorCode(code)`.
    MySQLErrorCode(ErrCode),
}

/// `RedactArgs` returns a NormalizeOption to set the arguments to redact.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.RedactArgs L1
pub fn redact_args(pos: impl Into<Cow<'static, [usize]>>) -> NormalizeOption {
    NormalizeOption::RedactArgs(pos.into())
}

/// `RFCCodeText` returns a NormalizeOption to set RFC error code.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.RFCCodeText L1
pub fn rfc_code_text(code_text: impl Into<Cow<'static, str>>) -> NormalizeOption {
    NormalizeOption::RFCCodeText(code_text.into())
}

/// `MySQLErrorCode` returns a NormalizeOption to set error code.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.MySQLErrorCode L1
pub fn mysql_error_code(code: ErrCode) -> NormalizeOption {
    NormalizeOption::MySQLErrorCode(code)
}

/// `Normalize` creates a new Error object.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Normalize L1
pub fn normalize(
    message: impl IntoGoString,
    opts: impl IntoIterator<Item = NormalizeOption>,
) -> Error {
    let mut e = Error::empty(Kind::Normalized, message.into_go_string());
    for opt in opts {
        match opt {
            NormalizeOption::RedactArgs(pos) => e.redact_args_pos = pos,
            NormalizeOption::RFCCodeText(t) => e.code_text = t,
            NormalizeOption::MySQLErrorCode(c) => e.code = c,
        }
    }
    e
}

/// `errors.New` (pingcap/errors, like the standard library's): a plain error with a stack.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.New L1 [M-ERR]
#[track_caller]
pub fn new(message: impl IntoGoString) -> Error {
    Error::plain(message)
}

/// `errors.Errorf`: a plain error with a formatted message.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Errorf L1 [M-ERR]
#[track_caller]
pub fn errorf(format: impl AsRef<[u8]>, args: &[Arg]) -> Error {
    Error::plain(gofmt::sprintf(format, args))
}

/// `errors.NewNoStackError`: a plain error without a stack. Go gives it an empty stack, so
/// `HasStack` is `false` and a later [`trace`] still captures one. Use it wherever Go does:
/// capturing a stack takes a process-wide lock, which a per-statement warning must not do.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.NewNoStackError L1 [M-ERR]
pub fn new_no_stack_error(message: impl IntoGoString) -> Error {
    Error::empty(Kind::Plain, message.into_go_string())
}

/// `errors.NewNoStackErrorf`: [`new_no_stack_error`] with a formatted message.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.NewNoStackErrorf L1 [M-ERR]
pub fn new_no_stack_errorf(format: impl AsRef<[u8]>, args: &[Arg]) -> Error {
    new_no_stack_error(gofmt::sprintf(format, args))
}

/// `errors.Cause`: returns the underlying error without outer `annotate` wrappers.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Cause L1
pub fn cause(err: &Error) -> Error {
    err.clone().without_annotations()
}

/// `errors.HasStack`: returns whether `err` carries a non-empty stack trace (`FastGen*` returns
/// `false` until wrapped with [`trace`] or [`annotate`]).
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.HasStack L1 [M-ERR]
pub fn has_stack(err: &Error) -> bool {
    err.has_stack()
}

/// `errors.Trace`: ensures `err` carries a stack trace, capturing one if absent (matching Go
/// `SuspendStack` re-capture semantics on `FastGen*` / `Synthesize` errors).
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Trace L1 [M-ERR]
#[track_caller]
pub fn trace(err: Error) -> Error {
    err.trace()
}

/// `errors.Annotate`: attaches an annotation message to `err` and captures a stack if absent.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Annotate L1 [M-ERR]
#[track_caller]
pub fn annotate(err: Error, msg: impl IntoGoString) -> Error {
    err.annotate(msg)
}

/// `errors.ErrorStack`: formats `err` with its annotations and stack trace (`%+v`) for logging
/// (used by `conn.rs` `err_str_for_log`).
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.ErrorStack L1 [M-ERR]
pub fn error_stack(err: &Error) -> Vec<u8> {
    err.error_stack()
}

/// `RedactErrorArg` redacts the args by position if RedactLogEnabled is enabled.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.RedactErrorArg L1
pub fn redact_error_arg(args: &mut [Arg], position: &[usize]) {
    match redact_log_enabled_load() {
        RedactLogEnable => {
            for &pos in position {
                if args.len() > pos {
                    args[pos] = Arg::from("?");
                }
            }
        }
        RedactLogMarker => {
            for &pos in position {
                if args.len() > pos {
                    let a = std::mem::replace(&mut args[pos], Arg::Nil);
                    args[pos] = Arg::Redact(Box::new(a));
                }
            }
        }
        _ => {}
    }
}

/// `ErrorEqual` returns a boolean indicating whether err1 is equal to err2.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.ErrorEqual L1
pub fn error_equal(err1: Option<&Error>, err2: Option<&Error>) -> bool {
    let (e1, e2) = match (err1, err2) {
        (None, None) => return true,
        (Some(a), Some(b)) => (a, b),
        _ => return false,
    };
    // Compare directly against the borrowed errors without cloning via `cause()`:
    // `same_instance`, `kind`, `id()`, and `base_error_bytes()` all ignore `annotations`.
    if e1.same_instance(e2) {
        return true;
    }
    if e1.kind == Kind::Normalized && e2.kind == Kind::Normalized {
        return e1.equal(e2);
    }
    e1.base_error_bytes() == e2.base_error_bytes()
}

/// `ErrorNotEqual` returns a boolean indicating whether err1 isn't equal to err2.
// go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.ErrorNotEqual L1
pub fn error_not_equal(err1: Option<&Error>, err2: Option<&Error>) -> bool {
    !error_equal(err1, err2)
}

impl Error {
    // glue: field initialisation shared by the constructors
    fn empty(kind: Kind, message: Cow<'static, [u8]>) -> Error {
        Error(Repr::Owned(Box::new(Inner {
            kind,
            code: 0,
            code_text: Cow::Borrowed(""),
            message,
            redact_args_pos: Cow::Borrowed(&[]),
            cause: None,
            args: Vec::new(),
            file: "",
            line: 0,
            stack: None,
            has_stack: false,
            annotations: Vec::new(),
        })))
    }

    /// The prototype itself, without copying it: Go returns its sentinel error values
    /// (`return ErrTruncated`) by pointer, at no cost; `clone` copies the fields to the heap.
    /// The result is equal to the prototype in every field (`Equal`, `Error()`, location),
    /// and is copied on the first mutation. For hot paths that return a prototype as is.
    // glue: Go returns a package-level error value (no allocation)
    pub fn share(&'static self) -> Error {
        match &self.0 {
            Repr::Owned(b) => Error(Repr::Shared(b)),
            Repr::Shared(r) => Error(Repr::Shared(r)),
        }
    }

    /// A plain Go `error` (not a `*errors.Error`): `Error()` is `message`.
    // glue: the Rust carrier of non-terror Go errors (M-ERR)
    #[track_caller]
    pub fn plain(message: impl IntoGoString) -> Error {
        let mut e = Error::empty(Kind::Plain, message.into_go_string());
        e.fill_line_and_file();
        e
    }

    /// Whether this is a `*errors.Error` (`err.(*terror.Error)` succeeds).
    // glue: Go type assertion err.(*errors.Error)
    pub fn is_normalized(&self) -> bool {
        self.kind == Kind::Normalized
    }

    /// Pointer identity of Go sentinels: an error and its clones without new arguments or
    /// site. Go compares `cause == sentinel` before comparing IDs.
    // glue: Go interface equality (pointer identity) approximated by value identity
    fn same_instance(&self, other: &Error) -> bool {
        self.kind == other.kind
            && self.code == other.code
            && self.code_text == other.code_text
            && self.message == other.message
            && self.args == other.args
            && self.file == other.file
            && self.line == other.line
    }

    /// `Code` returns the numeric code of this error.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Code L1
    pub fn code(&self) -> ErrCode {
        self.code
    }

    /// `RFCCode`, by the RFC: `{Component}:{ErrorClass}:{InnerErrorCode}`.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.RFCCode L1
    pub fn rfc_code(&self) -> Cow<'_, str> {
        self.id()
    }

    /// `ID` returns the ID of this error.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.ID L1
    pub fn id(&self) -> Cow<'_, str> {
        if !self.code_text.is_empty() {
            return Cow::Borrowed(&self.code_text);
        }
        Cow::Owned(self.code.to_string())
    }

    /// `Location` returns the location where the error is created.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Location L1
    pub fn location(&self) -> (&'static str, i32) {
        (self.file, self.line)
    }

    /// `MessageTemplate` returns the error message template of this error.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.MessageTemplate L1
    pub fn message_template(&self) -> &[u8] {
        &self.message
    }

    /// `Args` returns the message arguments of this error.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Args L1
    pub fn args(&self) -> &[Arg] {
        &self.args
    }

    /// The redaction positions given by `RedactArgs`.
    // glue: read access to the unexported redactArgsPos (govec checks it)
    pub fn redact_args_pos(&self) -> &[usize] {
        &self.redact_args_pos
    }

    /// The stack captured at creation (`AddStack`), if present.
    // glue: M-ERR optional creation-site stack
    pub fn stack(&self) -> Option<&Backtrace> {
        self.stack.as_deref()
    }

    /// Returns whether this error carries a stack trace (`false` for `FastGen*` / `Synthesize` /
    /// prototypes until wrapped with [`Error::trace`] or [`Error::annotate`]).
    // glue: errors.HasStack method form
    pub fn has_stack(&self) -> bool {
        self.has_stack
    }

    /// Ensure this error has a captured stack trace (`errors.Trace`).
    // glue: errors.Trace method form
    #[track_caller]
    pub fn trace(mut self) -> Error {
        if !self.has_stack {
            self.fill_line_and_file();
        }
        self
    }

    /// Attach an annotation message and capture a stack trace if absent (`errors.Annotate`).
    // glue: errors.Annotate method form
    #[track_caller]
    pub fn annotate(mut self, msg: impl IntoGoString) -> Error {
        let had_stack = self.has_stack;
        if !had_stack {
            self.fill_line_and_file();
        }
        self.annotations
            .push((msg.into_go_string().into_owned(), had_stack));
        self
    }

    /// Returns this error without outer `annotate` wrappers (Go's `errors.Cause(err)` when
    /// `err` was built with `errors.Wrap` / `errors.Annotate`).
    // glue: errors.Cause unwrapping of errors.Wrap / errors.Annotate prefixes
    pub fn without_annotations(mut self) -> Error {
        if !self.annotations.is_empty() {
            self.annotations.clear();
        }
        self
    }

    /// Core error bytes without outer `annotate` prefixes.
    fn base_error_bytes(&self) -> Vec<u8> {
        if self.kind == Kind::Plain {
            return self.get_msg();
        }
        let mut out = Vec::new();
        out.push(b'[');
        out.extend_from_slice(self.rfc_code().as_bytes());
        out.push(b']');
        out.extend_from_slice(&self.get_msg());
        if let Some(c) = &self.cause {
            out.extend_from_slice(b": ");
            out.extend_from_slice(&c.error());
        }
        out
    }

    /// `Error` implements error interface (`M-NAME`: also `Display`).
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Error L1
    pub fn error(&self) -> Vec<u8> {
        let base = self.base_error_bytes();
        if self.annotations.is_empty() {
            return base;
        }
        let mut out = Vec::new();
        for (ann, _) in self.annotations.iter().rev() {
            out.extend_from_slice(ann);
            out.extend_from_slice(b": ");
        }
        out.extend_from_slice(&base);
        out
    }

    /// Verbose representation (`fmt.Sprintf("%+v", err)`): cause `error()` first, followed by
    /// pre-stack `\n<annotation>` entries, `\n<func>\n\t<file>:<line>` stack frames, and any
    /// post-stack `\n<annotation>` entries added on an error that already carried a stack. When
    /// `!has_stack()` and no annotations exist, returns `self.error()`.
    // glue: pingcap/errors %+v formatting for [errorVerbose=...]
    pub fn error_verbose(&self) -> Vec<u8> {
        if !self.has_stack && self.annotations.is_empty() {
            return self.error();
        }
        let mut out = self.base_error_bytes();
        for (ann, after_stack) in &self.annotations {
            if !after_stack {
                out.push(b'\n');
                out.extend_from_slice(ann);
            }
        }
        if self.has_stack {
            if let Some(bt) = &self.stack {
                format_backtrace_frames(bt, &mut out);
            } else if !self.file.is_empty() {
                out.push(b'\n');
                out.extend_from_slice(b"unknown\n\t");
                out.extend_from_slice(self.file.as_bytes());
                out.push(b':');
                out.extend_from_slice(self.line.to_string().as_bytes());
            }
        }
        for (ann, after_stack) in &self.annotations {
            if *after_stack {
                out.push(b'\n');
                out.extend_from_slice(ann);
            }
        }
        out
    }

    /// Go `errors.ErrorStack(err)` equivalent used by `conn.rs` `err_str_for_log`.
    // glue: errors.ErrorStack method form
    pub fn error_stack(&self) -> Vec<u8> {
        self.error_verbose()
    }

    /// `GetMsg`: the message template formatted with the arguments.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.GetMsg L1
    pub fn get_msg(&self) -> Vec<u8> {
        if !self.args.is_empty() {
            return gofmt::sprintf(&self.message, &self.args);
        }
        self.message.to_vec()
    }

    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.GetSelfMsg L1
    pub fn get_self_msg(&self) -> Vec<u8> {
        self.get_msg()
    }

    /// `fillLineAndFile`: the caller of the public constructor (`#[track_caller]`) plus a forced
    /// backtrace capture (owner decision D4 = B).
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.fillLineAndFile L2 (#[track_caller] + Backtrace::force_capture instead of runtime.Caller)
    #[track_caller]
    fn fill_line_and_file(&mut self) {
        let loc = Location::caller();
        self.file = loc.file();
        self.line = loc.line() as i32;
        let bt = Backtrace::force_capture();
        if bt.status() == std::backtrace::BacktraceStatus::Captured {
            self.stack = Some(Arc::new(bt));
        }
        self.has_stack = true;
    }

    /// `GenWithStack` generates a new *Error with the same class and code, and a new
    /// formatted message.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.GenWithStack L1 [M-ERR]
    #[track_caller]
    pub fn gen_with_stack(&self, format: impl IntoGoString, args: Vec<Arg>) -> Error {
        // TODO: RedactErrorArg
        let mut err = self.clone();
        err.message = format.into_go_string();
        err.args = args;
        err.fill_line_and_file();
        err
    }

    /// `GenWithStackByArgs` generates a new *Error with the same class and code, and new
    /// arguments.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.GenWithStackByArgs L1 [M-ERR]
    #[track_caller]
    pub fn gen_with_stack_by_args(&self, mut args: Vec<Arg>) -> Error {
        redact_error_arg(&mut args, &self.redact_args_pos);
        let mut err = self.clone();
        err.args = args;
        err.fill_line_and_file();
        err
    }

    /// `FastGen` generates a new *Error with the same class and code, and a new formatted
    /// message. This will not call runtime.Caller to get file and line.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.FastGen L1 [M-ERR]
    pub fn fast_gen(&self, format: impl IntoGoString, args: Vec<Arg>) -> Error {
        // TODO: RedactErrorArg
        let mut err = self.clone();
        err.message = format.into_go_string();
        err.args = args;
        err.has_stack = false;
        err.stack = None;
        err
    }

    /// `FastGenByArgs` generates a new *Error with the same class and code, and a new
    /// arguments. This will not call runtime.Caller to get file and line.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.FastGenByArgs L1 [M-ERR]
    pub fn fast_gen_by_args(&self, mut args: Vec<Arg>) -> Error {
        redact_error_arg(&mut args, &self.redact_args_pos);
        let mut err = self.clone();
        err.args = args;
        err.has_stack = false;
        err.stack = None;
        err
    }

    /// `Equal` checks if err is equal to e.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Equal L1
    pub fn equal(&self, err: &Error) -> bool {
        // A shared prototype ([`Error::share`]) is the same instance (Go: pointer equality).
        if std::ptr::eq::<Inner>(&**self, &**err) {
            return true;
        }
        // Annotations do not affect `same_instance`, `kind`, or `id()`, so compare directly
        // without allocating a clone via `cause()`.
        if self.same_instance(err) {
            return true;
        }
        if err.kind != Kind::Normalized || self.kind != Kind::Normalized {
            return false;
        }
        self.id() == err.id()
    }

    /// `NotEqual` checks if err is not equal to e.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.NotEqual L1
    pub fn not_equal(&self, err: &Error) -> bool {
        !self.equal(err)
    }

    /// `Wrap`: a copy of e with cause err.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Wrap L1
    pub fn wrap(&self, err: Error) -> Error {
        let mut new_err = self.clone();
        new_err.cause = Some(Arc::new(err));
        new_err
    }

    /// `Unwrap` returns cause of the error.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Unwrap L1
    pub fn unwrap_cause(&self) -> Option<&Error> {
        self.cause.as_deref()
    }

    /// `Is` checks if e has the same error ID with other.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Is L1
    pub fn is(&self, other: &Error) -> bool {
        other.kind == Kind::Normalized && self.kind == Kind::Normalized && self.id() == other.id()
    }

    /// `Cause` (method): the root of the wrapped cause.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.Cause L1 [M-ERR]
    pub fn cause(&self) -> Option<&Error> {
        self.cause.as_deref()
    }

    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.FastGenWithCause L1 [M-ERR]
    pub fn fast_gen_with_cause(&self, args: Vec<Arg>) -> Error {
        let mut err = self.clone();
        if let Some(c) = &self.cause {
            err.message = Cow::Owned(c.error());
        }
        err.args = args;
        err.has_stack = false;
        err.stack = None;
        err
    }

    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.GenWithStackByCause L1 [M-ERR]
    #[track_caller]
    pub fn gen_with_stack_by_cause(&self, args: Vec<Arg>) -> Error {
        let mut err = self.clone();
        if let Some(c) = &self.cause {
            err.message = Cow::Owned(c.error());
        }
        err.args = args;
        err.fill_line_and_file();
        err
    }
}

/// Which path the `\t<file>:<line>` line of a stack frame shows (spec D00.3 §2.1, the unified
/// log format). Go's Linux `tidb-server` build passes no `-trimpath`, so `runtime.FuncForPC`
/// reports the absolute path of the source file on the build machine.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum FramePathStyle {
    /// The path the debug info recorded at build time (absolute), as Go prints it.
    BuildPath,
    /// First-party files relative to the repository root (`crates/base/src/errors.rs`);
    /// dependency and standard-library paths stay as recorded.
    #[allow(dead_code)]
    RepoRelative,
}

/// The path form stack frames use. Changing it to [`FramePathStyle::RepoRelative`] is the only
/// edit needed to print paths from the repository root instead of build paths.
const FRAME_PATH_STYLE: FramePathStyle = FramePathStyle::BuildPath;

/// The repository root at build time: this crate's manifest directory without `crates/base`.
fn repo_root() -> &'static str {
    let manifest = env!("CARGO_MANIFEST_DIR");
    manifest
        .strip_suffix("/crates/base")
        .or_else(|| manifest.strip_suffix("\\crates\\base"))
        .unwrap_or(manifest)
}

/// The file path of a frame as [`FRAME_PATH_STYLE`] prints it.
fn frame_path(path: &str, style: FramePathStyle) -> &str {
    match style {
        FramePathStyle::BuildPath => path,
        FramePathStyle::RepoRelative => path
            .strip_prefix(repo_root())
            .and_then(|rest| rest.strip_prefix(['/', '\\']))
            .unwrap_or(path),
    }
}

/// Frames at the top of a captured backtrace that belong to the capture machinery (std's
/// unwinder, `fill_line_and_file`, the log back ends) and have no Go counterpart: Go's
/// `callers()` skips `runtime.Callers` and its own helpers in the same way.
fn is_internal_backtrace_frame(func: &str) -> bool {
    let f = func.trim_start_matches('<');
    f.starts_with("std::backtrace_rs::")
        || f.starts_with("std::backtrace::")
        || f.starts_with("std::sys::backtrace::")
        || f.starts_with("tidb_base::errors::format_backtrace")
        || f.starts_with("tidb_base::errors::Error>::fill_line_and_file")
        || f.starts_with("tidb_base::errors::Error::fill_line_and_file")
        || f.starts_with("tidb_base::structured_log::FallbackStdoutLogger")
        || f.starts_with("tidb_log::panic_hook::handle_panic")
        || f.starts_with("tidb_log::logger::UnifiedLoggerCore")
}

/// A symbol name without generic arguments (`::<&str>`) and angle brackets, so the v0 form
/// `<tidb_base::errors::Error>::plain::<&str>` and the legacy form
/// `tidb_base::errors::Error::plain` compare equal.
fn bare_symbol(func: &str) -> String {
    let mut out = String::with_capacity(func.len());
    let mut rest = func;
    while let Some(pos) = rest.find("::<") {
        out.push_str(&rest[..pos]);
        // Skip the balanced `<...>` group; the `>` of `->` (fn pointer types) closes nothing.
        let mut depth = 0usize;
        let mut prev = '\0';
        let mut end = rest.len();
        for (i, c) in rest[pos + 2..].char_indices() {
            match c {
                '<' => depth += 1,
                '>' if prev != '-' => {
                    depth -= 1;
                    if depth == 0 {
                        end = pos + 2 + i + 1;
                        break;
                    }
                }
                _ => {}
            }
            prev = c;
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out.retain(|c| c != '<' && c != '>');
    out
}

/// Constructors whose Go counterpart records the stack from its caller, not from itself:
/// `errors.New` / `errors.Errorf` / `errors.Annotate` call `callers()` directly (skip 4 =
/// `runtime.Callers`, `callersSkip`, `callers`, the constructor), while `GenWithStack*` and
/// `errors.Trace` go through `AddStack`, which leaves the constructor as the top frame.
fn is_caller_start_constructor(bare: &str) -> bool {
    matches!(
        bare,
        "tidb_base::errors::Error::plain"
            | "tidb_base::errors::new"
            | "tidb_base::errors::errorf"
            | "tidb_base::errors::Error::annotate"
            | "tidb_base::errors::annotate"
    )
}

/// Index of the first frame Go would print: after the capture machinery
/// ([`is_internal_backtrace_frame`]) and, for the constructors of
/// [`is_caller_start_constructor`], after the constructor itself. `errors.Trace` is one Go
/// frame; the Rust free function `trace` calls the method `Error::trace`, so the method frame
/// is dropped when the free function follows it.
fn go_stack_start(funcs: &[&str]) -> usize {
    let mut i = 0;
    while i < funcs.len() && is_internal_backtrace_frame(funcs[i]) {
        i += 1;
    }
    while let Some(func) = funcs.get(i) {
        let bare = bare_symbol(func);
        let trace_method_under_free_trace = bare == "tidb_base::errors::Error::trace"
            && funcs
                .get(i + 1)
                .is_some_and(|next| bare_symbol(next) == "tidb_base::errors::trace");
        if !is_caller_start_constructor(&bare) && !trace_method_under_free_trace {
            break;
        }
        i += 1;
    }
    i
}

/// Removes the hashes the full (`{:#}`) backtrace form keeps in symbol names: the legacy
/// mangling's `::h<16 hex>` suffix and the v0 mangling's crate disambiguators `crate[<hex>]`.
/// Go's `Func.Name()` is the bare qualified name.
fn strip_symbol_hashes(name: &str) -> String {
    let name = match name.rsplit_once("::h") {
        Some((head, hash)) if hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()) => {
            head
        }
        _ => name,
    };
    let bytes = name.as_bytes();
    let mut out = String::with_capacity(name.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'['
            && i > 0
            && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')
            && let Some(len) = bytes[i + 1..].iter().position(|&b| b == b']')
            && (1..=16).contains(&len)
            && bytes[i + 1..i + 1 + len]
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        {
            i += len + 2;
            continue;
        }
        // Copy one whole UTF-8 character.
        let ch_len = name[i..].chars().next().map_or(1, char::len_utf8);
        out.push_str(&name[i..i + ch_len]);
        i += ch_len;
    }
    out
}

/// Strip trailing `:col` from Rust's `file:line:col` location so frames render `file:line`
/// matching Go's `<file>:<line>` stack format.
fn strip_location_col(loc: &str) -> &str {
    if let Some((prefix, col)) = loc.rsplit_once(':')
        && !col.is_empty()
        && col.bytes().all(|b| b.is_ascii_digit())
        && let Some((_, line)) = prefix.rsplit_once(':')
        && !line.is_empty()
        && line.bytes().all(|b| b.is_ascii_digit())
    {
        return prefix;
    }
    loc
}

/// One frame of std's full backtrace form: the symbol name and its `file:line[:col]`, if the
/// debug info has one.
struct RawFrame<'a> {
    func: String,
    loc: Option<&'a str>,
}

/// Parses std's full backtrace form (`{:#}`): `  N:  0x<ip> - <name>` lines, each optionally
/// followed by `  at <file>:<line>[:<col>]`. Inlined functions are frames of their own.
fn parse_full_backtrace(raw: &str) -> Vec<RawFrame<'_>> {
    let mut frames = Vec::new();
    let mut lines = raw.lines().peekable();
    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        let Some((idx_part, rest)) = trimmed.split_once(':') else {
            continue;
        };
        if idx_part.is_empty() || !idx_part.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let rest = rest.trim();
        let name = match rest.strip_prefix("0x") {
            Some(after_ip) => after_ip.split_once(" - ").map_or("", |(_, n)| n),
            None => rest,
        };
        let loc = lines
            .peek()
            .and_then(|next| next.trim().strip_prefix("at "))
            .map(str::trim);
        if loc.is_some() {
            let _ = lines.next();
        }
        frames.push(RawFrame {
            func: strip_symbol_hashes(name.trim()),
            loc,
        });
    }
    frames
}

/// Writes frames in Go's `pingcap/errors` `%+v` layout: `\n<func>\n\t<file>:<line>` per frame,
/// starting at [`go_stack_start`].
fn write_go_frames(frames: &[RawFrame<'_>], style: FramePathStyle, out: &mut Vec<u8>) {
    let funcs: Vec<&str> = frames.iter().map(|f| f.func.as_str()).collect();
    for frame in &frames[go_stack_start(&funcs)..] {
        out.push(b'\n');
        // Go `Frame.format`: `runtime.FuncForPC` found nothing -> "unknown", no file line.
        if frame.func == "<unknown>" || frame.func.is_empty() {
            out.extend_from_slice(b"unknown");
            continue;
        }
        out.extend_from_slice(frame.func.as_bytes());
        if let Some(loc) = frame.loc {
            out.extend_from_slice(b"\n\t");
            out.extend_from_slice(frame_path(strip_location_col(loc), style).as_bytes());
        }
    }
}

/// Format a captured Rust [`Backtrace`] into Go-style `\n<func>\n\t<file>:<line>` pairs: the
/// qualified function name (`<tidb_base::errors::Error>::gen_with_stack_by_args`, as Go's
/// `Func.Name()` is qualified) and the path the debug info recorded at build time (Go prints
/// absolute build paths; see [`FRAME_PATH_STYLE`]). std's short form is not used: it strips
/// the process's working directory at run time, so the path depended on where the process
/// was started.
// glue: Go pingcap/errors stack frame layout (`stack.Format` / `Frame.format`, `%+v`) over std::backtrace::Backtrace
pub fn format_backtrace_frames(bt: &Backtrace, out: &mut Vec<u8>) {
    if bt.status() != std::backtrace::BacktraceStatus::Captured {
        return;
    }
    let raw = format!("{bt:#}");
    write_go_frames(&parse_full_backtrace(&raw), FRAME_PATH_STYLE, out);
}

/// Format a [`Backtrace`] as a standalone string of `<func>\n\t<file>:<line>` frames (for
/// `[stack="..."]` / `["stack trace"="..."]` fields).
// glue: standalone stack trace string for structured logs
pub fn format_backtrace_string(bt: &Backtrace) -> String {
    let mut out = Vec::new();
    format_backtrace_frames(bt, &mut out);
    if out.first() == Some(&b'\n') {
        out.remove(0);
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl PartialEq for Error {
    /// `terror.ErrorEqual` semantics: same RFC code for `*errors.Error`, same text otherwise.
    // glue: Rust equality = errors.ErrorEqual
    fn eq(&self, other: &Self) -> bool {
        error_equal(Some(self), Some(other))
    }
}

impl Default for Error {
    /// Go's zero value `errors.Error{}`: what `json.Unmarshal` allocates for a nil
    /// `*terror.Error` field before calling `UnmarshalJSON`.
    // glue: Go zero value of errors.Error
    fn default() -> Error {
        Error::empty(Kind::Normalized, Cow::Borrowed(b""))
    }
}

/// `class2RFCCode`: the error classes of old TiDB versions (the deprecated `class` field of
/// the JSON form) and their RFC component names.
static class2RFCCode: &[(isize, &str)] = &[
    (1, "autoid"),
    (2, "ddl"),
    (3, "domain"),
    (4, "evaluator"),
    (5, "executor"),
    (6, "expression"),
    (7, "admin"),
    (8, "kv"),
    (9, "meta"),
    (10, "planner"),
    (11, "parser"),
    (12, "perfschema"),
    (13, "privilege"),
    (14, "schema"),
    (15, "server"),
    (16, "struct"),
    (17, "variable"),
    (18, "xeval"),
    (19, "table"),
    (20, "types"),
    (21, "global"),
    (22, "mocktikv"),
    (23, "json"),
    (24, "tikv"),
    (25, "session"),
    (26, "plugin"),
    (27, "util"),
];

/// The field names of `jsonError` (`class`, `code`, `message`, `rfccode`).
const JSON_ERROR_FIELDS: &[&str] = &["class", "code", "message", "rfccode"];

impl Error {
    /// `MarshalJSON`: `json.Marshal(&jsonError{Class, Code, Msg: GetMsg(), RFCCode})`, where
    /// `Class` is `rfcCode2class` of the RFC code's component (0 when unknown). The
    /// "registered" state is not kept, as in Go.
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.MarshalJSON L1
    pub fn marshal_json(&self) -> String {
        let ec = self.code_text.split(':').next().unwrap_or_default();
        let class = class2RFCCode
            .iter()
            .find(|(_, v)| *v == ec)
            .map_or(0, |(k, _)| *k);
        let mut out = format!("{{\"class\":{class},\"code\":{},\"message\":", self.code);
        json::append_go_string(&mut out, &self.get_msg());
        out.push_str(",\"rfccode\":");
        json::append_string(&mut out, &self.code_text);
        out.push('}');
        out
    }

    /// `UnmarshalJSON` of the JSON value `v`: decodes a fresh `jsonError` (a type error in it
    /// is returned through `errors.Trace`, so an enclosing decoder adds no error context),
    /// then sets the code text (built from the deprecated class when `rfccode` is empty), the
    /// code and the message; the other fields are left as they are.
    ///
    /// `null` panics: Go decodes it into `&tErr`, which makes `tErr` nil before `tErr.RFCCode`
    /// is read. `encoding/json` never calls it with `null` for a `*terror.Error` (it sets the
    /// pointer to nil instead).
    // go-dep: github.com/pingcap/errors@v0.11.5-0.20250523034308-74f78ae071ee.Error.UnmarshalJSON L1 [M-PANIC]
    pub fn unmarshal_json_raw(&mut self, v: &Raw) -> Result<(), DecodeError> {
        if let Raw::Null = v {
            panic!("runtime error: invalid memory address or nil pointer dereference");
        }
        let (mut class, mut code) = (0i64, 0i64);
        let (mut msg, mut rfc) = (String::new(), String::new());
        let mut d = Decoder::new();
        let (lo, hi) = (isize::MIN as i64, isize::MAX as i64);
        d.object(
            v,
            "jsonError",
            "errors.jsonError",
            JSON_ERROR_FIELDS,
            |d, i, v| match i {
                0 => d.int(v, &mut class, lo, hi, "int"),
                1 => d.int(v, &mut code, lo, hi, "int"),
                2 => d.string(v, &mut msg),
                3 => d.string(v, &mut rfc),
                _ => {}
            },
        );
        if let Err(e) = d.finish() {
            return Err(DecodeError::Other(e.to_string()));
        }
        let mut code_text = rfc;
        if code_text.is_empty() && class > 0 {
            let c = class2RFCCode
                .iter()
                .find(|(k, _)| *k as i64 == class)
                .map_or("", |(_, v)| v);
            code_text = format!("{c}:{code}");
        }
        self.kind = Kind::Normalized;
        self.code_text = Cow::Owned(code_text);
        self.code = code as ErrCode;
        self.message = Cow::Owned(msg.into_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod frame_format_tests {
    use super::*;

    /// std's full form (`{:#}`) as a release build with `debug = "limited"` prints it: the
    /// unwinder's own frames, inlined frames sharing an address, v0 crate disambiguators,
    /// a legacy hash suffix and a frame without symbol or location.
    const FULL_FORM: &str = "   0:     0x55d0c0de0001 - std[bcb96dfbba0ab899]::backtrace_rs::backtrace::libunwind::trace
                               at /rustc/abc/library/std/src/../../backtrace/src/backtrace/libunwind.rs:117:9
   1:     0x55d0c0de0001 - <std[bcb96dfbba0ab899]::backtrace::Backtrace>::create
                               at /rustc/abc/library/std/src/backtrace.rs:331:13
   2:     0x55d0c0de0002 - <std[bcb96dfbba0ab899]::backtrace::Backtrace>::force_capture
                               at /rustc/abc/library/std/src/backtrace.rs:312:9
   3:     0x55d0c0de0003 - <tidb_base[1a2b3c4d5e6f7a8b]::errors::Error>::fill_line_and_file
                               at /build/tidb-rs/crates/base/src/errors.rs:617:18
   4:     0x55d0c0de0003 - <tidb_base[1a2b3c4d5e6f7a8b]::errors::Error>::gen_with_stack_by_args
                               at /build/tidb-rs/crates/base/src/errors.rs:644:13
   5:     0x55d0c0de0004 - my_crate::caller::h0123456789abcdef
                               at /build/tidb-rs/crates/executor/src/caller.rs:12:0
   6:     0x55d0c0de0005 - <alloc::vec::Vec<[f32]> as core::ops::Drop>::drop
   7:     0x55d0c0de0006 - <unknown>
";

    fn render(raw: &str, style: FramePathStyle) -> String {
        let mut out = Vec::new();
        write_go_frames(&parse_full_backtrace(raw), style, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn full_form_renders_go_frame_layout_with_build_paths() {
        assert_eq!(
            render(FULL_FORM, FramePathStyle::BuildPath),
            "\n<tidb_base::errors::Error>::gen_with_stack_by_args\
             \n\t/build/tidb-rs/crates/base/src/errors.rs:644\
             \nmy_crate::caller\
             \n\t/build/tidb-rs/crates/executor/src/caller.rs:12\
             \n<alloc::vec::Vec<[f32]> as core::ops::Drop>::drop\
             \nunknown"
        );
    }

    #[test]
    fn repo_relative_style_strips_only_the_repository_root() {
        let root = repo_root();
        let own = format!("{root}/crates/base/src/errors.rs");
        assert_eq!(
            frame_path(&own, FramePathStyle::RepoRelative),
            "crates/base/src/errors.rs"
        );
        assert_eq!(frame_path(&own, FramePathStyle::BuildPath), own);
        let dep = "/home/u/.cargo/registry/src/index/tokio-1.0.0/src/lib.rs";
        assert_eq!(frame_path(dep, FramePathStyle::RepoRelative), dep);
        // A sibling directory that merely shares the prefix is not inside the repository.
        let sibling = format!("{root}-other/src/lib.rs");
        assert_eq!(frame_path(&sibling, FramePathStyle::RepoRelative), sibling);
    }

    #[test]
    fn stack_starts_where_go_callers_starts() {
        let fill = "<tidb_base::errors::Error>::fill_line_and_file";
        // GenWithStack* keep the constructor (Go: AddStack leaves it on top).
        let gen_frames = [
            fill,
            "<tidb_base::errors::Error>::gen_with_stack_by_args",
            "f",
        ];
        assert_eq!(go_stack_start(&gen_frames), 1);
        // errors.New / Errorf start at their caller.
        let new_frames = [
            fill,
            "<tidb_base::errors::Error>::plain",
            "tidb_base::errors::new",
            "f",
        ];
        assert_eq!(go_stack_start(&new_frames), 3);
        let errorf = [
            fill,
            "tidb_base::errors::Error::plain",
            "tidb_base::errors::errorf",
            "f",
        ];
        assert_eq!(go_stack_start(&errorf), 3);
        // errors.Annotate starts at its caller, method or free function.
        let annotate = [
            fill,
            "<tidb_base::errors::Error>::annotate",
            "tidb_base::errors::annotate",
            "f",
        ];
        assert_eq!(go_stack_start(&annotate), 3);
        // errors.Trace is one frame: the free function stays, the method under it goes.
        let trace_free = [
            fill,
            "<tidb_base::errors::Error>::trace",
            "tidb_base::errors::trace",
            "f",
        ];
        assert_eq!(go_stack_start(&trace_free), 2);
        let trace_method = [fill, "<tidb_base::errors::Error>::trace", "f"];
        assert_eq!(go_stack_start(&trace_method), 1);
        // Generic instantiations and tail calls that removed a frame do not matter.
        let generic = [
            fill,
            "<tidb_base::errors::Error>::plain::<&str>",
            "tidb_base::errors::new::<&str>",
            "f",
        ];
        assert_eq!(go_stack_start(&generic), 3);
        let annotate_tail = [fill, "<tidb_base::errors::Error>::annotate::<&str>", "f"];
        assert_eq!(go_stack_start(&annotate_tail), 2);
        assert_eq!(
            bare_symbol("<a::B>::f::<fn() -> u8, Vec<u8>>::g"),
            "a::B::f::g"
        );
        // Internal frames are dropped only at the top.
        let later = ["f", fill];
        assert_eq!(go_stack_start(&later), 0);
    }

    #[test]
    fn symbol_hashes_are_removed_but_array_types_stay() {
        assert_eq!(
            strip_symbol_hashes("<tidb_base[0f1e]::errors::Error>::trace"),
            "<tidb_base::errors::Error>::trace"
        );
        assert_eq!(strip_symbol_hashes("a::b::h0123456789abcdef"), "a::b");
        assert_eq!(strip_symbol_hashes("a::h01"), "a::h01");
        assert_eq!(strip_symbol_hashes("<[u8; 4]>::len"), "<[u8; 4]>::len");
        assert_eq!(strip_symbol_hashes("f::<&[f32]>"), "f::<&[f32]>");
        assert_eq!(strip_symbol_hashes("x::{closure#0}"), "x::{closure#0}");
    }

    #[test]
    fn uncaptured_backtrace_writes_nothing() {
        let mut out = Vec::new();
        format_backtrace_frames(&Backtrace::disabled(), &mut out);
        assert!(out.is_empty());
    }

    #[test]
    fn cause_strips_annotations_without_mutating_original() {
        let base = normalize(
            "Data truncated for column '%s' at row %d",
            [rfc_code_text("types:1265"), mysql_error_code(1265)],
        );
        let wrapped = annotate(base.clone(), "convert to MySQL enum failed: item z");
        assert_eq!(
            String::from_utf8_lossy(&wrapped.error()),
            "convert to MySQL enum failed: item z: [types:1265]Data truncated for column '%s' at row %d"
        );
        let unwrapped = cause(&wrapped);
        assert_eq!(
            String::from_utf8_lossy(&unwrapped.error()),
            "[types:1265]Data truncated for column '%s' at row %d"
        );
        assert!(base.equal(&wrapped));
        assert!(base.equal(&unwrapped));
        // Original annotated error stays intact.
        assert!(
            String::from_utf8_lossy(&wrapped.error())
                .starts_with("convert to MySQL enum failed: item z: ")
        );
    }
}

#[cfg(test)]
mod no_stack_tests {
    use super::*;

    /// `TestNewNoStackError` / `TestNewNoStackErrorf` of pingcap/errors: no stack until `Trace`.
    #[test]
    fn no_stack_error_gets_its_stack_from_trace() {
        let err = new_no_stack_errorf("test error %s", &["yes".into()]);
        assert_eq!(err.error(), b"test error yes");
        assert!(!err.has_stack());
        assert_eq!(err.error_verbose(), b"test error yes");

        let traced = err.trace();
        assert!(traced.has_stack());
        assert!(traced.error_verbose().starts_with(b"test error yes\n"));

        assert!(new("test error").has_stack());
    }
}
