//! Parser context passed to every action (`%parse-param p: &'input Ctx`).
//!
//! Replaces goyacc's `parser.*` fields (charset/collation/mode flags) and the
//! `yylex.AppendError` / `AppendWarn` side channels.
use std::cell::{Cell, RefCell};

/// An error or warning reported by a semantic action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// Message, worded like TiDB's.
    pub msg: String,
    /// Byte offset into the SQL text.
    pub pos: usize,
    /// The MySQL error code of the TiDB error the Go action appends (for example
    /// `ErrUnknownCharacterSet`, 1115), which Go's `util.SyntaxError` passes to the client
    /// unchanged. `0` for a plain error, which `util.SyntaxError` wraps as `ErrParse` (1064).
    pub code: u16,
    /// For an error made by `Scanner.Errorf` (a grammar action's `yylex.Errorf`), the scanner
    /// position when the action ran, which Go's message carries as `line L column C near
    /// "..."`. `None` for any other diagnostic, and for a warning in [`crate::ParseOutput`]: an
    /// `Errorf` error turned into a warning (`lastErrorAsWarn`) gets its whole `Errorf` text
    /// in `msg` and `raw_msg` when the parse ends.
    pub scan: Option<ScanPos>,
    /// The exact bytes of the message when they may not be UTF-8: the whole `Scanner.Errorf`
    /// text of a warning, whose `near "..."` part is the raw SQL (Go keeps those bytes, for
    /// example under a gbk client charset). `msg` then holds the same text with invalid UTF-8
    /// replaced. `None` for any other diagnostic, whose message is `msg`.
    pub raw_msg: Option<Vec<u8>>,
    /// The `terror` class of the TiDB error (Go `terror.ErrClass`), which decides the MySQL
    /// code the client sees ([`Diagnostic::code`] must be registered for the class, otherwise
    /// it is `ErrUnknown`, 1105). `ClassParser` for the parser's own errors and warnings;
    /// `ClassTypes` for `types.ErrTruncatedWrongValue` and `types.ErrIllegalValueForType` of
    /// the literal conversions, `ClassDDL` for `charset.ErrUnknownCollation` and
    /// `ast.ErrUnknownCharacterSet`.
    pub class: tidb_base::terror::ErrClass,
}

impl Diagnostic {
    /// The message as Go has it: [`Diagnostic::raw_msg`] when set, else `msg`.
    // glue: byte view of a Go error message carried as String plus raw bytes
    pub fn msg_bytes(&self) -> &[u8] {
        self.raw_msg.as_deref().unwrap_or(self.msg.as_bytes())
    }
}

/// The scanner state `Scanner.Errorf` (`pkg/parser/lexer.go:131-141`) reads. goyacc reads the
/// lookahead before every reduction, so while an action runs the scanner has just returned the
/// token after the rule (end of input at the end).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanPos {
    /// `s.lastScanOffset`: byte offset of the lookahead token, where `near "..."` starts.
    pub last_scan_offset: usize,
    /// `s.r.p.Offset`: byte offset right after the lookahead token, which gives `line` and
    /// `column`.
    pub offset: usize,
}

// Fields and methods not used by the hand-ported actions yet are kept: they are the targets of
// goyacc's `parser.charset`/`parser.collation`, `SetMariaDB` and `AppendWarn` in the actions
// still to be ported.
#[derive(Default)]
#[allow(dead_code)]
pub struct Ctx {
    pub charset: &'static str,
    pub collation: &'static str,
    /// Parser-mode flags (goyacc: `parser.lexer.GetSQLMode()`, `EnableWindowFunc`, `SetMariaDB`).
    pub mariadb: bool,
    pub window_funcs: bool,
    pub sql_mode: tidb_base::mysql::SQLMode,
    /// `yylex.AppendError(e)` lands here.
    pub errors: RefCell<Vec<Diagnostic>>,
    /// `parser.lastErrorAsWarn()` / `AppendWarn` lands here.
    pub warnings: RefCell<Vec<Diagnostic>>,
    /// goyacc `parser.explicitCharset`: set by `CastType` (CHAR ... CHARSET x), consumed and
    /// reset by the enclosing CAST/CONVERT action.
    pub explicit_charset: Cell<bool>,
    /// Set by an action that did `return 1` in goyacc. The driver checks it after every
    /// reduction and stops immediately, like goyacc.
    pub abort: Cell<bool>,
    /// How many parameter markers (`?`) the actions built, over the whole input. No Go
    /// counterpart: PREPARE compares it with the markers its AST walk finds (#356).
    pub param_markers: Cell<usize>,
    /// The scanner position `Scanner.Errorf` reads; the driver sets it before every reduction.
    pub scan: Cell<ScanPos>,
}

impl Ctx {
    pub fn new() -> Self {
        Ctx {
            charset: "utf8mb4",
            collation: "utf8mb4_bin",
            ..Default::default()
        }
    }
    /// goyacc `yylex.AppendError(terr.GenWithStackByArgs(..)); return 1` for a TiDB error of
    /// MySQL code `code` (see [`Diagnostic::code`]).
    pub fn fail_code(&self, code: u16, msg: impl Into<String>, pos: usize) {
        self.fail_code_of_class(tidb_base::terror::ClassParser, code, msg, pos);
    }
    /// [`Ctx::fail_code`] for a TiDB error of another `terror` class than `ClassParser` (see
    /// [`Diagnostic::class`]).
    pub fn fail_code_of_class(
        &self,
        class: tidb_base::terror::ErrClass,
        code: u16,
        msg: impl Into<String>,
        pos: usize,
    ) {
        self.errors.borrow_mut().push(Diagnostic {
            msg: msg.into(),
            pos,
            code,
            scan: None,
            raw_msg: None,
            class,
        });
        self.abort.set(true);
    }
    /// goyacc `yylex.AppendError(terr.GenWithStackByArgs(..))` without `return 1`, for a TiDB
    /// error of MySQL code `code` (see [`Diagnostic::code`]).
    pub fn error_code(&self, code: u16, msg: impl Into<String>, pos: usize) {
        self.errors.borrow_mut().push(Diagnostic {
            msg: msg.into(),
            pos,
            code,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        });
    }
    /// goyacc `yylex.AppendError(yylex.Errorf(format, a...)); return 1`.
    pub fn fail_errorf(&self, msg: impl Into<String>) {
        self.append_errorf(msg);
        self.abort.set(true);
    }
    /// goyacc `yylex.AppendError(yylex.Errorf(format, a...))` without `return 1`: the parse
    /// continues but fails. `msg` is the `fmt.Sprintf(format, a...)` part; the position text is
    /// added from [`Diagnostic::scan`] when the error is formatted (`format_parse_error_parts`).
    pub fn append_errorf(&self, msg: impl Into<String>) {
        let scan = self.scan.get();
        self.errors.borrow_mut().push(Diagnostic {
            msg: msg.into(),
            pos: scan.last_scan_offset,
            code: 0,
            scan: Some(scan),
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        });
    }
    /// goyacc `parser.lastErrorAsWarn()` (`pkg/parser/lexer.go:1041-1050`): the last appended
    /// error becomes a warning, so the parse does not fail on it. Go skips a
    /// `parserDepthLimitError`, which only its scanner appends (`lexer.go:346`); `errors` holds
    /// grammar-action errors only, so that branch never applies here.
    // go: pkg/parser/lexer.go Scanner.lastErrorAsWarn L2 (called as Parser.lastErrorAsWarn, yy_parser.go:195-197)
    pub fn last_error_as_warn(&self) {
        let last = self.errors.borrow_mut().pop();
        if let Some(e) = last {
            self.warnings.borrow_mut().push(e);
        }
    }
    #[allow(dead_code)]
    pub fn warn(&self, msg: impl Into<String>, pos: usize) {
        self.warnings.borrow_mut().push(Diagnostic {
            msg: msg.into(),
            pos,
            code: 0,
            scan: None,
            raw_msg: None,
            class: tidb_base::terror::ClassParser,
        });
    }
}

/// The message of the TiDB error `code` with `args`, as `GenWithStackByArgs` formats it: the
/// format of `MySQLErrName` (`Unknown character set: '%-.64s'`).
// glue: the message part of terror ErrClass.NewStd(code).GenWithStackByArgs(args) in a grammar action
pub fn tidb_message(code: u16, args: Vec<tidb_base::gofmt::Arg>) -> String {
    String::from_utf8_lossy(&tidb_base::mysql::new_err(code, args).message).into_owned()
}

/// The message of `GenWithStack(format, args)`: `fmt.Sprintf`.
// glue: the message part of terror Error.GenWithStack(format, args) in a grammar action
pub fn go_sprintf(format: &str, args: Vec<tidb_base::gofmt::Arg>) -> String {
    String::from_utf8_lossy(&tidb_base::gofmt::sprintf(format, &args)).into_owned()
}
