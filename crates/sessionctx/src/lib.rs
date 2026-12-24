//! Port of Go TiDB v8.5.8 `pkg/sessionctx` (blocks D00.1, D05.1, D05.2). N0 rank 7.
//!
//! So far: block D05.1, the system variable registry and validation (`variable`, N8 §3.1);
//! block D00.1 part 1: `errctx` and `stmtctx` (warnings, error levels, type flags);
//! part 2a: the expression context interfaces (`exprctx`), the optional property provider set
//! (`expropt`), the static expression contexts (`exprstatic`) and the ranger types (`ranger`);
//! part 2b: the concrete optional property providers (`expropt`), the planner context
//! (`planctx`), `PlanCounterTp` (`planbase`) and the
//! session context keys (`context`).
//! Block D13.0: the statement hint data `StmtHints` (`hint`), embedded in the statement
//! context (the rest of `pkg/util/hint` is D13.3 in `tidb-planner`).

#![deny(unsafe_code)]

pub mod context;
pub mod cursor;
pub mod debugtrace;
pub mod distsql_ctx;
pub mod errctx;
pub mod exprctx;
pub mod expropt;
pub mod exprstatic;
pub mod gcutil;
pub mod globalconn;
pub mod hint;
pub mod kvcache;
pub mod password_validation;
pub mod planbase;
pub mod planctx;
pub mod ranger;
pub mod session_binding;
pub mod session_mgr;
pub mod sessionstates;
pub mod stmtctx;
pub mod topsql_state;
pub mod txninfo;
pub mod variable;
