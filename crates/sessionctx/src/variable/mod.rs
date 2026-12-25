//! Port of Go TiDB v8.5.8 `pkg/sessionctx/variable`: block D05.1 (system variable
//! definitions and validation, N8 §3.1). The session variables (session.go, slow_log.go)
//! are block D05.2; `session` here is the stub of the part D05.1 uses.

mod concurrency;
pub mod error;
pub mod expr_vars;
pub mod hook_state;
pub(crate) mod hooks;
pub mod joinversion;
pub mod lazy_text;
pub mod ldap_state;
pub mod names;
pub mod plan_cache_params;
pub mod removed;
pub mod sequence_state;
pub mod session;
pub mod session_fields;
pub(crate) mod session_hooks;
mod session_hooks_b2;
mod session_hooks_ext;
mod session_hooks_gc;
mod session_hooks_global;
mod session_hooks_state;
pub mod session_methods;
pub mod session_state;
pub(crate) mod setvar_affect;
pub mod slow_log;
pub mod slow_log_rules;
pub mod statusvar;
mod systems;
pub mod sysvar_data;
pub mod tidb_defs;
pub mod tidb_vars;
pub(crate) mod timeparse;
pub mod uservars;
pub(crate) mod util;
#[allow(clippy::module_inception)]
pub mod variable;
pub mod varsutil;

/// `oracle.GoTimeToTS` (client-go), shared with the stale-read ts calculation (D05.4).
pub use session_hooks_state::go_time_to_ts;
pub use variable::*;
