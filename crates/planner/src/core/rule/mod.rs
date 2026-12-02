//! Go package `pkg/planner/core/rule`.
//!
//! The logical rule flags (`logical_rules.go`). The rules themselves and the rule
//! framework are the optimizer driver's (D09.13).

pub mod logical_rules;
pub mod rule_build_key_info;
pub mod rule_constant_propagation;
pub mod rule_prune_indexes;
pub mod util;
