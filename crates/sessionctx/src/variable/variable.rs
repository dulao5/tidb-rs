//! go-file: pkg/sessionctx/variable/variable.go
//!
//! The system variable type, its validation, and the registry (N8 §3.1).
//!
//! Mapping:
//! - The registry is static (N8 §3.1, option c): the static fields of the 944 variables are
//!   generated from Go ([`super::sysvar_data`]), the hooks are hand-written functions
//!   ([`super::hooks`]). Go's `sysVars` map plus `RegisterSysVar` becomes a table built once,
//!   plus the instance overlay of `SetSysVar` (N8 §3.1 item 4, L2).
//! - Go's closures are `fn` pointers. A Go hook returns `(string, error)` and both are used
//!   (`Validate` returns the value next to an error): [`ValResult`] keeps both.
//! - Only `Validation` hooks are ported in D05.1. `SetSession` / `SetGlobal` / `GetSession` /
//!   `GetGlobal` / `GetStateValue` need the session state of block D05.2; the registry records
//!   which of them Go has (`go_hooks`) so that D05.2 can check its table against Go's.

// Go names for constants (M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::gostd;
use tidb_base::mysql;
use tidb_types::datum::Datum;

use super::error::*;
use super::hooks;
use super::session::SessionVars;
use super::sysvar_data::SYSVAR_DATA;
use super::timeparse;

/// ScopeFlag is for system variable whether can be changed in global/session dynamically or not.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Hash)]
pub struct ScopeFlag(pub u8);

/// TypeFlag is the SysVar type, which doesn't exactly match MySQL types.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub struct TypeFlag(pub u8);

/// ScopeNone means the system variable can not be changed dynamically.
pub const ScopeNone: ScopeFlag = ScopeFlag(0);
/// ScopeGlobal means the system variable can be changed globally.
pub const ScopeGlobal: ScopeFlag = ScopeFlag(1 << 0);
/// ScopeSession means the system variable can only be changed in current session.
pub const ScopeSession: ScopeFlag = ScopeFlag(1 << 1);
/// ScopeInstance means it is similar to global but doesn't propagate to other TiDB servers.
pub const ScopeInstance: ScopeFlag = ScopeFlag(1 << 2);

// Go declares the type flags in the same const block as the scopes, after four entries, so
// `iota` starts at 4.
/// TypeStr is the default
pub const TypeStr: TypeFlag = TypeFlag(4);
/// TypeBool for boolean
pub const TypeBool: TypeFlag = TypeFlag(5);
/// TypeInt for integer
pub const TypeInt: TypeFlag = TypeFlag(6);
/// TypeEnum for Enum
pub const TypeEnum: TypeFlag = TypeFlag(7);
/// TypeFloat for Double
pub const TypeFloat: TypeFlag = TypeFlag(8);
/// TypeUnsigned for Unsigned integer
pub const TypeUnsigned: TypeFlag = TypeFlag(9);
/// TypeTime for time of day (a TiDB extension)
pub const TypeTime: TypeFlag = TypeFlag(10);
/// TypeDuration for a golang duration (a TiDB extension)
pub const TypeDuration: TypeFlag = TypeFlag(11);

/// On is the canonical string for ON
pub const On: &str = "ON";
/// Off is the canonical string for OFF
pub const Off: &str = "OFF";
/// Warn means return warnings
pub const Warn: &str = "WARN";
/// IntOnly means enable for int type
pub const IntOnly: &str = "INT_ONLY";
/// Marker is a special log redact behavior
pub const Marker: &str = "MARKER";
/// AssertionStrictStr is a choice of variable TiDBTxnAssertionLevel that means full assertions should be performed,
/// even if the performance might be slowed down.
pub const AssertionStrictStr: &str = "STRICT";
/// AssertionFastStr is a choice of variable TiDBTxnAssertionLevel that means assertions that doesn't affect
/// performance should be performed.
pub const AssertionFastStr: &str = "FAST";
/// AssertionOffStr is a choice of variable TiDBTxnAssertionLevel that means no assertion should be performed.
pub const AssertionOffStr: &str = "OFF";
/// OOMActionCancel constants represents the valid action configurations for OOMAction "CANCEL".
pub const OOMActionCancel: &str = "CANCEL";
/// OOMActionLog constants represents the valid action configurations for OOMAction "LOG".
pub const OOMActionLog: &str = "LOG";
/// TSOClientRPCModeDefault is a choice of variable TiDBTSOClientRPCMode.
pub const TSOClientRPCModeDefault: &str = "DEFAULT";
/// TSOClientRPCModeParallel is a choice of variable TiDBTSOClientRPCMode.
pub const TSOClientRPCModeParallel: &str = "PARALLEL";
/// TSOClientRPCModeParallelFast is a choice of variable TiDBTSOClientRPCMode.
pub const TSOClientRPCModeParallelFast: &str = "PARALLEL-FAST";
/// Global config name list.
pub const GlobalConfigEnableTopSQL: &str = "enable_resource_metering";
/// Global config name list.
pub const GlobalConfigSourceID: &str = "source_id";

impl std::fmt::Display for ScopeFlag {
    // go: ScopeFlag.String L1
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = *self;
        if s == ScopeNone {
            return f.write_str("NONE");
        }
        let mut scopes: Vec<&str> = Vec::new();
        if s.0 & ScopeSession.0 != 0 {
            scopes.push("SESSION");
        }
        if s.0 & ScopeGlobal.0 != 0 {
            scopes.push("GLOBAL");
        }
        if s.0 & ScopeInstance.0 != 0 {
            scopes.push("INSTANCE");
        }
        f.write_str(&scopes.join(","))
    }
}

/// The result of a validation: Go returns the value and the error together (`return
/// normalizedValue, err`) and callers use the value even when there is an error.
pub type ValResult = (String, Result<(), Error>);

/// `SysVar.Validation`: a callback after the type validation has been performed, but before
/// the Set function (`(vars, normalizedValue, originalValue, scope)`).
pub type ValidationFn = fn(&mut SessionVars, &str, &str, ScopeFlag) -> ValResult;

/// `SysVar.SetSession`: called after validation but before updating systems[]
/// (`func(*SessionVars, string) error`).
pub type SetSessionFn = fn(&mut SessionVars, &str) -> Result<(), Error>;
/// `SysVar.SetGlobal`: called after validation (`func(context.Context, *SessionVars, string)
/// error`; the context is not used by the read-path hooks).
pub type SetGlobalFn = fn(&mut SessionVars, &str) -> Result<(), Error>;
/// `SysVar.GetSession`: returns the session value instead of systems[] (`func(*SessionVars)
/// (string, error)`).
pub type GetSessionFn = fn(&mut SessionVars) -> Result<String, Error>;
/// `SysVar.GetGlobal`: returns the global value instead of the accessor's (`func(context.Context,
/// *SessionVars) (string, error)`).
pub type GetGlobalFn = fn(&mut SessionVars) -> Result<String, Error>;
/// `SysVar.GetStateValue`: the value kept in the session states (`func(*SessionVars) (string,
/// bool, error)`).
pub type GetStateValueFn = fn(&mut SessionVars) -> Result<(String, bool), Error>;

// ---------------------------------------------------------------- generated table

/// `SysVarData.flags`: the boolean fields of `SysVar`.
pub const FLAG_AUTO_CONVERT_NEGATIVE_BOOL: u16 = 1 << 0;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_READ_ONLY: u16 = 1 << 1;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_ALLOW_EMPTY: u16 = 1 << 2;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_ALLOW_EMPTY_ALL: u16 = 1 << 3;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_ALLOW_AUTO_VALUE: u16 = 1 << 4;
/// `IsHintUpdatableVerified` as `setHintUpdatable` left it after init.
pub const FLAG_HINT_UPDATABLE_VERIFIED: u16 = 1 << 5;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_HIDDEN: u16 = 1 << 6;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_DEPENDED: u16 = 1 << 7;
/// See [`FLAG_AUTO_CONVERT_NEGATIVE_BOOL`].
pub const FLAG_SKIP_INIT: u16 = 1 << 8;
/// Set for every entry of `noopSysVars` (variable.go init).
pub const FLAG_IS_NOOP: u16 = 1 << 9;

/// `SysVarData.hooks`: which hook fields Go's entry has.
pub const HOOK_VALIDATION: u8 = 1 << 0;
/// See [`HOOK_VALIDATION`].
pub const HOOK_SET_SESSION: u8 = 1 << 1;
/// See [`HOOK_VALIDATION`].
pub const HOOK_SET_GLOBAL: u8 = 1 << 2;
/// See [`HOOK_VALIDATION`].
pub const HOOK_GET_SESSION: u8 = 1 << 3;
/// See [`HOOK_VALIDATION`].
pub const HOOK_GET_GLOBAL: u8 = 1 << 4;
/// See [`HOOK_VALIDATION`].
pub const HOOK_GET_STATE_VALUE: u8 = 1 << 5;
/// See [`HOOK_VALIDATION`].
pub const HOOK_REQUIRE_DYNAMIC_PRIVILEGES: u8 = 1 << 6;

/// One entry of the generated table: the static fields of a Go `*SysVar` after init.
pub struct SysVarData {
    /// Go file of the entry (`sysvar.go` or `noop.go`).
    pub go_file: &'static str,
    /// Go line of the entry.
    pub go_line: u32,
    /// Scope is for whether can be changed or not
    pub scope: ScopeFlag,
    /// Name is the variable name.
    pub name: &'static str,
    /// Value is the variable value (as evaluated by Go's init on the generating host).
    pub value: &'static str,
    /// The Go expression of a value that depends on the build target or the loaded config.
    pub computed: Option<&'static str>,
    /// Type is the MySQL type (optional)
    pub typ: TypeFlag,
    /// MinValue will automatically be validated when specified (optional)
    pub min_value: i64,
    /// MaxValue will automatically be validated when specified (optional)
    pub max_value: u64,
    /// PossibleValues applies to ENUM type
    pub possible_values: &'static [&'static str],
    /// Aliases is a list of sysvars that should also be updated when this sysvar is updated.
    pub aliases: &'static [&'static str],
    /// GlobalConfigName is the global config name of this global variable.
    pub global_config_name: &'static str,
    /// `FLAG_*`.
    pub flags: u16,
    /// `HOOK_*`.
    pub hooks: u8,
}

// ---------------------------------------------------------------- SysVar

/// SysVar is for system variable.
/// All the fields of SysVar should be READ ONLY after created.
#[derive(Clone, Debug)]
pub struct SysVar {
    /// Scope is for whether can be changed or not
    pub scope: ScopeFlag,
    /// Name is the variable name.
    pub name: &'static str,
    /// Value is the variable value.
    pub value: String,
    /// Type is the MySQL type (optional)
    pub typ: TypeFlag,
    /// MinValue will automatically be validated when specified (optional)
    pub min_value: i64,
    /// MaxValue will automatically be validated when specified (optional)
    pub max_value: u64,
    /// AutoConvertNegativeBool applies to boolean types (optional)
    pub auto_convert_negative_bool: bool,
    /// ReadOnly applies to all types
    pub read_only: bool,
    /// PossibleValues applies to ENUM type
    pub possible_values: &'static [&'static str],
    /// AllowEmpty is a special TiDB behavior which means "read value from config" (do not use)
    pub allow_empty: bool,
    /// AllowEmptyAll is a special behavior that only applies to TiDBCapturePlanBaseline, TiDBTxnMode (do not use)
    pub allow_empty_all: bool,
    /// AllowAutoValue means that the special value "-1" is permitted, even when outside of range.
    pub allow_auto_value: bool,
    /// Validation is a callback after the type validation has been performed, but before the Set function
    pub validation: Option<ValidationFn>,
    /// IsHintUpdatableVerified indicate whether we've confirmed that SET_VAR() hint is worked for this hint.
    pub is_hint_updatable_verified: bool,
    /// Deprecated: Hidden previously meant that the variable still responds to SET but doesn't show up in SHOW VARIABLES
    pub hidden: bool,
    /// Aliases is a list of sysvars that should also be updated when this sysvar is updated.
    pub aliases: &'static [&'static str],
    /// Depended indicates whether other variables depend on this one.
    pub depended: bool,
    /// skipInit defines if the sysvar should be loaded into the session on init.
    pub(crate) skip_init: bool,
    /// IsNoop defines if the sysvar is a noop included for MySQL compatibility
    pub is_noop: bool,
    /// GlobalConfigName is the global config name of this global variable.
    pub global_config_name: &'static str,
    /// SetSession is called after validation but before updating systems[]. It also doesn't
    /// return an error, it modifies the session variables.
    pub set_session: Option<SetSessionFn>,
    /// SetGlobal is called after validation
    pub set_global: Option<SetGlobalFn>,
    /// GetSession is a getter for the session value (instead of systems[]).
    pub get_session: Option<GetSessionFn>,
    /// GetGlobal is a getter for the global value (instead of the accessor).
    pub get_global: Option<GetGlobalFn>,
    /// GetStateValue gets the value for session states, which is used for migrating sessions.
    pub get_state_value: Option<GetStateValueFn>,
    /// The `HOOK_*` hooks Go's entry has.
    pub go_hooks: u8,
    /// Go source position of the entry (`file:line`), for diagnostics.
    pub go_pos: (&'static str, u32),
}

/// `localDayTimeFormat` / `FullDayTimeFormat`.
const localDayTimeFormat: &str = "15:04";
/// FullDayTimeFormat is the full format of analyze start time and end time.
pub const FullDayTimeFormat: &str = "15:04 -0700";

impl SysVar {
    /// HasNoneScope returns true if the scope for the sysVar is None.
    // go: SysVar.HasNoneScope L1
    pub fn has_none_scope(&self) -> bool {
        self.scope == ScopeNone
    }

    /// HasSessionScope returns true if the scope for the sysVar includes session.
    // go: SysVar.HasSessionScope L1
    pub fn has_session_scope(&self) -> bool {
        self.scope.0 & ScopeSession.0 != 0
    }

    /// HasGlobalScope returns true if the scope for the sysVar includes global.
    // go: SysVar.HasGlobalScope L1
    pub fn has_global_scope(&self) -> bool {
        self.scope.0 & ScopeGlobal.0 != 0
    }

    /// HasInstanceScope returns true if the scope for the sysVar includes instance
    // go: SysVar.HasInstanceScope L1
    pub fn has_instance_scope(&self) -> bool {
        self.scope.0 & ScopeInstance.0 != 0
    }

    /// Validate checks if system variable satisfies specific restriction.
    // go: SysVar.Validate L2 (ruling R44: rejects 'learner' / ordinal 6 of tidb_replica_read with 1235 because client-rust intentionally omits Learner; D14.2 spec §5.4: rejects a tidb_slow_log_rules value naming an uncollected field with 1235)
    pub fn validate(&self, vars: &mut SessionVars, value: &str, scope: ScopeFlag) -> ValResult {
        // Check that the scope is correct first.
        if let Err(err) = self.validate_scope(scope) {
            return (value.to_owned(), Err(err));
        }
        // Normalize the value and apply validation based on type.
        // i.e. TypeBool converts 1/on/ON to ON.
        let (normalized_value, err) = self.validate_from_type(vars, value, scope);
        if err.is_err() {
            return (normalized_value, err);
        }
        // Constitution Art. 5 / specs/D07.1-store/client-go-parity.md §3.1.4 (ruling R44):
        // client-rust intentionally omits `Learner` replica read (all 6 other modes — `leader`,
        // `prefer-leader`, `follower`, `leader-and-follower`, `closest-replicas`, `closest-adaptive`
        // and ordinals `0..=5` — are implemented). Reject `learner` (`6`) at SET validation time
        // with 1235 instead of accepting it and silently routing reads to the leader, while
        // preserving 1231 from `validate_from_type` for invalid values.
        if self.name == "tidb_replica_read" && normalized_value == "learner" {
            let err = ErrNotSupportedYet.gen_with_stack_by_args(vec![Arg::from(
                "tidb_replica_read='learner' ('learner' is not supported)",
            )]);
            return (normalized_value, Err(err));
        }
        // D14.2 spec §5.4: a `SET` on tidb-rs of a slow log rule on a field tidb-rs does
        // not collect returns 1235. Only here, the strict validation of a `SET`: the relaxed
        // validation of a value loaded from the cluster (session load, the sysvar cache
        // rebuild) accepts it as Go does, and the statement boundary stops what it would judge.
        if self.name == "tidb_slow_log_rules"
            && let Err(err) = super::slow_log_rules::check_slow_log_rules_value_collected(
                &normalized_value,
                scope,
            )
        {
            return (normalized_value, Err(err));
        }
        // If type validation was successful, call the (optional) validation function
        if let Some(validation) = self.validation {
            return validation(vars, &normalized_value, value, scope);
        }
        (normalized_value, Ok(()))
    }

    /// ValidateFromType provides automatic validation based on the SysVar's type
    // go: SysVar.ValidateFromType L1
    pub fn validate_from_type(
        &self,
        vars: &mut SessionVars,
        value: &str,
        scope: ScopeFlag,
    ) -> ValResult {
        // Some sysvars in TiDB have a special behavior where the empty string means
        // "use the config file value". This needs to be cleaned up once the behavior
        // for instance variables is determined.
        if value.is_empty() && ((self.allow_empty && scope == ScopeSession) || self.allow_empty_all)
        {
            return (value.to_owned(), Ok(()));
        }
        // Provide validation using the SysVar struct
        match self.typ {
            TypeUnsigned => self.check_uint64_system_var(value, vars),
            TypeInt => self.check_int64_system_var(value, vars),
            TypeBool => self.check_bool_system_var(value, vars),
            TypeFloat => self.check_float_system_var(value, vars),
            TypeEnum => self.check_enum_system_var(value, vars),
            TypeTime => self.check_time_system_var(value, vars),
            TypeDuration => self.check_duration_system_var(value, vars),
            _ => (value.to_owned(), Ok(())), // typeString
        }
    }

    /// Check whether `scope` is permitted for writing this system variable.
    // go: SysVar.validateScope L1
    pub fn validate_scope(&self, scope: ScopeFlag) -> Result<(), Error> {
        if self.read_only || self.scope == ScopeNone {
            return Err(
                ErrIncorrectScope.fast_gen_by_args(vec![self.name.into(), "read only".into()])
            );
        }
        if scope == ScopeGlobal && !(self.has_global_scope() || self.has_instance_scope()) {
            return Err(errLocalVariable.fast_gen_by_args(vec![self.name.into()]));
        }
        if scope == ScopeSession && !self.has_session_scope() {
            return Err(errGlobalVariable.fast_gen_by_args(vec![self.name.into()]));
        }
        Ok(())
    }

    /// GetGlobalFromHook calls the GetGlobal func if it exists.
    // go: SysVar.GetGlobalFromHook L2 (no context argument; bypasses process-wide atomics when GlobalVarAccessor::uses_cached_globals is true, #539)
    pub fn get_global_from_hook(&self, s: &mut SessionVars) -> Result<String, Error> {
        // Call the Getter if there is one defined.
        if let Some(get_global) = self.get_global {
            if s.global_vars_accessor.uses_cached_globals()
                && self.has_global_scope()
                && !self.skip_sysvar_cache()
                // `tidb_slow_log_max_per_sec`'s GetGlobal hook reads the cached global value and
                // converts stored `"0"` via `int(rate.Inf)` matching Go (1000000 on arm64, 0 on amd64).
                && self.name != "tidb_slow_log_max_per_sec"
            {
                let val = s.global_vars_accessor.get_global_sys_var(self.name)?;
                return Ok(self.redact_cached_global(val));
            }
            let val = get_global(s)?;
            // Ensure that the results from the getter are validated
            // Since some are read directly from tables.
            return Ok(self.validate_with_relaxed_validation(s, &val, ScopeGlobal));
        }
        if self.has_none_scope() {
            return Ok(self.value.clone());
        }
        s.global_vars_accessor.get_global_sys_var(self.name)
    }

    /// Apply Go's `GetGlobal` redaction/masking when returning a cluster-cached global value
    /// directly without invoking the process-state `GetGlobal` hook.
    // glue: mirrors masking/redaction in gg_authentication_ldap_*_bind_root_pwd and gg_tidb_cloud_storage_uri
    fn redact_cached_global(&self, val: String) -> String {
        if val.is_empty() {
            return val;
        }
        match self.name {
            "authentication_ldap_sasl_bind_root_pwd"
            | "authentication_ldap_simple_bind_root_pwd" => {
                super::session_hooks_ext::MaskPwd.to_owned()
            }
            "tidb_cloud_storage_uri" => tidb_parser::ast_misc::redact_url(&val),
            _ => val,
        }
    }

    /// GetSessionFromHook calls the GetSession func if it exists.
    // go: SysVar.GetSessionFromHook L1
    pub fn get_session_from_hook(&self, s: &mut SessionVars) -> Result<String, Error> {
        if self.has_none_scope() {
            return Ok(self.value.clone());
        }
        // Call the Getter if there is one defined.
        if let Some(get_session) = self.get_session {
            let val = get_session(s)?;
            // Ensure that the results from the getter are validated
            // Since some are read directly from tables.
            return Ok(self.validate_with_relaxed_validation(s, &val, ScopeSession));
        }
        match s.systems.get(self.name) {
            Some(val) => Ok(val.clone()),
            None => Err(tidb_base::errors::new("sysvar has not yet loaded")),
        }
    }

    /// SetSessionFromHook calls the SetSession func if it exists.
    // go: SysVar.SetSessionFromHook L1
    pub fn set_session_from_hook(&self, s: &mut SessionVars, val: &str) -> Result<(), Error> {
        if let Some(set_session) = self.set_session {
            set_session(s, val)?;
        }
        s.systems.insert(self.name.to_owned(), val.to_owned());

        // Call the Set function on all the aliases for this sysVar
        // Skipping the validation function, and not calling aliases of
        // aliases. By skipping the validation function it means that things
        // like duplicate warnings should not appear.

        for alias_name in self.aliases {
            let alias_sv = get_sys_var(alias_name).expect("alias of a registered sysvar");
            if let Some(set_session) = alias_sv.set_session {
                set_session(s, val)?;
            }
            s.systems.insert(alias_sv.name.to_owned(), val.to_owned());
        }
        Ok(())
    }

    /// SetGlobalFromHook calls the SetGlobal func if it exists.
    // go: SysVar.SetGlobalFromHook L2 (no context argument)
    pub fn set_global_from_hook(
        &self,
        s: &mut SessionVars,
        val: &str,
        skip_aliases: bool,
    ) -> Result<(), Error> {
        if let Some(set_global) = self.set_global {
            return set_global(s, val);
        }

        // Call the SetGlobalSysVarOnly function on all the aliases for this sysVar
        // which skips the validation function and when SetGlobalFromHook is called again
        // it will be with skipAliases=true. This helps break recursion because
        // most aliases are reciprocal.

        if !skip_aliases {
            for alias_name in self.aliases {
                s.global_vars_accessor
                    .set_global_sys_var_only(alias_name, val, true)?;
            }
        }
        Ok(())
    }

    /// ValidateWithRelaxedValidation normalizes values but can not return errors.
    /// Normalization+validation needs to be applied when reading values because older versions of TiDB
    /// may be less sophisticated in normalizing values. But errors should be caught and handled,
    /// because otherwise there will be upgrade issues.
    // go: SysVar.ValidateWithRelaxedValidation L1
    pub fn validate_with_relaxed_validation(
        &self,
        vars: &mut SessionVars,
        value: &str,
        scope: ScopeFlag,
    ) -> String {
        let warns = vars.stmt_ctx().get_warnings();
        let normalized_value = (|| {
            let (normalized_value, err) = self.validate_from_type(vars, value, scope);
            if err.is_err() {
                return normalized_value;
            }
            if let Some(validation) = self.validation {
                let (normalized_value, _err) = validation(vars, &normalized_value, value, scope);
                return normalized_value;
            }
            normalized_value
        })();
        vars.stmt_ctx().set_warnings(warns); // RelaxedValidation = trim warnings too.
        normalized_value
    }

    // go: SysVar.checkTimeSystemVar L1
    fn check_time_system_var(&self, value: &str, vars: &mut SessionVars) -> ValResult {
        let loc = vars.location();
        let parsed = if value.len() <= localDayTimeFormat.len() {
            timeparse::parse_day_time(localDayTimeFormat, value, &loc)
        } else {
            timeparse::parse_day_time(FullDayTimeFormat, value, &loc)
        };
        match parsed {
            Err(err) => (String::new(), Err(tidb_base::errors::new(err))),
            // Add a modern date to it, as the timezone shift can differ across the history
            // For example, the Asia/Shanghai refers to +08:05 before 1900
            Ok(t) => (timeparse::format_full_day_time_today(&t), Ok(())),
        }
    }

    // go: SysVar.checkDurationSystemVar L1
    fn check_duration_system_var(&self, value: &str, vars: &mut SessionVars) -> ValResult {
        let d = match gostd::time::parse_duration(value) {
            Ok(d) => d,
            Err(_) => {
                return (
                    value.to_owned(),
                    Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
                );
            }
        };
        // Check for min/max violations
        if d < self.min_value {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (gostd::time::duration_string(self.min_value), Ok(()));
        }
        if (d as u64) > self.max_value {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            // [M-INT] time.Duration(sv.MaxValue): uint64 -> int64 wraps.
            return (gostd::time::duration_string(self.max_value as i64), Ok(()));
        }
        // return a string representation of the duration
        (gostd::time::duration_string(d), Ok(()))
    }

    // go: SysVar.checkUInt64SystemVar L1
    fn check_uint64_system_var(&self, value: &str, vars: &mut SessionVars) -> ValResult {
        if self.allow_auto_value && value == "-1" {
            return (value.to_owned(), Ok(()));
        }
        if value.is_empty() {
            return (
                value.to_owned(),
                Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
            );
        }
        if value.as_bytes()[0] == b'-' {
            let (_, err) = tidb_types::gostd::parse_int(value.as_bytes(), 64);
            if err.is_err() {
                return (
                    value.to_owned(),
                    Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
                );
            }
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.min_value.to_string(), Ok(()));
        }
        let (val, err) = tidb_types::gostd::parse_uint(value.as_bytes(), 64);
        if err.is_err() {
            return (
                value.to_owned(),
                Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
            );
        }
        // [M-INT] uint64(sv.MinValue)
        if val < self.min_value as u64 {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.min_value.to_string(), Ok(()));
        }
        if val > self.max_value {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.max_value.to_string(), Ok(()));
        }
        (value.to_owned(), Ok(()))
    }

    // go: SysVar.checkInt64SystemVar L1
    fn check_int64_system_var(&self, value: &str, vars: &mut SessionVars) -> ValResult {
        if self.allow_auto_value && value == "-1" {
            return (value.to_owned(), Ok(()));
        }
        let (val, err) = tidb_types::gostd::parse_int(value.as_bytes(), 64);
        if err.is_err() {
            return (
                value.to_owned(),
                Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
            );
        }
        if val < self.min_value {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.min_value.to_string(), Ok(()));
        }
        // [M-INT] int64(sv.MaxValue) wraps for values above MaxInt64.
        if val > self.max_value as i64 {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.max_value.to_string(), Ok(()));
        }
        (value.to_owned(), Ok(()))
    }

    // go: SysVar.checkEnumSystemVar L1
    fn check_enum_system_var(&self, value: &str, _vars: &mut SessionVars) -> ValResult {
        // The value could be either a string or the ordinal position in the PossibleValues.
        // This allows for the behavior 0 = OFF, 1 = ON, 2 = DEMAND etc.
        for (i, v) in self.possible_values.iter().enumerate() {
            let i_str = i.to_string();
            if gostd::equal_fold(value, v) || gostd::equal_fold(value, &i_str) {
                return ((*v).to_owned(), Ok(()));
            }
        }
        (
            value.to_owned(),
            Err(ErrWrongValueForVar
                .gen_with_stack_by_args(vec![self.name.into(), Arg::from(value.to_owned())])),
        )
    }

    // go: SysVar.checkFloatSystemVar L1
    fn check_float_system_var(&self, value: &str, vars: &mut SessionVars) -> ValResult {
        if value.is_empty() {
            return (
                value.to_owned(),
                Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
            );
        }
        let val = match parse_float64(value) {
            Ok(v) => v,
            Err(_) => {
                return (
                    value.to_owned(),
                    Err(ErrWrongTypeForVar.gen_with_stack_by_args(vec![self.name.into()])),
                );
            }
        };
        if val < self.min_value as f64 {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.min_value.to_string(), Ok(()));
        }
        if val > self.max_value as f64 {
            vars.stmt_ctx().append_warning(
                ErrTruncatedWrongValue
                    .fast_gen_by_args(vec![self.name.into(), Arg::from(value.to_owned())]),
            );
            return (self.max_value.to_string(), Ok(()));
        }
        (value.to_owned(), Ok(()))
    }

    // go: SysVar.checkBoolSystemVar L1
    fn check_bool_system_var(&self, value: &str, _vars: &mut SessionVars) -> ValResult {
        if gostd::equal_fold(value, "ON") {
            return (On.to_owned(), Ok(()));
        } else if gostd::equal_fold(value, "OFF") {
            return (Off.to_owned(), Ok(()));
        }
        let (val, err) = tidb_types::gostd::parse_int(value.as_bytes(), 64);
        if err.is_ok() {
            // There are two types of conversion rules for integer values.
            // The default only allows 0 || 1, but a subset of values convert any
            // negative integer to 1.
            if !self.auto_convert_negative_bool {
                if val == 0 {
                    return (Off.to_owned(), Ok(()));
                } else if val == 1 {
                    return (On.to_owned(), Ok(()));
                }
            } else if val == 1 || val < 0 {
                return (On.to_owned(), Ok(()));
            } else if val == 0 {
                return (Off.to_owned(), Ok(()));
            }
        }
        (
            value.to_owned(),
            Err(ErrWrongValueForVar
                .gen_with_stack_by_args(vec![self.name.into(), Arg::from(value.to_owned())])),
        )
    }

    /// GetNativeValType attempts to convert the val to the approx MySQL non-string type
    // go: SysVar.GetNativeValType L1
    pub fn get_native_val_type(&self, val: &str) -> (Datum, u8, usize) {
        match self.typ {
            TypeUnsigned => {
                let (u, err) = tidb_types::gostd::parse_uint(val.as_bytes(), 64);
                let u = if err.is_err() { 0 } else { u };
                (
                    tidb_types::datum::new_uint_datum(u),
                    mysql::TypeLonglong,
                    mysql::UnsignedFlag | mysql::BinaryFlag,
                )
            }
            TypeBool => {
                let mut opt_val: i64 = 0; // OFF
                if super::varsutil::tidb_opt_on(val) {
                    opt_val = 1;
                }
                (
                    tidb_types::datum::new_int_datum(opt_val),
                    mysql::TypeLonglong,
                    mysql::BinaryFlag,
                )
            }
            _ => (
                tidb_types::datum::new_string_datum(val),
                mysql::TypeVarString,
                0,
            ),
        }
    }

    /// SkipInit returns true if when a new session is created we should "skip" copying
    /// an initial value to it (and call the SetSession func if it exists)
    // go: SysVar.SkipInit L1
    pub fn skip_init(&self) -> bool {
        if self.skip_init || self.is_noop {
            return true;
        }
        !self.has_session_scope()
    }

    /// SkipSysvarCache returns true if the sysvar should not re-execute on peers
    /// This doesn't make sense for the GC variables because they are based in tikv
    /// tables.
    // go: SysVar.SkipSysvarCache L1
    pub fn skip_sysvar_cache(&self) -> bool {
        use super::names::*;
        matches!(
            self.name,
            TiDBGCEnable
                | TiDBGCRunInterval
                | TiDBGCLifetime
                | TiDBGCConcurrency
                | TiDBGCScanLockMode
                | TiDBExternalTS
        )
    }
}

/// `strconv.ParseFloat(s, 64)` (errors only matter as "not nil").
// go-std: strconv.ParseFloat L1 (bitSize 64)
pub(crate) fn parse_float64(s: &str) -> Result<f64, ()> {
    let (v, err) = tidb_types::gostd::parse_float(s);
    err.map(|()| v).map_err(|_| ())
}

// ---------------------------------------------------------------- registry

/// The static registry: the generated table with the hand-written hooks, indexed by
/// lower-case name (Go's `sysVars` after init).
struct Registry {
    vars: Vec<SysVar>,
    index: HashMap<&'static str, usize>,
}

// go: pkg/sessionctx/variable/variable.go init L2 (the static table instead of RegisterSysVar into a map; IsNoop and setHintUpdatable are generated flags, checked below)
static REGISTRY: LazyLock<Registry> = LazyLock::new(|| {
    let extras = tidb_rs_extra_sysvars();
    let total = SYSVAR_DATA.len() + extras.len();
    let mut vars = Vec::with_capacity(total);
    let mut index = HashMap::with_capacity(total);
    for d in SYSVAR_DATA {
        let sv = sysvar_of(d);
        // variable.go init -> RegisterSysVar (name lower-cased; the names are lower case).
        debug_assert_eq!(sv.name, sv.name.to_lowercase());
        index.insert(sv.name, vars.len());
        vars.push(sv);
    }
    for sv in extras {
        debug_assert_eq!(sv.name, sv.name.to_lowercase());
        debug_assert!(!index.contains_key(sv.name));
        index.insert(sv.name, vars.len());
        vars.push(sv);
    }
    Registry { vars, index }
});

/// Name of the `tidb-rs`-specific global dynamic variable controlling Top SQL sampling
/// percentage (`0.0..=100.0`, default `100.0`; N9 `#116`, ruling `R110`).
pub const TiDBTopSQLSampleRate: &str = "tidb_top_sql_sample_rate";

// glue: N9 (#116) validation hook rejecting non-finite floats (NaN) for tidb_top_sql_sample_rate
fn validate_tidb_top_sql_sample_rate(
    _vars: &mut SessionVars,
    normalized: &str,
    original: &str,
    _scope: ScopeFlag,
) -> ValResult {
    match parse_float64(normalized) {
        Ok(v) if v.is_finite() => (normalized.to_owned(), Ok(())),
        _ => (
            normalized.to_owned(),
            Err(ErrWrongValueForVar.gen_with_stack_by_args(vec![
                TiDBTopSQLSampleRate.into(),
                Arg::from(original.to_owned()),
            ])),
        ),
    }
}

// glue: N9 (#116) SetGlobal hook for tidb_top_sql_sample_rate
fn sg_tidb_top_sql_sample_rate(_vars: &mut SessionVars, s: &str) -> Result<(), Error> {
    let val = parse_float64(s).map_err(|()| {
        ErrWrongTypeForVar.gen_with_stack_by_args(vec![TiDBTopSQLSampleRate.into()])
    })?;
    if !val.is_finite() {
        return Err(ErrWrongValueForVar
            .gen_with_stack_by_args(vec![TiDBTopSQLSampleRate.into(), Arg::from(s.to_owned())]));
    }
    crate::topsql_state::set_top_sql_sample_rate(val);
    Ok(())
}

// glue: N9 (#116) GetGlobal hook for tidb_top_sql_sample_rate
fn gg_tidb_top_sql_sample_rate(_vars: &mut SessionVars) -> Result<String, Error> {
    Ok(gostd::strconv::format_float(
        crate::topsql_state::top_sql_sample_rate(),
        b'g',
        -1,
        64,
    ))
}

/// Hand-written overlay of `tidb-rs`-specific system variables appended to [`REGISTRY`] without
/// modifying the `rsgen`-generated [`SYSVAR_DATA`] table (ruling `R110`, N9 `#116`).
// glue: tidb-rs extra sysvar overlay (keeps sysvar_data.rs and govec sysvar untouched)
fn tidb_rs_extra_sysvars() -> Vec<SysVar> {
    vec![SysVar {
        scope: ScopeGlobal,
        name: TiDBTopSQLSampleRate,
        value: "100".to_owned(),
        typ: TypeFloat,
        min_value: 0,
        max_value: 100,
        auto_convert_negative_bool: false,
        read_only: false,
        possible_values: &[],
        allow_empty: false,
        allow_empty_all: false,
        allow_auto_value: false,
        validation: Some(validate_tidb_top_sql_sample_rate),
        is_hint_updatable_verified: false,
        hidden: false,
        aliases: &[],
        depended: false,
        skip_init: false,
        is_noop: false,
        global_config_name: "",
        set_session: None,
        set_global: Some(sg_tidb_top_sql_sample_rate),
        get_session: None,
        get_global: Some(gg_tidb_top_sql_sample_rate),
        get_state_value: None,
        go_hooks: 0,
        go_pos: ("tidb-rs/N9", 0),
    }]
}

/// The defaults tidb-rs deliberately changes (owner decisions; each is a ruling of
/// `docs/testing/rulings.toml` and a row of `docs/compatibility.md`). The generated table
/// keeps Go's values; the govec registry check maps these back.
///
/// - `tidb_enable_instance_plan_cache`: `ON` (Go `OFF`): the instance-level plan cache is the
///   only plan cache of tidb-rs (the plan-cache exception A3, decision 1; ruling R14).
pub const TIDB_RS_DEFAULT_OVERRIDES: &[(&str, &str)] = &[("tidb_enable_instance_plan_cache", "ON")];

/// The value of an entry whose Go value depends on the build target, or whose default
/// tidb-rs changes ([`TIDB_RS_DEFAULT_OVERRIDES`]).
// glue: runtime.GOOS / runtime.GOARCH of the Go build, for this Rust build
fn computed_value(d: &SysVarData) -> String {
    if let Some((_, v)) = TIDB_RS_DEFAULT_OVERRIDES.iter().find(|(n, _)| *n == d.name) {
        return (*v).to_owned();
    }
    if d.name == super::names::TiDBServerMemoryLimit {
        // Go `serverMemoryLimitDefaultValue` (`pkg/sessionctx/variable/tidb_vars.go:1885-1891`):
        // default to "80%" only when `memory.MemTotal()` succeeds and is non-zero, else "0".
        return if tidb_memory::meminfo::mem_total().is_ok_and(|total| total != 0) {
            "80%".to_owned()
        } else {
            "0".to_owned()
        };
    }
    match d.computed {
        Some("runtime.GOOS") => go_goos().to_owned(),
        Some("runtime.GOARCH") => go_goarch().to_owned(),
        // Values from config.GetGlobalConfig() are the default config's (Go evaluates them in
        // the package initializer, before the config file is loaded).
        _ => d.value.to_owned(),
    }
}

/// `runtime.GOOS` for the target of this build.
// glue: Rust target_os -> Go GOOS
pub fn go_goos() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        os => os,
    }
}

/// `runtime.GOARCH` for the target of this build.
// glue: Rust target_arch -> Go GOARCH
pub fn go_goarch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        "x86" => "386",
        arch => arch,
    }
}

/// Whether Go's `kind` hook (`"SetSession"`, `"SetGlobal"`, `"GetSession"`, `"GetGlobal"`,
/// `"GetStateValue"`) of the variable `name` is not ported yet (D05.2 checklist). The govec
/// replay skips the records that exercise a pending hook.
// glue: progress of the D05.2 hook checklist
pub fn session_hook_pending(name: &str, kind: &str) -> bool {
    super::session_hooks::is_pending(name, kind)
}

/// The ways an entry of the generated table disagrees with the hand-written parts: a
/// `Validation` hook present on one side only (Go's entry has one iff `HOOK_VALIDATION` is
/// set), or `setHintUpdatable` listing an entry the generator did not mark as verified.
/// Empty when they agree; checked when the registry is built and by a unit test, so a
/// mismatch fails CI rather than only panicking at start-up.
// glue: consistency of the generated table with hooks.rs and setvar_affect.rs
pub(crate) fn registry_mismatches(d: &SysVarData) -> Vec<String> {
    let mut out = Vec::new();
    let has_rust = hooks::validation(d.name).is_some();
    let has_go = d.hooks & HOOK_VALIDATION != 0;
    if has_rust != has_go {
        out.push(format!(
            "sysvar {}: Validation hook rust={has_rust} go={has_go}",
            d.name
        ));
    }
    // The session hooks (D05.2): a Rust hook only where Go's entry has one; a Go hook that
    // has no Rust function yet must be listed as pending (session_hooks.rs).
    let sh = super::session_hooks::hooks_of(d.name);
    for (bit, kind, has_rust) in [
        (HOOK_SET_SESSION, "SetSession", sh.set_session.is_some()),
        (HOOK_SET_GLOBAL, "SetGlobal", sh.set_global.is_some()),
        (HOOK_GET_SESSION, "GetSession", sh.get_session.is_some()),
        (HOOK_GET_GLOBAL, "GetGlobal", sh.get_global.is_some()),
        (
            HOOK_GET_STATE_VALUE,
            "GetStateValue",
            sh.get_state_value.is_some(),
        ),
    ] {
        let has_go = d.hooks & bit != 0;
        let pending = super::session_hooks::is_pending(d.name, kind);
        if has_rust && !has_go {
            out.push(format!("sysvar {}: {kind} hook rust=true go=false", d.name));
        }
        if has_go && has_rust == pending {
            out.push(format!(
                "sysvar {}: {kind} hook rust={has_rust} pending={pending} go=true",
                d.name
            ));
        }
        if !has_go && pending {
            out.push(format!(
                "sysvar {}: {kind} listed as pending but go=false",
                d.name
            ));
        }
    }
    // variable.go init -> setHintUpdatable(defaultSysVars): every listed default entry is
    // verified (an entry may also set IsHintUpdatableVerified in its literal).
    if d.go_file == "sysvar.go"
        && super::setvar_affect::set_hint_updatable(d.name)
        && d.flags & FLAG_HINT_UPDATABLE_VERIFIED == 0
    {
        out.push(format!(
            "sysvar {}: IsHintUpdatableVerified mismatch with Go",
            d.name
        ));
    }
    out
}

// glue: SysVarData (generated static fields) + hooks -> SysVar
fn sysvar_of(d: &'static SysVarData) -> SysVar {
    let validation = hooks::validation(d.name);
    let sh = super::session_hooks::hooks_of(d.name);
    let mismatches = registry_mismatches(d);
    assert!(mismatches.is_empty(), "{}", mismatches.join("; "));
    SysVar {
        scope: d.scope,
        name: d.name,
        value: computed_value(d),
        typ: d.typ,
        min_value: d.min_value,
        max_value: d.max_value,
        auto_convert_negative_bool: d.flags & FLAG_AUTO_CONVERT_NEGATIVE_BOOL != 0,
        read_only: d.flags & FLAG_READ_ONLY != 0,
        possible_values: d.possible_values,
        allow_empty: d.flags & FLAG_ALLOW_EMPTY != 0,
        allow_empty_all: d.flags & FLAG_ALLOW_EMPTY_ALL != 0,
        allow_auto_value: d.flags & FLAG_ALLOW_AUTO_VALUE != 0,
        validation,
        is_hint_updatable_verified: d.flags & FLAG_HINT_UPDATABLE_VERIFIED != 0,
        hidden: d.flags & FLAG_HIDDEN != 0,
        aliases: d.aliases,
        depended: d.flags & FLAG_DEPENDED != 0,
        skip_init: d.flags & FLAG_SKIP_INIT != 0,
        is_noop: d.flags & FLAG_IS_NOOP != 0,
        global_config_name: d.global_config_name,
        set_session: sh.set_session,
        set_global: sh.set_global,
        get_session: sh.get_session,
        get_global: sh.get_global,
        get_state_value: sh.get_state_value,
        go_hooks: d.hooks,
        go_pos: (d.go_file, d.go_line),
    }
}

/// The instance overlay of `SetSysVar` (N8 §3.1 item 4): values that replace a registry
/// entry's default on this instance only.
static OVERLAY: LazyLock<RwLock<HashMap<&'static str, Arc<SysVar>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// A registry entry: the static one, or its overlaid copy (`SetSysVar`).
#[derive(Clone, Debug)]
pub enum SysVarRef {
    /// The static entry.
    Static(&'static SysVar),
    /// A copy registered by `SetSysVar`.
    Overlaid(Arc<SysVar>),
}

impl std::ops::Deref for SysVarRef {
    type Target = SysVar;
    // glue: access to the entry
    fn deref(&self) -> &SysVar {
        match self {
            SysVarRef::Static(s) => s,
            SysVarRef::Overlaid(s) => s,
        }
    }
}

/// GetSysVar returns sys var info for name as key.
// go: GetSysVar L2 (static table + instance overlay instead of the locked map)
pub fn get_sys_var(name: &str) -> Option<SysVarRef> {
    let name = gostd::to_lower_cow(name);
    let reg = &*REGISTRY;
    let &i = reg.index.get(&*name)?;
    let sv = &reg.vars[i];
    if let Some(o) = OVERLAY.read().get(sv.name) {
        return Some(SysVarRef::Overlaid(o.clone()));
    }
    Some(SysVarRef::Static(sv))
}

/// SetSysVar sets a sysvar. In fact, SysVar is immutable.
/// SetSysVar is implemented by register a new SysVar with the same name again.
/// This will not propagate to the cluster, so it should only be
/// used for instance scoped AUTO variables such as system_time_zone.
// go: SetSysVar L2 (instance overlay, N8 §3.1 item 4)
pub fn set_sys_var(name: &str, value: &str) {
    let old = get_sys_var(name).expect("SetSysVar of an unknown variable");
    let mut tmp = (*old).clone();
    tmp.value = value.to_owned();
    OVERLAY.write().insert(tmp.name, Arc::new(tmp));
}

/// Enable enables Security Enhanced Mode (SEM). The server calls it once, at startup: changing it
/// while users are connected may be a security risk.
// go: pkg/util/sem/sem.go Enable L1
pub fn enable_security_enhanced_mode() {
    tidb_base::sem::set_enabled(true);
    set_sys_var("tidb_enable_enhanced_security", On);
    set_sys_var("hostname", super::tidb_defs::DefHostname);
    // write to log so users understand why some operations are weird.
    tidb_base::log_info!("tidb-server is operating with security enhanced mode (SEM) enabled");
}

/// GetSysVars returns every registered variable (Go deep-copies the map; the registry is
/// immutable here, so this iterates it).
// go: GetSysVars L2 (an iterator over the registry instead of a copied map)
pub fn get_sys_vars() -> impl Iterator<Item = SysVarRef> {
    REGISTRY
        .vars
        .iter()
        .map(|sv| get_sys_var(sv.name).expect("registered"))
}

/// OrderByDependency orders the vars by dependency. The depended sys vars are in the front.
/// Unknown sys vars are treated as not depended.
///
/// Go iterates a map, so the order inside each group is random (M-MAPORDER); here it is the
/// order of `names`.
// go: OrderByDependency L1 [M-MAPORDER]
pub fn order_by_dependency<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    let mut depended = Vec::new();
    let mut not_depended = Vec::new();
    for name in names {
        // sysVars[name]: the map key is the lower-case name, looked up as given.
        let sv = REGISTRY.index.get(name).map(|&i| &REGISTRY.vars[i]);
        if sv.is_some_and(|sv| sv.depended) {
            depended.push(name);
        } else {
            not_depended.push(name);
        }
    }
    depended.extend(not_depended);
    depended
}

/// `GlobalSystemVariableInitialValue` (`pkg/sessionctx/variable/sysvar.go:3735-3763`).
///
/// Computes the initial default value shown for global system variables (used by
/// `INFORMATION_SCHEMA.VARIABLES_INFO`), accounting for store engine (`tikv`) and new-install
/// defaults. Production builds pass `in_test = false` matching Go `intest.InTest`.
// go: pkg/sessionctx/variable/sysvar.go GlobalSystemVariableInitialValue L1
pub fn global_system_variable_initial_value(var_name: &str, var_val: &str) -> String {
    global_system_variable_initial_value_for_store(
        var_name,
        var_val,
        &tidb_base::config::get_global_config().store,
        false,
    )
}

/// Pure core of [`global_system_variable_initial_value`] with explicit `store` and `in_test`
/// parameters for deterministic unit and GoVec testing.
// glue: testable core of GlobalSystemVariableInitialValue with explicit store and intest.InTest
pub fn global_system_variable_initial_value_for_store(
    var_name: &str,
    var_val: &str,
    store: &str,
    in_test: bool,
) -> String {
    let mut val = var_val.to_owned();
    match var_name {
        "tidb_enable_async_commit" | "tidb_enable_1pc" => {
            if store == "tikv" {
                val = On.to_owned();
            }
        }
        "tidb_mem_oom_action" => {
            if in_test {
                val = OOMActionLog.to_owned();
            }
        }
        super::names::TiDBEnableAutoAnalyze => {
            if in_test {
                val = Off.to_owned();
            }
        }
        "tidb_row_format_version" => {
            val = super::tidb_vars::DefTiDBRowFormatV2.to_string();
        }
        "tidb_txn_assertion_level" => {
            val = AssertionFastStr.to_owned();
        }
        "tidb_enable_mutation_checker" => {
            val = On.to_owned();
        }
        "tidb_pessimistic_txn_fair_locking" => {
            val = On.to_owned();
        }
        _ => {}
    }
    val
}

/// SetNamesVariables is the system variable names related to set names statements
/// (Go `variable.SetNamesVariables`, `pkg/sessionctx/variable/sysvar.go:3775`).
pub const SetNamesVariables: [&str; 3] = [
    super::names::CharacterSetClient,
    super::names::CharacterSetConnection,
    super::names::CharacterSetResults,
];

/// SetCharsetVariables is the system variable names related to set charset statements
/// (Go `variable.SetCharsetVariables`, `pkg/sessionctx/variable/sysvar.go:3782`).
pub const SetCharsetVariables: [&str; 2] = [
    super::names::CharacterSetClient,
    super::names::CharacterSetResults,
];

#[cfg(test)]
mod tests {
    use super::*;

    // glue: unit test of the registry consistency check
    #[test]
    fn registry_matches_hand_written_hooks() {
        let all: Vec<String> = SYSVAR_DATA.iter().flat_map(registry_mismatches).collect();
        assert!(all.is_empty(), "{}", all.join("\n"));
        // Every hand-written Validation hook belongs to an entry of the table.
        let with_go_hook = SYSVAR_DATA
            .iter()
            .filter(|d| d.hooks & HOOK_VALIDATION != 0)
            .count();
        let with_rust_hook = SYSVAR_DATA
            .iter()
            .filter(|d| hooks::validation(d.name).is_some())
            .count();
        assert_eq!(with_go_hook, with_rust_hook);
    }

    // glue: N9 (#116) / R110 unit test for tidb_top_sql_sample_rate overlay & SysVarCache sync
    #[test]
    fn tidb_top_sql_sample_rate_overlay_and_sync() {
        let _lock = super::super::session::readonly_global_sync_tests::SYNC_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _restore = super::super::session::readonly_global_sync_tests::GlobalsRestore::capture();

        let sv = get_sys_var(TiDBTopSQLSampleRate).expect("tidb_top_sql_sample_rate registered");
        assert_eq!(sv.scope, ScopeGlobal);
        assert_eq!(sv.typ, TypeFloat);
        assert_eq!(sv.value, "100");
        assert_eq!(sv.min_value, 0);
        assert_eq!(sv.max_value, 100);
        assert!(get_sys_vars().any(|v| v.name == TiDBTopSQLSampleRate));

        let mut vars = SessionVars::new(Box::new(super::super::session::DefaultOnlyGlobalAccessor));
        let (v, err) = sv.validate(&mut vars, "25.5", ScopeGlobal);
        assert!(err.is_ok());
        assert_eq!(v, "25.5");

        let (v, err) = sv.validate(&mut vars, "-5", ScopeGlobal);
        assert!(err.is_ok());
        assert_eq!(v, "0");

        let (v, err) = sv.validate(&mut vars, "150", ScopeGlobal);
        assert!(err.is_ok());
        assert_eq!(v, "100");

        let (_, err) = sv.validate(&mut vars, "NaN", ScopeGlobal);
        assert!(err.is_err());

        let (_, err) = sv.validate(&mut vars, "abc", ScopeGlobal);
        assert!(err.is_err());

        sv.set_global_from_hook(&mut vars, "12.5", false)
            .expect("set_global 12.5");
        assert_eq!(crate::topsql_state::top_sql_sample_rate(), 12.5);
        assert_eq!(
            (sv.get_global.expect("get_global"))(&mut vars).expect("get"),
            "12.5"
        );

        // Effective rate is 0 when Top SQL is disabled, configured rate when enabled.
        crate::topsql_state::disable_top_sql();
        assert_eq!(crate::topsql_state::effective_top_sql_sample_rate(), 0.0);
        crate::topsql_state::enable_top_sql();
        assert_eq!(crate::topsql_state::effective_top_sql_sample_rate(), 12.5);

        // SysVarCache sync propagates valid values, clamps out-of-range, and preserves previous on invalid.
        super::super::session::sync_readonly_memory_globals(|name| {
            (name == TiDBTopSQLSampleRate).then(|| "42.25".to_owned())
        });
        assert_eq!(crate::topsql_state::top_sql_sample_rate(), 42.25);

        super::super::session::sync_readonly_memory_globals(|name| {
            (name == TiDBTopSQLSampleRate).then(|| "999".to_owned())
        });
        assert_eq!(crate::topsql_state::top_sql_sample_rate(), 100.0);

        super::super::session::sync_readonly_memory_globals(|name| {
            (name == TiDBTopSQLSampleRate).then(|| "NaN".to_owned())
        });
        assert_eq!(crate::topsql_state::top_sql_sample_rate(), 100.0);
    }
}
