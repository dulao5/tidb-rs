//! go-file: pkg/planner/util/debugtrace/base.go
//!
//! The optimizer debug trace: a tree of contexts, each holding a list of steps, marshalled to
//! JSON with Go's `encoding/json` rules (HTML escaping off, a trailing newline from
//! `Encoder.Encode`, maps sorted by key, NaN / ±Inf rejected).
//!
//! Mapping:
//! - Go links the contexts with pointers (`steps []any` may hold `*baseDebugTraceContext`, each
//!   context points to its parent). Rust keeps the contexts in an arena owned by the root
//!   (`Vec` + index): [`TraceValue::Ctx`] is a pointer to a context, index 0 is the root's
//!   `traceCtx` (whose parent is itself, as in Go).
//! - A step is Go's `any`; [`TraceValue`] covers what the trace records: generic JSON values
//!   ([`Value`]), `map[string]any`, `[]any` and contexts. Strings are valid UTF-8 (Go strings
//!   with invalid bytes are not recorded by the ported callers).
//! - `GetOrInitDebugTraceRoot`, `EnterContextCommon`, `LeaveContextCommon` and
//!   `RecordAnyValuesWithNames` operate directly on [`StatementContext::optimizer_debug_trace`]
//!   (corresponding to Go's `sctx.GetSessionVars().StmtCtx.OptimizerDebugTrace`);
//!   `EnterContextCommon`'s `runtime.Caller(1)` function name is passed by the caller and its
//!   `defer LeaveContextCommon` is paired via [`DebugTraceGuard`].
//! - `EncodeJSONCommon` never returns an error in practice: when `Encode(input)` fails (NaN /
//!   ±Inf, `*json.UnsupportedValueError`), it encodes the error value instead
//!   (`{"Value":{},"Str":"NaN"}`) and returns the result of that second `Encode` — nil. So a
//!   context holding NaN marshals as that error object, and its parent includes it like any
//!   other `MarshalJSON` output (no `*json.MarshalerError` is ever raised). [`EncodeError`] is
//!   the failed first encoding; the methods return only the bytes.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::gostd::json::{Value, append_string_opts, base64_std_encode, format_float};

use crate::stmtctx::StatementContext;

/// A debug trace step (Go `any` as recorded by the trace).
#[derive(Clone, Debug, PartialEq)]
pub enum TraceValue {
    /// A generic JSON value (Go scalars, strings, maps and slices of them).
    Json(Value),
    /// Go `uint64` (preserves full unsigned 64-bit range without `i64` truncation).
    UInt(u64),
    /// Go `map[string]any` that may hold contexts (encoded with sorted keys).
    Map(BTreeMap<String, TraceValue>),
    /// Go struct encoded with fields in declaration order (matching `encoding/json` structEncoder).
    Struct(Vec<(String, TraceValue)>),
    /// Go `[]any` that may hold contexts.
    Array(Vec<TraceValue>),
    /// Go `*baseDebugTraceContext`: an index into the root's arena.
    Ctx(usize),
}

impl TraceValue {
    /// JSON `null`.
    // glue: TraceValue scalar constructors for Go debugtrace structs and maps
    pub fn null() -> Self {
        Self::Json(Value::Null)
    }

    /// JSON boolean.
    // glue: TraceValue scalar constructor
    pub fn bool(v: bool) -> Self {
        Self::Json(Value::Bool(v))
    }

    /// JSON signed 64-bit integer.
    // glue: TraceValue scalar constructor
    pub fn int(v: i64) -> Self {
        Self::Json(Value::Int(i128::from(v)))
    }

    /// JSON unsigned 64-bit integer.
    // glue: TraceValue scalar constructor
    pub fn uint(v: u64) -> Self {
        Self::UInt(v)
    }

    /// JSON float64 (formatted with Go `encoding/json` rules; rejects NaN / ±Inf).
    // glue: TraceValue scalar constructor
    pub fn float(v: f64) -> Self {
        Self::Json(Value::Number(v))
    }

    /// JSON string.
    // glue: TraceValue scalar constructor
    pub fn string(v: impl Into<String>) -> Self {
        Self::Json(Value::String(v.into()))
    }

    /// Go `[]byte`: `None` encodes as `null`, `Some(b)` encodes as standard base64 string.
    // glue: encoding/json byte slice encoding for debugtrace structs
    pub fn bytes(v: Option<&[u8]>) -> Self {
        match v {
            None => Self::Json(Value::Null),
            Some(b) => Self::Json(Value::String(base64_std_encode(b))),
        }
    }

    /// JSON array.
    // glue: TraceValue composite constructor
    pub fn array(items: Vec<TraceValue>) -> Self {
        Self::Array(items)
    }

    /// Go struct with fields emitted in declaration order.
    // glue: TraceValue struct constructor preserving Go declaration field order
    pub fn struct_fields(fields: Vec<(&str, TraceValue)>) -> Self {
        Self::Struct(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
    }
}

/// The error of the first `Encode` in `EncodeJSONCommon`: `*json.UnsupportedValueError` for a
/// float, `Str` being `strconv.FormatFloat(f, 'g', -1, 64)` (`NaN`, `+Inf`, `-Inf`).
#[derive(Clone, Debug, PartialEq)]
pub struct EncodeError(pub String);

impl fmt::Display for EncodeError {
    // go-std: encoding/json.UnsupportedValueError.Error L1
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "json: unsupported value: {}", self.0)
    }
}

impl std::error::Error for EncodeError {}

impl EncodeError {
    /// The JSON `json.Encoder.Encode(err)` writes for the error value (without the newline):
    /// exported fields only, `reflect.Value` has none (`{}`).
    // glue: encoding/json of *UnsupportedValueError (EncodeJSONCommon's fallback)
    fn append_json(&self, out: &mut String) {
        out.push_str(r#"{"Value":{},"Str":"#);
        append_string_opts(out, &self.0, false);
        out.push('}');
    }
}

/// baseDebugTraceContext is the core of the debug trace.
/// The steps field can be used to record any information, or point to another baseDebugTraceContext.
#[derive(Clone, Debug, Default, PartialEq)]
struct BaseDebugTraceContext {
    name: String,
    steps: Vec<TraceValue>,
    parent_ctx: usize,
}

/// OptimizerDebugTraceRoot is for recording the optimizer debug trace.
/// Each debug information, which is a "step" and can be any type, is placed
/// in a "context" (baseDebugTraceContext) as an interface{}.
/// Overall, the debug trace is a tree-like hierarchical structure of baseDebugTraceContext.
/// This structure can reflect the function call hierarchy of each step during optimization.
/// In the end, the entire recorded baseDebugTraceContext will be marshalled to JSON as the result.
#[derive(Clone, Debug, PartialEq)]
pub struct OptimizerDebugTraceRoot {
    /// The arena; index 0 is Go's `traceCtx`.
    ctxs: Vec<BaseDebugTraceContext>,
    /// currentCtx indicates in which baseDebugTraceContext we should record the debug information.
    current_ctx: usize,
}

impl Default for OptimizerDebugTraceRoot {
    // glue: the initialisation part of GetOrInitDebugTraceRoot
    fn default() -> Self {
        Self::new()
    }
}

impl OptimizerDebugTraceRoot {
    /// A new root, as `GetOrInitDebugTraceRoot` creates it: the current context is `traceCtx`,
    /// whose parent is itself.
    // glue: the initialisation part of GetOrInitDebugTraceRoot (the PlanContext lookup waits for D05.3)
    pub fn new() -> Self {
        OptimizerDebugTraceRoot {
            ctxs: vec![BaseDebugTraceContext::default()],
            current_ctx: 0,
        }
    }

    /// MarshalJSON overrides the default MarshalJSON behavior and marshals the unexported traceCtx.
    // go: OptimizerDebugTraceRoot.MarshalJSON L1
    pub fn marshal_json(&self) -> String {
        let root = &self.ctxs[0];
        if root.steps.is_empty() {
            // A nil `[]any` encodes as null.
            return self.encode_json_common(&TraceValue::Json(Value::Null));
        }
        self.encode_common_with(|this, out| this.append_array(out, &root.steps))
    }

    /// `(*baseDebugTraceContext).MarshalJSON` of the context at `idx`.
    // go: baseDebugTraceContext.MarshalJSON L1
    pub fn ctx_marshal_json(&self, idx: usize) -> String {
        self.encode_common_with(|this, out| this.append_ctx_content(out, idx))
    }

    /// AppendStepToCurrentContext records debug information to the current context of the debug trace.
    // go: OptimizerDebugTraceRoot.AppendStepToCurrentContext L1
    pub fn append_step_to_current_context(&mut self, step: TraceValue) {
        let cur = self.current_ctx;
        self.ctxs[cur].steps.push(step);
    }

    /// AppendStepWithNameToCurrentContext records debug information and a name to the current context of the debug trace.
    // go: OptimizerDebugTraceRoot.AppendStepWithNameToCurrentContext L1
    pub fn append_step_with_name_to_current_context(&mut self, step: TraceValue, name: &str) {
        let mut tmp = BTreeMap::new();
        tmp.insert(name.to_owned(), step);
        let cur = self.current_ctx;
        self.ctxs[cur].steps.push(TraceValue::Map(tmp));
    }

    /// EncodeJSONCommon contains some common logic for the debug trace,
    /// like disabling EscapeHTML and recording error.
    ///
    /// Contexts in `input` are resolved in this root's arena.
    // go: EncodeJSONCommon L2 (contexts are arena indexes, resolved through the root)
    pub fn encode_json_common(&self, input: &TraceValue) -> String {
        self.encode_common_with(|this, out| this.append_value(out, input))
    }

    /// The body of `EnterContextCommon` after `GetOrInitDebugTraceRoot`: creates a context named
    /// `func_name` (Go: the caller's `runtime.FuncForPC(pc).Name()`), appends it to the current
    /// context and enters it.
    // glue: EnterContextCommon on the root (the PlanContext lookup waits for D05.3)
    pub fn enter_context(&mut self, func_name: &str) {
        let new_ctx = BaseDebugTraceContext {
            name: func_name.to_owned(),
            steps: Vec::new(),
            parent_ctx: self.current_ctx,
        };
        let idx = self.ctxs.len();
        self.ctxs.push(new_ctx);
        let cur = self.current_ctx;
        self.ctxs[cur].steps.push(TraceValue::Ctx(idx));
        self.current_ctx = idx;
    }

    /// The body of `LeaveContextCommon`: makes the debug trace go to its parent context.
    // glue: LeaveContextCommon on the root (the PlanContext lookup waits for D05.3)
    pub fn leave_context(&mut self) {
        self.current_ctx = self.ctxs[self.current_ctx].parent_ctx;
    }

    /// The body of `RecordAnyValuesWithNames`: `vals` is `["name1", value1, "name2", value2]`;
    /// a name that is not a string becomes `""` (Go's `str, _ := vals[i].(string)`), a later
    /// equal name replaces the earlier value, and an odd length panics like Go's index out of
    /// range.
    // glue: RecordAnyValuesWithNames on the root (the PlanContext lookup waits for D05.3)
    pub fn record_any_values_with_names(&mut self, vals: Vec<TraceValue>) {
        let n = vals.len();
        let mut tmp = BTreeMap::new();
        let mut it = vals.into_iter();
        let mut i = 0;
        while i < n {
            let name = it.next().unwrap_or(TraceValue::Json(Value::Null));
            let Some(val) = it.next() else {
                panic!("runtime error: index out of range [{n}] with length {n}");
            };
            let s = match &name {
                TraceValue::Json(Value::String(s)) => s.clone(),
                _ => String::new(),
            };
            tmp.insert(s, val);
            i += 2;
        }
        self.append_step_to_current_context(TraceValue::Map(tmp));
    }

    /// The step list of the context at `idx` (index 0 is the root's `traceCtx`).
    // glue: read access for tests and the replay
    pub fn steps(&self, idx: usize) -> &[TraceValue] {
        &self.ctxs[idx].steps
    }

    /// The index of the current context.
    // glue: read access for tests and the replay
    pub fn current_ctx(&self) -> usize {
        self.current_ctx
    }

    // --- encoding (Go's encodeState with escapeHTML false) ---

    /// `json.NewEncoder(&buf)` with `SetEscapeHTML(false)`, then `Encode(input)`; on error,
    /// `Encode(err)`. `Encode` writes nothing when encoding fails, and appends a newline.
    // glue: the Encoder plumbing of EncodeJSONCommon
    fn encode_common_with(
        &self,
        f: impl FnOnce(&Self, &mut String) -> Result<(), EncodeError>,
    ) -> String {
        let mut out = String::new();
        match f(self, &mut out) {
            Ok(()) => out.push('\n'),
            Err(e) => {
                out.clear();
                e.append_json(&mut out);
                out.push('\n');
            }
        }
        out
    }

    /// The content `baseDebugTraceContext.MarshalJSON` encodes: no steps → null, one step →
    /// the step, more → the slice; wrapped in `{name: content}` when the name is not empty.
    // glue: the body of baseDebugTraceContext.MarshalJSON
    fn append_ctx_content(&self, out: &mut String, idx: usize) -> Result<(), EncodeError> {
        let c = &self.ctxs[idx];
        if !c.name.is_empty() {
            out.push('{');
            append_string_opts(out, &c.name, false);
            out.push(':');
        }
        match c.steps.len() {
            0 => out.push_str("null"),
            1 => self.append_value(out, &c.steps[0])?,
            _ => self.append_array(out, &c.steps)?,
        }
        if !c.name.is_empty() {
            out.push('}');
        }
        Ok(())
    }

    /// `marshalerEncoder` for a context: its `MarshalJSON` output (`EncodeJSONCommon` of the
    /// content, which never fails: a NaN inside yields the error object instead), compacted
    /// into the buffer (our output is already compact apart from `Encode`'s newline).
    // go-std: encoding/json.marshalerEncoder L2 (compact = drop Encode's trailing newline)
    fn append_ctx(&self, out: &mut String, idx: usize) -> Result<(), EncodeError> {
        let inner = self.ctx_marshal_json(idx);
        out.push_str(inner.strip_suffix('\n').unwrap_or(&inner));
        Ok(())
    }

    // go-std: encoding/json.arrayEncoder L2 ([]any)
    fn append_array(&self, out: &mut String, items: &[TraceValue]) -> Result<(), EncodeError> {
        out.push('[');
        for (i, v) in items.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            self.append_value(out, v)?;
        }
        out.push(']');
        Ok(())
    }

    // go-std: encoding/json.encodeState.reflectValue L2 (the value kinds a trace records)
    fn append_value(&self, out: &mut String, v: &TraceValue) -> Result<(), EncodeError> {
        match v {
            TraceValue::Json(j) => append_json_value(out, j),
            TraceValue::UInt(u) => {
                out.push_str(&u.to_string());
                Ok(())
            }
            TraceValue::Array(a) => self.append_array(out, a),
            TraceValue::Map(m) => {
                out.push('{');
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    append_string_opts(out, k, false);
                    out.push(':');
                    self.append_value(out, v)?;
                }
                out.push('}');
                Ok(())
            }
            TraceValue::Struct(fields) => {
                out.push('{');
                for (i, (k, v)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    append_string_opts(out, k, false);
                    out.push(':');
                    self.append_value(out, v)?;
                }
                out.push('}');
                Ok(())
            }
            TraceValue::Ctx(idx) => self.append_ctx(out, *idx),
        }
    }
}

/// Shared mutex slot type held on [`StatementContext::optimizer_debug_trace`].
pub type DebugTraceSlot = Arc<Mutex<Option<OptimizerDebugTraceRoot>>>;

/// Allocates an empty [`DebugTraceSlot`] ready to be installed on [`StatementContext`].
// glue: constructor hiding parking_lot::Mutex from downstream crates
pub fn init_debug_trace_slot() -> DebugTraceSlot {
    Arc::new(Mutex::new(None))
}

/// Enables optimizer debug tracing on `sc` with a fresh trace slot, returning the previous
/// `(enable_optimizer_debug_trace, optimizer_debug_trace)` state so callers can restore it.
// glue: TRACE PLAN TARGET='debug' setup helper for executor/tests
pub fn enable_debug_trace(sc: &mut StatementContext) -> (bool, Option<DebugTraceSlot>) {
    let prev_enable = sc.enable_optimizer_debug_trace;
    let prev_slot = sc.optimizer_debug_trace.take();
    sc.enable_optimizer_debug_trace = true;
    sc.optimizer_debug_trace = Some(init_debug_trace_slot());
    (prev_enable, prev_slot)
}

/// Restores optimizer debug trace state on `sc`, returning the trace slot that was active.
// glue: TRACE PLAN TARGET='debug' teardown helper for executor/tests
pub fn restore_debug_trace(
    sc: &mut StatementContext,
    prev_enable: bool,
    prev_slot: Option<DebugTraceSlot>,
) -> Option<DebugTraceSlot> {
    sc.enable_optimizer_debug_trace = prev_enable;
    std::mem::replace(&mut sc.optimizer_debug_trace, prev_slot)
}

/// RAII guard returned by [`enter_context_common`], leaving the trace context on `Drop`
/// so early returns and unwinds strictly match Go's `defer debugtrace.LeaveContextCommon(sctx)`.
///
/// Holds an owned [`DebugTraceSlot`] handle rather than borrowing [`StatementContext`], so
/// callers taking `&mut PlanCtx` or `&mut SessionVars` can keep the guard alive across the
/// full function body without borrow conflicts.
// glue: RAII counterpart to Go `defer debugtrace.LeaveContextCommon(sctx)`
pub struct DebugTraceGuard {
    slot: Option<DebugTraceSlot>,
}

impl Drop for DebugTraceGuard {
    // glue: RAII drop invoking leave_context on the trace root
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take()
            && let Some(root) = slot.lock().as_mut()
        {
            root.leave_context();
        }
    }
}

/// GetOrInitDebugTraceRoot returns the debug trace root slot on `sc`, initializing the inner
/// [`OptimizerDebugTraceRoot`] if the slot is present and still `None`.
///
/// Returns `None` when `sc.optimizer_debug_trace` has not been allocated (normal statements).
// go: GetOrInitDebugTraceRoot L2 (operates on StatementContext slot instead of PlanContext)
pub fn get_or_init_debug_trace_root(sc: &StatementContext) -> Option<DebugTraceSlot> {
    let slot = sc.optimizer_debug_trace.as_ref().map(Arc::clone)?;
    {
        let mut guard = slot.lock();
        if guard.is_none() {
            *guard = Some(OptimizerDebugTraceRoot::new());
        }
    }
    Some(slot)
}

/// EnterContextCommon creates and enters a new debug trace context named `func_name`
/// (Go's `runtime.Caller(1)` full symbol name) and returns an RAII [`DebugTraceGuard`] that
/// calls `leave_context` on drop.
///
/// No-op returning an inert guard when `sc.enable_optimizer_debug_trace` is false or the trace
/// slot is unset.
// go: EnterContextCommon L2 (explicit Go caller name + RAII LeaveContextCommon guard)
#[must_use = "hold the DebugTraceGuard until leaving the traced function"]
pub fn enter_context_common(sc: &StatementContext, func_name: &str) -> DebugTraceGuard {
    if !sc.enable_optimizer_debug_trace {
        return DebugTraceGuard { slot: None };
    }
    debug_assert!(
        sc.optimizer_debug_trace.is_some(),
        "enable_optimizer_debug_trace is true without an allocated optimizer_debug_trace slot; use debugtrace::enable_debug_trace(sc)"
    );
    let Some(slot) = get_or_init_debug_trace_root(sc) else {
        return DebugTraceGuard { slot: None };
    };
    if let Some(root) = slot.lock().as_mut() {
        root.enter_context(func_name);
    }
    DebugTraceGuard { slot: Some(slot) }
}

/// LeaveContextCommon returns the debug trace cursor to its parent context.
// go: LeaveContextCommon L2 (operates on StatementContext slot)
pub fn leave_context_common(sc: &StatementContext) {
    let Some(slot) = get_or_init_debug_trace_root(sc) else {
        return;
    };
    if let Some(root) = slot.lock().as_mut() {
        root.leave_context();
    }
}

/// RecordAnyValuesWithNames records a `map[string]any` step into the current debug trace context.
/// `vals` must alternate `[name_0, val_0, name_1, val_1, ...]`.
// go: RecordAnyValuesWithNames L2 (operates on StatementContext slot)
pub fn record_any_values_with_names(sc: &StatementContext, vals: Vec<TraceValue>) {
    let Some(slot) = get_or_init_debug_trace_root(sc) else {
        return;
    };
    if let Some(root) = slot.lock().as_mut() {
        root.record_any_values_with_names(vals);
    }
}

/// Convenience wrapper for `record_any_values_with_names` taking `(&str, TraceValue)` pairs.
// glue: ergonomic pair-based wrapper over RecordAnyValuesWithNames
pub fn record_named_values(sc: &StatementContext, pairs: Vec<(&str, TraceValue)>) {
    let mut vals = Vec::with_capacity(pairs.len() * 2);
    for (k, v) in pairs {
        vals.push(TraceValue::string(k));
        vals.push(v);
    }
    record_any_values_with_names(sc, vals);
}

/// Appends `step` to the current debug trace context on `sc` if initialized.
// glue: StatementContext wrapper over OptimizerDebugTraceRoot::append_step_to_current_context
pub fn append_step_to_current_context(sc: &StatementContext, step: TraceValue) {
    let Some(slot) = get_or_init_debug_trace_root(sc) else {
        return;
    };
    if let Some(root) = slot.lock().as_mut() {
        root.append_step_to_current_context(step);
    }
}

/// Appends `{name: step}` to the current debug trace context on `sc` if initialized.
// glue: StatementContext wrapper over OptimizerDebugTraceRoot::append_step_with_name_to_current_context
pub fn append_step_with_name_to_current_context(
    sc: &StatementContext,
    step: TraceValue,
    name: &str,
) {
    let Some(slot) = get_or_init_debug_trace_root(sc) else {
        return;
    };
    if let Some(root) = slot.lock().as_mut() {
        root.append_step_with_name_to_current_context(step, name);
    }
}

/// Marshals the collected [`DebugTraceSlot`] into Go `EncodeJSONCommon` JSON bytes (including
/// trailing `\n`; an empty or uninitialized slot encodes as `"null\n"`).
// glue: TraceExec.nextOptimizerDebugPlanTrace JSON extraction helper
pub fn marshal_debug_trace_slot(slot: Option<&DebugTraceSlot>) -> String {
    match slot {
        Some(slot) => match slot.lock().as_ref() {
            Some(root) => root.marshal_json(),
            None => "null\n".to_owned(),
        },
        None => "null\n".to_owned(),
    }
}

/// A generic value with `escapeHTML` off, failing on NaN / ±Inf like `floatEncoder`.
// go-std: encoding/json.encodeState.reflectValue L2 (generic values, escapeHTML false)
fn append_json_value(out: &mut String, v: &Value) -> Result<(), EncodeError> {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(f) => {
            if f.is_nan() || f.is_infinite() {
                let s = if f.is_nan() {
                    "NaN"
                } else if *f > 0.0 {
                    "+Inf"
                } else {
                    "-Inf"
                };
                return Err(EncodeError(s.to_owned()));
            }
            out.push_str(&format_float(*f));
        }
        Value::Int(i) => out.push_str(&i.to_string()),
        Value::String(s) => append_string_opts(out, s, false),
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                append_json_value(out, x)?;
            }
            out.push(']');
        }
        Value::Object(m) => {
            out.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                append_string_opts(out, k, false);
                out.push(':');
                append_json_value(out, x)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn traced_stmt_ctx() -> StatementContext {
        let mut sc = crate::stmtctx::new_stmt_ctx();
        sc.enable_optimizer_debug_trace = true;
        sc.optimizer_debug_trace = Some(Arc::new(Mutex::new(None)));
        sc
    }

    #[test]
    fn test_debug_trace_guard_early_return_and_unwind_safety() {
        let sc = traced_stmt_ctx();
        {
            let _outer = enter_context_common(&sc, "outer");
            fn inner_early_return(sc: &StatementContext) -> Result<(), &'static str> {
                let _inner = enter_context_common(sc, "inner");
                record_named_values(sc, vec![("k", TraceValue::int(7))]);
                Err("boom")
            }
            assert!(inner_early_return(&sc).is_err());

            // Simulate panic unwind inside a nested guard.
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _panicking = enter_context_common(&sc, "panicking");
                panic!("unwind");
            }));
            assert!(res.is_err());

            record_named_values(&sc, vec![("after", TraceValue::bool(true))]);
        }
        let json = marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref());
        assert_eq!(
            json,
            "[{\"outer\":[{\"inner\":{\"k\":7}},{\"panicking\":null},{\"after\":true}]}]\n"
        );
    }

    #[test]
    fn test_struct_declaration_order_uint_bytes_and_nan_fallback() {
        let sc = traced_stmt_ctx();
        {
            let _g = enter_context_common(&sc, "ctx");
            append_step_with_name_to_current_context(
                &sc,
                TraceValue::struct_fields(vec![
                    ("ZField", TraceValue::uint(u64::MAX)),
                    ("AField", TraceValue::bytes(Some(b"hi"))),
                    ("NilBytes", TraceValue::bytes(None)),
                    ("EmptyBytes", TraceValue::bytes(Some(&[]))),
                ]),
                "StructStep",
            );
            // Map keys are sorted alphabetically, unlike Struct fields.
            record_named_values(
                &sc,
                vec![("ZKey", TraceValue::int(1)), ("AKey", TraceValue::int(2))],
            );
            // NaN triggers Go EncodeJSONCommon UnsupportedValueError fallback inside its context.
            let _nan_ctx = enter_context_common(&sc, "nan_ctx");
            record_named_values(&sc, vec![("Bad", TraceValue::float(f64::NAN))]);
        }
        let json = marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref());
        assert_eq!(
            json,
            "[{\"ctx\":[{\"StructStep\":{\"ZField\":18446744073709551615,\"AField\":\"aGk=\",\"NilBytes\":null,\"EmptyBytes\":\"\"}},{\"AKey\":2,\"ZKey\":1},{\"Value\":{},\"Str\":\"NaN\"}]}]\n"
        );
    }

    #[test]
    fn test_disabled_or_unallocated_stmt_ctx_is_noop() {
        let mut sc = crate::stmtctx::new_stmt_ctx();
        sc.enable_optimizer_debug_trace = false;
        sc.optimizer_debug_trace = Some(Arc::new(Mutex::new(None)));
        {
            let _g = enter_context_common(&sc, "ignored");
        }
        assert_eq!(
            marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref()),
            "null\n"
        );

        // Release builds treat an unallocated slot as a safe no-op, while debug builds
        // assert so future callers (e.g. plan replayer) catch forgetting `enable_debug_trace`.
        sc.enable_optimizer_debug_trace = true;
        sc.optimizer_debug_trace = None;
        if cfg!(debug_assertions) {
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _g = enter_context_common(&sc, "unallocated");
            }))
            .is_err();
            assert!(panicked, "expected debug_assert! on unallocated trace slot");
        } else {
            let _g = enter_context_common(&sc, "unallocated");
            record_named_values(&sc, vec![("a", TraceValue::int(1))]);
        }
        assert_eq!(
            marshal_debug_trace_slot(sc.optimizer_debug_trace.as_ref()),
            "null\n"
        );
    }
}
