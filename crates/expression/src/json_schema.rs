//! JSON Schema validator matching Go TiDB v8.5.8's `qri-io/jsonschema v0.2.1` (Draft 2019-09)
//! used by `JSON_SCHEMA_VALID` (`pkg/expression/builtin_json.go`, block `D08.10`).
//!
//! Implemented directly over `tidb_base::gostd::{json, regexp, time, url}` so `JSON_SCHEMA_VALID`
//! requires no extra external dependencies and matches Go's exact Draft 2019-09 semantics,
//! `encoding/json` unmarshal error classification (`ErrInvalidJSONType` 3853), regex dialect,
//! and format validators. Remote `$ref` HTTP fetches are intentionally omitted (unresolved
//! external references fail validation without network I/O).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::LazyLock;

use tidb_base::gostd::json::{Raw, Value, unmarshal, unmarshal_raw};
use tidb_base::gostd::regexp::Regexp as GoRegexp;
use tidb_base::gostd::time::Time as GoTime;
use tidb_base::gostd::url as go_url;

/// Arena index into [`JsonSchema::nodes`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct SchemaId(usize);

/// Error returned while unmarshaling a JSON value into a [`JsonSchema`].
///
/// Mirrors Go's distinction in `pkg/expression/builtin_json.go:1891-1898`:
/// - `TypeError` corresponds to `*encoding/json.UnmarshalTypeError` (Go reports `"object"`).
/// - `Keyword` corresponds to `fmt.Errorf("error unmarshaling %s from json: %s", ...)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaUnmarshalError {
    /// Top-level JSON value is not a bool/null/object, or `$id` is not a string.
    TypeError,
    /// Invalid keyword value inside a schema object.
    Keyword(String),
}

impl SchemaUnmarshalError {
    /// Returns the 3rd argument for `types.ErrInvalidJSONType(1, "json_schema_valid", arg)`.
    pub fn into_err_type_arg(self) -> String {
        match self {
            SchemaUnmarshalError::TypeError => "object".to_owned(),
            SchemaUnmarshalError::Keyword(msg) => msg,
        }
    }
}

/// Error returned while validating a JSON document against a compiled [`JsonSchema`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaValidateError {
    /// Failed to unmarshal document JSON bytes.
    InvalidDocument(String),
    /// A `$ref` / `$recursiveRef` cycle does not descend into a deeper instance value.
    CyclicRef(String),
}

/// Compiled JSON Schema (arena-backed, immutable, `Send + Sync`).
#[derive(Debug)]
pub struct JsonSchema {
    root: SchemaId,
    nodes: Vec<SchemaNode>,
    /// Local `$id` and `$anchor` lookup tables built from the root schema tree.
    local_anchors: BTreeMap<String, SchemaId>,
    /// Document `$id` (`docPath`) lookup table (absolute or resolved URIs).
    doc_ids: BTreeMap<String, SchemaId>,
}

#[derive(Debug)]
struct ObjectSchema {
    id: String,
    doc_path: String,
    keywords: Vec<Keyword>,
    /// Child subschemas addressable via JSON Pointer segments.
    defs: BTreeMap<String, SchemaId>,
    properties_map: BTreeMap<String, SchemaId>,
    pattern_properties_map: Vec<(String, SchemaId)>,
    additional_properties: Option<SchemaId>,
    property_names: Option<SchemaId>,
    dependent_schemas: BTreeMap<String, SchemaId>,
    unevaluated_properties: Option<SchemaId>,
    items_list: Vec<SchemaId>,
    additional_items: Option<SchemaId>,
    unevaluated_items: Option<SchemaId>,
    contains: Option<SchemaId>,
    all_of: Vec<SchemaId>,
    any_of: Vec<SchemaId>,
    one_of: Vec<SchemaId>,
    not: Option<SchemaId>,
    then_schema: Option<SchemaId>,
    else_schema: Option<SchemaId>,
    has_then_or_else: bool,
    has_ref: bool,
    has_recursive_anchor: bool,
    anchor: Option<String>,
}

#[derive(Debug)]
enum SchemaKind {
    True,
    False,
    Object(Box<ObjectSchema>),
}

#[derive(Debug)]
struct SchemaNode {
    kind: SchemaKind,
}

#[derive(Debug)]
enum Keyword {
    // Core
    NoOp,
    Ref(String),
    RecursiveRef(String),
    RecursiveAnchor,
    // Standard
    Type(Vec<String>),
    Enum(Vec<Value>),
    Const(Value),
    // Numeric
    MultipleOf(f64),
    Maximum(f64),
    ExclusiveMaximum(f64),
    Minimum(f64),
    ExclusiveMinimum(f64),
    // String
    MaxLength(i64),
    MinLength(i64),
    Pattern(GoRegexp),
    // Boolean
    AllOf(Vec<SchemaId>),
    AnyOf(Vec<SchemaId>),
    OneOf(Vec<SchemaId>),
    Not(SchemaId),
    // Object
    Properties(BTreeMap<String, SchemaId>),
    PatternProperties(Vec<(String, GoRegexp, SchemaId)>),
    AdditionalProperties(SchemaId),
    Required(Vec<String>),
    PropertyNames(SchemaId),
    MaxProperties(i64),
    MinProperties(i64),
    DependentSchemas(BTreeMap<String, SchemaId>),
    DependentRequired(BTreeMap<String, Vec<String>>),
    UnevaluatedProperties(SchemaId),
    // Array
    Items {
        single: bool,
        schemas: Vec<SchemaId>,
    },
    AdditionalItems(SchemaId),
    MaxItems(i64),
    MinItems(i64),
    UniqueItems,
    Contains(SchemaId),
    MaxContains(i64),
    MinContains(i64),
    UnevaluatedItems(SchemaId),
    // Conditional
    If(SchemaId),
    Then(SchemaId),
    Else(SchemaId),
    // Format
    Format(String),
}

/// Evaluation order `(order, insert_order)` matching `draft2019_09_keywords.go`.
fn keyword_sort_key(name: &str) -> Option<(u8, u8)> {
    // Matches LoadDraft2019_09() registration + SetKeywordOrder() in qri-io/jsonschema v0.2.1.
    let (order, insert) = match name {
        "$schema" => (1, 0),
        "$id" => (1, 1),
        "description" => (1, 2),
        "title" => (1, 3),
        "$comment" => (1, 4),
        "examples" => (1, 5),
        "readOnly" => (1, 6),
        "writeOnly" => (1, 7),
        "$ref" => (0, 8),
        "$recursiveRef" => (0, 9),
        "$anchor" => (1, 10),
        "$recursiveAnchor" => (1, 11),
        "$defs" => (1, 12),
        "default" => (1, 13),
        "type" => (1, 14),
        "enum" => (1, 15),
        "const" => (1, 16),
        "multipleOf" => (1, 17),
        "maximum" => (1, 18),
        "exclusiveMaximum" => (1, 19),
        "minimum" => (1, 20),
        "exclusiveMinimum" => (1, 21),
        "maxLength" => (1, 22),
        "minLength" => (1, 23),
        "pattern" => (1, 24),
        "allOf" => (1, 25),
        "anyOf" => (1, 26),
        "oneOf" => (1, 27),
        "not" => (1, 28),
        "properties" => (2, 29),
        "patternProperties" => (1, 30),
        "additionalProperties" => (3, 31),
        "required" => (1, 32),
        "propertyNames" => (1, 33),
        "maxProperties" => (1, 34),
        "minProperties" => (1, 35),
        "dependentSchemas" => (1, 36),
        "dependentRequired" => (1, 37),
        "unevaluatedProperties" => (4, 38),
        "items" => (1, 39),
        "additionalItems" => (3, 40),
        "maxItems" => (1, 41),
        "minItems" => (1, 42),
        "uniqueItems" => (1, 43),
        "contains" => (1, 44),
        "maxContains" => (2, 45),
        "minContains" => (2, 46),
        "unevaluatedItems" => (4, 47),
        "if" => (1, 48),
        "then" => (2, 49),
        "else" => (2, 50),
        "format" => (1, 51),
        _ => return None,
    };
    Some((order, insert))
}

struct ParseWorkItem<'a> {
    slot: SchemaId,
    raw: &'a Raw,
    wrappers: Vec<String>,
    /// True when queued from a single-schema `items` object (so any inner unmarshal error falls
    /// back to Go's `cannot unmarshal object into Go value of type []*jsonschema.Schema`).
    items_single_fallback: bool,
}

struct Builder<'a> {
    nodes: Vec<SchemaNode>,
    work: Vec<ParseWorkItem<'a>>,
    pending_children: Vec<ParseWorkItem<'a>>,
    current_wrappers: Vec<String>,
}

impl<'a> Builder<'a> {
    fn alloc(&mut self, kind: SchemaKind) -> SchemaId {
        let id = SchemaId(self.nodes.len());
        self.nodes.push(SchemaNode { kind });
        id
    }

    fn wrap_keyword_err(wrappers: &[String], mut msg: String) -> SchemaUnmarshalError {
        for kw in wrappers.iter().rev() {
            msg = format!("error unmarshaling {kw} from json: {msg}");
        }
        SchemaUnmarshalError::Keyword(msg)
    }

    fn parse_all(&mut self, root_raw: &'a Raw) -> Result<SchemaId, SchemaUnmarshalError> {
        let root = self.alloc(SchemaKind::False);
        self.work.push(ParseWorkItem {
            slot: root,
            raw: root_raw,
            wrappers: Vec::new(),
            items_single_fallback: false,
        });
        while let Some(item) = self.work.pop() {
            self.current_wrappers = item.wrappers;
            self.pending_children.clear();
            let res = self.parse_one_object_or_prim(item.raw);
            let wrappers = std::mem::take(&mut self.current_wrappers);
            match res {
                Ok(kind) => {
                    self.nodes[item.slot.0].kind = kind;
                    // Push children in reverse so DFS order matches recursive parsing.
                    while let Some(child) = self.pending_children.pop() {
                        self.work.push(child);
                    }
                }
                Err(err) => {
                    if wrappers.is_empty() {
                        return Err(err);
                    }
                    let msg = if item.items_single_fallback {
                        go_unmarshal_type_err(item.raw, "[]*jsonschema.Schema")
                    } else {
                        match err {
                            SchemaUnmarshalError::TypeError => format!(
                                "json: cannot unmarshal {} into Go value of type jsonschema._schema",
                                item.raw.kind()
                            ),
                            SchemaUnmarshalError::Keyword(m) => m,
                        }
                    };
                    return Err(Self::wrap_keyword_err(&wrappers, msg));
                }
            }
        }
        Ok(root)
    }

    fn parse_one_object_or_prim(
        &mut self,
        raw: &'a Raw,
    ) -> Result<SchemaKind, SchemaUnmarshalError> {
        match raw {
            Raw::Bool(true) => Ok(SchemaKind::True),
            // In Go: `var b bool; json.Unmarshal([]byte("null"), &b)` succeeds with b=false -> schemaTypeFalse.
            Raw::Bool(false) | Raw::Null => Ok(SchemaKind::False),
            Raw::Number(_) | Raw::String(..) | Raw::Array(..) => {
                Err(SchemaUnmarshalError::TypeError)
            }
            Raw::Object(entries, _) => {
                // Mirror `_schema{ ID string `json:"$id,omitempty"` }` unmarshal first.
                // Go matches struct field `$id` case-insensitively (`$id` / `$ID`), keeping last.
                let mut schema_id = String::new();
                for (k, v) in entries {
                    if k.eq_ignore_ascii_case("$id") {
                        match v {
                            Raw::String(s, _) => schema_id = s.clone(),
                            Raw::Null => {}
                            _ => return Err(SchemaUnmarshalError::TypeError),
                        }
                    }
                }

                // Deduplicate object keys preserving last value (as Go map[string]json.RawMessage does).
                let mut valprops: BTreeMap<&str, &'a Raw> = BTreeMap::new();
                for (k, v) in entries {
                    valprops.insert(k.as_str(), v);
                }

                let mut parsed_kws: Vec<((u8, u8), Keyword)> = Vec::new();
                let mut defs = BTreeMap::new();
                let mut properties_map = BTreeMap::new();
                let mut pattern_properties_map = Vec::new();
                let mut additional_properties = None;
                let mut property_names = None;
                let mut dependent_schemas = BTreeMap::new();
                let mut unevaluated_properties = None;
                let mut items_list = Vec::new();
                let mut additional_items = None;
                let mut unevaluated_items = None;
                let mut contains = None;
                let mut all_of = Vec::new();
                let mut any_of = Vec::new();
                let mut one_of = Vec::new();
                let mut not = None;
                let mut then_schema = None;
                let mut else_schema = None;
                let mut has_then_or_else = false;
                let mut has_ref = false;
                let mut has_recursive_anchor = false;
                let mut anchor = None;

                for (prop, raw_val) in valprops {
                    let Some(sort_key) = keyword_sort_key(prop) else {
                        // Unknown keywords go into extraDefinitions (stored as raw JSON in Go,
                        // never resolved as *Schema by Resolve).
                        continue;
                    };
                    let kw = self.parse_keyword(prop, raw_val).map_err(|msg| {
                        SchemaUnmarshalError::Keyword(format!(
                            "error unmarshaling {prop} from json: {msg}"
                        ))
                    })?;

                    match &kw {
                        Keyword::Ref(_) => has_ref = true,
                        Keyword::RecursiveAnchor => has_recursive_anchor = true,
                        Keyword::Properties(m) => properties_map = m.clone(),
                        Keyword::PatternProperties(v) => {
                            pattern_properties_map =
                                v.iter().map(|(k, _, id)| (k.clone(), *id)).collect();
                        }
                        Keyword::AdditionalProperties(id) => additional_properties = Some(*id),
                        Keyword::PropertyNames(id) => property_names = Some(*id),
                        Keyword::DependentSchemas(m) => dependent_schemas = m.clone(),
                        Keyword::UnevaluatedProperties(id) => unevaluated_properties = Some(*id),
                        Keyword::Items { schemas, .. } => items_list = schemas.clone(),
                        Keyword::AdditionalItems(id) => additional_items = Some(*id),
                        Keyword::UnevaluatedItems(id) => unevaluated_items = Some(*id),
                        Keyword::Contains(id) => contains = Some(*id),
                        Keyword::AllOf(v) => all_of = v.clone(),
                        Keyword::AnyOf(v) => any_of = v.clone(),
                        Keyword::OneOf(v) => one_of = v.clone(),
                        Keyword::Not(id) => not = Some(*id),
                        Keyword::Then(id) => {
                            then_schema = Some(*id);
                            has_then_or_else = true;
                        }
                        Keyword::Else(id) => {
                            else_schema = Some(*id);
                            has_then_or_else = true;
                        }
                        _ => {}
                    }

                    if prop == "$defs" {
                        if let Raw::Object(def_entries, _) = raw_val {
                            let mut dedup: BTreeMap<&str, &'a Raw> = BTreeMap::new();
                            for (dk, dv) in def_entries {
                                dedup.insert(dk.as_str(), dv);
                            }
                            for (dk, dv) in dedup {
                                let sub =
                                    self.enqueue_subschema(dv, "$defs", false).map_err(|msg| {
                                        SchemaUnmarshalError::Keyword(format!(
                                            "error unmarshaling $defs from json: {msg}"
                                        ))
                                    })?;
                                defs.insert(dk.to_owned(), sub);
                            }
                        }
                    } else if prop == "$anchor"
                        && let Raw::String(s, _) = raw_val
                    {
                        anchor = Some(s.clone());
                    }

                    parsed_kws.push((sort_key, kw));
                }

                parsed_kws.sort_by_key(|(k, _)| *k);
                let keywords = parsed_kws.into_iter().map(|(_, kw)| kw).collect();

                Ok(SchemaKind::Object(Box::new(ObjectSchema {
                    id: schema_id,
                    doc_path: String::new(),
                    keywords,
                    defs,
                    properties_map,
                    pattern_properties_map,
                    additional_properties,
                    property_names,
                    dependent_schemas,
                    unevaluated_properties,
                    items_list,
                    additional_items,
                    unevaluated_items,
                    contains,
                    all_of,
                    any_of,
                    one_of,
                    not,
                    then_schema,
                    else_schema,
                    has_then_or_else,
                    has_ref,
                    has_recursive_anchor,
                    anchor,
                })))
            }
        }
    }

    fn enqueue_subschema(
        &mut self,
        raw: &'a Raw,
        parent_kw: &str,
        items_single_fallback: bool,
    ) -> Result<SchemaId, String> {
        match raw {
            Raw::Bool(true) => Ok(self.alloc(SchemaKind::True)),
            Raw::Bool(false) | Raw::Null => Ok(self.alloc(SchemaKind::False)),
            Raw::Number(_) | Raw::String(..) | Raw::Array(..) => Err(format!(
                "json: cannot unmarshal {} into Go value of type jsonschema._schema",
                raw.kind()
            )),
            Raw::Object(..) => {
                let slot = self.alloc(SchemaKind::False);
                let mut wrappers = self.current_wrappers.clone();
                wrappers.push(parent_kw.to_owned());
                self.pending_children.push(ParseWorkItem {
                    slot,
                    raw,
                    wrappers,
                    items_single_fallback,
                });
                Ok(slot)
            }
        }
    }

    fn parse_keyword(&mut self, prop: &str, raw: &'a Raw) -> Result<Keyword, String> {
        match prop {
            "$schema" => {
                decode_go_string(raw, "jsonschema.SchemaURI")?;
                Ok(Keyword::NoOp)
            }
            "$id" => {
                decode_go_string(raw, "jsonschema.ID")?;
                Ok(Keyword::NoOp)
            }
            "description" => {
                decode_go_string(raw, "jsonschema.Description")?;
                Ok(Keyword::NoOp)
            }
            "title" => {
                decode_go_string(raw, "jsonschema.Title")?;
                Ok(Keyword::NoOp)
            }
            "$comment" => {
                decode_go_string(raw, "jsonschema.Comment")?;
                Ok(Keyword::NoOp)
            }
            "$anchor" => {
                decode_go_string(raw, "jsonschema.Anchor")?;
                Ok(Keyword::NoOp)
            }
            "examples" => match raw {
                Raw::Null | Raw::Array(..) => Ok(Keyword::NoOp),
                _ => Err(go_unmarshal_type_err(raw, "jsonschema.Examples")),
            },
            "readOnly" => {
                decode_go_bool(raw, "jsonschema.ReadOnly")?;
                Ok(Keyword::NoOp)
            }
            "writeOnly" => {
                decode_go_bool(raw, "jsonschema.WriteOnly")?;
                Ok(Keyword::NoOp)
            }
            "default" => Ok(Keyword::NoOp),
            "$defs" => match raw {
                Raw::Null | Raw::Object(..) => Ok(Keyword::NoOp),
                _ => Err(go_unmarshal_type_err(raw, "jsonschema.Defs")),
            },
            "$ref" => {
                let s = decode_go_string(raw, "string")?;
                // Go: normalizedRef, _ := url.QueryUnescape(ref)
                let normalized = go_url::query_unescape(s.as_bytes())
                    .ok()
                    .and_then(|b| String::from_utf8(b).ok())
                    .unwrap_or_default();
                Ok(Keyword::Ref(normalized))
            }
            "$recursiveRef" => {
                let s = decode_go_string(raw, "string")?;
                Ok(Keyword::RecursiveRef(s))
            }
            "$recursiveAnchor" => {
                let _ = self.enqueue_subschema(raw, "$recursiveAnchor", false)?;
                Ok(Keyword::RecursiveAnchor)
            }
            "type" => {
                let vals = match raw {
                    Raw::String(s, _) => vec![s.clone()],
                    // In Go: Type.UnmarshalJSON tries `var single string`, which succeeds on `null`
                    // with single="" -> `"" is not a valid type`.
                    Raw::Null => vec![String::new()],
                    Raw::Array(items, _) => {
                        let mut out = Vec::with_capacity(items.len());
                        for it in items {
                            out.push(decode_go_string(it, "string")?);
                        }
                        out
                    }
                    _ => return Err(go_unmarshal_type_err(raw, "[]string")),
                };
                for pr in &vals {
                    if !is_primitive_type(pr) {
                        return Err(format!("\"{pr}\" is not a valid type"));
                    }
                }
                Ok(Keyword::Type(vals))
            }
            "enum" => match raw {
                Raw::Null => Ok(Keyword::Enum(Vec::new())),
                Raw::Array(items, _) => {
                    let mut out = Vec::with_capacity(items.len());
                    for it in items {
                        out.push(raw_to_value(it)?);
                    }
                    Ok(Keyword::Enum(out))
                }
                _ => Err(go_unmarshal_type_err(raw, "jsonschema.Enum")),
            },
            "const" => Ok(Keyword::Const(raw_to_value(raw)?)),
            "multipleOf" => Ok(Keyword::MultipleOf(decode_go_f64(
                raw,
                "jsonschema.MultipleOf",
            )?)),
            "maximum" => Ok(Keyword::Maximum(decode_go_f64(raw, "jsonschema.Maximum")?)),
            "exclusiveMaximum" => Ok(Keyword::ExclusiveMaximum(decode_go_f64(
                raw,
                "jsonschema.ExclusiveMaximum",
            )?)),
            "minimum" => Ok(Keyword::Minimum(decode_go_f64(raw, "jsonschema.Minimum")?)),
            "exclusiveMinimum" => Ok(Keyword::ExclusiveMinimum(decode_go_f64(
                raw,
                "jsonschema.ExclusiveMinimum",
            )?)),
            "maxLength" => Ok(Keyword::MaxLength(decode_go_i64(
                raw,
                "jsonschema.MaxLength",
            )?)),
            "minLength" => Ok(Keyword::MinLength(decode_go_i64(
                raw,
                "jsonschema.MinLength",
            )?)),
            "pattern" => {
                let s = decode_go_string(raw, "string")?;
                let re = GoRegexp::compile(s.as_bytes()).map_err(|e| e.to_string())?;
                Ok(Keyword::Pattern(re))
            }
            "allOf" => Ok(Keyword::AllOf(self.parse_schema_array(
                raw,
                "jsonschema.AllOf",
                "allOf",
            )?)),
            "anyOf" => Ok(Keyword::AnyOf(self.parse_schema_array(
                raw,
                "jsonschema.AnyOf",
                "anyOf",
            )?)),
            "oneOf" => Ok(Keyword::OneOf(self.parse_schema_array(
                raw,
                "jsonschema.OneOf",
                "oneOf",
            )?)),
            "not" => Ok(Keyword::Not(self.enqueue_subschema(raw, "not", false)?)),
            "properties" => Ok(Keyword::Properties(self.parse_schema_map(
                raw,
                "jsonschema.Properties",
                "properties",
            )?)),
            "patternProperties" => {
                let map = self.parse_schema_map(
                    raw,
                    "map[string]*jsonschema.Schema",
                    "patternProperties",
                )?;
                let mut out = Vec::with_capacity(map.len());
                for (k, sch_id) in map {
                    let re = GoRegexp::compile(k.as_bytes())
                        .map_err(|e| format!("invalid pattern: {k}: {e}"))?;
                    out.push((k, re, sch_id));
                }
                Ok(Keyword::PatternProperties(out))
            }
            "additionalProperties" => Ok(Keyword::AdditionalProperties(self.enqueue_subschema(
                raw,
                "additionalProperties",
                false,
            )?)),
            "required" => Ok(Keyword::Required(decode_go_string_slice(
                raw,
                "jsonschema.Required",
            )?)),
            "propertyNames" => Ok(Keyword::PropertyNames(self.enqueue_subschema(
                raw,
                "propertyNames",
                false,
            )?)),
            "maxProperties" => Ok(Keyword::MaxProperties(decode_go_i64(
                raw,
                "jsonschema.MaxProperties",
            )?)),
            "minProperties" => Ok(Keyword::MinProperties(decode_go_i64(
                raw,
                "jsonschema.MinProperties",
            )?)),
            "dependentSchemas" => Ok(Keyword::DependentSchemas(self.parse_schema_map(
                raw,
                "jsonschema._dependentSchemas",
                "dependentSchemas",
            )?)),
            "dependentRequired" => match raw {
                Raw::Null => Ok(Keyword::DependentRequired(BTreeMap::new())),
                Raw::Object(entries, _) => {
                    let mut out = BTreeMap::new();
                    for (k, v) in entries {
                        let deps = decode_go_string_slice(v, "[]string")?;
                        out.insert(k.clone(), deps);
                    }
                    Ok(Keyword::DependentRequired(out))
                }
                _ => Err(go_unmarshal_type_err(raw, "jsonschema._dependentRequired")),
            },
            "unevaluatedProperties" => Ok(Keyword::UnevaluatedProperties(self.enqueue_subschema(
                raw,
                "unevaluatedProperties",
                false,
            )?)),
            "items" => match raw {
                Raw::Bool(_) | Raw::Null | Raw::Object(..) => {
                    let single = self.enqueue_subschema(raw, "items", true)?;
                    Ok(Keyword::Items {
                        single: true,
                        schemas: vec![single],
                    })
                }
                _ => {
                    let list = self.parse_schema_array(raw, "[]*jsonschema.Schema", "items")?;
                    Ok(Keyword::Items {
                        single: false,
                        schemas: list,
                    })
                }
            },
            "additionalItems" => Ok(Keyword::AdditionalItems(self.enqueue_subschema(
                raw,
                "additionalItems",
                false,
            )?)),
            "maxItems" => Ok(Keyword::MaxItems(decode_go_i64(
                raw,
                "jsonschema.MaxItems",
            )?)),
            "minItems" => Ok(Keyword::MinItems(decode_go_i64(
                raw,
                "jsonschema.MinItems",
            )?)),
            "uniqueItems" => {
                // Note: qri-io/jsonschema v0.2.1 unmarshals a bool, and its ValidateKeyword
                // enforces uniqueness whenever the keyword is present (even if false).
                decode_go_bool(raw, "jsonschema.UniqueItems")?;
                Ok(Keyword::UniqueItems)
            }
            "contains" => Ok(Keyword::Contains(
                self.enqueue_subschema(raw, "contains", false)?,
            )),
            "maxContains" => Ok(Keyword::MaxContains(decode_go_i64(
                raw,
                "jsonschema.MaxContains",
            )?)),
            "minContains" => Ok(Keyword::MinContains(decode_go_i64(
                raw,
                "jsonschema.MinContains",
            )?)),
            "unevaluatedItems" => Ok(Keyword::UnevaluatedItems(self.enqueue_subschema(
                raw,
                "unevaluatedItems",
                false,
            )?)),
            "if" => Ok(Keyword::If(self.enqueue_subschema(raw, "if", false)?)),
            "then" => Ok(Keyword::Then(self.enqueue_subschema(raw, "then", false)?)),
            "else" => Ok(Keyword::Else(self.enqueue_subschema(raw, "else", false)?)),
            "format" => Ok(Keyword::Format(decode_go_string(raw, "jsonschema.Format")?)),
            _ => Ok(Keyword::NoOp),
        }
    }

    fn parse_schema_array(
        &mut self,
        raw: &'a Raw,
        go_type: &str,
        parent_kw: &str,
    ) -> Result<Vec<SchemaId>, String> {
        match raw {
            Raw::Null => Ok(Vec::new()),
            Raw::Array(items, _) => {
                let mut out = Vec::with_capacity(items.len());
                for it in items {
                    out.push(self.enqueue_subschema(it, parent_kw, false)?);
                }
                Ok(out)
            }
            _ => Err(go_unmarshal_type_err(raw, go_type)),
        }
    }

    fn parse_schema_map(
        &mut self,
        raw: &'a Raw,
        go_type: &str,
        parent_kw: &str,
    ) -> Result<BTreeMap<String, SchemaId>, String> {
        match raw {
            Raw::Null => Ok(BTreeMap::new()),
            Raw::Object(entries, _) => {
                let mut dedup: BTreeMap<&str, &'a Raw> = BTreeMap::new();
                for (k, v) in entries {
                    dedup.insert(k.as_str(), v);
                }
                let mut out = BTreeMap::new();
                for (k, v) in dedup {
                    out.insert(k.to_owned(), self.enqueue_subschema(v, parent_kw, false)?);
                }
                Ok(out)
            }
            _ => Err(go_unmarshal_type_err(raw, go_type)),
        }
    }
}

fn go_unmarshal_type_err(raw: &Raw, go_type: &str) -> String {
    format!(
        "json: cannot unmarshal {} into Go value of type {go_type}",
        raw.kind()
    )
}

fn decode_go_string(raw: &Raw, go_type: &str) -> Result<String, String> {
    match raw {
        Raw::String(s, _) => Ok(s.clone()),
        Raw::Null => Ok(String::new()),
        _ => Err(go_unmarshal_type_err(raw, go_type)),
    }
}

fn decode_go_bool(raw: &Raw, go_type: &str) -> Result<bool, String> {
    match raw {
        Raw::Bool(b) => Ok(*b),
        Raw::Null => Ok(false),
        _ => Err(go_unmarshal_type_err(raw, go_type)),
    }
}

fn decode_go_f64(raw: &Raw, go_type: &str) -> Result<f64, String> {
    match raw {
        Raw::Number(s) => s
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .ok_or_else(|| {
                format!("json: cannot unmarshal number {s} into Go value of type {go_type}")
            }),
        Raw::Null => Ok(0.0),
        _ => Err(go_unmarshal_type_err(raw, go_type)),
    }
}

fn decode_go_i64(raw: &Raw, go_type: &str) -> Result<i64, String> {
    match raw {
        Raw::Number(s) => s.parse::<i64>().map_err(|_| {
            format!("json: cannot unmarshal number {s} into Go value of type {go_type}")
        }),
        Raw::Null => Ok(0),
        _ => Err(go_unmarshal_type_err(raw, go_type)),
    }
}

fn decode_go_string_slice(raw: &Raw, go_type: &str) -> Result<Vec<String>, String> {
    match raw {
        Raw::Null => Ok(Vec::new()),
        Raw::Array(items, _) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(decode_go_string(it, "string")?);
            }
            Ok(out)
        }
        _ => Err(go_unmarshal_type_err(raw, go_type)),
    }
}

fn raw_to_value(raw: &Raw) -> Result<Value, String> {
    match raw {
        Raw::Null => Ok(Value::Null),
        Raw::Bool(b) => Ok(Value::Bool(*b)),
        Raw::Number(s) => {
            let f = s
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .ok_or_else(|| format!("invalid number {s}"))?;
            Ok(Value::Number(f))
        }
        Raw::String(s, _) => Ok(Value::String(s.clone())),
        Raw::Array(items, _) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(raw_to_value(it)?);
            }
            Ok(Value::Array(out))
        }
        Raw::Object(entries, _) => {
            let mut map = BTreeMap::new();
            for (k, v) in entries {
                map.insert(k.clone(), raw_to_value(v)?);
            }
            Ok(Value::Object(map))
        }
    }
}

fn is_primitive_type(s: &str) -> bool {
    matches!(
        s,
        "null" | "boolean" | "object" | "array" | "number" | "string" | "integer"
    )
}

fn is_local_schema_id(s: &str) -> bool {
    s.starts_with('#')
}

/// Safe URL resolution mirroring `qri-io/jsonschema`'s `SafeResolveURL`.
fn resolve_uri(base: &str, rel: &str) -> String {
    if rel.is_empty() {
        return base.to_owned();
    }
    if let Ok(u) = go_url::parse(rel)
        && !u.scheme.is_empty()
    {
        return rel.to_owned();
    }
    if base.is_empty() {
        return rel.to_owned();
    }
    if rel.starts_with('#') {
        let base_no_frag = base.split('#').next().unwrap_or(base);
        return format!("{base_no_frag}{rel}");
    }
    let base_no_frag = base.split('#').next().unwrap_or(base);
    if let Some(idx) = base_no_frag.rfind('/') {
        format!("{}{rel}", &base_no_frag[..=idx])
    } else {
        rel.to_owned()
    }
}

impl JsonSchema {
    /// Parses a JSON schema from UTF-8 JSON bytes (from `BinaryJSON::marshal_json`).
    pub fn unmarshal_json(data: &[u8]) -> Result<Self, SchemaUnmarshalError> {
        let raw = unmarshal_raw(data).map_err(SchemaUnmarshalError::Keyword)?;
        let mut builder = Builder {
            nodes: Vec::new(),
            work: Vec::new(),
            pending_children: Vec::new(),
            current_wrappers: Vec::new(),
        };
        let root = builder.parse_all(&raw)?;
        let mut schema = JsonSchema {
            root,
            nodes: builder.nodes,
            local_anchors: BTreeMap::new(),
            doc_ids: BTreeMap::new(),
        };
        schema.register(root);
        Ok(schema)
    }

    /// Registers `$id` and `$anchor` across the schema tree iteratively (mirrors `Schema.Register`).
    fn register(&mut self, root_id: SchemaId) {
        let mut work = vec![(root_id, String::new())];
        while let Some((id, parent_uri)) = work.pop() {
            let (schema_id, anchor, children) = match &self.nodes[id.0].kind {
                SchemaKind::True | SchemaKind::False => continue,
                SchemaKind::Object(obj) => {
                    let mut ch = Vec::new();
                    ch.extend(obj.defs.values().copied());
                    ch.extend(obj.properties_map.values().copied());
                    ch.extend(obj.pattern_properties_map.iter().map(|(_, s)| *s));
                    if let Some(s) = obj.additional_properties {
                        ch.push(s);
                    }
                    if let Some(s) = obj.property_names {
                        ch.push(s);
                    }
                    ch.extend(obj.dependent_schemas.values().copied());
                    if let Some(s) = obj.unevaluated_properties {
                        ch.push(s);
                    }
                    ch.extend(obj.items_list.iter().copied());
                    if let Some(s) = obj.additional_items {
                        ch.push(s);
                    }
                    if let Some(s) = obj.unevaluated_items {
                        ch.push(s);
                    }
                    if let Some(s) = obj.contains {
                        ch.push(s);
                    }
                    ch.extend(obj.all_of.iter().copied());
                    ch.extend(obj.any_of.iter().copied());
                    ch.extend(obj.one_of.iter().copied());
                    if let Some(s) = obj.not {
                        ch.push(s);
                    }
                    for kw in &obj.keywords {
                        if let Keyword::If(s) = kw {
                            ch.push(*s);
                        }
                    }
                    if let Some(s) = obj.then_schema {
                        ch.push(s);
                    }
                    if let Some(s) = obj.else_schema {
                        ch.push(s);
                    }
                    (obj.id.clone(), obj.anchor.clone(), ch)
                }
            };

            let mut uri = parent_uri;
            if !schema_id.is_empty() && is_local_schema_id(&schema_id) {
                self.local_anchors
                    .insert(schema_id.trim_end_matches('#').to_owned(), id);
            }

            let address = if !uri.is_empty() && !schema_id.is_empty() {
                resolve_uri(&uri, &schema_id)
            } else {
                schema_id.clone()
            };

            let mut doc_path = String::new();
            if !address.is_empty() && !address.starts_with('#') {
                doc_path = address.clone();
                if let SchemaKind::Object(obj) = &mut self.nodes[id.0].kind {
                    obj.doc_path = doc_path.clone();
                }
                self.doc_ids
                    .insert(doc_path.trim_end_matches('#').to_owned(), id);
                uri = doc_path.clone();
            }

            if let Some(anc) = anchor {
                let full_anchor = format!("{doc_path}#{anc}");
                self.local_anchors.insert(full_anchor, id);
                // Also register bare `#anchor` so `#foo` resolves even when a parent has `$id`.
                self.local_anchors.insert(format!("#{anc}"), id);
            }

            for child in children.into_iter().rev() {
                work.push((child, uri.clone()));
            }
        }
    }

    /// Validates JSON document bytes (from `BinaryJSON::marshal_json`).
    /// Returns `Ok(true)` if valid, `Ok(false)` if validation fails, or
    /// `Err(SchemaValidateError::CyclicRef(_))` if a non-converging `$ref` cycle is encountered.
    pub fn validate_bytes(&self, data: &[u8]) -> Result<bool, SchemaValidateError> {
        let doc = unmarshal(data).map_err(SchemaValidateError::InvalidDocument)?;
        let mut ctx = ValidateCtx {
            schema: self,
            root: self.root,
            recursive_anchor: None,
            base_uri: String::new(),
            active_nodes: HashSet::new(),
            next_instance_id: 1,
        };
        ctx.validate_root(self.root, &doc)
    }

    /// Resolves a JSON Pointer (list of decoded reference tokens) starting at `node`.
    fn resolve_pointer(&self, node: SchemaId, tokens: &[String]) -> Option<SchemaId> {
        let Some(tok) = tokens.first() else {
            return Some(node);
        };
        let rest = &tokens[1..];
        let SchemaKind::Object(obj) = &self.nodes[node.0].kind else {
            return None;
        };
        match tok.as_str() {
            "additionalProperties" => self.resolve_pointer(obj.additional_properties?, rest),
            "propertyNames" => self.resolve_pointer(obj.property_names?, rest),
            "unevaluatedProperties" => self.resolve_pointer(obj.unevaluated_properties?, rest),
            "additionalItems" => self.resolve_pointer(obj.additional_items?, rest),
            "unevaluatedItems" => self.resolve_pointer(obj.unevaluated_items?, rest),
            "contains" => self.resolve_pointer(obj.contains?, rest),
            "not" => self.resolve_pointer(obj.not?, rest),
            "then" => self.resolve_pointer(obj.then_schema?, rest),
            "else" => self.resolve_pointer(obj.else_schema?, rest),
            "$defs" => {
                let key = rest.first()?;
                let sub = *obj.defs.get(key)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            "properties" => {
                let key = rest.first()?;
                let sub = *obj.properties_map.get(key)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            "patternProperties" => {
                let key = rest.first()?;
                let (_, sub) = obj.pattern_properties_map.iter().find(|(k, _)| k == key)?;
                self.resolve_pointer(*sub, &rest[1..])
            }
            "dependentSchemas" => {
                let key = rest.first()?;
                let sub = *obj.dependent_schemas.get(key)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            "items" => {
                let idx: usize = rest.first()?.parse().ok()?;
                let sub = *obj.items_list.get(idx)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            "allOf" => {
                let idx: usize = rest.first()?.parse().ok()?;
                let sub = *obj.all_of.get(idx)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            "anyOf" => {
                let idx: usize = rest.first()?.parse().ok()?;
                let sub = *obj.any_of.get(idx)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            "oneOf" => {
                let idx: usize = rest.first()?.parse().ok()?;
                let sub = *obj.one_of.get(idx)?;
                self.resolve_pointer(sub, &rest[1..])
            }
            _ => None,
        }
    }
}

#[derive(Default)]
struct EvalTrack {
    evaluated_props: BTreeSet<String>,
    local_evaluated_props: BTreeSet<String>,
    last_evaluated_index: isize,
    local_last_evaluated_index: isize,
}

impl EvalTrack {
    fn fresh() -> Self {
        Self {
            evaluated_props: BTreeSet::new(),
            local_evaluated_props: BTreeSet::new(),
            last_evaluated_index: -1,
            local_last_evaluated_index: -1,
        }
    }

    fn set_evaluated_key(&mut self, key: &str) {
        self.evaluated_props.insert(key.to_owned());
        self.local_evaluated_props.insert(key.to_owned());
    }

    fn set_evaluated_index(&mut self, idx: isize) {
        self.last_evaluated_index = idx;
        self.local_last_evaluated_index = idx;
    }

    fn update_from(&mut self, sub: &EvalTrack) {
        self.evaluated_props
            .extend(sub.evaluated_props.iter().cloned());
        self.local_evaluated_props
            .extend(sub.local_evaluated_props.iter().cloned());
        if sub.last_evaluated_index > self.last_evaluated_index {
            self.last_evaluated_index = sub.last_evaluated_index;
        }
        if sub.local_last_evaluated_index > self.last_evaluated_index {
            self.last_evaluated_index = sub.local_last_evaluated_index;
        }
    }
}

enum DataRef<'d> {
    Borrowed(&'d Value),
    Owned(Box<Value>),
}

impl<'d> DataRef<'d> {
    fn as_value(&self) -> &Value {
        match self {
            DataRef::Borrowed(v) => v,
            DataRef::Owned(v) => v,
        }
    }

    fn clone_ref(&self) -> DataRef<'d> {
        match self {
            DataRef::Borrowed(v) => DataRef::Borrowed(v),
            DataRef::Owned(v) => DataRef::Owned(v.clone()),
        }
    }

    fn as_borrowed_object(&self) -> Option<&'d BTreeMap<String, Value>> {
        match *self {
            DataRef::Borrowed(Value::Object(obj)) => Some(obj),
            _ => None,
        }
    }

    fn as_borrowed_array(&self) -> Option<&'d [Value]> {
        match *self {
            DataRef::Borrowed(Value::Array(arr)) => Some(arr.as_slice()),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
enum MergeTrackMode {
    Never,
    Always,
    OnValidOnly,
}

enum PendingOp<'a, 'd> {
    None,
    Ref {
        saved_root: SchemaId,
        saved_uri: String,
    },
    AllOf {
        schemas: &'a [SchemaId],
        idx: usize,
        combined: EvalTrack,
        all_ok: bool,
    },
    AnyOf {
        schemas: &'a [SchemaId],
        idx: usize,
        matched: bool,
    },
    OneOf {
        schemas: &'a [SchemaId],
        idx: usize,
        matches: usize,
        combined: EvalTrack,
    },
    Not,
    Children {
        items: Vec<(SchemaId, DataRef<'d>, u64, Option<isize>)>,
        idx: usize,
        merge_track_mode: MergeTrackMode,
    },
    Contains {
        items: Vec<(SchemaId, DataRef<'d>, u64)>,
        idx: usize,
        matches: i64,
    },
    If,
    Then,
    Else,
}

struct EvalFrame<'a, 'd> {
    node_id: SchemaId,
    data: DataRef<'d>,
    instance_id: u64,
    saved_base_uri: String,
    kw_idx: usize,
    valid: bool,
    if_result: Option<bool>,
    contains_count: Option<i64>,
    track: EvalTrack,
    pending: PendingOp<'a, 'd>,
}

struct ValidateCtx<'a> {
    schema: &'a JsonSchema,
    root: SchemaId,
    recursive_anchor: Option<SchemaId>,
    base_uri: String,
    active_nodes: HashSet<(SchemaId, u64)>,
    next_instance_id: u64,
}

impl<'a> ValidateCtx<'a> {
    fn alloc_instance_id(&mut self) -> u64 {
        let id = self.next_instance_id;
        self.next_instance_id += 1;
        id
    }

    fn try_push_frame<'d>(
        &mut self,
        stack: &mut Vec<EvalFrame<'a, 'd>>,
        node_id: SchemaId,
        data: DataRef<'d>,
        instance_id: u64,
        ref_label: Option<&str>,
    ) -> Result<Option<(bool, EvalTrack)>, SchemaValidateError> {
        let SchemaKind::Object(obj) = &self.schema.nodes[node_id.0].kind else {
            let ok = matches!(self.schema.nodes[node_id.0].kind, SchemaKind::True);
            return Ok(Some((ok, EvalTrack::fresh())));
        };
        if !self.active_nodes.insert((node_id, instance_id)) {
            return Err(SchemaValidateError::CyclicRef(
                ref_label.unwrap_or("#").to_owned(),
            ));
        }
        let saved_base_uri = self.base_uri.clone();
        if !obj.has_ref {
            if self.base_uri.is_empty() {
                self.base_uri = obj.doc_path.clone();
            } else if !obj.doc_path.is_empty() {
                self.base_uri = resolve_uri(&self.base_uri, &obj.doc_path);
            }
        }
        if self.base_uri.ends_with('#') {
            self.base_uri = self.base_uri.trim_end_matches('#').to_owned();
        }
        stack.push(EvalFrame {
            node_id,
            data,
            instance_id,
            saved_base_uri,
            kw_idx: 0,
            valid: true,
            if_result: None,
            contains_count: None,
            track: EvalTrack::fresh(),
            pending: PendingOp::None,
        });
        Ok(None)
    }

    /// Evaluates `root_node` against `root_data` using an explicit heap stack (`Vec<EvalFrame>`)
    /// so arbitrary finite schema/`$ref` nesting depths never overflow the OS thread stack.
    fn validate_root<'d>(
        &mut self,
        root_node: SchemaId,
        root_data: &'d Value,
    ) -> Result<bool, SchemaValidateError> {
        let mut stack: Vec<EvalFrame<'a, 'd>> = Vec::new();
        if let Some((ok, _)) =
            self.try_push_frame(&mut stack, root_node, DataRef::Borrowed(root_data), 0, None)?
        {
            return Ok(ok);
        }

        let mut child_result: Option<(bool, EvalTrack)> = None;

        loop {
            // 1. Deliver completed child result into the top frame's pending operation.
            if let Some((sub_ok, mut sub_track)) = child_result.take() {
                let Some(frame) = stack.last_mut() else {
                    return Ok(sub_ok);
                };
                let mut next_push: Option<(SchemaId, DataRef<'d>, u64, Option<&str>)> = None;
                match &mut frame.pending {
                    PendingOp::None => {}
                    PendingOp::Ref {
                        saved_root,
                        saved_uri,
                    } => {
                        self.root = *saved_root;
                        self.base_uri = std::mem::take(saved_uri);
                        frame.track.update_from(&sub_track);
                        if !sub_ok {
                            frame.valid = false;
                        }
                        frame.pending = PendingOp::None;
                    }
                    PendingOp::AllOf {
                        schemas,
                        idx,
                        combined,
                        all_ok,
                    } => {
                        combined.update_from(&sub_track);
                        if !sub_ok {
                            *all_ok = false;
                        }
                        *idx += 1;
                        if *idx < schemas.len() {
                            next_push = Some((
                                schemas[*idx],
                                frame.data.clone_ref(),
                                frame.instance_id,
                                None,
                            ));
                        } else {
                            let all_ok = *all_ok;
                            if let PendingOp::AllOf { combined, .. } =
                                std::mem::replace(&mut frame.pending, PendingOp::None)
                            {
                                if all_ok {
                                    frame.track.update_from(&combined);
                                } else {
                                    frame.valid = false;
                                }
                            }
                        }
                    }
                    PendingOp::AnyOf {
                        schemas,
                        idx,
                        matched,
                    } => {
                        if sub_ok {
                            frame.track.update_from(&sub_track);
                            *matched = true;
                        }
                        *idx += 1;
                        if *idx < schemas.len() {
                            next_push = Some((
                                schemas[*idx],
                                frame.data.clone_ref(),
                                frame.instance_id,
                                None,
                            ));
                        } else {
                            if !*matched {
                                frame.valid = false;
                            }
                            frame.pending = PendingOp::None;
                        }
                    }
                    PendingOp::OneOf {
                        schemas,
                        idx,
                        matches,
                        combined,
                    } => {
                        combined.update_from(&sub_track);
                        if sub_ok {
                            *matches += 1;
                        }
                        *idx += 1;
                        if *idx < schemas.len() {
                            next_push = Some((
                                schemas[*idx],
                                frame.data.clone_ref(),
                                frame.instance_id,
                                None,
                            ));
                        } else {
                            let matches = *matches;
                            if let PendingOp::OneOf { combined, .. } =
                                std::mem::replace(&mut frame.pending, PendingOp::None)
                            {
                                if matches == 1 {
                                    frame.track.update_from(&combined);
                                } else {
                                    frame.valid = false;
                                }
                            }
                        }
                    }
                    PendingOp::Not => {
                        if sub_ok {
                            frame.valid = false;
                        }
                        frame.pending = PendingOp::None;
                    }
                    PendingOp::Children {
                        items,
                        idx,
                        merge_track_mode,
                    } => {
                        if let Some(eval_idx) = items[*idx].3 {
                            sub_track.set_evaluated_index(eval_idx);
                        }
                        match *merge_track_mode {
                            MergeTrackMode::Never => {
                                if !sub_ok {
                                    frame.valid = false;
                                }
                            }
                            MergeTrackMode::Always => {
                                if !sub_ok {
                                    frame.valid = false;
                                }
                                frame.track.update_from(&sub_track);
                            }
                            MergeTrackMode::OnValidOnly => {
                                if sub_ok {
                                    frame.track.update_from(&sub_track);
                                } else {
                                    frame.valid = false;
                                }
                            }
                        }
                        *idx += 1;
                        if *idx < items.len() {
                            let (sub_id, ref child_data, child_inst, _) = items[*idx];
                            next_push = Some((sub_id, child_data.clone_ref(), child_inst, None));
                        } else {
                            frame.pending = PendingOp::None;
                        }
                    }
                    PendingOp::Contains {
                        items,
                        idx,
                        matches,
                    } => {
                        if sub_ok {
                            *matches += 1;
                        }
                        *idx += 1;
                        if *idx < items.len() {
                            let (sub_id, ref child_data, child_inst) = items[*idx];
                            next_push = Some((sub_id, child_data.clone_ref(), child_inst, None));
                        } else {
                            if *matches > 0 {
                                frame.contains_count = Some(*matches);
                            } else {
                                frame.valid = false;
                            }
                            frame.pending = PendingOp::None;
                        }
                    }
                    PendingOp::If => {
                        frame.if_result = Some(sub_ok);
                        frame.pending = PendingOp::None;
                    }
                    PendingOp::Then => {
                        if !sub_ok {
                            frame.valid = false;
                        }
                        frame.track.update_from(&sub_track);
                        frame.pending = PendingOp::None;
                    }
                    PendingOp::Else => {
                        if !sub_ok {
                            frame.valid = false;
                        }
                        frame.pending = PendingOp::None;
                    }
                }
                if let Some((sub_id, child_data, child_inst, ref_lbl)) = next_push {
                    if let Some(imm) =
                        self.try_push_frame(&mut stack, sub_id, child_data, child_inst, ref_lbl)?
                    {
                        child_result = Some(imm);
                    }
                    continue;
                }
            }

            // 2. Advance the top frame through its keywords until a sub-schema push or completion.
            let Some(frame_idx) = stack.len().checked_sub(1) else {
                unreachable!("validation stack cannot be empty without a result");
            };
            let node_id = stack[frame_idx].node_id;
            let SchemaKind::Object(obj) = &self.schema.nodes[node_id.0].kind else {
                unreachable!("only ObjectSchema nodes are pushed onto the validation stack");
            };
            let local_id = obj.id.as_str();
            let keywords = obj.keywords.as_slice();
            let has_then_or_else = obj.has_then_or_else;

            let mut pushed_child = false;
            while stack[frame_idx].kw_idx < keywords.len() {
                let kw = &keywords[stack[frame_idx].kw_idx];
                stack[frame_idx].kw_idx += 1;

                match kw {
                    Keyword::NoOp => {}
                    Keyword::RecursiveAnchor => {
                        if self.recursive_anchor.is_none() {
                            self.recursive_anchor = Some(node_id);
                        }
                    }
                    Keyword::Ref(reference) => {
                        let resolved = self.resolve_ref(reference, local_id, false);
                        let Some((target_id, target_root)) = resolved else {
                            stack[frame_idx].valid = false;
                            continue;
                        };
                        let saved_root = self.root;
                        let saved_uri = self.base_uri.clone();
                        if let Some(tr) = target_root {
                            self.root = tr;
                            if let SchemaKind::Object(t_obj) = &self.schema.nodes[tr.0].kind {
                                self.base_uri = t_obj.doc_path.clone();
                            }
                        }
                        let data_ref = stack[frame_idx].data.clone_ref();
                        let inst_id = stack[frame_idx].instance_id;
                        stack[frame_idx].pending = PendingOp::Ref {
                            saved_root,
                            saved_uri,
                        };
                        if let Some(imm) = self.try_push_frame(
                            &mut stack,
                            target_id,
                            data_ref,
                            inst_id,
                            Some(reference.as_str()),
                        )? {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::RecursiveRef(reference) => {
                        let resolved = self.resolve_ref(reference, local_id, true);
                        let Some((target_id, target_root)) = resolved else {
                            stack[frame_idx].valid = false;
                            continue;
                        };
                        let saved_root = self.root;
                        let saved_uri = self.base_uri.clone();
                        if let Some(tr) = target_root {
                            self.root = tr;
                            if let SchemaKind::Object(t_obj) = &self.schema.nodes[tr.0].kind {
                                self.base_uri = t_obj.doc_path.clone();
                            }
                        }
                        let data_ref = stack[frame_idx].data.clone_ref();
                        let inst_id = stack[frame_idx].instance_id;
                        stack[frame_idx].pending = PendingOp::Ref {
                            saved_root,
                            saved_uri,
                        };
                        if let Some(imm) = self.try_push_frame(
                            &mut stack,
                            target_id,
                            data_ref,
                            inst_id,
                            Some(reference.as_str()),
                        )? {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::Type(vals) => {
                        if !check_type(stack[frame_idx].data.as_value(), vals) {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::Enum(items) => {
                        let d = stack[frame_idx].data.as_value();
                        if !items.iter().any(|v| json_deep_equal(v, d)) {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::Const(expected) => {
                        if !json_deep_equal(expected, stack[frame_idx].data.as_value()) {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::MultipleOf(m) => {
                        if let Some(num) = value_as_f64(stack[frame_idx].data.as_value()) {
                            let div = num / *m;
                            if !f64_is_go_int(div) {
                                stack[frame_idx].valid = false;
                            }
                        }
                    }
                    Keyword::Maximum(m) => {
                        if let Some(num) = value_as_f64(stack[frame_idx].data.as_value())
                            && num > *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::ExclusiveMaximum(m) => {
                        if let Some(num) = value_as_f64(stack[frame_idx].data.as_value())
                            && num >= *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::Minimum(m) => {
                        if let Some(num) = value_as_f64(stack[frame_idx].data.as_value())
                            && num < *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::ExclusiveMinimum(m) => {
                        if let Some(num) = value_as_f64(stack[frame_idx].data.as_value())
                            && num <= *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::MaxLength(m) => {
                        if let Value::String(s) = stack[frame_idx].data.as_value()
                            && (s.chars().count() as i64) > *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::MinLength(m) => {
                        if let Value::String(s) = stack[frame_idx].data.as_value()
                            && (s.chars().count() as i64) < *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::Pattern(re) => {
                        if let Value::String(s) = stack[frame_idx].data.as_value()
                            && !re.is_match(s.as_bytes())
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::AllOf(schemas) => {
                        if schemas.is_empty() {
                            continue;
                        }
                        let first = schemas[0];
                        let data_ref = stack[frame_idx].data.clone_ref();
                        let inst_id = stack[frame_idx].instance_id;
                        stack[frame_idx].pending = PendingOp::AllOf {
                            schemas: schemas.as_slice(),
                            idx: 0,
                            combined: EvalTrack::fresh(),
                            all_ok: true,
                        };
                        if let Some(imm) =
                            self.try_push_frame(&mut stack, first, data_ref, inst_id, None)?
                        {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::AnyOf(schemas) => {
                        if schemas.is_empty() {
                            stack[frame_idx].valid = false;
                            continue;
                        }
                        let first = schemas[0];
                        let data_ref = stack[frame_idx].data.clone_ref();
                        let inst_id = stack[frame_idx].instance_id;
                        stack[frame_idx].pending = PendingOp::AnyOf {
                            schemas: schemas.as_slice(),
                            idx: 0,
                            matched: false,
                        };
                        if let Some(imm) =
                            self.try_push_frame(&mut stack, first, data_ref, inst_id, None)?
                        {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::OneOf(schemas) => {
                        if schemas.is_empty() {
                            stack[frame_idx].valid = false;
                            continue;
                        }
                        let first = schemas[0];
                        let data_ref = stack[frame_idx].data.clone_ref();
                        let inst_id = stack[frame_idx].instance_id;
                        stack[frame_idx].pending = PendingOp::OneOf {
                            schemas: schemas.as_slice(),
                            idx: 0,
                            matches: 0,
                            combined: EvalTrack::fresh(),
                        };
                        if let Some(imm) =
                            self.try_push_frame(&mut stack, first, data_ref, inst_id, None)?
                        {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::Not(sub_id) => {
                        let data_ref = stack[frame_idx].data.clone_ref();
                        let inst_id = stack[frame_idx].instance_id;
                        stack[frame_idx].pending = PendingOp::Not;
                        if let Some(imm) =
                            self.try_push_frame(&mut stack, *sub_id, data_ref, inst_id, None)?
                        {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::Properties(props) => {
                        let Some(obj_val) = stack[frame_idx].data.as_borrowed_object() else {
                            continue;
                        };
                        let mut items = Vec::new();
                        for (k, &sub_id) in props {
                            if let Some(val) = obj_val.get(k) {
                                stack[frame_idx].track.set_evaluated_key(k);
                                let cid = self.alloc_instance_id();
                                items.push((sub_id, DataRef::Borrowed(val), cid, None));
                            }
                        }
                        if !items.is_empty() {
                            let (sub_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::OnValidOnly,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, sub_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::PatternProperties(patterns) => {
                        let Some(obj_val) = stack[frame_idx].data.as_borrowed_object() else {
                            continue;
                        };
                        let mut items = Vec::new();
                        for (k, val) in obj_val {
                            for (_, re, sub_id) in patterns {
                                if re.is_match(k.as_bytes()) {
                                    stack[frame_idx].track.set_evaluated_key(k);
                                    let cid = self.alloc_instance_id();
                                    items.push((*sub_id, DataRef::Borrowed(val), cid, None));
                                }
                            }
                        }
                        if !items.is_empty() {
                            let (sub_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::OnValidOnly,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, sub_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::AdditionalProperties(sub_id) => {
                        let Some(obj_val) = stack[frame_idx].data.as_borrowed_object() else {
                            continue;
                        };
                        let is_false =
                            matches!(self.schema.nodes[sub_id.0].kind, SchemaKind::False);
                        let mut items = Vec::new();
                        for (k, val) in obj_val {
                            if stack[frame_idx].track.local_evaluated_props.contains(k) {
                                continue;
                            }
                            if is_false {
                                stack[frame_idx].valid = false;
                                items.clear();
                                break;
                            }
                            stack[frame_idx].track.set_evaluated_key(k);
                            let cid = self.alloc_instance_id();
                            items.push((*sub_id, DataRef::Borrowed(val), cid, None));
                        }
                        if !items.is_empty() {
                            let (first_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::Always,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, first_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::Required(req) => {
                        let frame = &mut stack[frame_idx];
                        if let Value::Object(obj_val) = frame.data.as_value() {
                            for k in req {
                                if !obj_val.contains_key(k) {
                                    frame.valid = false;
                                }
                            }
                        }
                    }
                    Keyword::PropertyNames(sub_id) => {
                        let Some(obj_val) = stack[frame_idx].data.as_borrowed_object() else {
                            continue;
                        };
                        let mut items = Vec::with_capacity(obj_val.len());
                        for k in obj_val.keys() {
                            let cid = self.alloc_instance_id();
                            items.push((
                                *sub_id,
                                DataRef::Owned(Box::new(Value::String(k.clone()))),
                                cid,
                                None,
                            ));
                        }
                        if !items.is_empty() {
                            let (first_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::Never,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, first_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::MaxProperties(m) => {
                        if let Value::Object(obj_val) = stack[frame_idx].data.as_value()
                            && (obj_val.len() as i64) > *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::MinProperties(m) => {
                        if let Value::Object(obj_val) = stack[frame_idx].data.as_value()
                            && (obj_val.len() as i64) < *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::DependentSchemas(deps) => {
                        let Some(obj_val) = stack[frame_idx].data.as_borrowed_object() else {
                            continue;
                        };
                        let inst_id = stack[frame_idx].instance_id;
                        let mut items = Vec::new();
                        for (prop, &sub_id) in deps {
                            if obj_val.contains_key(prop) {
                                items.push((
                                    sub_id,
                                    stack[frame_idx].data.clone_ref(),
                                    inst_id,
                                    None,
                                ));
                            }
                        }
                        if !items.is_empty() {
                            let (first_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::Never,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, first_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::DependentRequired(deps) => {
                        let frame = &mut stack[frame_idx];
                        if let Value::Object(obj_val) = frame.data.as_value() {
                            for (prop, req_list) in deps {
                                // Mirrors qri-io/jsonschema keywords_object.go:618-625:
                                // Go checks `obj[p.prop] == nil` and `obj[dep] == nil`.
                                match obj_val.get(prop) {
                                    None | Some(Value::Null) => continue,
                                    Some(_) => {}
                                }
                                for dep in req_list {
                                    match obj_val.get(dep) {
                                        None | Some(Value::Null) => frame.valid = false,
                                        Some(_) => {}
                                    }
                                }
                            }
                        }
                    }
                    Keyword::UnevaluatedProperties(sub_id) => {
                        let Some(obj_val) = stack[frame_idx].data.as_borrowed_object() else {
                            continue;
                        };
                        let is_false =
                            matches!(self.schema.nodes[sub_id.0].kind, SchemaKind::False);
                        let mut items = Vec::new();
                        for (k, val) in obj_val {
                            if stack[frame_idx].track.evaluated_props.contains(k) {
                                continue;
                            }
                            if is_false {
                                stack[frame_idx].valid = false;
                                items.clear();
                                break;
                            }
                            let cid = self.alloc_instance_id();
                            items.push((*sub_id, DataRef::Borrowed(val), cid, None));
                        }
                        if !items.is_empty() {
                            let (first_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::Never,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, first_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::Items { single, schemas } => {
                        let Some(arr) = stack[frame_idx].data.as_borrowed_array() else {
                            continue;
                        };
                        let mut items = Vec::new();
                        if *single {
                            let sub_id = schemas[0];
                            for (i, elem) in arr.iter().enumerate() {
                                let cid = self.alloc_instance_id();
                                items.push((
                                    sub_id,
                                    DataRef::Borrowed(elem),
                                    cid,
                                    Some(i as isize),
                                ));
                            }
                        } else {
                            for (i, &sub_id) in schemas.iter().enumerate() {
                                if i < arr.len() {
                                    let cid = self.alloc_instance_id();
                                    items.push((
                                        sub_id,
                                        DataRef::Borrowed(&arr[i]),
                                        cid,
                                        Some(i as isize),
                                    ));
                                }
                            }
                        }
                        if !items.is_empty() {
                            let (first_id, ref first_data, first_cid, _) = items[0];
                            let first_data = first_data.clone_ref();
                            stack[frame_idx].pending = PendingOp::Children {
                                items,
                                idx: 0,
                                merge_track_mode: MergeTrackMode::Always,
                            };
                            if let Some(imm) = self
                                .try_push_frame(&mut stack, first_id, first_data, first_cid, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::AdditionalItems(sub_id) => {
                        let Some(arr) = stack[frame_idx].data.as_borrowed_array() else {
                            continue;
                        };
                        let last_idx = stack[frame_idx].track.last_evaluated_index;
                        if last_idx > -1 && (last_idx as usize) < arr.len() {
                            let start = (last_idx + 1) as usize;
                            let is_false =
                                matches!(self.schema.nodes[sub_id.0].kind, SchemaKind::False);
                            let mut items = Vec::new();
                            for (i, elem) in arr.iter().enumerate().skip(start) {
                                if is_false {
                                    stack[frame_idx].valid = false;
                                    items.clear();
                                    break;
                                }
                                let cid = self.alloc_instance_id();
                                items.push((
                                    *sub_id,
                                    DataRef::Borrowed(elem),
                                    cid,
                                    Some(i as isize),
                                ));
                            }
                            if !items.is_empty() {
                                let (first_id, ref first_data, first_cid, _) = items[0];
                                let first_data = first_data.clone_ref();
                                stack[frame_idx].pending = PendingOp::Children {
                                    items,
                                    idx: 0,
                                    merge_track_mode: MergeTrackMode::Always,
                                };
                                if let Some(imm) = self.try_push_frame(
                                    &mut stack, first_id, first_data, first_cid, None,
                                )? {
                                    child_result = Some(imm);
                                }
                                pushed_child = true;
                                break;
                            }
                        }
                    }
                    Keyword::MaxItems(m) => {
                        if let Value::Array(arr) = stack[frame_idx].data.as_value()
                            && (arr.len() as i64) > *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::MinItems(m) => {
                        if let Value::Array(arr) = stack[frame_idx].data.as_value()
                            && (arr.len() as i64) < *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::UniqueItems => {
                        if let Value::Array(arr) = stack[frame_idx].data.as_value() {
                            'outer: for i in 0..arr.len() {
                                for j in 0..i {
                                    if json_deep_equal(&arr[j], &arr[i]) {
                                        stack[frame_idx].valid = false;
                                        break 'outer;
                                    }
                                }
                            }
                        }
                    }
                    Keyword::Contains(sub_id) => {
                        let Some(arr) = stack[frame_idx].data.as_borrowed_array() else {
                            continue;
                        };
                        if arr.is_empty() {
                            stack[frame_idx].valid = false;
                            continue;
                        }
                        let mut items = Vec::with_capacity(arr.len());
                        for elem in arr {
                            let cid = self.alloc_instance_id();
                            items.push((*sub_id, DataRef::Borrowed(elem), cid));
                        }
                        let (first_id, ref first_data, first_cid) = items[0];
                        let first_data = first_data.clone_ref();
                        stack[frame_idx].pending = PendingOp::Contains {
                            items,
                            idx: 0,
                            matches: 0,
                        };
                        if let Some(imm) =
                            self.try_push_frame(&mut stack, first_id, first_data, first_cid, None)?
                        {
                            child_result = Some(imm);
                        }
                        pushed_child = true;
                        break;
                    }
                    Keyword::MaxContains(m) => {
                        if let Value::Array(_) = stack[frame_idx].data.as_value()
                            && let Some(cnt) = stack[frame_idx].contains_count
                            && cnt > *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::MinContains(m) => {
                        if let Value::Array(_) = stack[frame_idx].data.as_value()
                            && let Some(cnt) = stack[frame_idx].contains_count
                            && cnt < *m
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                    Keyword::UnevaluatedItems(sub_id) => {
                        let Some(arr) = stack[frame_idx].data.as_borrowed_array() else {
                            continue;
                        };
                        let last_idx = stack[frame_idx].track.last_evaluated_index;
                        if last_idx < arr.len() as isize {
                            let start = (last_idx + 1).max(0) as usize;
                            let is_false =
                                matches!(self.schema.nodes[sub_id.0].kind, SchemaKind::False);
                            let mut items = Vec::new();
                            for elem in arr.iter().skip(start) {
                                if is_false {
                                    stack[frame_idx].valid = false;
                                    items.clear();
                                    break;
                                }
                                let cid = self.alloc_instance_id();
                                items.push((*sub_id, DataRef::Borrowed(elem), cid, None));
                            }
                            if !items.is_empty() {
                                let (first_id, ref first_data, first_cid, _) = items[0];
                                let first_data = first_data.clone_ref();
                                stack[frame_idx].pending = PendingOp::Children {
                                    items,
                                    idx: 0,
                                    merge_track_mode: MergeTrackMode::Never,
                                };
                                if let Some(imm) = self.try_push_frame(
                                    &mut stack, first_id, first_data, first_cid, None,
                                )? {
                                    child_result = Some(imm);
                                }
                                pushed_child = true;
                                break;
                            }
                        }
                    }
                    Keyword::If(sub_id) => {
                        if has_then_or_else {
                            let data_ref = stack[frame_idx].data.clone_ref();
                            let inst_id = stack[frame_idx].instance_id;
                            stack[frame_idx].pending = PendingOp::If;
                            if let Some(imm) =
                                self.try_push_frame(&mut stack, *sub_id, data_ref, inst_id, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::Then(sub_id) => {
                        if stack[frame_idx].if_result == Some(true) {
                            let data_ref = stack[frame_idx].data.clone_ref();
                            let inst_id = stack[frame_idx].instance_id;
                            stack[frame_idx].pending = PendingOp::Then;
                            if let Some(imm) =
                                self.try_push_frame(&mut stack, *sub_id, data_ref, inst_id, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::Else(sub_id) => {
                        if stack[frame_idx].if_result == Some(false) {
                            let data_ref = stack[frame_idx].data.clone_ref();
                            let inst_id = stack[frame_idx].instance_id;
                            stack[frame_idx].pending = PendingOp::Else;
                            if let Some(imm) =
                                self.try_push_frame(&mut stack, *sub_id, data_ref, inst_id, None)?
                            {
                                child_result = Some(imm);
                            }
                            pushed_child = true;
                            break;
                        }
                    }
                    Keyword::Format(fmt_name) => {
                        if let Value::String(s) = stack[frame_idx].data.as_value()
                            && !validate_format(fmt_name, s)
                        {
                            stack[frame_idx].valid = false;
                        }
                    }
                }
            }

            if !pushed_child {
                let frame = stack.pop().expect("top frame exists");
                self.active_nodes
                    .remove(&(frame.node_id, frame.instance_id));
                self.base_uri = frame.saved_base_uri;
                if stack.is_empty() {
                    return Ok(frame.valid);
                }
                child_result = Some((frame.valid, frame.track));
            }
        }
    }

    fn resolve_ref(
        &self,
        reference: &str,
        local_id: &str,
        is_recursive: bool,
    ) -> Option<(SchemaId, Option<SchemaId>)> {
        let mut resolved_root: Option<SchemaId> = None;

        if is_recursive && let Some(rec_anchor) = self.recursive_anchor {
            if self.base_uri.is_empty() {
                return None;
            }
            if let Some(&base_sch) = self.schema.doc_ids.get(self.base_uri.trim_end_matches('#'))
                && let SchemaKind::Object(base_obj) = &self.schema.nodes[base_sch.0].kind
                && base_obj.has_recursive_anchor
            {
                resolved_root = Some(rec_anchor);
            }
        }

        if is_local_schema_id(reference) {
            let trimmed = reference.trim_end_matches('#');
            if let Some(&target) = self.schema.local_anchors.get(trimmed) {
                return Some((target, None));
            }
        }

        let doc_path = if let Some(rr) = resolved_root {
            if let SchemaKind::Object(rr_obj) = &self.schema.nodes[rr.0].kind
                && !rr_obj.doc_path.is_empty()
            {
                rr_obj.doc_path.as_str()
            } else {
                self.base_uri.as_str()
            }
        } else {
            self.base_uri.as_str()
        };

        let mut parts = reference.splitn(2, '#');
        let addr_part = parts.next().unwrap_or("").trim();
        let frag_part = parts.next();

        let address = if !addr_part.is_empty() {
            addr_part.to_owned()
        } else if !doc_path.is_empty() {
            doc_path.split('#').next().unwrap_or("").to_owned()
        } else {
            String::new()
        };

        let mut fragment_localized = false;
        let tokens: Vec<String> = match frag_part {
            Some(frag) if !frag.is_empty() => {
                if !frag.starts_with('/') {
                    fragment_localized = true;
                    vec![decode_json_pointer_token(frag)]
                } else {
                    frag[1..]
                        .split('/')
                        .map(decode_json_pointer_token)
                        .collect()
                }
            }
            _ => Vec::new(),
        };

        if resolved_root.is_none() {
            if !address.is_empty() {
                let resolved_addr = if go_url::parse(&address)
                    .map(|u| !u.scheme.is_empty())
                    .unwrap_or(false)
                {
                    address
                } else {
                    let combined = format!("{local_id}{address}");
                    if !doc_path.is_empty() {
                        resolve_uri(doc_path, &combined)
                    } else {
                        combined
                    }
                };
                resolved_root = self
                    .schema
                    .doc_ids
                    .get(resolved_addr.trim_end_matches('#'))
                    .copied();
            } else {
                resolved_root = Some(self.root);
            }
        }

        let root_id = resolved_root?;

        if let Some(&known) = self.schema.doc_ids.get(reference.trim_end_matches('#')) {
            return Some((known, Some(root_id)));
        }

        if fragment_localized && !tokens.is_empty() {
            let anc_key = format!("#{}", tokens[0]);
            if let Some(&target) = self.schema.local_anchors.get(&anc_key) {
                return Some((target, Some(root_id)));
            }
            if let SchemaKind::Object(r_obj) = &self.schema.nodes[root_id.0].kind {
                let full_key = format!("{}#{}", r_obj.doc_path, tokens[0]);
                if let Some(&target) = self.schema.local_anchors.get(&full_key) {
                    return Some((target, Some(root_id)));
                }
            }
        }

        if tokens.is_empty() {
            return Some((root_id, Some(root_id)));
        }
        let target = self.schema.resolve_pointer(root_id, &tokens)?;
        Some((target, Some(root_id)))
    }
}

fn decode_json_pointer_token(tok: &str) -> String {
    tok.replace("~1", "/").replace("~0", "~")
}

/// Checks whether `f` satisfies Go's `float64(int(f)) == f` on 64-bit platforms without UB.
fn f64_is_go_int(f: f64) -> bool {
    // On 64-bit, Go `int` is `i64`. `i64::MIN as f64 == -9223372036854775808.0` is exact,
    // while `i64::MAX as f64` rounds up to `9223372036854775808.0` (2^63).
    f.is_finite() && f >= (i64::MIN as f64) && f < 9223372036854775808.0 && (f as i64) as f64 == f
}

fn value_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(f) => Some(*f),
        Value::Int(i) => Some(*i as f64),
        _ => None,
    }
}

fn data_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Int(_) => "integer",
        Value::Number(f) => {
            if f64_is_go_int(*f) {
                "integer"
            } else {
                "number"
            }
        }
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Mirrors Go `strconv.ParseBool` (used by `qri-io/jsonschema`'s `DataTypeWithHint`).
fn go_parse_bool(s: &str) -> bool {
    matches!(
        s,
        "1" | "t" | "T" | "true" | "TRUE" | "True" | "0" | "f" | "F" | "false" | "FALSE" | "False"
    )
}

fn check_type(data: &Value, vals: &[String]) -> bool {
    let jt = data_type(data);
    for typestr in vals {
        if jt == typestr || (jt == "integer" && typestr == "number") {
            return true;
        }
        if jt == "string"
            && typestr == "boolean"
            && let Value::String(s) = data
            && go_parse_bool(s)
        {
            return true;
        }
    }
    false
}

/// Mirrors `reflect.DeepEqual` on Go `json.Unmarshal(..., &any)` trees.
fn json_deep_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Number(x), Value::Number(y)) => x == y,
        (Value::Int(x), Value::Int(y)) => x == y,
        (Value::Number(x), Value::Int(y)) => *x == (*y as f64),
        (Value::Int(x), Value::Number(y)) => (*x as f64) == *y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Array(xs), Value::Array(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys.iter()).all(|(x, y)| json_deep_equal(x, y))
        }
        (Value::Object(xm), Value::Object(ym)) => {
            xm.len() == ym.len()
                && xm
                    .iter()
                    .all(|(k, xv)| ym.get(k).is_some_and(|yv| json_deep_equal(xv, yv)))
        }
        _ => false,
    }
}

// ---------------------------------------------------------------- format validators

static HOSTNAME_RE: LazyLock<GoRegexp> = LazyLock::new(|| {
    GoRegexp::compile(
        br"^([a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])(\.([a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9\-]{0,61}[a-zA-Z0-9]))*$",
    )
    .expect("hostname regex")
});
static UNESCAPED_TILDA_RE: LazyLock<GoRegexp> =
    LazyLock::new(|| GoRegexp::compile(br"\~[^01]").expect("unescaped tilda regex"));
static ENDING_TILDA_RE: LazyLock<GoRegexp> =
    LazyLock::new(|| GoRegexp::compile(br"\~$").expect("ending tilda regex"));
static SCHEME_PREFIX_RE: LazyLock<GoRegexp> =
    LazyLock::new(|| GoRegexp::compile(br"^[^\:]+\:").expect("scheme prefix regex"));
static URI_TEMPLATE_RE: LazyLock<GoRegexp> =
    LazyLock::new(|| GoRegexp::compile(br"\{[^\{\}\\]*\}").expect("uri template regex"));

fn is_disallowed_idn_char(c: char) -> bool {
    matches!(
        c,
        '\u{0020}'
            | '\u{002D}'
            | '\u{00A2}'
            | '\u{00A3}'
            | '\u{00A4}'
            | '\u{00A5}'
            | '\u{034F}'
            | '\u{0640}'
            | '\u{07FA}'
            | '\u{180B}'
            | '\u{180C}'
            | '\u{180D}'
            | '\u{200B}'
            | '\u{2060}'
            | '\u{2104}'
            | '\u{2108}'
            | '\u{2114}'
            | '\u{2117}'
            | '\u{2118}'
            | '\u{211E}'
            | '\u{211F}'
            | '\u{2123}'
            | '\u{2125}'
            | '\u{2282}'
            | '\u{2283}'
            | '\u{2284}'
            | '\u{2285}'
            | '\u{2286}'
            | '\u{2287}'
            | '\u{2288}'
            | '\u{2616}'
            | '\u{2617}'
            | '\u{2619}'
            | '\u{262F}'
            | '\u{2638}'
            | '\u{266C}'
            | '\u{266D}'
            | '\u{266F}'
            | '\u{2752}'
            | '\u{2756}'
            | '\u{2758}'
            | '\u{275E}'
            | '\u{2761}'
            | '\u{2775}'
            | '\u{2794}'
            | '\u{2798}'
            | '\u{27AF}'
            | '\u{27B1}'
            | '\u{27BE}'
            | '\u{3004}'
            | '\u{3012}'
            | '\u{3013}'
            | '\u{3020}'
            | '\u{302E}'
            | '\u{302F}'
            | '\u{3031}'
            | '\u{3032}'
            | '\u{3035}'
            | '\u{303B}'
            | '\u{3164}'
            | '\u{FFA0}'
    )
}

fn validate_format(fmt_name: &str, s: &str) -> bool {
    match fmt_name {
        "date-time" => is_valid_date_time(s),
        "date" => is_valid_date_time(&format!("{s}T08:30:06.283185Z")),
        "time" => is_valid_date_time(&format!("1963-06-19T{s}")),
        "email" | "idn-email" => is_valid_email(s),
        "hostname" => s.len() <= 255 && HOSTNAME_RE.is_match(s.as_bytes()),
        "idn-hostname" => s.len() <= 255 && !s.chars().any(is_disallowed_idn_char),
        "ipv4" => {
            s.contains('.') && (s.parse::<Ipv4Addr>().is_ok() || s.parse::<Ipv6Addr>().is_ok())
        }
        "ipv6" => {
            s.contains(':') && (s.parse::<Ipv6Addr>().is_ok() || s.parse::<Ipv4Addr>().is_ok())
        }
        "uri" | "iri" => go_url::parse(s).is_ok() && SCHEME_PREFIX_RE.is_match(s.as_bytes()),
        "uri-reference" | "iri-reference" => is_valid_uri_ref(s),
        "uri-template" => is_valid_uri_template(s),
        "json-pointer" => is_valid_json_pointer(s),
        "relative-json-pointer" => is_valid_rel_json_pointer(s),
        "regex" => GoRegexp::compile(s.as_bytes()).is_ok(),
        _ => true,
    }
}

fn is_valid_date_time(s: &str) -> bool {
    let upper = s.to_uppercase();
    GoTime::parse_strict_rfc3339(&upper).is_ok()
}

fn is_valid_uri_ref(s: &str) -> bool {
    go_url::parse(s).is_ok() && !s.contains('\\')
}

fn is_valid_uri_template(s: &str) -> bool {
    // Replace all `{[^\{\}\\]*}` with `"aaa"` (mirrors uriTemplatePattern.ReplaceAllString).
    let mut replaced = String::with_capacity(s.len());
    let mut last = 0usize;
    for (start, end) in URI_TEMPLATE_RE.find_all_index(s.as_bytes(), -1) {
        replaced.push_str(&s[last..start]);
        replaced.push_str("aaa");
        last = end;
    }
    replaced.push_str(&s[last..]);
    if replaced.contains('{') || replaced.contains('}') {
        return false;
    }
    is_valid_uri_ref(&replaced)
}

fn is_valid_json_pointer(s: &str) -> bool {
    if s.is_empty() {
        return true;
    }
    if !s.starts_with('/') {
        return false;
    }
    let rest = &s.as_bytes()[1..];
    !UNESCAPED_TILDA_RE.is_match(rest) && !ENDING_TILDA_RE.is_match(rest)
}

fn is_valid_rel_json_pointer(s: &str) -> bool {
    let first = if let Some((head, _)) = s.split_once('/') {
        head
    } else if let Some((head, _)) = s.split_once('#') {
        head
    } else {
        s
    };
    let Ok(n) = first.parse::<i64>() else {
        return false;
    };
    if n < 0 {
        return false;
    }
    let rest = &s[first.len()..];
    if rest.starts_with('#') {
        return true;
    }
    is_valid_json_pointer(rest)
}

/// Validates RFC 5322 email addresses (`addr-spec` or `display-name <addr-spec>`),
/// matching Go's `net/mail.ParseAddress`.
fn is_valid_email(raw: &str) -> bool {
    let s = raw.trim();
    if s.is_empty() {
        return false;
    }
    // Check angle-addr form: `... <addr-spec>`
    let addr_spec = if let Some(lt) = s.rfind('<') {
        if !s.ends_with('>') {
            return false;
        }
        let prefix = s[..lt].trim();
        // Prefix (optional display name) must not contain unquoted `<` or `>` or control chars.
        if !is_valid_display_name(prefix) {
            return false;
        }
        &s[lt + 1..s.len() - 1]
    } else {
        s
    };

    is_valid_addr_spec(addr_spec)
}

fn is_valid_display_name(s: &str) -> bool {
    let mut in_quote = false;
    let mut escape = false;
    for ch in s.chars() {
        if escape {
            escape = false;
            continue;
        }
        if in_quote {
            if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_quote = false;
            } else if (ch as u32) < 0x20 || ch == '\u{7f}' {
                return false;
            }
        } else if ch == '"' {
            in_quote = true;
        } else if matches!(ch, '<' | '>' | '@' | ',' | ';' | ':')
            || ((ch as u32) < 0x20 || ch == '\u{7f}')
        {
            return false;
        }
    }
    !in_quote && !escape
}

fn is_valid_addr_spec(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    // Find `@` outside quoted-string local part.
    let bytes = s.as_bytes();
    let (local, domain) = if bytes[0] == b'"' {
        let mut i = 1;
        let mut closed = false;
        while i < bytes.len() {
            if bytes[i] == b'\\' {
                i += 2;
                if i > bytes.len() {
                    return false;
                }
                continue;
            }
            if bytes[i] == b'"' {
                i += 1;
                closed = true;
                break;
            }
            if bytes[i] < 0x20 || bytes[i] == 0x7f {
                return false;
            }
            i += 1;
        }
        if !closed || i >= bytes.len() || bytes[i] != b'@' {
            return false;
        }
        (&s[..i], &s[i + 1..])
    } else {
        let Some((l, d)) = s.split_once('@') else {
            return false;
        };
        if !is_valid_dot_atom(l) {
            return false;
        }
        (l, d)
    };

    if local.is_empty() || domain.is_empty() {
        return false;
    }
    if domain.starts_with('[') && domain.ends_with(']') {
        let inner = &domain[1..domain.len() - 1];
        return !inner.is_empty()
            && !inner
                .bytes()
                .any(|b| b < 0x21 || b == 0x7f || b == b'[' || b == b']' || b == b'\\');
    }
    is_valid_dot_atom(domain)
}

fn is_valid_dot_atom(s: &str) -> bool {
    if s.is_empty() || s.starts_with('.') || s.ends_with('.') || s.contains("..") {
        return false;
    }
    s.chars().all(|c| {
        if c.is_ascii() {
            c.is_ascii_alphanumeric()
                || matches!(
                    c,
                    '!' | '#'
                        | '$'
                        | '%'
                        | '&'
                        | '\''
                        | '*'
                        | '+'
                        | '-'
                        | '/'
                        | '='
                        | '?'
                        | '^'
                        | '_'
                        | '`'
                        | '{'
                        | '|'
                        | '}'
                        | '~'
                        | '.'
                )
        } else {
            // Go net/mail allows non-ASCII UTF-8 runes (RFC 6532 / idn-email).
            true
        }
    })
}
