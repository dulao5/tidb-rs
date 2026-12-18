//! go-file: pkg/executor/aggfuncs/func_json_objectagg.go
//!
//! `JSON_OBJECTAGG` (part B1 of D12.4) and the shared [`get_real_json_value`] conversion used
//! by both `JSON_ARRAYAGG` and `JSON_OBJECTAGG`.
//!
//! The growing `entries` map, its keys, and variable-length JSON value payloads (`String`,
//! `Opaque`, `BinaryJSON`) allocate through [`AggFunc::set_alloc`] (A1, spec §5.3). Go's manual
//! `getValMemDelta` is omitted under exception A1 (spec §3.6, §9 item 1). The spill serialization
//! methods (`SerializePartialResult`, `DeserializePartialResult`, `deserializeForSpill`) belong
//! to part S.

// go-exception: A1 getValMemDelta (only computes Go's manual memDelta for JSON_*AGG; Rust
// accounts the growing partial result containers and value payloads through ColAlloc /
// TrackedAlloc, spec §3.6)

// Go identifiers for Datum kind constants in patterns (M-GONAME).
#![allow(non_upper_case_globals)]

use std::borrow::Cow;
use std::collections::BTreeMap;

use allocator_api2::boxed::Box as AllocBox;
use allocator_api2::vec::Vec as AllocVec;
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_base::mysql;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_chunk::serialization::SerializableInterface;
use tidb_expression::expression::EvalState;
use tidb_kv::hack::{GoLayout, MemAwareMap, new_mem_aware_map_in};
use tidb_parser::gocharset as charset;
use tidb_parser::types::FieldType;
use tidb_types::convert::to_string as types_to_string;
use tidb_types::datum::{Datum, GoValue, KindBinaryLiteral, KindBytes, KindMysqlBit, KindString};
use tidb_types::json::{
    BinaryJSON, ErrInvalidJSONCharset, ErrJSONDocumentNULLKey, ErrUnsupportedSecondArgumentType,
    JSONTypeCode, JSONValue, Opaque, create_binary_json_with_check,
};
use tidb_types::time::{Duration, Time};

use super::aggfuncs::{
    AggFunc, AggFuncUpdateContext, BaseAggFunc, PartialResult, deserialize_partial_result_common,
    partial_result_mut, partial_result_ref,
};
use super::spill_deserialize_helper::DeserializeHelper;
use super::spill_serialize_helper::SerializeHelper;

/// JSON value whose variable-length heap payloads (`String`, `BinaryJSON`, `Opaque`) are
/// allocated through `ColAlloc` so `TrackedAlloc` accounts them (A1, spec §5.3).
#[derive(Debug)]
pub(crate) enum TrackedJsonValue {
    Nil,
    Bool(bool),
    Int64(i64),
    Uint64(u64),
    Float64(f64),
    String(AllocBox<[u8], ColAlloc>),
    BinaryJSON {
        type_code: JSONTypeCode,
        value: AllocBox<[u8], ColAlloc>,
    },
    Opaque {
        type_code: u8,
        buf: AllocBox<[u8], ColAlloc>,
    },
    Time(Time),
    Duration(Duration),
}

impl TrackedJsonValue {
    /// Clones this value, allocating any variable-length payload in `alloc`.
    // glue: A1 ColAlloc payload clone for MergePartialResult
    pub(crate) fn clone_in(&self, alloc: &ColAlloc) -> Self {
        match self {
            Self::Nil => Self::Nil,
            Self::Bool(v) => Self::Bool(*v),
            Self::Int64(v) => Self::Int64(*v),
            Self::Uint64(v) => Self::Uint64(*v),
            Self::Float64(v) => Self::Float64(*v),
            Self::String(b) => Self::String(box_bytes_in(b, alloc.clone())),
            Self::BinaryJSON { type_code, value } => Self::BinaryJSON {
                type_code: *type_code,
                value: box_bytes_in(value, alloc.clone()),
            },
            Self::Opaque { type_code, buf } => Self::Opaque {
                type_code: *type_code,
                buf: box_bytes_in(buf, alloc.clone()),
            },
            Self::Time(t) => Self::Time(*t),
            Self::Duration(d) => Self::Duration(*d),
        }
    }

    /// Borrows this value as a [`JSONValue`] for final binary-JSON serialization.
    // glue: bridge TrackedJsonValue to tidb_types::json::create_binary_json_with_check
    pub(crate) fn as_json_value(&self) -> JSONValue<'_> {
        match self {
            Self::Nil => JSONValue::Nil,
            Self::Bool(v) => JSONValue::Bool(*v),
            Self::Int64(v) => JSONValue::Int64(*v),
            Self::Uint64(v) => JSONValue::Uint64(*v),
            Self::Float64(v) => JSONValue::Float64(*v),
            Self::String(b) => JSONValue::String(b.to_vec()),
            Self::BinaryJSON { type_code, value } => JSONValue::BinaryJSON(BinaryJSON {
                type_code: *type_code,
                value: Cow::Borrowed(value),
            }),
            Self::Opaque { type_code, buf } => JSONValue::Opaque(Opaque {
                type_code: *type_code,
                buf: Cow::Borrowed(buf),
            }),
            Self::Time(t) => JSONValue::Time(*t),
            Self::Duration(d) => JSONValue::Duration(*d),
        }
    }

    /// Borrows this value as a [`SerializableInterface`] for aggregate spill serialization.
    // glue: bridge TrackedJsonValue to tidb_chunk::serialization::serialize_interface
    pub(crate) fn to_serializable_interface(&self) -> SerializableInterface<'_> {
        match self {
            // go-bug-fixed (dulao5/tidb-rs#1249): Go v8.5.8 panics on nil in SerializeInterface.
            Self::Nil => SerializableInterface::Nil,
            Self::Bool(v) => SerializableInterface::Bool(*v),
            Self::Int64(v) => SerializableInterface::Int64(*v),
            Self::Uint64(v) => SerializableInterface::Uint64(*v),
            Self::Float64(v) => SerializableInterface::Float64(*v),
            Self::String(b) => SerializableInterface::String(Cow::Borrowed(b)),
            Self::BinaryJSON { type_code, value } => {
                SerializableInterface::BinaryJSON(BinaryJSON::borrowed(*type_code, value))
            }
            Self::Opaque { type_code, buf } => SerializableInterface::Opaque(Opaque {
                type_code: *type_code,
                buf: Cow::Borrowed(buf),
            }),
            Self::Time(t) => SerializableInterface::Time(*t),
            Self::Duration(d) => SerializableInterface::Duration(*d),
        }
    }

    /// Converts a deserialized [`SerializableInterface`] into an A1-tracked [`TrackedJsonValue`].
    // glue: bridge tidb_chunk::serialization::deserialize_interface into ColAlloc-backed TrackedJsonValue
    pub(crate) fn from_serializable_interface(
        val: SerializableInterface<'_>,
        alloc: &ColAlloc,
    ) -> Self {
        match val {
            SerializableInterface::Bool(v) => Self::Bool(v),
            SerializableInterface::Int64(v) => Self::Int64(v),
            SerializableInterface::Uint64(v) => Self::Uint64(v),
            SerializableInterface::Float64(v) => Self::Float64(v),
            SerializableInterface::String(b) => Self::String(box_bytes_in(&b, alloc.clone())),
            SerializableInterface::BinaryJSON(bj) => Self::BinaryJSON {
                type_code: bj.type_code,
                value: box_bytes_in(&bj.value, alloc.clone()),
            },
            SerializableInterface::Opaque(op) => Self::Opaque {
                type_code: op.type_code,
                buf: box_bytes_in(&op.buf, alloc.clone()),
            },
            SerializableInterface::Time(t) => Self::Time(t),
            SerializableInterface::Duration(d) => Self::Duration(d),
            SerializableInterface::Nil => Self::Nil,
        }
    }
}

/// Result of [`get_real_json_value`]: either a value accepted by the JSON type switch in
/// `JSON_ARRAYAGG` / `JSON_OBJECTAGG`, or the raw [`GoValue`] to format into
/// `ErrUnsupportedSecondArgumentType`.
#[derive(Debug)]
pub(crate) enum RealJsonValue {
    Supported(TrackedJsonValue),
    Unsupported(GoValue),
}

/// Wrapper around [`TrackedJsonValue`] carrying Go's `any` (interface) layout for [`MemAwareMap`].
#[derive(Debug)]
pub(crate) struct JsonEntry(pub(crate) TrackedJsonValue);

impl GoLayout for JsonEntry {
    const GO_SIZE: u64 = 16;
    const GO_ALIGN: u64 = 8;
}

/// jsonObjectAgg.
#[derive(Clone, Debug)]
pub struct JsonObjectAgg {
    pub base: BaseAggFunc,
    /// The allocator of the partial result's map, keys, and value payloads (A1, spec §5.3).
    alloc: ColAlloc,
}

impl JsonObjectAgg {
    /// The function with `entries` in the global allocator until [`AggFunc::set_alloc`].
    // glue: Go struct literal jsonObjectAgg{base}
    pub fn new(base: BaseAggFunc) -> Self {
        JsonObjectAgg {
            base,
            alloc: ColAlloc::Global,
        }
    }
}

#[derive(Debug)]
pub(crate) struct PartialResult4JsonObjectAgg {
    pub(crate) entries: MemAwareMap<AllocBox<[u8], ColAlloc>, JsonEntry, ColAlloc>,
}

/// Copies `bytes` into `alloc` as a boxed byte slice (Go: `strings.Clone` / payload copy).
// glue: copy bytes into the operator's ColAlloc (A1 3.3)
fn box_bytes_in(bytes: &[u8], alloc: ColAlloc) -> AllocBox<[u8], ColAlloc> {
    let mut buf = AllocVec::with_capacity_in(bytes.len(), alloc);
    buf.extend_from_slice(bytes);
    buf.into_boxed_slice()
}

impl AggFunc for JsonObjectAgg {
    // go: jsonObjectAgg.AllocPartialResult L2 (memDelta dropped, A1; map in ColAlloc, spec §5.3)
    fn alloc_partial_result(&self) -> PartialResult {
        Box::new(PartialResult4JsonObjectAgg {
            entries: new_mem_aware_map_in(0, self.alloc.clone()),
        })
    }

    // go: jsonObjectAgg.ResetPartialResult L2 (map in ColAlloc, spec §5.3)
    fn reset_partial_result(&self, pr: &mut PartialResult) {
        let p = partial_result_mut::<PartialResult4JsonObjectAgg>(pr);
        p.entries = new_mem_aware_map_in(0, self.alloc.clone());
    }

    // go: jsonObjectAgg.AppendFinalResult2Chunk L1
    fn append_final_result2_chunk(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4JsonObjectAgg>(pr);
        if p.entries.m.is_empty() {
            chk.append_null(self.base.col());
            return Ok(());
        }

        let mut obj = BTreeMap::new();
        for (k, v) in &p.entries.m {
            obj.insert(k.to_vec(), v.0.as_json_value());
        }
        let bj = create_binary_json_with_check(&JSONValue::Object(obj))?;
        chk.append_json(self.base.col(), &bj);
        Ok(())
    }

    // go: jsonObjectAgg.UpdatePartialResult L2 (memDelta dropped, A1)
    fn update_partial_result(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        st: &EvalState,
        rows_in_group: &[Row<'_>],
        pr: &mut PartialResult,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4JsonObjectAgg>(pr);
        for &row in rows_in_group {
            let Some(key) = self.base.args[0].eval_string(sctx, st, row)? else {
                return Err(ErrJSONDocumentNULLKey.clone());
            };

            let key_tp = self.base.args[0].get_type(sctx);
            if key_tp.get_charset() == charset::CharsetBin {
                return Err(ErrInvalidJSONCharset
                    .gen_with_stack_by_args(vec![Arg::from(key_tp.get_charset())]));
            }

            let key_boxed = box_bytes_in(&key, self.alloc.clone());
            let value = self.base.args[1].eval(sctx, st, row)?;
            let real_val =
                get_real_json_value(&value, &self.base.args[1].get_type(sctx), &self.alloc)?;

            match real_val {
                RealJsonValue::Supported(val) => {
                    p.entries.set_ext(key_boxed, JsonEntry(val));
                }
                RealJsonValue::Unsupported(val) => {
                    return Err(
                        ErrUnsupportedSecondArgumentType.gen_with_stack_by_args(vec![val.arg()])
                    );
                }
            }
        }
        Ok(())
    }

    // go: jsonObjectAgg.MergePartialResult L2 (memDelta dropped, A1)
    fn merge_partial_result(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        src: &mut PartialResult,
        dst: &mut PartialResult,
    ) -> Result<(), Error> {
        let p1 = partial_result_mut::<PartialResult4JsonObjectAgg>(src);
        let p2 = partial_result_mut::<PartialResult4JsonObjectAgg>(dst);
        // When the result of this function is normalized, values having duplicate keys are
        // discarded, and only the last value encountered is used with that key in the returned
        // object.
        for (k, v) in &p1.entries.m {
            p2.entries.set(
                box_bytes_in(k, self.alloc.clone()),
                JsonEntry(v.0.clone_in(&self.alloc)),
            );
        }
        Ok(())
    }

    // go: jsonObjectAgg.SerializePartialResult L1
    fn serialize_partial_result(
        &self,
        partial_result: &PartialResult,
        chk: &mut Chunk,
        spill_helper: &mut SerializeHelper,
    ) {
        let pr = partial_result_ref::<PartialResult4JsonObjectAgg>(partial_result);
        let res_buf = spill_helper.serialize_partial_result4_json_object_agg(pr);
        chk.append_bytes(self.base.col(), res_buf);
    }

    // go: jsonObjectAgg.DeserializePartialResult L2 (memDelta dropped, A1)
    fn deserialize_partial_result(&self, src: &Chunk) -> Vec<PartialResult> {
        deserialize_partial_result_common(src, self.base.ordinal, |helper| {
            self.deserialize_for_spill(helper)
        })
    }

    // glue: A1 3.3 TrackedAlloc of the partial result map, keys, and value payloads (spec §5.3)
    fn set_alloc(&mut self, alloc: ColAlloc) {
        self.alloc = alloc;
    }
}

impl JsonObjectAgg {
    // go: jsonObjectAgg.deserializeForSpill L2 (memDelta dropped, A1)
    fn deserialize_for_spill(&self, helper: &mut DeserializeHelper<'_>) -> Option<PartialResult> {
        let mut pr = self.alloc_partial_result();
        let result = partial_result_mut::<PartialResult4JsonObjectAgg>(&mut pr);
        if !helper.deserialize_partial_result4_json_object_agg(result, &self.alloc) {
            return None;
        }
        Some(pr)
    }
}

// go: getRealJSONValue L2 (allocates String/Opaque/BinaryJSON payloads in ColAlloc for A1 memory accounting; R24 #392: copies Opaque bytes instead of aliasing reused child chunk)
pub(crate) fn get_real_json_value(
    value: &Datum,
    ft: &FieldType,
    alloc: &ColAlloc,
) -> Result<RealJsonValue, Error> {
    match value.kind() {
        KindBinaryLiteral | KindMysqlBit | KindBytes => {
            let buf = box_bytes_in(value.get_bytes(), alloc.clone());
            return Ok(RealJsonValue::Supported(TrackedJsonValue::Opaque {
                type_code: ft.get_type(),
                buf,
            }));
        }
        KindString if ft.get_charset() == charset::CharsetBin => {
            let buf = value.get_bytes();
            let result_buf = if ft.get_type() == mysql::TypeString {
                // the tailing zero should also be in the opaque json
                let flen = usize::try_from(ft.get_flen())
                    .expect("runtime error: makeslice: len out of range");
                let mut out = AllocVec::with_capacity_in(flen, alloc.clone());
                out.resize(flen, 0u8);
                let n = buf.len().min(out.len());
                out[..n].copy_from_slice(&buf[..n]);
                out.into_boxed_slice()
            } else {
                box_bytes_in(buf, alloc.clone())
            };
            return Ok(RealJsonValue::Supported(TrackedJsonValue::Opaque {
                type_code: ft.get_type(),
                buf: result_buf,
            }));
        }
        _ => {}
    }

    let real_val = value.get_value();
    // appendBinary does not support some type such as uint8, types.time, so convert is needed here
    match real_val {
        GoValue::Nil => Ok(RealJsonValue::Supported(TrackedJsonValue::Nil)),
        GoValue::Bool(v) => Ok(RealJsonValue::Supported(TrackedJsonValue::Bool(v))),
        GoValue::Int64(v) => Ok(RealJsonValue::Supported(TrackedJsonValue::Int64(v))),
        GoValue::Uint64(v) => Ok(RealJsonValue::Supported(TrackedJsonValue::Uint64(v))),
        GoValue::Float32(v) => Ok(RealJsonValue::Supported(TrackedJsonValue::Float64(
            f64::from(v),
        ))),
        GoValue::Float64(v) => Ok(RealJsonValue::Supported(TrackedJsonValue::Float64(v))),
        GoValue::Decimal(d) => {
            let (float64_val, err) = d.to_float64();
            err?;
            Ok(RealJsonValue::Supported(TrackedJsonValue::Float64(
                float64_val,
            )))
        }
        GoValue::Bytes(b) => {
            let str_val = types_to_string(&GoValue::Bytes(b))?;
            Ok(RealJsonValue::Supported(TrackedJsonValue::String(
                box_bytes_in(&str_val, alloc.clone()),
            )))
        }
        GoValue::String(s) => Ok(RealJsonValue::Supported(TrackedJsonValue::String(
            box_bytes_in(&s, alloc.clone()),
        ))),
        GoValue::BinaryJSON(bj) => Ok(RealJsonValue::Supported(TrackedJsonValue::BinaryJSON {
            type_code: bj.type_code,
            value: box_bytes_in(&bj.value, alloc.clone()),
        })),
        GoValue::Time(t) => Ok(RealJsonValue::Supported(TrackedJsonValue::Time(t))),
        GoValue::Duration(d) => Ok(RealJsonValue::Supported(TrackedJsonValue::Duration(d))),
        other => Ok(RealJsonValue::Unsupported(other)),
    }
}
