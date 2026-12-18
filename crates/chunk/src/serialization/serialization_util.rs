//! go-file: pkg/util/serialization/serialization_util.go
//!
//! Little-endian binary serializers for aggregate-spill partial results.
//!
//! Every Go `unsafe.Pointer` cast is replaced with safe little-endian byte serialization
//! (`to_le_bytes` / `MyDecimal::as_wire`) producing the exact same 64-bit little-endian wire
//! bytes as Go TiDB v8.5.8. Functions append into `buf: &mut Vec<u8>` instead of taking and
//! returning a Go slice header by value.

use tidb_base::gostd::time as gotime;
use tidb_types::enum_type::Enum;
use tidb_types::json::{BinaryJSON, JSONTypeCode, Opaque};
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, Time};

use super::common_util::{
    BinaryJSONType, BoolType, DurationType, FloatType, Int64Type, NilType, OpaqueType,
    SerializableInterface, StringType, TimeType, Uint64Type,
};

// go: serializeBuffer L2 (appends into &mut Vec<u8> instead of returning Go []byte)
fn serialize_buffer(value: &[u8], buf: &mut Vec<u8>) {
    serialize_int(value.len() as isize, buf);
    buf.extend_from_slice(value);
}

/// SerializeByte serializes byte type.
// go: SerializeByte L2 (appends into &mut Vec<u8>)
#[inline]
pub fn serialize_byte(value: u8, buf: &mut Vec<u8>) {
    buf.push(value);
}

/// SerializeBool serializes bool type.
// go: SerializeBool L2 (safe byte encoding replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_bool(value: bool, buf: &mut Vec<u8>) {
    buf.push(u8::from(value));
}

/// SerializeInt serializes int type (64-bit little-endian matching Go `int` on 64-bit hosts).
// go: SerializeInt L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_int(value: isize, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&(value as i64).to_le_bytes());
}

/// SerializeInt8 serializes int8 type.
// go: SerializeInt8 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_int8(value: i8, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// SerializeUint8 serializes uint8 type.
// go: SerializeUint8 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_uint8(value: u8, buf: &mut Vec<u8>) {
    buf.push(value);
}

/// SerializeInt32 serializes int32 type.
// go: SerializeInt32 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_int32(value: i32, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// SerializeUint32 serializes uint32 type.
// go: SerializeUint32 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_uint32(value: u32, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// SerializeUint64 serializes uint64 type.
// go: SerializeUint64 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_uint64(value: u64, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// SerializeInt64 serializes int64 type.
// go: SerializeInt64 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_int64(value: i64, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// SerializeFloat32 serializes float32 type.
// go: SerializeFloat32 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_float32(value: f32, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_bits().to_le_bytes());
}

/// SerializeFloat64 serializes float64 type.
// go: SerializeFloat64 L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_float64(value: f64, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_bits().to_le_bytes());
}

/// SerializeMyDecimal serializes MyDecimal type (40-byte Go struct image).
// go: SerializeMyDecimal L2 (safe MyDecimal::as_wire replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_my_decimal(value: &MyDecimal, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.as_wire());
}

/// SerializeTime serializes Time type (8-byte raw `CoreTime` LE image).
// go: SerializeTime L2 (safe CoreTime LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_time(value: Time, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.raw().0.to_le_bytes());
}

/// SerializeGoTimeDuration serializes `time.Duration` type.
// go: SerializeGoTimeDuration L2 (safe LE bytes replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_go_time_duration(value: gotime::Duration, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// SerializeTypesDuration serializes `types.Duration` type.
// go: SerializeTypesDuration L2 (appends into &mut Vec<u8>)
#[inline]
pub fn serialize_types_duration(value: Duration, buf: &mut Vec<u8>) {
    serialize_go_time_duration(value.duration, buf);
    serialize_int(value.fsp, buf);
}

/// SerializeJSONTypeCode serializes `JSONTypeCode` type.
// go: SerializeJSONTypeCode L2 (safe byte push replacing Go unsafe.Pointer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_json_type_code(value: JSONTypeCode, buf: &mut Vec<u8>) {
    buf.push(value);
}

/// SerializeBinaryJSON serializes `BinaryJSON` type.
// go: SerializeBinaryJSON L2 (appends into &mut Vec<u8>)
#[inline]
pub fn serialize_binary_json(value: &BinaryJSON<'_>, buf: &mut Vec<u8>) {
    serialize_byte(value.type_code, buf);
    serialize_buffer(&value.value, buf);
}

/// SerializeSet serializes `Set` type.
// go: SerializeSet L2 (appends into &mut Vec<u8>)
#[inline]
pub fn serialize_set(value: &Set, buf: &mut Vec<u8>) {
    serialize_uint64(value.value, buf);
    serialize_buffer(&value.name, buf);
}

/// SerializeEnum serializes `Enum` type.
// go: SerializeEnum L2 (appends into &mut Vec<u8>)
#[inline]
pub fn serialize_enum(value: &Enum, buf: &mut Vec<u8>) {
    serialize_uint64(value.value, buf);
    serialize_buffer(&value.name, buf);
}

/// SerializeOpaque serializes `Opaque` type.
// go: SerializeOpaque L2 (appends into &mut Vec<u8>)
#[inline]
pub fn serialize_opaque(value: &Opaque<'_>, buf: &mut Vec<u8>) {
    serialize_byte(value.type_code, buf);
    serialize_buffer(&value.buf, buf);
}

/// SerializeString serializes String type (M-BYTES: Go string is `&[u8]`).
// go: SerializeString L2 (appends into &mut Vec<u8>; M-BYTES)
#[inline]
pub fn serialize_string(value: &[u8], buf: &mut Vec<u8>) {
    serialize_buffer(value, buf);
}

/// SerializeBytesBuffer serializes `bytes.Buffer` type.
// go: SerializeBytesBuffer L2 (takes &[u8] slice of buffer; appends into &mut Vec<u8>)
#[inline]
pub fn serialize_bytes_buffer(value: &[u8], buf: &mut Vec<u8>) {
    serialize_buffer(value, buf);
}

/// SerializeInterface serializes interface type (Go `any` represented as [`SerializableInterface`]).
// go: SerializeInterface L2 (closed SerializableInterface enum replacing Go any; appends into &mut Vec<u8>)
pub fn serialize_interface(value: &SerializableInterface<'_>, buf: &mut Vec<u8>) {
    match value {
        SerializableInterface::Bool(v) => {
            buf.push(BoolType);
            serialize_bool(*v, buf);
        }
        SerializableInterface::Int64(v) => {
            buf.push(Int64Type);
            serialize_int64(*v, buf);
        }
        SerializableInterface::Uint64(v) => {
            buf.push(Uint64Type);
            serialize_uint64(*v, buf);
        }
        SerializableInterface::Float64(v) => {
            buf.push(FloatType);
            serialize_float64(*v, buf);
        }
        SerializableInterface::String(v) => {
            buf.push(StringType);
            serialize_string(v, buf);
        }
        SerializableInterface::BinaryJSON(v) => {
            buf.push(BinaryJSONType);
            serialize_binary_json(v, buf);
        }
        SerializableInterface::Opaque(v) => {
            buf.push(OpaqueType);
            serialize_opaque(v, buf);
        }
        SerializableInterface::Time(v) => {
            buf.push(TimeType);
            serialize_time(*v, buf);
        }
        SerializableInterface::Duration(v) => {
            buf.push(DurationType);
            serialize_types_duration(*v, buf);
        }
        SerializableInterface::Nil => {
            buf.push(NilType);
        }
    }
}
