//! go-file: pkg/util/serialization/deserialization_util.go
//!
//! Little-endian binary deserializers for aggregate-spill partial results.
//!
//! Every Go `unsafe.Pointer` cast is replaced with safe little-endian byte deserialization
//! (`from_le_bytes` / `MyDecimal::from_wire`) matching Go TiDB v8.5.8's exact 64-bit
//! little-endian wire layout under `#![deny(unsafe_code)]`.

#![allow(non_upper_case_globals)]

use std::borrow::Cow;

use tidb_base::gostd::time as gotime;
use tidb_types::core_time::CoreTime;
use tidb_types::enum_type::Enum;
use tidb_types::json::{BinaryJSON, JSONTypeCode, Opaque};
use tidb_types::mydecimal::{MY_DECIMAL_STRUCT_SIZE, MyDecimal};
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, Time};

use crate::column::Column;

use super::common_util::{
    BinaryJSONType, BoolLen, BoolType, DurationType, Float32Len, Float64Len, FloatType, Int8Len,
    Int32Len, Int64Len, Int64Type, IntLen, InterfaceTypeCodeLen, JSONTypeCodeLen, NilType,
    OpaqueType, SerializableInterface, StringType, TimeDurationLen, TimeLen, TimeType, Uint8Len,
    Uint32Len, Uint64Len, Uint64Type,
};

/// PosAndBuf is the cursor parameter of all `deserialize_*` functions.
#[derive(Clone, Copy, Debug, Default)]
pub struct PosAndBuf<'a> {
    pub buf: &'a [u8],
    pub pos: i64,
}

impl<'a> PosAndBuf<'a> {
    /// Creates a `PosAndBuf` positioned at offset 0 of `buf`.
    // glue: constructor for Go PosAndBuf{Buf: buf, Pos: 0}
    #[inline]
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Reset resets data in `PosAndBuf` to row `idx` of `col`.
    // go: PosAndBuf.Reset L1
    #[inline]
    pub fn reset(&mut self, col: &'a Column, idx: usize) {
        self.buf = col.get_bytes(idx);
        self.pos = 0;
    }

    /// Reads `N` bytes starting at `self.pos` and advances `self.pos` by `advance`.
    // glue: bounds-checked fixed-width read replacing Go unsafe.Pointer deref
    #[inline]
    fn read_fixed<const N: usize>(&mut self, advance: i64) -> [u8; N] {
        let start = usize::try_from(self.pos).expect("PosAndBuf.pos is negative");
        let end = start
            .checked_add(N)
            .expect("PosAndBuf read length overflow");
        let mut out = [0u8; N];
        out.copy_from_slice(&self.buf[start..end]);
        self.pos += advance;
        out
    }
}

// go: deserializeBuffer L1
fn deserialize_buffer<'a>(pos_and_buf: &mut PosAndBuf<'a>) -> &'a [u8] {
    let buf_len = deserialize_int(pos_and_buf);
    let len = usize::try_from(buf_len).expect("negative serialized buffer length");
    let start = usize::try_from(pos_and_buf.pos).expect("PosAndBuf.pos is negative");
    let end = start.checked_add(len).expect("PosAndBuf slice overflow");
    let ret_val = &pos_and_buf.buf[start..end];
    pos_and_buf.pos += buf_len as i64;
    ret_val
}

/// DeserializeByte deserializes byte type.
// go: DeserializeByte L1
#[inline]
pub fn deserialize_byte(pos_and_buf: &mut PosAndBuf<'_>) -> u8 {
    let idx = usize::try_from(pos_and_buf.pos).expect("PosAndBuf.pos is negative");
    let ret_val = pos_and_buf.buf[idx];
    pos_and_buf.pos += 1;
    ret_val
}

/// DeserializeBool deserializes bool type.
// go: DeserializeBool L2 (safe != 0 check replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_bool(pos_and_buf: &mut PosAndBuf<'_>) -> bool {
    let [b] = pos_and_buf.read_fixed::<1>(BoolLen);
    b != 0
}

/// DeserializeInt deserializes int type (64-bit little-endian matching Go `int` on 64-bit hosts).
// go: DeserializeInt L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_int(pos_and_buf: &mut PosAndBuf<'_>) -> isize {
    let bytes = pos_and_buf.read_fixed::<8>(IntLen);
    i64::from_le_bytes(bytes) as isize
}

/// DeserializeInt8 deserializes int8 type.
// go: DeserializeInt8 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_int8(pos_and_buf: &mut PosAndBuf<'_>) -> i8 {
    let bytes = pos_and_buf.read_fixed::<1>(Int8Len);
    i8::from_le_bytes(bytes)
}

/// DeserializeUint8 deserializes uint8 type.
// go: DeserializeUint8 L2 (safe byte decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_uint8(pos_and_buf: &mut PosAndBuf<'_>) -> u8 {
    let [b] = pos_and_buf.read_fixed::<1>(Uint8Len);
    b
}

/// DeserializeInt32 deserializes int32 type.
// go: DeserializeInt32 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_int32(pos_and_buf: &mut PosAndBuf<'_>) -> i32 {
    let bytes = pos_and_buf.read_fixed::<4>(Int32Len);
    i32::from_le_bytes(bytes)
}

/// DeserializeUint32 deserializes uint32 type.
// go: DeserializeUint32 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_uint32(pos_and_buf: &mut PosAndBuf<'_>) -> u32 {
    let bytes = pos_and_buf.read_fixed::<4>(Uint32Len);
    u32::from_le_bytes(bytes)
}

/// DeserializeUint64 deserializes uint64 type.
// go: DeserializeUint64 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_uint64(pos_and_buf: &mut PosAndBuf<'_>) -> u64 {
    let bytes = pos_and_buf.read_fixed::<8>(Uint64Len);
    u64::from_le_bytes(bytes)
}

/// DeserializeInt64 deserializes int64 type.
// go: DeserializeInt64 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_int64(pos_and_buf: &mut PosAndBuf<'_>) -> i64 {
    let bytes = pos_and_buf.read_fixed::<8>(Int64Len);
    i64::from_le_bytes(bytes)
}

/// DeserializeFloat32 deserializes float32 type.
// go: DeserializeFloat32 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_float32(pos_and_buf: &mut PosAndBuf<'_>) -> f32 {
    let bytes = pos_and_buf.read_fixed::<4>(Float32Len);
    f32::from_bits(u32::from_le_bytes(bytes))
}

/// DeserializeFloat64 deserializes float64 type.
// go: DeserializeFloat64 L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_float64(pos_and_buf: &mut PosAndBuf<'_>) -> f64 {
    let bytes = pos_and_buf.read_fixed::<8>(Float64Len);
    f64::from_bits(u64::from_le_bytes(bytes))
}

/// DeserializeMyDecimal deserializes MyDecimal type (40-byte Go struct image).
// go: DeserializeMyDecimal L2 (safe MyDecimal::from_wire replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_my_decimal(pos_and_buf: &mut PosAndBuf<'_>) -> MyDecimal {
    let bytes = pos_and_buf.read_fixed::<MY_DECIMAL_STRUCT_SIZE>(MY_DECIMAL_STRUCT_SIZE as i64);
    MyDecimal::from_wire(&bytes).expect("invalid MyDecimal image in serialized spill buffer")
}

/// DeserializeTime deserializes Time type (8-byte raw `CoreTime` LE image).
// go: DeserializeTime L2 (safe CoreTime LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_time(pos_and_buf: &mut PosAndBuf<'_>) -> Time {
    let bytes = pos_and_buf.read_fixed::<8>(TimeLen);
    Time::from_raw(CoreTime(u64::from_le_bytes(bytes)))
}

/// DeserializeTimeDuration deserializes `time.Duration` type.
// go: DeserializeTimeDuration L2 (safe LE decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_time_duration(pos_and_buf: &mut PosAndBuf<'_>) -> gotime::Duration {
    let bytes = pos_and_buf.read_fixed::<8>(TimeDurationLen);
    i64::from_le_bytes(bytes)
}

/// DeserializeTypesDuration deserializes `types.Duration` type.
// go: DeserializeTypesDuration L1
#[inline]
pub fn deserialize_types_duration(pos_and_buf: &mut PosAndBuf<'_>) -> Duration {
    let duration = deserialize_time_duration(pos_and_buf);
    let fsp = deserialize_int(pos_and_buf);
    Duration { duration, fsp }
}

/// DeserializeJSONTypeCode deserializes `JSONTypeCode` type.
// go: DeserializeJSONTypeCode L2 (safe byte decode replacing Go unsafe.Pointer)
#[inline]
pub fn deserialize_json_type_code(pos_and_buf: &mut PosAndBuf<'_>) -> JSONTypeCode {
    let [b] = pos_and_buf.read_fixed::<1>(JSONTypeCodeLen);
    b
}

/// DeserializeBinaryJSON deserializes `BinaryJSON` type.
// go: DeserializeBinaryJSON L1
#[inline]
pub fn deserialize_binary_json(pos_and_buf: &mut PosAndBuf<'_>) -> BinaryJSON<'static> {
    let type_code = deserialize_json_type_code(pos_and_buf);
    let buf = deserialize_buffer(pos_and_buf);
    BinaryJSON::owned(type_code, buf.to_vec())
}

/// DeserializeSet deserializes `Set` type.
// go: DeserializeSet L1
#[inline]
pub fn deserialize_set(pos_and_buf: &mut PosAndBuf<'_>) -> Set {
    let value = deserialize_uint64(pos_and_buf);
    let name = deserialize_string(pos_and_buf);
    Set { name, value }
}

/// DeserializeEnum deserializes `Enum` type.
// go: DeserializeEnum L1
#[inline]
pub fn deserialize_enum(pos_and_buf: &mut PosAndBuf<'_>) -> Enum {
    let value = deserialize_uint64(pos_and_buf);
    let name = deserialize_string(pos_and_buf);
    Enum { name, value }
}

/// DeserializeOpaque deserializes `Opaque` type.
// go: DeserializeOpaque L1
#[inline]
pub fn deserialize_opaque(pos_and_buf: &mut PosAndBuf<'_>) -> Opaque<'static> {
    let type_code = deserialize_byte(pos_and_buf);
    let buf = deserialize_buffer(pos_and_buf);
    Opaque {
        type_code,
        buf: Cow::Owned(buf.to_vec()),
    }
}

/// DeserializeString deserializes String type (M-BYTES: Go string is `Vec<u8>`).
// go: DeserializeString L1
#[inline]
pub fn deserialize_string(pos_and_buf: &mut PosAndBuf<'_>) -> Vec<u8> {
    deserialize_buffer(pos_and_buf).to_vec()
}

/// DeserializeBytesBuffer deserializes `bytes.Buffer` type.
// go: DeserializeBytesBuffer L2 (returns Vec<u8> replacing Go *bytes.Buffer)
#[inline]
pub fn deserialize_bytes_buffer(pos_and_buf: &mut PosAndBuf<'_>) -> Vec<u8> {
    deserialize_buffer(pos_and_buf).to_vec()
}

/// Borrows the length-prefixed byte slice from `pos_and_buf` without copying, for callers
/// that copy directly into a [`crate::ColAlloc`]-backed container (A1 3.3).
// glue: zero-copy view over deserialize_buffer for ColAlloc callers (A1 3.3)
#[inline]
pub fn deserialize_bytes_slice<'a>(pos_and_buf: &mut PosAndBuf<'a>) -> &'a [u8] {
    deserialize_buffer(pos_and_buf)
}

/// DeserializeInterface deserializes interface type.
// go: DeserializeInterface L2 (returns closed SerializableInterface enum replacing Go any)
pub fn deserialize_interface(pos_and_buf: &mut PosAndBuf<'_>) -> SerializableInterface<'static> {
    let idx = usize::try_from(pos_and_buf.pos).expect("PosAndBuf.pos is negative");
    let data_type = pos_and_buf.buf[idx];
    pos_and_buf.pos += InterfaceTypeCodeLen;

    match data_type {
        BoolType => SerializableInterface::Bool(deserialize_bool(pos_and_buf)),
        Int64Type => SerializableInterface::Int64(deserialize_int64(pos_and_buf)),
        Uint64Type => SerializableInterface::Uint64(deserialize_uint64(pos_and_buf)),
        FloatType => SerializableInterface::Float64(deserialize_float64(pos_and_buf)),
        StringType => SerializableInterface::String(Cow::Owned(deserialize_string(pos_and_buf))),
        BinaryJSONType => SerializableInterface::BinaryJSON(deserialize_binary_json(pos_and_buf)),
        OpaqueType => SerializableInterface::Opaque(deserialize_opaque(pos_and_buf)),
        TimeType => SerializableInterface::Time(deserialize_time(pos_and_buf)),
        DurationType => SerializableInterface::Duration(deserialize_types_duration(pos_and_buf)),
        NilType => SerializableInterface::Nil,
        _ => panic!("Invalid data type happens in agg spill deserializing!"),
    }
}
