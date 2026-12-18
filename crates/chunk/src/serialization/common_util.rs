//! go-file: pkg/util/serialization/common_util.go
//!
//! Type tags and fixed 64-bit little-endian wire sizes shared by [`super::serialization_util`]
//! and [`super::deserialization_util`] for aggregate-spill partial-result encoding.
//!
//! Go uses `unsafe.Sizeof(...)` and `unsafe.Pointer` casts directly on little-endian 64-bit
//! memory; Rust defines the same exact byte widths and encodes/decodes via safe little-endian
//! byte helpers under `#![deny(unsafe_code)]`.

#![allow(non_upper_case_globals)]

use std::borrow::Cow;
use std::mem::size_of;

use tidb_types::json::{BinaryJSON, JSONTypeCode, Opaque};
use tidb_types::time::{Duration, Time};

// These types are used for serializing or deserializing interface type.
pub const BoolType: u8 = 0;
pub const Int64Type: u8 = 1;
pub const Uint64Type: u8 = 2;
pub const FloatType: u8 = 3;
pub const StringType: u8 = 4;
pub const BinaryJSONType: u8 = 5;
pub const OpaqueType: u8 = 6;
pub const TimeType: u8 = 7;
pub const DurationType: u8 = 8;
/// Extension for `go-bug-fixed` (`dulao5/tidb-rs#1249`): Go TiDB v8.5.8's `SerializeInterface`
/// omits `nil` and panics on `JSON_ARRAYAGG(NULL)` / `JSON_OBJECTAGG(k, NULL)` during spill.
pub const NilType: u8 = 9;

pub const InterfaceTypeCodeLen: i64 = 1;
pub const JSONTypeCodeLen: i64 = size_of::<JSONTypeCode>() as i64;
pub const BoolLen: i64 = size_of::<bool>() as i64;
pub const ByteLen: i64 = size_of::<u8>() as i64;
pub const Int8Len: i64 = size_of::<i8>() as i64;
pub const Uint8Len: i64 = size_of::<u8>() as i64;
/// Go's `int` on 64-bit targets (`unsafe.Sizeof(int(0)) == 8`).
pub const IntLen: i64 = 8;
pub const Int32Len: i64 = size_of::<i32>() as i64;
pub const Uint32Len: i64 = size_of::<u32>() as i64;
pub const Int64Len: i64 = size_of::<i64>() as i64;
pub const Uint64Len: i64 = size_of::<u64>() as i64;
pub const Float32Len: i64 = size_of::<f32>() as i64;
pub const Float64Len: i64 = size_of::<f64>() as i64;
/// Go's `types.Time` is `struct { coreTime uint64 }` (`unsafe.Sizeof(types.Time{}) == 8`).
pub const TimeLen: i64 = size_of::<Time>() as i64;
/// Go's `time.Duration` is `int64` (`unsafe.Sizeof(time.Duration(0)) == 8`).
pub const TimeDurationLen: i64 = size_of::<i64>() as i64;
/// Go's `unsafe.Pointer` width on 64-bit targets.
pub const UnsafePointerLen: i64 = size_of::<usize>() as i64;

const _: () = {
    assert!(TimeLen == 8);
    assert!(JSONTypeCodeLen == 1);
    assert!(BoolLen == 1);
    assert!(UnsafePointerLen == 8);
};

/// Closed sum type for Go's `any` values accepted by [`super::serialize_interface`] and
/// returned by [`super::deserialize_interface`].
///
/// Mirrors Go's `BoolType`..=`DurationType` switch in `serialization_util.go` /
/// `deserialization_util.go` without boxing or `unsafe`.
#[derive(Clone, Debug)]
pub enum SerializableInterface<'a> {
    Bool(bool),
    Int64(i64),
    Uint64(u64),
    Float64(f64),
    String(Cow<'a, [u8]>),
    BinaryJSON(BinaryJSON<'a>),
    Opaque(Opaque<'a>),
    Time(Time),
    Duration(Duration),
    /// SQL `NULL` / Go `nil` interface value (`dulao5/tidb-rs#1249`, `go-bug-fixed`).
    Nil,
}
