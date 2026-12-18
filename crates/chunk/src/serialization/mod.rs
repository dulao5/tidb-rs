//! Port of Go TiDB v8.5.8 `pkg/util/serialization` (binary encoding for spilled aggregate
//! partial results).
//!
//! Placed in `tidb-chunk` because [`PosAndBuf::reset`] reads directly from a [`crate::Column`].
//! All 49 Go functions are ported with zero `unsafe` code, matching Go's exact 64-bit
//! little-endian wire layout.

pub mod common_util;
pub mod deserialization_util;
pub mod serialization_util;

pub use common_util::{
    BinaryJSONType, BoolLen, BoolType, ByteLen, DurationType, Float32Len, Float64Len, FloatType,
    Int8Len, Int32Len, Int64Len, Int64Type, IntLen, InterfaceTypeCodeLen, JSONTypeCodeLen, NilType,
    OpaqueType, SerializableInterface, StringType, TimeDurationLen, TimeLen, TimeType, Uint8Len,
    Uint32Len, Uint64Len, Uint64Type, UnsafePointerLen,
};
pub use deserialization_util::{
    PosAndBuf, deserialize_binary_json, deserialize_bool, deserialize_byte,
    deserialize_bytes_buffer, deserialize_bytes_slice, deserialize_enum, deserialize_float32,
    deserialize_float64, deserialize_int, deserialize_int8, deserialize_int32, deserialize_int64,
    deserialize_interface, deserialize_json_type_code, deserialize_my_decimal, deserialize_opaque,
    deserialize_set, deserialize_string, deserialize_time, deserialize_time_duration,
    deserialize_types_duration, deserialize_uint8, deserialize_uint32, deserialize_uint64,
};
pub use serialization_util::{
    serialize_binary_json, serialize_bool, serialize_byte, serialize_bytes_buffer, serialize_enum,
    serialize_float32, serialize_float64, serialize_go_time_duration, serialize_int,
    serialize_int8, serialize_int32, serialize_int64, serialize_interface,
    serialize_json_type_code, serialize_my_decimal, serialize_opaque, serialize_set,
    serialize_string, serialize_time, serialize_types_duration, serialize_uint8, serialize_uint32,
    serialize_uint64,
};

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use tidb_base::mysql;
    use tidb_parser::types::FieldType;
    use tidb_types::enum_type::Enum;
    use tidb_types::json::{JSONTypeCodeObject, Opaque, parse_binary_json_from_string};
    use tidb_types::mydecimal::{MY_DECIMAL_STRUCT_SIZE, MyDecimal};
    use tidb_types::set_type::Set;
    use tidb_types::time::{Duration, Time, from_date, new_time};

    use crate::chunk::new_chunk_with_capacity;

    use super::*;

    #[test]
    fn primitives_roundtrip_and_wire_layout() {
        let mut buf = Vec::new();
        serialize_byte(0xAB, &mut buf);
        serialize_bool(true, &mut buf);
        serialize_bool(false, &mut buf);
        serialize_int(-1234567890123, &mut buf);
        serialize_int8(-128, &mut buf);
        serialize_uint8(255, &mut buf);
        serialize_int32(i32::MIN, &mut buf);
        serialize_uint32(u32::MAX, &mut buf);
        serialize_int64(i64::MIN, &mut buf);
        serialize_uint64(u64::MAX, &mut buf);
        serialize_float32(-0.0_f32, &mut buf);
        serialize_float32(f32::INFINITY, &mut buf);
        serialize_float64(std::f64::consts::PI, &mut buf);
        serialize_float64(f64::NAN, &mut buf);
        serialize_go_time_duration(-987_654_321, &mut buf);
        serialize_json_type_code(JSONTypeCodeObject, &mut buf);

        let expected_len = (ByteLen
            + BoolLen * 2
            + IntLen
            + Int8Len
            + Uint8Len
            + Int32Len
            + Uint32Len
            + Int64Len
            + Uint64Len
            + Float32Len * 2
            + Float64Len * 2
            + TimeDurationLen
            + JSONTypeCodeLen) as usize;
        assert_eq!(buf.len(), expected_len);

        let mut pab = PosAndBuf::new(&buf);
        assert_eq!(deserialize_byte(&mut pab), 0xAB);
        assert!(deserialize_bool(&mut pab));
        assert!(!deserialize_bool(&mut pab));
        assert_eq!(deserialize_int(&mut pab), -1234567890123);
        assert_eq!(deserialize_int8(&mut pab), -128);
        assert_eq!(deserialize_uint8(&mut pab), 255);
        assert_eq!(deserialize_int32(&mut pab), i32::MIN);
        assert_eq!(deserialize_uint32(&mut pab), u32::MAX);
        assert_eq!(deserialize_int64(&mut pab), i64::MIN);
        assert_eq!(deserialize_uint64(&mut pab), u64::MAX);
        let f32_neg_zero = deserialize_float32(&mut pab);
        assert_eq!(f32_neg_zero.to_bits(), (-0.0_f32).to_bits());
        assert_eq!(deserialize_float32(&mut pab), f32::INFINITY);
        assert_eq!(deserialize_float64(&mut pab), std::f64::consts::PI);
        assert!(deserialize_float64(&mut pab).is_nan());
        assert_eq!(deserialize_time_duration(&mut pab), -987_654_321);
        assert_eq!(deserialize_json_type_code(&mut pab), JSONTypeCodeObject);
        assert_eq!(pab.pos as usize, buf.len());
    }

    #[test]
    fn complex_types_and_column_reset_roundtrip() {
        let mut dec = MyDecimal::default();
        dec.from_string(b"-12345678901234567890.987654321").unwrap();
        let tm = new_time(
            from_date(2026, 12, 18, 13, 45, 59, 654321),
            mysql::TypeDatetime,
            6,
        );
        let dur = Duration {
            duration: 3_661_000_000_000,
            fsp: 3,
        };
        let bj = parse_binary_json_from_string(br#"{"a":[1,true,null,"hi"]}"#).unwrap();
        let en = Enum {
            name: b"beta".to_vec(),
            value: 2,
        };
        let st = Set {
            name: b"a,c".to_vec(),
            value: 5,
        };
        let op = Opaque {
            type_code: mysql::TypeBlob,
            buf: Cow::Borrowed(&[0x00, 0xFF, 0x10, 0x20]),
        };

        let mut buf = Vec::new();
        serialize_my_decimal(&dec, &mut buf);
        assert_eq!(buf.len(), MY_DECIMAL_STRUCT_SIZE);
        serialize_time(tm, &mut buf);
        serialize_types_duration(dur, &mut buf);
        serialize_binary_json(&bj, &mut buf);
        serialize_enum(&en, &mut buf);
        serialize_set(&st, &mut buf);
        serialize_opaque(&op, &mut buf);
        serialize_string(b"raw\x00bytes\xff", &mut buf);
        serialize_bytes_buffer(b"buffer payload", &mut buf);

        let ft = FieldType::new(mysql::TypeBlob);
        let mut chk = new_chunk_with_capacity(&[ft], 2);
        chk.append_bytes(0, b"ignored");
        chk.append_bytes(0, &buf);

        let mut pab = PosAndBuf::default();
        pab.reset(chk.column(0), 1);

        assert_eq!(
            deserialize_my_decimal(&mut pab).to_string(),
            dec.to_string()
        );
        assert_eq!(deserialize_time(&mut pab), tm);
        assert_eq!(deserialize_types_duration(&mut pab), dur);
        let bj2 = deserialize_binary_json(&mut pab);
        assert_eq!(bj2.type_code, bj.type_code);
        assert_eq!(bj2.value.as_ref(), bj.value.as_ref());
        assert_eq!(deserialize_enum(&mut pab), en);
        assert_eq!(deserialize_set(&mut pab), st);
        assert_eq!(deserialize_opaque(&mut pab), op);
        assert_eq!(deserialize_string(&mut pab), b"raw\x00bytes\xff");
        assert_eq!(deserialize_bytes_buffer(&mut pab), b"buffer payload");
        assert_eq!(pab.pos as usize, buf.len());
    }

    #[test]
    fn interface_all_nine_variants_roundtrip() {
        let tm: Time = new_time(from_date(2025, 1, 2, 3, 4, 5, 0), mysql::TypeDate, 0);
        let dur = Duration {
            duration: -123456,
            fsp: 6,
        };
        let bj = parse_binary_json_from_string(br#"[1, 2, "three"]"#).unwrap();
        let op = Opaque {
            type_code: mysql::TypeBit,
            buf: Cow::Borrowed(&[0x01, 0x02]),
        };

        let items = vec![
            SerializableInterface::Bool(true),
            SerializableInterface::Int64(-42),
            SerializableInterface::Uint64(u64::MAX),
            SerializableInterface::Float64(1.25),
            SerializableInterface::String(Cow::Borrowed(b"hello")),
            SerializableInterface::BinaryJSON(bj.as_ref()),
            SerializableInterface::Opaque(op.clone()),
            SerializableInterface::Time(tm),
            SerializableInterface::Duration(dur),
            SerializableInterface::Nil,
        ];

        let mut buf = Vec::new();
        for item in &items {
            serialize_interface(item, &mut buf);
        }

        let mut pab = PosAndBuf::new(&buf);
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Bool(true)
        ));
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Int64(-42)
        ));
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Uint64(v) if v == u64::MAX
        ));
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Float64(v) if v.to_bits() == 1.25_f64.to_bits()
        ));
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::String(s) if s.as_ref() == b"hello"
        ));
        match deserialize_interface(&mut pab) {
            SerializableInterface::BinaryJSON(got) => {
                assert_eq!(got.type_code, bj.type_code);
                assert_eq!(got.value.as_ref(), bj.value.as_ref());
            }
            other => panic!("expected BinaryJSON, got {other:?}"),
        }
        match deserialize_interface(&mut pab) {
            SerializableInterface::Opaque(got) => assert_eq!(got, op),
            other => panic!("expected Opaque, got {other:?}"),
        }
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Time(t) if t == tm
        ));
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Duration(d) if d == dur
        ));
        assert!(matches!(
            deserialize_interface(&mut pab),
            SerializableInterface::Nil
        ));
        assert_eq!(pab.pos as usize, buf.len());
    }

    #[test]
    #[should_panic(expected = "Invalid data type happens in agg spill deserializing!")]
    fn interface_unknown_tag_panics_like_go() {
        let buf = [99u8];
        let mut pab = PosAndBuf::new(&buf);
        let _ = deserialize_interface(&mut pab);
    }
}
