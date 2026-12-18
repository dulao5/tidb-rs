//! go-file: pkg/executor/aggfuncs/spill_serialize_helper.go
//!
//! Serializes aggregate function partial results into a reusable byte buffer for parallel
//! `HashAggExec` disk spilling.

use tidb_chunk::serialization as util;
use tidb_types::enum_type::Enum;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, Time};

use super::func_avg::{PartialResult4AvgDecimal, PartialResult4AvgFloat64};
use super::func_bitfuncs::PartialResult4BitFunc;
use super::func_count::PartialResult4Count;
use super::func_first_row::PartialResult4FirstRow;
use super::func_group_concat::{BasePartialResult4GroupConcat, PartialResult4GroupConcat};
use super::func_json_arrayagg::PartialResult4JsonArrayagg;
use super::func_json_objectagg::PartialResult4JsonObjectAgg;
use super::func_max_min::PartialResult4MaxMin;
use super::func_sum::{PartialResult4SumDecimal, PartialResult4SumFloat64};

/// SerializeHelper is the helper for serializing agg function meta data.
#[derive(Clone, Debug)]
pub struct SerializeHelper {
    buf: Vec<u8>,
}

/// NewSerializeHelper creates a new SerializeHelper.
// go: NewSerializeHelper L1
pub fn new_serialize_helper() -> SerializeHelper {
    SerializeHelper {
        buf: Vec::with_capacity(64),
    }
}

impl Default for SerializeHelper {
    // glue: Default impl delegating to NewSerializeHelper
    fn default() -> Self {
        new_serialize_helper()
    }
}

impl SerializeHelper {
    // go: SerializeHelper.serializePartialResult4Count L1
    pub(crate) fn serialize_partial_result4_count(&mut self, value: PartialResult4Count) -> &[u8] {
        self.buf.clear();
        util::serialize_int64(value, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinInt L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_int(
        &mut self,
        value: &PartialResult4MaxMin<i64>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_int64(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinUint L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_uint(
        &mut self,
        value: &PartialResult4MaxMin<u64>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_uint64(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinDecimal L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_decimal(
        &mut self,
        value: &PartialResult4MaxMin<MyDecimal>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_my_decimal(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinFloat32 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_float32(
        &mut self,
        value: &PartialResult4MaxMin<f32>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_float32(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinFloat64 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_float64(
        &mut self,
        value: &PartialResult4MaxMin<f64>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_float64(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinTime L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_time(
        &mut self,
        value: &PartialResult4MaxMin<Time>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_time(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinDuration L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_duration(
        &mut self,
        value: &PartialResult4MaxMin<Duration>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_types_duration(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinString L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_string(
        &mut self,
        value: &PartialResult4MaxMin<Vec<u8>>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_string(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinJSON L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_json(
        &mut self,
        value: &PartialResult4MaxMin<BinaryJSON<'static>>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_binary_json(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinEnum L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_enum(
        &mut self,
        value: &PartialResult4MaxMin<Enum>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_enum(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4MaxMinSet L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn serialize_partial_result4_max_min_set(
        &mut self,
        value: &PartialResult4MaxMin<Set>,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_bool(value.is_null, &mut self.buf);
        util::serialize_set(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4AvgDecimal L1
    pub(crate) fn serialize_partial_result4_avg_decimal(
        &mut self,
        value: &PartialResult4AvgDecimal,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_my_decimal(&value.sum, &mut self.buf);
        util::serialize_int64(value.count, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4AvgFloat64 L1
    pub(crate) fn serialize_partial_result4_avg_float64(
        &mut self,
        value: &PartialResult4AvgFloat64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_float64(value.sum, &mut self.buf);
        util::serialize_int64(value.count, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4SumDecimal L1
    pub(crate) fn serialize_partial_result4_sum_decimal(
        &mut self,
        value: &PartialResult4SumDecimal,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_my_decimal(&value.val, &mut self.buf);
        util::serialize_int64(value.not_null_row_count, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4SumFloat64 L1
    pub(crate) fn serialize_partial_result4_sum_float64(
        &mut self,
        value: &PartialResult4SumFloat64,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_float64(value.val, &mut self.buf);
        util::serialize_int64(value.not_null_row_count, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializeBasePartialResult4GroupConcat L1
    pub(crate) fn serialize_base_partial_result4_group_concat(
        &mut self,
        value: &BasePartialResult4GroupConcat,
    ) -> &[u8] {
        self.buf.clear();
        if let Some(buffer) = &value.buffer {
            util::serialize_bool(true, &mut self.buf);
            util::serialize_bytes_buffer(buffer, &mut self.buf);
        } else {
            util::serialize_bool(false, &mut self.buf);
        }
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4GroupConcat L1
    pub(crate) fn serialize_partial_result4_group_concat(
        &mut self,
        value: &PartialResult4GroupConcat,
    ) -> &[u8] {
        self.serialize_base_partial_result4_group_concat(&value.base)
    }

    // go: SerializeHelper.serializePartialResult4BitFunc L1
    pub(crate) fn serialize_partial_result4_bit_func(
        &mut self,
        value: PartialResult4BitFunc,
    ) -> &[u8] {
        self.buf.clear();
        util::serialize_uint64(value, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4JsonArrayagg L1
    pub(crate) fn serialize_partial_result4_json_arrayagg(
        &mut self,
        value: &PartialResult4JsonArrayagg,
    ) -> &[u8] {
        self.buf.clear();
        for entry in &value.entries {
            let iface = entry.to_serializable_interface();
            util::serialize_interface(&iface, &mut self.buf);
        }
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4JsonObjectAgg L1
    pub(crate) fn serialize_partial_result4_json_object_agg(
        &mut self,
        value: &PartialResult4JsonObjectAgg,
    ) -> &[u8] {
        self.buf.clear();
        for (key, entry) in &value.entries.m {
            util::serialize_string(key, &mut self.buf);
            let iface = entry.0.to_serializable_interface();
            util::serialize_interface(&iface, &mut self.buf);
        }
        &self.buf
    }

    // go: SerializeHelper.serializeBasePartialResult4FirstRow L2 (flattened is_null/got_first_row fields on PartialResult4FirstRow<T>)
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    fn serialize_base_partial_result4_first_row(&mut self, is_null: bool, got_first_row: bool) {
        self.buf.clear();
        util::serialize_bool(is_null, &mut self.buf);
        util::serialize_bool(got_first_row, &mut self.buf);
    }

    // go: SerializeHelper.serializePartialResult4FirstRowDecimal L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_decimal(
        &mut self,
        value: &PartialResult4FirstRow<MyDecimal>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_my_decimal(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowInt L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_int(
        &mut self,
        value: &PartialResult4FirstRow<i64>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_int64(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowTime L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_time(
        &mut self,
        value: &PartialResult4FirstRow<Time>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_time(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowString L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_string(
        &mut self,
        value: &PartialResult4FirstRow<Vec<u8>>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_string(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowFloat32 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_float32(
        &mut self,
        value: &PartialResult4FirstRow<f32>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_float32(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowFloat64 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_float64(
        &mut self,
        value: &PartialResult4FirstRow<f64>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_float64(value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowDuration L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_duration(
        &mut self,
        value: &PartialResult4FirstRow<Duration>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_int64(value.val.duration, &mut self.buf);
        util::serialize_int(value.val.fsp, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowJSON L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_json(
        &mut self,
        value: &PartialResult4FirstRow<BinaryJSON<'static>>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_binary_json(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowEnum L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_enum(
        &mut self,
        value: &PartialResult4FirstRow<Enum>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_enum(&value.val, &mut self.buf);
        &self.buf
    }

    // go: SerializeHelper.serializePartialResult4FirstRowSet L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn serialize_partial_result4_first_row_set(
        &mut self,
        value: &PartialResult4FirstRow<Set>,
    ) -> &[u8] {
        self.serialize_base_partial_result4_first_row(value.is_null, value.got_first_row);
        util::serialize_set(&value.val, &mut self.buf);
        &self.buf
    }
}
