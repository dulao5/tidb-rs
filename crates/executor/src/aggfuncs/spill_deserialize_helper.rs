//! go-file: pkg/executor/aggfuncs/spill_deserialize_helper.go
//!
//! Deserializes aggregate function partial results from a spilled chunk column.
//!
//! Variable-length partial-result payloads (`GROUP_CONCAT`, `JSON_ARRAYAGG`, `JSON_OBJECTAGG`)
//! allocate through the partial result's [`ColAlloc`] so `TrackedAlloc` accounts their real
//! memory automatically; Go's manual `memDelta` return on
//! `deserializePartialResult4JsonObjectAgg` is omitted accordingly.

use allocator_api2::vec::Vec as AllocVec;
use tidb_chunk::ColAlloc;
use tidb_chunk::column::Column;
use tidb_chunk::serialization::{self as util, PosAndBuf};
use tidb_kv::hack::new_mem_aware_map_in;
use tidb_types::enum_type::Enum;
use tidb_types::json::BinaryJSON;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::set_type::Set;
use tidb_types::time::{Duration, Time};

use super::aggfuncs::box_bytes_in;
use super::func_avg::{PartialResult4AvgDecimal, PartialResult4AvgFloat64};
use super::func_bitfuncs::PartialResult4BitFunc;
use super::func_count::PartialResult4Count;
use super::func_first_row::PartialResult4FirstRow;
use super::func_group_concat::{BasePartialResult4GroupConcat, PartialResult4GroupConcat};
use super::func_json_arrayagg::PartialResult4JsonArrayagg;
use super::func_json_objectagg::{JsonEntry, PartialResult4JsonObjectAgg, TrackedJsonValue};
use super::func_max_min::PartialResult4MaxMin;
use super::func_sum::{PartialResult4SumDecimal, PartialResult4SumFloat64};

pub(crate) struct DeserializeHelper<'a> {
    column: &'a Column,
    read_row_index: usize,
    total_row_cnt: usize,
    pab: PosAndBuf<'a>,
}

// go: newDeserializeHelper L1
pub(crate) fn new_deserialize_helper<'a>(
    column: &'a Column,
    row_num: usize,
) -> DeserializeHelper<'a> {
    DeserializeHelper {
        column,
        read_row_index: 0,
        total_row_cnt: row_num,
        pab: PosAndBuf::default(),
    }
}

impl<'a> DeserializeHelper<'a> {
    // go: deserializeHelper.deserializePartialResult4Count L1
    pub(crate) fn deserialize_partial_result4_count(
        &mut self,
        dst: &mut PartialResult4Count,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            *dst = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinInt L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_int(
        &mut self,
        dst: &mut PartialResult4MaxMin<i64>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinUint L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_uint(
        &mut self,
        dst: &mut PartialResult4MaxMin<u64>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_uint64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinDecimal L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_decimal(
        &mut self,
        dst: &mut PartialResult4MaxMin<MyDecimal>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_my_decimal(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinFloat32 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_float32(
        &mut self,
        dst: &mut PartialResult4MaxMin<f32>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_float32(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinFloat64 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_float64(
        &mut self,
        dst: &mut PartialResult4MaxMin<f64>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_float64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinTime L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_time(
        &mut self,
        dst: &mut PartialResult4MaxMin<Time>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_time(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinDuration L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_duration(
        &mut self,
        dst: &mut PartialResult4MaxMin<Duration>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_types_duration(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinString L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_string(
        &mut self,
        dst: &mut PartialResult4MaxMin<Vec<u8>>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_string(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinJSON L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_json(
        &mut self,
        dst: &mut PartialResult4MaxMin<BinaryJSON<'static>>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_binary_json(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinEnum L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_enum(
        &mut self,
        dst: &mut PartialResult4MaxMin<Enum>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_enum(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4MaxMinSet L1
    #[allow(dead_code)] // Wired by the follow-up change for func_max_min.rs
    pub(crate) fn deserialize_partial_result4_max_min_set(
        &mut self,
        dst: &mut PartialResult4MaxMin<Set>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.is_null = util::deserialize_bool(&mut self.pab);
            dst.val = util::deserialize_set(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4AvgDecimal L1
    pub(crate) fn deserialize_partial_result4_avg_decimal(
        &mut self,
        dst: &mut PartialResult4AvgDecimal,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.sum = util::deserialize_my_decimal(&mut self.pab);
            dst.count = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4AvgFloat64 L1
    pub(crate) fn deserialize_partial_result4_avg_float64(
        &mut self,
        dst: &mut PartialResult4AvgFloat64,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.sum = util::deserialize_float64(&mut self.pab);
            dst.count = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4SumDecimal L1
    pub(crate) fn deserialize_partial_result4_sum_decimal(
        &mut self,
        dst: &mut PartialResult4SumDecimal,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.val = util::deserialize_my_decimal(&mut self.pab);
            dst.not_null_row_count = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4SumFloat64 L1
    pub(crate) fn deserialize_partial_result4_sum_float64(
        &mut self,
        dst: &mut PartialResult4SumFloat64,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            dst.val = util::deserialize_float64(&mut self.pab);
            dst.not_null_row_count = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializeBasePartialResult4GroupConcat L2 (allocates buffer in dst's ColAlloc for A1 memory accounting)
    pub(crate) fn deserialize_base_partial_result4_group_concat(
        &mut self,
        dst: &mut BasePartialResult4GroupConcat,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            let alloc = dst.vals_buf.allocator().clone();
            dst.vals_buf = AllocVec::new_in(alloc.clone());
            let has_buffer = util::deserialize_bool(&mut self.pab);
            if has_buffer {
                let bytes = util::deserialize_bytes_slice(&mut self.pab);
                let mut buf = AllocVec::with_capacity_in(bytes.len(), alloc);
                buf.extend_from_slice(bytes);
                dst.buffer = Some(buf);
            } else {
                dst.buffer = None;
            }
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4GroupConcat L1
    pub(crate) fn deserialize_partial_result4_group_concat(
        &mut self,
        dst: &mut PartialResult4GroupConcat,
    ) -> bool {
        self.deserialize_base_partial_result4_group_concat(&mut dst.base)
    }

    // go: deserializeHelper.deserializePartialResult4BitFunc L1
    pub(crate) fn deserialize_partial_result4_bit_func(
        &mut self,
        dst: &mut PartialResult4BitFunc,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            *dst = util::deserialize_uint64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4JsonArrayagg L2 (allocates JSON payloads in dst.entries's ColAlloc for A1)
    pub(crate) fn deserialize_partial_result4_json_arrayagg(
        &mut self,
        dst: &mut PartialResult4JsonArrayagg,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            let alloc = dst.entries.allocator().clone();
            let byte_num = self.pab.buf.len() as i64;
            while self.pab.pos < byte_num {
                let iface = util::deserialize_interface(&mut self.pab);
                let val = TrackedJsonValue::from_serializable_interface(iface, &alloc);
                dst.entries.push(val);
            }
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4JsonObjectAgg L2 (memDelta dropped, A1; allocates map, keys, and payloads in ColAlloc)
    pub(crate) fn deserialize_partial_result4_json_object_agg(
        &mut self,
        dst: &mut PartialResult4JsonObjectAgg,
        alloc: &ColAlloc,
    ) -> bool {
        dst.entries = new_mem_aware_map_in(0, alloc.clone());
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            let byte_num = self.pab.buf.len() as i64;
            while self.pab.pos < byte_num {
                let key = util::deserialize_bytes_slice(&mut self.pab);
                let key_boxed = box_bytes_in(key, alloc.clone());
                let iface = util::deserialize_interface(&mut self.pab);
                let real_val = TrackedJsonValue::from_serializable_interface(iface, alloc);
                dst.entries.set_ext(key_boxed, JsonEntry(real_val));
            }
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializeBasePartialResult4FirstRow L2 (flattened is_null/got_first_row fields on PartialResult4FirstRow<T>)
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    fn deserialize_base_partial_result4_first_row(&mut self) -> (bool, bool) {
        let is_null = util::deserialize_bool(&mut self.pab);
        let got_first_row = util::deserialize_bool(&mut self.pab);
        (is_null, got_first_row)
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowInt L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_int(
        &mut self,
        dst: &mut PartialResult4FirstRow<i64>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_int64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowFloat32 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_float32(
        &mut self,
        dst: &mut PartialResult4FirstRow<f32>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_float32(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowFloat64 L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_float64(
        &mut self,
        dst: &mut PartialResult4FirstRow<f64>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_float64(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowDecimal L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_decimal(
        &mut self,
        dst: &mut PartialResult4FirstRow<MyDecimal>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_my_decimal(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowString L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_string(
        &mut self,
        dst: &mut PartialResult4FirstRow<Vec<u8>>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_string(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowTime L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_time(
        &mut self,
        dst: &mut PartialResult4FirstRow<Time>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_time(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowDuration L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_duration(
        &mut self,
        dst: &mut PartialResult4FirstRow<Duration>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_types_duration(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowJSON L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_json(
        &mut self,
        dst: &mut PartialResult4FirstRow<BinaryJSON<'static>>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_binary_json(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowEnum L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_enum(
        &mut self,
        dst: &mut PartialResult4FirstRow<Enum>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_enum(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }

    // go: deserializeHelper.deserializePartialResult4FirstRowSet L1
    #[allow(dead_code)] // Wired by the follow-up change for func_first_row.rs
    pub(crate) fn deserialize_partial_result4_first_row_set(
        &mut self,
        dst: &mut PartialResult4FirstRow<Set>,
    ) -> bool {
        if self.read_row_index < self.total_row_cnt {
            self.pab.reset(self.column, self.read_row_index);
            (dst.is_null, dst.got_first_row) = self.deserialize_base_partial_result4_first_row();
            dst.val = util::deserialize_set(&mut self.pab);
            self.read_row_index += 1;
            return true;
        }
        false
    }
}
