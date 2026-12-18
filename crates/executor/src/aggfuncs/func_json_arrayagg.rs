//! go-file: pkg/executor/aggfuncs/func_json_arrayagg.go
//!
//! `JSON_ARRAYAGG` (part B1 of D12.4).
//!
//! The growing `entries` slice and variable-length JSON value payloads (`String`, `Opaque`,
//! `BinaryJSON`) allocate through [`AggFunc::set_alloc`] (A1, spec §5.3); the manual `memDelta`
//! Go adds up via `getValMemDelta` is dropped (spec §3.6, §9 item 1). The spill serialization
//! methods (`SerializePartialResult`, `DeserializePartialResult`, `deserializeForSpill`) belong
//! to part S.

use allocator_api2::vec::Vec as AllocVec;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_expression::expression::EvalState;
use tidb_types::json::{
    ErrUnsupportedSecondArgumentType, JSONValue, create_binary_json_with_check,
};

use super::aggfuncs::{
    AggFunc, AggFuncUpdateContext, BaseAggFunc, PartialResult, deserialize_partial_result_common,
    partial_result_mut, partial_result_ref,
};
use super::func_json_objectagg::{RealJsonValue, TrackedJsonValue, get_real_json_value};
use super::spill_deserialize_helper::DeserializeHelper;
use super::spill_serialize_helper::SerializeHelper;

/// jsonArrayagg.
#[derive(Clone, Debug)]
pub struct JsonArrayagg {
    pub base: BaseAggFunc,
    /// The allocator of the partial result's `entries` buffer and payloads (A1, spec §5.3).
    alloc: ColAlloc,
}

impl JsonArrayagg {
    /// The function with `entries` in the global allocator until [`AggFunc::set_alloc`].
    // glue: Go struct literal jsonArrayagg{base}
    pub fn new(base: BaseAggFunc) -> Self {
        JsonArrayagg {
            base,
            alloc: ColAlloc::Global,
        }
    }
}

#[derive(Debug)]
pub(crate) struct PartialResult4JsonArrayagg {
    pub(crate) entries: AllocVec<TrackedJsonValue, ColAlloc>,
}

impl AggFunc for JsonArrayagg {
    // go: jsonArrayagg.AllocPartialResult L2 (memDelta dropped, A1; entries in ColAlloc, spec §5.3)
    fn alloc_partial_result(&self) -> PartialResult {
        Box::new(PartialResult4JsonArrayagg {
            entries: AllocVec::new_in(self.alloc.clone()),
        })
    }

    // go: jsonArrayagg.ResetPartialResult L1
    fn reset_partial_result(&self, pr: &mut PartialResult) {
        let p = partial_result_mut::<PartialResult4JsonArrayagg>(pr);
        p.entries.clear();
    }

    // go: jsonArrayagg.AppendFinalResult2Chunk L1
    fn append_final_result2_chunk(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4JsonArrayagg>(pr);
        if p.entries.is_empty() {
            chk.append_null(self.base.col());
            return Ok(());
        }

        let entries: Vec<JSONValue<'_>> = p
            .entries
            .iter()
            .map(TrackedJsonValue::as_json_value)
            .collect();
        let json = create_binary_json_with_check(&JSONValue::Array(entries))?;
        chk.append_json(self.base.col(), &json);
        Ok(())
    }

    // go: jsonArrayagg.UpdatePartialResult L2 (memDelta dropped, A1)
    fn update_partial_result(
        &self,
        ctx: &dyn AggFuncUpdateContext,
        st: &EvalState,
        rows_in_group: &[Row<'_>],
        pr: &mut PartialResult,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4JsonArrayagg>(pr);
        for &row in rows_in_group {
            let item = self.base.args[0].eval(ctx, st, row)?;
            let real_item =
                get_real_json_value(&item, &self.base.args[0].get_type(ctx), &self.alloc)?;
            match real_item {
                RealJsonValue::Supported(val) => p.entries.push(val),
                RealJsonValue::Unsupported(val) => {
                    return Err(
                        ErrUnsupportedSecondArgumentType.gen_with_stack_by_args(vec![val.arg()])
                    );
                }
            }
        }
        Ok(())
    }

    // go: jsonArrayagg.MergePartialResult L2 (memDelta dropped, A1)
    fn merge_partial_result(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        src: &mut PartialResult,
        dst: &mut PartialResult,
    ) -> Result<(), Error> {
        let p1 = partial_result_mut::<PartialResult4JsonArrayagg>(src);
        let p2 = partial_result_mut::<PartialResult4JsonArrayagg>(dst);
        p2.entries.reserve(p1.entries.len());
        for v in &p1.entries {
            p2.entries.push(v.clone_in(&self.alloc));
        }
        Ok(())
    }

    // go: jsonArrayagg.SerializePartialResult L1
    fn serialize_partial_result(
        &self,
        partial_result: &PartialResult,
        chk: &mut Chunk,
        spill_helper: &mut SerializeHelper,
    ) {
        let pr = partial_result_ref::<PartialResult4JsonArrayagg>(partial_result);
        let res_buf = spill_helper.serialize_partial_result4_json_arrayagg(pr);
        chk.append_bytes(self.base.col(), res_buf);
    }

    // go: jsonArrayagg.DeserializePartialResult L2 (memDelta dropped, A1)
    fn deserialize_partial_result(&self, src: &Chunk) -> Vec<PartialResult> {
        deserialize_partial_result_common(src, self.base.ordinal, |helper| {
            self.deserialize_for_spill(helper)
        })
    }

    // glue: A1 3.3 TrackedAlloc of the partial result entries and payloads (spec §5.3)
    fn set_alloc(&mut self, alloc: ColAlloc) {
        self.alloc = alloc;
    }
}

impl JsonArrayagg {
    // go: jsonArrayagg.deserializeForSpill L2 (memDelta dropped, A1)
    fn deserialize_for_spill(&self, helper: &mut DeserializeHelper<'_>) -> Option<PartialResult> {
        let mut pr = self.alloc_partial_result();
        let result = partial_result_mut::<PartialResult4JsonArrayagg>(&mut pr);
        if !helper.deserialize_partial_result4_json_arrayagg(result) {
            return None;
        }
        Some(pr)
    }
}
