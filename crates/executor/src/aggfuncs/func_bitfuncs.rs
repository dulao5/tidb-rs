//! go-file: pkg/executor/aggfuncs/func_bitfuncs.go
//!
//! BIT_OR, BIT_XOR and BIT_AND over the first argument evaluated as an integer (part A of
//! D12.4). Their builders leave `retTp` nil (Go), so `BaseAggFunc::ret_tp` is `None`.

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_expression::expression::EvalState;

use super::aggfuncs::{
    AggFunc, AggFuncUpdateContext, BaseAggFunc, PartialResult, SlidingWindowAggFunc,
    deserialize_partial_result_common, partial_result_mut, partial_result_ref,
};
use super::spill_deserialize_helper::DeserializeHelper;
use super::spill_serialize_helper::SerializeHelper;

/// baseBitAggFunc, embedded in the bit functions.
#[derive(Clone, Debug)]
pub struct BaseBitAggFunc {
    pub base: BaseAggFunc,
}

pub(crate) type PartialResult4BitFunc = u64;

impl BaseBitAggFunc {
    // go: baseBitAggFunc.AllocPartialResult L2 (memDelta dropped, A1)
    pub fn alloc_partial_result(&self) -> PartialResult {
        Box::new(PartialResult4BitFunc::default())
    }

    // go: baseBitAggFunc.ResetPartialResult L1
    pub fn reset_partial_result(&self, pr: &mut PartialResult) {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        *p = 0;
    }

    // go: baseBitAggFunc.AppendFinalResult2Chunk L1
    pub fn append_final_result2_chunk(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        chk.append_uint64(self.base.col(), *p);
        Ok(())
    }

    // go: baseBitAggFunc.SerializePartialResult L1
    pub fn serialize_partial_result(
        &self,
        partial_result: &PartialResult,
        chk: &mut Chunk,
        spill_helper: &mut SerializeHelper,
    ) {
        let pr = *partial_result_ref::<PartialResult4BitFunc>(partial_result);
        let res_buf = spill_helper.serialize_partial_result4_bit_func(pr);
        chk.append_bytes(self.base.col(), res_buf);
    }

    // go: baseBitAggFunc.DeserializePartialResult L2 (memDelta dropped, A1)
    pub fn deserialize_partial_result(&self, src: &Chunk) -> Vec<PartialResult> {
        deserialize_partial_result_common(src, self.base.ordinal, |helper| {
            self.deserialize_for_spill(helper)
        })
    }

    // go: baseBitAggFunc.deserializeForSpill L2 (memDelta dropped, A1)
    fn deserialize_for_spill(&self, helper: &mut DeserializeHelper<'_>) -> Option<PartialResult> {
        let mut pr = self.alloc_partial_result();
        let result = partial_result_mut::<PartialResult4BitFunc>(&mut pr);
        if !helper.deserialize_partial_result4_bit_func(result) {
            return None;
        }
        Some(pr)
    }
}

#[derive(Clone, Debug)]
pub struct BitOrUint64 {
    pub base: BaseBitAggFunc,
}

impl AggFunc for BitOrUint64 {
    // glue: baseBitAggFunc.AllocPartialResult through the embedded struct (M-SELF)
    fn alloc_partial_result(&self) -> PartialResult {
        self.base.alloc_partial_result()
    }

    // glue: baseBitAggFunc.ResetPartialResult through the embedded struct (M-SELF)
    fn reset_partial_result(&self, pr: &mut PartialResult) {
        self.base.reset_partial_result(pr)
    }

    // glue: baseBitAggFunc.AppendFinalResult2Chunk through the embedded struct (M-SELF)
    fn append_final_result2_chunk(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), Error> {
        self.base.append_final_result2_chunk(sctx, pr, chk)
    }

    // glue: baseBitAggFunc.SerializePartialResult through the embedded struct (M-SELF)
    fn serialize_partial_result(
        &self,
        partial_result: &PartialResult,
        chk: &mut Chunk,
        spill_helper: &mut SerializeHelper,
    ) {
        self.base
            .serialize_partial_result(partial_result, chk, spill_helper);
    }

    // glue: baseBitAggFunc.DeserializePartialResult through the embedded struct (M-SELF)
    fn deserialize_partial_result(&self, src: &Chunk) -> Vec<PartialResult> {
        self.base.deserialize_partial_result(src)
    }

    // go: bitOrUint64.UpdatePartialResult L2 (memDelta dropped, A1)
    fn update_partial_result(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        st: &EvalState,
        rows_in_group: &[Row<'_>],
        pr: &mut PartialResult,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        for &row in rows_in_group {
            let Some(input_value) = self.base.base.args[0].eval_int(sctx, st, row)? else {
                continue;
            };
            *p |= input_value as u64;
        }
        Ok(())
    }

    // go: bitOrUint64.MergePartialResult L2 (memDelta dropped, A1)
    fn merge_partial_result(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        src: &mut PartialResult,
        dst: &mut PartialResult,
    ) -> Result<(), Error> {
        let p1 = *partial_result_mut::<PartialResult4BitFunc>(src);
        let p2 = partial_result_mut::<PartialResult4BitFunc>(dst);
        *p2 |= p1;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct BitXorUint64 {
    pub base: BaseBitAggFunc,
}

impl AggFunc for BitXorUint64 {
    // glue: baseBitAggFunc.AllocPartialResult through the embedded struct (M-SELF)
    fn alloc_partial_result(&self) -> PartialResult {
        self.base.alloc_partial_result()
    }

    // glue: baseBitAggFunc.ResetPartialResult through the embedded struct (M-SELF)
    fn reset_partial_result(&self, pr: &mut PartialResult) {
        self.base.reset_partial_result(pr)
    }

    // glue: baseBitAggFunc.AppendFinalResult2Chunk through the embedded struct (M-SELF)
    fn append_final_result2_chunk(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), Error> {
        self.base.append_final_result2_chunk(sctx, pr, chk)
    }

    // glue: baseBitAggFunc.SerializePartialResult through the embedded struct (M-SELF)
    fn serialize_partial_result(
        &self,
        partial_result: &PartialResult,
        chk: &mut Chunk,
        spill_helper: &mut SerializeHelper,
    ) {
        self.base
            .serialize_partial_result(partial_result, chk, spill_helper);
    }

    // glue: baseBitAggFunc.DeserializePartialResult through the embedded struct (M-SELF)
    fn deserialize_partial_result(&self, src: &Chunk) -> Vec<PartialResult> {
        self.base.deserialize_partial_result(src)
    }

    // go: bitXorUint64.UpdatePartialResult L2 (memDelta dropped, A1)
    fn update_partial_result(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        st: &EvalState,
        rows_in_group: &[Row<'_>],
        pr: &mut PartialResult,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        for &row in rows_in_group {
            let Some(input_value) = self.base.base.args[0].eval_int(sctx, st, row)? else {
                continue;
            };
            *p ^= input_value as u64;
        }
        Ok(())
    }

    // go: bitXorUint64.MergePartialResult L2 (memDelta dropped, A1)
    fn merge_partial_result(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        src: &mut PartialResult,
        dst: &mut PartialResult,
    ) -> Result<(), Error> {
        let p1 = *partial_result_mut::<PartialResult4BitFunc>(src);
        let p2 = partial_result_mut::<PartialResult4BitFunc>(dst);
        *p2 ^= p1;
        Ok(())
    }

    // glue: Go type assertion agg.(SlidingWindowAggFunc) (spec §5.1)
    fn as_sliding_window(&self) -> Option<&dyn SlidingWindowAggFunc> {
        Some(self)
    }
}

impl SlidingWindowAggFunc for BitXorUint64 {
    // go: bitXorUint64.Slide L1
    fn slide<'a>(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        st: &EvalState,
        get_row: &dyn Fn(u64) -> Row<'a>,
        last_start: u64,
        last_end: u64,
        shift_start: u64,
        shift_end: u64,
        pr: &mut PartialResult,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        for i in 0..shift_start {
            let Some(input_value) =
                self.base.base.args[0].eval_int(sctx, st, get_row(last_start + i))?
            else {
                continue;
            };
            *p ^= input_value as u64;
        }
        for i in 0..shift_end {
            let Some(input_value) =
                self.base.base.args[0].eval_int(sctx, st, get_row(last_end + i))?
            else {
                continue;
            };
            *p ^= input_value as u64;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct BitAndUint64 {
    pub base: BaseBitAggFunc,
}

impl AggFunc for BitAndUint64 {
    // go: bitAndUint64.AllocPartialResult L2 (memDelta dropped, A1)
    fn alloc_partial_result(&self) -> PartialResult {
        let p: PartialResult4BitFunc = u64::MAX;
        Box::new(p)
    }

    // go: bitAndUint64.ResetPartialResult L1
    fn reset_partial_result(&self, pr: &mut PartialResult) {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        *p = u64::MAX;
    }

    // glue: baseBitAggFunc.AppendFinalResult2Chunk through the embedded struct (M-SELF)
    fn append_final_result2_chunk(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), Error> {
        self.base.append_final_result2_chunk(sctx, pr, chk)
    }

    // glue: baseBitAggFunc.SerializePartialResult through the embedded struct (M-SELF)
    fn serialize_partial_result(
        &self,
        partial_result: &PartialResult,
        chk: &mut Chunk,
        spill_helper: &mut SerializeHelper,
    ) {
        self.base
            .serialize_partial_result(partial_result, chk, spill_helper);
    }

    // glue: baseBitAggFunc.DeserializePartialResult through the embedded struct (M-SELF)
    fn deserialize_partial_result(&self, src: &Chunk) -> Vec<PartialResult> {
        self.base.deserialize_partial_result(src)
    }

    // go: bitAndUint64.UpdatePartialResult L2 (memDelta dropped, A1)
    fn update_partial_result(
        &self,
        sctx: &dyn AggFuncUpdateContext,
        st: &EvalState,
        rows_in_group: &[Row<'_>],
        pr: &mut PartialResult,
    ) -> Result<(), Error> {
        let p = partial_result_mut::<PartialResult4BitFunc>(pr);
        for &row in rows_in_group {
            let Some(input_value) = self.base.base.args[0].eval_int(sctx, st, row)? else {
                continue;
            };
            *p &= input_value as u64;
        }
        Ok(())
    }

    // go: bitAndUint64.MergePartialResult L2 (memDelta dropped, A1)
    fn merge_partial_result(
        &self,
        _sctx: &dyn AggFuncUpdateContext,
        src: &mut PartialResult,
        dst: &mut PartialResult,
    ) -> Result<(), Error> {
        let p1 = *partial_result_mut::<PartialResult4BitFunc>(src);
        let p2 = partial_result_mut::<PartialResult4BitFunc>(dst);
        *p2 &= p1;
        Ok(())
    }
}
