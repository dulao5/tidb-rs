//! go-file: pkg/expression/builtin_grouping.go
//!
//! Block D08.9 (`MISC4`): `groupingImplFunctionClass` and `BuiltinGroupingImplSig`
//! (`GROUPING()` implementation for ROLLUP / GROUPING SETS).
#![allow(non_upper_case_globals)]

use std::collections::BTreeSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::mysql;
use tidb_chunk::{Chunk, Column};
use tidb_parser::types::ETInt;

use crate::ast_funcs as ast;
use crate::builtin::{BaseFunctionClass, GroupingFunctionMetadata, new_base_builtin_func_with_tp};
use crate::builtin_registry::FunctionClass;
use crate::context::{BuildContext, EvalContext};
use crate::eval::{Args, BuiltinFunc, SigDesc, SigExtra, SigView, rt};
use crate::expression::{EvalState, ExprRef};
use tidb_expression_macros::eval_fn;

/// `tipb.GroupingMode_ModeBitAnd` (1): bit-AND comparison against grouping masks.
pub const GROUPING_MODE_BIT_AND: i32 = 1;
/// `tipb.GroupingMode_ModeNumericCmp` (2): `groupingID <= k` numeric threshold comparison.
pub const GROUPING_MODE_NUMERIC_CMP: i32 = 2;
/// `tipb.GroupingMode_ModeNumericSet` (3): set membership lookup of `groupingID`.
pub const GROUPING_MODE_NUMERIC_SET: i32 = 3;

/// `tipb.ScalarFuncSig_GroupingSig` (4573).
pub const SCALAR_FUNC_SIG_GROUPING_SIG: i32 = 4573;

/// Metadata state of [`BuiltinGroupingImplSig`], stored in [`SigExtra::Grouping`].
///
/// Go stores `groupingMarks` as `[]map[uint64]struct{}`; `BTreeSet<u64>` preserves set
/// semantics with deterministic sorted iteration (matching `ReHashCode`'s `slices.Sort`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupingMeta {
    /// `mode tipb.GroupingMode` (0 when uninitialized).
    pub mode: i32,
    /// `groupingMarks []map[uint64]struct{}`.
    pub grouping_marks: Vec<BTreeSet<u64>>,
    /// `isMetaInited bool`.
    pub is_meta_inited: bool,
}

impl GroupingMeta {
    /// Owned heap bytes of `grouping_marks` and its `BTreeSet<u64>` nodes.
    // glue: A3 (recursive Expr heap accounting for SigExtra::Grouping)
    pub(crate) fn heap_size(&self) -> usize {
        use std::mem::size_of;
        let mut n = self.grouping_marks.capacity() * size_of::<BTreeSet<u64>>();
        for set in &self.grouping_marks {
            let len = set.len();
            if len > 0 {
                // `std::collections::BTreeSet<u64>` uses B=6 (up to 11 keys per leaf node).
                let leaf_node = 11 * size_of::<u64>() + 32;
                let nodes = if len <= 11 { 1 } else { len.div_ceil(6) };
                n += nodes * leaf_node;
            }
        }
        n
    }

    /// `SetMetadata` fills the grouping function with comparison `grouping_marks` when
    /// rewriting a grouping function.
    // go: BuiltinGroupingImplSig.SetMetadata L1
    pub fn set_metadata(
        &mut self,
        mode: i32,
        grouping_marks: Vec<BTreeSet<u64>>,
    ) -> Result<(), Error> {
        self.set_grouping_mode(mode);
        self.set_meta_grouping_marks(grouping_marks);
        self.is_meta_inited = true;
        if let Err(err) = self.check_metadata() {
            let msg = format!("grouping meta check err: {err}");
            tidb_base::log_error!(&msg);
            self.is_meta_inited = false;
            return Err(err);
        }
        Ok(())
    }

    // go: BuiltinGroupingImplSig.setGroupingMode L1
    pub fn set_grouping_mode(&mut self, mode: i32) {
        self.mode = mode;
    }

    // go: BuiltinGroupingImplSig.setMetaGroupingMarks L1
    pub fn set_meta_grouping_marks(&mut self, grouping_marks: Vec<BTreeSet<u64>>) {
        self.grouping_marks = grouping_marks;
    }

    /// Returns the grouping mode of the grouping function.
    // go: BuiltinGroupingImplSig.GetGroupingMode L1
    pub fn get_grouping_mode(&self) -> i32 {
        self.mode
    }

    /// Returns the grouping marks of the grouping function.
    // go: BuiltinGroupingImplSig.GetMetaGroupingMarks L1
    pub fn get_meta_grouping_marks(&self) -> &[BTreeSet<u64>] {
        &self.grouping_marks
    }

    /// Returns the protobuf metadata payload for pushdown (`tipb.GroupingFunctionMetadata`).
    /// On invalid/uninitialized metadata, logs the error and returns an empty metadata payload
    /// (`mode = None`), causing protobuf marshaling to fail on the required `mode` field just
    /// like Go's `&tipb.GroupingFunctionMetadata{}`.
    // go: BuiltinGroupingImplSig.metadata L1
    pub fn metadata(&self) -> GroupingFunctionMetadata {
        if let Err(err) = self.check_metadata() {
            let msg = format!("grouping meta check err: {err}");
            tidb_base::log_error!(&msg);
            return GroupingFunctionMetadata::default();
        }
        let grouping_marks = self
            .grouping_marks
            .iter()
            .map(|mark| mark.iter().copied().collect())
            .collect();
        GroupingFunctionMetadata {
            mode: Some(self.mode),
            grouping_marks,
        }
    }

    // go: BuiltinGroupingImplSig.checkMetadata L1
    pub fn check_metadata(&self) -> Result<(), Error> {
        if !self.is_meta_inited {
            return Err(Error::plain("Meta data hasn't been initialized"));
        }
        let mode = self.get_grouping_mode();
        let grouping_marks = self.get_meta_grouping_marks();
        if mode != GROUPING_MODE_BIT_AND
            && mode != GROUPING_MODE_NUMERIC_CMP
            && mode != GROUPING_MODE_NUMERIC_SET
        {
            return Err(Error::plain(format!(
                "Mode of meta data in grouping function is invalid. input mode: {mode}"
            )));
        } else if mode == GROUPING_MODE_BIT_AND || mode == GROUPING_MODE_NUMERIC_CMP {
            for grouping_mark in grouping_marks {
                if grouping_mark.len() != 1 {
                    return Err(Error::plain(format!(
                        "Invalid number of groupingID. mode: {mode}, number of groupingID: {}",
                        self.grouping_marks.len()
                    )));
                }
            }
        }
        Ok(())
    }

    // go: BuiltinGroupingImplSig.groupingImplBitAnd L1
    pub fn grouping_impl_bit_and(&self, grouping_id: u64) -> i64 {
        let mut res = 0u64;
        for grouping_mark in self.get_meta_grouping_marks() {
            // for Bit-And mode, there is only one element in groupingMark.
            for &k in grouping_mark {
                res <<= 1;
                if (grouping_id & k) == 0 {
                    // col is not needed, being filled with null and grouped. = 1
                    res += 1;
                }
                // col is needed in this grouping set, meaning not being grouped. = 0
            }
        }
        res as i64
    }

    // go: BuiltinGroupingImplSig.groupingImplNumericCmp L1
    pub fn grouping_impl_numeric_cmp(&self, grouping_id: u64) -> i64 {
        let mut res = 0u64;
        for grouping_mark in self.get_meta_grouping_marks() {
            // for Num-Cmp mode, there is only one element in groupingMark.
            for &k in grouping_mark {
                res <<= 1;
                if grouping_id <= k {
                    // col is not needed, being filled with null and grouped. = 1
                    res += 1;
                }
                // col is needed, meaning not being grouped. = 0
            }
        }
        res as i64
    }

    // go: BuiltinGroupingImplSig.groupingImplNumericSet L1
    pub fn grouping_impl_numeric_set(&self, grouping_id: u64) -> i64 {
        let mut res = 0u64;
        for grouping_mark in self.get_meta_grouping_marks() {
            res <<= 1;
            // for Num-Set mode, traverse the set to find the match.
            if !grouping_mark.contains(&grouping_id) {
                // in Num-Set mode, this set maintains the needed-col's grouping set (GIDs)
                // when not present, col is not needed, being filled with null and grouped. = 1
                res += 1;
            }
            // it means col is needed, meaning not being filled with null and grouped. = 0
        }
        res as i64
    }

    // go: BuiltinGroupingImplSig.grouping L1
    pub fn grouping(&self, grouping_id: u64) -> i64 {
        match self.mode {
            GROUPING_MODE_BIT_AND => self.grouping_impl_bit_and(grouping_id),
            GROUPING_MODE_NUMERIC_CMP => self.grouping_impl_numeric_cmp(grouping_id),
            GROUPING_MODE_NUMERIC_SET => self.grouping_impl_numeric_set(grouping_id),
            _ => 0,
        }
    }
}

/// `groupingImplFunctionClass` (`ast.Grouping`, minArgs = 1, maxArgs = 1).
#[derive(Debug)]
pub struct GroupingImplFunctionClass {
    /// Embedded `baseFunctionClass`.
    pub base: BaseFunctionClass,
}

/// `funcs[ast.Grouping]`.
pub static GROUPING_CLASS: GroupingImplFunctionClass = GroupingImplFunctionClass {
    base: BaseFunctionClass {
        func_name: ast::Grouping,
        min_args: 1,
        max_args: 1,
    },
};

impl FunctionClass for GroupingImplFunctionClass {
    // go: groupingImplFunctionClass.getFunction L1
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<ExprRef>,
    ) -> Result<BuiltinFunc, Error> {
        self.base.verify_args(&args)?;
        let mut bf =
            new_base_builtin_func_with_tp(ctx, self.base.func_name, args, ETInt, &[ETInt])?;
        // grouping(x,y,z) is an unsigned UInt64 (matching Go's comment).
        Arc::make_mut(&mut bf.tp).add_flag(mysql::UnsignedFlag);
        // default filled meta is invalid for grouping evaluation, so is_meta_inited is false.
        let mut bf = bf.with_sig(&BuiltinGroupingImplSig);
        bf.extra = SigExtra::Grouping(GroupingMeta::default());
        Ok(bf)
    }
}

// glue: extract GroupingMeta from SigExtra::Grouping
fn grouping_meta(f: &BuiltinFunc) -> Option<&GroupingMeta> {
    match &f.extra {
        SigExtra::Grouping(m) => Some(m),
        _ => None,
    }
}

/// `BuiltinGroupingImplSig.evalInt`.
///
/// Go does not override `vectorized()` on `BuiltinGroupingImplSig`, so it inherits
/// `baseBuiltinFunc.vectorized() == false` (`novec`); `EvalExpr` always uses the row path.
// go: BuiltinGroupingImplSig.evalInt L1
// go: BuiltinGroupingImplSig.Clone L2 (BuiltinFunc::clone_from_base clones SigExtra::Grouping including mode, groupingMarks, and isMetaInited)
#[eval_fn(Int, lazy, novec)]
pub fn grouping_eval_int(
    ctx: &dyn EvalContext,
    f: &impl SigView,
    args: &mut impl Args,
) -> Result<Option<i64>, Error> {
    let Some(meta) = grouping_meta(f) else {
        return Err(Error::plain("Meta data is not initialized"));
    };
    if !meta.is_meta_inited {
        return Err(Error::plain("Meta data is not initialized"));
    }
    let Some(grouping_id) = args.int(ctx, 0)? else {
        return Ok(None);
    };
    Ok(Some(meta.grouping(grouping_id as u64)))
}

/// Vector helper matching Go's `BuiltinGroupingImplSig.groupingVec`.
// go: BuiltinGroupingImplSig.groupingVec L1
pub fn grouping_vec(
    meta: &GroupingMeta,
    grouping_ids: &Column,
    row_num: usize,
    result: &mut Column,
) {
    let mut out = rt::IntOut::new(result, row_num, &[]);
    match meta.mode {
        GROUPING_MODE_BIT_AND => {
            for i in 0..row_num {
                out.set(i, meta.grouping_impl_bit_and(grouping_ids.get_uint64(i)));
            }
        }
        GROUPING_MODE_NUMERIC_CMP => {
            for i in 0..row_num {
                out.set(
                    i,
                    meta.grouping_impl_numeric_cmp(grouping_ids.get_uint64(i)),
                );
            }
        }
        GROUPING_MODE_NUMERIC_SET => {
            for i in 0..row_num {
                out.set(
                    i,
                    meta.grouping_impl_numeric_set(grouping_ids.get_uint64(i)),
                );
            }
        }
        _ => {
            for i in 0..row_num {
                out.set(i, 0);
            }
        }
    }
}

/// Direct vectorized entry point matching Go's `BuiltinGroupingImplSig.vecEvalInt` (note that
/// `BuiltinGroupingImplSig.vectorized` is `false` so `EvalExpr` dispatches to `evalInt`, while
/// direct callers of `VecEvalInt` reach this method).
// go: BuiltinGroupingImplSig.vecEvalInt L2 (row-loop argument evaluation instead of Go bufAllocator; unreachable via eval_expr since vectorized=false)
pub fn grouping_vec_eval_int(
    b: &BuiltinFunc,
    ctx: &dyn EvalContext,
    st: &EvalState,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), Error> {
    let Some(meta) = grouping_meta(b) else {
        return Err(Error::plain("Meta data is not initialized"));
    };
    if !meta.is_meta_inited {
        return Err(Error::plain("Meta data is not initialized"));
    }
    let row_num = input.num_rows();
    let mut buf_val = rt::empty_column();
    let mut out = rt::IntOut::new(&mut buf_val, row_num, &[]);
    for i in 0..row_num {
        match b.args[0].eval_int(ctx, st, input.get_row(i))? {
            Some(v) => out.set(i, v),
            None => out.set_null(i),
        }
    }
    grouping_vec(meta, &buf_val, row_num, result);
    Ok(())
}

/// `BuiltinGroupingImplSig`.
pub static BuiltinGroupingImplSig: SigDesc = SigDesc {
    name: "BuiltinGroupingImplSig",
    pb_code: SCALAR_FUNC_SIG_GROUPING_SIG,
    vectorized: false,
    drivers: GROUPING_EVAL_INT,
    args_fallback: crate::eval::ArgsFallback::None,
};
