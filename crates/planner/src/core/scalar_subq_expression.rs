//! go-file: pkg/planner/core/scalar_subq_expression.go
//!
//! `ScalarSubqueryEvalCtx` and `ScalarSubQueryExpr`: expression placeholder for non-correlated
//! scalar subqueries that can be evaluated lazily during optimization / shown under `EXPLAIN`
//! (`ExplainNonEvaledSubQuery`, D09.2 / D09.6).
//!
//! Mapping:
//! - `ScalarSubQueryExpr.Hash64` / `Equals` implement cascades' `base.HashEquals` (`EXC.B`,
//!   not ported; matching `Column.Hash64` / `Constant.Hash64`).
//! - `ScalarSubqueryEvalCtx` embeds [`crate::baseimpl::Plan`] without storing a session context
//!   (`M-CTX`); [`ScalarSubqueryEvalCtx::self_eval`] and [`ScalarSubqueryEvalCtx::get_col_val`]
//!   take `&mut PlanCtx<'_>` to invoke `eval_subquery_first_row`.
//! - `hashcode` is cached lazily in a [`OnceLock`] (same pattern as `Constant.hashcode`).

// go-exception: EXC.B ScalarSubQueryExpr.Hash64 (cascades base.HashEquals only, D08.1 spec §4)
// go-exception: EXC.B ScalarSubQueryExpr.Equals (cascades base.HashEquals only, D08.1 spec §4)

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_chunk::{Chunk, Column as ChunkColumn, Row};
use tidb_codec::number::encode_int;
use tidb_expression::constant::{Constant, new_null};
use tidb_expression::context::EvalContext;
use tidb_expression::expression::{
    ConstLevel, ConstNone, Expr, ExprRef, ScalarSubQFlag, TraverseAction,
};
use tidb_expression::{Column, Schema};
use tidb_parser::types::FieldType;
use tidb_types::MyDecimal;
use tidb_types::datum::Datum;
use tidb_types::json::BinaryJSON;
use tidb_types::time::{Duration, Time, ZeroDuration, ZeroTime};

use crate::baseimpl::Plan;
use crate::core::preprocess::InfoSchemaHandle;
use crate::physicalop::PhysicalPlanRef;
use crate::planctx::PlanCtx;

/// ScalarSubqueryEvalCtx stores the plan for the subquery, used by [`ScalarSubQueryExpr`].
pub struct ScalarSubqueryEvalCtx {
    pub plan: Plan,

    // The context for evaluating the subquery.
    pub scalar_sub_query: PhysicalPlanRef,
    pub is: Option<InfoSchemaHandle>,
    pub eval_err: Option<Error>,
    pub evaled: bool,

    pub output_col_ids: Vec<i64>,
    pub cols_data: Vec<Datum>,
}

impl fmt::Debug for ScalarSubqueryEvalCtx {
    // glue: Debug formatting for ScalarSubqueryEvalCtx
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScalarSubqueryEvalCtx")
            .field("plan", &self.plan)
            .field("evaled", &self.evaled)
            .field("output_col_ids", &self.output_col_ids)
            .finish()
    }
}

impl ScalarSubqueryEvalCtx {
    /// Returns the evaluated column datum for `col_id`, evaluating the subquery once on demand.
    // go: ScalarSubqueryEvalCtx.getColVal L1 [M-CTX]
    pub fn get_col_val(&mut self, pctx: &mut PlanCtx<'_>, col_id: i64) -> Result<Datum, Error> {
        self.self_eval(pctx)?;
        for (i, &id) in self.output_col_ids.iter().enumerate() {
            if id == col_id {
                return Ok(self.cols_data.get(i).cloned().unwrap_or_default());
            }
        }
        Err(tidb_base::errors::new(format!(
            "Could not found the ScalarSubQueryExpr#{col_id} in the ScalarSubquery_{}",
            self.plan.id()
        )))
    }

    /// Evaluates the subquery once and caches either the first row or the error.
    // go: ScalarSubqueryEvalCtx.selfEval L1 [M-CTX]
    pub fn self_eval(&mut self, pctx: &mut PlanCtx<'_>) -> Result<(), Error> {
        if self.evaled {
            return match &self.eval_err {
                Some(err) => Err(err.clone()),
                None => Ok(()),
            };
        }
        self.evaled = true;
        let eval_fn = pctx.eval_subquery_first_row.clone().ok_or_else(|| {
            blocked(
                "D09.6",
                "EvalSubqueryFirstRow (uncorrelated subquery evaluation)",
            )
        });
        let eval_fn = match eval_fn {
            Ok(f) => f,
            Err(err) => {
                self.eval_err = Some(err.clone());
                return Err(err);
            }
        };
        match eval_fn(pctx.vars, &self.scalar_sub_query, self.is.as_ref()) {
            Ok(row) => {
                self.cols_data = row.unwrap_or_default();
                Ok(())
            }
            Err(err) => {
                self.eval_err = Some(err.clone());
                Err(err)
            }
        }
    }

    /// Schema implements the Plan interface.
    // go: ScalarSubqueryEvalCtx.Schema L1
    pub fn schema(&self) -> Option<&Schema> {
        None
    }

    /// ExplainInfo implements the Plan interface.
    // go: ScalarSubqueryEvalCtx.ExplainInfo L1
    pub fn explain_info(&self) -> String {
        let mut out = String::from("Output: ");
        for (i, id) in self.output_col_ids.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!("ScalarQueryCol#{id}"));
        }
        out
    }
}

/// ScalarSubQueryExpr is an expression placeholder for non-correlated scalar subqueries
/// which can be evaluated during the optimizing phase.
#[derive(Debug)]
pub struct ScalarSubQueryExpr {
    pub scalar_subquery_col_id: i64,

    // The context for evaluating the subquery.
    pub eval_ctx: Arc<Mutex<ScalarSubqueryEvalCtx>>,
    pub eval_err: Option<Error>,
    pub evaled: bool,

    hashcode: OnceLock<Vec<u8>>,

    pub constant: Constant,
}

impl Clone for ScalarSubQueryExpr {
    // glue: Rust Clone impl mirroring ScalarSubQueryExpr.Clone
    fn clone(&self) -> Self {
        let hashcode = OnceLock::new();
        if let Some(hc) = self.hashcode.get() {
            let _ = hashcode.set(hc.clone());
        }
        Self {
            scalar_subquery_col_id: self.scalar_subquery_col_id,
            eval_ctx: Arc::clone(&self.eval_ctx),
            eval_err: self.eval_err.clone(),
            evaled: self.evaled,
            hashcode,
            constant: self.constant.clone(),
        }
    }
}

impl ScalarSubQueryExpr {
    /// Creates a new `ScalarSubQueryExpr` with the given column id, eval context, and return type.
    // glue: Go composite literal &ScalarSubQueryExpr{...}
    pub fn new(
        scalar_subquery_col_id: i64,
        eval_ctx: Arc<Mutex<ScalarSubqueryEvalCtx>>,
        ret_type: FieldType,
    ) -> Self {
        Self {
            scalar_subquery_col_id,
            eval_ctx,
            eval_err: None,
            evaled: false,
            hashcode: OnceLock::new(),
            constant: Constant::new(Datum::default(), ret_type),
        }
    }

    /// Traverse implements the TraverseDown interface.
    // go: ScalarSubQueryExpr.Traverse L1
    pub fn traverse(&self, _action: &mut dyn TraverseAction) -> Self {
        self.clone()
    }

    // go: ScalarSubQueryExpr.selfEvaluate L1 [M-CTX]
    fn self_evaluate(&mut self, pctx: &mut PlanCtx<'_>) -> Result<(), Error> {
        let col_val = self
            .eval_ctx
            .lock()
            .get_col_val(pctx, self.scalar_subquery_col_id);
        match col_val {
            Ok(val) => {
                self.constant.value = val;
                self.evaled = true;
                Ok(())
            }
            Err(err) => {
                self.eval_err = Some(err.clone());
                self.constant = new_null();
                Err(err)
            }
        }
    }

    /// Eval implements the Expression interface.
    // go: ScalarSubQueryExpr.Eval L1 [M-CTX]
    pub fn eval(
        &mut self,
        pctx: &mut PlanCtx<'_>,
        _ctx: &dyn EvalContext,
        _row: Row<'_>,
    ) -> Result<Datum, Error> {
        if self.evaled {
            return Ok(self.constant.value.clone());
        }
        if let Some(err) = &self.eval_err {
            return Err(err.clone());
        }
        self.self_evaluate(pctx)?;
        Ok(self.constant.value.clone())
    }

    /// EvalInt returns the int64 representation of expression.
    // go: ScalarSubQueryExpr.EvalInt L1
    pub fn eval_int(&self, _ctx: &dyn EvalContext, _row: Row<'_>) -> Result<(i64, bool), Error> {
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// EvalReal returns the float64 representation of expression.
    // go: ScalarSubQueryExpr.EvalReal L1
    pub fn eval_real(&self, _ctx: &dyn EvalContext, _row: Row<'_>) -> Result<(f64, bool), Error> {
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// EvalString returns the string representation of expression.
    // go: ScalarSubQueryExpr.EvalString L1
    pub fn eval_string(
        &self,
        _ctx: &dyn EvalContext,
        _row: Row<'_>,
    ) -> Result<(String, bool), Error> {
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// EvalDecimal returns the decimal representation of expression.
    // go: ScalarSubQueryExpr.EvalDecimal L1
    pub fn eval_decimal(
        &self,
        _ctx: &dyn EvalContext,
        _row: Row<'_>,
    ) -> Result<(Option<MyDecimal>, bool), Error> {
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// EvalTime returns the DATE/DATETIME/TIMESTAMP representation of expression.
    // go: ScalarSubQueryExpr.EvalTime L1
    pub fn eval_time(&self, _ctx: &dyn EvalContext, _row: Row<'_>) -> Result<(Time, bool), Error> {
        let _ = ZeroTime;
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// EvalDuration returns the duration representation of expression.
    // go: ScalarSubQueryExpr.EvalDuration L1
    pub fn eval_duration(
        &self,
        _ctx: &dyn EvalContext,
        _row: Row<'_>,
    ) -> Result<(Duration, bool), Error> {
        let _ = ZeroDuration;
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// EvalJSON returns the JSON representation of expression.
    // go: ScalarSubQueryExpr.EvalJSON L1
    pub fn eval_json(
        &self,
        _ctx: &dyn EvalContext,
        _row: Row<'_>,
    ) -> Result<(BinaryJSON<'_>, bool), Error> {
        Err(tidb_base::errors::new(
            "Evaluation methods is not implemented for ScalarSubQueryExpr",
        ))
    }

    /// GetType implements the Expression interface.
    // go: ScalarSubQueryExpr.GetType L1
    pub fn get_type(&self, _ctx: &dyn EvalContext) -> &FieldType {
        &self.constant.ret_type
    }

    /// Clone copies an expression totally.
    // go: ScalarSubQueryExpr.Clone L1
    pub fn clone_expr(&self) -> Self {
        self.clone()
    }

    /// Equal implements the Expression interface.
    // go: ScalarSubQueryExpr.Equal L1
    pub fn equal(&self, _ctx: &dyn EvalContext, other: &ScalarSubQueryExpr) -> bool {
        self.scalar_subquery_col_id == other.scalar_subquery_col_id
    }

    /// IsCorrelated implements the Expression interface.
    // go: ScalarSubQueryExpr.IsCorrelated L1
    pub fn is_correlated(&self) -> bool {
        false
    }

    /// ConstLevel returns the const level for the expression.
    // go: ScalarSubQueryExpr.ConstLevel L1
    pub fn const_level(&self) -> ConstLevel {
        ConstNone
    }

    /// Decorrelate implements the Expression interface.
    // go: ScalarSubQueryExpr.Decorrelate L1
    pub fn decorrelate(&self, _schema: &Schema) -> Self {
        self.clone()
    }

    // go: ScalarSubQueryExpr.resolveIndices L1
    #[allow(dead_code)]
    fn resolve_indices_in_place(&mut self, _schema: &Schema) -> Result<(), Error> {
        Ok(())
    }

    /// ResolveIndices implements the Expression interface.
    // go: ScalarSubQueryExpr.ResolveIndices L1
    pub fn resolve_indices(&self, _schema: &Schema) -> Result<Self, Error> {
        Ok(self.clone())
    }

    /// ResolveIndicesByVirtualExpr implements the Expression interface.
    // go: ScalarSubQueryExpr.ResolveIndicesByVirtualExpr L1
    pub fn resolve_indices_by_virtual_expr(
        &self,
        _ctx: &dyn EvalContext,
        _schema: &Schema,
    ) -> (Self, bool) {
        (self.clone(), false)
    }

    // go: ScalarSubQueryExpr.resolveIndicesByVirtualExpr L1
    #[allow(dead_code)]
    fn resolve_indices_by_virtual_expr_in_place(
        &mut self,
        _ctx: &dyn EvalContext,
        _schema: &Schema,
    ) -> bool {
        false
    }

    /// RemapColumn implements the Expression interface.
    // go: ScalarSubQueryExpr.RemapColumn L1
    pub fn remap_column(&self, _m: &HashMap<i64, Arc<Column>>) -> Result<Self, Error> {
        Ok(self.clone())
    }

    /// ExplainInfo implements the Expression interface.
    // go: ScalarSubQueryExpr.ExplainInfo L1
    pub fn explain_info(&self, _ctx: &dyn EvalContext) -> String {
        self.string()
    }

    /// ExplainNormalizedInfo implements the Expression interface.
    // go: ScalarSubQueryExpr.ExplainNormalizedInfo L1
    pub fn explain_normalized_info(&self) -> String {
        self.string()
    }

    /// HashCode implements the Expression interface.
    // go: ScalarSubQueryExpr.HashCode L1
    pub fn hash_code(&self) -> &[u8] {
        self.hashcode.get_or_init(|| {
            let mut buf = Vec::with_capacity(9);
            buf.push(ScalarSubQFlag);
            encode_int(&mut buf, self.scalar_subquery_col_id);
            buf
        })
    }

    /// CanonicalHashCode implements the Expression interface.
    // go: ScalarSubQueryExpr.CanonicalHashCode L1
    pub fn canonical_hash_code(&self) -> &[u8] {
        self.hash_code()
    }

    /// MemoryUsage implements the Expression interface.
    // go: ScalarSubQueryExpr.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let mut ret = 0i64;
        if self.evaled {
            ret += self.constant.memory_usage();
        }
        ret
    }

    /// String implements the Stringer interface.
    // go: ScalarSubQueryExpr.String L1
    pub fn string(&self) -> String {
        format!("ScalarQueryCol#{}", self.scalar_subquery_col_id)
    }

    /// VecEvalInt evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalInt L1
    pub fn vec_eval_int(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// VecEvalReal evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalReal L1
    pub fn vec_eval_real(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// VecEvalString evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalString L1
    pub fn vec_eval_string(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// VecEvalDecimal evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalDecimal L1
    pub fn vec_eval_decimal(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// VecEvalTime evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalTime L1
    pub fn vec_eval_time(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// VecEvalDuration evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalDuration L1
    pub fn vec_eval_duration(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// VecEvalJSON evaluates this expression in a vectorized manner.
    // go: ScalarSubQueryExpr.VecEvalJSON L1
    pub fn vec_eval_json(
        &self,
        _ctx: &dyn EvalContext,
        _input: &Chunk,
        _result: &mut ChunkColumn,
    ) -> Result<(), Error> {
        Err(tidb_base::errors::new(
            "ScalarSubQueryExpr doesn't implement the vec eval yet",
        ))
    }

    /// Vectorized returns whether the expression can be vectorized.
    // go: ScalarSubQueryExpr.Vectorized L1
    pub fn vectorized(&self) -> bool {
        true
    }
}

impl fmt::Display for ScalarSubQueryExpr {
    // glue: Display delegates to ScalarSubQueryExpr::string
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.string())
    }
}

#[allow(dead_code)]
fn _unused_expr_ref_check(_: Option<ExprRef>, _: Option<Expr>) {}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tidb_base::mysql::TypeLonglong;
    use tidb_expression::BuildContext;
    use tidb_observe::plancodec::id::TypeScalarSubQuery;
    use tidb_sessionctx::exprstatic as es;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
    use tidb_types::datum::new_int_datum;
    use tidb_types::field_type::new_field_type;

    use super::*;
    use crate::baseimpl::new_base_plan;
    use crate::core::physical_plans::PhysicalTableDual;

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test]
    fn scalar_subquery_eval_ctx_caches_result_and_formats_explain_info() {
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let expr_ctx = es::new_expr_context(Vec::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);

        let mut pctx = PlanCtx::new(&mut vars, Arc::clone(&expr_ctx) as _);
        pctx.eval_subquery_first_row = Some(Arc::new(move |_vars, _plan, _is| {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            Ok(Some(vec![new_int_datum(42), new_int_datum(99)]))
        }));

        let dual = PhysicalTableDual {
            row_count: 1,
            ..Default::default()
        }
        .init(&pctx, None, 0);
        let plan = new_base_plan(&pctx, TypeScalarSubQuery, 0);
        let plan_id = plan.id();
        let ssctx = Arc::new(Mutex::new(ScalarSubqueryEvalCtx {
            plan,
            scalar_sub_query: Arc::new(dual),
            is: None,
            eval_err: None,
            evaled: false,
            output_col_ids: vec![10, 20],
            cols_data: Vec::new(),
        }));

        assert!(ssctx.lock().schema().is_none());
        assert_eq!(
            ssctx.lock().explain_info(),
            "Output: ScalarQueryCol#10,ScalarQueryCol#20"
        );

        let mut e1 = ScalarSubQueryExpr::new(10, Arc::clone(&ssctx), new_field_type(TypeLonglong));
        let mut e2 = ScalarSubQueryExpr::new(20, Arc::clone(&ssctx), new_field_type(TypeLonglong));
        let mut missing =
            ScalarSubQueryExpr::new(999, Arc::clone(&ssctx), new_field_type(TypeLonglong));

        assert_eq!(e1.string(), "ScalarQueryCol#10");
        assert_eq!(e1.explain_normalized_info(), "ScalarQueryCol#10");
        assert_eq!(e1.const_level(), ConstNone);
        assert!(!e1.is_correlated());
        assert!(e1.vectorized());
        assert_eq!(e1.memory_usage(), 0);
        assert_eq!(e1.hash_code()[0], ScalarSubQFlag);
        assert_eq!(e1.hash_code(), e1.canonical_hash_code());
        assert_ne!(e1.hash_code(), e2.hash_code());

        let eval_ctx = expr_ctx.get_eval_ctx();
        assert!(e1.equal(&*eval_ctx, &e1.clone_expr()));
        assert!(!e1.equal(&*eval_ctx, &e2));
        assert!(e1.eval_int(&*eval_ctx, Row::default()).is_err());

        let d1 = e1.eval(&mut pctx, &*eval_ctx, Row::default()).unwrap();
        let d2 = e2.eval(&mut pctx, &*eval_ctx, Row::default()).unwrap();
        // Second call hits cached value without re-evaluating.
        let d1_again = e1.eval(&mut pctx, &*eval_ctx, Row::default()).unwrap();
        assert_eq!(d1.get_int64(), 42);
        assert_eq!(d1_again.get_int64(), 42);
        assert_eq!(d2.get_int64(), 99);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(e1.memory_usage() > 0);

        let err = missing
            .eval(&mut pctx, &*eval_ctx, Row::default())
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("Could not found the ScalarSubQueryExpr#999 in the ScalarSubquery_{plan_id}")
        );
    }
}
