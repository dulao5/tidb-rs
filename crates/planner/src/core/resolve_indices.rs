//! go-file: pkg/planner/core/resolve_indices.go
//!
//! `ResolveIndices` of the operators of the first vertical slice (block D10.9): every column
//! reference of an operator gets the position of that column in its child's schema
//! (`Column.Index`), so the executors evaluate expressions by position. Also
//! `refine4NeighbourProj`, which `InjectExtraProjection` (the optimizer driver, block
//! D09.13) calls too.
//!
//! - Go writes the plan in place; Rust writes it through `make_mut_plan` (`M-PLAN`), which is
//!   in place while the statement owns the tree. The only caller is `physicalOptimize`, right
//!   after the best plan leaves FindBestTask's memo and before the plan can enter a plan
//!   cache (N1 §3 item 9.3, A3 spec §3.1): nothing is copied.
//! - Go's `p.SCtx()` is the `ctx` argument (`M-CTX`).
//! - Go writes `Column.Index` / `Column.VirtualExpr` into column objects that several
//!   schemas share (the table reader's schema is its table plan's schema object). In Rust
//!   every node owns its schema (N1 §3.3, D10.1 spec §5 item 2), so such a write reaches only
//!   the node that makes it. The table reader copies the resolved `Index` values of its table
//!   plan's schema back into its own; spec §5 item 1 lists what the other holders do not see.
//! - The operators' `ResolveIndices` are inherent methods here; the `PhysicalPlan` trait
//!   methods in `core/physical_plans.rs` dispatch to them.

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::disjointset::new_int_set;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_expression::scalar_function::new_function_internal;
use tidb_expression::{Column, Expr, ExprRef, Schema, merge_schema, new_schema};

use crate::base::{PhysicalKind, PhysicalPlan};
use crate::core::initialize::flatten_list_push_down_plan;
use crate::core::physical_plans::{
    BasePhysicalAgg, NominalSort, PhysicalExpand, PhysicalHashJoin, PhysicalIndexJoin,
    PhysicalIndexReader, PhysicalLimit, PhysicalMergeJoin, PhysicalProjection, PhysicalSelection,
    PhysicalShuffle, PhysicalSort, PhysicalTableReader, PhysicalTableScan, PhysicalTopN,
    PhysicalWindow, find_plan_by_id,
};
use crate::core::util::{BaseSchemaProducer, PhysicalSchemaProducer};
use crate::logicalop::JoinType;
use crate::physicalop::make_mut_plan;
use crate::planctx::PlanCtx;
use crate::util::ByItems;

impl PhysicalExpand {
    /// ResolveIndicesItself resolve indices for PhysicalPlan itself
    // go: PhysicalExpand.ResolveIndicesItself L1 [M-EXPR]
    pub fn resolve_indices_itself(&mut self) -> Result<(), Error> {
        let child = Arc::clone(&self.sp.base.children[0]);
        // for version 1
        for gs in self.grouping_sets.0.iter_mut() {
            for grouping_exprs in gs.0.iter_mut() {
                for k in 0..grouping_exprs.0.len() {
                    let g_expr = grouping_exprs.0[k].resolve_indices(child.schema())?;
                    grouping_exprs.0[k] = g_expr;
                }
            }
        }
        // for version 2
        for one_level in self.level_exprs.iter_mut() {
            for expr in one_level.iter_mut() {
                // expr in expand level-projections only contains column ref and literal constant projection.
                *expr = expr.resolve_indices(child.schema())?;
            }
        }
        Ok(())
    }

    /// ResolveIndices implements Plan interface.
    // go: PhysicalExpand.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.resolve_indices(ctx)?;
        self.resolve_indices_itself()
    }
}

impl PhysicalProjection {
    /// ResolveIndicesItself resolve indices for PhysicalPlan itself
    // go: PhysicalProjection.ResolveIndicesItself L1 [M-EXPR]
    pub fn resolve_indices_itself(&mut self) -> Result<(), Error> {
        let child = Arc::clone(&self.sp.base.children[0]);
        let child_schema = child.schema();
        let uid_index: Option<std::collections::HashMap<i64, isize>> =
            (self.exprs.len() >= 16 && child_schema.columns.len() >= 16).then(|| {
                let mut m = std::collections::HashMap::with_capacity(child_schema.columns.len());
                for (j, c) in child_schema.columns.iter().enumerate() {
                    match m.entry(c.unique_id) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert(j as isize);
                        }
                        std::collections::hash_map::Entry::Occupied(mut e) => {
                            if child_schema.columns[*e.get() as usize].is_prefix && !c.is_prefix {
                                e.insert(j as isize);
                            }
                        }
                    }
                }
                m
            });
        for i in 0..self.exprs.len() {
            if let Expr::Column(col) = &*self.exprs[i] {
                let idx = if let Some(map) = uid_index.as_ref() {
                    map.get(&col.unique_id).copied().unwrap_or(-1)
                } else {
                    child_schema.column_index(col)
                };
                if idx != -1 {
                    if col.index != idx
                        && let Expr::Column(mc) = Arc::make_mut(&mut self.exprs[i])
                    {
                        mc.index = idx;
                    }
                    continue;
                }
            }
            self.exprs[i] = self.exprs[i].resolve_indices(child_schema)?;
        }
        let Some(child_proj) = child.as_any().downcast_ref::<PhysicalProjection>() else {
            return Ok(());
        };
        refine4_neighbour_proj(self, child_proj);
        Ok(())
    }

    /// ResolveIndices implements Plan interface.
    // go: PhysicalProjection.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.resolve_indices(ctx)?;
        self.resolve_indices_itself()
    }
}

/// `lArg.(*expression.Column)`: the resolved argument of an equal condition, a column (Go's
/// type assertion panics otherwise, as does this).
// glue: M-IFACE (type assertion to *expression.Column)
fn resolved_column(e: &ExprRef) -> Arc<Column> {
    Arc::new(
        e.as_column()
            .expect("interface conversion: expression.Expression is not *expression.Column")
            .clone(),
    )
}

impl PhysicalHashJoin {
    /// ResolveIndicesItself resolve indices for PhyicalPlan itself
    ///
    /// Go writes the new `NewFunctionInternal` result into `EqualConditions[i]` and asserts it
    /// is a `*ScalarFunction`; a nil result (an error, logged) panics at that assertion, as
    /// does this.
    // go: PhysicalHashJoin.ResolveIndicesItself L1 [M-CTX, M-EXPR]
    pub fn resolve_indices_itself(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        let l_schema = self.children()[0].schema().clone_schema();
        let r_schema = self.children()[1].schema().clone_schema();
        let expr_ctx = &*ctx.expr_ctx;
        for i in 0..self.equal_conditions.len() {
            let fun = Arc::clone(&self.equal_conditions[i]);
            let sf = fun.as_scalar_function().expect("a scalar function");
            let l_arg = sf.get_args()[0].resolve_indices(&l_schema)?;
            self.base_join.left_join_keys[i] = resolved_column(&l_arg);
            let r_arg = sf.get_args()[1].resolve_indices(&r_schema)?;
            self.base_join.right_join_keys[i] = resolved_column(&r_arg);
            self.equal_conditions[i] = new_function_internal(
                expr_ctx,
                &sf.func_name.l,
                sf.get_static_type().clone(),
                vec![l_arg, r_arg],
            )
            .filter(|e| e.as_scalar_function().is_some())
            .expect(
                "interface conversion: expression.Expression is not *expression.ScalarFunction",
            );
        }
        for i in 0..self.na_equal_conditions.len() {
            let fun = Arc::clone(&self.na_equal_conditions[i]);
            let sf = fun.as_scalar_function().expect("a scalar function");
            let l_arg = sf.get_args()[0].resolve_indices(&l_schema)?;
            self.base_join.left_na_join_keys[i] = resolved_column(&l_arg);
            let r_arg = sf.get_args()[1].resolve_indices(&r_schema)?;
            self.base_join.right_na_join_keys[i] = resolved_column(&r_arg);
            self.na_equal_conditions[i] = new_function_internal(
                expr_ctx,
                &sf.func_name.l,
                sf.get_static_type().clone(),
                vec![l_arg, r_arg],
            )
            .filter(|e| e.as_scalar_function().is_some())
            .expect(
                "interface conversion: expression.Expression is not *expression.ScalarFunction",
            );
        }
        for i in 0..self.left_conditions.len() {
            self.base_join.left_conditions[i] =
                self.left_conditions[i].resolve_indices(&l_schema)?;
        }
        for i in 0..self.right_conditions.len() {
            self.base_join.right_conditions[i] =
                self.right_conditions[i].resolve_indices(&r_schema)?;
        }

        let merged_schema =
            merge_schema(Some(&l_schema), Some(&r_schema)).expect("both schemas are given");

        for i in 0..self.other_conditions.len() {
            self.base_join.other_conditions[i] =
                self.other_conditions[i].resolve_indices(&merged_schema)?;
        }

        let mut cols_need_resolving = self.schema().len();
        // The last output column of this two join is the generated column to indicate whether the row is matched or not.
        if self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_need_resolving -= 1;
        }
        // To avoid that two plan shares the same column slice.
        let shallow_col_slice = self.schema().columns.clone();
        self.set_schema(new_schema(shallow_col_slice));
        let mut found_cnt = 0;

        // Here we want to resolve all join schema columns directly as a merged schema, and you know same name
        // col in join schema should be separately redirected to corresponded same col in child schema. But two
        // column sets are **NOT** always ordered, see comment: `pingcap/tidb#45831` (discussion_r1481031471)
        // we are using mapping mechanism instead of moving j forward.
        let mut marked = vec![false; merged_schema.len()];
        let schema = self.base_join.sp.schema_mut();
        for i in 0..cols_need_resolving {
            let mut find_idx: isize = -1;
            for (j, merged_col) in merged_schema.columns.iter().enumerate() {
                if !schema.columns[i].equal_column(&Expr::Column(Column::clone(merged_col)))
                    || marked[j]
                {
                    continue;
                }
                // resolve to a same unique id one, and it not being marked.
                find_idx = j as isize;
                break;
            }
            if find_idx != -1 {
                // valid one.
                let mut col = Column::clone(&schema.columns[i]);
                col.index = find_idx;
                schema.columns[i] = Arc::new(col);
                marked[find_idx as usize] = true;
                found_cnt += 1;
            }
        }
        if found_cnt < cols_need_resolving {
            return Err(errors::errorf(
                "Some columns of %v cannot find the reference from its child(ren)",
                &[Arg::from(self.explain_id(Some(ctx.vars.stmt_ctx())))],
            ));
        }
        Ok(())
    }

    /// ResolveIndices implements Plan interface.
    // go: PhysicalHashJoin.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base_join.sp.resolve_indices(ctx)?;
        self.resolve_indices_itself(ctx)
    }
}

impl PhysicalMergeJoin {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalMergeJoin.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base_join.sp.resolve_indices(ctx)?;
        let l_schema = self.children()[0].schema().clone_schema();
        let r_schema = self.children()[1].schema().clone_schema();
        for i in 0..self.left_join_keys.len() {
            let new_key = Arc::new(Expr::Column(Column::clone(&self.left_join_keys[i])))
                .resolve_indices(&l_schema)?;
            self.base_join.left_join_keys[i] = resolved_column(&new_key);
        }
        for i in 0..self.right_join_keys.len() {
            let new_key = Arc::new(Expr::Column(Column::clone(&self.right_join_keys[i])))
                .resolve_indices(&r_schema)?;
            self.base_join.right_join_keys[i] = resolved_column(&new_key);
        }
        for i in 0..self.left_conditions.len() {
            self.base_join.left_conditions[i] =
                self.left_conditions[i].resolve_indices(&l_schema)?;
        }
        for i in 0..self.right_conditions.len() {
            self.base_join.right_conditions[i] =
                self.right_conditions[i].resolve_indices(&r_schema)?;
        }

        let merged_schema =
            merge_schema(Some(&l_schema), Some(&r_schema)).expect("both schemas are given");

        for i in 0..self.other_conditions.len() {
            self.base_join.other_conditions[i] =
                self.other_conditions[i].resolve_indices(&merged_schema)?;
        }

        let mut cols_need_resolving = self.schema().len();
        // The last output column of this two join is the generated column to indicate whether the row is matched or not.
        if self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_need_resolving -= 1;
        }
        // To avoid that two plan shares the same column slice.
        let shallow_col_slice = self.schema().columns.clone();
        self.set_schema(new_schema(shallow_col_slice));
        let mut found_cnt = 0;
        // The two column sets are all ordered. And the colsNeedResolving is the subset of the mergedSchema.
        // So we can just move forward j if there's no matching is found.
        // We don't use the normal ResolvIndices here since there might be duplicate columns in the schema.
        //   e.g. The schema of child_0 is [col0, col0, col1]
        //        ResolveIndices will only resolve all col0 reference of the current plan to the first col0.
        let schema = self.base_join.sp.schema_mut();
        let (mut i, mut j) = (0, 0);
        while i < cols_need_resolving && j < merged_schema.columns.len() {
            if !schema.columns[i]
                .equal_column(&Expr::Column(Column::clone(&merged_schema.columns[j])))
            {
                j += 1;
                continue;
            }
            let mut col = Column::clone(&schema.columns[i]);
            col.index = j as isize;
            schema.columns[i] = Arc::new(col);
            i += 1;
            j += 1;
            found_cnt += 1;
        }
        if found_cnt < cols_need_resolving {
            return Err(errors::errorf(
                "Some columns of %v cannot find the reference from its child(ren)",
                &[Arg::from(self.explain_id(Some(ctx.vars.stmt_ctx())))],
            ));
        }
        Ok(())
    }
}

impl PhysicalIndexJoin {
    /// ResolveIndices implements Plan interface.
    ///
    /// Go writes the shared `CompareFilters` in place; here the plan's own copy is written
    /// (`Arc::make_mut`, `index_join_path.rs` module doc).
    // go: PhysicalIndexJoin.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base_join.sp.resolve_indices(ctx)?;
        let l_schema = self.children()[0].schema().clone_schema();
        let r_schema = self.children()[1].schema().clone_schema();
        let inner_idx = self.inner_child_idx as usize;
        let outer_schema = self.children()[1 - inner_idx].schema().clone_schema();
        let inner_schema = self.children()[inner_idx].schema().clone_schema();
        for i in 0..self.inner_join_keys.len() {
            let new_outer_key = Arc::new(Expr::Column(Column::clone(&self.outer_join_keys[i])))
                .resolve_indices(&outer_schema)?;
            self.base_join.outer_join_keys[i] = resolved_column(&new_outer_key);
            let new_inner_key = Arc::new(Expr::Column(Column::clone(&self.inner_join_keys[i])))
                .resolve_indices(&inner_schema)?;
            self.base_join.inner_join_keys[i] = resolved_column(&new_inner_key);
        }
        for i in 0..self.left_conditions.len() {
            self.base_join.left_conditions[i] =
                self.left_conditions[i].resolve_indices(&l_schema)?;
        }
        for i in 0..self.right_conditions.len() {
            self.base_join.right_conditions[i] =
                self.right_conditions[i].resolve_indices(&r_schema)?;
        }
        let merged_schema =
            merge_schema(Some(&l_schema), Some(&r_schema)).expect("both schemas are given");
        for i in 0..self.other_conditions.len() {
            self.base_join.other_conditions[i] =
                self.other_conditions[i].resolve_indices(&merged_schema)?;
        }
        if let Some(cf) = &mut self.compare_filters {
            let cf = Arc::make_mut(cf);
            cf.resolve_indices(&outer_schema)?;
            let affected = cf
                .affected_col_schema
                .as_mut()
                .expect("runtime error: invalid memory address or nil pointer dereference");
            for i in 0..affected.columns.len() {
                let resolved_col = Arc::new(Expr::Column(Column::clone(&affected.columns[i])))
                    .resolve_indices(&outer_schema)?;
                affected.columns[i] = resolved_column(&resolved_col);
            }
        }
        for i in 0..self.outer_hash_keys.len() {
            let outer_key = Arc::new(Expr::Column(Column::clone(&self.outer_hash_keys[i])))
                .resolve_indices(&outer_schema)?;
            let inner_key = Arc::new(Expr::Column(Column::clone(&self.inner_hash_keys[i])))
                .resolve_indices(&inner_schema)?;
            (self.outer_hash_keys[i], self.inner_hash_keys[i]) =
                (resolved_column(&outer_key), resolved_column(&inner_key));
        }

        let mut cols_need_resolving = self.schema().len();
        // The last output column of this two join is the generated column to indicate whether the row is matched or not.
        if self.join_type == JoinType::LeftOuterSemiJoin
            || self.join_type == JoinType::AntiLeftOuterSemiJoin
        {
            cols_need_resolving -= 1;
        }
        // To avoid that two plan shares the same column slice.
        let shallow_col_slice = self.schema().columns.clone();
        self.set_schema(new_schema(shallow_col_slice));
        let mut found_cnt = 0;
        // The two column sets are all ordered. And the colsNeedResolving is the subset of the mergedSchema.
        // So we can just move forward j if there's no matching is found.
        // We don't use the normal ResolvIndices here since there might be duplicate columns in the schema.
        //   e.g. The schema of child_0 is [col0, col0, col1]
        //        ResolveIndices will only resolve all col0 reference of the current plan to the first col0.
        let schema = self.base_join.sp.schema_mut();
        let (mut i, mut j) = (0, 0);
        while i < cols_need_resolving && j < merged_schema.columns.len() {
            if !schema.columns[i]
                .equal_column(&Expr::Column(Column::clone(&merged_schema.columns[j])))
            {
                j += 1;
                continue;
            }
            let mut col = Column::clone(&schema.columns[i]);
            col.index = j as isize;
            schema.columns[i] = Arc::new(col);
            i += 1;
            j += 1;
            found_cnt += 1;
        }
        if found_cnt < cols_need_resolving {
            return Err(errors::errorf(
                "Some columns of %v cannot find the reference from its child(ren)",
                &[Arg::from(self.explain_id(Some(ctx.vars.stmt_ctx())))],
            ));
        }
        Ok(())
    }
}

/// refine4NeighbourProj refines the index for p.Exprs whose type is *Column when
/// there is two neighbouring Projections.
/// This function is introduced because that different childProj.Expr may refer
/// to the same index of childProj.Schema, so we need to keep this relation
/// between the specified expressions in the parent Projection.
///
/// Go ranges over a map; the groups of different input columns are disjoint, so the order
/// does not matter (a `BTreeMap` here). `p`'s expressions are written through `make_mut`
/// (they are fresh copies when `InjectExtraProjection` and `ResolveIndicesItself` call this).
// go: refine4NeighbourProj L1 [M-EXPR]
pub fn refine4_neighbour_proj(p: &mut PhysicalProjection, child_proj: &PhysicalProjection) {
    let mut input_idx2_output_idxes: BTreeMap<isize, Vec<usize>> = BTreeMap::new();
    for (i, expr) in child_proj.exprs.iter().enumerate() {
        let Expr::Column(col) = &**expr else {
            continue;
        };
        input_idx2_output_idxes
            .entry(col.index)
            .or_default()
            .push(i);
    }
    let mut child_schema_union_set = new_int_set(child_proj.schema().len());
    for output_idxes in input_idx2_output_idxes.values() {
        if output_idxes.len() <= 1 {
            continue;
        }
        for i in 1..output_idxes.len() {
            child_schema_union_set.union(output_idxes[0], output_idxes[i]);
        }
    }

    for expr in p.exprs.iter_mut() {
        if !matches!(&**expr, Expr::Column(_)) {
            continue;
        }
        let Expr::Column(col) = Arc::make_mut(expr) else {
            unreachable!()
        };
        col.index = child_schema_union_set.find_root(col.index as usize) as isize;
    }
}

/// resolveIndicesForVirtualColumn resolves dependent columns's indices for virtual columns.
///
/// Go writes `col.VirtualExpr` into the column objects of `result`; here `result` is the
/// owner's column list and each changed column is written through `Arc::make_mut`. Callers
/// whose `result` and `schema` are one schema pass a shallow copy as `schema` (the lookup
/// reads only unique ids).
// go: resolveIndicesForVirtualColumn L1 [M-EXPR]
pub fn resolve_indices_for_virtual_column(
    result: &mut [Arc<Column>],
    schema: &Schema,
) -> Result<(), Error> {
    for col in result.iter_mut() {
        if let Some(virtual_expr) = &col.virtual_expr {
            let new_expr = virtual_expr.resolve_indices(schema)?;
            Arc::make_mut(col).virtual_expr = Some(new_expr);
        }
    }
    Ok(())
}

impl PhysicalTableReader {
    /// ResolveIndices implements Plan interface.
    ///
    /// The nodes of the table plan are also held by `TablePlans` (Go: the same pointers);
    /// the list is cleared so that the chain is owned alone and resolved in place, and is
    /// flattened again afterwards, as `rewrite_table_plan` does (N1 §3.4). A nil table plan
    /// panics as in Go.
    ///
    /// In Go the reader's schema is the table plan's schema object (`Init`:
    /// `p.schema = p.tablePlan.Schema()`), so resolving the table plan also sets `Index` on
    /// the reader's columns. Here the reader owns a copy, and the resolved `Index` values of
    /// the table plan's schema are copied back into it afterwards, so the reader's schema
    /// reads as Go's (spec §5 item 1).
    // go: PhysicalTableReader.ResolveIndices L1 [M-PLAN, M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        let schema = self.sp.schema().clone();
        resolve_indices_for_virtual_column(&mut self.sp.schema_mut().columns, &schema)?;
        self.table_plans.clear();
        let table_plan = self.table_plan.as_mut().expect("tablePlan");
        let res = make_mut_plan(table_plan).resolve_indices(ctx);
        self.table_plans = flatten_list_push_down_plan(table_plan);
        copy_resolved_indices(&mut self.sp.schema_mut().columns, table_plan.schema());
        res
    }
}

impl PhysicalIndexReader {
    /// ResolveIndices implements Plan interface.
    ///
    /// Clears `IndexPlans` before resolving `index_plan` in place (so the chain stays owned alone
    /// without copy-on-write, N1 §3.4) and rebuilds it afterwards. Copies resolved `Index` values
    /// back into the reader's schema only when Go's `SetSchema` aliases `indexPlan.Schema()`
    /// (Projection / HashAgg / StreamAgg); for Limit / TopN / Selection / IndexScan, Go's reader
    /// schema is `is.dataSourceSchema`, not `indexPlan.Schema()`.
    // go: PhysicalIndexReader.ResolveIndices L1 [M-PLAN, M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.resolve_indices(ctx)?;
        self.index_plans.clear();
        let index_plan = self.index_plan.as_mut().expect("indexPlan");
        let res = make_mut_plan(index_plan).resolve_indices(ctx);
        self.index_plans = flatten_list_push_down_plan(index_plan);
        let shared_with_index_plan = matches!(
            index_plan.kind(),
            PhysicalKind::Projection | PhysicalKind::HashAgg | PhysicalKind::StreamAgg
        );
        let index_schema = index_plan.schema().clone();
        if shared_with_index_plan {
            copy_resolved_indices(&mut self.sp.schema_mut().columns, &index_schema);
        }
        res?;
        for col in &mut self.output_columns {
            match col.resolve_indices(&index_schema) {
                Ok(new_col) => *col = Arc::new(new_col),
                Err(err) => {
                    // Check if there is duplicate virtual expression column matched.
                    let eval_ctx = ctx.eval_ctx();
                    let (new_expr_col, is_ok) =
                        col.resolve_indices_by_virtual_expr(&*eval_ctx, &index_schema);
                    if is_ok {
                        *col = Arc::new(new_expr_col);
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }
}

impl crate::core::physical_plans::PhysicalIndexLookUpReader {
    /// ResolveIndices implements Plan interface.
    ///
    /// Clears `TablePlans` / `IndexPlans` before resolving in place (N1 §3.4) and rebuilds
    /// `IndexPlans` with `flatten_tree_push_down_plan` so local index lookup push-down trees keep
    /// their postorder list and `IndexPlansUnNatureOrders` map intact.
    // go: PhysicalIndexLookUpReader.ResolveIndices L1 [M-PLAN, M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        let schema = self.sp.schema().clone();
        resolve_indices_for_virtual_column(&mut self.sp.schema_mut().columns, &schema)?;
        self.table_plans.clear();
        let table_plan = self.table_plan.as_mut().expect("tablePlan");
        let res = make_mut_plan(table_plan).resolve_indices(ctx);
        self.table_plans = flatten_list_push_down_plan(table_plan);
        let table_schema = table_plan.schema().clone();
        copy_resolved_indices(&mut self.sp.schema_mut().columns, &table_schema);
        res?;
        self.index_plans.clear();
        self.index_plans_un_nature_orders.clear();
        let index_plan = self.index_plan.as_mut().expect("indexPlan");
        let res = make_mut_plan(index_plan).resolve_indices(ctx);
        let (flat, uno) = crate::core::initialize::flatten_tree_push_down_plan(index_plan);
        self.index_plans = flat;
        self.index_plans_un_nature_orders = uno.unwrap_or_default();
        res?;
        if let Some(extra_handle_col) = &mut self.extra_handle_col {
            let new_col = extra_handle_col.resolve_indices(&table_schema)?;
            *extra_handle_col = Arc::new(new_col);
        }
        let table_leaf_schema = self.table_plans[0].schema().clone();
        for common_handle_col in &mut self.common_handle_cols {
            let new_col = common_handle_col.resolve_indices(&table_leaf_schema)?;
            *common_handle_col = Arc::new(new_col);
        }
        Ok(())
    }
}

impl crate::core::physical_plans::PhysicalIndexMergeReader {
    /// ResolveIndices implements Plan interface.
    ///
    /// Clears `table_plans` and `partial_plans_flat` before resolving so each `Arc` chain keeps
    /// unique ownership (N1 §3.4), copies resolved column indices back into `self.sp.schema`
    /// (N1 §3.3), and deliberately does NOT resolve `self.by_items` (matching Go
    /// `resolve_indices.go:461-485`, where `ByItems` refers to `PartialPlans[0][0].Schema()`).
    // go: PhysicalIndexMergeReader.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        let schema = self.sp.schema().clone();
        if self.table_plan.is_some() {
            resolve_indices_for_virtual_column(&mut self.sp.schema_mut().columns, &schema)?;
            self.table_plans.clear();
        }
        if let Some(tp) = self.table_plan.as_mut() {
            let res = make_mut_plan(tp).resolve_indices(ctx);
            self.table_plans = flatten_list_push_down_plan(tp);
            let table_schema = tp.schema().clone();
            copy_resolved_indices(&mut self.sp.schema_mut().columns, &table_schema);
            res?;
        }
        self.partial_plans_flat.clear();
        for partial_plan in &mut self.partial_plans {
            make_mut_plan(partial_plan).resolve_indices(ctx)?;
        }
        self.partial_plans_flat = Vec::with_capacity(self.partial_plans.len());
        for partial_plan in &self.partial_plans {
            self.partial_plans_flat
                .push(flatten_list_push_down_plan(partial_plan));
        }
        if self.keep_order
            && let Some(handle_cols) = &self.handle_cols
        {
            self.handle_cols = Some(handle_cols.resolve_indices(self.sp.schema())?);
        }
        Ok(())
    }
}

impl crate::core::physical_plans::PhysicalLocalIndexLookUp {
    /// `ResolveIndices` (inherits `BasePhysicalPlan.ResolveIndices`), plus N1 §3.3
    /// `copy_resolved_indices` from `children[1]` (`TableRowIDScan`) because Go's
    /// `PhysicalLocalIndexLookUp.Init` aliases `tableScan.Schema()`.
    // glue: N1 §3.3 (Go PhysicalLocalIndexLookUp shares TableRowIDScan's *Schema)
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        let res = self.sp.resolve_indices(ctx);
        if let Some(table_scan) = self.sp.base.children.get(1) {
            let table_schema = table_scan.schema().clone();
            copy_resolved_indices(&mut self.sp.schema_mut().columns, &table_schema);
        }
        res
    }
}

/// Copies the `Index` of each column of `resolved` (the table plan's schema) into the column
/// of `reader` (the table reader's own copy of that schema) at the same position. Go's two
/// schemas are one object, so a write to one is a write to the other; a column is copied only
/// when both positions hold the same column (equal unique ids), which is every position
/// while the reader's copy comes from the table plan's schema at `Init`. The copy also runs
/// when resolving failed: Go's writes made before the error are visible through the reader.
// glue: N1 §3.3 (the table reader and its table plan share one schema object in Go)
fn copy_resolved_indices(reader: &mut [Arc<Column>], resolved: &Schema) {
    for (col, resolved_col) in reader.iter_mut().zip(&resolved.columns) {
        if col.unique_id == resolved_col.unique_id && col.index != resolved_col.index {
            if col.id == resolved_col.id
                && col.in_operand == resolved_col.in_operand
                && col.is_hidden == resolved_col.is_hidden
                && col.is_prefix == resolved_col.is_prefix
                && col.virtual_expr.is_none()
                && resolved_col.virtual_expr.is_none()
                && Arc::ptr_eq(&col.ret_type, &resolved_col.ret_type)
            {
                *col = Arc::clone(resolved_col);
            } else {
                Arc::make_mut(col).index = resolved_col.index;
            }
        }
    }
}

impl crate::core::physical_plans::PhysicalUnionScan {
    /// ResolveIndices implements Plan interface (`resolve_indices.go:360`).
    // go: PhysicalUnionScan.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base.resolve_indices(ctx)?;
        let child = Arc::clone(&self.base.children[0]);
        for i in 0..self.conditions.len() {
            let expr = Arc::clone(&self.conditions[i]);
            self.conditions[i] = expr.resolve_indices(child.schema())?;
        }
        if let Some(ref hc) = self.handle_cols {
            self.handle_cols = Some(hc.resolve_indices(child.schema())?);
        }
        Ok(())
    }
}

impl PhysicalSelection {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalSelection.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base.resolve_indices(ctx)?;
        let child = Arc::clone(&self.base.children[0]);
        for i in 0..self.conditions.len() {
            let expr = Arc::clone(&self.conditions[i]);
            match expr.resolve_indices(child.schema()) {
                Ok(e) => self.conditions[i] = e,
                Err(err) => {
                    // Check if there is duplicate virtual expression column matched.
                    let eval_ctx = ctx.eval_ctx();
                    let (new_cond, is_ok) =
                        expr.resolve_indices_by_virtual_expr(&*eval_ctx, child.schema());
                    if is_ok {
                        self.conditions[i] = new_cond;
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }
}

/// resolveIndicesForSort: the `ResolveIndices` of `PhysicalSort` and `NominalSort`.
///
/// Go passes the embedded `BasePhysicalPlan` and switches on its `Self`; here the operator
/// itself is passed (`M-SELF`) and its kind decides (`M-IFACE`).
// go: resolveIndicesForSort L1 [M-SELF, M-IFACE, M-CTX]
pub fn resolve_indices_for_sort(p: &mut dyn PhysicalPlan, ctx: &PlanCtx<'_>) -> Result<(), Error> {
    p.base_physical_mut().resolve_indices(ctx)?;

    let child = Arc::clone(&p.children()[0]);
    let by_items: &mut Vec<ByItems> = match p.kind() {
        PhysicalKind::Sort => {
            &mut p
                .as_any_mut()
                .downcast_mut::<PhysicalSort>()
                .expect("PhysicalSort")
                .by_items
        }
        PhysicalKind::NominalSort => {
            &mut p
                .as_any_mut()
                .downcast_mut::<NominalSort>()
                .expect("NominalSort")
                .by_items
        }
        _ => {
            return Err(errors::errorf(
                "expect PhysicalSort or NominalSort, but got %s",
                &[Arg::from(p.tp())],
            ));
        }
    };
    for item in by_items.iter_mut() {
        item.expr = item.expr.resolve_indices(child.schema())?;
    }
    Ok(())
}

impl PhysicalSort {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalSort.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        resolve_indices_for_sort(self, ctx)
    }
}

impl NominalSort {
    /// ResolveIndices implements Plan interface.
    // go: NominalSort.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        resolve_indices_for_sort(self, ctx)
    }
}

impl PhysicalTopN {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalTopN.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base.resolve_indices(ctx)?;
        let child = Arc::clone(&self.base.children[0]);
        for item in self.by_items.iter_mut() {
            item.expr = item.expr.resolve_indices(child.schema())?;
        }
        for i in 0..self.partition_by.len() {
            let new_col = self.partition_by[i].col.resolve_indices(child.schema())?;
            self.partition_by[i].col = Arc::new(new_col);
        }
        if let Some(prefix_col) = &self.prefix_col {
            let new_col = prefix_col.resolve_indices(child.schema())?;
            self.prefix_col = Some(Arc::new(new_col));
        }
        Ok(())
    }
}

impl PhysicalLimit {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalLimit.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.base.resolve_indices(ctx)?;
        let child = Arc::clone(&self.sp.base.children[0]);
        for i in 0..self.partition_by.len() {
            let new_col = self.partition_by[i].col.resolve_indices(child.schema())?;
            self.partition_by[i].col = Arc::new(new_col);
        }
        // To avoid that two plan shares the same column slice.
        let shallow_col_slice: Vec<Arc<Column>> = self.sp.schema().columns.clone();
        self.sp.set_schema(Some(new_schema(shallow_col_slice)));
        let mut found_cnt = 0;
        // The two column sets are all ordered. And the colsNeedResolving is the subset of the mergedSchema.
        // So we can just move forward j if there's no matching is found.
        // We don't use the normal ResolvIndices here since there might be duplicate columns in the schema.
        //   e.g. The schema of child_0 is [col0, col0, col1]
        //        ResolveIndices will only resolve all col0 reference of the current plan to the first col0.
        let child_schema = child.schema();
        let schema = self.sp.schema_mut();
        let (mut i, mut j) = (0, 0);
        while i < schema.len() && j < child_schema.len() {
            if !schema.columns[i].equal_col(&child_schema.columns[j]) {
                j += 1;
                continue;
            }
            let mut col = Column::clone(&schema.columns[i]);
            col.index = j as isize;
            schema.columns[i] = Arc::new(col);
            i += 1;
            j += 1;
            found_cnt += 1;
        }
        let schema_len = schema.len();
        if found_cnt < schema_len {
            return Err(errors::errorf(
                "Some columns of %v cannot find the reference from its child(ren)",
                &[Arg::from(self.explain_id(Some(ctx.vars.stmt_ctx())))],
            ));
        }
        if let Some(prefix_col) = &self.prefix_col {
            let new_col = prefix_col.resolve_indices(child.schema())?;
            self.prefix_col = Some(Arc::new(new_col));
        }
        Ok(())
    }
}

impl PhysicalTableScan {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalTableScan.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.resolve_indices(ctx)?;
        self.resolve_indices_itself()
    }

    /// ResolveIndicesItself implements PhysicalTableScan interface.
    ///
    /// Go sets the index on the column objects of the scan's schema, which other schemas may
    /// hold too (spec §5 item 1); each column is written through `Arc::make_mut`.
    // go: PhysicalTableScan.ResolveIndicesItself L1 [M-EXPR]
    pub fn resolve_indices_itself(&mut self) -> Result<(), Error> {
        for (i, column) in self.sp.schema_mut().columns.iter_mut().enumerate() {
            if column.index != i as isize {
                Arc::make_mut(column).index = i as isize;
            }
        }
        Ok(())
    }
}

impl BasePhysicalAgg {
    /// ResolveIndices implements Plan interface.
    // go: basePhysicalAgg.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.resolve_indices(ctx)?;
        let child_schema = self.sp.base.children[0].schema().clone();
        for agg_fun in &mut self.agg_funcs {
            for arg in &mut agg_fun.args {
                *arg = arg.resolve_indices(&child_schema)?;
            }
            for by_item in &mut agg_fun.order_by_items {
                by_item.expr = by_item.expr.resolve_indices(&child_schema)?;
            }
        }
        for item in &mut self.group_by_items {
            *item = item.resolve_indices(&child_schema)?;
        }
        Ok(())
    }
}

impl PhysicalSchemaProducer {
    // go: physicalSchemaProducer.ResolveIndices L1 [M-CTX]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.base.resolve_indices(ctx)
    }
}

impl crate::core::physical_plans::PhysicalApply {
    /// ResolveIndices implements Plan interface.
    ///
    /// Deduplicates `outer_schema` in deterministic insertion order (`M-MAPORDER`), resolves
    /// each correlated column against `children[0].schema()`, and re-resolves `equal_conditions`
    /// and `na_equal_conditions` against `merge_schema(children[0].schema(), children[1].schema())`.
    // go: PhysicalApply.ResolveIndices L1 [M-CTX, M-EXPR, M-MAPORDER]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.hash_join.resolve_indices(ctx)?;
        let outer_child_schema = self.hash_join.children()[0].schema().clone_schema();
        let inner_child_schema = self.hash_join.children()[1].schema().clone_schema();

        let mut seen = std::collections::HashSet::with_capacity(self.outer_schema.len());
        let mut deduped = Vec::with_capacity(self.outer_schema.len());
        for col in &self.outer_schema {
            if seen.insert((col.column.unique_id, col.slot)) {
                let new_expr = Arc::new(tidb_expression::Expr::Column(col.column.clone()))
                    .resolve_indices(&outer_child_schema)?;
                let new_col = resolved_column(&new_expr);
                deduped.push(Arc::new(tidb_expression::CorrelatedColumn {
                    column: (*new_col).clone(),
                    slot: col.slot,
                }));
            }
        }
        self.outer_schema = deduped;

        // Resolve index for equal conditions again, because apply evaluates equal conditions
        // against the join result (merged schema of children) instead of single child schemas.
        let joined_schema =
            tidb_expression::merge_schema(Some(&outer_child_schema), Some(&inner_child_schema))
                .expect("both schemas are set");
        for cond in &mut self.hash_join.equal_conditions {
            *cond = cond.resolve_indices(&joined_schema)?;
        }
        for cond in &mut self.hash_join.na_equal_conditions {
            *cond = cond.resolve_indices(&joined_schema)?;
        }
        Ok(())
    }
}

impl BaseSchemaProducer {
    // go: baseSchemaProducer.ResolveIndices L1
    pub fn resolve_indices(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl PhysicalWindow {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalWindow.ResolveIndices L1 [M-CTX, M-EXPR]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        self.sp.resolve_indices(ctx)?;
        let child_schema = self.sp.base.children[0].schema().clone();
        let n_input_cols = self.sp.schema().columns.len() - self.window_func_descs.len();
        for i in 0..n_input_cols {
            let col = Arc::clone(&self.sp.schema().columns[i]);
            let new_col = col.resolve_indices(&child_schema)?;
            self.sp.schema_mut().columns[i] = Arc::new(new_col);
        }
        for item in &mut self.partition_by {
            let new_col = item.col.resolve_indices(&child_schema)?;
            item.col = Arc::new(new_col);
        }
        for item in &mut self.order_by {
            let new_col = item.col.resolve_indices(&child_schema)?;
            item.col = Arc::new(new_col);
        }
        for desc in &mut self.window_func_descs {
            for arg in &mut desc.base.args {
                *arg = arg.resolve_indices(&child_schema)?;
            }
        }
        if let Some(frame) = &mut self.frame {
            if let Some(start) = &mut frame.start {
                for expr in &mut start.calc_funcs {
                    *expr = expr.resolve_indices(&child_schema)?;
                }
            }
            if let Some(end) = &mut frame.end {
                for expr in &mut end.calc_funcs {
                    *expr = expr.resolve_indices(&child_schema)?;
                }
            }
        }
        Ok(())
    }
}

impl PhysicalShuffle {
    /// ResolveIndices implements Plan interface.
    // go: PhysicalShuffle.ResolveIndices L1 [M-CTX, M-EXPR, M-PLAN]
    pub fn resolve_indices(&mut self, ctx: &PlanCtx<'_>) -> Result<(), Error> {
        // Release our extra Arc clones of tails/data_sources before resolving children[0] so
        // `make_mut_plan` edits the subtree in place (N1 §3.4), then re-bind them by plan ID.
        let tail_ids: Vec<i32> = self.tails.iter().map(|p| p.id()).collect();
        let ds_ids: Vec<i32> = self.data_sources.iter().map(|p| p.id()).collect();
        let orig_tails = std::mem::take(&mut self.tails);
        let orig_ds = std::mem::take(&mut self.data_sources);

        let res = self.base.resolve_indices(ctx);

        if let Some(root) = self.base.children.first() {
            self.tails = tail_ids
                .into_iter()
                .zip(orig_tails)
                .map(|(id, orig)| find_plan_by_id(root, id).unwrap_or(orig))
                .collect();
            self.data_sources = ds_ids
                .into_iter()
                .zip(orig_ds)
                .map(|(id, orig)| find_plan_by_id(root, id).unwrap_or(orig))
                .collect();
        } else {
            self.tails = orig_tails;
            self.data_sources = orig_ds;
        }
        res?;

        // There may be one or more DataSource
        for i in 0..self.by_item_arrays.len() {
            let ds_schema = self.data_sources[i].schema();
            // Each DataSource has an array of HashByItems
            for j in 0..self.by_item_arrays[i].len() {
                // "Shuffle" get value of items from `DataSource`, other than children[0].
                self.by_item_arrays[i][j] = self.by_item_arrays[i][j].resolve_indices(ds_schema)?;
            }
        }
        Ok(())
    }
}
