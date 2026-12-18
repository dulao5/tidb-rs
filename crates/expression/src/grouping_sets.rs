//! go-file: pkg/expression/grouping_sets.go
//!
//! Grouping sets of `GROUP BY ... WITH ROLLUP` (the Expand operator, D09.4 spec §3.4 part C;
//! the 29 functions were handed over from D08.2 as P1-1). `GroupingSet.ToPB` and
//! `GroupingSets.ToPB` live in `tidb-expr-pushdown` (`grouping_sets.rs`, N0 rule 6).
//!
//! - `intset.FastIntSet` is a `BTreeSet<i64>` (L2: ordered iteration keeps
//!   `DistinctSizeWithThreshold`'s `ForEach` deterministic, as D08.12 / D09.9 do).
//! - The three slice types are newtypes over `Vec` so they can carry Go's methods; their
//!   `Clone` methods are `clone_set` / `clone_exprs` (`M-NAME`, as D08.11 does).
//! - `GroupingSets.MergeOne` changes the receiver in place and returns nothing: Go writes the
//!   changed grouping set back into the caller's slice (`gss[i] = cp`) and returns `gss` only
//!   for the `append` of a new grouping set (L2).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tidb_base::mysql;

use crate::column::Column;
use crate::context::ParamValues;
use crate::expression::{Expr, ExprRef};
use crate::schema::Schema;
use crate::size::{SizeOfInterface, SizeOfPointer, SizeOfSlice};
use crate::util::extract_columns;

/// GroupingSets indicates the grouping sets definition.
#[derive(Clone, Debug, Default)]
pub struct GroupingSets(pub Vec<GroupingSet>);

/// GroupingSet indicates one grouping set definition.
#[derive(Clone, Debug, Default)]
pub struct GroupingSet(pub Vec<GroupingExprs>);

/// GroupingExprs indicates one grouping-expressions inside a grouping set.
#[derive(Clone, Debug, Default)]
pub struct GroupingExprs(pub Vec<ExprRef>);

/// `one.(*Column).UniqueID`: grouping expressions are single columns here (Go's type
/// assertion panics otherwise).
// glue: type assertion expr.(*Column) (M-IFACE)
fn col_unique_id(e: &ExprRef) -> i64 {
    e.as_column()
        .expect("interface conversion: expression.Expression is not *expression.Column")
        .unique_id
}

/// NewGroupingSets new a grouping sets from a slice of expression.
// go: NewGroupingSets L1
pub fn new_grouping_sets(group_cols: &[ExprRef]) -> GroupingSets {
    let mut gss = Vec::with_capacity(group_cols.len());
    for g_col in group_cols {
        let ge = GroupingExprs(vec![Arc::clone(g_col)]);
        gss.push(GroupingSet(vec![ge]));
    }
    GroupingSets(gss)
}

impl GroupingSets {
    /// Merge function will explore the internal grouping expressions and try to find the
    /// minimum grouping sets. (prefix merging)
    // go: GroupingSets.Merge L1
    pub fn merge(&self) -> GroupingSets {
        // for now, there is precondition that all grouping expressions are columns.
        // for example: (a,b,c) and (a,b) and (a) will be merged as a one.
        let mut new_grouping_sets = GroupingSets(Vec::with_capacity(self.0.len()));
        for one_grouping_set in &self.0 {
            for one_grouping_expr in &one_grouping_set.0 {
                if new_grouping_sets.0.is_empty() {
                    // means there is nothing in new grouping sets, adding current one anyway.
                    new_grouping_sets
                        .0
                        .push(new_grouping_set(one_grouping_expr.clone()));
                    continue;
                }
                new_grouping_sets.merge_one(one_grouping_expr.clone());
            }
        }
        new_grouping_sets
    }

    /// MergeOne is used to merge one grouping expressions into current grouping sets.
    // go: GroupingSets.MergeOne L2 (in place on the receiver, see the module doc)
    pub fn merge_one(&mut self, target_one: GroupingExprs) {
        // for every existing grouping set, check the grouping-exprs inside and whether the current grouping-exprs is
        // super-set of it or sub-set of it, adding current one to the correct position of grouping-exprs slice.
        for i in 0..self.0.len() {
            let one_new_grouping_set = &self.0[i].0;
            // for every group set，try to find its position to insert if possible，otherwise create a new grouping set.
            let n = one_new_grouping_set.len();
            for j in (0..n).rev() {
                let cur = &one_new_grouping_set[j];
                if target_one.sub_set_of(cur) {
                    if j == 0 {
                        // the right pos should be the head (-1)
                        let mut cp = Vec::with_capacity(n + 1);
                        cp.push(target_one);
                        cp.extend(one_new_grouping_set.iter().cloned());
                        self.0[i] = GroupingSet(cp);
                        return;
                    }
                    // do the left shift to find the right insert pos.
                    continue;
                }
                if j == n - 1 {
                    // which means the targetOne itself is the super set of current right-most grouping set.
                    if cur.sub_set_of(&target_one) {
                        // the right pos should be the len(oneNewGroupingSet)
                        self.0[i].0.push(target_one);
                        return;
                    }
                    // which means the targetOne can't fit itself in this grouping set, continue next grouping set.
                    break;
                }
                // successfully fit in, current j is the right pos to insert.
                let mut cp = Vec::with_capacity(n + 1);
                cp.extend(one_new_grouping_set[..j + 1].iter().cloned());
                cp.push(target_one);
                cp.extend(one_new_grouping_set[j + 1..].iter().cloned());
                self.0[i] = GroupingSet(cp);
                return;
            }
        }
        // here means we couldn't find even one GroupingSet to fill the targetOne, creating a new one.
        self.0.push(new_grouping_set(target_one));
    }

    /// TargetOne is used to find a valid group layout for normal agg, note that: the args in
    /// normal agg are not necessary to be column. Returns -1 when no grouping set fits.
    // go: GroupingSets.TargetOne L1
    pub fn target_one(&self, normal_agg_args: &[ExprRef]) -> isize {
        let mut column_in_normal_agg_args: Vec<Arc<Column>> =
            Vec::with_capacity(normal_agg_args.len());
        for one in normal_agg_args {
            column_in_normal_agg_args.extend(extract_columns(one));
        }
        if column_in_normal_agg_args.is_empty() {
            // no column in normal agg. eg: count(1), specify the default grouping set ID 0+1.
            return 0;
        }
        // for other normal agg args like: count(a), count(a+b), count(not(a is null)) and so on.
        let mut normal_agg_args_id_set = BTreeSet::new();
        for one in &column_in_normal_agg_args {
            normal_agg_args_id_set.insert(one.unique_id);
        }

        // identify the suitable grouping set for normal agg.
        let all_grouping_col_ids = self.all_sets_col_ids();
        for (idx, grouping_set) in self.0.iter().enumerate() {
            // diffCols are those columns being filled with null in the group row data of current grouping set.
            let set_ids = grouping_set.all_col_ids();
            let diff_cols: BTreeSet<i64> =
                all_grouping_col_ids.difference(&set_ids).copied().collect();
            if !diff_cols.is_disjoint(&normal_agg_args_id_set) {
                // normal agg's target arg columns are being filled with null value in this grouping set, continue next grouping set check.
                continue;
            }
            return idx as isize;
        }
        // todo: if we couldn't find a existed current valid group layout, we need to copy the column out from being filled with null value.
        -1
    }

    /// NeedCloneColumn indicate whether we need to copy column to when expanding datasource.
    // go: GroupingSets.NeedCloneColumn L1
    pub fn need_clone_column(&self) -> bool {
        // for grouping sets like: {<a,c>},{<c>} / {<a,c>},{<b,c>}
        // the column c should be copied one more time here, otherwise it will be filled with null values and not visible for the other grouping set again.
        let set_ids: Vec<BTreeSet<i64>> = self.0.iter().map(GroupingSet::all_col_ids).collect();
        for (idx, one_set_ids) in set_ids.iter().enumerate() {
            for other_set_ids in &set_ids[idx + 1..] {
                if !one_set_ids.is_disjoint(other_set_ids) {
                    return true;
                }
            }
        }
        false
    }

    /// IsEmpty indicates whether current grouping sets is empty.
    // go: GroupingSets.IsEmpty L1
    pub fn is_empty(&self) -> bool {
        if self.0.is_empty() {
            return true;
        }
        for gs in &self.0 {
            if !gs.is_empty() {
                return false;
            }
        }
        true
    }

    /// AllSetsColIDs is used to collect all the column id inside into a fast int set.
    // go: GroupingSets.AllSetsColIDs L1
    pub fn all_sets_col_ids(&self) -> BTreeSet<i64> {
        let mut res = BTreeSet::new();
        for grouping_set in &self.0 {
            res.extend(grouping_set.all_col_ids());
        }
        res
    }

    /// StringWithCtx is used to output a string which simply described current grouping sets.
    // go: GroupingSets.StringWithCtx L1
    pub fn string_with_ctx(&self, ctx: &dyn ParamValues, redact: &str) -> String {
        let mut str = String::from("[");
        for (i, gs) in self.0.iter().enumerate() {
            if i != 0 {
                str.push(',');
            }
            str.push_str(&gs.string_with_ctx(ctx, redact));
        }
        str.push(']');
        str
    }

    /// DistinctSize judge whether there exist duplicate grouping set and output the distinct
    /// grouping set size. Go's nil slice and map are empty ones.
    // go: GroupingSets.DistinctSize L1
    pub fn distinct_size(&self) -> (isize, Vec<u64>, BTreeMap<i64, BTreeSet<u64>>) {
        // default 64
        self.distinct_size_with_threshold(64)
    }

    /// DistinctSizeWithThreshold is exported for test with smaller injected N rather
    /// constructing a large grouping sets.
    // go: GroupingSets.DistinctSizeWithThreshold L1
    pub fn distinct_size_with_threshold(
        &self,
        n: isize,
    ) -> (isize, Vec<u64>, BTreeMap<i64, BTreeSet<u64>>) {
        // all the group by item are col, deduplicate from id-set.
        let mut distinct_grouping_ids_pos: Vec<usize> = Vec::with_capacity(self.0.len());
        let mut origin_grouping_ids_slice: Vec<BTreeSet<i64>> = Vec::with_capacity(self.0.len());

        for one_grouping_set in &self.0 {
            let cur_ids = one_grouping_set.all_col_ids();
            let mut duplicate = false;
            for &offset in &distinct_grouping_ids_pos {
                if origin_grouping_ids_slice[offset] == cur_ids {
                    duplicate = true;
                    break;
                }
            }
            if !duplicate {
                // if distinct, record its offset in originGroupingIDsSlice.
                distinct_grouping_ids_pos.push(origin_grouping_ids_slice.len());
            }
            // record current grouping set ids.
            origin_grouping_ids_slice.push(cur_ids);
        }
        // once distinct size greater than 64, just allocating gid for every grouping set here (utilizing cached slice here).
        // otherwise, the later gid allocation logic will compute the logic above again.
        if distinct_grouping_ids_pos.len() as isize > n {
            let mut gids = vec![0u64; origin_grouping_ids_slice.len()];
            // for every distinct grouping set, the gid allocation is from 0 ~ (distinctSize-1).
            for (gid, &offset) in distinct_grouping_ids_pos.iter().enumerate() {
                let one_distinct_set_ids = &origin_grouping_ids_slice[offset];
                for (idx, one_origin_set_ids) in origin_grouping_ids_slice.iter().enumerate() {
                    // for every equivalent grouping set, store the same gid.
                    if one_distinct_set_ids == one_origin_set_ids {
                        gids[idx] = gid as u64;
                    }
                }
            }

            let all_ids = self.all_sets_col_ids();
            let mut id2_gids = BTreeMap::new();
            for i in all_ids {
                let mut collection_map = BTreeSet::new();
                // for every original column unique, traverse the all grouping set.
                for (idx, one_origin_set_ids) in origin_grouping_ids_slice.iter().enumerate() {
                    if one_origin_set_ids.contains(&i) {
                        // this column is needed in this grouping set. maintaining the map.
                        collection_map.insert(gids[idx]);
                    }
                }
                // id2GIDs maintained the needed-column's grouping sets (GIDs)
                id2_gids.insert(i, collection_map);
            }
            return (distinct_grouping_ids_pos.len() as isize, gids, id2_gids);
        }
        (
            distinct_grouping_ids_pos.len() as isize,
            Vec::new(),
            BTreeMap::new(),
        )
    }
}

impl GroupingSet {
    /// IsEmpty indicates whether current grouping set is empty.
    // go: GroupingSet.IsEmpty L1
    pub fn is_empty(&self) -> bool {
        if self.0.is_empty() {
            return true;
        }
        for g in &self.0 {
            if !g.is_empty() {
                return false;
            }
        }
        true
    }

    /// AllColIDs collect all the grouping col's uniqueID. (here assuming that all the
    /// grouping expressions are single col)
    // go: GroupingSet.AllColIDs L1
    pub fn all_col_ids(&self) -> BTreeSet<i64> {
        let mut res = BTreeSet::new();
        for grouping_exprs in &self.0 {
            // on the condition that every grouping expression is single column.
            // eg: group by a, b, c
            for one in &grouping_exprs.0 {
                res.insert(col_unique_id(one));
            }
        }
        res
    }

    /// ExtractCols is used to extract basic columns from one grouping set.
    /// the param cols is used for reuse the slice.
    // go: GroupingSet.ExtractCols L1
    pub fn extract_cols(&self, mut cols: Vec<Arc<Column>>) -> Vec<Arc<Column>> {
        for grouping_exprs in &self.0 {
            for one in &grouping_exprs.0 {
                let col = one.as_column().expect(
                    "interface conversion: expression.Expression is not *expression.Column",
                );
                cols.push(Arc::new(col.clone()));
            }
        }
        cols
    }

    /// Clone is used to clone a copy of current grouping set.
    // go: GroupingSet.Clone L1 [M-NAME]
    pub fn clone_set(&self) -> GroupingSet {
        let mut gc = Vec::with_capacity(self.0.len());
        for one in &self.0 {
            gc.push(one.clone_exprs());
        }
        GroupingSet(gc)
    }

    /// StringWithCtx is used to output a string which simply described current grouping set.
    // go: GroupingSet.StringWithCtx L1
    pub fn string_with_ctx(&self, ctx: &dyn ParamValues, redact: &str) -> String {
        let mut str = String::from("{");
        for (i, one) in self.0.iter().enumerate() {
            if i != 0 {
                str.push(',');
            }
            str.push_str(&one.string_with_ctx(ctx, redact));
        }
        str.push('}');
        str
    }

    /// MemoryUsage is used to output current memory usage by current grouping set.
    // go: GroupingSet.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let mut sum = SizeOfSlice + self.0.capacity() as i64 * SizeOfPointer;
        for one in &self.0 {
            sum += one.memory_usage();
        }
        sum
    }
}

/// newGroupingSet.
// go: newGroupingSet L1
fn new_grouping_set(one_grouping_expr: GroupingExprs) -> GroupingSet {
    GroupingSet(vec![one_grouping_expr])
}

impl GroupingExprs {
    /// IsEmpty indicates whether current grouping expressions are empty.
    // go: GroupingExprs.IsEmpty L1
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// SubSetOf is used to do the logical computation of subset between two grouping
    /// expressions.
    // go: GroupingExprs.SubSetOf L1
    pub fn sub_set_of(&self, other: &GroupingExprs) -> bool {
        let old_one = self.id_set();
        let new_one = other.id_set();
        old_one.is_subset(&new_one)
    }

    /// IDSet is used to collect column ids inside grouping expressions into a fast int set.
    // go: GroupingExprs.IDSet L1
    pub fn id_set(&self) -> BTreeSet<i64> {
        let mut res = BTreeSet::new();
        for one in &self.0 {
            res.insert(col_unique_id(one));
        }
        res
    }

    /// Clone is used to clone a copy of current grouping expressions.
    // go: GroupingExprs.Clone L1 [M-NAME, M-EXPR]
    pub fn clone_exprs(&self) -> GroupingExprs {
        let mut gc = Vec::with_capacity(self.0.len());
        for one in &self.0 {
            gc.push(Arc::clone(one));
        }
        GroupingExprs(gc)
    }

    /// StringWithCtx is used to output a string which simply described current grouping
    /// expressions.
    // go: GroupingExprs.StringWithCtx L1
    pub fn string_with_ctx(&self, ctx: &dyn ParamValues, redact: &str) -> String {
        let mut str = String::from("<");
        for (i, one) in self.0.iter().enumerate() {
            if i != 0 {
                str.push(',');
            }
            str.push_str(&String::from_utf8_lossy(&one.string_with_ctx(ctx, redact)));
        }
        str.push('>');
        str
    }

    /// MemoryUsage is used to output current memory usage by current grouping expressions.
    // go: GroupingExprs.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let mut sum = SizeOfSlice + self.0.capacity() as i64 * SizeOfInterface;
        for one in &self.0 {
            sum += one.memory_usage();
        }
        sum
    }
}

/// RollupGroupingSets roll up the given expressions, and iterate out a slice of grouping
/// set expressions.
// go: RollupGroupingSets L1
pub fn rollup_grouping_sets(rollup_exprs: &[ExprRef]) -> GroupingSets {
    // rollupExpr is recursive decrease pattern.
    // eg: [a,b,c] => {a,b,c}, {a,b},{a},{}
    let mut res = GroupingSets::default();
    // loop from -1 leading the inner loop start from {}, {a}, ...
    for i in -1..rollup_exprs.len() as isize {
        let mut grouping_exprs = GroupingExprs::default();
        for j in 0..=i {
            // append all the items from 0 to j.
            grouping_exprs.0.push(Arc::clone(&rollup_exprs[j as usize]));
        }
        res.0.push(new_grouping_set(grouping_exprs));
    }
    res
}

/// AdjustNullabilityFromGroupingSets adjust the nullability of the Expand schema out.
///
/// Go clears the flag on the column's `*FieldType`, which the caller's other schemas share;
/// the caller (`buildExpand`) copies the change to them (`M-FT`, D09.4 spec §5).
// go: AdjustNullabilityFromGroupingSets L1 [M-FT]
pub fn adjust_nullability_from_grouping_sets(gss: &GroupingSets, schema: &mut Schema) {
    // If anyone (grouping set) of the grouping sets doesn't include one grouping-set col, meaning that
    // this col must be fill the null value in one level projection.
    // Exception: let's say a non-rollup case: grouping sets (a,b,c),(a,b),(a), the `a` is in every grouping
    // set, so it won't be filled with null value at any time, the nullable change is unnecessary.
    let grouping_ids = gss.all_sets_col_ids();
    // cache the grouping ids set to avoid fetch them multi times below.
    let grouping_ids_slice: Vec<BTreeSet<i64>> =
        gss.0.iter().map(GroupingSet::all_col_ids).collect();
    for col in schema.columns.iter_mut() {
        if !grouping_ids.contains(&col.unique_id) {
            // not a grouping-set col, maybe un-related column, keep it real.
            continue;
        }
        for one_set_ids in &grouping_ids_slice {
            if !one_set_ids.contains(&col.unique_id) {
                // this col may be projected as null value, change it as nullable.
                let flag = col.ret_type.get_flag() & !mysql::NotNullFlag;
                Arc::make_mut(&mut Arc::make_mut(col).ret_type).set_flag(flag);
            }
        }
    }
}

/// DeduplicateGbyExpression is try to detect the semantic equivalence expression, and mark
/// them into same position.
/// eg: group by a+b, b+a, b with rollup.
/// the 1st and 2nd expression is semantically equivalent, so we only need to keep the
/// distinct expression: [a+b, b] down, and output another position slice out, the [0, 0, 1]
/// for the case above.
// go: DeduplicateGbyExpression L1
pub fn deduplicate_gby_expression(exprs: &[ExprRef]) -> (Vec<ExprRef>, Vec<isize>) {
    let mut distinct_exprs = Vec::with_capacity(exprs.len());
    let mut distinct_map: std::collections::HashMap<Vec<u8>, isize> =
        std::collections::HashMap::with_capacity(exprs.len());
    for expr in exprs {
        // -1 means pos is not assigned yet.
        distinct_map.insert(expr.canonical_hash_code().to_vec(), -1);
    }
    // pos is from 0 to len(distinctMap)-1
    let mut pos: isize = 0;
    let mut pos_slice = Vec::with_capacity(exprs.len());
    for one in exprs {
        let key = one.canonical_hash_code();
        if let Some(val) = distinct_map.get_mut(key) {
            if *val == -1 {
                // means a new distinct expr.
                distinct_exprs.push(Arc::clone(one));
                pos_slice.push(pos);
                // assign this pos to val.
                *val = pos;
                pos += 1;
            } else {
                // means this expr is SemanticEqual with a previous one, ref the pos
                pos_slice.push(*val);
            }
        }
    }
    (distinct_exprs, pos_slice)
}

/// RestoreGbyExpression restore the new gby expression according to recorded idxes
/// reference.
// go: RestoreGbyExpression L1
pub fn restore_gby_expression(exprs: &[Arc<Column>], idxes: &[isize]) -> Vec<ExprRef> {
    let mut res = Vec::with_capacity(idxes.len());
    for &pos in idxes {
        let mut col = Column::clone(&exprs[pos as usize]);
        col.detach_ptr_identity();
        res.push(Expr::Column(col).into_ref());
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constant::new_int64_const;
    use crate::scalar_function::new_function;
    use crate::schema::new_schema;
    use tidb_parser::ast::funcs as ast;
    use tidb_parser::types::FieldType;
    use tidb_sessionctx::exprstatic as es;
    use tidb_types::field_type::new_field_type;

    fn col(id: i64) -> ExprRef {
        Expr::Column(Column {
            unique_id: id,
            ..Column::default()
        })
        .into_ref()
    }

    fn col_tp(id: i64, tp: u8, not_null: bool) -> Arc<Column> {
        let mut ft = new_field_type(tp);
        if not_null {
            ft.set_flag(mysql::NotNullFlag);
        }
        Arc::new(Column {
            unique_id: id,
            ret_type: Arc::new(ft),
            ..Column::default()
        })
    }

    fn set(exprs: Vec<ExprRef>) -> GroupingSet {
        GroupingSet(vec![GroupingExprs(exprs)])
    }

    // go test: TestGroupSetsTargetOne
    #[test]
    fn group_sets_target_one() {
        let (a, b, c, d) = (col(1), col(2), col(3), col(4));
        let gss = GroupingSets(vec![
            set(vec![Arc::clone(&a), Arc::clone(&b)]),
            set(vec![Arc::clone(&c)]),
        ]);
        assert_eq!(gss.target_one(&[Arc::clone(&d)]), 0); // <a,b> and <c> both ok
        assert_eq!(gss.target_one(&[Arc::clone(&c)]), 1); // only <c> is ok
        assert_eq!(gss.target_one(&[Arc::clone(&b)]), 0); // only <a,b> is ok
        assert_eq!(gss.target_one(&[Arc::clone(&a)]), 0); // only <a,b> is ok
        assert_eq!(gss.target_one(&[b, c]), -1); // no valid one can be found.
    }

    // go test: TestGroupSetsTargetOneCompoundArgs
    #[test]
    fn group_sets_target_one_compound_args() {
        let ll = |id| -> ExprRef {
            Expr::Column(Column::clone(&col_tp(id, mysql::TypeLonglong, false))).into_ref()
        };
        let (a, b, c, d) = (ll(1), ll(2), ll(3), ll(4));
        let gss = GroupingSets(vec![
            set(vec![Arc::clone(&a), Arc::clone(&b)]),
            set(vec![Arc::clone(&c)]),
        ]);
        let ctx = es::new_expr_context(vec![]);
        let one = || Expr::Constant(new_int64_const(1)).into_ref();
        let plus = |x: &ExprRef, y: ExprRef| {
            new_function(
                &*ctx,
                ast::Plus,
                FieldType::default(),
                vec![Arc::clone(x), y],
            )
            .unwrap()
        };
        // mock normal agg count(1)
        assert_eq!(gss.target_one(&[one()]), 0); // default
        // mock normal agg count(d+1)
        assert_eq!(gss.target_one(&[plus(&d, one())]), 0); // default
        // mock normal agg count(d+c)
        assert_eq!(gss.target_one(&[plus(&d, Arc::clone(&c))]), 1);
        // mock normal agg count(d+a)
        assert_eq!(gss.target_one(&[plus(&d, Arc::clone(&a))]), 0);
        // mock normal agg count(d+a+c)
        let ac = plus(&a, Arc::clone(&c));
        assert_eq!(gss.target_one(&[plus(&d, ac)]), -1);
    }

    fn lens(gs: &GroupingSet) -> Vec<usize> {
        gs.0.iter().map(|g| g.0.len()).collect()
    }

    // go test: TestGroupingSetsMergeOneUnitTest
    #[test]
    fn grouping_sets_merge_one() {
        let (a, b, c, d) = (col(1), col(2), col(3), col(4));
        // test case about the right most fitness.
        let mut gss = GroupingSets(vec![set(vec![Arc::clone(&a)])]);
        gss.merge_one(GroupingExprs(vec![Arc::clone(&a), Arc::clone(&b)]));
        assert_eq!(gss.0.len(), 1);
        assert_eq!(lens(&gss.0[0]), vec![1, 2]);

        let mut gss = GroupingSets(vec![set(vec![Arc::clone(&a)])]);
        gss.merge_one(GroupingExprs(vec![
            Arc::clone(&d),
            Arc::clone(&c),
            Arc::clone(&b),
            Arc::clone(&a),
        ]));
        gss.merge_one(GroupingExprs(vec![
            Arc::clone(&d),
            Arc::clone(&b),
            Arc::clone(&a),
        ]));
        gss.merge_one(GroupingExprs(vec![Arc::clone(&b), Arc::clone(&a)]));
        assert_eq!(gss.0.len(), 1);
        assert_eq!(lens(&gss.0[0]), vec![1, 2, 3, 4]);
    }

    // go test: TestRollupGroupingSets
    #[test]
    fn rollup_grouping_sets_and_nullability() {
        let a = col_tp(1, mysql::TypeLong, true);
        let b = col_tp(2, mysql::TypeLong, true);
        let c = col_tp(3, mysql::TypeLong, true);
        let d = col_tp(4, mysql::TypeLong, true); // un-related col.
        let e = |x: &Arc<Column>| Expr::Column(Column::clone(x)).into_ref();
        let rollup = rollup_grouping_sets(&[e(&a), e(&b), e(&c)]);
        assert_eq!(rollup.0.len(), 4);
        for (i, gs) in rollup.0.iter().enumerate() {
            assert_eq!(gs.0.len(), 1);
            assert_eq!(gs.0[0].0.len(), i);
        }
        let mut expand_schema = new_schema(vec![a, b, c, d]);
        let mut expand_schema2 = expand_schema.clone();
        // remove the first grouping set {}: a is in every grouping set.
        let rollup2 = GroupingSets(rollup.0[1..].to_vec());
        adjust_nullability_from_grouping_sets(&rollup2, &mut expand_schema2);
        let nn = |s: &Schema| -> Vec<bool> {
            s.columns
                .iter()
                .map(|c| mysql::has_not_null_flag(c.ret_type.get_flag()))
                .collect()
        };
        assert_eq!(nn(&expand_schema2), vec![true, false, false, true]);
        adjust_nullability_from_grouping_sets(&rollup, &mut expand_schema);
        assert_eq!(nn(&expand_schema), vec![false, false, false, true]);
    }

    // go test: TestGroupingSetsMergeUnitTest
    #[test]
    fn grouping_sets_merge() {
        let (a, b, c, d) = (col(1), col(2), col(3), col(4));
        // [[c,d,a,b], [b], [a,b]]
        let gss = GroupingSets(vec![
            set(vec![
                Arc::clone(&c),
                Arc::clone(&d),
                Arc::clone(&a),
                Arc::clone(&b),
            ]),
            set(vec![Arc::clone(&b)]),
            set(vec![Arc::clone(&a), Arc::clone(&b)]),
        ]);
        // [[b], [a,b], [c,d,a,b]]
        let gss = gss.merge();
        assert_eq!(gss.0.len(), 1);
        assert_eq!(lens(&gss.0[0]), vec![1, 2, 4]);

        let gss = GroupingSets(vec![
            set(vec![Arc::clone(&c), Arc::clone(&b), Arc::clone(&a)]),
            set(vec![Arc::clone(&a)]),
            set(vec![Arc::clone(&b), Arc::clone(&a)]),
            set(vec![Arc::clone(&d)]),
        ]);
        //         [[a],[b,a],[c,b,a],]
        //         [[d],]
        let gss = gss.merge();
        assert_eq!(gss.0.len(), 2);
        assert_eq!(lens(&gss.0[0]), vec![1, 2, 3]);
        assert_eq!(lens(&gss.0[1]), vec![1]);
    }

    // go test: TestDistinctGroupingSets
    #[test]
    fn distinct_grouping_sets() {
        let (a, b, c, d) = (col(1), col(2), col(3), col(4));
        let ectx = es::new_expr_context(vec![]);
        let ev = ectx.get_static_eval_ctx();
        let ctx = &*ev;
        let ids = |gs: &GroupingSet| -> Vec<i64> { gs.all_col_ids().into_iter().collect() };
        let s = |e: &ExprRef| String::from_utf8(e.string_with_ctx(ctx, "")).unwrap();

        // case1: non-duplicated case.
        let raw = vec![
            Arc::clone(&a),
            Arc::clone(&b),
            Arc::clone(&c),
            Arc::clone(&d),
        ];
        let (dedup, pos) = deduplicate_gby_expression(&raw);
        // nothing to deduplicate.
        assert_eq!(dedup.len(), raw.len());
        assert_eq!(pos, vec![0, 1, 2, 3]);
        // rollup grouping sets.
        let gss = rollup_grouping_sets(&dedup);
        assert_eq!(gss.0.len(), 5);
        let all: Vec<Vec<i64>> = gss.0.iter().map(ids).collect();
        assert_eq!(
            all,
            vec![vec![], vec![1], vec![1, 2], vec![1, 2, 3], vec![1, 2, 3, 4]]
        );
        assert_eq!(gss.distinct_size().0, 5);

        // case2: duplicated case.
        let raw = vec![
            Arc::clone(&a),
            Arc::clone(&b),
            Arc::clone(&b),
            Arc::clone(&c),
        ];
        let (dedup, pos) = deduplicate_gby_expression(&raw);
        assert_eq!(dedup.len(), 3);
        let names: Vec<String> = dedup.iter().map(s).collect();
        assert_eq!(names, vec!["Column#1", "Column#2", "Column#3"]);
        let dedup_cols: Vec<Arc<Column>> = dedup
            .iter()
            .map(|e| Arc::new(e.as_column().unwrap().clone()))
            .collect();
        assert_eq!(pos, vec![0, 1, 1, 2]);
        let restored = restore_gby_expression(&dedup_cols, &pos);
        let names: Vec<String> = restored.iter().map(s).collect();
        assert_eq!(names, vec!["Column#1", "Column#2", "Column#2", "Column#3"]);
        let gss = rollup_grouping_sets(&restored);
        assert_eq!(gss.0.len(), 5);
        let all: Vec<Vec<i64>> = gss.0.iter().map(ids).collect();
        assert_eq!(
            all,
            vec![vec![], vec![1], vec![1, 2], vec![1, 2], vec![1, 2, 3]]
        );
        assert_eq!(gss.distinct_size().0, 4);

        // case3: grouping ids allocated incrementally above the (injected) threshold.
        let (size, gids, id2_gids) = gss.distinct_size_with_threshold(3);
        assert_eq!(size, 4);
        assert_eq!(gids, vec![0, 1, 2, 2, 3]);
        assert_eq!(id2_gids.len(), 3);
        assert_eq!(id2_gids[&1], BTreeSet::from([1, 2, 3]));
        assert_eq!(id2_gids[&2], BTreeSet::from([2, 3]));
        assert_eq!(id2_gids[&3], BTreeSet::from([3]));
        // column d is not in the grouping set columns, so it won't be here.
    }
}
