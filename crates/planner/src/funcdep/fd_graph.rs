//! go-file: pkg/planner/funcdep/fd_graph.go
//!
//! Port of Go TiDB v8.5.8 `pkg/planner/funcdep/fd_graph.go` (functional dependency graph).

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use tidb_base::intset::{FastIntSet, new_fast_int_set};
use tidb_base::log_warn;

#[derive(Debug, Clone)]
struct FdEdge {
    /// Functional dependency determinants (`from`). Empty for constant FDs `()-->{to}`.
    from: FastIntSet,
    /// Functional dependency dependants (`to`). Equals `from` for equivalences `{S}=={S}`.
    to: FastIntSet,
    /// Strict vs lax dependency flag.
    strict: bool,
    /// Equivalence constraint flag.
    equiv: bool,
    /// Optional null-rejection trigger set for conditional FDs (`ncEdges`) produced by outer
    /// joins: hidden until at least one column in `condition_nc` becomes NOT NULL.
    condition_nc: Option<FastIntSet>,
}

/// Functional dependency graph for a logical plan node's columns and extended expressions.
///
/// Port of Go `funcdep.FDSet` (`pkg/planner/funcdep/fd_graph.go:45`).
#[derive(Debug, Clone, Default)]
pub struct FDSet {
    fd_edges: Vec<FdEdge>,
    /// Conditional FDs created by outer joins (Rule #3.2 / #3.3.3), activated when a column in
    /// `condition_nc` becomes NOT NULL.
    nc_edges: Vec<FdEdge>,
    /// Columns known to be NOT NULL (used to upgrade lax FDs and activate `nc_edges`).
    pub not_null_cols: FastIntSet,
    /// Maps binary expression hash codes (`Expr::hash_code()`) to allocated plan column unique
    /// IDs. Uses `BTreeMap<Vec<u8>, isize>` for UTF-8-agnostic binary keys and deterministic merge
    /// iteration order (mapping rule `M-MAPORDER`).
    pub hash_code_to_unique_id: BTreeMap<Vec<u8>, isize>,
    /// Columns / extended expressions present in `GROUP BY` (or `{0}` for aggregation without
    /// `GROUP BY`).
    pub group_by_cols: FastIntSet,
    /// Whether an aggregation operator has been built below the current projection.
    pub has_agg_built: bool,
}

/// Options controlling outer-join FD derivation (`FDSet::make_outer_join`).
///
/// Port of Go `funcdep.ArgOpts` (`pkg/planner/funcdep/fd_graph.go:874`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArgOpts {
    pub skip_fd_rule_331: bool,
    pub only_inner_filter: bool,
    pub inner_is_false: bool,
}

impl FDSet {
    /// Returns the strict functional dependency closure of `col_set`.
    // go: FDSet.ClosureOfStrict L1
    pub fn closure_of_strict(&self, col_set: &FastIntSet) -> FastIntSet {
        self.closure_of_strict_inner(col_set)
    }

    /// Computes the strict FD closure of `col_set` with respect to `self.fd_edges` (`O(n^2)`).
    // go: FDSet.closureOfStrict L1
    fn closure_of_strict_inner(&self, col_set: &FastIntSet) -> FastIntSet {
        let mut result_set = new_fast_int_set(&[]);
        result_set.union_with(col_set);
        let mut i = 0;
        while i < self.fd_edges.len() {
            let fd = &self.fd_edges[i];
            let mut restarted = false;
            if fd.strict && fd.from.subset_of(&result_set) && !fd.to.subset_of(&result_set) {
                result_set.union_with(&fd.to);
                restarted = true;
            }
            if fd.equiv && fd.from.intersects(&result_set) && !fd.to.subset_of(&result_set) {
                result_set.union_with(&fd.to);
                restarted = true;
            }
            if restarted {
                i = 0;
            } else {
                i += 1;
            }
        }
        result_set
    }

    /// Returns the lax functional dependency closure of `col_set`.
    // go: FDSet.ClosureOfLax L1
    pub fn closure_of_lax(&self, col_set: &FastIntSet) -> FastIntSet {
        self.closure_of_lax_inner(col_set)
    }

    /// Computes the lax FD closure of `col_set` (single lax step extended by equivalences, unioned
    /// with strict closure).
    // go: FDSet.closureOfLax L1
    fn closure_of_lax_inner(&self, col_set: &FastIntSet) -> FastIntSet {
        let mut lax_one_step_reached = new_fast_int_set(&[]);
        lax_one_step_reached.union_with(col_set);
        let mut i = 0;
        while i < self.fd_edges.len() {
            let fd = &self.fd_edges[i];
            let mut restarted = false;
            if fd.equiv
                && fd.from.intersects(&lax_one_step_reached)
                && !fd.to.subset_of(&lax_one_step_reached)
            {
                lax_one_step_reached.union_with(&fd.to);
                restarted = true;
            }
            if !fd.strict
                && !fd.equiv
                && fd.from.subset_of(&lax_one_step_reached)
                && !fd.to.subset_of(&lax_one_step_reached)
            {
                lax_one_step_reached.union_with(&fd.to);
            }
            if restarted {
                i = 0;
            } else {
                i += 1;
            }
        }
        lax_one_step_reached.union_with(&self.closure_of_strict_inner(col_set));
        lax_one_step_reached
    }

    /// Computes the strict equivalence closure of `col_set`.
    // go: FDSet.closureOfEquivalence L1
    fn closure_of_equivalence(&self, col_set: &FastIntSet) -> FastIntSet {
        let mut result_set = new_fast_int_set(&[]);
        result_set.union_with(col_set);
        for fd in &self.fd_edges {
            if fd.equiv && fd.from.intersects(&result_set) && !fd.to.subset_of(&result_set) {
                result_set.union_with(&fd.to);
            }
        }
        result_set
    }

    /// Reports whether `set_a -> set_b` holds in the strict closure of `self` (short-circuiting).
    // go: FDSet.InClosure L1
    pub fn in_closure(&self, set_a: &FastIntSet, set_b: &FastIntSet) -> bool {
        if set_b.subset_of(set_a) {
            return true;
        }
        let mut current_closure = new_fast_int_set(&[]);
        current_closure.union_with(set_a);
        let mut i = 0;
        while i < self.fd_edges.len() {
            let fd = &self.fd_edges[i];
            let mut restarted = false;
            if fd.strict
                && fd.from.subset_of(&current_closure)
                && !fd.to.subset_of(&current_closure)
            {
                current_closure.union_with(&fd.to);
                if set_b.subset_of(&current_closure) {
                    return true;
                }
                restarted = true;
            }
            if fd.equiv
                && fd.from.intersects(&current_closure)
                && !fd.to.subset_of(&current_closure)
            {
                current_closure.union_with(&fd.to);
                if set_b.subset_of(&current_closure) {
                    return true;
                }
                restarted = true;
            }
            if restarted {
                i = 0;
            } else {
                i += 1;
            }
        }
        false
    }

    /// Minimizes the determinant column set `col_set` with respect to `self`.
    // go: FDSet.ReduceCols L1
    pub fn reduce_cols(&self, col_set: &FastIntSet) -> FastIntSet {
        let mut removed = new_fast_int_set(&[]);
        let mut result = new_fast_int_set(&[]);
        result.copy_from(col_set);
        let mut cur = col_set.next(0);
        while cur.1 {
            let k = cur.0;
            removed.insert(k);
            result.remove(k);
            if !self.in_closure(&result, &removed) {
                removed.remove(k);
                result.insert(k);
            }
            cur = col_set.next(k + 1);
        }
        result
    }

    /// Adds a strict functional dependency `from --> to`.
    // go: FDSet.AddStrictFunctionalDependency L1
    pub fn add_strict_functional_dependency(&mut self, from: FastIntSet, to: FastIntSet) {
        self.add_functional_dependency(from, to, true, false);
    }

    /// Adds a lax functional dependency `from ~~> to`.
    // go: FDSet.AddLaxFunctionalDependency L1
    pub fn add_lax_functional_dependency(&mut self, from: FastIntSet, to: FastIntSet) {
        self.add_functional_dependency(from, to, false, false);
    }

    /// Adds a hidden conditional functional dependency triggered when `nc` becomes non-null.
    // go: FDSet.AddNCFunctionalDependency L1
    pub fn add_nc_functional_dependency(
        &mut self,
        from: FastIntSet,
        to: FastIntSet,
        nc: FastIntSet,
        strict: bool,
        equiv: bool,
    ) {
        self.nc_edges.push(FdEdge {
            from,
            to,
            strict,
            equiv,
            condition_nc: Some(nc),
        });
    }

    /// Inserts a strict or lax FD, reducing determinants and compacting implied edges.
    // go: FDSet.addFunctionalDependency L1
    fn add_functional_dependency(
        &mut self,
        mut from: FastIntSet,
        mut to: FastIntSet,
        strict: bool,
        equiv: bool,
    ) {
        // Trivial FD, refused.
        if to.subset_of(&from) {
            return;
        }
        if to.intersects(&from) {
            to.difference_with(&from);
        }
        from = self.reduce_cols(&from);

        let new_fd = FdEdge {
            from,
            to,
            strict,
            equiv,
            condition_nc: None,
        };

        let mut swap_pointer = 0;
        let mut added = false;
        let len = self.fd_edges.len();
        for i in 0..len {
            if new_fd.implies(&self.fd_edges[i]) {
                if added {
                    continue;
                }
                self.fd_edges[i].from = new_fd.from.clone();
                self.fd_edges[i].to = new_fd.to.clone();
                self.fd_edges[i].strict = new_fd.strict;
                self.fd_edges[i].equiv = new_fd.equiv;
                added = true;
            } else if !added {
                if self.fd_edges[i].implies(&new_fd) {
                    added = true;
                } else if self.fd_edges[i].strict
                    && !self.fd_edges[i].equiv
                    && self.fd_edges[i].from.equals(&new_fd.from)
                {
                    // Kept verbatim from Go v8.5.8 (fd_graph.go:284-290, #1156 go-bug-kept):
                    // omits checking `new_fd.strict`.
                    self.fd_edges[i].to.union_with(&new_fd.to);
                    added = true;
                }
            }
            if swap_pointer != i {
                self.fd_edges.swap(swap_pointer, i);
            }
            swap_pointer += 1;
        }
        self.fd_edges.truncate(swap_pointer);

        if !added {
            self.fd_edges.push(new_fd);
        }
    }

    /// Merges an equivalence set `eqs` into `self.fd_edges`, propagating constants and NOT NULL.
    // go: FDSet.addEquivalence L1
    fn add_equivalence_inner(&mut self, eqs: &FastIntSet) {
        let mut add_const = false;
        let eq_closure = self.closure_of_equivalence(eqs);
        self.fd_edges.push(FdEdge {
            from: eq_closure.copy(),
            to: eq_closure.copy(),
            strict: true,
            equiv: true,
            condition_nc: None,
        });

        let mut i = 0;
        while i + 1 < self.fd_edges.len() {
            let mut remove = false;
            let fd = &mut self.fd_edges[i];
            if fd.is_constant() {
                if fd.to.intersects(&eq_closure) && !eq_closure.subset_of(&fd.to) {
                    add_const = true;
                }
            } else if fd.from.subset_of(&eq_closure)
                && (fd.equiv || fd.remove_columns_to_side(&eq_closure))
            {
                remove = true;
            }
            if remove {
                self.fd_edges.remove(i);
            } else {
                i += 1;
            }
        }
        if add_const {
            self.add_constants(&eq_closure);
        }
        if self.not_null_cols.intersects(&eq_closure) {
            self.make_not_null(eq_closure);
        }
    }

    /// Establishes a strict equivalence between `from` and `to`.
    // go: FDSet.AddEquivalence L1
    pub fn add_equivalence(&mut self, from: &FastIntSet, to: &FastIntSet) {
        if to.subset_of(from) {
            return;
        }
        let union = from.union(to);
        self.add_equivalence_inner(&union);
    }

    /// Establishes a strict equivalence across all columns in `union` without a trivial check.
    // go: FDSet.AddEquivalenceUnion L1
    pub fn add_equivalence_union(&mut self, union: &FastIntSet) {
        self.add_equivalence_inner(union);
    }

    /// Adds a constant FD `() --> closure(cons)` and simplifies all non-equivalence edges.
    // go: FDSet.AddConstants L1
    pub fn add_constants(&mut self, cons: &FastIntSet) {
        if cons.is_empty() {
            return;
        }
        let cols = self.closure_of_strict_inner(cons);
        self.fd_edges.push(FdEdge {
            from: FastIntSet::default(),
            to: cols.copy(),
            strict: true,
            equiv: false,
            condition_nc: None,
        });

        let mut i = 0;
        while i + 1 < self.fd_edges.len() {
            let mut should_remove = false;
            let fd = &mut self.fd_edges[i];
            if !fd.equiv {
                if fd.strict && fd.remove_columns_from_side(&cols) {
                    should_remove = true;
                }
                if fd.remove_columns_to_side(&cols) {
                    should_remove = true;
                }
            }
            if should_remove {
                self.fd_edges.remove(i);
            } else {
                i += 1;
            }
        }
    }

    /// Returns the set of constant columns (or an empty set if none).
    // go: FDSet.ConstantCols L1
    pub fn constant_cols(&self) -> FastIntSet {
        for fd in &self.fd_edges {
            if fd.is_constant() {
                return fd.to.clone();
            }
        }
        FastIntSet::default()
    }

    /// Returns references to each equivalence class in `self`.
    // go: FDSet.EquivalenceCols L1
    pub fn equivalence_cols(&self) -> Vec<&FastIntSet> {
        let mut eqs = Vec::new();
        for edge in &self.fd_edges {
            if edge.is_equivalence() {
                eqs.push(&edge.from);
            }
        }
        eqs
    }

    /// Applies NOT NULL constraints to `not_null_cols`, activating `nc_edges` and upgrading lax
    /// FDs whose determinants are all NOT NULL.
    // go: FDSet.MakeNotNull L1
    pub fn make_not_null(&mut self, mut not_null_cols: FastIntSet) {
        not_null_cols.union_with(&self.not_null_cols);
        let mut not_null_cols_set = self.closure_of_equivalence(&not_null_cols);

        // Activate conditional FDs (`nc_edges`) whose trigger intersects `not_null_cols_set`.
        let mut i = 0;
        while i < self.nc_edges.len() {
            let triggered = self.nc_edges[i]
                .condition_nc
                .as_ref()
                .is_some_and(|nc| nc.intersects(&not_null_cols_set));
            if triggered {
                let fd = self.nc_edges.remove(i);
                if fd.is_constant() {
                    self.add_constants(&fd.to);
                } else if fd.equiv {
                    self.add_equivalence(&fd.from, &fd.to);
                    let new_not_null_cols_set = self.closure_of_equivalence(&not_null_cols_set);
                    if !new_not_null_cols_set
                        .difference(&not_null_cols_set)
                        .is_empty()
                    {
                        not_null_cols_set = new_not_null_cols_set;
                        i = 0;
                    }
                } else {
                    self.add_functional_dependency(fd.from, fd.to, fd.strict, fd.equiv);
                }
            } else {
                i += 1;
            }
        }

        // Upgrade lax FDs whose determinant columns are all NOT NULL.
        let mut i = 0;
        while i < self.fd_edges.len() {
            if self.fd_edges[i].strict {
                i += 1;
                continue;
            }
            if self.fd_edges[i].from.subset_of(&not_null_cols_set) {
                let from = self.fd_edges[i].from.clone();
                let to = self.fd_edges[i].to.clone();
                self.add_strict_functional_dependency(from, to);
                i = 0;
            } else {
                i += 1;
            }
        }
        self.not_null_cols = not_null_cols_set;
    }

    /// Removes `nullable_cols` from `self.not_null_cols`.
    // go: FDSet.MakeNullable L1
    pub fn make_nullable(&mut self, nullable_cols: &FastIntSet) {
        self.not_null_cols.difference_with(nullable_cols);
    }

    /// Combines `self` with `rhs` for a Cartesian product (preserving both sides' edges and
    /// merging constant FDs).
    // go: FDSet.MakeCartesianProduct L1
    pub fn make_cartesian_product(&mut self, rhs: &FDSet) {
        for fd in &rhs.fd_edges {
            if fd.is_constant() {
                self.add_constants(&fd.to);
            } else {
                self.fd_edges.push(fd.clone());
            }
        }
        self.nc_edges.extend(rhs.nc_edges.iter().cloned());
    }

    /// Derives the FDSet of an outer join where `self` is the row-supplying (outer) side and
    /// `inner_fds` is the null-supplying (inner) side (Rules #1–#5).
    // go: FDSet.MakeOuterJoin L2 (BTreeMap hash_code_to_unique_id for deterministic merge order, M-MAPORDER)
    pub fn make_outer_join(
        &mut self,
        inner_fds: &FDSet,
        filter_fds: &FDSet,
        outer_cols: &FastIntSet,
        inner_cols: &FastIntSet,
        opt: &ArgOpts,
    ) {
        let left_pk = self.find_primary_key();
        let right_pk = inner_fds.find_primary_key();
        let mut copy_left_fd_set = FDSet::default();
        copy_left_fd_set.add_from(self);
        let mut copy_right_fd_set = FDSet::default();
        copy_right_fd_set.add_from(inner_fds);

        for edge in &inner_fds.fd_edges {
            // Rule #2.2: constant FDs are removed from the inner side.
            if edge.is_constant() {
                continue;
            }
            // Rule #2.3: equivalence FDs are removed from the inner side.
            if edge.equiv {
                continue;
            }
            // Rule #2.1: lax FDs are kept as-is.
            if !edge.strict {
                self.add_functional_dependency(
                    edge.from.clone(),
                    edge.to.clone(),
                    edge.strict,
                    edge.equiv,
                );
                continue;
            }
            // Rule #2.1: strict FDs survive iff at least one determinant is NOT NULL; otherwise
            // downgraded to lax.
            if edge.from.intersects(&inner_fds.not_null_cols) {
                self.add_functional_dependency(
                    edge.from.clone(),
                    edge.to.clone(),
                    edge.strict,
                    edge.equiv,
                );
            } else {
                self.add_functional_dependency(
                    edge.from.clone(),
                    edge.to.clone(),
                    false,
                    edge.equiv,
                );
            }
        }
        self.nc_edges.extend(inner_fds.nc_edges.iter().cloned());

        let mut left_combined_fd_from = new_fast_int_set(&[]);
        let mut left_combined_fd_to = new_fast_int_set(&[]);
        for edge in &filter_fds.fd_edges {
            // Rule #3.2: constant filter FDs move to conditional `nc_edges`.
            if edge.is_constant() {
                self.add_nc_functional_dependency(
                    edge.from.clone(),
                    edge.to.clone(),
                    inner_cols.clone(),
                    edge.strict,
                    edge.equiv,
                );
                continue;
            }
            // Rule #3.3: filter equivalences.
            if edge.equiv {
                let equiv_cols_right = edge.from.intersection(inner_cols);
                let equiv_cols_left = edge.from.intersection(outer_cols);
                // Rule #3.3.1
                if !opt.skip_fd_rule_331
                    && !equiv_cols_left.is_empty()
                    && !equiv_cols_right.is_empty()
                {
                    left_combined_fd_from.union_with(&equiv_cols_left);
                    left_combined_fd_to.union_with(&equiv_cols_right);
                }

                // Rule #3.3.2
                let right_all_cols = copy_right_fd_set.all_cols();
                let left_all_cols = copy_left_fd_set.all_cols();
                let covering_strict_key_right = right_all_cols
                    .subset_of(&copy_right_fd_set.closure_of_strict(&equiv_cols_right));
                let covering_strict_key_left = left_all_cols
                    .subset_of(&copy_left_fd_set.closure_of_strict_inner(&equiv_cols_left));
                if covering_strict_key_left && covering_strict_key_right {
                    let min_left_key = copy_left_fd_set.reduce_cols(&equiv_cols_left);
                    self.add_functional_dependency(
                        min_left_key,
                        right_all_cols.union(&left_all_cols),
                        true,
                        false,
                    );
                }

                // Rule #3.3.3
                let mut cur_i = equiv_cols_right.next(0);
                while cur_i.1 {
                    let i = cur_i.0;
                    let mut cur_j = equiv_cols_left.next(0);
                    while cur_j.1 {
                        let j = cur_j.0;
                        self.add_functional_dependency(
                            new_fast_int_set(&[i]),
                            new_fast_int_set(&[j]),
                            false,
                            false,
                        );
                        cur_j = equiv_cols_left.next(j + 1);
                    }
                    cur_i = equiv_cols_right.next(i + 1);
                }
                self.add_nc_functional_dependency(
                    equiv_cols_left,
                    equiv_cols_right,
                    inner_cols.clone(),
                    true,
                    true,
                );
            }
        }
        // Rule #3.3.1 combined FD
        if !opt.skip_fd_rule_331 {
            self.add_functional_dependency(left_combined_fd_from, left_combined_fd_to, true, false);
        }

        // Rule #4: `{left PK, right PK} --> {outerCols ∪ innerCols}`.
        if let (Some(lpk), Some(rpk)) = (left_pk, right_pk) {
            self.add_functional_dependency(
                lpk.union(&rpk),
                outer_cols.union(inner_cols),
                true,
                false,
            );
        }

        // Rule #5: inner-only filter case.
        if opt.only_inner_filter {
            if opt.inner_is_false {
                self.add_constants(inner_cols);
            } else {
                // Kept verbatim from Go v8.5.8 (fd_graph.go:840-850, #1156 go-bug-kept):
                // calling `add_functional_dependency` for equiv edges is a no-op when `from == to`.
                for edge in &filter_fds.fd_edges {
                    if edge.strict && (edge.equiv || edge.from.is_empty()) {
                        self.add_functional_dependency(
                            edge.from.clone(),
                            edge.to.clone(),
                            edge.strict,
                            edge.equiv,
                        );
                    }
                }
                for edge in &inner_fds.fd_edges {
                    self.add_functional_dependency(
                        edge.from.clone(),
                        edge.to.clone(),
                        edge.strict,
                        edge.equiv,
                    );
                }
            }
        }

        // Merge NOT NULL, registered expression map, GroupByCols, and HasAggBuilt.
        self.not_null_cols.union_with(&filter_fds.not_null_cols);
        self.not_null_cols.difference_with(inner_cols);
        for (k, &v) in &inner_fds.hash_code_to_unique_id {
            if self.hash_code_to_unique_id.contains_key(k) {
                log_warn!("Error occurred when building the functional dependency");
            }
            // Note: matches Go MakeOuterJoin (`fd_graph.go:864`), which overwrites on collision.
            self.hash_code_to_unique_id.insert(k.clone(), v);
        }
        let mut cur = inner_fds.group_by_cols.next(0);
        while cur.1 {
            let i = cur.0;
            self.group_by_cols.insert(i);
            cur = inner_fds.group_by_cols.next(i + 1);
        }
        self.has_agg_built = self.has_agg_built || inner_fds.has_agg_built;
    }

    /// Finds the first strict non-equivalence determinant whose strict closure covers `AllCols()`.
    // go: FDSet.FindPrimaryKey L1
    pub fn find_primary_key(&self) -> Option<FastIntSet> {
        let all_cols = self.all_cols();
        for fd in &self.fd_edges {
            if fd.strict && !fd.equiv {
                let closure = self.closure_of_strict_inner(&fd.from);
                if all_cols.subset_of(&closure) {
                    let mut pk = new_fast_int_set(&[]);
                    pk.copy_from(&fd.from);
                    return Some(pk);
                }
            }
        }
        None
    }

    /// Returns the union of all columns appearing in `self.fd_edges`.
    // go: FDSet.AllCols L1
    pub fn all_cols(&self) -> FastIntSet {
        let mut all_cols = new_fast_int_set(&[]);
        for fd in &self.fd_edges {
            all_cols.union_with(&fd.from);
            if !fd.equiv {
                all_cols.union_with(&fd.to);
            }
        }
        all_cols
    }

    /// Merges all edges and metadata from `fds` into `self`.
    // go: FDSet.AddFrom L2 (BTreeMap hash_code_to_unique_id for deterministic merge order, M-MAPORDER)
    pub fn add_from(&mut self, fds: &FDSet) {
        for fd in &fds.fd_edges {
            if fd.equiv {
                self.add_equivalence_inner(&fd.from);
            } else if fd.is_constant() {
                self.add_constants(&fd.to);
            } else if fd.strict {
                self.add_strict_functional_dependency(fd.from.clone(), fd.to.clone());
            } else {
                self.add_lax_functional_dependency(fd.from.clone(), fd.to.clone());
            }
        }
        self.nc_edges.extend(fds.nc_edges.iter().cloned());
        self.not_null_cols.union_with(&fds.not_null_cols);
        for (k, &v) in &fds.hash_code_to_unique_id {
            if self.hash_code_to_unique_id.contains_key(k) {
                log_warn!("Error occurred when building the functional dependency");
                // Note: matches Go AddFrom (`fd_graph.go:934`), which keeps existing entry on collision.
                continue;
            }
            self.hash_code_to_unique_id.insert(k.clone(), v);
        }
        let mut cur = fds.group_by_cols.next(0);
        while cur.1 {
            let i = cur.0;
            self.group_by_cols.insert(i);
            cur = fds.group_by_cols.next(i + 1);
        }
        self.has_agg_built = fds.has_agg_built;
    }

    /// Replaces all non-equivalence FDs with a constant FD `() --> cols` and restricts
    /// equivalences to `cols`.
    // go: FDSet.MaxOneRow L1
    pub fn max_one_row(&mut self, cols: FastIntSet) {
        let mut cnt = 0;
        let len = self.fd_edges.len();
        for i in 0..len {
            if !self.fd_edges[i].equiv {
                continue;
            }
            if cols.intersects(&self.fd_edges[i].from) {
                let new_edge = FdEdge {
                    from: self.fd_edges[i].from.intersection(&cols),
                    to: self.fd_edges[i].to.intersection(&cols),
                    strict: true,
                    equiv: true,
                    condition_nc: None,
                };
                self.fd_edges[cnt] = new_edge;
                cnt += 1;
            }
        }
        self.fd_edges.truncate(cnt);
        if !cols.is_empty() {
            self.fd_edges.push(FdEdge {
                from: FastIntSet::default(),
                to: cols,
                strict: true,
                equiv: false,
                condition_nc: None,
            });
        }
    }

    /// Projects `self` onto `cols`, preserving transitive strict FDs and remapping dropped
    /// determinants via equivalence classes.
    // go: FDSet.ProjectCols L1
    pub fn project_cols(&mut self, cols: &FastIntSet) {
        // Loop 1: expand strict `to` closures and collect constants / dropped determinants /
        // projected equivalence columns.
        let mut const_cols = FastIntSet::default();
        let mut det_cols = FastIntSet::default();
        let mut equiv_cols = FastIntSet::default();
        for i in 0..self.fd_edges.len() {
            if self.fd_edges[i].is_constant() {
                const_cols = self.fd_edges[i].to.clone();
            }
            if !self.fd_edges[i].to.subset_of(cols)
                && !self.fd_edges[i].equiv
                && self.fd_edges[i].strict
            {
                let seed = self.fd_edges[i].to.union(&self.fd_edges[i].from);
                let mut expanded = self.closure_of_strict_inner(&seed);
                expanded.difference_with(&self.fd_edges[i].from);
                self.fd_edges[i].to = expanded;
            }
            if !self.fd_edges[i].equiv && !self.fd_edges[i].from.subset_of(cols) {
                det_cols.union_with(&self.fd_edges[i].from.difference(cols));
            }
            if self.fd_edges[i].equiv && self.fd_edges[i].from.intersects(cols) {
                equiv_cols.union_with(&self.fd_edges[i].from);
            }
        }

        det_cols.intersection_with(&equiv_cols);
        let equiv_map = self.make_equiv_map(&det_cols, cols);

        if !const_cols.is_empty() {
            self.add_constants(&const_cols);
        }

        // Loop 2: trim `to` sides to `cols` and remap dropped `from` columns via `equiv_map`.
        let mut cnt = 0;
        let mut new_fds: Vec<FdEdge> = Vec::new();
        let len = self.fd_edges.len();
        for i in 0..len {
            if !self.fd_edges[i].to.subset_of(cols) {
                if self.fd_edges[i].equiv {
                    let new_to = self.fd_edges[i].to.intersection(cols);
                    let new_from = self.fd_edges[i].from.intersection(cols);
                    self.fd_edges[i].to = new_to;
                    self.fd_edges[i].from = new_from;
                } else if self.fd_edges[i].strict {
                    let new_to = self.fd_edges[i].to.intersection(cols);
                    self.fd_edges[i].to = new_to;
                } else {
                    let deleted_cols = self.fd_edges[i].to.difference(cols);
                    if deleted_cols.subset_of(&const_cols)
                        || deleted_cols.subset_of(&self.not_null_cols)
                    {
                        let new_to = self.fd_edges[i].to.intersection(cols);
                        self.fd_edges[i].to = new_to;
                    } else {
                        continue;
                    }
                }

                if !self.fd_edges[i].is_constant()
                    && self.fd_edges[i].remove_columns_to_side(&const_cols)
                {
                    continue;
                }
                if !self.fd_edges[i].is_equivalence() {
                    let from_clone = self.fd_edges[i].from.clone();
                    if self.fd_edges[i].remove_columns_to_side(&from_clone) {
                        continue;
                    }
                }
            }

            if !self.fd_edges[i].from.subset_of(cols) {
                let deleted_cols = self.fd_edges[i].from.difference(cols);
                let mut substituted_cols = new_fast_int_set(&[]);
                let mut found_all = true;
                let mut cur = deleted_cols.next(0);
                while cur.1 {
                    let c = cur.0;
                    let Some(&id) = equiv_map.get(&c) else {
                        found_all = false;
                        break;
                    };
                    substituted_cols.insert(id);
                    cur = deleted_cols.next(c + 1);
                }
                if found_all {
                    let mut from = self.fd_edges[i].from.union(&substituted_cols);
                    from.difference_with(&deleted_cols);
                    new_fds.push(FdEdge {
                        from,
                        to: self.fd_edges[i].to.clone(),
                        strict: self.fd_edges[i].strict,
                        equiv: self.fd_edges[i].equiv,
                        condition_nc: None,
                    });
                }
                continue;
            }

            if cnt != i {
                self.fd_edges.swap(cnt, i);
            }
            cnt += 1;
        }
        self.fd_edges.truncate(cnt);

        for fd in new_fds {
            if fd.equiv {
                self.add_equivalence_inner(&fd.from);
            } else if fd.is_constant() {
                self.add_constants(&fd.to);
            } else if fd.strict {
                self.add_strict_functional_dependency(fd.from, fd.to);
            } else {
                self.add_lax_functional_dependency(fd.from, fd.to);
            }
        }

        // Project `nc_edges`. Kept verbatim from Go v8.5.8 (fd_graph.go:1138-1141, #1156
        // go-bug-kept): `!condition_nc.intersects(cols)` continues without removing the edge.
        let mut i = 0;
        while i < self.nc_edges.len() {
            let intersects = self.nc_edges[i]
                .condition_nc
                .as_ref()
                .is_some_and(|nc| nc.intersects(cols));
            if !intersects {
                i += 1;
                continue;
            }
            if self.nc_edges[i].is_constant() {
                self.nc_edges[i].to.intersection_with(cols);
                if self.nc_edges[i].to.is_empty() {
                    self.nc_edges.remove(i);
                } else {
                    i += 1;
                }
                continue;
            }
            if self.nc_edges[i].equiv {
                self.nc_edges[i].from.intersection_with(cols);
                self.nc_edges[i].to.intersection_with(cols);
                if self.nc_edges[i].from.is_empty() {
                    self.nc_edges.remove(i);
                    continue;
                }
            }
            i += 1;
        }
    }

    /// Maps each dropped determinant column in `det_cols` to its lowest-ID equivalent column in
    /// `projected_cols`.
    // go: FDSet.makeEquivMap L1
    fn make_equiv_map(
        &self,
        det_cols: &FastIntSet,
        projected_cols: &FastIntSet,
    ) -> HashMap<isize, isize> {
        let mut equiv_map = HashMap::new();
        let mut cur = det_cols.next(0);
        while cur.1 {
            let i = cur.0;
            let mut one_col = FastIntSet::default();
            one_col.insert(i);
            let mut closure = self.closure_of_equivalence(&one_col);
            closure.intersection_with(projected_cols);
            if !closure.is_empty() {
                let (id, _) = closure.next(0);
                equiv_map.insert(i, id);
            }
            cur = det_cols.next(i + 1);
        }
        equiv_map
    }

    /// Formats all active edges in `self` separated by `", "`.
    // go: FDSet.String L1
    pub fn string(&self) -> String {
        let mut out = String::new();
        for (i, edge) in self.fd_edges.iter().enumerate() {
            if i != 0 {
                out.push_str(", ");
            }
            out.push_str(&edge.string());
        }
        out
    }

    /// Registers a mapping from expression hash code to allocated column unique ID.
    // go: FDSet.RegisterUniqueID L2 (takes &[u8] binary hash code instead of Go string)
    pub fn register_unique_id(&mut self, hash_code: &[u8], unique_id: isize) {
        if hash_code.is_empty() {
            log_warn!("Error occurred when building the functional dependency");
            return;
        }
        if self.hash_code_to_unique_id.contains_key(hash_code) {
            log_warn!("Error occurred when building the functional dependency");
            return;
        }
        self.hash_code_to_unique_id
            .insert(hash_code.to_vec(), unique_id);
    }

    /// Looks up whether `hash_code` is registered; returns `(-1, false)` on miss.
    // go: FDSet.IsHashCodeRegistered L2 (takes &[u8] binary hash code instead of Go string)
    pub fn is_hash_code_registered(&self, hash_code: &[u8]) -> (isize, bool) {
        if let Some(&unique_id) = self.hash_code_to_unique_id.get(hash_code) {
            (unique_id, true)
        } else {
            (-1, false)
        }
    }
}

impl fmt::Display for FDSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.string())
    }
}

impl FdEdge {
    /// Reports whether `self` is at least as strong as `other_edge`.
    // go: fdEdge.implies L1
    fn implies(&self, other_edge: &FdEdge) -> bool {
        let lhs_is_lax = !self.equiv && !self.strict;
        let rhs_is_lax = !other_edge.equiv && !other_edge.strict;
        if lhs_is_lax && rhs_is_lax {
            return self.from.subset_of(&other_edge.from) && self.to.equals(&other_edge.to);
        }
        self.from.subset_of(&other_edge.from)
            && other_edge.to.subset_of(&self.to)
            && (self.strict || !other_edge.strict)
            && (self.equiv || !other_edge.equiv)
    }

    /// Removes `cons` from `self.from` and reports whether the edge became a constant FD.
    // go: fdEdge.removeColumnsFromSide L1
    fn remove_columns_from_side(&mut self, cons: &FastIntSet) -> bool {
        if self.from.intersects(cons) {
            self.from = self.from.difference(cons);
        }
        self.is_constant()
    }

    /// Reports whether this edge is a constant FD `() --> {...}`.
    // go: fdEdge.isConstant L1
    fn is_constant(&self) -> bool {
        self.from.is_empty()
    }

    /// Reports whether this edge is an equivalence `{S} == {S}`.
    // go: fdEdge.isEquivalence L1
    fn is_equivalence(&self) -> bool {
        self.equiv && self.from.equals(&self.to)
    }

    /// Removes `cons` from `self.to` and reports whether `self.to` became empty.
    // go: fdEdge.removeColumnsToSide L1
    fn remove_columns_to_side(&mut self, cons: &FastIntSet) -> bool {
        if self.to.intersects(cons) {
            self.to = self.to.difference(cons);
        }
        self.to.is_empty()
    }

    /// Formats this edge as `from==to`, `from-->to`, or `from~~>to`.
    // go: fdEdge.String L1
    fn string(&self) -> String {
        if self.equiv {
            if !self.strict {
                log_warn!(
                    "Error occurred when building the functional dependency. We don't support lax equivalent columns"
                );
                return "Wrong functional dependency".to_owned();
            }
            format!("{}=={}", self.from.string(), self.to.string())
        } else if self.strict {
            format!("{}-->{}", self.from.string(), self.to.string())
        } else {
            format!("{}~~>{}", self.from.string(), self.to.string())
        }
    }
}

/// Computes equivalence classes common to all `fd_sets` (keeping intersections of size > 1).
// go: FindCommonEquivClasses L1
pub fn find_common_equiv_classes(fd_sets: &[&FDSet]) -> Vec<FastIntSet> {
    if fd_sets.is_empty() {
        return Vec::new();
    }
    let mut result: Vec<FastIntSet> = Vec::new();
    for edge in &fd_sets[0].fd_edges {
        if edge.equiv {
            let mut set = new_fast_int_set(&[]);
            set.copy_from(&edge.from);
            result.push(set);
        }
    }
    for curr_fd_set in &fd_sets[1..] {
        let mut new_result = Vec::with_capacity(result.len());
        for equiv_class in &result {
            for edge in &curr_fd_set.fd_edges {
                if !edge.equiv {
                    continue;
                }
                let mut intersection = new_fast_int_set(&[]);
                intersection.copy_from(equiv_class);
                intersection.intersection_with(&edge.from);
                if intersection.len() > 1 {
                    new_result.push(intersection);
                }
            }
        }
        result = new_result;
        if result.is_empty() {
            return Vec::new();
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_strict_functional_dependency() {
        let mut fd = FDSet::default();
        let fe1_from = new_fast_int_set(&[1, 2]);
        let fe1_to = new_fast_int_set(&[3, 4, 5, 6, 7]);
        let fe2_from = new_fast_int_set(&[1, 2]);
        let fe2_to = new_fast_int_set(&[3, 4]);
        let fe3_from = new_fast_int_set(&[1, 2]);
        let fe3_to = new_fast_int_set(&[5, 6]);

        let assert_f = |fd: &FDSet| {
            assert_eq!(fd.fd_edges.len(), 1);
            assert_eq!(fd.fd_edges[0].from.sorted_array(), vec![1, 2]);
            assert_eq!(fd.fd_edges[0].to.sorted_array(), vec![3, 4, 5, 6, 7]);
        };

        fd.add_strict_functional_dependency(fe1_from.clone(), fe1_to.clone());
        fd.add_strict_functional_dependency(fe2_from.clone(), fe2_to.clone());
        fd.add_strict_functional_dependency(fe3_from.clone(), fe3_to.clone());
        assert_f(&fd);

        fd.fd_edges.clear();
        fd.add_strict_functional_dependency(fe2_from, fe2_to);
        fd.add_strict_functional_dependency(fe1_from, fe1_to);
        fd.add_strict_functional_dependency(fe3_from, fe3_to);
        assert_f(&fd);
    }

    #[test]
    fn test_closure_of_strict() {
        let mut fd = FDSet::default();
        let fe1 = FdEdge {
            from: new_fast_int_set(&[1, 2]),
            to: new_fast_int_set(&[3, 4]),
            strict: true,
            equiv: false,
            condition_nc: None,
        };
        let fe2 = FdEdge {
            from: new_fast_int_set(&[1, 2]),
            to: new_fast_int_set(&[5, 6]),
            strict: true,
            equiv: false,
            condition_nc: None,
        };
        let fe3 = FdEdge {
            from: new_fast_int_set(&[2]),
            to: new_fast_int_set(&[6, 7]),
            strict: true,
            equiv: false,
            condition_nc: None,
        };
        let fe4 = FdEdge {
            from: new_fast_int_set(&[1]),
            to: new_fast_int_set(&[4, 5, 8]),
            strict: true,
            equiv: false,
            condition_nc: None,
        };
        fd.fd_edges.extend([fe1, fe2, fe3, fe4]);
        assert_eq!(
            fd.closure_of_strict(&new_fast_int_set(&[1])).sorted_array(),
            vec![1, 4, 5, 8]
        );
        assert_eq!(
            fd.closure_of_strict(&new_fast_int_set(&[1, 2]))
                .sorted_array(),
            vec![1, 2, 3, 4, 5, 6, 7, 8]
        );
    }

    #[test]
    fn test_reduce_cols() {
        let mut fd = FDSet::default();
        fd.fd_edges.extend([
            FdEdge {
                from: new_fast_int_set(&[1]),
                to: new_fast_int_set(&[3, 4]),
                strict: true,
                equiv: false,
                condition_nc: None,
            },
            FdEdge {
                from: new_fast_int_set(&[3]),
                to: new_fast_int_set(&[4, 5]),
                strict: true,
                equiv: false,
                condition_nc: None,
            },
            FdEdge {
                from: new_fast_int_set(&[3, 5]),
                to: new_fast_int_set(&[2]),
                strict: true,
                equiv: false,
                condition_nc: None,
            },
        ]);
        assert_eq!(
            fd.reduce_cols(&new_fast_int_set(&[1, 2])).sorted_array(),
            vec![1]
        );
    }

    #[test]
    fn test_in_closure() {
        let mut fd = FDSet::default();
        fd.fd_edges.extend([
            FdEdge {
                from: new_fast_int_set(&[1, 2]),
                to: new_fast_int_set(&[3, 4]),
                strict: true,
                equiv: false,
                condition_nc: None,
            },
            FdEdge {
                from: new_fast_int_set(&[1, 2]),
                to: new_fast_int_set(&[5, 6]),
                strict: true,
                equiv: false,
                condition_nc: None,
            },
            FdEdge {
                from: new_fast_int_set(&[2]),
                to: new_fast_int_set(&[6, 7]),
                strict: true,
                equiv: false,
                condition_nc: None,
            },
        ]);
        assert!(!fd.in_closure(&new_fast_int_set(&[1]), &new_fast_int_set(&[6])));
        assert!(fd.in_closure(&new_fast_int_set(&[2]), &new_fast_int_set(&[7])));
        assert!(fd.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[5])));
        assert!(fd.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[6, 7])));
        assert!(fd.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[4, 6])));
        assert!(fd.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[5, 7])));
        assert!(!fd.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[5, 7, 8])));

        fd.fd_edges.push(FdEdge {
            from: new_fast_int_set(&[2]),
            to: new_fast_int_set(&[3, 8]),
            strict: true,
            equiv: false,
            condition_nc: None,
        });
        assert!(fd.in_closure(&new_fast_int_set(&[1, 2]), &new_fast_int_set(&[5, 7, 8])));
    }

    #[test]
    fn test_add_constant() {
        let mut fd = FDSet::default();
        assert_eq!(fd.constant_cols().string(), "()");

        fd.add_constants(&new_fast_int_set(&[1, 2]));
        assert_eq!(fd.fd_edges.len(), 1);
        assert!(fd.fd_edges[0].strict && !fd.fd_edges[0].equiv);
        assert_eq!(fd.fd_edges[0].from.string(), "()");
        assert_eq!(fd.fd_edges[0].to.string(), "(1,2)");
        assert_eq!(fd.constant_cols().string(), "(1,2)");

        fd.add_constants(&new_fast_int_set(&[3]));
        assert_eq!(fd.fd_edges.len(), 1);
        assert_eq!(fd.fd_edges[0].to.string(), "(1-3)");
        assert_eq!(fd.constant_cols().string(), "(1-3)");

        fd.add_strict_functional_dependency(new_fast_int_set(&[3, 4]), new_fast_int_set(&[5, 6]));
        assert_eq!(fd.fd_edges.len(), 2);
        assert_eq!(fd.fd_edges[1].from.string(), "(4)");
        assert_eq!(fd.fd_edges[1].to.string(), "(5,6)");

        fd.add_lax_functional_dependency(new_fast_int_set(&[7]), new_fast_int_set(&[5, 6]));
        assert_eq!(fd.fd_edges.len(), 3);
        assert!(!fd.fd_edges[2].strict && !fd.fd_edges[2].equiv);

        fd.add_constants(&new_fast_int_set(&[4]));
        assert_eq!(fd.fd_edges.len(), 1);
        assert_eq!(fd.fd_edges[0].from.string(), "()");
        assert_eq!(fd.fd_edges[0].to.string(), "(1-6)");
        assert_eq!(fd.constant_cols().string(), "(1-6)");
    }

    #[test]
    fn test_lax_implies() {
        let mut fd = FDSet::default();
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2, 3]));
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2]));
        assert_eq!(fd.string(), "(1)~~>(2,3), (1)~~>(2)");

        let mut fd = FDSet::default();
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2]));
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2, 3]));
        assert_eq!(fd.string(), "(1)~~>(2), (1)~~>(2,3)");

        let mut fd = FDSet::default();
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[3]));
        fd.add_lax_functional_dependency(new_fast_int_set(&[1, 2]), new_fast_int_set(&[3]));
        assert_eq!(fd.string(), "(1)~~>(3)");

        let mut fd = FDSet::default();
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[3, 4]));
        fd.add_lax_functional_dependency(new_fast_int_set(&[1, 2]), new_fast_int_set(&[3]));
        assert_eq!(fd.string(), "(1)~~>(3,4), (1,2)~~>(3)");
    }

    #[test]
    fn test_add_equivalence() {
        let mut fd = FDSet::default();
        assert_eq!(fd.equivalence_cols().len(), 0);

        fd.add_equivalence(&new_fast_int_set(&[1]), &new_fast_int_set(&[2]));
        assert_eq!(fd.fd_edges.len(), 1);
        assert_eq!(fd.equivalence_cols().len(), 1);
        assert_eq!(fd.equivalence_cols()[0].string(), "(1,2)");

        fd.add_equivalence(&new_fast_int_set(&[3]), &new_fast_int_set(&[4]));
        assert_eq!(fd.fd_edges.len(), 2);
        assert_eq!(fd.equivalence_cols().len(), 2);
        assert_eq!(fd.equivalence_cols()[1].string(), "(3,4)");

        fd.add_constants(&new_fast_int_set(&[4, 5]));
        assert_eq!(fd.fd_edges.len(), 3);
        assert_eq!(fd.constant_cols().string(), "(3-5)");

        fd.add_strict_functional_dependency(new_fast_int_set(&[2, 3]), new_fast_int_set(&[5, 6]));
        assert_eq!(fd.fd_edges.len(), 4);
        assert_eq!(fd.fd_edges[3].from.string(), "(2)");
        assert_eq!(fd.fd_edges[3].to.string(), "(5,6)");

        fd.add_equivalence(&new_fast_int_set(&[2]), &new_fast_int_set(&[3]));
        assert_eq!(fd.fd_edges.len(), 2);
        assert_eq!(fd.equivalence_cols().len(), 1);
        assert_eq!(fd.equivalence_cols()[0].string(), "(1-4)");
        assert_eq!(fd.constant_cols().string(), "(1-6)");
    }

    #[test]
    fn test_find_common_equiv_classes() {
        let mut fd1 = FDSet::default();
        fd1.add_equivalence_inner(&new_fast_int_set(&[1, 2]));
        fd1.add_equivalence_inner(&new_fast_int_set(&[3, 4]));

        let mut fd2 = FDSet::default();
        fd2.add_equivalence_inner(&new_fast_int_set(&[1, 3]));
        fd2.add_equivalence_inner(&new_fast_int_set(&[2, 4]));

        let mut fd3 = FDSet::default();
        fd3.add_equivalence_inner(&new_fast_int_set(&[1]));
        fd3.add_equivalence_inner(&new_fast_int_set(&[3, 4]));

        assert!(find_common_equiv_classes(&[&fd1, &fd2]).is_empty());
        assert!(find_common_equiv_classes(&[&fd2, &fd3]).is_empty());
        let res = find_common_equiv_classes(&[&fd1, &fd3]);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].string(), "(3,4)");
        assert!(find_common_equiv_classes(&[&fd1, &fd2, &fd3]).is_empty());
        assert!(find_common_equiv_classes(&[]).is_empty());
    }

    #[test]
    fn test_make_not_null_nc_edges_and_outer_join() {
        let mut outer = FDSet::default();
        outer.add_strict_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[1, 2]));
        outer.make_not_null(new_fast_int_set(&[1]));

        let mut inner = FDSet::default();
        inner.add_strict_functional_dependency(new_fast_int_set(&[3]), new_fast_int_set(&[3, 4]));
        // Leave col 3 nullable so Rule #2.1 downgrades `{3} --> {4}` to `{3} ~~> {4}`.

        let mut filter = FDSet::default();
        filter.add_equivalence(&new_fast_int_set(&[2]), &new_fast_int_set(&[3]));
        filter.add_constants(&new_fast_int_set(&[4]));

        outer.make_outer_join(
            &inner,
            &filter,
            &new_fast_int_set(&[1, 2]),
            &new_fast_int_set(&[3, 4]),
            &ArgOpts::default(),
        );
        // Before NOT NULL on inner cols, `{3} ~~> {4}` is lax and `{4}` is not constant yet.
        assert_eq!(outer.constant_cols().string(), "()");
        assert!(outer.in_closure(&new_fast_int_set(&[1]), &new_fast_int_set(&[2, 3])));
        assert!(!outer.in_closure(&new_fast_int_set(&[3]), &new_fast_int_set(&[4])));

        // Marking col 3 NOT NULL activates both ncEdges: `() --> {4}` and `{2} == {3}`, and
        // upgrades `{3} ~~> {4}` to strict.
        outer.make_not_null(new_fast_int_set(&[3]));
        assert_eq!(outer.constant_cols().string(), "(4)");
        assert!(outer.in_closure(&new_fast_int_set(&[3]), &new_fast_int_set(&[2, 4])));
    }

    #[test]
    fn test_project_cols_and_max_one_row() {
        let mut fd = FDSet::default();
        fd.add_strict_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2]));
        fd.add_strict_functional_dependency(new_fast_int_set(&[2]), new_fast_int_set(&[3]));
        fd.add_equivalence(&new_fast_int_set(&[1]), &new_fast_int_set(&[4]));
        // Drop col 1 (remapped to equiv col 4) and col 2 (transitive closure `{1} --> {2,3}`).
        fd.project_cols(&new_fast_int_set(&[3, 4]));
        assert!(fd.in_closure(&new_fast_int_set(&[4]), &new_fast_int_set(&[3])));

        fd.max_one_row(new_fast_int_set(&[3, 4]));
        assert_eq!(fd.constant_cols().string(), "(3,4)");
    }

    #[test]
    fn test_register_and_lookup_hash_code() {
        let mut fd = FDSet::default();
        assert_eq!(fd.is_hash_code_registered(b"\xff\x00abc"), (-1, false));
        fd.register_unique_id(b"", 10); // ignored with warning
        assert_eq!(fd.is_hash_code_registered(b""), (-1, false));
        fd.register_unique_id(b"\xff\x00abc", 42);
        assert_eq!(fd.is_hash_code_registered(b"\xff\x00abc"), (42, true));
        // Duplicate registration ignored with warning (keeps 42).
        fd.register_unique_id(b"\xff\x00abc", 99);
        assert_eq!(fd.is_hash_code_registered(b"\xff\x00abc"), (42, true));
    }

    #[test]
    fn test_lax_equiv_string_fallback() {
        let edge = FdEdge {
            from: new_fast_int_set(&[1]),
            to: new_fast_int_set(&[2]),
            strict: false,
            equiv: true,
            condition_nc: None,
        };
        assert_eq!(edge.string(), "Wrong functional dependency");
    }

    #[test]
    fn test_make_not_null_lax_upgrade_restart() {
        let mut fd = FDSet::default();
        fd.add_strict_functional_dependency(new_fast_int_set(&[1, 2]), new_fast_int_set(&[3]));
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[3]));
        fd.add_lax_functional_dependency(new_fast_int_set(&[5]), new_fast_int_set(&[6]));
        fd.make_not_null(new_fast_int_set(&[1, 5]));
        assert_eq!(fd.string(), "(1)-->(3), (5)-->(6)");
    }

    #[test]
    fn test_project_cols_lax_not_null_drop() {
        let mut fd = FDSet::default();
        fd.add_lax_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2, 3]));
        fd.make_not_null(new_fast_int_set(&[3]));
        fd.project_cols(&new_fast_int_set(&[1, 2]));
        assert_eq!(fd.string(), "(1)~~>(2)");
    }

    #[test]
    fn test_max_one_row_empty_cols() {
        let mut fd = FDSet::default();
        fd.add_strict_functional_dependency(new_fast_int_set(&[1]), new_fast_int_set(&[2]));
        fd.add_equivalence(&new_fast_int_set(&[3]), &new_fast_int_set(&[4]));
        fd.max_one_row(new_fast_int_set(&[]));
        assert_eq!(fd.string(), "");
    }
}
