//! go-file: pkg/util/intset/fast_int_set.go
//!
//! `FastIntSet` (util block D00.3), the int set of the planner's functional dependencies and
//! column sets: a 64-bit bitmap for the values `[0, 64)` plus a fallback ordered set for the
//! rest.
//!
//! Go's fallback is `golang.org/x/tools/container/intsets.Sparse` (a linked list of 256-bit
//! blocks). It is ported as [`Sparse`] below, the methods `FastIntSet` uses, over a
//! `BTreeSet<isize>`: the same set semantics (ascending order, `Min` = `MaxInt` and
//! `Max` = `MinInt` on an empty set, `LowerBound` = `MaxInt` when nothing is found), a
//! different layout. Go `int` is `isize` (mapping rule M-INT).
//!
//! Known difference: Go's `FastIntSet` is a value holding a `*Sparse`, so a plain Go
//! assignment `b := a` shares the large part between `a` and `b`. Rust's `Clone` copies it
//! (as Go's `Copy`). Go code in v8.5.8 copies a set with `Copy()` before mutating it.

#![allow(non_upper_case_globals, clippy::manual_range_contains)]

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::{self, Write as _};

use crate::Error;

const smallCutOff: isize = 64;

/// `intsets.MaxInt`.
pub const MaxInt: isize = isize::MAX;
/// `intsets.MinInt`.
pub const MinInt: isize = isize::MIN;

/// `intsets.Sparse`: a set of `int`s. Ported over an ordered set (see the module docs).
#[derive(Clone, Debug, Default)]
pub struct Sparse(BTreeSet<isize>);

impl Sparse {
    /// IsEmpty reports whether the set s is empty.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.IsEmpty L2 (BTreeSet instead of the block list)
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Len returns the number of elements in the set s.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Len L2 (BTreeSet instead of the block list)
    pub fn len(&self) -> isize {
        self.0.len() as isize
    }

    /// Max returns the maximum element of the set s, or MinInt if s is empty.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Max L2 (BTreeSet instead of the block list)
    pub fn max(&self) -> isize {
        self.0.last().copied().unwrap_or(MinInt)
    }

    /// Min returns the minimum element of the set s, or MaxInt if s is empty.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Min L2 (BTreeSet instead of the block list)
    pub fn min(&self) -> isize {
        self.0.first().copied().unwrap_or(MaxInt)
    }

    /// LowerBound returns the smallest element >= x, or MaxInt if there is no such
    /// element.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.LowerBound L2 (BTreeSet instead of the block list)
    pub fn lower_bound(&self, x: isize) -> isize {
        self.0.range(x..).next().copied().unwrap_or(MaxInt)
    }

    /// Insert adds x to the set s, and reports whether the set grew.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Insert L2 (BTreeSet instead of the block list)
    pub fn insert(&mut self, x: isize) -> bool {
        self.0.insert(x)
    }

    /// Remove removes x from the set s, and reports whether the set shrank.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Remove L2 (BTreeSet instead of the block list)
    pub fn remove(&mut self, x: isize) -> bool {
        self.0.remove(&x)
    }

    /// Clear removes all elements from the set s.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Clear L2 (BTreeSet instead of the block list)
    pub fn clear(&mut self) {
        self.0.clear();
    }

    /// Has reports whether x is an element of the set s.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Has L2 (BTreeSet instead of the block list)
    pub fn has(&self, x: isize) -> bool {
        self.0.contains(&x)
    }

    /// Copy sets s to the value of x.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Copy L2 (BTreeSet instead of the block list)
    pub fn copy(&mut self, x: &Sparse) {
        self.0.clone_from(&x.0);
    }

    /// IntersectionWith sets s to the intersection s ∩ x.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.IntersectionWith L2 (BTreeSet instead of the block list)
    pub fn intersection_with(&mut self, x: &Sparse) {
        self.0.retain(|v| x.0.contains(v));
    }

    /// Intersects reports whether s ∩ x ≠ ∅.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Intersects L2 (BTreeSet instead of the block list)
    pub fn intersects(&self, x: &Sparse) -> bool {
        !self.0.is_disjoint(&x.0)
    }

    /// UnionWith sets s to the union s ∪ x, and reports whether s grew.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.UnionWith L2 (BTreeSet instead of the block list)
    pub fn union_with(&mut self, x: &Sparse) -> bool {
        let before = self.0.len();
        self.0.extend(x.0.iter().copied());
        self.0.len() != before
    }

    /// DifferenceWith sets s to the difference s ∖ x.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.DifferenceWith L2 (BTreeSet instead of the block list)
    pub fn difference_with(&mut self, x: &Sparse) {
        self.0.retain(|v| !x.0.contains(v));
    }

    /// SubsetOf reports whether s ∖ x = ∅.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.SubsetOf L2 (BTreeSet instead of the block list)
    pub fn subset_of(&self, x: &Sparse) -> bool {
        self.0.is_subset(&x.0)
    }

    /// Equals reports whether the sets s and t have the same elements.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.Equals L2 (BTreeSet instead of the block list)
    pub fn equals(&self, t: &Sparse) -> bool {
        self.0 == t.0
    }

    /// AppendTo returns the result of appending the elements of s to slice
    /// in order.
    // go-dep: golang.org/x/tools/container/intsets@v0.47.0.Sparse.AppendTo L2 (BTreeSet instead of the block list)
    pub fn append_to(&self, mut slice: Vec<isize>) -> Vec<isize> {
        slice.extend(self.0.iter().copied());
        slice
    }
}

/// FastIntSet is wrapper of sparse with an optimization that number [0 ~ 64) can be cached for quick access.
/// From the benchmark in fd_graph_test.go, we choose to use sparse to accelerate int set. And when the set
/// size is quite small we can just skip the block allocation in the sparse chain list.
#[derive(Clone, Debug, Default)]
pub struct FastIntSet {
    // an uint64 used like quick-small bitmap of 0~63.
    small: u64,
    // when some is bigger than 64, then all that previous inserted will be dumped into sparse.
    large: Option<Sparse>,
}

/// NewFastIntSet is used to make the instance of FastIntSet with initial values.
// go: NewFastIntSet L1
pub fn new_fast_int_set(values: &[isize]) -> FastIntSet {
    let mut res = FastIntSet::default();
    for &v in values {
        res.insert(v);
    }
    res
}

impl FastIntSet {
    /// Len return the size of the int set.
    // go: FastIntSet.Len L1
    pub fn len(&self) -> isize {
        match &self.large {
            None => self.small.count_ones() as isize,
            Some(large) => large.len(),
        }
    }

    /// Only1Zero is a usage function for convenience judgement.
    // go: FastIntSet.Only1Zero L1
    pub fn only1_zero(&self) -> bool {
        self.len() == 1 && self.has(0)
    }

    /// Insert is used to insert a value into int-set.
    // go: FastIntSet.Insert L1
    pub fn insert(&mut self, i: isize) {
        let is_small = i >= 0 && i < smallCutOff;
        if is_small {
            self.small |= 1 << (i as u64);
        }
        if !is_small && self.large.is_none() {
            // first encounter a larger/smaller number, dump all that in `small` into `large`.
            self.large = Some(self.to_large().into_owned());
        }
        if let Some(large) = &mut self.large {
            large.insert(i);
        }
    }

    // go: FastIntSet.toLarge L2 (Cow: Go returns the set's own *Sparse when there is one, a new one otherwise)
    fn to_large(&self) -> Cow<'_, Sparse> {
        if let Some(large) = &self.large {
            return Cow::Borrowed(large);
        }
        let mut large = Sparse::default();
        let (mut i, mut ok) = self.next(0);
        while ok {
            large.insert(i);
            (i, ok) = self.next(i + 1);
        }
        Cow::Owned(large)
    }

    /// Next returns the next existing number in the Set.
    /// If there's no larger one than the given start val, return (MaxInt, false).
    // go: FastIntSet.Next L1
    pub fn next(&self, mut start_val: isize) -> (isize, bool) {
        if start_val < smallCutOff {
            if start_val < 0 {
                start_val = 0;
            }
            // x=0, gap=64, which means there is no `1` after right shift.
            let gap = (self.small >> (start_val as u64)).trailing_zeros() as isize;
            if gap < 64 {
                return (gap + start_val, true);
            }
        }
        if let Some(large) = &self.large {
            let res = large.lower_bound(start_val);
            return (res, res != MaxInt);
        }
        (MaxInt, false)
    }

    /// Remove is used to remove a value from the set. Nothing done if the value is not in the set.
    // go: FastIntSet.Remove L1
    pub fn remove(&mut self, i: isize) {
        if i >= 0 && i < smallCutOff {
            self.small &= !(1 << (i as u64));
        }
        if let Some(large) = &mut self.large {
            large.remove(i);
        }
    }

    /// Clear is used to clear a fastIntSet and reuse it as an empty one.
    // go: FastIntSet.Clear L1
    pub fn clear(&mut self) {
        self.small = 0;
        if let Some(large) = &mut self.large {
            large.clear();
        }
    }

    /// Has is used ot judge whether a value is in the set.
    // go: FastIntSet.Has L1
    pub fn has(&self, i: isize) -> bool {
        if i >= 0 && i < smallCutOff {
            return (self.small & (1 << (i as u64))) != 0;
        }
        if let Some(large) = &self.large {
            return large.has(i);
        }
        false
    }

    /// IsEmpty is used to judge whether the int-set is empty.
    // go: FastIntSet.IsEmpty L1
    pub fn is_empty(&self) -> bool {
        self.small == 0 && self.large.as_ref().is_none_or(Sparse::is_empty)
    }

    /// SortedArray is used to return the in array of the set.
    ///
    /// Go returns a nil slice for an empty set; this is an empty `Vec`.
    // go: FastIntSet.SortedArray L1
    pub fn sorted_array(&self) -> Vec<isize> {
        if self.is_empty() {
            return Vec::new();
        }
        if let Some(large) = &self.large {
            return large.append_to(Vec::new());
        }
        let mut res = Vec::with_capacity(self.len() as usize);
        self.for_each(|i| {
            res.push(i);
        });
        res
    }

    /// ForEach call a function for each value in the int-set. (Ascend)
    // go: FastIntSet.ForEach L1
    pub fn for_each(&self, mut f: impl FnMut(isize)) {
        if let Some(large) = &self.large {
            let mut x = large.min();
            while x != MaxInt {
                f(x);
                x = large.lower_bound(x + 1);
            }
            return;
        }
        let mut v = self.small;
        while v != 0 {
            // from the left to right.
            let i = v.trailing_zeros();
            f(i as isize);
            v &= !(1 << i);
        }
    }

    /// Copy returns a copy of s.
    // go: FastIntSet.Copy L1
    pub fn copy(&self) -> FastIntSet {
        let mut c = FastIntSet {
            small: self.small,
            large: None,
        };
        if let Some(large) = &self.large {
            let mut l = Sparse::default();
            l.copy(large);
            c.large = Some(l);
        }
        c
    }

    /// CopyFrom clear the receiver to be a copy of the param.
    ///
    /// As in Go, copying a set without a large part into a set with one keeps the (cleared)
    /// large part, so `len()` and `for_each` then see no element (Go behaviour, kept: #717).
    // go: FastIntSet.CopyFrom L1
    pub fn copy_from(&mut self, target: &FastIntSet) {
        self.small = target.small;
        if let Some(target_large) = &target.large {
            self.large
                .get_or_insert_with(Sparse::default)
                .copy(target_large);
        } else if let Some(large) = &mut self.large {
            large.clear();
        }
    }

    /// Equals returns whether two int-set are identical.
    // go: FastIntSet.Equals L1
    pub fn equals(&self, rhs: &FastIntSet) -> bool {
        match (&self.large, &rhs.large) {
            (None, None) => return self.small == rhs.small,
            (Some(l), Some(r)) => return l.equals(r),
            _ => {}
        }
        // how come to this? eg: a set operates like:
        //	{insert:1, insert:65, remove:65}, resulting a large int-set with only small numbers.
        // so we need calculate the exact numbers.
        let excess;
        let mut s1 = self.small;
        let mut s2 = rhs.small;
        if self.large.is_some() {
            (s1, excess) = self.large_to_small();
        } else {
            (s2, excess) = rhs.large_to_small();
        }
        !excess && s1 == s2
    }

    // go: FastIntSet.largeToSmall L1
    fn large_to_small(&self) -> (u64, bool) {
        let Some(large) = &self.large else {
            panic!("set contains no large");
        };
        (self.small, large.min() < 0 || large.max() >= smallCutOff)
    }

    /// GetSmallUInt64 returns the small uint64 if the set contains only small values, otherwise returns an error.
    // go: FastIntSet.GetSmallUInt64 L1 [M-ERRVAL]
    pub fn get_small_uint64(&self) -> Result<u64, Error> {
        if self.large.is_some() {
            return Err(Error::plain(
                "set contains large values, cannot get small uint64",
            ));
        }
        Ok(self.small)
    }

    // *************************************************************************
    // *                            Logic Operators                            *
    // *************************************************************************

    /// Difference is used to return the s without elements in rhs.
    // go: FastIntSet.Difference L1
    pub fn difference(&self, rhs: &FastIntSet) -> FastIntSet {
        let mut r = self.copy();
        r.difference_with(rhs);
        r
    }

    /// DifferenceWith removes any elements in rhs from source.
    // go: FastIntSet.DifferenceWith L1
    pub fn difference_with(&mut self, rhs: &FastIntSet) {
        self.small &= !rhs.small;
        let Some(large) = &mut self.large else {
            return;
        };
        large.difference_with(&rhs.to_large());
    }

    /// Union is used to return a union of s and rhs as new set.
    // go: FastIntSet.Union L1
    pub fn union(&self, rhs: &FastIntSet) -> FastIntSet {
        let mut cps = self.copy();
        cps.union_with(rhs);
        cps
    }

    /// UnionWith is used to copy all the elements of rhs to source.
    // go: FastIntSet.UnionWith L1
    pub fn union_with(&mut self, rhs: &FastIntSet) {
        self.small |= rhs.small;
        if self.large.is_none() && rhs.large.is_none() {
            return;
        }
        if self.large.is_none() {
            self.large = Some(self.to_large().into_owned());
        }
        let Some(large) = &mut self.large else {
            unreachable!("large was set above");
        };
        match &rhs.large {
            None => {
                let (mut i, mut ok) = rhs.next(0);
                while ok {
                    large.insert(i);
                    (i, ok) = rhs.next(i + 1);
                }
            }
            Some(rhs_large) => {
                large.union_with(rhs_large);
            }
        }
    }

    /// Intersection is used to return the intersection of s and rhs.
    // go: FastIntSet.Intersection L1
    pub fn intersection(&self, rhs: &FastIntSet) -> FastIntSet {
        let mut r = self.copy();
        r.intersection_with(rhs);
        r
    }

    /// IntersectionWith removes any elements not in rhs from source.
    // go: FastIntSet.IntersectionWith L1
    pub fn intersection_with(&mut self, rhs: &FastIntSet) {
        self.small &= rhs.small;
        if rhs.large.is_none() {
            self.large = None;
        }
        let Some(large) = &mut self.large else {
            return;
        };
        large.intersection_with(&rhs.to_large());
    }

    /// Intersects is used to judge whether two set has something in common.
    // go: FastIntSet.Intersects L1
    pub fn intersects(&self, rhs: &FastIntSet) -> bool {
        if (self.small & rhs.small) != 0 {
            return true;
        }
        let Some(large) = &self.large else {
            return false;
        };
        if rhs.large.is_none() {
            return false;
        }
        large.intersects(&rhs.to_large())
    }

    /// SubsetOf is used to judge whether rhs contains source set.
    // go: FastIntSet.SubsetOf L1
    pub fn subset_of(&self, rhs: &FastIntSet) -> bool {
        let Some(large) = &self.large else {
            return (self.small & rhs.small) == self.small;
        };
        if let Some(rhs_large) = &rhs.large {
            return large.subset_of(rhs_large);
        }
        // s is large and rhs is small.
        if self.large_to_small().1 {
            // couldn't map s to small.
            return false;
        }
        // how come to this? eg: a set operates like: {insert:1, insert:65, remove:65}, resulting a large
        // int-set with only small numbers.
        (self.small & rhs.small) == self.small
    }

    /// Shift generates a new set which contains elements i+delta for elements i in
    /// the original set.
    // go: FastIntSet.Shift L1 [M-INT]
    pub fn shift(&self, delta: isize) -> FastIntSet {
        if self.large.is_none() {
            // Fast path.
            if delta > 0 {
                if self.small.leading_zeros() as isize - (64 - smallCutOff) >= delta {
                    return FastIntSet {
                        // Go: a shift count >= 64 gives 0.
                        small: self.small.checked_shl(delta as u32).unwrap_or(0),
                        large: None,
                    };
                }
            } else if self.small.trailing_zeros() as isize >= delta.wrapping_neg() {
                return FastIntSet {
                    small: self
                        .small
                        .checked_shr(delta.wrapping_neg() as u32)
                        .unwrap_or(0),
                    large: None,
                };
            }
        }
        // Do the slow thing.
        let mut result = FastIntSet::default();
        self.for_each(|i| {
            result.insert(i.wrapping_add(delta));
        });
        result
    }

    /// AddRange adds the interval [from, to] to the Set.
    // go: FastIntSet.AddRange L1 [M-INT]
    pub fn add_range(&mut self, from: isize, to: isize) {
        if to < from {
            panic!("invalid range when adding range to FastIntSet");
        }

        let within_small_bounds = from >= 0 && to < smallCutOff;
        if within_small_bounds && self.large.is_none() {
            let n_values = to - from + 1;
            // Go: `1<<64` is 0 in uint64, so 64 values give all ones.
            self.small |=
                (1u64.checked_shl(n_values as u32).unwrap_or(0)).wrapping_sub(1) << (from as u64);
        } else {
            for i in from..=to {
                self.insert(i);
            }
        }
    }

    // go: FastIntSet.String L1 [M-NAME]
    pub fn string(&self) -> String {
        let mut buf = String::new();
        buf.push('(');
        let append_range = |buf: &mut String, start: isize, end: isize| {
            if buf.len() > 1 {
                buf.push(',');
            }
            if start == end {
                let _ = write!(buf, "{start}");
            } else if start + 1 == end {
                let _ = write!(buf, "{start},{end}");
            } else {
                let _ = write!(buf, "{start}-{end}");
            }
        };
        let (mut range_start, mut range_end) = (-1isize, -1isize);
        self.for_each(|i| {
            if i < 0 {
                append_range(&mut buf, i, i);
                return;
            }
            if range_start != -1 && range_end == i - 1 {
                range_end = i;
            } else {
                if range_start != -1 {
                    append_range(&mut buf, range_start, range_end);
                }
                (range_start, range_end) = (i, i);
            }
        });
        if range_start != -1 {
            append_range(&mut buf, range_start, range_end);
        }
        buf.push(')');
        buf
    }
}

impl fmt::Display for FastIntSet {
    // glue: fmt.Stringer, delegates to FastIntSet.String (M-NAME)
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet, HashMap};

    /// A small deterministic PRNG (splitmix64) standing in for Go's `math/rand` in the tests.
    struct TestRng(u64);

    impl TestRng {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        /// `rand.Intn(n)`: a value in `[0, n)`.
        fn intn(&mut self, n: isize) -> isize {
            (self.next_u64() % n as u64) as isize
        }

        /// `rand.Perm(n)`: a permutation of `[0, n)`.
        fn perm(&mut self, n: isize) -> Vec<isize> {
            let mut p: Vec<isize> = (0..n).collect();
            for i in (1..p.len()).rev() {
                let j = self.intn(i as isize + 1) as usize;
                p.swap(i, j);
            }
            p
        }
    }

    #[test]
    fn insert_remove_next_foreach_copy() {
        // Test Insert, Remove, Len, Has.
        let mut fis = FastIntSet::default();
        fis.insert(1);
        fis.insert(2);
        fis.insert(3);
        assert_eq!(fis.len(), 3);
        assert!(fis.has(1));
        assert!(fis.has(2));
        assert!(fis.has(3));
        fis.remove(2);
        assert_eq!(fis.len(), 2);
        assert!(fis.has(1));
        assert!(fis.has(3));
        fis.remove(3);
        assert_eq!(fis.len(), 1);
        assert!(fis.has(1));
        fis.remove(1);
        assert_eq!(fis.len(), 0);

        // Test Next (only seek non-neg)
        fis.insert(6);
        fis.insert(3);
        fis.insert(0);
        fis.insert(-1);
        fis.insert(77);
        let (mut n, mut ok) = fis.next(MinInt);
        assert!(ok);
        assert_eq!(n, 0);
        (n, ok) = fis.next(n + 1);
        assert!(ok);
        assert_eq!(n, 3);
        (n, ok) = fis.next(n + 1);
        assert!(ok);
        assert_eq!(n, 6);
        (n, ok) = fis.next(n + 1);
        assert!(ok);
        assert_eq!(n, 77);
        (n, ok) = fis.next(n + 1);
        assert!(!ok);
        assert_eq!(n, MaxInt);

        // Test Clear and IsEmpty.
        fis.clear();
        assert_eq!(fis.len(), 0);
        assert!(fis.is_empty());

        // Test ForEach (seek all) and SortedArray.
        fis.insert(1);
        fis.insert(-1);
        fis.insert(77);
        let mut res = Vec::new();
        fis.for_each(|i| res.push(i));
        let res1 = fis.sorted_array();
        assert_eq!(res.len(), 3);
        assert_eq!(res1.len(), 3);
        assert_eq!(res, res1);

        // Test Copy, CopyFrom and Equal
        let cp = fis.copy();
        assert_eq!(fis.len(), cp.len());
        assert_eq!(fis.sorted_array(), cp.sorted_array());
        assert!(fis.equals(&cp));

        let mut cpf = FastIntSet::default();
        let intervene = 100;
        cpf.insert(intervene);
        cpf.copy_from(&fis);
        assert_eq!(cpf.len(), cp.len());
        assert_eq!(cpf.sorted_array(), cp.sorted_array());
        assert!(cpf.equals(&cp));
    }

    fn assert_same(orig: &FastIntSet, copied: &mut FastIntSet) {
        assert!(
            orig.equals(copied) && copied.equals(orig),
            "expected equality: {orig}, {copied}"
        );
        let (col, ok) = copied.next(0);
        if ok {
            copied.remove(col);
            assert!(
                !orig.equals(copied) && !copied.equals(orig),
                "unexpected equality: {orig}, {copied}"
            );
            copied.insert(col);
            assert!(
                orig.equals(copied) && copied.equals(orig),
                "expected equality: {orig}, {copied}"
            );
        }
    }

    #[test]
    fn random_insert_remove_against_bool_array() {
        let mut seed_rng = TestRng(0x5EED_1234);
        for m in [1, 8, 30, smallCutOff, 2 * smallCutOff, 4 * smallCutOff] {
            let mut rng = TestRng(seed_rng.next_u64());
            let mut inn = vec![false; m as usize];
            let mut for_each_res = vec![false; m as usize];

            let mut s = FastIntSet::default();
            for _ in 0..1000 {
                let v = rng.intn(m);
                if rng.intn(2) == 0 {
                    inn[v as usize] = true;
                    s.insert(v);
                } else {
                    inn[v as usize] = false;
                    s.remove(v);
                }
                let mut empty = true;
                for j in 0..m {
                    empty = empty && !inn[j as usize];
                    assert_eq!(
                        inn[j as usize],
                        s.has(j),
                        "incorrect result for Contains({j})"
                    );
                }
                assert_eq!(empty, s.is_empty(), "incorrect result for Empty()");
                // Test ForEach
                for_each_res.iter_mut().for_each(|r| *r = false);
                s.for_each(|j| for_each_res[j as usize] = true);
                assert_eq!(inn, for_each_res, "incorrect ForEach result");
                // Cross-check Ordered and Next().
                let mut vals = Vec::new();
                let (mut i, mut ok) = s.next(0);
                while ok {
                    vals.push(i);
                    (i, ok) = s.next(i + 1);
                }
                assert_eq!(
                    vals,
                    s.sorted_array(),
                    "set built with Next doesn't match Ordered"
                );
                // Test Copy.
                let mut s2 = s.copy();
                assert_same(&s, &mut s2);
                // Test CopyFrom.
                let mut s3 = FastIntSet::default();
                s3.copy_from(&s);
                assert_same(&s, &mut s3);
                // Make sure CopyFrom into a non-empty set still works.
                let _ = s.shift(100);
                s.copy_from(&s3);
                assert_same(&s3, &mut s);
            }
        }
    }

    #[test]
    fn two_set_operations() {
        let mut rng = TestRng(0xC0FF_EE00);
        // genSet creates a set of numElem values in [minVal, minVal + valRange)
        // It also adds and then removes numRemoved elements.
        // (As in Go's test, minVal is not added to the values: they are in [0, valRange).)
        let mut gen_set = |num_elem: isize,
                           num_removed: isize,
                           _min_val: isize,
                           val_range: isize|
         -> (FastIntSet, HashMap<isize, bool>) {
            let mut s = FastIntSet::default();
            let vals: Vec<isize> =
                rng.perm(val_range)[..(num_elem + num_removed) as usize].to_vec();
            let mut used = HashMap::new();
            for &i in &vals {
                used.insert(i, true);
            }
            for &k in used.keys() {
                s.insert(k);
            }
            let p = rng.perm(vals.len() as isize);
            for i in 0..num_removed as usize {
                let k = vals[p[i] as usize];
                s.remove(k);
                used.remove(&k);
            }
            (s, used)
        };

        // returns true if a is a subset of b
        let subset = |a: &HashMap<isize, bool>, b: &HashMap<isize, bool>| {
            a.keys().all(|k| b.get(k).copied().unwrap_or(false))
        };
        let get = |m: &HashMap<isize, bool>, x: isize| m.get(&x).copied().unwrap_or(false);

        for min_val in [-10, -1, 0, smallCutOff, 2 * smallCutOff] {
            for val_range in [0, 20, 200] {
                for num1 in [0, 1, 5, 10, 20] {
                    for removed1 in [0, 1, 3, 8] {
                        let (s1, m1) =
                            gen_set(num1, removed1, min_val, num1 + removed1 + val_range);
                        for shift in [-100, -10, -1, 1, 2, 10, 100] {
                            let shifted = s1.shift(shift);
                            let mut failed = false;
                            s1.for_each(|i| failed = failed || !shifted.has(i + shift));
                            shifted.for_each(|i| failed = failed || !s1.has(i - shift));
                            assert!(
                                !failed,
                                "invalid shifted result: {s1} shifted by {shift}: {shifted}"
                            );
                        }
                        for num2 in [0, 1, 5, 10, 20] {
                            for removed2 in [0, 1, 4, 10] {
                                let (s2, m2) =
                                    gen_set(num2, removed2, min_val, num2 + removed2 + val_range);

                                let subset1 = subset(&m1, &m2);
                                assert_eq!(subset1, s1.subset_of(&s2), "SubsetOf: {s1}, {s2}");
                                let subset2 = subset(&m2, &m1);
                                assert_eq!(subset2, s2.subset_of(&s1), "SubsetOf: {s2}, {s1}");
                                let eq = subset1 && subset2;
                                assert!(
                                    eq == s1.equals(&s2) && eq == s2.equals(&s1),
                                    "Equals: {s1}, {s2}"
                                );

                                // Test union.
                                let mut u = s1.copy();
                                u.union_with(&s2);
                                assert!(
                                    u.equals(&s1.union(&s2)),
                                    "UnionWith vs Union on {s1} {s2}"
                                );
                                // Verify all elements from m1 and m2 are in u.
                                for m in [&m1, &m2] {
                                    for &x in m.keys() {
                                        assert!(u.has(x), "union {s1} {s2} = {u}");
                                    }
                                }
                                // Verify all elements from u are in m2 or m1.
                                let (mut x, mut ok) = u.next(min_val);
                                while ok {
                                    assert!(get(&m1, x) || get(&m2, x), "union {s1} {s2} = {u}");
                                    (x, ok) = u.next(x + 1);
                                }

                                // Test intersection.
                                let mut u = s1.copy();
                                u.intersection_with(&s2);
                                assert!(
                                    s1.intersects(&s2) == !u.is_empty()
                                        && s2.intersects(&s1) == !u.is_empty(),
                                    "IntersectionWith vs Intersects on {s1} {s2}"
                                );
                                assert!(
                                    u.equals(&s1.intersection(&s2)),
                                    "IntersectionWith vs Intersection on {s1} {s2}"
                                );
                                // Verify all elements from m1 and m2 are in u.
                                for &x in m1.keys() {
                                    assert!(
                                        !get(&m2, x) || u.has(x),
                                        "intersection {s1} {s2} = {u} x={x}"
                                    );
                                }
                                // Verify all elements from u are in m2 and m1.
                                let (mut x, mut ok) = u.next(min_val);
                                while ok {
                                    assert!(
                                        get(&m1, x) && get(&m2, x),
                                        "intersection {s1} {s2} = {u}"
                                    );
                                    (x, ok) = u.next(x + 1);
                                }

                                // Test difference.
                                let mut u = s1.copy();
                                u.difference_with(&s2);
                                assert!(
                                    u.equals(&s1.difference(&s2)),
                                    "DifferenceWith vs Difference on {s1} {s2}"
                                );
                                // Verify all elements in m1 but not in m2 are in u.
                                for &x in m1.keys() {
                                    assert!(
                                        get(&m2, x) || u.has(x),
                                        "difference {s1} \\ {s2} = {u} x={x}"
                                    );
                                }
                                // Verify all elements from u are in m1.
                                let (mut x, mut ok) = u.next(min_val);
                                while ok {
                                    assert!(get(&m1, x), "difference {s1} \\ {s2} = {u}");
                                    (x, ok) = u.next(x + 1);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn add_range_all_subintervals() {
        let assert_set = |set: &FastIntSet, from: isize, to: isize| {
            // Iterate through the set and ensure that the values
            // it contain are the values from 'from' to 'to' (inclusively).
            let mut expected = from;
            set.for_each(|actual| {
                assert!(
                    actual <= to,
                    "expected last value in FastIntSet to be {to}, got {actual}"
                );
                assert_eq!(expected, actual, "expected next value in FastIntSet");
                expected += 1;
            });
            // Go's helper does not check the count; it holds anyway.
            assert_eq!(expected, to + 1);
        };

        let maxv = smallCutOff + 20;
        // Test all O(n^2) sub-intervals of [from,to] in the interval
        // [-5, smallCutoff + 20].
        for from in -5..=maxv {
            for to in from..=maxv {
                let mut set = FastIntSet::default();
                set.add_range(from, to);
                assert_set(&set, from, to);
            }
        }
    }

    #[test]
    #[should_panic(expected = "invalid range when adding range to FastIntSet")]
    fn add_range_rejects_reversed_interval() {
        FastIntSet::default().add_range(3, 2);
    }

    #[test]
    fn string_format() {
        let cases: &[(&[isize], &str)] = &[
            (&[], "()"),
            (&[-5, -3, -2, -1, 0, 1, 2, 3, 4, 5], "(-5,-3,-2,-1,0-5)"),
            (&[0, 1, 3, 4, 5], "(0,1,3-5)"),
            // Beyond Go's cases: pairs, singletons and the large part.
            (&[2, 3, 7, 63, 64, 65, 200], "(2,3,7,63-65,200)"),
            (&[-1, 1000], "(-1,1000)"),
        ];
        for (vals, exp) in cases {
            let s = new_fast_int_set(vals);
            assert_eq!(s.string(), *exp);
            assert_eq!(s.to_string(), *exp);
        }
    }

    #[test]
    fn small_helpers() {
        assert!(new_fast_int_set(&[0]).only1_zero());
        assert!(!new_fast_int_set(&[1]).only1_zero());
        assert!(!new_fast_int_set(&[0, 1]).only1_zero());
        assert!(!FastIntSet::default().only1_zero());

        assert_eq!(
            new_fast_int_set(&[0, 3]).get_small_uint64().unwrap(),
            0b1001
        );
        let err = new_fast_int_set(&[64]).get_small_uint64().unwrap_err();
        assert_eq!(
            err.error(),
            b"set contains large values, cannot get small uint64"
        );
        // Removing the large value keeps the large part, as in Go.
        let mut s = new_fast_int_set(&[1, 64]);
        s.remove(64);
        assert!(s.get_small_uint64().is_err());
        assert!(s.equals(&new_fast_int_set(&[1])));
        assert!(s.subset_of(&new_fast_int_set(&[1, 2])));
        assert!(!new_fast_int_set(&[1, -1]).subset_of(&new_fast_int_set(&[1, 2])));
    }

    #[test]
    fn shift_edges() {
        // Fast paths, including shifts by 64 of an empty bitmap (0 in Go).
        assert_eq!(new_fast_int_set(&[0, 1]).shift(62).string(), "(62,63)");
        assert_eq!(new_fast_int_set(&[0, 1]).shift(63).string(), "(63,64)");
        assert_eq!(new_fast_int_set(&[5]).shift(-5).string(), "(0)");
        assert_eq!(new_fast_int_set(&[5]).shift(-6).string(), "(-1)");
        assert!(FastIntSet::default().shift(64).is_empty());
        assert!(FastIntSet::default().shift(-64).is_empty());
        assert!(FastIntSet::default().shift(65).is_empty());
        assert_eq!(new_fast_int_set(&[3]).shift(0).string(), "(3)");
        assert_eq!(new_fast_int_set(&[-3, 70]).shift(3).string(), "(0,73)");
    }

    #[test]
    fn copy_from_small_into_large_keeps_empty_large_part() {
        // Go: CopyFrom of a set without a large part into one with a large part clears the
        // large part but keeps it, so Len and ForEach read the empty large part while Has
        // still reads the bitmap. Kept as in Go v8.5.8.
        let mut s = new_fast_int_set(&[100]);
        let target = new_fast_int_set(&[1, 2]);
        s.copy_from(&target);
        assert!(s.has(1) && s.has(2));
        assert_eq!(s.len(), 0);
        assert!(s.sorted_array().is_empty());
        assert_eq!(s.string(), "()");
        assert!(s.equals(&target));
        assert!(!s.is_empty());
    }

    fn reference_string(r: &BTreeSet<isize>) -> String {
        let s = new_fast_int_set(&r.iter().copied().collect::<Vec<_>>());
        s.string()
    }

    fn check_against_reference(s: &FastIntSet, r: &BTreeSet<isize>) {
        let expected: Vec<isize> = r.iter().copied().collect();
        assert_eq!(s.len(), r.len() as isize);
        assert_eq!(s.is_empty(), r.is_empty());
        assert_eq!(s.sorted_array(), expected);
        let mut seen = Vec::new();
        s.for_each(|i| seen.push(i));
        assert_eq!(seen, expected);
        for v in -12..=202 {
            assert_eq!(s.has(v), r.contains(&v), "has({v}) on {s}");
        }
        // Next only seeks non-negative values.
        let mut via_next = Vec::new();
        let (mut i, mut ok) = s.next(MinInt);
        while ok {
            via_next.push(i);
            (i, ok) = s.next(i + 1);
        }
        let non_neg: Vec<isize> = expected.iter().copied().filter(|&v| v >= 0).collect();
        assert_eq!(via_next, non_neg);
        assert_eq!(s.string(), reference_string(r));
        assert_eq!(s.only1_zero(), expected == [0]);
    }

    #[test]
    fn random_operations_against_btreeset() {
        let mut rng = TestRng(0x1234_5678_9ABC_DEF0);
        let rand_val = |rng: &mut TestRng| rng.intn(211) - 10; // -10..=200
        let rand_set = |rng: &mut TestRng| {
            let mut s = FastIntSet::default();
            let mut r = BTreeSet::new();
            // Mostly small sets, sometimes with a large part.
            let wide = rng.intn(2) == 0;
            for _ in 0..rng.intn(12) {
                let v = if wide { rand_val(rng) } else { rng.intn(64) };
                s.insert(v);
                r.insert(v);
            }
            if rng.intn(4) == 0 && !r.contains(&150) {
                // Leave a large part holding only small values.
                s.insert(150);
                s.remove(150);
            }
            (s, r)
        };

        for _ in 0..300 {
            let (mut s, mut r) = rand_set(&mut rng);
            for _ in 0..60 {
                let (o, ro) = rand_set(&mut rng);
                // The relations hold whatever the representation.
                assert_eq!(s.equals(&o), r == ro, "{s} equals {o}");
                assert_eq!(o.equals(&s), r == ro, "{o} equals {s}");
                assert_eq!(s.subset_of(&o), r.is_subset(&ro), "{s} subset of {o}");
                assert_eq!(o.subset_of(&s), ro.is_subset(&r), "{o} subset of {s}");
                assert_eq!(s.intersects(&o), !r.is_disjoint(&ro), "{s} intersects {o}");
                let union: BTreeSet<isize> = r.union(&ro).copied().collect();
                let inter: BTreeSet<isize> = r.intersection(&ro).copied().collect();
                let diff: BTreeSet<isize> = r.difference(&ro).copied().collect();
                check_against_reference(&s.union(&o), &union);
                check_against_reference(&s.intersection(&o), &inter);
                check_against_reference(&s.difference(&o), &diff);

                match rng.intn(10) {
                    0..=2 => {
                        let v = rand_val(&mut rng);
                        s.insert(v);
                        r.insert(v);
                    }
                    3 | 4 => {
                        let v = rand_val(&mut rng);
                        s.remove(v);
                        r.remove(&v);
                    }
                    5 => {
                        s.union_with(&o);
                        r = union;
                    }
                    6 => {
                        s.intersection_with(&o);
                        r = inter;
                    }
                    7 => {
                        s.difference_with(&o);
                        r = diff;
                    }
                    8 => {
                        let from = rand_val(&mut rng);
                        let to = (from + rng.intn(70)).min(200);
                        s.add_range(from, to);
                        r.extend(from..=to);
                    }
                    _ => {
                        let delta = rng.intn(41) - 20;
                        let shifted = s.shift(delta);
                        let rs: BTreeSet<isize> = r.iter().map(|v| v + delta).collect();
                        check_against_reference(&shifted, &rs);
                        // Copy into a fresh set (see the CopyFrom test for the Go quirk
                        // of copying into a set that has a large part).
                        let mut c = FastIntSet::default();
                        c.copy_from(&shifted);
                        check_against_reference(&c, &rs);
                        if rng.intn(8) == 0 {
                            s.clear();
                            r.clear();
                        }
                    }
                }
                check_against_reference(&s, &r);
                check_against_reference(&s.copy(), &r);
            }
        }
    }
}
