//! Copy-on-write vector (`CowVec<T>`) backed by `Option<Arc<Vec<T>>>` (`rs-native-opt`).
//!
//! Eliminates per-element `Arc` refcount storms (`__aarch64_ldadd8`) and repeated heap
//! allocations when wide-table column/name slices (`tbl_cols`, `PhysPlanPartInfo`, etc.)
//! are cloned across physical plan candidates and tasks without being mutated.

use std::ops::{Deref, DerefMut, Index, IndexMut};
use std::slice::SliceIndex;
use std::sync::Arc;

/// Copy-on-write vector with O(1) `Clone` and zero heap allocation when empty (`rs-native-opt`).
// glue: copy-on-write Arc<Vec<T>> container avoiding wide-table per-element Arc cloning (rs-native-opt)
#[derive(Debug)]
pub struct CowVec<T>(Option<Arc<Vec<T>>>);

impl<T> Default for CowVec<T> {
    #[inline]
    fn default() -> Self {
        Self(None)
    }
}

impl<T> Clone for CowVec<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self(self.0.as_ref().map(Arc::clone))
    }
}

impl<T> CowVec<T> {
    /// Creates an empty `CowVec` without allocating.
    #[inline]
    pub const fn new() -> Self {
        Self(None)
    }

    /// Creates an empty `CowVec` with pre-allocated capacity.
    #[inline]
    pub fn with_capacity(cap: usize) -> Self {
        if cap == 0 {
            Self(None)
        } else {
            Self(Some(Arc::new(Vec::with_capacity(cap))))
        }
    }

    /// Returns the underlying slice.
    #[inline]
    pub fn as_slice(&self) -> &[T] {
        self.0.as_deref().map_or(&[], Vec::as_slice)
    }

    /// Returns the allocated capacity of the inner `Vec`, or `0` when empty.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.0.as_deref().map_or(0, Vec::capacity)
    }

    /// Clears the vector without cloning if shared (simply drops the shared handle).
    #[inline]
    pub fn clear(&mut self) {
        self.0 = None;
    }

    /// Returns `true` if two `CowVec`s share the same backing allocation (or are both empty).
    #[inline]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl<T: Clone> CowVec<T> {
    /// Returns a mutable reference to the inner `Vec`, cloning it only if shared.
    #[inline]
    pub fn make_mut(&mut self) -> &mut Vec<T> {
        let arc = self.0.get_or_insert_with(|| Arc::new(Vec::new()));
        Arc::make_mut(arc)
    }

    /// Returns a mutable slice, cloning the backing buffer only if shared.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [T] {
        if self.is_empty() {
            &mut []
        } else {
            self.make_mut().as_mut_slice()
        }
    }

    /// Appends an element to the back of the vector.
    #[inline]
    pub fn push(&mut self, value: T) {
        self.make_mut().push(value);
    }

    /// Removes and returns the last element, or `None` if empty.
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        if self.is_empty() {
            None
        } else {
            self.make_mut().pop()
        }
    }

    /// Inserts an element at `index`, shifting all elements after it to the right.
    #[inline]
    pub fn insert(&mut self, index: usize, element: T) {
        self.make_mut().insert(index, element);
    }

    /// Swaps two elements in the vector.
    #[inline]
    pub fn swap(&mut self, a: usize, b: usize) {
        if a != b {
            self.make_mut().swap(a, b);
        }
    }

    /// Reserves capacity for at least `additional` more elements.
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        if additional > 0 {
            self.make_mut().reserve(additional);
        }
    }

    /// Resizes the vector in-place so that `len` is equal to `new_len`.
    #[inline]
    pub fn resize(&mut self, new_len: usize, value: T) {
        if new_len == 0 {
            self.0 = None;
        } else {
            self.make_mut().resize(new_len, value);
        }
    }

    /// Resizes the vector in-place using a closure to generate new elements.
    #[inline]
    pub fn resize_with<F: FnMut() -> T>(&mut self, new_len: usize, f: F) {
        if new_len == 0 {
            self.0 = None;
        } else {
            self.make_mut().resize_with(new_len, f);
        }
    }

    /// Retains only the elements specified by the predicate.
    #[inline]
    pub fn retain<F: FnMut(&T) -> bool>(&mut self, f: F) {
        if !self.is_empty() {
            self.make_mut().retain(f);
        }
    }

    /// Clones and appends all elements in a slice to the vector.
    #[inline]
    pub fn extend_from_slice(&mut self, other: &[T]) {
        if !other.is_empty() {
            self.make_mut().extend_from_slice(other);
        }
    }

    /// Extends the vector with elements from an iterator.
    #[inline]
    pub fn extend_from_iter<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        self.make_mut().extend(iter);
    }

    /// Moves all elements of `other` into `self`, leaving `other` empty.
    #[inline]
    pub fn append(&mut self, other: &mut Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            self.0 = other.0.take();
            return;
        }
        let mut taken = other.0.take().unwrap();
        match Arc::try_unwrap(taken) {
            Ok(mut v) => self.make_mut().append(&mut v),
            Err(arc) => {
                self.make_mut().extend(arc.iter().cloned());
                taken = arc;
                drop(taken);
            }
        }
    }

    /// Removes consecutive repeated elements according to `same_bucket`.
    #[inline]
    pub fn dedup_by<F: FnMut(&mut T, &mut T) -> bool>(&mut self, same_bucket: F) {
        if self.len() > 1 {
            self.make_mut().dedup_by(same_bucket);
        }
    }

    /// Sorts the vector with a comparator function.
    #[inline]
    pub fn sort_by<F: FnMut(&T, &T) -> std::cmp::Ordering>(&mut self, compare: F) {
        if self.len() > 1 {
            self.make_mut().sort_by(compare);
        }
    }

    /// Splits the vector into two at the given index.
    #[inline]
    pub fn split_off(&mut self, at: usize) -> Self {
        if at == self.len() {
            Self::new()
        } else {
            Self::from(self.make_mut().split_off(at))
        }
    }

    /// Removes the specified range from the vector in bulk, returning removed elements.
    #[inline]
    pub fn drain<R: std::ops::RangeBounds<usize>>(&mut self, range: R) -> std::vec::Drain<'_, T> {
        self.make_mut().drain(range)
    }

    /// Returns a mutable iterator over the elements, cloning only if shared.
    #[inline]
    pub fn iter_mut(&mut self) -> std::slice::IterMut<'_, T> {
        if self.is_empty() {
            [].iter_mut()
        } else {
            self.make_mut().iter_mut()
        }
    }

    /// Truncates the vector to `len` elements.
    #[inline]
    pub fn truncate(&mut self, len: usize) {
        if len == 0 {
            self.0 = None;
        } else if len < self.len() {
            self.make_mut().truncate(len);
        }
    }

    /// Removes and returns the element at `index`.
    #[inline]
    pub fn remove(&mut self, index: usize) -> T {
        self.make_mut().remove(index)
    }

    /// Converts into an owned `Vec<T>`, unwrapping the `Arc` without cloning when uniquely held.
    #[inline]
    pub fn into_vec(self) -> Vec<T> {
        match self.0 {
            None => Vec::new(),
            Some(arc) => Arc::unwrap_or_clone(arc),
        }
    }
}

impl<T: Clone> Extend<T> for CowVec<T> {
    #[inline]
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        let mut iter = iter.into_iter();
        if let Some(first) = iter.next() {
            let v = self.make_mut();
            v.push(first);
            v.extend(iter);
        }
    }
}

impl<T: Clone> From<&[T]> for CowVec<T> {
    #[inline]
    fn from(s: &[T]) -> Self {
        if s.is_empty() {
            Self(None)
        } else {
            Self(Some(Arc::new(s.to_vec())))
        }
    }
}

impl<T, const N: usize> From<[T; N]> for CowVec<T> {
    #[inline]
    fn from(arr: [T; N]) -> Self {
        if N == 0 {
            Self(None)
        } else {
            Self(Some(Arc::new(Vec::from(arr))))
        }
    }
}

impl<T> Deref for CowVec<T> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &[T] {
        self.as_slice()
    }
}

impl<T: Clone> DerefMut for CowVec<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut [T] {
        self.as_mut_slice()
    }
}

impl<T> AsRef<[T]> for CowVec<T> {
    #[inline]
    fn as_ref(&self) -> &[T] {
        self.as_slice()
    }
}

impl<T, I: SliceIndex<[T]>> Index<I> for CowVec<T> {
    type Output = I::Output;

    #[inline]
    fn index(&self, index: I) -> &Self::Output {
        &self.as_slice()[index]
    }
}

impl<T: Clone, I: SliceIndex<[T]>> IndexMut<I> for CowVec<T> {
    #[inline]
    fn index_mut(&mut self, index: I) -> &mut Self::Output {
        &mut self.make_mut()[index]
    }
}

impl<T> From<Vec<T>> for CowVec<T> {
    #[inline]
    fn from(v: Vec<T>) -> Self {
        if v.is_empty() {
            Self(None)
        } else {
            Self(Some(Arc::new(v)))
        }
    }
}

impl<T> FromIterator<T> for CowVec<T> {
    #[inline]
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::from(iter.into_iter().collect::<Vec<T>>())
    }
}

impl<'a, T> IntoIterator for &'a CowVec<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

impl<'a, T: Clone> IntoIterator for &'a mut CowVec<T> {
    type Item = &'a mut T;
    type IntoIter = std::slice::IterMut<'a, T>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.make_mut().iter_mut()
    }
}

impl<T: Clone> IntoIterator for CowVec<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.into_vec().into_iter()
    }
}

impl<T: PartialEq> PartialEq for CowVec<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<T: Eq> Eq for CowVec<T> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cow_vec_shares_storage_until_mutated() {
        let a = CowVec::from(vec![Arc::new(1i64), Arc::new(2), Arc::new(3)]);
        let b = a.clone();
        // Cloning CowVec does not bump element Arc strong counts.
        assert_eq!(Arc::strong_count(&a[0]), 1);
        assert_eq!(a.as_slice(), b.as_slice());

        let mut c = b.clone();
        c.push(Arc::new(4));
        assert_eq!(a.len(), 3);
        assert_eq!(b.len(), 3);
        assert_eq!(c.len(), 4);
        assert_eq!(*c[3], 4);
    }

    #[test]
    fn cow_vec_empty_does_not_allocate() {
        let empty: CowVec<Arc<i64>> = CowVec::new();
        assert!(empty.is_empty());
        assert_eq!(empty.capacity(), 0);
        let from_empty = CowVec::<Arc<i64>>::from(Vec::new());
        assert_eq!(from_empty.capacity(), 0);
    }

    #[test]
    fn cow_vec_mutation_helpers_copy_on_write() {
        let base = CowVec::from(vec![10, 20, 30, 40]);
        let shared = base.clone();
        assert!(base.ptr_eq(&shared));

        // DerefMut / swap / insert / pop / retain / split_off / append / resize_with
        let mut m = shared.clone();
        m[0] = 11;
        assert!(!base.ptr_eq(&m));
        assert_eq!(base.as_slice(), &[10, 20, 30, 40]);
        assert_eq!(m.as_slice(), &[11, 20, 30, 40]);

        m.swap(0, 1);
        assert_eq!(m.as_slice(), &[20, 11, 30, 40]);
        m.insert(1, 99);
        assert_eq!(m.pop(), Some(40));
        m.retain(|&v| v != 11);
        assert_eq!(m.as_slice(), &[20, 99, 30]);

        let tail = m.split_off(2);
        assert_eq!(m.as_slice(), &[20, 99]);
        assert_eq!(tail.as_slice(), &[30]);

        let mut ext = CowVec::from([1, 2]);
        ext.extend_from_slice(&[3, 4]);
        ext.extend([5]);
        let mut other = CowVec::from([6, 7]);
        ext.append(&mut other);
        assert!(other.is_empty());
        ext.resize_with(9, || 8);
        assert_eq!(ext.as_slice(), &[1, 2, 3, 4, 5, 6, 7, 8, 8]);
    }
}
