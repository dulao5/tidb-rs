//! Copy-on-write vector (`CowVec<T>`) backed by `Option<Arc<Vec<T>>>` (`rs-native-opt`).
//!
//! Eliminates per-element `Arc` refcount storms (`__aarch64_ldadd8`) and repeated heap
//! allocations when wide-table column/name slices (`tbl_cols`, `PhysPlanPartInfo`, etc.)
//! are cloned across physical plan candidates and tasks without being mutated.

use std::ops::{Deref, Index, IndexMut};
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
}

impl<T: Clone> CowVec<T> {
    /// Returns a mutable reference to the inner `Vec`, cloning it only if shared.
    #[inline]
    pub fn make_mut(&mut self) -> &mut Vec<T> {
        let arc = self.0.get_or_insert_with(|| Arc::new(Vec::new()));
        Arc::make_mut(arc)
    }

    /// Appends an element to the back of the vector.
    #[inline]
    pub fn push(&mut self, value: T) {
        self.make_mut().push(value);
    }

    /// Extends the vector with elements from an iterator.
    #[inline]
    pub fn extend_from_iter<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        self.make_mut().extend(iter);
    }

    /// Returns a mutable iterator over the elements, cloning only if shared.
    #[inline]
    pub fn iter_mut(&mut self) -> std::slice::IterMut<'_, T> {
        self.make_mut().iter_mut()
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

impl<T> Deref for CowVec<T> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &[T] {
        self.as_slice()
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
}
