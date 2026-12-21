//! Copy-on-write column-info list (`ColInfos`) avoiding cross-core `Arc<ColumnInfo>`
//! refcount contention on wide tables (`rs-native-opt`).
//!
//! When a query reads all columns of a `TableInfo` (e.g., `SELECT *` on a 147-column
//! table), `ColInfos::Table(Arc<TableInfo>)` borrows `TableInfo.columns` directly without
//! cloning any per-column `Arc<ColumnInfo>`. Cloning `ColInfos` across `DataSource`,
//! `PhysicalTableScan`, `PhysicalIndexScan`, and executor builders touches zero per-column
//! refcounts. Mutations (column pruning, extra handle columns, virtual column expansion)
//! copy-on-write into `ColInfos::Owned(Arc<Vec<Arc<ColumnInfo>>>)`, which still clones in
//! O(1) via a single per-query `Arc`.

use std::ops::{Deref, Index};
use std::slice::SliceIndex;
use std::sync::Arc;

use crate::{ColumnInfo, TableInfo};

/// Copy-on-write list of `Arc<ColumnInfo>` with zero per-column `Arc` cloning when
/// borrowing a `TableInfo`'s full column slice (`rs-native-opt`).
// glue: copy-on-write ColumnInfo slice avoiding cross-core Arc<ColumnInfo> contention (rs-native-opt)
#[derive(Debug, Default)]
pub enum ColInfos {
    /// Empty column list (zero allocation).
    #[default]
    Empty,
    /// Borrows `table.columns` directly via the existing `Arc<TableInfo>`.
    Table(Arc<TableInfo>),
    /// Owned/modified column list (O(1) single-`Arc` clone).
    Owned(Arc<Vec<Arc<ColumnInfo>>>),
}

impl Clone for ColInfos {
    #[inline]
    fn clone(&self) -> Self {
        match self {
            Self::Empty => Self::Empty,
            Self::Table(t) => Self::Table(Arc::clone(t)),
            Self::Owned(v) => Self::Owned(Arc::clone(v)),
        }
    }
}

impl ColInfos {
    /// Creates an empty `ColInfos` without allocating.
    #[inline]
    pub const fn new() -> Self {
        Self::Empty
    }

    /// Creates a `ColInfos` borrowing `table.columns` directly with zero per-column `Arc` clones.
    #[inline]
    pub fn from_table(table: Arc<TableInfo>) -> Self {
        if table.columns.as_deref().is_none_or(<[_]>::is_empty) {
            Self::Empty
        } else {
            Self::Table(table)
        }
    }

    /// Creates a `ColInfos` with pre-allocated capacity.
    #[inline]
    pub fn with_capacity(cap: usize) -> Self {
        if cap == 0 {
            Self::Empty
        } else {
            Self::Owned(Arc::new(Vec::with_capacity(cap)))
        }
    }

    /// Returns the column slice.
    #[inline]
    pub fn as_slice(&self) -> &[Arc<ColumnInfo>] {
        match self {
            Self::Empty => &[],
            Self::Table(t) => t.columns.as_deref().unwrap_or(&[]),
            Self::Owned(v) => v.as_slice(),
        }
    }

    /// Returns the effective backing capacity (matches `len()` when borrowing `TableInfo`).
    #[inline]
    pub fn capacity(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Table(t) => t.columns.as_deref().map_or(0, <[_]>::len),
            Self::Owned(v) => v.capacity(),
        }
    }

    /// Materializes a mutable owned `Vec<Arc<ColumnInfo>>` on demand (copy-on-write).
    #[inline]
    pub fn make_mut(&mut self) -> &mut Vec<Arc<ColumnInfo>> {
        match self {
            Self::Empty => {
                *self = Self::Owned(Arc::new(Vec::new()));
            }
            Self::Table(t) => {
                let cols = t
                    .columns
                    .as_deref()
                    .map_or_else(Vec::new, |s| s.iter().map(Arc::clone).collect());
                *self = Self::Owned(Arc::new(cols));
            }
            Self::Owned(_) => {}
        }
        match self {
            Self::Owned(v) => Arc::make_mut(v),
            _ => unreachable!(),
        }
    }

    /// Appends a column info, copying on write if currently shared or table-borrowed.
    #[inline]
    pub fn push(&mut self, col: Arc<ColumnInfo>) {
        self.make_mut().push(col);
    }

    /// Removes and returns the column info at `index`.
    #[inline]
    pub fn remove(&mut self, index: usize) -> Arc<ColumnInfo> {
        self.make_mut().remove(index)
    }

    /// Clears the list without allocating.
    #[inline]
    pub fn clear(&mut self) {
        *self = Self::Empty;
    }

    /// Converts into an owned `Vec<Arc<ColumnInfo>>`.
    #[inline]
    pub fn into_vec(self) -> Vec<Arc<ColumnInfo>> {
        match self {
            Self::Empty => Vec::new(),
            Self::Table(t) => t
                .columns
                .as_deref()
                .map_or_else(Vec::new, |s| s.iter().map(Arc::clone).collect()),
            Self::Owned(v) => Arc::unwrap_or_clone(v),
        }
    }
}

impl Deref for ColInfos {
    type Target = [Arc<ColumnInfo>];

    #[inline]
    fn deref(&self) -> &[Arc<ColumnInfo>] {
        self.as_slice()
    }
}

impl AsRef<[Arc<ColumnInfo>]> for ColInfos {
    #[inline]
    fn as_ref(&self) -> &[Arc<ColumnInfo>] {
        self.as_slice()
    }
}

impl<I: SliceIndex<[Arc<ColumnInfo>]>> Index<I> for ColInfos {
    type Output = I::Output;

    #[inline]
    fn index(&self, index: I) -> &Self::Output {
        &self.as_slice()[index]
    }
}

impl From<Vec<Arc<ColumnInfo>>> for ColInfos {
    #[inline]
    fn from(v: Vec<Arc<ColumnInfo>>) -> Self {
        if v.is_empty() {
            Self::Empty
        } else {
            Self::Owned(Arc::new(v))
        }
    }
}

impl FromIterator<Arc<ColumnInfo>> for ColInfos {
    #[inline]
    fn from_iter<I: IntoIterator<Item = Arc<ColumnInfo>>>(iter: I) -> Self {
        Self::from(iter.into_iter().collect::<Vec<_>>())
    }
}

impl<'a> IntoIterator for &'a ColInfos {
    type Item = &'a Arc<ColumnInfo>;
    type IntoIter = std::slice::Iter<'a, Arc<ColumnInfo>>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.as_slice().iter()
    }
}

impl IntoIterator for ColInfos {
    type Item = Arc<ColumnInfo>;
    type IntoIter = std::vec::IntoIter<Arc<ColumnInfo>>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.into_vec().into_iter()
    }
}

impl PartialEq for ColInfos {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for ColInfos {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn col_infos_borrows_table_without_bumping_column_arcs() {
        let c1 = Arc::new(ColumnInfo {
            id: 1,
            ..Default::default()
        });
        let c2 = Arc::new(ColumnInfo {
            id: 2,
            ..Default::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 10,
            columns: Some(vec![Arc::clone(&c1), Arc::clone(&c2)]),
            ..Default::default()
        });
        let base_count = Arc::strong_count(&c1);
        let cols1 = ColInfos::from_table(Arc::clone(&tbl));
        let cols2 = cols1.clone();
        let cols3 = cols2.clone();
        assert_eq!(cols3.len(), 2);
        assert_eq!(cols3[0].id, 1);
        assert_eq!(cols3[1].id, 2);
        // Zero per-column Arc::clone calls when borrowing TableInfo.
        assert_eq!(Arc::strong_count(&c1), base_count);

        // Mutation copies on write without affecting other clones.
        let mut mutated = cols2.clone();
        mutated.remove(0);
        assert_eq!(mutated.len(), 1);
        assert_eq!(mutated[0].id, 2);
        assert_eq!(cols1.len(), 2);
    }
}
