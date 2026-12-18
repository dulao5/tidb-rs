//! The sort and top-n executors (D12.5, the sort executors: part VS1-36, the in-memory
//! paths, and the parallel sort part), Go's `pkg/executor/sortexec`.
//!
//! - [`sort`]: `SortExec` (sort.go): the parallel path (the one Go's `Open` always takes,
//!   sort.go:170) and the unparallel path of Go's tests, both in memory.
//! - [`parallel_sort_worker`]: the workers of the parallel sort.
//! - [`multi_way_merge`]: the k-way merge of sorted row sources.
//! - [`parallel_sort_spill_helper`]: the spill state of the parallel sort.
//! - [`sort_partition`]: `sortPartition`, the rows of one partition, sorted in memory.
//! - [`topn`] / [`topn_chunk_heap`]: `TopNExec` and its row heap.
//! - [`sort_util`]: shared helpers and the cursor over spilled chunks.
//! - [`sort_spill`] / [`topn_spill`]: spill actions for `SortExec` (active via D01.10 SP5a) and
//!   `TopNExec` (wired in D01.10 SP5b).
//! - [`heap`]: Go's `container/heap`.

pub mod heap;
pub mod multi_way_merge;
pub mod parallel_sort_spill_helper;
pub mod parallel_sort_worker;
pub mod sort;
pub mod sort_partition;
pub mod sort_spill;
pub mod sort_util;
pub mod topn;
pub mod topn_chunk_heap;
pub mod topn_spill;

pub use sort::{SortExec, SortKeys};
pub use topn::TopNExec;

#[cfg(test)]
mod spill_tests;
#[cfg(test)]
mod tests;
