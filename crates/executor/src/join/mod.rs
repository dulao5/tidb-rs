//! Go's `pkg/executor/join`: hash join v1 and its joiners (block D12.6, task VSJ-04; spec
//! `specs/D12.6-hash-join/spec.md`), and the index joins (block D12.7, task VSJ-05b; spec
//! `specs/D12.7-index-join-exec/spec.md`). Hash join v2, the null-aware anti joins, Apply and the
//! spill are not ported (spec §2.1).

pub mod concurrent_map;
pub mod hash_join_base;
pub mod hash_join_v1;
pub mod hash_join_v1_core;
pub mod hash_table_v1;
pub mod index_lookup_hash_join;
pub mod index_lookup_hash_join_core;
pub mod index_lookup_join;
pub mod index_lookup_join_core;
pub mod joiner;

#[cfg(test)]
mod index_join_tests;
#[cfg(test)]
mod tests;
