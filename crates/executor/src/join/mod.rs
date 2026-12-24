//! Go's `pkg/executor/join` and `pkg/executor/parallel_apply.go`: hash join v1 and its
//! joiners (block D12.6, task VSJ-04; spec `specs/D12.6-hash-join/spec.md`), the index
//! joins (block D12.7, task VSJ-05b; spec `specs/D12.7-index-join-exec/spec.md`), the merge
//! join (block D12.8, task VSJ-11; spec `specs/D12.8-merge-join/spec.md`), and the serial
//! and parallel Apply executors (block D12.6 / D12.10; spec `specs/D12.10-apply/spec.md`).
//! Hash join v2 (spec `specs/D12.6-hash-join/v2-spec.md`) is ported in slices: S1 provides
//! `tagged_ptr`, `join_table_meta`, `join_row_table`, `row_table_builder`, `hash_table_v2`,
//! and `hash_join_v2_core`; S2 adds `base_join_probe`, `inner_join_probe`, and
//! `outer_join_probe`; S3 adds `hash_join_v2`; S4 adds `hash_join_spill` and
//! `hash_join_spill_helper`; S5 adds probe-side spill and multi-round restore.

pub mod apply_join;
pub mod apply_join_core;
pub mod base_join_probe;
pub mod concurrent_map;
pub mod hash_join_base;
pub mod hash_join_spill;
pub mod hash_join_spill_helper;
pub mod hash_join_v1;
pub mod hash_join_v1_core;
pub mod hash_join_v2;
pub mod hash_join_v2_core;
pub mod hash_table_v1;
pub mod hash_table_v2;
pub mod index_lookup_hash_join;
pub mod index_lookup_hash_join_core;
pub mod index_lookup_join;
pub mod index_lookup_join_core;
pub mod index_lookup_merge_join;
pub mod inner_join_probe;
pub mod join_row_table;
pub mod join_table_meta;
pub mod joiner;
pub mod merge_join;
pub mod merge_join_core;
pub mod outer_join_probe;
pub mod parallel_apply;
pub mod row_table_builder;
pub mod tagged_ptr;

#[cfg(test)]
mod apply_join_tests;
#[cfg(test)]
mod hash_join_v2_s1_tests;
#[cfg(test)]
mod hash_join_v2_s2_tests;
#[cfg(test)]
mod hash_join_v2_s3_tests;
#[cfg(test)]
mod hash_join_v2_s4_tests;
#[cfg(test)]
mod hash_join_v2_s5_tests;
#[cfg(test)]
mod index_join_tests;
#[cfg(test)]
mod merge_join_tests;
#[cfg(test)]
mod tests;
