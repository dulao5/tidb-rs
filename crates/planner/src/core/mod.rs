//! Go package `pkg/planner/core`: the plan builder, the optimizer driver and the physical
//! plan helpers, ported file by file with the VS1 work items.

pub mod access_object;
#[cfg(test)]
mod apply_max_one_row_tests;
pub mod collect_column_stats_usage;
pub mod common_plans;
pub mod constraint;
pub mod core_init;
pub mod cost;
pub mod debugtrace;
pub mod encode;
pub mod exhaust_physical_plans;
pub mod explain;
pub mod expression_codec_fn;
pub mod expression_rewriter;
pub mod find_best_task;
pub mod flat_plan;
pub mod hint_utils;
pub mod index_join_path;
#[cfg(test)]
mod index_join_tests;
pub mod indexmerge_path;
pub mod indexmerge_unfinished_path;
pub mod initialize;
pub mod joinorder;
pub mod logical_plan_builder;
pub mod memtable_infoschema_extractor;
pub mod memtable_predicate_extractor;
pub mod metrics;
pub mod optimizer;
pub mod partidx;
pub mod partition_prune;
pub mod pb_to_plan;
#[cfg(test)]
mod physical_join_tests;
pub mod physical_plans;
#[cfg(test)]
mod physical_plans_tests;
pub mod plan;
pub mod plan_cache;
pub mod plan_cache_heap_size;
pub mod plan_cache_instance;
#[cfg(test)]
mod plan_cache_instance_tests;
pub mod plan_cache_rebuild;
#[cfg(test)]
mod plan_cache_tests;
pub mod plan_cache_utils;
pub mod plan_cacheable_checker;
pub mod plan_clone_utils;
pub mod plan_cost_ver1;
pub mod plan_cost_ver2;
pub mod plan_to_pb;
pub mod planbuilder;
pub mod point_get_plan;
pub mod preprocess;
#[cfg(test)]
mod preprocess_stale_read_tests;
pub mod property_cols_prune;
pub mod recheck_cte;
pub mod resolve;
pub mod resolve_indices;
pub mod rule;
pub mod rule_aggregation_elimination;
pub mod rule_aggregation_push_down;
pub mod rule_aggregation_skew_rewrite;
pub mod rule_collect_plan_stats;
pub mod rule_column_pruning;
pub mod rule_correlate;
pub mod rule_decorrelate;
pub mod rule_derive_topn_from_window;
pub mod rule_eliminate_projection;
pub mod rule_generate_column_substitute;
pub mod rule_inject_extra_projection;
pub mod rule_join_elimination;
pub mod rule_join_reorder;
pub mod rule_max_min_eliminate;
pub mod rule_outer_to_inner_join;
pub mod rule_partition_processor;
pub mod rule_predicate_push_down;
pub mod rule_predicate_simplification;
pub mod rule_resolve_grouping_expand;
pub mod rule_result_reorder;
pub mod rule_semi_join_rewrite;
pub mod rule_topn_push_down;
pub mod rule_util;
pub mod scalar_subq_expression;
pub mod show_predicate_extractor;
pub mod stats;
pub mod stringer;
pub mod task;
pub mod task_base;
pub mod util;
