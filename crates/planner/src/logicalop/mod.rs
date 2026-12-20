//! Go package `pkg/planner/core/operator/logicalop`: the logical operators (block D09.14) and
//! their rule methods (column pruning D09.7, predicate push down D09.8, TopN push down
//! D09.11), for the operators of the first vertical slice (VS1-23,
//! `specs/D09.14-logical-operators/spec.md`).
//!
//! Each operator is a struct with a `base: BaseLogicalPlan` field (and `sp:
//! LogicalSchemaProducer` when Go embeds one); its Go methods are the trait methods of
//! [`crate::LogicalPlan`] it overrides (`M-SELF`, N1 §3.7).

pub mod base_logical_plan;
pub mod logical_aggregation;
pub mod logical_apply;
pub mod logical_cte;
pub mod logical_cte_table;
pub mod logical_datasource;
pub mod logical_expand;
pub mod logical_join;
pub mod logical_limit;
pub mod logical_lock;
pub mod logical_max_one_row;
pub mod logical_mem_table;
pub mod logical_plans_misc;
pub mod logical_projection;
pub mod logical_schema_producer;
pub mod logical_selection;
pub mod logical_show;
pub mod logical_sort;
pub mod logical_table_dual;
pub mod logical_table_scan;
pub mod logical_top_n;
pub mod logical_union_all;
pub mod logical_union_scan;
pub mod logical_window;

pub use base_logical_plan::{BaseLogicalPlan, new_base_logical_plan};
pub use logical_aggregation::LogicalAggregation;
pub use logical_apply::LogicalApply;
pub use logical_cte::{
    CTEClass, CTEClassRef, LogicalCTE, SeedStatRef, TYPE_CTE, TYPE_CTE_DEFINITION,
};
pub use logical_cte_table::{LogicalCTETable, TYPE_CTE_TABLE};
pub use logical_datasource::DataSource;
pub use logical_expand::LogicalExpand;
pub use logical_join::{JoinType, LogicalJoin};
pub use logical_limit::LogicalLimit;
pub use logical_lock::{LogicalLock, TYPE_LOCK};
pub use logical_max_one_row::LogicalMaxOneRow;
pub use logical_mem_table::LogicalMemTable;
pub use logical_projection::LogicalProjection;
pub use logical_schema_producer::LogicalSchemaProducer;
pub use logical_selection::LogicalSelection;
pub use logical_show::{LogicalShow, LogicalShowDDLJobs, ShowContents};
pub use logical_sort::LogicalSort;
pub use logical_table_dual::LogicalTableDual;
pub use logical_top_n::LogicalTopN;
pub use logical_union_all::LogicalUnionAll;
pub use logical_union_scan::LogicalUnionScan;
pub use logical_window::{FrameBound, LogicalWindow, WindowFrame};

/// The per-type methods of [`crate::LogicalPlan`] (`M-IFACE`, `M-SELF`): `kind`, the type
/// assertion hooks and the accessors of the embedded structures. The operator has a field
/// `base: BaseLogicalPlan`, and with `producer` also `sp: LogicalSchemaProducer`.
///
/// ```ignore
/// impl LogicalPlan for LogicalProjection {
///     logical_plan_boilerplate!(Projection, producer);
///     // go: ... the Go methods of the operator
/// }
/// ```
#[macro_export]
macro_rules! logical_plan_boilerplate {
    ($kind:ident) => {
        // glue: M-SELF (generated per operator)
        fn kind(&self) -> $crate::LogicalKind {
            $crate::LogicalKind::$kind
        }
        // glue: M-SELF (generated per operator)
        fn as_any(&self) -> &dyn ::std::any::Any {
            self
        }
        // glue: M-SELF (generated per operator)
        fn as_any_mut(&mut self) -> &mut dyn ::std::any::Any {
            self
        }
        // glue: M-SELF (generated per operator)
        fn base(&self) -> &$crate::logicalop::BaseLogicalPlan {
            &self.base
        }
        // glue: M-SELF (generated per operator)
        fn base_mut(&mut self) -> &mut $crate::logicalop::BaseLogicalPlan {
            &mut self.base
        }
    };
    ($kind:ident, producer) => {
        $crate::logical_plan_boilerplate!($kind);
        // glue: M-SELF (generated per operator)
        fn schema_producer(&self) -> Option<&$crate::logicalop::LogicalSchemaProducer> {
            Some(&self.sp)
        }
        // glue: M-SELF (generated per operator)
        fn schema_producer_mut(&mut self) -> Option<&mut $crate::logicalop::LogicalSchemaProducer> {
            Some(&mut self.sp)
        }
    };
}
