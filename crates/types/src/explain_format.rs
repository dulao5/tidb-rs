//! go-file: pkg/types/explain_format.go
//!
//! EXPLAIN format names matching Go TiDB v8.5.8 `pkg/types/explain_format.go`.

#![allow(non_upper_case_globals)]

/// ExplainFormatBrief is the same as ExplainFormatRow, but it ignores explain ID suffix.
pub const ExplainFormatBrief: &str = "brief";
/// ExplainFormatDOT indicates that using DotGraph to explain.
pub const ExplainFormatDOT: &str = "dot";
/// ExplainFormatHint is to show hint information.
pub const ExplainFormatHint: &str = "hint";
/// ExplainFormatJSON displays the information in JSON format.
pub const ExplainFormatJSON: &str = "json";
/// ExplainFormatROW presents the output in tabular format.
pub const ExplainFormatROW: &str = "row";
/// ExplainFormatVerbose display additional information regarding the plan.
pub const ExplainFormatVerbose: &str = "verbose";
/// ExplainFormatTraditional is the same as ExplainFormatROW.
pub const ExplainFormatTraditional: &str = "traditional";
/// ExplainFormatTrueCardCost indicates the optimizer to use true cardinality to calculate the cost.
pub const ExplainFormatTrueCardCost: &str = "true_card_cost";
/// ExplainFormatBinary prints the proto for binary plan.
pub const ExplainFormatBinary: &str = "binary";
/// ExplainFormatTiDBJSON wraps the default result in JSON format.
pub const ExplainFormatTiDBJSON: &str = "tidb_json";
/// ExplainFormatCostTrace prints the cost and cost formula of each operator.
pub const ExplainFormatCostTrace: &str = "cost_trace";
/// ExplainFormatPlanCache prints the reason why can't use non-prepared plan cache by warning.
pub const ExplainFormatPlanCache: &str = "plan_cache";

/// ExplainFormats stores the valid formats for explain statement, used by validator.
pub const ExplainFormats: &[&str] = &[
    ExplainFormatBrief,
    ExplainFormatDOT,
    ExplainFormatHint,
    ExplainFormatJSON,
    ExplainFormatROW,
    ExplainFormatVerbose,
    ExplainFormatTraditional,
    ExplainFormatTrueCardCost,
    ExplainFormatBinary,
    ExplainFormatTiDBJSON,
    ExplainFormatCostTrace,
    ExplainFormatPlanCache,
];
