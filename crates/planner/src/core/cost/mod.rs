//! go-file: pkg/planner/core/cost/factors_thresholds.go
//!
//! The constants of the cost and estimation code that FindBestTask, aggregation, and the
//! statistics derivation read (block D10.2 / D10.1).

use std::collections::HashMap;
use std::sync::LazyLock;

use tidb_expression::ast_funcs as ast;

/// SelectionFactor is the default factor of the selectivity.
/// For example, If we have no idea about the selectivity of a Selection, we will assume
/// its selectivity is 0.8.
#[allow(non_upper_case_globals)]
pub const SelectionFactor: f64 = 0.8;

/// ToleranceFactor is the arbitrary tolerance factor of the floating point comparisons of
/// the row counts.
#[allow(non_upper_case_globals)]
pub const ToleranceFactor: f64 = 0.00001;

/// AggFuncFactor is the basic factor for aggregation.
#[allow(non_upper_case_globals)]
pub static AggFuncFactor: LazyLock<HashMap<&'static str, f64>> = LazyLock::new(|| {
    HashMap::from([
        (ast::AggFuncCount, 1.0),
        (ast::AggFuncSum, 1.0),
        (ast::AggFuncAvg, 2.0),
        (ast::AggFuncFirstRow, 0.1),
        (ast::AggFuncMax, 1.0),
        (ast::AggFuncMin, 1.0),
        (ast::AggFuncGroupConcat, 1.0),
        (ast::AggFuncBitOr, 0.9),
        (ast::AggFuncBitXor, 0.9),
        (ast::AggFuncBitAnd, 0.9),
        (ast::AggFuncVarPop, 3.0),
        (ast::AggFuncVarSamp, 3.0),
        (ast::AggFuncStddevPop, 3.0),
        (ast::AggFuncStddevSamp, 3.0),
        ("default", 1.5),
    ])
});
