//! `pkg/sessiontxn/staleread` (block D05.4 part 2, the D05.4 stale read spec): stale reads
//! (`AS OF TIMESTAMP`, `tidb_read_staleness`, `tx_read_ts`, external ts). The processor the
//! preprocessor drives, the ts calculations, the staleness provider and the test assertion.
//! SQL routing of stale reads comes with the later parts (spec §4 SR3–SR6).

mod failpoint;
mod processor;
mod provider;
mod util;

pub use failpoint::assert_stmt_staleness;
pub use processor::{
    BaseProcessor, Processor, ProcessorCalls, ProcessorSite, StaleReadInputs, StaleReadProcessor,
    StalenessTSEvaluator, get_session_snapshot_info_schema, get_ts_evaluator_from_read_staleness,
    get_ts_from_external_ts, is_missing_stale_read_input, new_stale_read_processor,
    parse_and_validate_as_of, prefetch_stale_read_inputs,
};
pub use provider::{StalenessTxnContextProvider, new_staleness_txn_context_provider};
pub use util::{
    calculate_as_of_ts_expr, calculate_ts_with_read_staleness, get_external_timestamp,
    is_stmt_staleness,
};
