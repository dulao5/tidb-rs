//! go-file: pkg/sessiontxn/staleread/failpoint.go

use super::util::is_stmt_staleness;
use crate::TxnContextProvider;
use crate::sctx::{ReadTsSource, SessionCtx};

/// AssertStmtStaleness is used only for test. Go reads the provider from
/// `sessiontxn.GetTxnManager(sctx)`; the session owns its manager (N2), so the caller passes
/// the provider.
// go: AssertStmtStaleness L2 (the provider is passed; the type assertion is `ReadTsSource::Stale`, which only the staleness provider reports)
pub fn assert_stmt_staleness(
    sctx: &dyn SessionCtx,
    provider: Option<&dyn TxnContextProvider>,
    expected: bool,
) {
    let actual = is_stmt_staleness(sctx);
    if actual != expected {
        panic!("stmtctx isStaleness wrong, expected:{expected}, got:{actual}");
    }

    if expected {
        let source = provider.map(|p| p.read_ts_source(sctx));
        if !matches!(source, Some(ReadTsSource::Stale(_))) {
            panic!(
                "stale read should be StalenessTxnContextProvider but current provider is: {source:?}"
            );
        }
    }
}
