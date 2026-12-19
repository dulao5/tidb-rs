//! go-file: pkg/table/index.go
//!
//! The index interface (block D06.4 part 1). The rest of the file is the write path
//! (`CreateIdxOpt` and its options, `IndexKVGenerator`, `IndexIterator`): permanent
//! exemption "write path".

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_kv::key::Handle;
use tidb_model::{IndexInfo, TableInfo};
use tidb_sessionctx::errctx;
use tidb_types::datum::Datum;

// go-exception: X NewCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X CreateIdxOpt.IgnoreAssertion (write path only, D06.4 spec §1.2)
// go-exception: X CreateIdxOpt.FromBackFill (write path only, D06.4 spec §1.2)
// go-exception: X withIgnoreAssertion.applyCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X fromBackfill.applyCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X NewMultiValueIndexKVGenerator (write path only, D06.4 spec §1.2)
// go-exception: X NewPlainIndexKVGenerator (write path only, D06.4 spec §1.2)
// go-exception: X IndexKVGenerator.Next (write path only, D06.4 spec §1.2)
// go-exception: X IndexKVGenerator.Valid (write path only, D06.4 spec §1.2)

/// Index is the interface for index data on KV store.
///
/// The read half of Go's interface. `Create`, `Delete`, `GenIndexKVIter`, `Exist`,
/// `GenIndexValue`, `MeetPartialCondition*` are the write path; `FetchValues` comes
/// with the remaining index read paths.
pub trait Index: Send + Sync {
    /// Meta returns IndexInfo.
    // glue: interface method Index.Meta
    fn meta(&self) -> &Arc<IndexInfo>;
    /// TableMeta returns TableInfo
    // glue: interface method Index.TableMeta
    fn table_meta(&self) -> &Arc<TableInfo>;
    /// GenIndexKey generates storage key for index values. Returned distinct indicates whether
    /// the indexed values should be distinct in storage (i.e. whether handle is encoded in the
    /// key).
    // glue: interface method Index.GenIndexKey
    fn gen_index_key(
        &self,
        ec: &errctx::Context,
        loc: &Arc<Location>,
        indexed_values: &mut [Datum],
        h: Option<&Handle>,
        buf: Option<Vec<u8>>,
    ) -> Result<(Vec<u8>, bool), Error>;
}

/// A shared `table.Index` interface value.
pub type IndexRef = Arc<dyn Index>;
