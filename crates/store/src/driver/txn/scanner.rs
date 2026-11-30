//! go-file: pkg/store/driver/txn/scanner.go
//!
//! `tikvScanner`: TiDB's `kv.Iterator` over [`KVStreamScanner`] (`txnsnapshot.Scanner`),
//! mapping key errors via `extractKeyErr` and preserving non-panicking `&EMPTY_KEY` / `&[]`
//! returns when `!valid()`.

use tidb_kv::Key;
use tidb_kv::kv::{Iterator, KvFuture};

use super::error::extract_key_err;
use crate::driver::tikv::KVStreamScanner;

/// tikvScanner wraps `txnsnapshot.Scanner` (here [`KVStreamScanner`]) as a `kv.Iterator`.
pub struct TikvScanner {
    scanner: KVStreamScanner,
}

impl TikvScanner {
    /// Wraps an initialized [`KVStreamScanner`] positioned on its first entry.
    // glue: constructor from client-rust streaming scanner
    pub fn new(scanner: KVStreamScanner) -> Self {
        Self { scanner }
    }
}

impl Iterator for TikvScanner {
    // glue: promoted from txnsnapshot.Scanner.Valid
    fn valid(&self) -> bool {
        self.scanner.valid()
    }

    // go: tikvScanner.Key L1
    fn key(&self) -> &Key {
        self.scanner.key()
    }

    // glue: promoted from txnsnapshot.Scanner.Value
    fn value(&self) -> &[u8] {
        self.scanner.value()
    }

    /// Next returns the next element.
    // go: tikvScanner.Next L1
    fn next(&mut self) -> KvFuture<'_, ()> {
        Box::pin(async move { self.scanner.next().await.map_err(extract_key_err) })
    }

    // glue: promoted from txnsnapshot.Scanner.Close
    fn close(&mut self) {
        self.scanner.close();
    }
}
