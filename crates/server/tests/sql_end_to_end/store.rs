//! A TiKV that holds no data: every read finds nothing, a transaction begins, commits and rolls
//! back, and the oracle hands out growing timestamps.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tidb_base::{Error, errors};
use tidb_kv::context::Context;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
    Iterator as KvIterator, KvFuture, OptionValue, ReqTypeDAG, Request, Response, ResultSubset,
    Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry,
};
use tidb_kv::version::{Version, new_version};
use tidb_sessiontxn::sctx::{Oracle, TsFuture};

#[derive(Default)]
struct NoRows(Key);

impl KvIterator for NoRows {
    fn valid(&self) -> bool {
        false
    }
    fn key(&self) -> &Key {
        &self.0
    }
    fn value(&self) -> &[u8] {
        &[]
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        Box::pin(async { Err(errors::new("next of an iterator that is not valid")) })
    }
    fn close(&mut self) {}
}

impl Response for NoRows {
    fn next<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, Option<Box<dyn ResultSubset>>> {
        Box::pin(async { Ok(None) })
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

struct EmptyClient;

impl Client for EmptyClient {
    fn send(
        &self,
        _: &Context,
        _: &Request,
        _: Option<Box<dyn Any + Send + Sync>>,
        _: &ClientSendOption,
    ) -> Box<dyn Response> {
        Box::new(NoRows::default())
    }
    fn is_request_type_supported(&self, req_type: i64, _: i64) -> bool {
        req_type == ReqTypeDAG
    }
}

/// The reads of a snapshot and of a transaction, which both find nothing.
macro_rules! read_nothing {
    ($t:ty) => {
        impl Getter for $t {
            fn get<'a>(
                &'a self,
                _: &'a Context,
                _: &'a Key,
                _: &'a [GetOption],
            ) -> KvFuture<'a, ValueEntry> {
                Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
            }
        }
        impl Retriever for $t {
            fn iter<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                Box::pin(async { Ok(Box::new(NoRows::default()) as Box<dyn KvIterator>) })
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                Box::pin(async { Ok(Box::new(NoRows::default()) as Box<dyn KvIterator>) })
            }
        }
        impl BatchGetter for $t {
            fn batch_get<'a>(
                &'a self,
                _: &'a Context,
                _: &'a [Key],
                _: &'a [BatchGetOption],
            ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
                Box::pin(async { Ok(HashMap::new()) })
            }
        }
    };
}

struct EmptySnapshot;
read_nothing!(EmptySnapshot);

impl Snapshot for EmptySnapshot {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct EmptyTxn {
    start_ts: u64,
    pessimistic: bool,
}
read_nothing!(EmptyTxn);

impl Transaction for EmptyTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        "empty transaction".to_owned()
    }
    fn set_option(&mut self, opt: isize, val: OptionValue) {
        if opt == tidb_kv::option::Pessimistic
            && let Some(&p) = val.downcast_ref::<bool>()
        {
            self.pessimistic = p;
        }
    }
    fn get_option(&self, _: isize) -> Option<&(dyn Any + Send + Sync)> {
        None
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        self.start_ts
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::new(EmptySnapshot)
    }
    fn is_pessimistic(&self) -> bool {
        self.pessimistic
    }
}

pub struct EmptyStore {
    next_ts: AtomicU64,
}

impl EmptyStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            next_ts: AtomicU64::new(100),
        })
    }

    fn alloc_ts(&self) -> u64 {
        self.next_ts.fetch_add(10, Ordering::SeqCst)
    }
}

impl Oracle for EmptyStore {
    fn get_timestamp_async(&self, _: &str) -> TsFuture {
        let ts = self.alloc_ts();
        Box::pin(async move { Ok(ts) })
    }
    fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
        let ts = self.alloc_ts();
        Box::pin(async move { Ok(ts) })
    }
}

impl Storage for EmptyStore {
    fn begin<'a>(&'a self, opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let start_ts = opts
            .iter()
            .find_map(|o| match o {
                TxnOption::StartTS(ts) => Some(*ts),
                _ => None,
            })
            .unwrap_or_else(|| self.alloc_ts());
        Box::pin(async move {
            Ok(Box::new(EmptyTxn {
                start_ts,
                pessimistic: false,
            }) as Box<dyn Transaction>)
        })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(EmptySnapshot)
    }
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(EmptyClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "empty-store".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        let ts = self.alloc_ts();
        Box::pin(async move { Ok(new_version(ts)) })
    }
    fn name(&self) -> String {
        "empty-store".to_owned()
    }
    fn describe(&self) -> String {
        "a store without data".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}
