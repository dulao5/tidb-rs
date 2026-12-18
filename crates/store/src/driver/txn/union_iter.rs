//! go-file: pkg/store/driver/txn/union_iter.go
//!
//! `UnionIter`: sorted merge iterator combining dirty MemBuffer entries and snapshot
//! storage entries in forward or reverse order.

use tidb_base::Error;
use tidb_base::gostd::bytes::compare as bytes_compare;
use tidb_kv::Key;
use tidb_kv::kv::{Iterator, KvFuture};

static EMPTY_KEY: Key = Key(Vec::new());

/// UnionIter implements kv.Iterator.
pub struct UnionIter<'a> {
    dirty_it: Option<Box<dyn Iterator + 'a>>,
    snapshot_it: Option<Box<dyn Iterator + 'a>>,

    dirty_valid: bool,
    snapshot_valid: bool,

    cur_is_dirty: bool,
    is_valid: bool,
    reverse: bool,
}

/// Initializes a [`UnionIter`], returning ownership of both underlying iterators on error so
/// callers like `TikvTxn::iter` can close them explicitly while `new_union_iter` can leave
/// them unclosed as `TestUnionIterErrors` expects.
// glue: shared initializer preserving unclosed iterators for NewUnionIter vs closed cleanup in TikvTxn::iter
pub(crate) async fn init_parts<'a>(
    dirty_it: Box<dyn Iterator + 'a>,
    snapshot_it: Box<dyn Iterator + 'a>,
    reverse: bool,
) -> Result<UnionIter<'a>, (Error, Box<dyn Iterator + 'a>, Box<dyn Iterator + 'a>)> {
    let dirty_valid = dirty_it.valid();
    let snapshot_valid = snapshot_it.valid();
    let mut it = UnionIter {
        dirty_it: Some(dirty_it),
        snapshot_it: Some(snapshot_it),
        dirty_valid,
        snapshot_valid,
        cur_is_dirty: false,
        is_valid: false,
        reverse,
    };
    if let Err(err) = it.update_cur().await {
        let dirty_it = it.dirty_it.take().expect("dirty_it present");
        let snapshot_it = it.snapshot_it.take().expect("snapshot_it present");
        return Err((err, dirty_it, snapshot_it));
    }
    Ok(it)
}

/// NewUnionIter returns a union iterator for BufferStore.
// go: NewUnionIter L1 [M-ERRVAL]
pub async fn new_union_iter<'a>(
    dirty_it: Box<dyn Iterator + 'a>,
    snapshot_it: Box<dyn Iterator + 'a>,
    reverse: bool,
) -> Result<UnionIter<'a>, Error> {
    init_parts(dirty_it, snapshot_it, reverse)
        .await
        .map_err(|(err, _dirty, _snap)| err)
}

impl<'a> UnionIter<'a> {
    /// dirtyNext makes iter.dirtyIt go and update valid status.
    // go: UnionIter.dirtyNext L1
    async fn dirty_next(&mut self) -> Result<(), Error> {
        let Some(it) = self.dirty_it.as_deref_mut() else {
            self.dirty_valid = false;
            return Err(tidb_base::errors::new("iterator is invalid"));
        };
        let err = it.next().await;
        self.dirty_valid = it.valid();
        err
    }

    /// snapshotNext makes iter.snapshotIt go and update valid status.
    // go: UnionIter.snapshotNext L1
    async fn snapshot_next(&mut self) -> Result<(), Error> {
        let Some(it) = self.snapshot_it.as_deref_mut() else {
            self.snapshot_valid = false;
            return Err(tidb_base::errors::new("iterator is invalid"));
        };
        let err = it.next().await;
        self.snapshot_valid = it.valid();
        err
    }

    // go: UnionIter.updateCur L1
    async fn update_cur(&mut self) -> Result<(), Error> {
        self.is_valid = true;
        loop {
            if !self.dirty_valid && !self.snapshot_valid {
                self.is_valid = false;
                break;
            }

            if !self.dirty_valid {
                self.cur_is_dirty = false;
                break;
            }

            if !self.snapshot_valid {
                self.cur_is_dirty = true;
                // if delete it
                if self
                    .dirty_it
                    .as_deref()
                    .is_none_or(|it| it.value().is_empty())
                {
                    self.dirty_next().await?;
                    continue;
                }
                break;
            }

            // both valid
            if self.snapshot_valid && self.dirty_valid {
                let mut cmp = {
                    let snapshot_key = self
                        .snapshot_it
                        .as_deref()
                        .map_or(&EMPTY_KEY, Iterator::key);
                    let dirty_key = self.dirty_it.as_deref().map_or(&EMPTY_KEY, Iterator::key);
                    bytes_compare(dirty_key, snapshot_key)
                };
                if self.reverse {
                    cmp = -cmp;
                }
                // if equal, means both have value
                if cmp == 0 {
                    if self
                        .dirty_it
                        .as_deref()
                        .is_none_or(|it| it.value().is_empty())
                    {
                        // snapshot has a record, but txn says we have deleted it
                        // just go next
                        self.dirty_next().await?;
                        self.snapshot_next().await?;
                        continue;
                    }
                    // both go next
                    self.snapshot_next().await?;
                    self.cur_is_dirty = true;
                    break;
                } else if cmp > 0 {
                    // record from snapshot comes first
                    self.cur_is_dirty = false;
                    break;
                }
                // record from dirty comes first
                if self
                    .dirty_it
                    .as_deref()
                    .is_none_or(|it| it.value().is_empty())
                {
                    // jump over this deletion
                    self.dirty_next().await?;
                    continue;
                }
                self.cur_is_dirty = true;
                break;
            }
        }
        Ok(())
    }
}

impl<'a> Iterator for UnionIter<'a> {
    /// Next implements the Iterator Next interface.
    // go: UnionIter.Next L1
    fn next(&mut self) -> KvFuture<'_, ()> {
        Box::pin(async move {
            if !self.cur_is_dirty {
                self.snapshot_next().await?;
            } else {
                self.dirty_next().await?;
            }
            self.update_cur().await
        })
    }

    /// Value implements the Iterator Value interface.
    // go: UnionIter.Value L1
    fn value(&self) -> &[u8] {
        if !self.is_valid {
            return &[];
        }
        if !self.cur_is_dirty {
            return self.snapshot_it.as_deref().map_or(&[], Iterator::value);
        }
        self.dirty_it.as_deref().map_or(&[], Iterator::value)
    }

    /// Key implements the Iterator Key interface.
    // go: UnionIter.Key L1
    fn key(&self) -> &Key {
        if !self.is_valid {
            return &EMPTY_KEY;
        }
        if !self.cur_is_dirty {
            return self
                .snapshot_it
                .as_deref()
                .map_or(&EMPTY_KEY, Iterator::key);
        }
        self.dirty_it.as_deref().map_or(&EMPTY_KEY, Iterator::key)
    }

    /// Valid implements the Iterator Valid interface.
    // go: UnionIter.Valid L1
    fn valid(&self) -> bool {
        self.is_valid
    }

    /// Close implements the Iterator Close interface.
    // go: UnionIter.Close L1
    fn close(&mut self) {
        if let Some(mut it) = self.snapshot_it.take() {
            it.close();
        }
        if let Some(mut it) = self.dirty_it.take() {
            it.close();
        }
        self.dirty_valid = false;
        self.snapshot_valid = false;
        self.is_valid = false;
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Entry {
        key: Vec<u8>,
        value: Vec<u8>,
    }

    fn r(key: &str, value: &str) -> Entry {
        Entry {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    struct MockIter {
        entries: Vec<Entry>,
        idx: usize,
        key: Key,
        closed: Arc<AtomicBool>,
        next_err: Option<&'static str>,
    }

    impl MockIter {
        fn new(
            entries: Vec<Entry>,
            next_err: Option<&'static str>,
        ) -> (Box<Self>, Arc<AtomicBool>) {
            let key = Key(entries.first().map(|e| e.key.clone()).unwrap_or_default());
            let closed = Arc::new(AtomicBool::new(false));
            let iter = Box::new(Self {
                entries,
                idx: 0,
                key,
                closed: Arc::clone(&closed),
                next_err,
            });
            (iter, closed)
        }
    }

    impl Iterator for MockIter {
        fn valid(&self) -> bool {
            self.idx < self.entries.len()
        }

        fn key(&self) -> &Key {
            if self.valid() { &self.key } else { &EMPTY_KEY }
        }

        fn value(&self) -> &[u8] {
            self.entries
                .get(self.idx)
                .map_or(&[], |e| e.value.as_slice())
        }

        fn next(&mut self) -> KvFuture<'_, ()> {
            Box::pin(async move {
                if let Some(msg) = self.next_err.take() {
                    self.idx = self.entries.len();
                    self.key = Key(Vec::new());
                    return Err(tidb_base::errors::new(msg));
                }
                self.idx += 1;
                self.key = Key(self
                    .entries
                    .get(self.idx)
                    .map(|e| e.key.clone())
                    .unwrap_or_default());
                Ok(())
            })
        }

        fn close(&mut self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    async fn collect_all(iter: &mut UnionIter<'_>) -> Vec<Entry> {
        let mut got = Vec::new();
        while iter.valid() {
            got.push(Entry {
                key: iter.key().0.clone(),
                value: iter.value().to_vec(),
            });
            iter.next().await.unwrap();
        }
        // `!valid()` must safely return empty key and empty value without panicking.
        assert!(!iter.valid());
        assert!(iter.key().is_empty());
        assert!(iter.value().is_empty());
        got
    }

    async fn assert_union_iter(
        dirty_records: &[Entry],
        snap_records: &[Entry],
        expected: &[Entry],
    ) {
        let (dirty_it, dirty_closed) = MockIter::new(dirty_records.to_vec(), None);
        let (snap_it, snap_closed) = MockIter::new(snap_records.to_vec(), None);
        let mut iter = new_union_iter(dirty_it, snap_it, false).await.unwrap();
        assert_eq!(collect_all(&mut iter).await, expected);
        assert!(!dirty_closed.load(Ordering::SeqCst));
        assert!(!snap_closed.load(Ordering::SeqCst));
        iter.close();
        assert!(dirty_closed.load(Ordering::SeqCst));
        assert!(snap_closed.load(Ordering::SeqCst));
        // Double close is safe and preserves non-panicking empty accessors.
        iter.close();
        assert!(!iter.valid());
        assert!(iter.key().is_empty());
        assert!(iter.value().is_empty());

        let rev_dirty: Vec<_> = dirty_records.iter().cloned().rev().collect();
        let rev_snap: Vec<_> = snap_records.iter().cloned().rev().collect();
        let rev_expected: Vec<_> = expected.iter().cloned().rev().collect();
        let (dirty_it, dirty_closed) = MockIter::new(rev_dirty, None);
        let (snap_it, snap_closed) = MockIter::new(rev_snap, None);
        let mut iter = new_union_iter(dirty_it, snap_it, true).await.unwrap();
        assert_eq!(collect_all(&mut iter).await, rev_expected);
        iter.close();
        assert!(dirty_closed.load(Ordering::SeqCst));
        assert!(snap_closed.load(Ordering::SeqCst));
    }

    #[test]
    fn union_iter_forward_and_reverse() {
        futures::executor::block_on(async {
            let snap_records = vec![
                r("k00", "v0"),
                r("k01", "v1"),
                r("k03", "v3"),
                r("k06", "v6"),
                r("k10", "v10"),
                r("k12", "v12"),
                r("k15", "v15"),
                r("k16", "v16"),
            ];
            let dirty_records = vec![
                r("k00", ""),
                r("k000", ""),
                r("k03", "x3"),
                r("k05", "x5"),
                r("k07", "x7"),
                r("k08", "x8"),
            ];

            assert_union_iter(
                &dirty_records,
                &[],
                &[
                    r("k03", "x3"),
                    r("k05", "x5"),
                    r("k07", "x7"),
                    r("k08", "x8"),
                ],
            )
            .await;

            assert_union_iter(&[], &snap_records, &snap_records).await;

            assert_union_iter(
                &dirty_records,
                &snap_records,
                &[
                    r("k01", "v1"),
                    r("k03", "x3"),
                    r("k05", "x5"),
                    r("k06", "v6"),
                    r("k07", "x7"),
                    r("k08", "x8"),
                    r("k10", "v10"),
                    r("k12", "v12"),
                    r("k15", "v15"),
                    r("k16", "v16"),
                ],
            )
            .await;

            // Dirty iter becomes invalid before snap iter.
            let dirty_records = vec![
                r("k03", "x3"),
                r("k05", "x5"),
                r("k07", "x7"),
                r("k08", "x8"),
                r("k17", "x17"),
                r("k18", "x18"),
            ];
            assert_union_iter(
                &dirty_records,
                &snap_records,
                &[
                    r("k00", "v0"),
                    r("k01", "v1"),
                    r("k03", "x3"),
                    r("k05", "x5"),
                    r("k06", "v6"),
                    r("k07", "x7"),
                    r("k08", "x8"),
                    r("k10", "v10"),
                    r("k12", "v12"),
                    r("k15", "v15"),
                    r("k16", "v16"),
                    r("k17", "x17"),
                    r("k18", "x18"),
                ],
            )
            .await;
        });
    }

    #[test]
    fn union_iter_errors() {
        struct ErrorCase {
            dirty: Vec<Entry>,
            snap: Vec<Entry>,
            next_times_when_error: usize,
            dirty_err: Option<&'static str>,
            snap_err: Option<&'static str>,
        }

        let cases = [
            // dirtyIt.Next() during NewUnionIter
            ErrorCase {
                dirty: vec![r("k0", ""), r("k1", "v1")],
                snap: vec![],
                next_times_when_error: 0,
                dirty_err: Some("dirty error"),
                snap_err: None,
            },
            ErrorCase {
                dirty: vec![r("k0", ""), r("k1", "v1")],
                snap: vec![r("k1", "x1")],
                next_times_when_error: 0,
                dirty_err: Some("dirty error"),
                snap_err: None,
            },
            // snapIt.Next() during NewUnionIter
            ErrorCase {
                dirty: vec![r("k0", "v1"), r("k1", "v1")],
                snap: vec![r("k0", "x0"), r("k1", "x1")],
                next_times_when_error: 0,
                dirty_err: None,
                snap_err: Some("snap error"),
            },
            // dirty deletion on matching key fails on dirtyIt.Next()
            ErrorCase {
                dirty: vec![r("k0", ""), r("k1", "v1")],
                snap: vec![r("k0", "x0"), r("k1", "x1")],
                next_times_when_error: 0,
                dirty_err: Some("dirty error"),
                snap_err: None,
            },
            // dirty deletion on matching key fails on snapIt.Next()
            ErrorCase {
                dirty: vec![r("k0", ""), r("k1", "v1")],
                snap: vec![r("k0", "x0"), r("k1", "x1")],
                next_times_when_error: 0,
                dirty_err: None,
                snap_err: Some("snap error"),
            },
            // dirtyIt.Next() during iter.Next()
            ErrorCase {
                dirty: vec![r("k0", "v0"), r("k1", "v1")],
                snap: vec![r("k1", "x1")],
                next_times_when_error: 1,
                dirty_err: Some("dirty error"),
                snap_err: None,
            },
            // snapIt.Next() during iter.Next()
            ErrorCase {
                dirty: vec![r("k1", "v1")],
                snap: vec![r("k0", "x0"), r("k1", "x1")],
                next_times_when_error: 1,
                dirty_err: None,
                snap_err: Some("snap error"),
            },
        ];

        futures::executor::block_on(async {
            for ca in cases {
                if ca.next_times_when_error > 0 {
                    // Arm error after initial positioning.
                    let (mut dirty_it, dirty_closed) = MockIter::new(ca.dirty, None);
                    let (mut snap_it, snap_closed) = MockIter::new(ca.snap, None);
                    dirty_it.next_err = None;
                    snap_it.next_err = None;
                    // For step > 0, arm via a small wrapper or construct directly:
                    // Advance once if needed, then inject error before calling iter.next().
                    // Since MockIter takes ownership inside UnionIter, use shared AtomicBool/Mutex if
                    // we ever needed multi-step; here next_times_when_error == 1, so we can just wrap.
                    struct ArmedIter {
                        inner: MockIter,
                        delay: usize,
                        err: Option<&'static str>,
                    }
                    impl Iterator for ArmedIter {
                        fn valid(&self) -> bool {
                            self.inner.valid()
                        }
                        fn key(&self) -> &Key {
                            self.inner.key()
                        }
                        fn value(&self) -> &[u8] {
                            self.inner.value()
                        }
                        fn next(&mut self) -> KvFuture<'_, ()> {
                            Box::pin(async move {
                                if self.delay > 0 {
                                    self.delay -= 1;
                                    return self.inner.next().await;
                                }
                                if let Some(msg) = self.err.take() {
                                    return Err(tidb_base::errors::new(msg));
                                }
                                self.inner.next().await
                            })
                        }
                        fn close(&mut self) {
                            self.inner.close();
                        }
                    }

                    let armed_dirty = Box::new(ArmedIter {
                        inner: *dirty_it,
                        delay: ca.next_times_when_error - 1,
                        err: ca.dirty_err,
                    });
                    let armed_snap = Box::new(ArmedIter {
                        inner: *snap_it,
                        delay: ca.next_times_when_error - 1,
                        err: ca.snap_err,
                    });

                    let mut iter = new_union_iter(armed_dirty, armed_snap, false)
                        .await
                        .unwrap();
                    let err = iter.next().await.unwrap_err();
                    if let Some(msg) = ca.dirty_err {
                        assert_eq!(err.to_string(), msg);
                    }
                    if let Some(msg) = ca.snap_err {
                        assert_eq!(err.to_string(), msg);
                    }
                    assert!(!dirty_closed.load(Ordering::SeqCst));
                    assert!(!snap_closed.load(Ordering::SeqCst));
                    iter.close();
                    assert!(dirty_closed.load(Ordering::SeqCst));
                    assert!(snap_closed.load(Ordering::SeqCst));
                } else {
                    let (dirty_it, dirty_closed) = MockIter::new(ca.dirty, ca.dirty_err);
                    let (snap_it, snap_closed) = MockIter::new(ca.snap, ca.snap_err);
                    let err = match new_union_iter(dirty_it, snap_it, false).await {
                        Ok(_) => panic!("expected init error"),
                        Err(e) => e,
                    };
                    if let Some(msg) = ca.dirty_err {
                        assert_eq!(err.to_string(), msg);
                    }
                    if let Some(msg) = ca.snap_err {
                        assert_eq!(err.to_string(), msg);
                    }
                    // Go's TestUnionIterErrors requires NewUnionIter not to Close() the inputs.
                    assert!(!dirty_closed.load(Ordering::SeqCst));
                    assert!(!snap_closed.load(Ordering::SeqCst));
                }
            }
        });
    }
}
