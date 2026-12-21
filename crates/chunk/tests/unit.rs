//! Unit tests for what the govec vectors do not cover: the allocators (`M-POOL`), the
//! memory accounting of column buffers (A1, N5a 3.7), the copy on write of shared buffers
//! (N5a 3.2, 3.4) and the debug assertion against writes through a column alias.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::SeqCst;

use bytes::Bytes;
use tidb_base::mysql;
use tidb_chunk::Chunk;
use tidb_chunk::ColAlloc;
use tidb_chunk::alloc;
use tidb_chunk::chunk;
use tidb_chunk::codec;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;

fn fts() -> Vec<FieldType> {
    vec![
        FieldType::new(mysql::TypeLonglong),
        FieldType::new(mysql::TypeVarchar),
    ]
}

/// `fts()` as Go's `[]*types.FieldType` (the allocators' argument).
fn arc_fts() -> Vec<Arc<FieldType>> {
    fts().into_iter().map(Arc::new).collect()
}

fn fill(c: &mut Chunk, n: i64) {
    for i in 0..n {
        c.append_int64(0, i);
        if i % 3 == 0 {
            c.append_null(1);
        } else {
            c.append_string(1, format!("v{i}").as_bytes());
        }
    }
}

#[test]
fn allocators_never_reuse() {
    // Go: allocator.CheckReuseAllocSize is freeChunk > 0 || freeColumnsPerType > 0, the
    // configured pool sizes; emptyAllocator always answers false. Nothing is ever reused
    // (M-POOL), but the answer is kept because the reuse hook depends on it.
    for (sizes, want_pool) in [
        ((1, 1), true),
        ((0, 1), true),
        ((1, 0), true),
        ((0, 0), false),
    ] {
        alloc::init_chunk_alloc_size(sizes.0, sizes.1);
        for (a, want) in [
            (alloc::new_allocator(), want_pool),
            (alloc::new_empty_allocator(), false),
            (alloc::new_sync_allocator(alloc::new_allocator()), want_pool),
        ] {
            assert_eq!(a.check_reuse_alloc_size(), want, "{sizes:?}");
            let c = a.alloc(&arc_fts(), 8, 32);
            let want = chunk::new(&fts(), 8, 32);
            assert_eq!((c.capacity(), c.required_rows(), c.num_cols()), (8, 32, 2));
            assert_eq!(c.memory_usage(), want.memory_usage());
            a.reset();
        }
    }
    alloc::init_chunk_alloc_size(64, 256);
    // The hook runs once, on the first allocation, when the inner allocator would reuse.
    for (inner_pool, want_calls) in [(false, 0), (true, 1)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let k = Arc::clone(&calls);
        let inner = if inner_pool {
            alloc::new_allocator()
        } else {
            alloc::new_empty_allocator()
        };
        let a = alloc::new_reuse_hook_allocator(
            alloc::new_sync_allocator(inner),
            Box::new(move || {
                k.fetch_add(1, SeqCst);
            }),
        );
        let _ = a.alloc(&arc_fts(), 4, 4);
        let _ = a.alloc(&arc_fts(), 4, 4);
        assert_eq!(a.check_reuse_alloc_size(), inner_pool);
        a.reset();
        assert_eq!(calls.load(SeqCst), want_calls);
    }
}

#[test]
fn destroy_data_for_test_changes_the_data() {
    let mut c = chunk::new(&fts(), 4, 4);
    fill(&mut c, 4);
    let before = c.column(1).data_bytes().to_vec();
    c.column_mut(1).destroy_data_for_test();
    assert_ne!(c.column(1).data_bytes(), &before[..]);
    // Destroy drops the chunk (no pool).
    c.destroy(4, &fts());
}

#[test]
fn tracked_columns_account_their_capacity() {
    let root = new_tracker(1, -1);
    let a = TrackedAlloc::new(Arc::clone(&root));
    {
        let mut c = chunk::new_in(&fts(), 32, 1024, ColAlloc::Tracked(a.clone()));
        fill(&mut c, 5000);
        a.flush();
        let consumed = root.bytes_consumed();
        // Data, null bitmaps and offsets of both columns, at Go's capacities.
        assert!(consumed > 5000 * 8, "{consumed}");
        assert!(consumed <= c.memory_usage());
        let copy = c.copy_construct();
        a.flush();
        // CopyConstruct allocates through the source column's allocator.
        assert!(root.bytes_consumed() > consumed);
        drop(copy);
    }
    a.flush();
    assert_eq!(root.bytes_consumed(), 0);
}

#[test]
fn decoded_columns_share_the_input_and_copy_on_write() {
    let mut c = chunk::new(&fts(), 4, 4);
    fill(&mut c, 10);
    let enc = codec::new_codec(fts()).encode(&c);
    let input = Bytes::from(enc.clone());
    let (mut d, rest) = codec::new_codec(fts()).decode(input.clone());
    assert!(rest.is_empty());
    assert!(d.column(0).is_shared() && d.column(1).is_shared());
    // Writes copy the shared buffer; the input is unchanged.
    d.column_mut(1).set_null(1, true);
    d.column_mut(0).int64s_mut()[0].set(-7);
    assert_eq!(&input[..], &enc[..]);
    assert!(d.get_row(1).is_null(1));
    assert_eq!(d.get_row(0).get_int64(0), -7);
    assert!(!d.column(0).is_shared());
}

#[test]
fn reuse_interm_chk_does_not_write_the_input() {
    let mut c = chunk::new(&fts(), 16, 16);
    fill(&mut c, 16);
    let enc = codec::new_codec(fts()).encode(&c);
    let input = Bytes::from(enc.clone());
    let mut dec = codec::new_decoder(chunk::new_chunk_with_capacity(&fts(), 0), fts());
    dec.reset(input.clone());
    let mut dst = chunk::new(&fts(), 16, 16);
    dst.set_required_rows(8, 16);
    dec.decode(&mut dst);
    let mut dst2 = chunk::new(&fts(), 16, 16);
    // offsets[0] of the remaining rows is not 0: the offsets are adjusted on a copy.
    dec.reuse_interm_chk(&mut dst2);
    assert!(dec.is_finished());
    assert_eq!(&input[..], &enc[..]);
    assert_eq!(dst2.num_rows(), 8);
    for i in 0..8 {
        assert_eq!(dst2.get_row(i).get_int64(0), i as i64 + 8);
        let r = c.get_row(i + 8);
        assert_eq!(dst2.get_row(i).is_null(1), r.is_null(1));
        if !r.is_null(1) {
            assert_eq!(dst2.get_row(i).get_string(1), r.get_string(1));
        }
    }
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "N5a 3.2")]
fn writing_an_aliased_column_panics_in_debug_builds() {
    let mut c = chunk::new(
        &[
            FieldType::new(mysql::TypeLonglong),
            FieldType::new(mysql::TypeLonglong),
        ],
        4,
        4,
    );
    c.make_ref(0, 1);
    c.append_int64(0, 1);
}

#[test]
fn reset_keeps_slot_aliases() {
    let mut c = chunk::new(
        &[
            FieldType::new(mysql::TypeLonglong),
            FieldType::new(mysql::TypeLonglong),
        ],
        4,
        4,
    );
    c.append_int64(0, 1);
    c.append_int64(1, 2);
    c.make_ref(0, 1);
    c.reset();
    assert!(tidb_chunk::ColArc::ptr_eq(c.column_arc(0), c.column_arc(1)));
    assert_eq!(c.num_rows(), 0);
}

#[test]
fn chunks_are_send_and_sync() {
    fn check<T: Send + Sync>() {}
    check::<Chunk>();
    check::<tidb_chunk::List>();
}

#[test]
fn issue_1415_try_reuse_for_recycles_cleanly_and_guards_invariants() {
    let fields = fts();
    let mut c = chunk::new(&fields, 32, 1024);
    c.append_int64(0, 0x1122_3344_5566_7788);
    c.append_string(1, b"hello");

    let col0_before = tidb_chunk::ColArc::clone(c.column_arc(0));
    let col1_before = tidb_chunk::ColArc::clone(c.column_arc(1));

    // Shared column must refuse reuse (Arc::count > 1).
    assert!(!c.try_reuse_for(&fields, 32, 1024));
    drop(col0_before);
    drop(col1_before);

    // Unique Global column with matching layout reuses in place and clears elem_buf.
    let p0 = tidb_chunk::ColArc::as_ptr(c.column_arc(0));
    let p1 = tidb_chunk::ColArc::as_ptr(c.column_arc(1));
    assert!(c.try_reuse_for(&fields, 32, 1024));
    assert_eq!(tidb_chunk::ColArc::as_ptr(c.column_arc(0)), p0);
    assert_eq!(tidb_chunk::ColArc::as_ptr(c.column_arc(1)), p1);
    assert_eq!(c.num_rows(), 0);
    assert_eq!(c.capacity(), 32);
    assert_eq!(c.required_rows(), 1024);

    // Appending NULL after reuse must write zeroed elem_buf bytes, not prior query bytes.
    c.append_null(0);
    c.append_null(1);
    let enc_reused = codec::new_codec(fields.clone()).encode(&c);
    let mut fresh = chunk::new(&fields, 32, 1024);
    fresh.append_null(0);
    fresh.append_null(1);
    let enc_fresh = codec::new_codec(fields.clone()).encode(&fresh);
    assert_eq!(enc_reused, enc_fresh);

    // Layout, capacity, allocator, and oversized-buffer guards all fail closed.
    assert!(!c.try_reuse_for(&fields, 16, 1024));
    assert!(!c.try_reuse_for(&[fields[0].clone()], 32, 1024));
    let swapped = vec![fields[1].clone(), fields[0].clone()];
    assert!(!c.try_reuse_for(&swapped, 32, 1024));

    // Oversized data buffer (> 16 KiB) refuses reuse so idle connections don't retain huge buffers.
    c.reset();
    c.append_int64(0, 1);
    c.append_bytes(1, &vec![b'x'; 20 * 1024]);
    assert!(!c.try_reuse_for(&fields, 32, 1024));

    // TrackedAlloc chunk must never be reused across statements.
    let tracker = new_tracker(1, -1);
    let tracked = tidb_chunk::ColAlloc::Tracked(TrackedAlloc::new(tracker));
    let mut c_tracked = chunk::new_in(&fields, 32, 1024, tracked);
    assert!(!c_tracked.try_reuse_for(&fields, 32, 1024));
}

#[test]
fn issue_1415_reset_fast_path_and_external_share() {
    // Mixed unique + aliased + externally shared columns in one chunk.
    let f = vec![FieldType::new(mysql::TypeLonglong); 4];
    let mut c1 = chunk::new(&f, 4, 4);
    let mut c2 = chunk::new(&f, 4, 4);
    for col in 0..4 {
        c1.append_int64(col, (col as i64) + 10);
        c2.append_int64(col, (col as i64) + 100);
    }
    // Slot 1 aliases slot 2 inside c1; slot 3 is shared with c2.
    c1.make_ref(1, 2);
    c1.make_ref_to(3, &c2, 3).unwrap();
    let p0 = tidb_chunk::ColArc::as_ptr(c1.column_arc(0));

    c1.reset();
    assert_eq!(c1.num_rows(), 0);
    // Unique col 0 stayed in place.
    assert_eq!(tidb_chunk::ColArc::as_ptr(c1.column_arc(0)), p0);
    // Intra-chunk alias 1<->2 preserved.
    assert!(tidb_chunk::ColArc::ptr_eq(
        c1.column_arc(1),
        c1.column_arc(2)
    ));
    // External chunk c2 col 3 untouched.
    assert_eq!(c2.num_rows(), 1);
    assert_eq!(c2.get_row(0).get_int64(3), 103);
}
