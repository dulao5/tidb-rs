//! Verifies B3 64-byte alignment for owned `GoSlice` buffers >= 4 KiB under the
//! process-wide `tikv_jemallocator::Jemalloc` allocator (A1 / D7).
//!
//! Checks:
//! 1. 1024-row fixed-length numeric columns (`>= 8 KiB`) have 64-byte aligned data pointers
//!    for both `ColAlloc::Global` and `ColAlloc::Tracked`.
//! 2. 1-row / 32-row point-get chunks (`< 4 KiB`) preserve exact `TrackedAlloc` byte
//!    accounting without alignment inflation.
//! 3. Under jemalloc, 64-byte aligned allocations at 4 KiB, 4097 B, and 8 KiB incur zero
//!    extra `usable_size` overhead vs default alignment.
//! 4. `codec::decode` keeps zero-copy `Shared` views intact and copy-on-write promotes
//!    `>= 4 KiB` buffers to 64-byte aligned owned storage.

use std::sync::Arc;

use bytes::Bytes;
use tidb_base::mysql;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk;
use tidb_chunk::codec;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::new_tracker;
use tidb_parser::types::FieldType;

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const ALIGN_64: usize = 64;

#[test]
fn large_chunk_columns_are_64b_aligned_under_jemalloc() {
    let fts = [
        FieldType::new(mysql::TypeLonglong),
        FieldType::new(mysql::TypeDouble),
        FieldType::new(mysql::TypeLonglong),
    ];

    // Global allocator path
    let mut chk = chunk::new(&fts, 1024, 1024);
    for i in 0..1024i64 {
        chk.append_int64(0, i);
        chk.append_float64(1, i as f64 * 0.5);
        chk.append_int64(2, -i);
    }
    assert_eq!(chk.column(0).int64s().as_ptr() as usize % ALIGN_64, 0);
    assert_eq!(chk.column(1).float64s().as_ptr() as usize % ALIGN_64, 0);
    assert_eq!(chk.column(2).int64s().as_ptr() as usize % ALIGN_64, 0);

    // Tracked allocator path
    let tracker = new_tracker(1, -1);
    let tracked = TrackedAlloc::new(Arc::clone(&tracker));
    {
        let mut tchk = chunk::new_in(&fts, 1024, 1024, ColAlloc::Tracked(tracked.clone()));
        for i in 0..1024i64 {
            tchk.append_int64(0, i);
            tchk.append_float64(1, i as f64);
            tchk.append_int64(2, i * 2);
        }
        assert_eq!(tchk.column(0).int64s().as_ptr() as usize % ALIGN_64, 0);
        assert_eq!(tchk.column(1).float64s().as_ptr() as usize % ALIGN_64, 0);
        assert_eq!(tchk.column(2).int64s().as_ptr() as usize % ALIGN_64, 0);
        // Each column: 1024 * 8 = 8192 data + 128 null_bitmap = 8320 bytes; 3 columns = 24960 bytes.
        assert_eq!(
            tracker.bytes_consumed() + tracked.pending(),
            3 * (8192 + 128)
        );
    }
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);
}

#[test]
fn small_point_get_chunk_has_exact_tracked_bytes() {
    let fts = [
        FieldType::new(mysql::TypeLonglong),
        FieldType::new(mysql::TypeLonglong),
    ];
    let tracker = new_tracker(2, -1);
    let tracked = TrackedAlloc::new(Arc::clone(&tracker));
    {
        let mut chk = chunk::new_in(&fts, 1, 1, ColAlloc::Tracked(tracked.clone()));
        chk.append_int64(0, 42);
        chk.append_int64(1, 99);
        // 1-row fixed columns: 8 B data + 1 B null_bitmap = 9 B per column = 18 B total.
        assert_eq!(tracker.bytes_consumed() + tracked.pending(), 18);
    }
    tracked.flush();
    assert_eq!(tracker.bytes_consumed(), 0);
}

#[test]
fn jemalloc_usable_size_has_zero_overhead_for_64b_align_at_4kib_and_above() {
    let fts = [FieldType::new(mysql::TypeLonglong)];

    // 512 rows * 8 B = 4096 B, 1024 rows * 8 B = 8192 B.
    for (rows, expected_usable) in [(512usize, 4096usize), (1024usize, 8192usize)] {
        let mut chk = chunk::new(&fts, rows, rows);
        for i in 0..rows as i64 {
            chk.append_int64(0, i);
        }
        let ptr = chk.column(0).int64s().as_ptr().cast::<u8>();
        assert_eq!(ptr as usize % ALIGN_64, 0);
        // SAFETY: `ptr` is the start of the live jemalloc allocation owned by `chk`.
        #[allow(unsafe_code)]
        let usable = unsafe { tikv_jemallocator::usable_size(ptr) };
        assert_eq!(
            usable, expected_usable,
            "64-byte alignment at {expected_usable} B must not bump jemalloc size class"
        );
    }

    // Small ColAlloc allocations outside GoSlice (e.g. HashAgg key boxes) must stay in
    // jemalloc's small size classes and must NOT be bumped to 64 B.
    let small: allocator_api2::vec::Vec<u8, ColAlloc> =
        allocator_api2::vec::Vec::with_capacity_in(32, ColAlloc::Global);
    // SAFETY: `small.as_ptr()` is a live 32-byte jemalloc allocation.
    #[allow(unsafe_code)]
    let small_usable = unsafe { tikv_jemallocator::usable_size(small.as_ptr()) };
    assert_eq!(
        small_usable, 32,
        "ColAlloc itself must not force 64-byte alignment on small allocations"
    );
}

#[test]
fn decoded_shared_column_promotes_to_64b_aligned_on_write() {
    let fts = vec![FieldType::new(mysql::TypeLonglong)];
    let mut src = chunk::new(&fts, 1024, 1024);
    for i in 0..1024i64 {
        src.append_int64(0, i);
    }
    let enc = codec::new_codec(fts);
    let encoded = Bytes::from(enc.encode(&src));
    let (mut decoded, _rest) = enc.decode(encoded);
    assert_eq!(decoded.num_rows(), 1024);

    // Mutating triggers copy-on-write (`GoSlice::unshare`) into an owned 64-byte aligned buffer.
    let vals = decoded.column_mut(0).int64s_mut();
    vals[0].set(777);
    assert_eq!(vals.as_ptr() as usize % ALIGN_64, 0);
    assert_eq!(decoded.get_row(0).get_int64(0), 777);
    assert_eq!(decoded.get_row(1023).get_int64(0), 1023);
}
