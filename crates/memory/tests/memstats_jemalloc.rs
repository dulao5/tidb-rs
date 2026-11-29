//! Verifies that `memstats::force_read_mem_stats().heap_inuse` tracks jemalloc `stats.allocated`
//! (rising on live allocation and dropping immediately upon free, even if jemalloc retains
//! dirty/muzzy pages in `stats.resident` / `MemStats.sys`).

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[test]
fn heap_inuse_tracks_jemalloc_allocated_and_drops_on_free() {
    use tidb_memory::memstats::force_read_mem_stats;

    let before = force_read_mem_stats();
    let alloc_bytes: usize = 64 << 20; // 64 MiB

    let mut buf = vec![0u8; alloc_bytes];
    // Touch every page so jemalloc and the OS commit all backing pages.
    for i in (0..buf.len()).step_by(4096) {
        buf[i] = (i & 0xff) as u8;
    }
    std::hint::black_box(&buf);

    let during = force_read_mem_stats();
    assert_eq!(
        during.heap_inuse, during.heap_alloc,
        "heap_inuse must mirror jemalloc stats.allocated"
    );
    assert!(
        during.heap_inuse >= before.heap_inuse + (60 << 20),
        "expected heap_inuse to increase by >=60 MiB: before={}, during={}",
        before.heap_inuse,
        during.heap_inuse
    );

    drop(buf);

    let after = force_read_mem_stats();
    println!(
        "jemalloc memstats (bytes): before(allocated={}, resident={}), during(allocated={}, resident={}), after(allocated={}, resident={})",
        before.heap_inuse, before.sys, during.heap_inuse, during.sys, after.heap_inuse, after.sys
    );
    assert_eq!(after.heap_inuse, after.heap_alloc);
    assert!(
        after.heap_inuse + (60 << 20) <= during.heap_inuse,
        "expected heap_inuse (jemalloc allocated) to drop by >=60 MiB immediately after free: during={}, after={}, sys_after={}",
        during.heap_inuse,
        after.heap_inuse,
        after.sys
    );
}
