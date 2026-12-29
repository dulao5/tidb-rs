//! Memory freed by threads that then stay idle goes back to the operating system (Go's runtime has
//! a background scavenger for this). Without jemalloc's background threads an arena returns its
//! free pages only while its own threads allocate, so a server kept the memory of large queries.
//!
//! Linux only: jemalloc has no background threads on macOS.
#![cfg(target_os = "linux")]

use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use tikv_jemalloc_ctl::{epoch, raw, stats};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const THREADS: usize = 4;
const BYTES_PER_THREAD: usize = 64 << 20;
const TOTAL: usize = THREADS * BYTES_PER_THREAD;

fn resident() -> usize {
    epoch::advance().unwrap();
    stats::resident::read().unwrap()
}

#[expect(
    clippy::disallowed_methods,
    reason = "std::thread::sleep: a plain thread waits, there is no runtime to block"
)]
#[test]
fn memory_freed_by_idle_threads_is_returned() {
    tidb_prof_conf::ensure_linked();
    // One second instead of ten, for arenas created from now on: only to keep the test short.
    // SAFETY: `arenas.dirty_decay_ms` is a writable ssize_t.
    unsafe { raw::write(b"arenas.dirty_decay_ms\0", 1000_isize) }.unwrap();

    let before = resident();
    let filled = Arc::new(Barrier::new(THREADS + 1));
    let measured = Arc::new(Barrier::new(THREADS + 1));
    let freed = Arc::new(Barrier::new(THREADS + 1));
    let exit = Arc::new(Barrier::new(THREADS + 1));
    let threads: Vec<_> = (0..THREADS)
        .map(|_| {
            let (filled, measured) = (filled.clone(), measured.clone());
            let (freed, exit) = (freed.clone(), exit.clone());
            std::thread::spawn(move || {
                // Blocks of 16 KiB, as chunk columns have.
                let blocks: Vec<Vec<u8>> = (0..BYTES_PER_THREAD >> 14)
                    .map(|_| vec![1; 1 << 14])
                    .collect();
                filled.wait();
                measured.wait(); // keep the blocks until the peak has been read
                drop(blocks);
                freed.wait();
                exit.wait(); // idle, as a pool's thread without work
            })
        })
        .collect();
    filled.wait();
    let peak = resident();
    assert!(peak >= before + TOTAL, "before {before}, peak {peak}");
    measured.wait();
    freed.wait();

    let start = Instant::now();
    let mut now = resident();
    while now > before + TOTAL / 4 && start.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(100));
        now = resident();
    }
    exit.wait();
    for t in threads {
        t.join().unwrap();
    }
    assert!(
        now <= before + TOTAL / 4,
        "still resident 20 s after the threads freed it: before {before}, peak {peak}, now {now}"
    );
}
