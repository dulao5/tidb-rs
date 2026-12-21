//! Multi-threaded microbenchmark for `RemoteTopSqlReporter::register_sql` /
//! `NormalizedSqlMap::register` lock-free read fast path (`D14.3` T-3b).
//!
//! Run with:
//! `cargo bench -p tidb-observe --bench topsql_register`

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use tidb_observe::topsql::reporter::new_remote_top_sql_reporter;

const OPS_PER_THREAD: usize = 1_000_000;

fn run_case(label: &str, num_digests: usize, threads: usize) {
    let reporter = new_remote_top_sql_reporter(
        Arc::new(|s: &str| Ok(s.to_owned())),
        Arc::new(|b: &[u8]| String::from_utf8_lossy(b).into_owned()),
    );
    let digests: Arc<Vec<[u8; 32]>> = Arc::new(
        (0..num_digests)
            .map(|i| {
                let mut d = [0u8; 32];
                d[..8].copy_from_slice(&(i as u64).to_le_bytes());
                d[31] = (i & 0xff) as u8;
                d
            })
            .collect(),
    );
    let sql = b"select * from sbtest1 where id = ?";

    // Warm up so all digests are registered and promoted into the lock-free read maps.
    for _ in 0..8 {
        for d in digests.iter() {
            reporter.register_sql(d, sql, false);
        }
    }

    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let rep = Arc::clone(&reporter);
        let digs = Arc::clone(&digests);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let n = digs.len();
            let mut idx = tid % n;
            bar.wait();
            let start = Instant::now();
            for _ in 0..OPS_PER_THREAD {
                rep.register_sql(&digs[idx], sql, false);
                idx += 1;
                if idx == n {
                    idx = 0;
                }
            }
            start.elapsed()
        }));
    }

    let mut total_ns = 0u128;
    let mut max_ns = 0u128;
    for h in handles {
        let elapsed = h.join().expect("bench worker panicked").as_nanos();
        total_ns += elapsed;
        max_ns = max_ns.max(elapsed);
    }
    let avg_ns_per_op = (total_ns as f64) / ((threads * OPS_PER_THREAD) as f64);
    let wall_ns_per_op = (max_ns as f64) / (OPS_PER_THREAD as f64);
    println!(
        "{label:<22} | {threads:>7} | {avg_ns_per_op:>10.2} ns/op | {wall_ns_per_op:>11.2} ns/op"
    );
}

fn main() {
    println!("Top SQL register_sql multi-threaded microbenchmark ({OPS_PER_THREAD} ops/thread)");
    println!("{:-<66}", "");
    println!(
        "{:<22} | {:>7} | {:>16} | {:>17}",
        "workload", "threads", "avg per-thread", "max wall/op"
    );
    println!("{:-<66}", "");
    for threads in [1usize, 4, 10] {
        run_case("200 hot digests", 200, threads);
    }
    for threads in [1usize, 4, 10] {
        run_case("1 hot digest (skew)", 1, threads);
    }
}
