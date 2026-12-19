//! Comprehensive SP4 acceptance, concurrency, generation-race, and `Topology::Steal` stress tests
//! for `RowContainer`, `SortedRowContainer`, `SpillDiskAction`, `SortAndSpillDiskAction`,
//! `RowContainerReader`, and `Iterator4RowContainer` (`specs/D01.10-spill/spec.md` §4 Part 4).

use std::fs;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeVarchar};
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, PanicOnExceed};
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_memory::tracker::{LabelForSession, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_runtime::blocking::{BlockingConfig, BlockingKind, BlockingPool};
use tidb_runtime::pool::{Runtime, RuntimeConfig, Topology};
use tidb_types::field_type::new_field_type;

use crate::chunk::{Chunk, new_chunk_with_capacity};
use crate::compare::get_compare_func;
use crate::iterator::new_iterator4_row_container;
use crate::list::RowPtr;
use crate::row_container::{
    ContainerPhase, ContainerRow, ErrCannotAddBecauseSortedMsg, SpillStatus, new_row_container,
    new_row_container_in_dir, new_sorted_row_container_in_dir,
};
use crate::row_container_reader::{new_row_container_reader, new_row_container_reader_async};

struct QuotaErrAction {
    base: BaseOOMAction,
}

impl QuotaErrAction {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            base: BaseOOMAction::default(),
        })
    }
}

impl ActionOnExceed for QuotaErrAction {
    fn action(&self, _t: &Arc<Tracker>) -> Result<(), Error> {
        Err(Error::plain("Out Of Quota For Local Temporary Space!"))
    }
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a);
    }
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }
    fn get_priority(&self) -> i64 {
        0
    }
    fn set_finished(&self) {
        self.base.set_finished();
    }
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

fn kv_fields() -> Vec<FieldType> {
    vec![new_field_type(TypeLonglong), new_field_type(TypeVarchar)]
}

fn make_kv_chunk(fts: &[FieldType], start: i64, count: usize, payload_len: usize) -> Chunk {
    let mut chk = new_chunk_with_capacity(fts, count);
    let pad = "v".repeat(payload_len);
    for i in 0..count {
        let k = start + i as i64;
        chk.append_int64(0, k);
        let s = format!("k{k:06}-{pad}");
        chk.append_string(1, s.as_bytes());
    }
    chk
}

fn make_int_chunk(vals: &[i64]) -> Chunk {
    let fts = [new_field_type(TypeLonglong)];
    let mut chk = new_chunk_with_capacity(&fts, vals.len().max(1));
    for &v in vals {
        chk.append_int64(0, v);
    }
    chk
}

#[tokio::test]
async fn row_container_write_phase_async_spill_plain_and_encrypted() {
    let fts = kv_fields();
    let pool = BlockingPool::new(BlockingConfig { spill: 4, other: 2 });

    for encrypt in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut rc = new_row_container_in_dir(fts.clone(), 8, dir.path(), encrypt);
        let sess = new_tracker(LabelForSession, 4096);
        let disk_parent = new_tracker(LabelForSession, -1);
        rc.get_mem_tracker().attach_to(&sess).unwrap();
        rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
        let action = rc.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

        // Add chunks via add_async: crosses 4 KiB quota, triggers NeedSpill -> async spill,
        // then subsequent chunks append directly to disk via BlockingPool.
        for c in 0..6usize {
            let chk = make_kv_chunk(&fts, (c * 8) as i64, 8, 128);
            rc.add_async(chk, Some(&pool)).await.unwrap();
        }
        assert!(
            rc.already_spilled_safe_for_test(),
            "encrypt={encrypt}: container must have spilled"
        );
        assert_eq!(rc.num_chunks(), 6);
        assert_eq!(rc.num_row(), 48);
        assert_eq!(rc.num_rows_of_chunk(0), 8);
        assert_eq!(rc.get_mem_tracker().bytes_consumed(), 0);
        assert!(rc.get_mem_tracker().max_consumed() > 0);
        assert!(disk_parent.bytes_consumed() > 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);

        // Verify GetChunk, GetRow, GetRowAndAppendToChunkIfInDisk, GetRowAndAlwaysAppendToChunk.
        let c3 = rc.get_chunk(3).unwrap();
        assert_eq!(c3.num_rows(), 8);
        assert_eq!(c3.get_row(2).get_int64(0), 26);

        let rh = rc
            .get_row(RowPtr {
                chk_idx: 5,
                row_idx: 7,
            })
            .unwrap();
        assert_eq!(rh.row().get_int64(0), 47);

        let mut buf: Option<Chunk> = None;
        for row_idx in 0..4u32 {
            match rc
                .get_row_and_append_to_chunk_if_in_disk(
                    RowPtr {
                        chk_idx: 1,
                        row_idx,
                    },
                    buf.take(),
                )
                .unwrap()
            {
                ContainerRow::InDisk { row_idx: idx, chk } => {
                    assert_eq!(idx, row_idx as usize);
                    assert_eq!(chk.get_row(idx).get_int64(0), 8 + row_idx as i64);
                    buf = Some(chk);
                }
                ContainerRow::InMemory { .. } => panic!("expected InDisk after spill"),
            }
        }
        assert_eq!(buf.as_ref().unwrap().num_rows(), 4);

        let (idx, always_chk) = rc
            .get_row_and_always_append_to_chunk(
                RowPtr {
                    chk_idx: 2,
                    row_idx: 3,
                },
                buf,
            )
            .unwrap();
        assert_eq!(idx, 4);
        assert_eq!(always_chk.get_row(idx).get_int64(0), 19);

        // Reset unlinks spill files, zeroes disk_tracker, advances generation, returns to Write.
        let gen_before = rc.generation();
        rc.reset().unwrap();
        assert_eq!(rc.generation(), gen_before + 1);
        assert_eq!(rc.phase(), ContainerPhase::Write);
        assert!(!rc.already_spilled_safe_for_test());
        assert_eq!(rc.num_row(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        // Re-populate and spill again after Reset, then Drop without close().
        for c in 0..4usize {
            let chk = make_kv_chunk(&fts, (100 + c * 8) as i64, 8, 128);
            rc.add_async(chk, Some(&pool)).await.unwrap();
        }
        assert!(rc.already_spilled_safe_for_test());
        drop(rc);
        assert_eq!(sess.bytes_consumed(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn row_container_readonly_concurrent_readers_and_blocking_offload() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_path_buf();

    rt.block_on(async move {
        let fts = kv_fields();
        let mut rc = new_row_container_in_dir(fts.clone(), 16, &dir_path, true);
        let sess = new_tracker(LabelForSession, 128 << 10);
        let disk_parent = new_tracker(LabelForSession, -1);
        rc.get_mem_tracker().attach_to(&sess).unwrap();
        rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
        let action = rc.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

        for c in 0..12usize {
            rc.add(make_kv_chunk(&fts, (c * 16) as i64, 16, 128))
                .unwrap();
        }
        assert!(!rc.already_spilled_safe_for_test());

        rc.mark_read_only(Some((
            pool.blocking().clone(),
            tokio::runtime::Handle::current(),
        )));
        assert_eq!(rc.phase(), ContainerPhase::ReadOnly);

        // Spawn 4 concurrent reader tasks using shallow copies while external memory pressure
        // triggers ReadOnly background spill offload mid-read.
        let mut readers = Vec::new();
        for _ in 0..4 {
            let copy = rc.shallow_copy_with_new_mutex();
            readers.push(tokio::spawn(async move {
                for c in 0..12usize {
                    let chk = copy.get_chunk(c).unwrap();
                    assert_eq!(chk.num_rows(), 16);
                    for r in 0..16usize {
                        assert_eq!(chk.get_row(r).get_int64(0), (c * 16 + r) as i64);
                    }
                    let rh = copy
                        .get_row(RowPtr {
                            chk_idx: c as u32,
                            row_idx: 7,
                        })
                        .unwrap();
                    assert_eq!(rh.row().get_int64(0), (c * 16 + 7) as i64);
                    tokio::task::yield_now().await;
                }
            }));
        }

        // External operator pushes session over 128 KiB quota -> non-blocking try_spawn_blocking!
        let ext = new_tracker(901, -1);
        ext.attach_to(&sess).unwrap();
        ext.consume(120 << 10).unwrap();

        for h in readers {
            h.await.unwrap();
        }
        action.wait_for_in_flight_async().await;
        assert!(rc.already_spilled_safe_for_test());
        assert_eq!(rc.get_mem_tracker().bytes_consumed(), 0);
        assert!(disk_parent.bytes_consumed() > 0);

        let _ = ext.replace_bytes_used(0);
        let _ = ext.detach();
        rc.close_async().await.unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);
    });
}

#[test]
fn row_container_readonly_inline_fallback_and_full_slot_queueing_and_dead_runtime() {
    let fts = kv_fields();

    // 1. mark_read_only(None) executes bounded inline fallback synchronously (no Tokio runtime).
    {
        let dir = tempfile::tempdir().unwrap();
        let mut rc = new_row_container_in_dir(fts.clone(), 8, dir.path(), false);
        let sess = new_tracker(LabelForSession, 64 << 10);
        rc.get_mem_tracker().attach_to(&sess).unwrap();
        let action = rc.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));
        for c in 0..4usize {
            rc.add(make_kv_chunk(&fts, (c * 8) as i64, 8, 128)).unwrap();
        }
        rc.mark_read_only(None);

        let ext = new_tracker(902, -1);
        ext.attach_to(&sess).unwrap();
        ext.consume(62 << 10).unwrap();
        assert!(
            rc.already_spilled_safe_for_test(),
            "mark_read_only(None) must complete inline fallback"
        );
        assert_eq!(rc.get_mem_tracker().bytes_consumed(), 0);
        let _ = ext.replace_bytes_used(0);
        let _ = ext.detach();
        rc.close().unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    // 2. Shut-down Tokio runtime dropping job closure: InFlightGuard resets status without hanging.
    {
        let dir = tempfile::tempdir().unwrap();
        let mut rc = new_row_container_in_dir(fts.clone(), 8, dir.path(), false);
        let sess = new_tracker(LabelForSession, 1);
        rc.get_mem_tracker().attach_to(&sess).unwrap();
        let action = rc.action_spill_for_test();
        rc.add(make_kv_chunk(&fts, 0, 8, 64)).unwrap();

        let dead_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dead_handle = dead_rt.handle().clone();
        drop(dead_rt);

        let bpool = BlockingPool::new(BlockingConfig { spill: 2, other: 2 });
        rc.mark_read_only(Some((bpool, dead_handle)));
        action.action(&sess).unwrap();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_millis(300), rc.close_async())
                .await
                .expect("close_async hung after dropped ReadOnly spill job")
                .unwrap();
        });
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    // 3. All BlockingKind::Spill slots busy -> queues asynchronously without blocking try_action.
    {
        let rt = Runtime::new(RuntimeConfig {
            topology: Topology::Steal,
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        rt.block_on(async move {
            let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, false);
            let sess = new_tracker(LabelForSession, 64 << 10);
            rc.get_mem_tracker().attach_to(&sess).unwrap();
            let action = rc.action_spill_for_test();
            sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));
            for c in 0..4usize {
                rc.add(make_kv_chunk(&fts, (c * 8) as i64, 8, 128)).unwrap();
            }

            let bpool = BlockingPool::new(BlockingConfig { spill: 1, other: 2 });
            let handle = tokio::runtime::Handle::current();
            rc.mark_read_only(Some((bpool.clone(), handle.clone())));

            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let started_bg = Arc::clone(&started);
            let release_bg = Arc::clone(&release);
            let holder = tokio::spawn(async move {
                bpool
                    .spawn_blocking(BlockingKind::Spill, move || {
                        started_bg.notify_one();
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "test: runs on dedicated BlockingPool thread"
                        )]
                        handle.block_on(release_bg.notified());
                    })
                    .await
                    .unwrap();
            });
            started.notified().await;

            let ext = new_tracker(903, -1);
            ext.attach_to(&sess).unwrap();
            let t0 = Instant::now();
            ext.consume(62 << 10).unwrap();
            assert!(
                t0.elapsed() < Duration::from_millis(100),
                "action() must not block try_action when spill slots are full"
            );
            assert_eq!(action.status(), SpillStatus::InSpilling);

            release.notify_one();
            holder.await.unwrap();
            action.wait_for_in_flight_async().await;
            assert!(rc.already_spilled_safe_for_test());
            assert_eq!(
                rc.get_row(RowPtr {
                    chk_idx: 2,
                    row_idx: 5
                })
                .unwrap()
                .row()
                .get_int64(0),
                21
            );

            let _ = ext.replace_bytes_used(0);
            let _ = ext.detach();
            rc.close_async().await.unwrap();
            assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);
        });
    }
}

#[tokio::test]
async fn sorted_row_container_threshold_sort_spill_and_sql_killer() {
    let fts = vec![new_field_type(TypeLonglong)];
    let pool = BlockingPool::new(BlockingConfig { spill: 4, other: 2 });

    // 1. <= 10% of quota must NOT spill and must fall back to PanicOnExceed (8175).
    {
        let dir = tempfile::tempdir().unwrap();
        let killer = SqlKiller::new();
        killer.conn_id.store(41, Ordering::SeqCst);
        let sess = new_tracker(LabelForSession, 1 << 20);
        sess.is_root_tracker_of_sess.store(true, Ordering::SeqCst);
        sess.set_killer(Some(Arc::clone(&killer)));
        sess.set_action_on_exceed(Some(PanicOnExceed::new(Some(Arc::clone(&killer)), 41)));

        let mut src = new_sorted_row_container_in_dir(
            fts.clone(),
            16,
            vec![false],
            vec![0],
            vec![get_compare_func(&fts[0])],
            dir.path(),
            false,
        );
        src.get_mem_tracker().attach_to(&sess).unwrap();
        let action = src.action_spill();
        sess.fallback_old_and_set_new_action(Some(action as ActionRef));

        let ext = new_tracker(904, -1);
        ext.attach_to(&sess).unwrap();
        ext.consume(1_048_500).unwrap();

        let err = src
            .add(make_int_chunk(&[3, 1, 2]))
            .expect_err("<= 10% SortedRowContainer must fall back to 8175");
        assert_eq!(err.code(), 8175);
        assert!(!src.already_spilled_safe_for_test());

        let _ = ext.replace_bytes_used(0);
        let _ = ext.detach();
        src.close().unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
    }

    // 2. > 10% of quota sorts and spills cleanly; Add after Sort returns ErrCannotAddBecauseSorted.
    {
        let dir = tempfile::tempdir().unwrap();
        let sess = new_tracker(LabelForSession, 2000);
        let disk_parent = new_tracker(LabelForSession, -1);
        let mut src = new_sorted_row_container_in_dir(
            fts.clone(),
            20,
            vec![false],
            vec![0],
            vec![get_compare_func(&fts[0])],
            dir.path(),
            true,
        );
        src.get_mem_tracker().attach_to(&sess).unwrap();
        src.get_disk_tracker().attach_to(&disk_parent).unwrap();
        let action = src.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(action as ActionRef));

        // Add unsorted chunks so total > 2000 B (and > 10% of quota).
        for c in 0..8i64 {
            let vals: Vec<i64> = (0..20).map(|i| (7 - c) * 20 + (19 - i)).collect();
            src.add_async(make_int_chunk(&vals), Some(&pool))
                .await
                .unwrap();
            if src.already_spilled_safe_for_test() {
                break;
            }
        }
        assert!(src.already_spilled_safe_for_test());
        let n = src.num_row();
        assert!(n >= 20);

        let mut prev = i64::MIN;
        let mut out_buf: Option<Chunk> = None;
        for i in 0..n {
            let r = src.get_sorted_row(i).unwrap();
            let v = r.row().get_int64(0);
            assert!(v >= prev, "sorted order violated: {v} < {prev}");
            prev = v;
            let (idx, chk) = src
                .get_sorted_row_and_always_append_to_chunk(i, out_buf.take())
                .unwrap();
            assert_eq!(chk.get_row(idx).get_int64(0), v);
            out_buf = Some(chk);
        }

        let err = src
            .add(make_int_chunk(&[999]))
            .expect_err("Add after Sort must fail");
        assert!(
            err.to_string().contains(ErrCannotAddBecauseSortedMsg),
            "unexpected err: {err}"
        );

        src.reset().unwrap();
        assert!(!src.already_spilled_safe_for_test());
        assert_eq!(src.num_row(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        src.close().unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
    }

    // 3. SqlKiller triggered during Sort (`SignalCheckpointForSort` = 10,240 comparisons) aborts cleanly.
    {
        let dir = tempfile::tempdir().unwrap();
        let killer = SqlKiller::new();
        killer.conn_id.store(42, Ordering::SeqCst);
        let sess = new_tracker(LabelForSession, -1);
        sess.is_root_tracker_of_sess.store(true, Ordering::SeqCst);
        sess.set_killer(Some(Arc::clone(&killer)));

        let mut src = new_sorted_row_container_in_dir(
            fts.clone(),
            256,
            vec![false],
            vec![0],
            vec![get_compare_func(&fts[0])],
            dir.path(),
            false,
        );
        src.get_mem_tracker().attach_to(&sess).unwrap();

        // Insert 2,000 pseudo-random rows -> O(N log N) > 15,000 comparisons > SignalCheckpointForSort (10,240).
        let mut rng: u64 = 0x1234_5678_9abc_def0;
        for _ in 0..10 {
            let mut vals = Vec::with_capacity(200);
            for _ in 0..200 {
                rng = rng
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                vals.push((rng >> 16) as i64);
            }
            src.add(make_int_chunk(&vals)).unwrap();
        }
        killer.send_kill_signal(QueryInterrupted);
        let err = src
            .sort()
            .expect_err("Sort must abort with kill error at SignalCheckpointForSort");
        assert_eq!(
            err.code(),
            1317,
            "expected QueryInterrupted (1317), got: {err}"
        );
        src.close().unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
    }
}

#[tokio::test]
async fn row_container_reader_and_iterator_cover_spill_early_close_empty_chunks_and_errors() {
    let fts = kv_fields();
    let dir = tempfile::tempdir().unwrap();

    // 1. RowContainerReader: sync + async in-memory & spilled + early close without deadlock.
    {
        let mut rc = new_row_container_in_dir(fts.clone(), 8, dir.path(), true);
        for c in 0..10usize {
            rc.add(make_kv_chunk(&fts, (c * 8) as i64, 8, 64)).unwrap();
        }
        rc.spill_to_disk();
        assert!(rc.already_spilled_safe_for_test());

        // Sync full scan.
        let mut reader = new_row_container_reader(&rc);
        let mut got = Vec::new();
        while reader.current() != reader.end() {
            got.push(reader.current().get_int64(0));
            reader.next();
        }
        reader.close();
        assert!(reader.error().is_none());
        assert_eq!(got, (0..80i64).collect::<Vec<_>>());

        // Sync early close after 5 rows (channel full -> must not deadlock).
        let mut early = new_row_container_reader(&rc);
        for i in 0..5i64 {
            assert_eq!(early.current().get_int64(0), i);
            early.next();
        }
        early.close();
        assert!(early.error().is_none());

        // Async NoSteal-safe scan with BlockingPool.
        let bpool = BlockingPool::new(BlockingConfig { spill: 2, other: 2 });
        let mut async_reader =
            new_row_container_reader_async(&rc, Some((bpool, tokio::runtime::Handle::current())))
                .await;
        let mut async_got = Vec::new();
        while async_reader.current() != async_reader.end() {
            async_got.push(async_reader.current().get_int64(0));
            async_reader.next_async().await;
        }
        async_reader.close_async().await;
        assert!(async_reader.error().is_none());
        assert_eq!(async_got, (0..80i64).collect::<Vec<_>>());

        rc.close().unwrap();
    }

    // 2. Iterator4RowContainer: empty container, selection vectors, and spilled scan.
    {
        let int_fts = vec![new_field_type(TypeLonglong)];
        let mut rc = new_row_container_in_dir(int_fts, 4, dir.path(), false);
        // Empty container iteration.
        let mut empty_it = new_iterator4_row_container(&rc);
        let end = empty_it.end();
        assert_eq!(empty_it.len(), 0);
        assert!(empty_it.is_empty());
        assert_eq!(empty_it.current(), end);
        assert_eq!(empty_it.begin(), end);
        assert_eq!(empty_it.next(), end);
        assert!(empty_it.error().is_none());

        let mut c0 = make_int_chunk(&[10, 11, 12, 13]);
        c0.set_sel(Some(vec![0, 2]));
        rc.add(c0).unwrap();
        let mut c1 = make_int_chunk(&[20, 21, 22, 23]);
        c1.set_sel(Some(vec![1, 3]));
        rc.add(c1).unwrap();

        // In-memory iteration.
        let mut it = new_iterator4_row_container(&rc);
        assert_eq!(it.len(), 4);
        let mut vals = Vec::new();
        it.begin();
        while it.current() != it.end() {
            vals.push(it.current().get_int64(0));
            it.next();
        }
        assert!(it.error().is_none());
        assert_eq!(vals, vec![10, 12, 21, 23]);

        // Spilled iteration.
        rc.spill_to_disk();
        let mut it2 = new_iterator4_row_container(&rc);
        let mut vals2 = Vec::new();
        it2.begin();
        while it2.current() != it2.end() {
            vals2.push(it2.current().get_int64(0));
            it2.next();
        }
        assert!(it2.error().is_none());
        assert_eq!(vals2, vec![10, 12, 21, 23]);
        it2.reach_end();
        assert_eq!(it2.current(), it2.end());

        rc.close().unwrap();
    }

    // 3. spill_error propagation through RowContainerReader AND Iterator4RowContainer.
    {
        let mut rc = new_row_container_in_dir(fts.clone(), 8, dir.path(), false);
        let disk_parent = new_tracker(LabelForSession, 128);
        disk_parent.set_action_on_exceed(Some(QuotaErrAction::new()));
        rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
        for c in 0..4usize {
            rc.add(make_kv_chunk(&fts, (c * 8) as i64, 8, 128)).unwrap();
        }
        rc.spill_to_disk();
        // Spill failed due to disk quota: temp files must be cleaned and disk_tracker == 0,
        // while spill_error is recorded and propagated to every reader.
        assert!(!rc.already_spilled_safe_for_test());
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        let err = rc.get_chunk(0).expect_err("must return spill_error");
        assert!(
            err.to_string()
                .contains("Out Of Quota For Local Temporary Space!")
        );

        let mut reader = new_row_container_reader(&rc);
        assert_eq!(reader.current(), reader.end());
        reader.close();
        assert!(
            reader
                .error()
                .expect("reader must propagate spill_error")
                .to_string()
                .contains("Out Of Quota For Local Temporary Space!")
        );

        let mut it = new_iterator4_row_container(&rc);
        let end = it.end();
        assert_eq!(it.begin(), end);
        assert!(
            it.error()
                .expect("iterator must propagate spill_error")
                .to_string()
                .contains("Out Of Quota For Local Temporary Space!")
        );

        rc.close().unwrap();
    }
}

/// D01.10 §4 Part 4 acceptance test 2(a): concurrent generation races (`reset` / `mark_write` /
/// `close` / `Drop`) while a ReadOnly background `try_spawn_blocking` spill is in flight.
/// Verifies: old-generation spill never overwrites new-generation data, old-generation `spill_error`
/// never poisons new generation, `disk_tracker == 0`, `mem_tracker == 0`, 0 leaked temp files.
#[test]
fn row_container_generation_races_reset_mark_write_close_and_error_isolation() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_path_buf();
    let fts = kv_fields();

    rt.block_on(async move {
        // Subcase A: generation N spill in flight (held behind 1-slot BlockingPool) races with
        // reset() + new data in generation N+1. Generation N must discard its file and leave N+1 intact.
        {
            let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, false);
            let sess = new_tracker(LabelForSession, 64 << 10);
            let disk_parent = new_tracker(LabelForSession, -1);
            rc.get_mem_tracker().attach_to(&sess).unwrap();
            rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
            let action = rc.action_spill_for_test();
            sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

            for c in 0..4usize {
                rc.add(make_kv_chunk(&fts, (c * 8) as i64, 8, 128)).unwrap();
            }

            let bpool = BlockingPool::new(BlockingConfig { spill: 1, other: 2 });
            let handle = tokio::runtime::Handle::current();
            rc.mark_read_only(Some((bpool.clone(), handle.clone())));

            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let started_bg = Arc::clone(&started);
            let release_bg = Arc::clone(&release);
            let holder = tokio::spawn(async move {
                bpool
                    .spawn_blocking(BlockingKind::Spill, move || {
                        started_bg.notify_one();
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "test: runs on dedicated BlockingPool thread"
                        )]
                        handle.block_on(release_bg.notified());
                    })
                    .await
                    .unwrap();
            });
            started.notified().await;

            // Trigger gen 0 ReadOnly spill (queued in flight).
            let ext = new_tracker(910, -1);
            ext.attach_to(&sess).unwrap();
            ext.consume(62 << 10).unwrap();
            assert_eq!(action.status(), SpillStatus::InSpilling);

            // Reset -> advances to gen 1 and inserts brand-new data (keys 1000..1008).
            rc.reset().unwrap();
            assert_eq!(rc.generation(), 1);
            assert_eq!(rc.phase(), ContainerPhase::Write);
            let _ = ext.replace_bytes_used(0);
            rc.add(make_kv_chunk(&fts, 1000, 8, 32)).unwrap();

            // Release gen 0 spill job and wait for it to finish.
            release.notify_one();
            holder.await.unwrap();
            action.wait_for_in_flight_async().await;

            // Gen 1 must still be in memory with keys 1000..1008 and 0 disk files!
            assert!(!rc.already_spilled_safe_for_test());
            assert_eq!(rc.num_row(), 8);
            assert_eq!(rc.get_chunk(0).unwrap().get_row(0).get_int64(0), 1000);
            assert_eq!(disk_parent.bytes_consumed(), 0);
            assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);

            let _ = ext.detach();
            rc.close_async().await.unwrap();
            assert_eq!(sess.bytes_consumed(), 0);
        }

        // Subcase B: gen 0 ReadOnly spill hits disk quota error AFTER mark_write() advanced to
        // gen 1 -> old-generation spill_error must NOT poison gen 1.
        {
            let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, false);
            let sess = new_tracker(LabelForSession, 64 << 10);
            let disk_parent = new_tracker(LabelForSession, 128);
            disk_parent.set_action_on_exceed(Some(QuotaErrAction::new()));
            rc.get_mem_tracker().attach_to(&sess).unwrap();
            rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
            let action = rc.action_spill_for_test();
            sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

            for c in 0..4usize {
                rc.add(make_kv_chunk(&fts, (c * 8) as i64, 8, 128)).unwrap();
            }

            let bpool = BlockingPool::new(BlockingConfig { spill: 1, other: 2 });
            let handle = tokio::runtime::Handle::current();
            rc.mark_read_only(Some((bpool.clone(), handle.clone())));

            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let started_bg = Arc::clone(&started);
            let release_bg = Arc::clone(&release);
            let holder = tokio::spawn(async move {
                bpool
                    .spawn_blocking(BlockingKind::Spill, move || {
                        started_bg.notify_one();
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "test: runs on dedicated BlockingPool thread"
                        )]
                        handle.block_on(release_bg.notified());
                    })
                    .await
                    .unwrap();
            });
            started.notified().await;

            let ext = new_tracker(911, -1);
            ext.attach_to(&sess).unwrap();
            ext.consume(62 << 10).unwrap();

            // Switch back to Write (gen 1) and add fresh rows before gen 0 runs and fails.
            rc.mark_write().unwrap();
            assert_eq!(rc.generation(), 1);
            let _ = ext.replace_bytes_used(0);
            rc.add(make_kv_chunk(&fts, 2000, 4, 32)).unwrap();

            release.notify_one();
            holder.await.unwrap();
            action.wait_for_in_flight_async().await;

            // Gen 1 must NOT see gen 0's disk quota error.
            assert_eq!(rc.get_chunk(0).unwrap().get_row(0).get_int64(0), 2000);
            assert_eq!(disk_parent.bytes_consumed(), 0);
            assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);

            let _ = ext.detach();
            rc.close_async().await.unwrap();
            assert_eq!(sess.bytes_consumed(), 0);
        }
    });
}

/// D01.10 §4 Part 4 acceptance test 2(b): high-frequency small-group `reset()` + `mark_read_only`
/// + external memory tracker continuously firing `action()` under `Topology::Steal`.
///
/// Verifies zero row cross-contamination, zero leaked temp files, and zero deadlocks/stalls.
#[test]
fn row_container_steal_high_frequency_reset_and_external_action_stress() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 4,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_path_buf();

    rt.block_on(async move {
        let fts = kv_fields();
        let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, false);
        let sess = new_tracker(LabelForSession, 16 << 10);
        let disk_parent = new_tracker(LabelForSession, -1);
        rc.get_mem_tracker().attach_to(&sess).unwrap();
        rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
        let action = rc.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

        let ext = new_tracker(920, -1);
        ext.attach_to(&sess).unwrap();

        for round in 0..60i64 {
            let base = round * 1000;
            rc.reset().unwrap();
            let _ = ext.replace_bytes_used(0);

            for c in 0..3usize {
                rc.add(make_kv_chunk(&fts, base + (c * 8) as i64, 8, 64))
                    .unwrap();
            }
            rc.mark_read_only(Some((
                pool.blocking().clone(),
                tokio::runtime::Handle::current(),
            )));

            // Continuously fire external tracker pressure while reading the group.
            ext.consume(15 << 10).unwrap();

            for c in 0..3usize {
                let chk = rc.get_chunk(c).unwrap();
                assert_eq!(chk.num_rows(), 8);
                for r in 0..8usize {
                    let expected_key = base + (c * 8 + r) as i64;
                    assert_eq!(
                        chk.get_row(r).get_int64(0),
                        expected_key,
                        "round={round} chk={c} row={r}: generation row mismatch"
                    );
                }
            }
        }

        let _ = ext.replace_bytes_used(0);
        let _ = ext.detach();
        rc.close_async().await.unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(
            fs::read_dir(&dir_path).unwrap().count(),
            0,
            "stress test must leave 0 leaked temp files"
        );
    });
}

/// Regression test for audit HIGH #1: a queued ReadOnly `SortAndSpillDiskAction` for Gen 0
/// racing with `SortedRowContainer::reset()` + Gen 1 `add()` must NOT sort Gen 1 or leave
/// Gen 1 marked sorted (`ErrCannotAddBecauseSorted`).
#[test]
fn sorted_row_container_generation_race_does_not_mark_next_gen_sorted() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_path_buf();

    rt.block_on(async move {
        let one_slot = BlockingPool::new(BlockingConfig {
            spill: 1,
            ..BlockingConfig::default()
        });
        let fts = kv_fields();
        let mut src = new_sorted_row_container_in_dir(
            fts.clone(),
            8,
            vec![false],
            vec![0],
            vec![get_compare_func(&fts[0])],
            &dir_path,
            false,
        );
        let sess = new_tracker(LabelForSession, 1024);
        let disk_parent = new_tracker(LabelForSession, -1);
        src.get_mem_tracker().attach_to(&sess).unwrap();
        src.get_disk_tracker().attach_to(&disk_parent).unwrap();
        let action = src.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

        // Gen 0 data (>10% of 1024-byte limit).
        src.add(make_kv_chunk(&fts, 100, 8, 32)).unwrap();
        src.mark_read_only(Some((one_slot.clone(), tokio::runtime::Handle::current())));

        // Occupy the single BlockingKind::Spill slot so the Gen 0 SortAndSpill job queues
        // before running its pre_spill_hook (`sort_for_generation`).
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let blocker = one_slot
            .try_spawn_blocking(
                &tokio::runtime::Handle::current(),
                BlockingKind::Spill,
                move || {
                    let _ = entered_tx.send(());
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "test: runs on dedicated BlockingPool thread"
                    )]
                    let _ = release_rx.recv();
                },
            )
            .ok()
            .expect("single slot available");
        entered_rx.await.unwrap();

        // Trigger ReadOnly SortAndSpillDiskAction for Gen 0 -> queues behind `blocker`.
        let ext = new_tracker(930, -1);
        ext.attach_to(&sess).unwrap();
        ext.consume(2048).unwrap();
        assert_eq!(action.status(), SpillStatus::InSpilling);

        // Reset to Gen 1 and insert initial rows BEFORE releasing `blocker`.
        src.reset().unwrap();
        let _ = ext.replace_bytes_used(0);
        src.add(make_kv_chunk(&fts, 500, 4, 32)).unwrap();

        // Release `blocker` so the stale Gen 0 job runs `sort_for_generation(0, snap_list)` now.
        let _ = release_tx.send(());
        blocker.await.unwrap();
        action.wait_for_in_flight_async().await;

        // Gen 1 must NOT be marked sorted, NOT be spilled, and must accept more `add()` calls!
        assert!(!src.already_spilled_safe_for_test());
        src.add(make_kv_chunk(&fts, 400, 4, 32))
            .expect("Gen 1 must still accept add() after stale Gen 0 SortAndSpillDiskAction");
        assert_eq!(src.num_row(), 8);

        // Now explicitly sort Gen 1 and verify all 8 Gen 1 rows are intact and ordered.
        src.sort().unwrap();
        let keys: Vec<i64> = (0..8)
            .map(|i| src.get_sorted_row(i).unwrap().row().get_int64(0))
            .collect();
        assert_eq!(keys, vec![400, 401, 402, 403, 500, 501, 502, 503]);

        let _ = ext.detach();
        src.close_async().await.unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);
    });
}

/// Regression test for audit HIGH #4: `SortedRowContainer::add()` in `ReadOnly` phase must
/// return an error immediately (and must never self-deadlock on `storage.write()` -> `action()`).
#[test]
fn sorted_row_container_add_in_readonly_errors_without_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let fts = kv_fields();
    let mut src = new_sorted_row_container_in_dir(
        fts.clone(),
        8,
        vec![false],
        vec![0],
        vec![get_compare_func(&fts[0])],
        dir.path(),
        false,
    );
    let sess = new_tracker(LabelForSession, 512);
    src.get_mem_tracker().attach_to(&sess).unwrap();
    let action = src.action_spill_for_test();
    sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

    src.add(make_kv_chunk(&fts, 1, 4, 32)).unwrap();
    src.mark_read_only(None);

    let err = src
        .add(make_kv_chunk(&fts, 10, 4, 32))
        .expect_err("add() in ReadOnly phase must error");
    assert!(
        err.to_string().contains("ReadOnly"),
        "unexpected error: {err}"
    );
    src.close().unwrap();
    assert_eq!(sess.bytes_consumed(), 0);
}

/// Regression test for audit MEDIUM #5: when `SortedRowContainer::spill_to_disk` fails inside
/// `Sort()` (e.g. `SqlKiller`), `get_sorted_row` and `get_sorted_row_and_always_append_to_chunk`
/// must surface `spill_error` instead of `"SortedRowContainer is not sorted"`.
#[test]
fn sorted_row_container_get_sorted_row_surfaces_spill_error() {
    let dir = tempfile::tempdir().unwrap();
    let fts = vec![new_field_type(TypeLonglong)];
    let mut src = new_sorted_row_container_in_dir(
        fts.clone(),
        1024,
        vec![false],
        vec![0],
        vec![get_compare_func(&fts[0])],
        dir.path(),
        false,
    );
    let killer = SqlKiller::new();
    killer.conn_id.store(43, Ordering::SeqCst);
    let sess = new_tracker(LabelForSession, -1);
    sess.is_root_tracker_of_sess.store(true, Ordering::SeqCst);
    sess.set_killer(Some(Arc::clone(&killer)));
    src.get_mem_tracker().attach_to(&sess).unwrap();

    // 2000 pseudo-random rows exceed SignalCheckpointForSort (10240 comparisons).
    let mut chk = new_chunk_with_capacity(&fts, 2000);
    let mut x = 0x1234_5678_9abc_def0u64;
    for _ in 0..2000 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        chk.append_int64(0, (x >> 16) as i64);
    }
    src.add(chk).unwrap();

    // Trigger kill signal and run spill_to_disk (which records QueryInterrupted in spill_error).
    killer.send_kill_signal(QueryInterrupted);
    src.spill_to_disk();

    let err1 = src
        .get_sorted_row(0)
        .expect_err("get_sorted_row must surface spill_error");
    assert!(
        err1.to_string().to_lowercase().contains("interrupted"),
        "expected QueryInterrupted spill_error, got: {err1}"
    );
    let err2 = src
        .get_sorted_row_and_always_append_to_chunk(0, None)
        .expect_err("get_sorted_row_and_always_append_to_chunk must surface spill_error");
    assert!(
        err2.to_string().to_lowercase().contains("interrupted"),
        "expected QueryInterrupted spill_error, got: {err2}"
    );
    src.close().unwrap();
}

/// Regression test for audit MEDIUM #6: `mark_write()` must deterministically wipe prior-generation
/// rows even when `in_memory` has `Arc::strong_count == 1` (unshared).
#[test]
fn row_container_mark_write_resets_unshared_in_memory() {
    let fts = kv_fields();
    let mut rc = new_row_container(fts.clone(), 8);
    rc.add(make_kv_chunk(&fts, 1, 8, 32)).unwrap();
    rc.mark_read_only(None);
    assert_eq!(rc.num_row(), 8);

    rc.mark_write().unwrap();
    assert_eq!(
        rc.num_row(),
        0,
        "mark_write() must start an empty Write generation"
    );
    assert_eq!(rc.num_chunks(), 0);
    rc.add(make_kv_chunk(&fts, 100, 4, 32)).unwrap();
    assert_eq!(rc.num_row(), 4);
    assert_eq!(rc.get_chunk(0).unwrap().get_row(0).get_int64(0), 100);
    rc.close().unwrap();
}

/// Regression test for audit HIGH #3: concurrent `close()` / `Drop` while a `ReadOnly` spill job
/// is in flight must defer parent tracker detachment until `in_flight == 0`, producing exact 0
/// bytes on parent `mem_tracker` and `disk_tracker` (no leak, no underflow) and 0 temp files.
#[test]
fn row_container_close_and_drop_during_inflight_readonly_spill_zero_tracker_drift() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::Steal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_path_buf();

    rt.block_on(async move {
        let fts = kv_fields();

        // Subcase 1: synchronous `close()` while ReadOnly spill job is queued in flight.
        {
            // Dedicated 1-slot pool per subcase so Subcase 1's blocking task tearing down its
            // semaphore permit after `wait_for_in_flight_async()` cannot race with Subcase 2.
            let one_slot = BlockingPool::new(BlockingConfig {
                spill: 1,
                ..BlockingConfig::default()
            });
            let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, false);
            let sess = new_tracker(LabelForSession, 512);
            let disk_parent = new_tracker(LabelForSession, -1);
            rc.get_mem_tracker().attach_to(&sess).unwrap();
            rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
            let action = rc.action_spill_for_test();
            sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

            rc.add(make_kv_chunk(&fts, 1, 8, 48)).unwrap();
            rc.mark_read_only(Some((one_slot.clone(), tokio::runtime::Handle::current())));

            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let blocker = one_slot
                .try_spawn_blocking(
                    &tokio::runtime::Handle::current(),
                    BlockingKind::Spill,
                    move || {
                        let _ = entered_tx.send(());
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "test: runs on dedicated BlockingPool thread"
                        )]
                        let _ = release_rx.recv();
                    },
                )
                .ok()
                .expect("single slot available");
            entered_rx.await.unwrap();

            let ext = new_tracker(940, -1);
            ext.attach_to(&sess).unwrap();
            ext.consume(1024).unwrap();
            assert_eq!(action.status(), SpillStatus::InSpilling);

            // Call sync `close()` while the background spill is still queued!
            rc.close().unwrap();
            let _ = ext.replace_bytes_used(0);
            let _ = ext.detach();

            let _ = release_tx.send(());
            blocker.await.unwrap();
            action.wait_for_in_flight_async().await;

            assert_eq!(sess.bytes_consumed(), 0);
            assert_eq!(disk_parent.bytes_consumed(), 0);
            assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);
        }

        // Subcase 2: `Drop` (without calling `close()`) while ReadOnly spill is queued in flight.
        {
            let one_slot = BlockingPool::new(BlockingConfig {
                spill: 1,
                ..BlockingConfig::default()
            });
            let sess = new_tracker(LabelForSession, 512);
            let disk_parent = new_tracker(LabelForSession, -1);
            let action = {
                let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, false);
                rc.get_mem_tracker().attach_to(&sess).unwrap();
                rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
                let action = rc.action_spill_for_test();
                sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

                rc.add(make_kv_chunk(&fts, 1, 8, 48)).unwrap();
                rc.mark_read_only(Some((one_slot.clone(), tokio::runtime::Handle::current())));

                let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let blocker = one_slot
                    .try_spawn_blocking(
                        &tokio::runtime::Handle::current(),
                        BlockingKind::Spill,
                        move || {
                            let _ = entered_tx.send(());
                            #[expect(
                                clippy::disallowed_methods,
                                reason = "test: runs on dedicated BlockingPool thread"
                            )]
                            let _ = release_rx.recv();
                        },
                    )
                    .ok()
                    .expect("single slot available");
                entered_rx.await.unwrap();

                let ext = new_tracker(941, -1);
                ext.attach_to(&sess).unwrap();
                ext.consume(1024).unwrap();
                assert_eq!(action.status(), SpillStatus::InSpilling);

                // Drop `rc` while in-flight, then release blocker.
                drop(rc);
                let _ = ext.replace_bytes_used(0);
                let _ = ext.detach();
                let _ = release_tx.send(());
                blocker.await.unwrap();
                action
            };
            action.wait_for_in_flight_async().await;
            assert_eq!(sess.bytes_consumed(), 0);
            assert_eq!(disk_parent.bytes_consumed(), 0);
            assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);
        }
    });
}

/// D01.10 §4 Part 4 `Topology::NoSteal` coverage: verifies Write-phase `add_async`, ReadOnly
/// background spill offload + full-slot async queueing, async `RowContainerReader`, and
/// high-frequency `reset()` races all complete with zero deadlocks on `current_thread` workers.
#[test]
fn row_container_no_steal_write_readonly_and_reset_race() {
    let rt = Runtime::new(RuntimeConfig {
        topology: Topology::NoSteal,
        worker_threads: 2,
        ..RuntimeConfig::default()
    })
    .unwrap();
    let pool = rt.pool().clone();
    let dir = tempfile::tempdir().unwrap();
    let dir_path = dir.path().to_path_buf();

    rt.block_on(async move {
        let fts = kv_fields();
        let mut rc = new_row_container_in_dir(fts.clone(), 8, &dir_path, true);
        let sess = new_tracker(LabelForSession, 2048);
        let disk_parent = new_tracker(LabelForSession, -1);
        rc.get_mem_tracker().attach_to(&sess).unwrap();
        rc.get_disk_tracker().attach_to(&disk_parent).unwrap();
        let action = rc.action_spill_for_test();
        sess.fallback_old_and_set_new_action(Some(Arc::clone(&action) as ActionRef));

        // 1. Write-phase async spill on NoSteal.
        for c in 0..4usize {
            rc.add_async(
                make_kv_chunk(&fts, (c * 8) as i64, 8, 96),
                Some(pool.blocking()),
            )
            .await
            .unwrap();
        }
        assert!(rc.already_spilled_safe_for_test());
        assert_eq!(rc.num_row(), 32);

        // Read back with async NoSteal-safe RowContainerReader.
        let mut reader = new_row_container_reader_async(
            &rc,
            Some((pool.blocking().clone(), tokio::runtime::Handle::current())),
        )
        .await;
        let end = reader.end();
        let mut count = 0i64;
        while reader.current() != end {
            assert_eq!(reader.current().get_int64(0), count);
            count += 1;
            let _ = reader.next_async().await;
        }
        assert_eq!(count, 32);
        assert!(reader.error().is_none());
        reader.close_async().await;

        // 2. High-frequency reset + ReadOnly external action under NoSteal.
        let ext = new_tracker(950, -1);
        ext.attach_to(&sess).unwrap();
        for round in 0..20i64 {
            let base = round * 100;
            rc.reset().unwrap();
            let _ = ext.replace_bytes_used(0);
            rc.add(make_kv_chunk(&fts, base, 8, 32)).unwrap();
            rc.mark_read_only(Some((
                pool.blocking().clone(),
                tokio::runtime::Handle::current(),
            )));
            ext.consume(4096).unwrap();
            let chk = rc.get_chunk(0).unwrap();
            assert_eq!(chk.get_row(0).get_int64(0), base);
        }
        let _ = ext.replace_bytes_used(0);
        let _ = ext.detach();
        rc.close_async().await.unwrap();
        assert_eq!(sess.bytes_consumed(), 0);
        assert_eq!(disk_parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(&dir_path).unwrap().count(), 0);
    });
}

/// Regression test for audit LOW #8: `RowContainerReader::close()` clears cached `cur_chunk` /
/// `current_row` so subsequent `next()` immediately returns `end()`.
#[test]
fn row_container_reader_close_clears_cached_chunk() {
    let fts = kv_fields();
    let mut rc = new_row_container(fts.clone(), 8);
    rc.add(make_kv_chunk(&fts, 0, 8, 16)).unwrap();

    let mut reader = new_row_container_reader(&rc);
    assert_eq!(reader.current().get_int64(0), 0);
    assert_eq!(reader.next().get_int64(0), 1);
    reader.close();
    let end = reader.end();
    assert_eq!(reader.current(), end);
    assert_eq!(reader.next(), end);
    rc.close().unwrap();
}
