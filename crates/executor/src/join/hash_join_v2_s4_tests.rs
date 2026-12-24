//! Build-side spill, OOM action, state machine, backpressure, teardown, and ApplyExec tests for
//! Hash Join v2 Slice S4 (`hash_join_spill.rs`, `hash_join_spill_helper.rs`, `hash_join_base.rs`,
//! `hash_join_v2.rs`; spec `specs/D12.6-hash-join/v2-spec.md` §4.7–§4.8, §6 S4, §7.1).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::{TypeLonglong, TypeTiny, TypeVarchar};
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity, new_empty_chunk};
use tidb_expression::scalar_function::{ast_func as ast, new_function};
use tidb_expression::schema::new_schema;
use tidb_expression::{Column, CorrelatedColumn, Expr, ExprRef, Schema};
use tidb_memory::action::{ActionOnExceed, ActionRef, PanicOnExceed};
use tidb_memory::sqlkiller::QueryInterrupted;
use tidb_memory::tracker::{Tracker, new_tracker};
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_runtime::cancel::KillCancel;
use tidb_types::field_type::new_field_type;

use super::apply_join::{NestedLoopApplyParts, new_nested_loop_apply_exec};
use super::apply_join_core::ApplyExecCtx;
use super::hash_join_spill::{has_enough_data_to_spill, new_hash_join_spill_action};
use super::hash_join_spill_helper::new_hash_join_spill_helper;
use super::hash_join_v2::{HashJoinV2Config, HashJoinV2Exec, new_hash_join_v2_exec};
use super::joiner::{JoinerCtx, new_joiner};
use crate::adapter::tests::MockSession;
use crate::exec::ExecCtx;
use crate::final_detach::testutil::wait_last_owner_gone;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor, new_base_executor_v2,
};
use crate::sortexec::sort_util::new_finish_ch;
use crate::testutil::SpillGlobalsFixture;

static TEMP_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TestTempDir(PathBuf);

impl TestTempDir {
    fn new(tag: &str) -> Self {
        let seq = TEMP_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "tidb_rs_hjv2_s4_{tag}_{}_{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct MockBatchExec {
    base: BaseExecutorV2,
    batches: Vec<Chunk>,
    ptr: usize,
    err_at: Option<usize>,
    kill_at: Option<(usize, Arc<tidb_memory::sqlkiller::SqlKiller>)>,
    opened: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
}

impl MockBatchExec {
    fn new(sctx: &MockSession, schema: Schema, batches: Vec<Chunk>, err_at: Option<usize>) -> Self {
        let base =
            new_base_executor_v2(&sctx.vars, &sctx.sql_killer(), Some(schema), 0, Vec::new());
        Self {
            base,
            batches,
            ptr: 0,
            err_at,
            kill_at: None,
            opened: Arc::new(AtomicBool::new(false)),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    fn with_kill_at(
        mut self,
        batch_idx: usize,
        killer: Arc<tidb_memory::sqlkiller::SqlKiller>,
    ) -> Self {
        self.kill_at = Some((batch_idx, killer));
        self
    }
}

#[async_trait]
impl Executor for MockBatchExec {
    fn go_type_name(&self) -> &'static str {
        "*test.MockBatchExec"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.ptr = 0;
        self.opened.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if let Some((at, killer)) = &self.kill_at
            && self.ptr == *at
        {
            killer.send_kill_signal(QueryInterrupted);
        }
        if self.err_at == Some(self.ptr) {
            return Err(Error::plain("mock build child error"));
        }
        if self.ptr >= self.batches.len() {
            return Ok(());
        }
        let b = &self.batches[self.ptr];
        req.append(b, 0, b.num_rows());
        self.ptr += 1;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn make_session_with_quota(max_chunk_size: usize, mem_quota: i64) -> (MockSession, Arc<Tracker>) {
    let mut sctx = MockSession::new(1);
    sctx.vars.init_chunk_size = max_chunk_size.min(32) as i64;
    sctx.vars.max_chunk_size = max_chunk_size as i64;
    let sess_tracker = new_tracker(-1, mem_quota);
    let mut panic_act = PanicOnExceed::default();
    panic_act.reset(Some(sctx.sql_killer()), 0);
    sess_tracker.set_action_on_exceed(Some(Arc::new(panic_act)));
    let stmt_tracker = new_tracker(-1, -1);
    stmt_tracker.attach_to(&sess_tracker).unwrap();
    sctx.vars.stmt_ctx_mut().mem_tracker = Some(stmt_tracker);
    sctx.vars.stmt_ctx_mut().disk_tracker = Some(new_tracker(-1, -1));
    (sctx, sess_tracker)
}

fn make_exec_ctx(sctx: &MockSession) -> ExecCtx {
    let killer = sctx.sql_killer();
    let cancel = KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
    ExecCtx::with_killer(sctx.vars.stmt_ctx_arc(), killer, cancel)
}

fn make_int_varchar_schema(unique_id_start: i64) -> Schema {
    new_schema(vec![
        Arc::new(Column {
            unique_id: unique_id_start,
            index: 0,
            ret_type: Arc::new(new_field_type(TypeLonglong)),
            ..Column::default()
        }),
        Arc::new(Column {
            unique_id: unique_id_start + 1,
            index: 1,
            ret_type: Arc::new(new_field_type(TypeVarchar)),
            ..Column::default()
        }),
    ])
}

fn make_padded_chunks(
    total_rows: usize,
    chunk_size: usize,
    pad_len: usize,
    key_mod: i64,
) -> Vec<Chunk> {
    let types = vec![new_field_type(TypeLonglong), new_field_type(TypeVarchar)];
    let pad = "x".repeat(pad_len);
    let mut chunks = Vec::new();
    let mut rem = total_rows;
    let mut row_id = 0usize;
    while rem > 0 {
        let n = rem.min(chunk_size);
        let mut chk = new_chunk_with_capacity(&types, n);
        for _ in 0..n {
            let k = ((row_id as i64).wrapping_mul(2654435761) & 0x7fff_ffff) % key_mod;
            chk.append_int64(0, k);
            let s = format!("{row_id:06}_{pad}");
            chk.append_string(1, s.as_bytes());
            row_id += 1;
        }
        chunks.push(chk);
        rem -= n;
    }
    chunks
}

fn count_files_in_dir(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|rd| rd.filter_map(Result::ok).count())
        .unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn build_padded_v2_exec(
    sctx: &MockSession,
    join_type: JoinType,
    right_as_build: bool,
    concurrency: usize,
    left_chunks: Vec<Chunk>,
    right_chunks: Vec<Chunk>,
    build_err_at: Option<usize>,
    build_kill_at: Option<usize>,
    temp_dir: &Path,
) -> HashJoinV2Exec {
    let l_schema = make_int_varchar_schema(1);
    let r_schema = make_int_varchar_schema(10);
    let out_types = vec![
        new_field_type(TypeLonglong),
        new_field_type(TypeVarchar),
        new_field_type(TypeLonglong),
        new_field_type(TypeVarchar),
    ];
    let mut out_cols = l_schema.columns.clone();
    for (i, c) in r_schema.columns.iter().enumerate() {
        let mut c2 = (**c).clone();
        c2.index = (2 + i) as isize;
        out_cols.push(Arc::new(c2));
    }
    let out_schema = new_schema(out_cols.to_vec());

    let mut left_mock = MockBatchExec::new(
        sctx,
        l_schema,
        left_chunks,
        if !right_as_build { build_err_at } else { None },
    );
    let mut right_mock = MockBatchExec::new(
        sctx,
        r_schema,
        right_chunks,
        if right_as_build { build_err_at } else { None },
    );
    if let Some(at) = build_kill_at {
        if right_as_build {
            right_mock = right_mock.with_kill_at(at, sctx.sql_killer());
        } else {
            left_mock = left_mock.with_kill_at(at, sctx.sql_killer());
        }
    }

    let side_types = vec![new_field_type(TypeLonglong), new_field_type(TypeVarchar)];
    let cfg = HashJoinV2Config {
        eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
        enable_vectorized_expression: sctx.vars.enable_vectorized_expression,
        enable_tmp_storage_on_oom: true,
        init_chunk_size: sctx.vars.init_chunk_size as usize,
        max_chunk_size: sctx.vars.max_chunk_size as usize,
        join_type,
        concurrency,
        right_as_build_side: right_as_build,
        build_side_child: usize::from(right_as_build),
        build_filter: Vec::new(),
        probe_filter: Vec::new(),
        other_condition: Vec::new(),
        l_used: vec![0, 1],
        r_used: vec![0, 1],
        l_used_in_other_condition: Vec::new(),
        r_used_in_other_condition: Vec::new(),
        build_key_col_idx: vec![0],
        build_types: side_types.clone(),
        build_key_types: vec![new_field_type(TypeLonglong)],
        probe_key_col_idx: vec![0],
        probe_key_types: vec![new_field_type(TypeLonglong)],
        joined_types: out_types,
    };
    let base = new_base_executor(
        &sctx.vars,
        &sctx.sql_killer(),
        Some(out_schema),
        77,
        vec![Box::new(left_mock), Box::new(right_mock)],
    );
    let mut exec = new_hash_join_v2_exec(base, cfg);
    exec.set_temp_dir_for_test(temp_dir.to_path_buf());
    exec
}

/// Verifies `HashJoinSpillAction` fallback conditions (`v2-spec.md` §4.8):
/// - `has_enough_data_to_spill` (< 5% of quota) escalates immediately to 8175.
/// - `can_spill_flag == false` escalates to 8175 from BOTH `NotSpilled` AND `NeedSpill`.
/// - `InSpilling` suppresses fallback non-blockingly and wakes `wait_for_spill_done`.
/// - Retired action (`set_finished()`) always forwards to fallback.
#[tokio::test]
async fn test_spill_action_fallback_threshold_and_need_spill_escalation() {
    let sess = new_tracker(-1, 1000);
    let killer = tidb_memory::sqlkiller::SqlKiller::new();
    let mut panic_act = PanicOnExceed::default();
    panic_act.reset(Some(killer), 0);
    sess.set_action_on_exceed(Some(Arc::new(panic_act)));
    let hj_mem = new_tracker(1, -1);
    hj_mem.attach_to(&sess).unwrap();
    let hj_disk = new_tracker(1, -1);

    let probe_types = vec![new_field_type(TypeLonglong)];
    let helper = new_hash_join_spill_helper(
        4,
        4,
        &probe_types,
        Arc::clone(&hj_mem),
        hj_disk,
        "test_action".to_owned(),
    );
    helper.set_can_spill_flag(true);
    let action = new_hash_join_spill_action(Arc::clone(&helper));
    let action_ref: ActionRef = Arc::clone(&action) as ActionRef;
    sess.fallback_old_and_set_new_action(Some(action_ref));

    // 1. Data < 5% of quota (40 < 50): sibling pushes over quota -> must escalate to 8175!
    let sibling = new_tracker(2, -1);
    sibling.attach_to(&sess).unwrap();
    hj_mem.consume(40).unwrap();
    assert!(!has_enough_data_to_spill(&hj_mem, &sess));
    let err = sibling.consume(1000).unwrap_err();
    assert_eq!(err.code(), 8175, "expected 8175 fallback when < 5%: {err}");
    sibling.consume(-1000).unwrap();

    // 2. Data >= 5% (100 >= 50) & can_spill=true -> triggers NeedSpill without 8175.
    hj_mem.consume(60).unwrap();
    assert!(has_enough_data_to_spill(&hj_mem, &sess));
    hj_mem.consume(950).unwrap();
    assert!(helper.is_spill_needed());
    assert_eq!(helper.bytes_limit.load(Ordering::SeqCst), 1000);
    assert!(helper.bytes_consumed.load(Ordering::SeqCst) > 1000);

    // 3. CRITICAL §4.8 invariant: while STILL in `NeedSpill`, flip `can_spill_flag = false`
    //    (post-merge) and consume again -> MUST escalate to 8175 (not silently swallow!).
    helper.set_can_spill_flag(false);
    let err = hj_mem.consume(10).unwrap_err();
    assert_eq!(
        err.code(),
        8175,
        "NeedSpill + can_spill=false must escalate to 8175: {err}"
    );

    // 4. `InSpilling` suppresses fallback non-blockingly even while over quota.
    helper.set_in_spilling();
    hj_mem.consume(10).unwrap();

    // `wait_for_spill_done` wakes cleanly via `spill_done.notify_waiters()` (not close_ch!),
    // verifying High-1 lost-wakeup prevention.
    let (_close_tx, mut close_rx) = new_finish_ch();
    let h2 = Arc::clone(&helper);
    let waiter = tokio::spawn(async move {
        h2.wait_for_spill_done(&mut close_rx).await;
    });
    tokio::task::yield_now().await;
    helper.finish_spilling_for_test();
    tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("wait_for_spill_done must wake on notify_waiters")
        .unwrap();

    // 5. `NotSpilled` + `can_spill=false` escalates to 8175.
    let err = hj_mem.consume(10).unwrap_err();
    assert_eq!(err.code(), 8175, "NotSpilled + can_spill=false must 8175");

    // 6. Retired action (`set_finished()`) forwards to 8175 even if `can_spill=true`.
    helper.set_can_spill_flag(true);
    action.set_finished();
    let err = hj_mem.consume(10).unwrap_err();
    assert_eq!(err.code(), 8175, "finished action must forward to 8175");

    let action_ref2: ActionRef = action;
    sess.unbind_action_from_hard_limit(&action_ref2);
    hj_mem.detach().unwrap();
    sibling.detach().unwrap();
}

/// Verifies `choose_partitions_to_spill` two-phase logic and stable descending sort
/// (`hash_join_spill_helper.go:235-291`).
#[test]
fn test_choose_partitions_to_spill_two_phase_and_stable_sort() {
    let mem = new_tracker(1, -1);
    let disk = new_tracker(1, -1);
    let helper = new_hash_join_spill_helper(
        4,
        4,
        &[new_field_type(TypeLonglong)],
        Arc::clone(&mem),
        disk,
        "test_choose".to_owned(),
    );

    // Quota = 1000 -> target = 500. Current consumed = 900.
    mem.consume(900).unwrap();
    helper.bytes_limit.store(1000, Ordering::SeqCst);

    // Equal memory usage across parts 1 and 2 (both 300) -> stable sort preserves order [1, 2].
    let (chosen, released) = helper.choose_partitions_to_spill(&[100, 300, 300, 200], None);
    assert_eq!(chosen, vec![1, 2]);
    assert_eq!(released, 600);

    // Phase 1: mark partition 1 already spilled. Now part 1 has 450 newly arrived bytes ->
    // 900 - 450 = 450 <= 500, so Phase 1 returns ONLY [1] without spilling any new partition!
    helper.set_partition_spilled(&[1]);
    let (chosen2, released2) = helper.choose_partitions_to_spill(&[200, 450, 200, 50], None);
    assert_eq!(chosen2, vec![1]);
    assert_eq!(released2, 450);

    // With hash_table_mem_usage added (try_to_spill): part 3 has 50 row + 400 ht = 450 (largest).
    mem.consume(500).unwrap(); // consumed = 1400, target = 500, need to free >= 900
    let (chosen3, released3) =
        helper.choose_partitions_to_spill(&[100, 450, 200, 50], Some(&[100, 100, 100, 400]));
    // Already spilled [1] frees 550 (1400 - 550 = 850 > 500), next largest is part 3 (450 -> 400 <= 500).
    assert_eq!(chosen3, vec![1, 3]);
    assert_eq!(released3, 1000);
}

/// End-to-end build-side spill test on `HashJoinV2Exec` (InnerJoin and LeftOuterJoin outer-build):
/// verifies spill triggers during Phase 1, all `concurrency` workers pre-allocate both build and
/// probe `DataInDiskByChunks`, 3-column `[UINT64 hash, TypeBit valid, TypeBit row]` disk rows
/// read back cleanly, and `Close` zeroes both `mem_tracker` and `disk_tracker` with 0 leaked files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_build_side_spill_3col_format_all_worker_prealloc_and_cleanup() {
    let _guard = SpillGlobalsFixture::acquire().await;

    for (join_type, right_as_build) in [
        (JoinType::InnerJoin, true),
        (JoinType::LeftOuterJoin, false), // outer-side build -> allocates `used` bitmap
    ] {
        let tmp = TestTempDir::new("3col");
        // ~1.5 MiB build payload under 256 KiB quota forces multiple build-side spills.
        let (mut sctx, _sess_tracker) = make_session_with_quota(64, 256 * 1024);
        let ctx = make_exec_ctx(&sctx);

        let build_chunks = make_padded_chunks(1024, 64, 1024, 512);
        let probe_chunks = make_padded_chunks(128, 64, 32, 512);
        let (l_chunks, r_chunks) = if right_as_build {
            (probe_chunks, build_chunks)
        } else {
            (build_chunks, probe_chunks)
        };

        let mut exec = build_padded_v2_exec(
            &sctx,
            join_type,
            right_as_build,
            4,
            l_chunks,
            r_chunks,
            None,
            None,
            tmp.path(),
        );
        exec.open(&ctx).await.unwrap();
        let helper = exec
            .spill_helper_for_test()
            .expect("spill helper initialized in Open");

        let mut out = exec::new_first_chunk(&exec);
        loop {
            exec.next(&ctx, &mut out).await.unwrap();
            if out.num_rows() == 0 {
                break;
            }
        }

        // Before Close: spill must have triggered and written 3-col chunks to disk.
        assert!(
            helper.is_spill_triggered_for_test(),
            "{join_type:?}: expected build-side spill to trigger"
        );
        let spilled_parts = helper.get_spilled_partitions();
        assert!(
            !spilled_parts.is_empty(),
            "{join_type:?}: expected at least 1 spilled partition"
        );
        assert!(
            exec.disk_tracker_for_test().unwrap().bytes_consumed() > 0,
            "{join_type:?}: expected non-zero disk usage before Close"
        );

        // Verify ALL 4 workers pre-allocated both build and probe containers for every spilled
        // partition, and read back 3-column build rows verifying non-empty payload & valid flags.
        let mut total_spilled_rows = 0usize;
        let build_types = helper.build_spill_chk_field_types().to_vec();
        for &part_id in &spilled_parts {
            for wid in 0..4 {
                let (b_disk, p_disk) = helper.disk_containers_for_test(wid, part_id);
                let b_disk = b_disk.unwrap_or_else(|| {
                    panic!("worker {wid} part {part_id} missing pre-allocated build_rows_in_disk")
                });
                assert!(
                    p_disk.is_some(),
                    "worker {wid} part {part_id} missing pre-allocated probe_rows_in_disk"
                );
                let mut chk = new_empty_chunk(&build_types);
                for ci in 0..b_disk.num_chunks() {
                    b_disk.fill_chunk(ci, &mut chk).unwrap();
                    assert_eq!(chk.num_cols(), 3);
                    for r in 0..chk.num_rows() {
                        let valid = chk.get_row(r).get_bytes(1);
                        let row_bytes = chk.get_row(r).get_bytes(2);
                        assert_eq!(valid, &[1u8], "all non-null int keys must be valid");
                        assert!(
                            row_bytes.len() > 1024,
                            "spilled row payload should contain padded varchar"
                        );
                        total_spilled_rows += 1;
                    }
                }
            }
        }
        assert!(
            total_spilled_rows > 0,
            "{join_type:?}: expected spilled rows readable from disk"
        );

        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(
            count_files_in_dir(tmp.path()),
            0,
            "{join_type:?}: temp spill files must be removed on Close"
        );
        // Silence unused mut warning if sctx isn't mutated after init.
        let _ = &mut sctx;
    }
}

/// Verifies `try_to_spill` (pre-bucket-allocation spill) deterministically:
/// 1. Populates `HashTableContext` row tables below quota (so Phase 1 does NOT spill), then runs
///    `merge_row_tables_to_hash_table_with_spill` where bucket-array pre-consume triggers
///    `try_to_spill`, selectively spilling partitions without double-subtracting `mem_tracker`,
///    and disables `can_spill_flag` so post-merge OOM escalates to 8175.
/// 2. Runs full `HashJoinV2Exec` under a tight quota and verifies clean zeroing & 0 leaked files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_try_to_spill_before_bucket_allocation_no_double_sub() {
    use super::hash_join_spill_helper::HashJoinSpillHelper;
    use super::hash_join_v2_core::HashTableContext;
    use super::join_row_table::{RowTable, RowTableSegment};

    let _guard = SpillGlobalsFixture::acquire().await;

    // Part A: deterministic `try_to_spill` trigger + exact zero double-subtraction + post-merge 8175.
    {
        let tmp = TestTempDir::new("try_to_spill_det");
        let (sctx, sess_tracker) = make_session_with_quota(64, 512 * 1024);
        let ctx = make_exec_ctx(&sctx);

        let hj_mem = new_tracker(77, -1);
        hj_mem
            .attach_to(sctx.vars.stmt_ctx().mem_tracker.as_ref().unwrap())
            .unwrap();
        let hj_disk = new_tracker(77, -1);
        let helper = HashJoinSpillHelper::new_for_test_in_dir(
            1,
            4,
            &[new_field_type(TypeLonglong)],
            Arc::clone(&hj_mem),
            Arc::clone(&hj_disk),
            "det_try_spill".to_owned(),
            tmp.path().to_path_buf(),
        );
        helper.set_can_spill_flag(true);
        let action = new_hash_join_spill_action(Arc::clone(&helper));
        let action_ref: ActionRef = Arc::clone(&action) as ActionRef;
        sess_tracker.fallback_old_and_set_new_action(Some(Arc::clone(&action_ref)));

        let mut ht_ctx = HashTableContext::new(1, 4);
        ht_ctx.memory_tracker.attach_to(&hj_mem).unwrap();
        let alloc = ht_ctx.worker_alloc();

        // Populate 4 partitions with skewed sizes (part 0 largest, parts 1..3 smaller),
        // keeping total row-table memory well under the 512 KiB quota (~180 KiB), while
        // enough valid keys so estimated bucket arrays + row tables exceed 512 KiB!
        // Specifically: part 0 has 1024 rows (~140 KiB), parts 1..3 have 256 rows (~16 KiB each),
        // and we add a 200 KiB sibling hold so row tables fit (< 512 KiB) until bucket pre-consume
        // pushes over 512 KiB!
        let row_counts = [1024usize, 256, 256, 256];
        for (part_id, &cnt) in row_counts.iter().enumerate() {
            let mut seg = RowTableSegment::new(0, 0, alloc.clone());
            for r in 0..cnt {
                let start = seg.raw_data.len();
                seg.row_start_offset.push(start as u64);
                let payload = [part_id as u8; 100];
                seg.raw_data.extend_from_slice(&payload);
                seg.hash_values
                    .push(((part_id as u64) << 62) | (r as u64 + 1));
                seg.valid_join_key_pos.push(r);
            }
            seg.row_start_offset.push(seg.raw_data.len() as u64);
            seg.finalized = true;
            seg.flush_alloc();
            ht_ctx.row_tables[0][part_id] = Some(RowTable {
                segments: vec![seg],
            });
        }
        assert!(
            !helper.is_spill_needed(),
            "row tables alone must fit under quota before try_to_spill"
        );
        // Set tight quota right above current row-table consumption so bucket pre-consume triggers.
        let before_bytes = hj_mem.bytes_consumed();
        assert!(
            before_bytes > 50_000,
            "expected tracked bytes > 50 KiB, got {before_bytes}"
        );
        sess_tracker.set_bytes_limit(before_bytes + 8 * 1024);

        let _segs = ht_ctx
            .merge_row_tables_to_hash_table_with_spill(&ctx, 4, Some(&helper), &ctx.killer, None)
            .await
            .unwrap();

        assert!(
            helper.is_spill_triggered_before_building_hash_table_for_test(),
            "expected try_to_spill to fire before bucket allocation"
        );
        let spilled = helper.get_spilled_partitions();
        assert!(
            !spilled.is_empty() && spilled.len() < 4,
            "High-2 selective spill: expected 0 < spilled < 4 partitions (open segments counted), got {spilled:?}"
        );
        assert!(
            spilled.contains(&0),
            "largest partition 0 must be selected first, got {spilled:?}"
        );
        assert!(
            !helper.can_spill(),
            "can_spill_flag must be false after merge"
        );
        let after_bytes = hj_mem.bytes_consumed();
        assert!(
            after_bytes >= 0 && after_bytes < before_bytes,
            "zero double-subtraction & real memory release: before={before_bytes}, after={after_bytes}"
        );

        // Post-merge OOM while can_spill == false must escalate immediately to 8175.
        let oom_err = hj_mem.consume(before_bytes * 2).unwrap_err();
        assert_eq!(
            oom_err.code(),
            8175,
            "post-merge OOM must escalate to 8175: {oom_err}"
        );
        let _ = hj_mem.consume(-(before_bytes * 2));

        action.set_finished();
        sess_tracker.unbind_action_from_hard_limit(&action_ref);
        ht_ctx.reset();
        helper.close();
        assert_eq!(hj_mem.bytes_consumed(), 0);
        assert_eq!(hj_disk.bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
        hj_mem.detach().unwrap();
    }

    // Part B: end-to-end HashJoinV2Exec tight-quota execution.
    {
        let tmp = TestTempDir::new("try_to_spill");
        let (sctx, _sess_tracker) = make_session_with_quota(64, 190 * 1024);
        let ctx = make_exec_ctx(&sctx);

        let build_chunks = make_padded_chunks(2048, 64, 32, 2048);
        let probe_chunks = make_padded_chunks(64, 64, 16, 2048);
        let mut exec = build_padded_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks,
            build_chunks,
            None,
            None,
            tmp.path(),
        );
        exec.open(&ctx).await.unwrap();
        let helper = exec.spill_helper_for_test().unwrap();

        let mut out = exec::new_first_chunk(&exec);
        loop {
            exec.next(&ctx, &mut out).await.unwrap();
            if out.num_rows() == 0 {
                break;
            }
        }
        assert!(
            helper.is_spill_triggered_for_test(),
            "expected spill to trigger during Phase 1 or try_to_spill"
        );
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }
}

/// Verifies build spill 3-column encoding edge cases (empty segment, all-invalid/NULL/filtered rows
/// with `valid == [0u8]`, multi-chunk `> 1024` rows per `(worker, partition)`, exact hash/valid/
/// row-bytes round-trip) AND `HashJoinV2Exec` re-`Open` after spill (action unbind/rebind +
/// `disk_tracker` reset & cleanup).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spill_segments_edge_cases_and_reopen_after_spill() {
    use super::hash_join_spill_helper::HashJoinSpillHelper;
    use super::join_row_table::{RowTable, RowTableSegment};

    let _guard = SpillGlobalsFixture::acquire().await;

    // 1. Edge cases: empty segment + mixed/all-invalid segment + > 1024 rows multi-chunk flush.
    {
        let tmp = TestTempDir::new("seg_edges");
        let (sctx, _sess) = make_session_with_quota(64, -1);
        let ctx = make_exec_ctx(&sctx);
        let mem = new_tracker(1, -1);
        let disk = new_tracker(1, -1);
        let helper = HashJoinSpillHelper::new_for_test_in_dir(
            1,
            2,
            &[new_field_type(TypeLonglong)],
            Arc::clone(&mem),
            Arc::clone(&disk),
            "edge_test".to_owned(),
            tmp.path().to_path_buf(),
        );
        helper.init();
        let alloc = tidb_memory::TrackedAlloc::new(Arc::clone(&mem));

        // Segment 0: empty segment (0 rows)
        let empty_seg = RowTableSegment::new(0, 0, alloc.clone());

        // Segment 1: 1200 rows (> spillChunkSize=1024 -> spans 2 chunks), only even rows valid.
        let mut mixed_seg = RowTableSegment::new(0, 0, alloc.clone());
        let mut expected_rows: Vec<(u64, u8, Vec<u8>)> = Vec::with_capacity(1200);
        for r in 0..1200usize {
            let start = mixed_seg.raw_data.len();
            mixed_seg.row_start_offset.push(start as u64);
            let payload = format!("row_{r:04}").into_bytes();
            mixed_seg.raw_data.extend_from_slice(&payload);
            let h = (r as u64).wrapping_mul(1315423911) ^ 0x55aa;
            mixed_seg.hash_values.push(h);
            let is_valid = r % 2 == 0;
            if is_valid {
                mixed_seg.valid_join_key_pos.push(r);
            }
            expected_rows.push((h, u8::from(is_valid), payload));
        }
        mixed_seg
            .row_start_offset
            .push(mixed_seg.raw_data.len() as u64);
        mixed_seg.finalized = true;
        mixed_seg.flush_alloc();

        // Segment 2: 5 all-invalid rows (valid_join_key_pos empty).
        let mut all_invalid = RowTableSegment::new(0, 0, alloc);
        for r in 0..5usize {
            let start = all_invalid.raw_data.len();
            all_invalid.row_start_offset.push(start as u64);
            let payload = format!("inv_{r}").into_bytes();
            all_invalid.raw_data.extend_from_slice(&payload);
            let h = 1u64; // fake part index
            all_invalid.hash_values.push(h);
            expected_rows.push((h, 0u8, payload));
        }
        all_invalid
            .row_start_offset
            .push(all_invalid.raw_data.len() as u64);
        all_invalid.finalized = true;
        all_invalid.flush_alloc();

        let mut row_tables = vec![vec![
            Some(RowTable {
                segments: vec![empty_seg, mixed_seg, all_invalid],
            }),
            None,
        ]];
        helper
            .spill_row_table_impl_from_tables(&ctx, &mut row_tables, &[0], None)
            .await
            .unwrap();
        assert_eq!(
            mem.bytes_consumed(),
            0,
            "all spilled segments freed & flushed"
        );

        let (b_disk, p_disk) = helper.disk_containers_for_test(0, 0);
        let b_disk = b_disk.expect("build disk container allocated");
        assert!(p_disk.is_some(), "probe disk container pre-allocated");
        assert!(
            b_disk.num_chunks() >= 2,
            "1205 rows must flush across >= 2 spill chunks (spillChunkSize=1024), got {}",
            b_disk.num_chunks()
        );

        let mut got_rows = Vec::new();
        let mut chk = new_empty_chunk(helper.build_spill_chk_field_types());
        for ci in 0..b_disk.num_chunks() {
            b_disk.fill_chunk(ci, &mut chk).unwrap();
            for r in 0..chk.num_rows() {
                let row = chk.get_row(r);
                got_rows.push((
                    row.get_uint64(0),
                    row.get_bytes(1)[0],
                    row.get_bytes(2).to_vec(),
                ));
            }
        }
        assert_eq!(
            got_rows, expected_rows,
            "exact 3-col spill round-trip mismatch"
        );

        // Verify reset() detaches leftover disk containers cleanly without leaking trackers.
        helper.reset();
        assert_eq!(disk.bytes_consumed(), 0);
        assert!(disk.max_consumed() > 0, "peak disk usage must be preserved");
        helper.close();
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 2. HashJoinV2Exec re-Open after spill: clean unbind/rebind, disk reset, and 0 leaked files.
    {
        let tmp = TestTempDir::new("reopen_spill");
        let (sctx, _sess) = make_session_with_quota(64, 256 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let build_chunks = make_padded_chunks(768, 64, 1024, 512);
        let probe_chunks = make_padded_chunks(64, 64, 32, 512);
        let mut exec = build_padded_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks,
            build_chunks,
            None,
            None,
            tmp.path(),
        );
        for round in 0..2 {
            exec.open(&ctx).await.unwrap();
            let helper = exec.spill_helper_for_test().unwrap();
            let mut out = exec::new_first_chunk(&exec);
            loop {
                exec.next(&ctx, &mut out).await.unwrap();
                if out.num_rows() == 0 {
                    break;
                }
            }
            assert!(
                helper.is_spill_triggered_for_test(),
                "round {round}: expected spill"
            );
            exec.close().await.unwrap();
            assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
            assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
            assert_eq!(count_files_in_dir(tmp.path()), 0);
        }
    }
}

/// Verifies non-blocking `InSpilling` backpressure under single-threaded `current_thread`
/// (`Topology::NoSteal`): `HashJoinSpillAction::action` must never block the Tokio worker thread.
#[tokio::test(flavor = "current_thread")]
async fn test_build_side_spill_non_blocking_under_no_steal_topology() {
    let _guard = SpillGlobalsFixture::acquire().await;
    let tmp = TestTempDir::new("no_steal");
    let (sctx, _sess_tracker) = make_session_with_quota(64, 200 * 1024);
    let ctx = make_exec_ctx(&sctx);

    let build_chunks = make_padded_chunks(768, 64, 1024, 512);
    let probe_chunks = make_padded_chunks(64, 64, 32, 512);
    let mut exec = build_padded_v2_exec(
        &sctx,
        JoinType::InnerJoin,
        true,
        4,
        probe_chunks,
        build_chunks,
        None,
        None,
        tmp.path(),
    );
    exec.open(&ctx).await.unwrap();
    let helper = exec.spill_helper_for_test().unwrap();

    let mut out = exec::new_first_chunk(&exec);
    loop {
        exec.next(&ctx, &mut out).await.unwrap();
        if out.num_rows() == 0 {
            break;
        }
    }
    assert!(helper.is_spill_triggered_for_test());
    exec.close().await.unwrap();
    assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
    assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
    assert_eq!(count_files_in_dir(tmp.path()), 0);
}

/// Verifies zero memory leak, zero disk tracker leak, and zero temp-file leak across:
/// (1) build child error after spill, (2) KILL mid-build-spill, and (3) early `Drop` without `Close`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_build_spill_cleanup_on_error_kill_and_early_drop() {
    let _guard = SpillGlobalsFixture::acquire().await;

    // 1. Build child error after spill has already written files to disk.
    {
        let tmp = TestTempDir::new("cleanup_err");
        let (sctx, _sess_tracker) = make_session_with_quota(64, 180 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let build_chunks = make_padded_chunks(1024, 64, 1024, 512);
        let probe_chunks = make_padded_chunks(64, 64, 32, 512);
        let mut exec = build_padded_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks,
            build_chunks,
            Some(10),
            None,
            tmp.path(),
        );
        exec.open(&ctx).await.unwrap();
        let mut out = exec::new_first_chunk(&exec);
        let mut saw_err = false;
        loop {
            match exec.next(&ctx, &mut out).await {
                Ok(()) if out.num_rows() == 0 => break,
                Ok(()) => {}
                Err(e) => {
                    assert!(e.to_string().contains("mock build child error"), "{e}");
                    saw_err = true;
                    break;
                }
            }
        }
        assert!(saw_err);
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 2. SqlKiller KILL mid-build-spill.
    {
        let tmp = TestTempDir::new("cleanup_kill");
        let (sctx, _sess_tracker) = make_session_with_quota(64, 180 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let build_chunks = make_padded_chunks(1024, 64, 1024, 512);
        let probe_chunks = make_padded_chunks(64, 64, 32, 512);
        let mut exec = build_padded_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks,
            build_chunks,
            None,
            Some(10),
            tmp.path(),
        );
        exec.open(&ctx).await.unwrap();
        let mut out = exec::new_first_chunk(&exec);
        let mut saw_kill = false;
        loop {
            match exec.next(&ctx, &mut out).await {
                Ok(()) if out.num_rows() == 0 => break,
                Ok(()) => {}
                Err(e) => {
                    assert_eq!(e.code(), 1317, "expected 1317 QueryInterrupted: {e}");
                    saw_kill = true;
                    break;
                }
            }
        }
        assert!(saw_kill);
        exec.close().await.unwrap();
        assert_eq!(exec.mem_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(exec.disk_tracker_for_test().unwrap().bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }

    // 3. Early Drop without Close (`FinalDetach` + `mark_closed()`).
    {
        let tmp = TestTempDir::new("cleanup_drop");
        let (sctx, _sess_tracker) = make_session_with_quota(64, 180 * 1024);
        let ctx = make_exec_ctx(&sctx);
        let build_chunks = make_padded_chunks(1024, 64, 1024, 512);
        let probe_chunks = make_padded_chunks(256, 64, 32, 512);
        let mut exec = build_padded_v2_exec(
            &sctx,
            JoinType::InnerJoin,
            true,
            4,
            probe_chunks,
            build_chunks,
            None,
            None,
            tmp.path(),
        );
        let done_rx = exec.last_owner_gone();
        exec.open(&ctx).await.unwrap();
        let mem = Arc::clone(exec.mem_tracker_for_test().unwrap());
        let disk = Arc::clone(exec.disk_tracker_for_test().unwrap());
        let mut out = exec::new_first_chunk(&exec);
        let _ = exec.next(&ctx, &mut out).await;
        drop(exec); // drop without Close!
        wait_last_owner_gone(done_rx).await;
        assert_eq!(mem.bytes_consumed(), 0);
        assert_eq!(disk.bytes_consumed(), 0);
        assert_eq!(count_files_in_dir(tmp.path()), 0);
    }
}

/// Ported from Go `TestInnerJoinUnderApplyExec` / `TestOuterJoinUnderApplyExec`: runs
/// `HashJoinV2Exec` (InnerJoin and LeftOuterJoin) as the inner child of `NestedLoopApplyExec`
/// with a correlated column referenced inside the join's `other_condition`, verifying `EvalState`
/// propagation across multiple re-`Open`s and exact result parity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_inner_and_outer_join_v2_under_apply_exec() {
    let _guard = SpillGlobalsFixture::acquire().await;
    let ft_int = new_field_type(TypeLonglong);

    for join_type in [JoinType::InnerJoin, JoinType::LeftOuterJoin] {
        let (sctx, _sess_tracker) = make_session_with_quota(16, -1);
        let ctx = make_exec_ctx(&sctx);

        // Outer Apply table: 3 rows with threshold `outer_t = 10, 20, 30`.
        let outer_col = Arc::new(Column {
            unique_id: 100,
            index: 0,
            ret_type: Arc::new(ft_int.clone()),
            ..Column::default()
        });
        let outer_schema = new_schema(vec![Arc::clone(&outer_col)]);
        let mut outer_chk = new_chunk_with_capacity(std::slice::from_ref(&ft_int), 3);
        for t in [10i64, 20, 30] {
            outer_chk.append_int64(0, t);
        }
        let outer_exec = Box::new(MockBatchExec::new(
            &sctx,
            outer_schema.clone(),
            vec![outer_chk],
            None,
        ));

        // Inner HashJoinV2: left `(lk, lv)` JOIN right `(rk, rv)` ON lk = rk AND lv + rv > outer_t.
        let l_schema = new_schema(vec![
            Arc::new(Column {
                unique_id: 1,
                index: 0,
                ret_type: Arc::new(ft_int.clone()),
                ..Column::default()
            }),
            Arc::new(Column {
                unique_id: 2,
                index: 1,
                ret_type: Arc::new(ft_int.clone()),
                ..Column::default()
            }),
        ]);
        let r_schema = new_schema(vec![
            Arc::new(Column {
                unique_id: 3,
                index: 0,
                ret_type: Arc::new(ft_int.clone()),
                ..Column::default()
            }),
            Arc::new(Column {
                unique_id: 4,
                index: 1,
                ret_type: Arc::new(ft_int.clone()),
                ..Column::default()
            }),
        ]);
        let l_rows = [(1i64, 5i64), (2, 15), (3, 25)];
        let r_rows = [(1i64, 8i64), (2, 10), (3, 10)];
        let mut l_chk = new_chunk_with_capacity(&[ft_int.clone(), ft_int.clone()], 3);
        for &(k, v) in &l_rows {
            l_chk.append_int64(0, k);
            l_chk.append_int64(1, v);
        }
        let mut r_chk = new_chunk_with_capacity(&[ft_int.clone(), ft_int.clone()], 3);
        for &(k, v) in &r_rows {
            r_chk.append_int64(0, k);
            r_chk.append_int64(1, v);
        }

        let cor_col = CorrelatedColumn::new((*outer_col).clone());
        let lv_expr = Expr::Column(Column {
            unique_id: 2,
            index: 1,
            ret_type: Arc::new(ft_int.clone()),
            ..Column::default()
        })
        .into_ref();
        let rv_expr = Expr::Column(Column {
            unique_id: 4,
            index: 3,
            ret_type: Arc::new(ft_int.clone()),
            ..Column::default()
        })
        .into_ref();
        let sum_expr = new_function(
            &*sctx.get_expr_ctx(),
            ast::Plus,
            ft_int.clone(),
            vec![lv_expr, rv_expr],
        )
        .unwrap();
        let other_cond: ExprRef = new_function(
            &*sctx.get_expr_ctx(),
            ast::GT,
            new_field_type(TypeTiny),
            vec![sum_expr, Expr::CorrelatedColumn(cor_col.clone()).into_ref()],
        )
        .unwrap();

        let inner_out_schema = new_schema(vec![
            Arc::clone(&l_schema.columns[0]),
            Arc::clone(&l_schema.columns[1]),
            Arc::new(Column {
                index: 2,
                ..(*r_schema.columns[0]).clone()
            }),
            Arc::new(Column {
                index: 3,
                ..(*r_schema.columns[1]).clone()
            }),
        ]);
        let cfg = HashJoinV2Config {
            eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
            enable_vectorized_expression: sctx.vars.enable_vectorized_expression,
            enable_tmp_storage_on_oom: false,
            init_chunk_size: 16,
            max_chunk_size: 16,
            join_type,
            concurrency: 2,
            right_as_build_side: true,
            build_side_child: 1,
            build_filter: Vec::new(),
            probe_filter: Vec::new(),
            other_condition: vec![other_cond],
            l_used: vec![0, 1],
            r_used: vec![0, 1],
            l_used_in_other_condition: vec![1],
            r_used_in_other_condition: vec![1],
            build_key_col_idx: vec![0],
            build_types: vec![ft_int.clone(), ft_int.clone()],
            build_key_types: vec![ft_int.clone()],
            probe_key_col_idx: vec![0],
            probe_key_types: vec![ft_int.clone()],
            joined_types: vec![
                ft_int.clone(),
                ft_int.clone(),
                ft_int.clone(),
                ft_int.clone(),
            ],
        };
        let hj_base = new_base_executor(
            &sctx.vars,
            &sctx.sql_killer(),
            Some(inner_out_schema.clone()),
            88,
            vec![
                Box::new(MockBatchExec::new(&sctx, l_schema, vec![l_chk], None)),
                Box::new(MockBatchExec::new(&sctx, r_schema, vec![r_chk], None)),
            ],
        );
        let hj_exec = Box::new(new_hash_join_v2_exec(hj_base, cfg));

        let apply_out_schema = new_schema(vec![
            Arc::clone(&outer_col),
            Arc::new(Column {
                index: 1,
                ..(*inner_out_schema.columns[0]).clone()
            }),
            Arc::new(Column {
                index: 2,
                ..(*inner_out_schema.columns[1]).clone()
            }),
            Arc::new(Column {
                index: 3,
                ..(*inner_out_schema.columns[2]).clone()
            }),
            Arc::new(Column {
                index: 4,
                ..(*inner_out_schema.columns[3]).clone()
            }),
        ]);
        let joiner_ctx = JoinerCtx {
            eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
            enable_vectorized_expression: sctx.vars.enable_vectorized_expression,
            init_chunk_size: 16,
            max_chunk_size: 16,
        };
        let lhs_types = vec![ft_int.clone()];
        let rhs_types = vec![
            ft_int.clone(),
            ft_int.clone(),
            ft_int.clone(),
            ft_int.clone(),
        ];
        let used = [vec![0], vec![0, 1, 2, 3]];
        let joiner = new_joiner(
            &joiner_ctx,
            JoinType::InnerJoin,
            false,
            &[],
            Vec::new(),
            &lhs_types,
            &rhs_types,
            Some(&used),
            false,
        )
        .unwrap();
        let apply_ctx = ApplyExecCtx {
            eval_ctx: sctx.get_expr_ctx().get_eval_ctx(),
            enable_vectorized_expression: sctx.vars.enable_vectorized_expression,
            mem_quota_apply_cache: 0,
            stmt_mem_tracker: sctx.vars.stmt_ctx().mem_tracker.clone(),
            stmt_runtime_stats_coll: sctx.vars.stmt_ctx().runtime_stats_coll.clone(),
        };
        let apply_base = new_base_executor_v2(
            &sctx.vars,
            &sctx.sql_killer(),
            Some(apply_out_schema),
            99,
            vec![outer_exec, hj_exec],
        );
        let mut apply = new_nested_loop_apply_exec(NestedLoopApplyParts {
            base: apply_base,
            ctx: apply_ctx,
            inner_filter: Vec::new(),
            outer_filter: Vec::new(),
            joiner,
            can_use_cache: false,
            outer_schema: vec![Arc::new(cor_col)],
            outer: false,
        });

        apply.open(&ctx).await.unwrap();
        let mut out = exec::new_first_chunk(&apply);
        let mut got = Vec::new();
        loop {
            apply.next(&ctx, &mut out).await.unwrap();
            if out.num_rows() == 0 {
                break;
            }
            for r in 0..out.num_rows() {
                let row = out.get_row(r);
                let g = |c| (!row.is_null(c)).then(|| row.get_int64(c));
                got.push((g(0), g(1), g(2), g(3), g(4)));
            }
        }
        apply.close().await.unwrap();
        got.sort();

        // Oracle:
        // outer_t=10: (1,5)+(1,8)=13>10 MATCH; (2,15)+(2,10)=25>10 MATCH; (3,25)+(3,10)=35>10 MATCH
        // outer_t=20: (1,5) NO MATCH; (2,15)+(2,10)=25>20 MATCH; (3,25)+(3,10)=35>20 MATCH
        // outer_t=30: (1,5) NO MATCH; (2,15) NO MATCH; (3,25)+(3,10)=35>30 MATCH
        let mut want = Vec::new();
        for outer_t in [10i64, 20, 30] {
            for &(lk, lv) in &l_rows {
                let mut matched = false;
                for &(rk, rv) in &r_rows {
                    if lk == rk && lv + rv > outer_t {
                        want.push((Some(outer_t), Some(lk), Some(lv), Some(rk), Some(rv)));
                        matched = true;
                    }
                }
                if !matched && join_type == JoinType::LeftOuterJoin {
                    want.push((Some(outer_t), Some(lk), Some(lv), None, None));
                }
            }
        }
        want.sort();
        assert_eq!(
            got, want,
            "{join_type:?} under NestedLoopApplyExec mismatch"
        );
    }
}

/// Regression test for M1: `ExecutorBuilder::build_hash_join` captures `EnableTmpStorageOnOOM`
/// once into `HashJoinV2Config::enable_tmp_storage_on_oom`. Flipping `EnableTmpStorageOnOOM`
/// from `OFF` to `ON` between `build_hash_join` and `Open` (or between Apply re-`Open`s) must
/// NOT register a live `HashJoinSpillAction` on an executor built under `OFF`.
#[tokio::test]
async fn test_builder_captures_oom_spill_flag_once_no_mid_query_flip() {
    use tidb_planner::PhysicalPlan as _;
    use tidb_planner::core::physical_plans::PhysicalHashJoin;
    use tidb_sessionctx::variable::tidb_vars::EnableTmpStorageOnOOM;

    use crate::adapter::TelemetryInfo;
    use crate::builder::new_executor_builder;
    use crate::testutil::TmpStorageOomOffGuard;

    let (mut sctx, _sess_tracker) = make_session_with_quota(64, 1024);
    sctx.vars.use_hash_join_v2 = true;
    let ft = new_field_type(TypeLonglong);
    let expr_ctx = sctx.get_expr_ctx();

    let l_col = Arc::new(Column {
        unique_id: 1,
        index: 0,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    });
    let r_col = Arc::new(Column {
        unique_id: 2,
        index: 0,
        ret_type: Arc::new(ft.clone()),
        ..Column::default()
    });
    let (l_plan, _) = crate::testutil::mock_plan_with_column(4, Arc::clone(&l_col));
    let (r_plan, _) = crate::testutil::mock_plan_with_column(4, Arc::clone(&r_col));
    let eq = new_function(
        &*expr_ctx,
        ast::EQ,
        new_field_type(TypeTiny),
        vec![
            Expr::Column((*l_col).clone()).into_ref(),
            Expr::Column(Column {
                index: 1,
                ..(*r_col).clone()
            })
            .into_ref(),
        ],
    )
    .unwrap();
    let mut hj = PhysicalHashJoin {
        concurrency: 4,
        equal_conditions: vec![eq],
        ..PhysicalHashJoin::default()
    };
    hj.join_type = JoinType::InnerJoin;
    hj.inner_child_idx = 1;
    hj.left_join_keys = vec![Arc::clone(&l_col)];
    hj.right_join_keys = vec![Arc::clone(&r_col)];
    hj.is_null_eq = vec![false];
    hj.set_schema(new_schema(vec![
        l_col,
        Arc::new(Column {
            index: 1,
            ..(*r_col).clone()
        }),
    ]));
    hj.base_join.sp.base.children = vec![l_plan, r_plan];

    // 1. Build under EnableTmpStorageOnOOM = OFF -> routes to HashJoinV2Exec with flag captured false.
    let mut exec = {
        let _off = TmpStorageOomOffGuard::acquire().await;
        let mut b = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
        b.build_hash_join(&mut sctx, &hj).await.unwrap()
    };
    assert_eq!(exec.go_type_name(), "*join.HashJoinV2Exec");

    // 2. Flip global EnableTmpStorageOnOOM = ON before Open (simulating concurrent SET GLOBAL).
    let _on = SpillGlobalsFixture::acquire().await;
    assert!(
        EnableTmpStorageOnOOM.load(Ordering::SeqCst),
        "global EnableTmpStorageOnOOM must be ON before Open"
    );

    // 3. Open (and re-Open, as under ApplyExec): must NOT register HashJoinSpillAction.
    let ctx = make_exec_ctx(&sctx);
    for round in 0..2 {
        exec.open(&ctx).await.unwrap();
        let stmt_tracker = sctx.vars.stmt_ctx().mem_tracker.as_ref().unwrap();
        let err = stmt_tracker.consume(2048).unwrap_err();
        assert_eq!(
            err.code(),
            8175,
            "round {round}: executor built under OFF must escalate to 8175 (no spill action registered) even after global flip to ON: {err}"
        );
        let _ = stmt_tracker.consume(-2048);
        exec.close().await.unwrap();
    }

    // 4. Also verify direct HashJoinV2Exec::has_spill_action_for_test() stays false when built
    //    with enable_tmp_storage_on_oom = false while global EnableTmpStorageOnOOM is ON.
    let mut b2 = new_executor_builder(&sctx, None, Arc::new(TelemetryInfo::default()));
    let l_mock = Box::new(MockBatchExec::new(
        &sctx,
        new_schema(vec![Arc::new(Column {
            unique_id: 1,
            index: 0,
            ret_type: Arc::new(ft.clone()),
            ..Column::default()
        })]),
        Vec::new(),
        None,
    ));
    let r_mock = Box::new(MockBatchExec::new(
        &sctx,
        new_schema(vec![Arc::new(Column {
            unique_id: 2,
            index: 0,
            ret_type: Arc::new(ft),
            ..Column::default()
        })]),
        Vec::new(),
        None,
    ));
    let mut v2_direct = b2
        .build_hash_join_v2_from_child_execs(&mut sctx, &hj, l_mock, r_mock, false)
        .unwrap();
    v2_direct.open(&ctx).await.unwrap();
    assert!(
        !v2_direct.has_spill_action_for_test(),
        "HashJoinV2Exec built with enable_tmp_storage_on_oom=false must not register spill_action even when global flag is ON"
    );
    v2_direct.close().await.unwrap();
}
