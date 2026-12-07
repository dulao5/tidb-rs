//! Test helpers of the hash aggregation kernels (N6 spec `specs/exceptions/N6-hashagg/spec.md`
//! §6.1): the kernels every HashAgg test runs under, the guard that switches the kernel of
//! this thread, the flat kernel's key batch as plain keys, and a capture of the process log. Used by the HashAgg tests, the kernel tests, the govec replay and the
//! `hashagg_bench` microbenchmark (an ignored test).

use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_expression::ExprRef;

use super::kernel::{set_test_kernel, set_test_seed};
use super::{GroupTable, HashAggKernel, KernelCtx, KernelTable, KeyBuffer};

/// The kernels every HashAgg test runs under (spec §6.1 C1): the faithful port, the flat
/// table, and both with any disagreement failing the statement.
pub(crate) const KERNELS: [HashAggKernel; 3] = [
    HashAggKernel::Faithful,
    HashAggKernel::Flat,
    HashAggKernel::CompareStrict,
];

/// The hash seed [`KernelGuard`] fixes.
pub(crate) const TEST_SEED: u64 = 0x0005_eed0_fa66;

/// Sets the kernel and a fixed hash seed ([`TEST_SEED`]) of the hash aggregations opened on
/// this thread until dropped.
pub(crate) struct KernelGuard;

impl KernelGuard {
    pub(crate) fn set(k: HashAggKernel) -> Self {
        set_test_kernel(Some(k));
        set_test_seed(Some(TEST_SEED));
        KernelGuard
    }
}

impl Drop for KernelGuard {
    fn drop(&mut self) {
        set_test_kernel(None);
        set_test_seed(None);
        super::kernel::set_test_hide_new_group(None);
    }
}

/// Runs `f` once under each of [`KERNELS`].
pub(crate) async fn each_kernel<F, Fut>(f: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    for k in KERNELS {
        let _g = KernelGuard::set(k);
        f().await;
    }
}

/// The flat kernel's key batch of `input`, as one `Vec` per row (spec §6.1 C3).
#[allow(clippy::too_many_arguments)]
pub(crate) fn key_batch_of(
    eval_ctx: &dyn tidb_expression::context::EvalContext,
    err_ctx: &tidb_sessionctx::errctx::Context,
    loc: &Arc<tidb_base::gostd::time::Location>,
    vec_enabled: bool,
    st: &tidb_expression::expression::EvalState,
    rpn: &mut tidb_expression::eval::RpnState,
    input: &Chunk,
    group_by_items: &[ExprRef],
) -> Result<Vec<Vec<u8>>, Error> {
    let mut b = super::key_batch::KeyBatch::default();
    b.encode(
        eval_ctx,
        err_ctx,
        loc,
        vec_enabled,
        st,
        rpn,
        input,
        group_by_items,
    )?;
    Ok((0..b.num_keys()).map(|i| b.key(i).to_vec()).collect())
}

/// Inserts `keys` (no aggregate function) into a table of `kernel`.
pub(crate) fn insert_keys(t: &mut KernelTable, kernel: &KernelCtx, keys: &[&[u8]]) {
    for k in keys {
        match (&mut *t, kernel) {
            (KernelTable::Faithful(t), KernelCtx::Faithful) => {
                t.find_or_insert_new(k, 0, &[], 0).unwrap();
            }
            (KernelTable::Flat(t), KernelCtx::Flat(h)) => {
                t.find_or_insert_new(k, h.hash(k), &[], 0).unwrap();
            }
            (KernelTable::Compare(t), KernelCtx::Compare(c)) => {
                let hash = super::compare::CompareGroupTable::hash_key(c, k);
                t.find_or_insert_new(k, hash, &[], 0).unwrap();
            }
            _ => panic!("the table is not of the kernel"),
        }
    }
}

/// The process-wide `tidb_log` logger writing text lines at debug level into a memory sink,
/// for as long as the capture lives (the other tests that install their own sink wait).
pub(crate) struct LogCapture {
    sink: Arc<tidb_log::sink::MemorySink>,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

impl LogCapture {
    /// Installs the logger (call before the code under test runs).
    pub(crate) async fn start() -> LogCapture {
        let lock = crate::testutil::PROCESS_LOGGER.lock().await;
        let sink = tidb_log::sink::MemorySink::new();
        let cfg = tidb_base::config::LogConfig {
            level: "debug".to_owned(),
            format: "text".to_owned(),
            disable_timestamp: false,
            disable_error_verbose: true,
            ..tidb_base::config::LogConfig::default()
        };
        tidb_log::init_logger_with_sinks(&cfg, "", Arc::clone(&sink) as _, None).unwrap();
        LogCapture { sink, _lock: lock }
    }

    /// The lines logged so far that end with ` [seed=<seed>]` or carry that field (tests
    /// running in parallel log too), each with its timestamp replaced by `<TS>` and the line
    /// number of its caller by `<LINE>`; the rest of the line is kept byte for byte.
    pub(crate) fn lines_with_seed(&self, seed: u64) -> Vec<String> {
        let field = format!(" [seed={seed}]");
        String::from_utf8(self.sink.snapshot())
            .unwrap()
            .lines()
            .filter(|l| l.contains(&field))
            .map(normalize_line)
            .collect()
    }
}

/// `[<timestamp>] [LEVEL] [file.rs:<n>] rest` → `[<TS>] [LEVEL] [file.rs:<LINE>] rest`.
fn normalize_line(line: &str) -> String {
    let (ts, rest) = line
        .strip_prefix('[')
        .and_then(|l| l.split_once("] "))
        .expect("a line starts with its timestamp");
    assert!(!ts.is_empty());
    let (level, rest) = rest.split_once("] [").expect("level, then caller");
    let (caller, rest) = rest.split_once(']').expect("the caller");
    let (file, line_no) = caller.rsplit_once(':').expect("file:line");
    assert!(line_no.bytes().all(|b| b.is_ascii_digit()), "{line}");
    format!("[<TS>] {level}] [{file}:<LINE>]{rest}")
}
