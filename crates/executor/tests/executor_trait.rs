//! The N3 executor interface as a trait object: Open / Next / Close through
//! `Box<dyn Executor>`, a child driven by its parent, and the context handed to both.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql::TypeLonglong;
use tidb_chunk::chunk::{Chunk, new_chunk_with_capacity};
use tidb_executor::internal::exec::executor::{BaseExecutorV2, new_base_executor_v2};
use tidb_executor::{ExecCtx, Executor};
use tidb_memory::sqlkiller::SqlKiller;
use tidb_sessionctx::stmtctx::new_stmt_ctx;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_types::field_type::new_field_type;

struct Acc;

impl GlobalVarAccessor for Acc {
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// The base executor of a test executor (no schema, no children).
fn base() -> BaseExecutorV2 {
    new_base_executor_v2(
        &SessionVars::new(Box::new(Acc)),
        &SqlKiller::new(),
        None,
        0,
        Vec::new(),
    )
}

/// Produces 0..n, at most `batch` rows per Next.
struct Numbers {
    base: BaseExecutorV2,
    next: i64,
    n: i64,
    batch: usize,
    opened: bool,
}

#[async_trait]
impl Executor for Numbers {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Numbers"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.opened = true;
        Ok(())
    }
    async fn next(&mut self, _ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        while self.next < self.n && chk.num_rows() < self.batch {
            chk.append_int64(0, self.next);
            self.next += 1;
        }
        Ok(())
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.opened = false;
        Ok(())
    }
}

/// Keeps the even numbers of its child.
struct Even {
    base: BaseExecutorV2,
    child: Box<dyn Executor>,
    buf: Chunk,
}

#[async_trait]
impl Executor for Even {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*test.Even"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.child.open(ctx).await
    }
    async fn next(&mut self, ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        loop {
            self.child.next(ctx, &mut self.buf).await?;
            if self.buf.num_rows() == 0 {
                return Ok(());
            }
            for i in 0..self.buf.num_rows() {
                let v = self.buf.get_row(i).get_int64(0);
                if v % 2 == 0 {
                    chk.append_int64(0, v);
                }
            }
            if chk.num_rows() > 0 {
                return Ok(());
            }
        }
    }
    async fn close(&mut self) -> Result<(), Error> {
        self.child.close().await
    }
}

fn int_chunk() -> Chunk {
    new_chunk_with_capacity(&[new_field_type(TypeLonglong)], 32)
}

#[test]
fn volcano_over_trait_objects() {
    let ctx = ExecCtx::new(Arc::new(new_stmt_ctx()));
    let mut root: Box<dyn Executor> = Box::new(Even {
        base: base(),
        child: Box::new(Numbers {
            base: base(),
            next: 0,
            n: 10,
            batch: 3,
            opened: false,
        }),
        buf: int_chunk(),
    });
    let got = futures::executor::block_on(async {
        root.open(&ctx).await?;
        let mut chk = int_chunk();
        let mut got = Vec::new();
        loop {
            root.next(&ctx, &mut chk).await?;
            if chk.num_rows() == 0 {
                break;
            }
            got.extend((0..chk.num_rows()).map(|i| chk.get_row(i).get_int64(0)));
        }
        root.close().await?;
        Ok::<_, Error>(got)
    })
    .unwrap();
    assert_eq!(got, [0, 2, 4, 6, 8]);
}

/// A worker task gets a clone of the context, which shares the statement context.
#[test]
fn exec_ctx_is_shared_with_workers() {
    let ctx = ExecCtx::new(Arc::new(new_stmt_ctx()));
    let worker = ctx.clone();
    std::thread::spawn(move || assert!(Arc::strong_count(&worker.stmt) >= 2))
        .join()
        .unwrap();
    assert_eq!(Arc::strong_count(&ctx.stmt), 1);
}

/// Exhaustively verifies that every production `impl Executor` in `crates/executor/src`
/// (including every executor built by `builder.rs`) returns a non-empty Go
/// `reflect.TypeOf(e).String()` value (`*<pkg>.<Type>`) from one of the verified Go v8.5.8
/// executor packages (`*executor.`, `*aggregate.`, `*join.`, `*sortexec.`, `*unionexec.`).
#[test]
fn production_executors_go_type_names_match_go_v858() {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    fn collect_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                collect_rs(&p, out);
            } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                out.push(p);
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    collect_rs(&src_dir, &mut files);
    files.sort();

    let allowed_pkgs = [
        "*executor.",
        "*aggregate.",
        "*join.",
        "*sortexec.",
        "*unionexec.",
    ];
    let mut found: BTreeMap<String, String> = BTreeMap::new();

    for path in files {
        let fname = path.file_name().unwrap().to_str().unwrap();
        if fname == "testutil.rs"
            || fname.ends_with("_test.rs")
            || fname.ends_with("_tests.rs")
            || fname == "tests.rs"
        {
            continue;
        }
        let content = std::fs::read_to_string(&path).unwrap();
        // Truncate at top-level `#[cfg(test)]` module so only production impls are checked.
        let prod_section = content.split("\n#[cfg(test)]").next().unwrap_or(&content);
        let lines: Vec<&str> = prod_section.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let trimmed = line.trim();
            let after_for = if let Some(rest) = trimmed.strip_prefix("impl Executor for ") {
                rest
            } else if let Some(rest) =
                trimmed.strip_prefix("impl crate::internal::exec::executor::Executor for ")
            {
                rest
            } else {
                continue;
            };
            let ty = after_for
                .split([' ', '{', '<'])
                .next()
                .unwrap_or_default()
                .to_owned();
            // `SqlDigestPrefetchChildExec` (`#1526` PR-2) is an internal Rust-only transparent
            // pass-through child wrapper with no Go counterpart; it delegates `go_type_name()`
            // directly to its wrapped inner child instead of fabricating a Go type name.
            if ty == "SqlDigestPrefetchChildExec" {
                assert!(
                    prod_section.contains(".go_type_name()"),
                    "SqlDigestPrefetchChildExec must delegate go_type_name() to its inner child"
                );
                continue;
            }
            // Look ahead inside the impl block for `fn go_type_name(&self) -> &'static str`
            let mut go_name: Option<String> = None;
            for j in (i + 1)..(i + 25).min(lines.len()) {
                if lines[j].contains("fn go_type_name") {
                    for line_k in &lines[(j + 1)..(j + 5).min(lines.len())] {
                        let s = line_k.trim();
                        if s.starts_with('"') && s.ends_with('"') {
                            go_name = Some(s.trim_matches('"').to_owned());
                            break;
                        }
                    }
                    break;
                }
            }
            let go_name = go_name.unwrap_or_else(|| {
                panic!(
                    "production Executor `{ty}` in {} missing literal go_type_name()",
                    path.display()
                )
            });
            assert!(
                allowed_pkgs.iter().any(|p| go_name.starts_with(p)),
                "unexpected Go package prefix for `{ty}`: {go_name:?}"
            );
            let suffix = go_name.split_once('.').unwrap().1;
            assert!(
                !suffix.is_empty()
                    && suffix
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_'),
                "invalid Go type name for `{ty}`: {go_name:?}"
            );
            found.insert(ty, go_name);
        }
    }

    assert!(
        found.len() >= 49,
        "expected at least 49 production Executor impls, found {}",
        found.len()
    );
    // Spot-check non-trivial package & unexported type mappings against Go v8.5.8.
    assert_eq!(found["HashAggExec"], "*aggregate.HashAggExec");
    assert_eq!(found["StreamAggExec"], "*aggregate.StreamAggExec");
    assert_eq!(found["HashJoinV1Exec"], "*join.HashJoinV1Exec");
    assert_eq!(found["NestedLoopApplyExec"], "*join.NestedLoopApplyExec");
    assert_eq!(
        found["ParallelNestedLoopApplyExec"],
        "*executor.ParallelNestedLoopApplyExec"
    );
    assert_eq!(found["SortExec"], "*sortexec.SortExec");
    assert_eq!(found["TopNExec"], "*sortexec.TopNExec");
    assert_eq!(found["UnionExec"], "*unionexec.UnionExec");
    assert_eq!(found["ShuffleReceiverExec"], "*executor.shuffleReceiver");
    assert_eq!(found["DDLJobsReaderExec"], "*executor.DDLJobsReaderExec");
    assert_eq!(
        found["TableReaderExecutor"],
        "*executor.TableReaderExecutor"
    );
    assert_eq!(found["TraceExec"], "*executor.TraceExec");
}
