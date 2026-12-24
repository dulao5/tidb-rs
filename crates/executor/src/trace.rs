//! go-file: pkg/executor/trace.go
//!
//! `TRACE` and `TRACE PLAN` executor (`TraceExec`, blocks `D14.2` & `D14.3`):
//! - Default `TRACE PLAN <stmt>`: writes `trace.json` (encoded with `escape_html = false` +
//!   trailing `\n`, or `"null\n"` when the inner statement does not trigger `doOptimize`) into a
//!   standard DEFLATE ZIP archive `<GetOptimizerTraceDirName()>/optimizer_trace_<url_safe_b64_padded>_<unix_nano>.zip`
//!   and returns the filename in column 0 (`Dump_link`).
//! - `TRACE PLAN TARGET = 'estimation'`: returns inline `CE_trace` JSON bytes.
//! - `TRACE PLAN TARGET = 'debug'`: returns inline `Debug_trace` JSON bytes (`D14.3` TR-2).
//! - `TRACE [FORMAT = 'row' | 'json' | 'log']`: formats spans collected during runtime execution
//!   by `Session::run_stmt` (`execute_child` + `drain_record_set`) into row tree, 4096-byte-chunked
//!   `appdash` JSON, or `TIMESTAMP(6)` log rows (wrapped in `SortExec` by `build_trace`).

use std::io::Write as _;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine as _;
use rand::RngCore as _;
use tidb_base::Error;
use tidb_base::mysql;
use tidb_chunk::Chunk;
use tidb_execdetails::tracing::util::{
    JSON_CHUNK_MAX_BYTES, RawSpan, build_log_rows, build_row_tree, encode_appdash_json,
    split_json_chunks,
};
use tidb_types::time::{from_go_time, new_time};

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// RAII guard pushing a child runtime-trace span onto `SessionContext::set_trace_span` and
/// restoring the previous span before finishing the region on normal exit, cancellation, or panic.
pub(crate) struct SctxTraceSpanGuard<'a> {
    sctx: &'a mut dyn crate::glue::SessionContext,
    prev: Option<Option<tidb_execdetails::tracing::util::SpanHandle>>,
    region: tidb_execdetails::tracing::util::RegionGuard,
}

impl<'a> SctxTraceSpanGuard<'a> {
    // glue: D14.3 RAII trace-span scope guard for SessionContext
    pub(crate) fn enter(
        sctx: &'a mut dyn crate::glue::SessionContext,
        op_name: &'static str,
    ) -> Self {
        // Go `r, ctx := tracing.StartRegionEx(ctx, op_name)`: the session carries the span of ctx.
        let (region, span) =
            tidb_execdetails::tracing::util::start_region_ex(sctx.trace_span().as_ref(), op_name);
        let prev = span.map(|span| sctx.set_trace_span(Some(span)));
        Self { sctx, prev, region }
    }

    // glue: access active child span for kv/event logging
    pub(crate) fn span(&self) -> Option<&tidb_execdetails::tracing::util::SpanHandle> {
        self.region.span()
    }

    // glue: access cloned child span
    pub(crate) fn span_cloned(&self) -> Option<tidb_execdetails::tracing::util::SpanHandle> {
        self.region.span_cloned()
    }

    // glue: mutable SessionContext access while guard is held
    pub(crate) fn sctx(&mut self) -> &mut dyn crate::glue::SessionContext {
        self.sctx
    }
}

impl Drop for SctxTraceSpanGuard<'_> {
    // glue: D14.3 restore previous trace span before TraceRegion finishes on Drop
    fn drop(&mut self) {
        if let Some(prev) = self.prev.take() {
            self.sctx.set_trace_span(prev);
        }
    }
}

/// Payload prepared during `executorBuilder::build_trace` (or collected by `Session::run_stmt`
/// for runtime `TRACE`) and emitted on the first `TraceExec::next` call.
#[derive(Debug)]
pub(crate) enum TracePayload {
    /// Default `TRACE PLAN <stmt>`: pre-serialized `trace.json` bytes to package into a zip file.
    Plan(Vec<u8>),
    /// `TRACE PLAN TARGET = 'estimation'`: inline `CE_trace` JSON bytes (`escape_html = false` + `\n`).
    Ce(Vec<u8>),
    /// `TRACE PLAN TARGET = 'debug'`: inline `Debug_trace` JSON bytes (`escape_html = false` + `\n`).
    Debug(Vec<u8>),
    /// `TRACE [FORMAT = 'row']`: collected runtime spans rendered as indented tree rows.
    RuntimeRow(Vec<RawSpan>),
    /// `TRACE FORMAT = 'json'`: collected runtime spans rendered as 4096-byte-chunked `appdash` JSON.
    RuntimeJson(Vec<RawSpan>),
    /// `TRACE FORMAT = 'log'`: collected runtime spans rendered as 4-column log rows.
    RuntimeLog(Vec<RawSpan>),
}

/// `TraceExec` represents a root executor of a `TRACE PLAN` query (`pkg/executor/trace.go:54`).
pub struct TraceExec {
    base: BaseExecutorV2,
    exhausted: bool,
    payload: TracePayload,
    /// Optional output directory override for unit tests (`None` uses
    /// `tidb_domain::optimize_trace::get_optimizer_trace_dir_name()`).
    output_dir: Option<PathBuf>,
}

impl TraceExec {
    /// Creates a `TraceExec` with the given base executor and prepared payload.
    // glue: constructor for TraceExec
    pub(crate) fn new(base: BaseExecutorV2, payload: TracePayload) -> Self {
        Self {
            base,
            exhausted: false,
            payload,
            output_dir: None,
        }
    }

    /// Overrides the output directory (used by unit tests to keep temp files isolated).
    #[cfg(test)]
    pub(crate) fn with_output_dir(mut self, dir: PathBuf) -> Self {
        self.output_dir = Some(dir);
        self
    }

    // go: TraceExec.nextOptimizerPlanTrace L2 (inner OptimizeAstNode runs in buildTrace before Open so Blocked errors fall back cleanly and failed optimizations leave no orphan zip file)
    async fn next_optimizer_plan_trace(
        &mut self,
        json_bytes: Vec<u8>,
        req: &mut Chunk,
    ) -> Result<(), Error> {
        let dir_override = self.output_dir.clone();
        let build = move || -> Result<String, Error> {
            let zip_bytes = write_single_file_zip("trace.json", &json_bytes)
                .map_err(|e| tidb_base::errors::new(format!("zip optimizer trace failed: {e}")))?;
            generate_optimizer_trace_file(dir_override.as_deref(), &zip_bytes)
        };
        let file_name = match tokio::runtime::Handle::try_current() {
            Ok(handle) => handle.spawn_blocking(build).await.map_err(|e| {
                tidb_base::errors::new(format!("optimizer trace task failed: {e}"))
            })??,
            Err(_) => build()?,
        };
        req.append_string(0, file_name.as_bytes());
        self.exhausted = true;
        Ok(())
    }
    // go: TraceExec.nextRowJSON L2 (formats collected runtime spans as row tree or 4096B-chunked appdash JSON)
    fn next_row_json(&mut self, is_json: bool, req: &mut Chunk) -> Result<(), Error> {
        let spans = match &self.payload {
            TracePayload::RuntimeRow(s) | TracePayload::RuntimeJson(s) => s.as_slice(),
            _ => &[],
        };
        if !is_json {
            dfs_tree(spans, req);
            self.exhausted = true;
            return Ok(());
        }
        let data = encode_appdash_json(spans);
        for chunk in split_json_chunks(&data, JSON_CHUNK_MAX_BYTES) {
            req.append_string(0, &chunk);
        }
        self.exhausted = true;
        Ok(())
    }

    // go: TraceExec.nextTraceLog L2 (formats collected runtime spans as 4-column TIMESTAMP(6) log rows)
    fn next_trace_log(&mut self, req: &mut Chunk) -> Result<(), Error> {
        let spans = match &self.payload {
            TracePayload::RuntimeLog(s) => s.as_slice(),
            _ => &[],
        };
        generate_log_result(spans, req);
        self.exhausted = true;
        Ok(())
    }
}

/// Appends `TRACE [FORMAT = 'row']` rows to `chk` (`pkg/executor/trace.go:321-362`).
// go: dfsTree L2 (delegates tree reconstruction and dfs formatting to tidb-execdetails::tracing::util::build_row_tree)
pub(crate) fn dfs_tree(spans: &[RawSpan], chk: &mut Chunk) {
    for row in build_row_tree(spans) {
        chk.append_string(0, row.operation.as_bytes());
        chk.append_string(1, row.start_ts.as_bytes());
        chk.append_string(2, row.duration.as_bytes());
    }
}

/// Appends `TRACE FORMAT = 'log'` rows to `chk` (`pkg/executor/trace.go:364-388`).
// go: generateLogResult L2 (delegates log row extraction to tidb-execdetails::tracing::util::build_log_rows and converts timestamps via from_go_time fsp=6)
pub(crate) fn generate_log_result(all_spans: &[RawSpan], chk: &mut Chunk) {
    for row in build_log_rows(all_spans) {
        chk.append_time(
            0,
            new_time(from_go_time(&row.time), mysql::TypeTimestamp, 6),
        );
        chk.append_string(1, row.event.as_bytes());
        chk.append_string(2, row.tags.as_bytes());
        chk.append_string(3, row.span_name.as_bytes());
    }
}

#[async_trait]
impl Executor for TraceExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.TraceExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // glue: BaseExecutor.Open
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.exhausted = false;
        self.base.open(ctx).await
    }

    // go: TraceExec.Next L2 (dispatches prepared TRACE PLAN and collected runtime TRACE payloads)
    async fn next(&mut self, _ctx: &ExecCtx, chk: &mut Chunk) -> Result<(), Error> {
        chk.reset();
        if self.exhausted {
            return Ok(());
        }
        match &self.payload {
            TracePayload::Plan(json_bytes) => {
                let bytes = json_bytes.clone();
                self.next_optimizer_plan_trace(bytes, chk).await
            }
            TracePayload::Ce(json_bytes) => {
                // go: TraceExec.nextOptimizerCEPlanTrace L2 (inner OptimizeAstNode ran in buildTrace under N2)
                chk.append_bytes(0, json_bytes);
                self.exhausted = true;
                Ok(())
            }
            TracePayload::Debug(json_bytes) => {
                // go: TraceExec.nextOptimizerDebugPlanTrace L2 (inner OptimizeAstNode ran in buildTrace under N2)
                chk.append_bytes(0, json_bytes);
                self.exhausted = true;
                Ok(())
            }
            TracePayload::RuntimeRow(_) => self.next_row_json(false, chk),
            TracePayload::RuntimeJson(_) => self.next_row_json(true, chk),
            TracePayload::RuntimeLog(_) => self.next_trace_log(chk),
        }
    }

    // glue: BaseExecutor.Close
    async fn close(&mut self) -> Result<(), Error> {
        self.base.close().await
    }
}

/// Creates the optimizer trace zip file on disk using Go's exact naming scheme
/// (`optimizer_trace_<base64_url_safe_padded(16B)>_<unix_nano>.zip`) inside
/// `dir_override` or `domain.GetOptimizerTraceDirName()`. Removes the file if writing fails so
/// partial files are never left behind.
// go: generateOptimizerTraceFile L1
pub(crate) fn generate_optimizer_trace_file(
    dir_override: Option<&std::path::Path>,
    zip_bytes: &[u8],
) -> Result<String, Error> {
    let dir_path = match dir_override {
        Some(p) => p.to_path_buf(),
        None => tidb_domain::optimize_trace::get_optimizer_trace_dir_name(),
    };
    std::fs::create_dir_all(&dir_path)
        .map_err(|e| tidb_base::errors::new(format!("create optimizer trace dir failed: {e}")))?;

    let unix_nano = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0);
    let mut b = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut b);
    let key = base64::engine::general_purpose::URL_SAFE.encode(b);
    let file_name = format!("optimizer_trace_{key}_{unix_nano}.zip");
    let full_path = dir_path.join(&file_name);

    let write_res = (|| -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&full_path)?;
        f.write_all(zip_bytes)?;
        f.flush()
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&full_path);
        return Err(tidb_base::errors::new(format!(
            "write optimizer trace file failed: {err}"
        )));
    }
    Ok(file_name)
}

/// Encodes a single-entry PKZIP 2.0 DEFLATE archive containing `entry_name` -> `data`,
/// interoperable with Go's `archive/zip`, Python's `zipfile`, and `unzip`.
// glue: single-file DEFLATE ZIP encoder replacing Go archive/zip.Writer
pub(crate) fn write_single_file_zip(entry_name: &str, data: &[u8]) -> std::io::Result<Vec<u8>> {
    let name_bytes = entry_name.as_bytes();
    let name_len = u16::try_from(name_bytes.len()).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "zip entry name too long")
    })?;
    let uncompressed_len = u32::try_from(data.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "zip entry exceeds 4 GiB limit",
        )
    })?;

    let crc = crc32fast::hash(data);
    let mut encoder =
        flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data)?;
    let compressed = encoder.finish()?;
    let compressed_len = u32::try_from(compressed.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "compressed zip entry exceeds 4 GiB limit",
        )
    })?;

    let local_header_len = 30usize + name_bytes.len();
    let cd_offset = u32::try_from(local_header_len + compressed.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "zip archive exceeds 4 GiB limit",
        )
    })?;
    let cd_size = u32::try_from(46usize + name_bytes.len()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "zip central directory too large",
        )
    })?;

    let mut out = Vec::with_capacity(local_header_len + compressed.len() + cd_size as usize + 22);
    // Local file header (30 bytes + filename).
    out.extend_from_slice(&0x0403_4b50u32.to_le_bytes()); // signature
    out.extend_from_slice(&20u16.to_le_bytes()); // version needed (2.0)
    out.extend_from_slice(&0u16.to_le_bytes()); // general purpose bit flag
    out.extend_from_slice(&8u16.to_le_bytes()); // compression method (8 = DEFLATE)
    out.extend_from_slice(&0u16.to_le_bytes()); // last mod file time
    out.extend_from_slice(&0x0021u16.to_le_bytes()); // last mod file date (1980-01-01)
    out.extend_from_slice(&crc.to_le_bytes()); // crc-32
    out.extend_from_slice(&compressed_len.to_le_bytes()); // compressed size
    out.extend_from_slice(&uncompressed_len.to_le_bytes()); // uncompressed size
    out.extend_from_slice(&name_len.to_le_bytes()); // file name length
    out.extend_from_slice(&0u16.to_le_bytes()); // extra field length
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(&compressed);

    // Central directory file header (46 bytes + filename).
    out.extend_from_slice(&0x0201_4b50u32.to_le_bytes()); // signature
    out.extend_from_slice(&20u16.to_le_bytes()); // version made by
    out.extend_from_slice(&20u16.to_le_bytes()); // version needed
    out.extend_from_slice(&0u16.to_le_bytes()); // general purpose bit flag
    out.extend_from_slice(&8u16.to_le_bytes()); // compression method (DEFLATE)
    out.extend_from_slice(&0u16.to_le_bytes()); // last mod file time
    out.extend_from_slice(&0x0021u16.to_le_bytes()); // last mod file date
    out.extend_from_slice(&crc.to_le_bytes()); // crc-32
    out.extend_from_slice(&compressed_len.to_le_bytes()); // compressed size
    out.extend_from_slice(&uncompressed_len.to_le_bytes()); // uncompressed size
    out.extend_from_slice(&name_len.to_le_bytes()); // file name length
    out.extend_from_slice(&0u16.to_le_bytes()); // extra field length
    out.extend_from_slice(&0u16.to_le_bytes()); // file comment length
    out.extend_from_slice(&0u16.to_le_bytes()); // disk number start
    out.extend_from_slice(&0u16.to_le_bytes()); // internal file attributes
    out.extend_from_slice(&0u32.to_le_bytes()); // external file attributes
    out.extend_from_slice(&0u32.to_le_bytes()); // relative offset of local header
    out.extend_from_slice(name_bytes);

    // End of central directory record (22 bytes).
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes()); // signature
    out.extend_from_slice(&0u16.to_le_bytes()); // number of this disk
    out.extend_from_slice(&0u16.to_le_bytes()); // disk where CD starts
    out.extend_from_slice(&1u16.to_le_bytes()); // entries on this disk
    out.extend_from_slice(&1u16.to_le_bytes()); // total entries
    out.extend_from_slice(&cd_size.to_le_bytes()); // size of CD
    out.extend_from_slice(&cd_offset.to_le_bytes()); // offset of CD
    out.extend_from_slice(&0u16.to_le_bytes()); // comment length

    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::io::Read as _;

    use super::*;

    #[test]
    fn single_file_zip_round_trips_and_matches_deflate_crc() {
        let payload =
            br#"{"logical":null,"physical":null,"final":null,"isFastPlan":false,"note":"a<b&c>d"}
"#;
        let zip = write_single_file_zip("trace.json", payload).unwrap();
        assert_eq!(&zip[0..4], b"PK\x03\x04");
        // Verify local header filename and deflate payload.
        let name_len = u16::from_le_bytes([zip[26], zip[27]]) as usize;
        assert_eq!(&zip[30..30 + name_len], b"trace.json");
        let comp_len = u32::from_le_bytes([zip[18], zip[19], zip[20], zip[21]]) as usize;
        let stored_crc = u32::from_le_bytes([zip[14], zip[15], zip[16], zip[17]]);
        assert_eq!(stored_crc, crc32fast::hash(payload));

        let mut decoder =
            flate2::read::DeflateDecoder::new(&zip[30 + name_len..30 + name_len + comp_len]);
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded).unwrap();
        assert_eq!(decoded, payload);
    }

    #[test]
    fn generate_optimizer_trace_file_name_format_and_parseable_by_gc() {
        let dir = std::env::temp_dir().join(format!(
            "tidb_rs_trace_exec_test_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let zip = write_single_file_zip("trace.json", b"null\n").unwrap();
        let name = generate_optimizer_trace_file(Some(&dir), &zip).unwrap();

        assert!(name.starts_with("optimizer_trace_"), "got {name}");
        assert!(name.ends_with(".zip"), "got {name}");
        // Padded URL-safe base64 of 16 bytes is always 24 chars ending with "==".
        let rest = name.strip_prefix("optimizer_trace_").unwrap();
        let (key, ts_zip) = rest.rsplit_once('_').unwrap();
        assert_eq!(key.len(), 24, "base64 key length should be 24: {key}");
        assert!(key.ends_with("=="), "base64 key should be padded: {key}");
        assert!(ts_zip.ends_with(".zip"));
        assert!(tidb_domain::optimize_trace::parse_dump_file_time(&name).is_ok());

        let written = std::fs::read(dir.join(&name)).unwrap();
        assert_eq!(written, zip);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn trace_exec_open_next_close_emits_zip_and_exhausts() {
        let dir = std::env::temp_dir().join(format!(
            "tidb_rs_trace_exec_run_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let vars = tidb_sessionctx::variable::session::SessionVars::new(Box::new(
            crate::adapter::tests::Acc,
        ));
        let killer = tidb_memory::sqlkiller::SqlKiller::new();
        let ft = std::sync::Arc::new(tidb_types::field_type::new_field_type(
            tidb_base::mysql::TypeVarchar,
        ));
        let schema = tidb_expression::schema::new_schema(vec![std::sync::Arc::new(
            tidb_expression::Column {
                ret_type: ft,
                ..Default::default()
            },
        )]);
        let base = crate::internal::exec::executor::new_base_executor_v2(
            &vars,
            &killer,
            Some(schema),
            0,
            Vec::new(),
        );
        let payload = br#"{"logical":null,"physical":null,"final":null,"isFastPlan":false}
"#;
        let mut exec =
            TraceExec::new(base, TracePayload::Plan(payload.to_vec())).with_output_dir(dir.clone());
        let stmt_ctx = std::sync::Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx());
        let ctx = ExecCtx::new(stmt_ctx);
        exec.open(&ctx).await.unwrap();

        let mut chk = crate::internal::exec::executor::new_first_chunk(&exec);
        exec.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        let file_name = std::str::from_utf8(chk.get_row(0).get_bytes(0))
            .unwrap()
            .to_owned();
        assert!(file_name.starts_with("optimizer_trace_"));
        assert!(file_name.ends_with(".zip"));

        // Second next returns 0 rows.
        exec.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 0);
        exec.close().await.unwrap();

        let zip = std::fs::read(dir.join(&file_name)).unwrap();
        assert_eq!(&zip[0..4], b"PK\x03\x04");
        let name_len = u16::from_le_bytes([zip[26], zip[27]]) as usize;
        assert_eq!(&zip[30..30 + name_len], b"trace.json");
        let comp_len = u32::from_le_bytes([zip[18], zip[19], zip[20], zip[21]]) as usize;
        let mut decoder =
            flate2::read::DeflateDecoder::new(&zip[30 + name_len..30 + name_len + comp_len]);
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded).unwrap();
        assert_eq!(decoded, payload);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
