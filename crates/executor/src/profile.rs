//! go-file: pkg/util/profile/profile.go
//! go-file: pkg/util/profile/flamegraph.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/profile` (on-demand `D00.3` for `D06.6` `PERFORMANCE_SCHEMA`
//! profile tables): pprof protobuf decoder (`parse_profile` + `check_valid`), flamegraph tree
//! builder, Go `%.2g` percentage formatting, goroutine stack parser, and process-global local
//! CPU / heap profiler hooks wired by `tidb-server` / `tidb-server-bin`.

use std::collections::HashMap;
use std::io::Read as _;
use std::sync::Arc;
use std::time::Duration;

use flate2::read::GzDecoder;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use tidb_base::gostd::strconv::format_float;
use tidb_base::texttree::{
    TREE_LAST_NODE, TREE_MIDDLE_NODE, TREE_NODE_IDENTIFIER, indent4_child, pretty_identifier,
};
use tidb_base::{Error, errors};
use tidb_types::datum::{Datum, new_int_datum, new_string_datum};

/// `CPUProfileInterval` represents the default duration of sampling CPU (`profile.go:33`).
pub const CPU_PROFILE_INTERVAL: Duration = Duration::from_secs(30);

/// Maximum decompressed pprof payload size accepted by [`parse_profile`] (64 MiB safety cap).
const MAX_DECOMPRESSED_PROFILE_BYTES: u64 = 64 * 1024 * 1024;

/// Callback collecting a local CPU pprof payload (gzipped or raw protobuf) for `seconds`.
pub type LocalCpuProfileFn =
    Arc<dyn Fn(u64) -> BoxFuture<'static, Result<Vec<u8>, Error>> + Send + Sync>;

/// Callback collecting a local jemalloc heap pprof payload (gzipped or raw protobuf).
pub type LocalHeapProfileFn =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Vec<u8>, Error>> + Send + Sync>;

static GLOBAL_LOCAL_CPU_PROFILER: RwLock<Option<LocalCpuProfileFn>> = RwLock::new(None);
static GLOBAL_LOCAL_HEAP_PROFILER: RwLock<Option<LocalHeapProfileFn>> = RwLock::new(None);

/// Registers the process-global local CPU profiler callback (called by `tidb-server` at startup).
// glue: N0 callback registration from tidb-server pprof_http into tidb-executor::profile
pub fn register_local_cpu_profiler(f: LocalCpuProfileFn) {
    *GLOBAL_LOCAL_CPU_PROFILER.write() = Some(f);
}

/// Registers the process-global local heap profiler callback (called by `tidb-server-bin` at startup).
// glue: N0 callback registration from tidb-server-bin jemalloc profiler into tidb-executor::profile
pub fn register_local_heap_profiler(f: LocalHeapProfileFn) {
    *GLOBAL_LOCAL_HEAP_PROFILER.write() = Some(f);
}

/// Returns the currently registered process-global local CPU profiler callback, if any.
// glue: N0 callback accessor for SessionContext::local_cpu_profiler default
pub fn global_local_cpu_profiler() -> Option<LocalCpuProfileFn> {
    GLOBAL_LOCAL_CPU_PROFILER.read().as_ref().map(Arc::clone)
}

/// Returns the currently registered process-global local heap profiler callback, if any.
// glue: N0 callback accessor for SessionContext::local_heap_profiler default
pub fn global_local_heap_profiler() -> Option<LocalHeapProfileFn> {
    GLOBAL_LOCAL_HEAP_PROFILER.read().as_ref().map(Arc::clone)
}

// ---------------------------------------------------------------------------------------------
// Minimal google.perftools.profiles.Profile protobuf wire decoder + CheckValid (D00.3)

/// `ValueType` message in `google.perftools.profiles.Profile`.
#[derive(Clone, Debug, Default)]
pub struct PprofValueType {
    pub typ: i64,
    pub unit: i64,
}

/// `Sample` message in `google.perftools.profiles.Profile`.
#[derive(Clone, Debug, Default)]
pub struct PprofSample {
    pub location_id: Vec<u64>,
    pub value: Vec<i64>,
}

/// `Line` message inside `Location`.
#[derive(Clone, Debug, Default)]
pub struct PprofLine {
    pub function_id: u64,
    pub line: i64,
}

/// `Location` message in `google.perftools.profiles.Profile`.
#[derive(Clone, Debug, Default)]
pub struct PprofLocation {
    pub id: u64,
    pub line: Vec<PprofLine>,
}

/// `Function` message in `google.perftools.profiles.Profile`.
#[derive(Clone, Debug, Default)]
pub struct PprofFunction {
    pub id: u64,
    pub name: i64,
    pub system_name: i64,
    pub filename: i64,
}

/// Decoded `google.perftools.profiles.Profile` containing the fields used by TiDB's flamegraph
/// builder and `CheckValid`.
#[derive(Clone, Debug, Default)]
pub struct PprofProfile {
    pub sample_type: Vec<PprofValueType>,
    pub sample: Vec<PprofSample>,
    pub location: Vec<PprofLocation>,
    pub function: Vec<PprofFunction>,
    pub string_table: Vec<String>,
}

struct WireReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireReader<'a> {
    // glue: protobuf wire reader constructor
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    // glue: protobuf wire reader EOF check
    fn eof(&self) -> bool {
        self.pos >= self.buf.len()
    }

    // glue: protobuf varint decoder
    fn read_varint(&mut self) -> Result<u64, Error> {
        let mut out: u64 = 0;
        let mut shift: u32 = 0;
        loop {
            if self.pos >= self.buf.len() {
                return Err(errors::new("parsing profile: unexpected EOF in varint"));
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            if shift >= 64 || (shift == 63 && (b & 0x7f) > 1) {
                return Err(errors::new("parsing profile: varint overflow"));
            }
            out |= u64::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                return Ok(out);
            }
            shift += 7;
        }
    }

    // glue: protobuf length-delimited slice decoder
    fn read_bytes(&mut self) -> Result<&'a [u8], Error> {
        let len = self.read_varint()? as usize;
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| errors::new("parsing profile: length overflow"))?;
        if end > self.buf.len() {
            return Err(errors::new(
                "parsing profile: unexpected EOF in length-delimited field",
            ));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    // glue: protobuf tag decoder (field_number, wire_type)
    fn read_tag(&mut self) -> Result<(u32, u8), Error> {
        let tag = self.read_varint()?;
        let field = (tag >> 3) as u32;
        let wire = (tag & 0x7) as u8;
        if field == 0 {
            return Err(errors::new("parsing profile: invalid field number 0"));
        }
        Ok((field, wire))
    }

    // glue: protobuf unknown field skipper
    fn skip_field(&mut self, wire_type: u8) -> Result<(), Error> {
        match wire_type {
            0 => {
                let _ = self.read_varint()?;
                Ok(())
            }
            1 => {
                if self.pos.checked_add(8).is_none_or(|e| e > self.buf.len()) {
                    return Err(errors::new("parsing profile: unexpected EOF in fixed64"));
                }
                self.pos += 8;
                Ok(())
            }
            2 => {
                let _ = self.read_bytes()?;
                Ok(())
            }
            5 => {
                if self.pos.checked_add(4).is_none_or(|e| e > self.buf.len()) {
                    return Err(errors::new("parsing profile: unexpected EOF in fixed32"));
                }
                self.pos += 4;
                Ok(())
            }
            _ => Err(errors::new(format!(
                "parsing profile: unsupported wire type {wire_type}"
            ))),
        }
    }
}

// glue: decode ValueType submessage
fn decode_value_type(buf: &[u8]) -> Result<PprofValueType, Error> {
    let mut r = WireReader::new(buf);
    let mut vt = PprofValueType::default();
    while !r.eof() {
        let (field, wire) = r.read_tag()?;
        match (field, wire) {
            (1, 0) => vt.typ = r.read_varint()? as i64,
            (2, 0) => vt.unit = r.read_varint()? as i64,
            _ => r.skip_field(wire)?,
        }
    }
    Ok(vt)
}

// glue: decode Sample submessage (both packed and unpacked repeated fields)
fn decode_sample(buf: &[u8]) -> Result<PprofSample, Error> {
    let mut r = WireReader::new(buf);
    let mut s = PprofSample::default();
    while !r.eof() {
        let (field, wire) = r.read_tag()?;
        match (field, wire) {
            (1, 0) => s.location_id.push(r.read_varint()?),
            (1, 2) => {
                let mut pr = WireReader::new(r.read_bytes()?);
                while !pr.eof() {
                    s.location_id.push(pr.read_varint()?);
                }
            }
            (2, 0) => s.value.push(r.read_varint()? as i64),
            (2, 2) => {
                let mut pr = WireReader::new(r.read_bytes()?);
                while !pr.eof() {
                    s.value.push(pr.read_varint()? as i64);
                }
            }
            _ => r.skip_field(wire)?,
        }
    }
    Ok(s)
}

// glue: decode Line submessage
fn decode_line(buf: &[u8]) -> Result<PprofLine, Error> {
    let mut r = WireReader::new(buf);
    let mut l = PprofLine::default();
    while !r.eof() {
        let (field, wire) = r.read_tag()?;
        match (field, wire) {
            (1, 0) => l.function_id = r.read_varint()?,
            (2, 0) => l.line = r.read_varint()? as i64,
            _ => r.skip_field(wire)?,
        }
    }
    Ok(l)
}

// glue: decode Location submessage
fn decode_location(buf: &[u8]) -> Result<PprofLocation, Error> {
    let mut r = WireReader::new(buf);
    let mut loc = PprofLocation::default();
    while !r.eof() {
        let (field, wire) = r.read_tag()?;
        match (field, wire) {
            (1, 0) => loc.id = r.read_varint()?,
            (4, 2) => loc.line.push(decode_line(r.read_bytes()?)?),
            _ => r.skip_field(wire)?,
        }
    }
    Ok(loc)
}

// glue: decode Function submessage
fn decode_function(buf: &[u8]) -> Result<PprofFunction, Error> {
    let mut r = WireReader::new(buf);
    let mut f = PprofFunction::default();
    while !r.eof() {
        let (field, wire) = r.read_tag()?;
        match (field, wire) {
            (1, 0) => f.id = r.read_varint()?,
            (2, 0) => f.name = r.read_varint()? as i64,
            (3, 0) => f.system_name = r.read_varint()? as i64,
            (4, 0) => f.filename = r.read_varint()? as i64,
            _ => r.skip_field(wire)?,
        }
    }
    Ok(f)
}

/// Parses a gzipped or uncompressed `google.perftools.profiles.Profile` protobuf payload
/// (replacing `github.com/google/pprof/profile.Parse`).
///
/// Accepts both gzip-compressed (`\x1f\x8b`) and raw protobuf inputs, and validates via
/// [`PprofProfile::check_valid`]. Never panics on malformed or truncated data.
// glue: replacement for github.com/google/pprof/profile.Parse (gzip or raw protobuf + CheckValid)
pub fn parse_profile(data: &[u8]) -> Result<PprofProfile, Error> {
    let raw: Vec<u8> = if data.len() >= 2 && data[0] == 0x1f && data[1] == 0x8b {
        let mut decoder = GzDecoder::new(data).take(MAX_DECOMPRESSED_PROFILE_BYTES + 1);
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|e| errors::new(format!("parsing profile: gzip decode failed: {e}")))?;
        if out.len() as u64 > MAX_DECOMPRESSED_PROFILE_BYTES {
            return Err(errors::new(
                "parsing profile: decompressed profile exceeds safety limit",
            ));
        }
        out
    } else {
        data.to_vec()
    };

    let mut r = WireReader::new(&raw);
    let mut profile = PprofProfile::default();
    while !r.eof() {
        let (field, wire) = r.read_tag()?;
        match (field, wire) {
            (1, 2) => profile
                .sample_type
                .push(decode_value_type(r.read_bytes()?)?),
            (2, 2) => profile.sample.push(decode_sample(r.read_bytes()?)?),
            (4, 2) => profile.location.push(decode_location(r.read_bytes()?)?),
            (5, 2) => profile.function.push(decode_function(r.read_bytes()?)?),
            (6, 2) => {
                let s = std::str::from_utf8(r.read_bytes()?).map_err(|e| {
                    errors::new(format!("parsing profile: invalid UTF-8 string: {e}"))
                })?;
                profile.string_table.push(s.to_owned());
            }
            _ => r.skip_field(wire)?,
        }
    }
    profile.check_valid()?;
    Ok(profile)
}

impl PprofProfile {
    /// Port of `github.com/google/pprof/profile.Profile.CheckValid`: verifies string table,
    /// function/location IDs, line references, and sample value counts so malformed profiles
    /// always return an error instead of panicking.
    // glue: port of google/pprof/profile.Profile.CheckValid
    pub fn check_valid(&self) -> Result<(), Error> {
        let check_str = |idx: i64, what: &str| -> Result<(), Error> {
            if idx < 0 || (idx as usize) >= self.string_table.len() {
                return Err(errors::new(format!(
                    "malformed profile: {what} string index {idx} out of range (len {})",
                    self.string_table.len()
                )));
            }
            Ok(())
        };

        if self.string_table.is_empty() {
            return Err(errors::new("malformed profile: empty string table"));
        }
        if !self.string_table[0].is_empty() {
            return Err(errors::new(format!(
                "malformed profile: string_table[0] must be empty, got {:?}",
                self.string_table[0]
            )));
        }

        for st in &self.sample_type {
            check_str(st.typ, "sample_type.type")?;
            check_str(st.unit, "sample_type.unit")?;
        }

        let mut functions = HashMap::with_capacity(self.function.len());
        for f in &self.function {
            if f.id == 0 {
                return Err(errors::new("malformed profile: found function with id=0"));
            }
            if functions.insert(f.id, f).is_some() {
                return Err(errors::new(format!(
                    "malformed profile: found duplicate function id {}",
                    f.id
                )));
            }
            check_str(f.name, "function.name")?;
            check_str(f.system_name, "function.system_name")?;
            check_str(f.filename, "function.filename")?;
        }

        let mut locations = HashMap::with_capacity(self.location.len());
        for loc in &self.location {
            if loc.id == 0 {
                return Err(errors::new("malformed profile: found location with id=0"));
            }
            if locations.insert(loc.id, loc).is_some() {
                return Err(errors::new(format!(
                    "malformed profile: found duplicate location id {}",
                    loc.id
                )));
            }
            for line in &loc.line {
                if line.function_id == 0 || !functions.contains_key(&line.function_id) {
                    return Err(errors::new(format!(
                        "malformed profile: location {} references unknown function id {}",
                        loc.id, line.function_id
                    )));
                }
            }
        }

        let sample_len = self.sample_type.len();
        for (i, sample) in self.sample.iter().enumerate() {
            if sample.value.len() != sample_len {
                return Err(errors::new(format!(
                    "malformed profile: sample {i} has {} values, expected {sample_len}",
                    sample.value.len()
                )));
            }
            if sample.value.is_empty() {
                return Err(errors::new(format!(
                    "malformed profile: sample {i} has empty values"
                )));
            }
            for &loc_id in &sample.location_id {
                if loc_id == 0 || !locations.contains_key(&loc_id) {
                    return Err(errors::new(format!(
                        "malformed profile: sample {i} references unknown location id {loc_id}"
                    )));
                }
            }
        }
        Ok(())
    }

    // glue: safe string_table lookup after check_valid
    fn string_at(&self, idx: i64) -> &str {
        self.string_table
            .get(idx as usize)
            .map(String::as_str)
            .unwrap_or("")
    }
}

// ---------------------------------------------------------------------------------------------
// Go pkg/util/profile/flamegraph.go

struct FlamegraphNode {
    children: HashMap<u64, FlamegraphNode>,
    name: String,
    cum_value: i64,
}

// go: pkg/util/profile/flamegraph.go newFlamegraphNode L1
fn new_flamegraph_node() -> FlamegraphNode {
    FlamegraphNode {
        cum_value: 0,
        children: HashMap::new(),
        name: String::new(),
    }
}

impl FlamegraphNode {
    // go: pkg/util/profile/flamegraph.go flamegraphNode.add L1
    fn add(
        &mut self,
        sample: &PprofSample,
        locations: &HashMap<u64, &PprofLocation>,
        functions: &HashMap<u64, &PprofFunction>,
        profile: &PprofProfile,
    ) {
        let Some(&value) = sample.value.last() else {
            return;
        };
        if value == 0 {
            return;
        }
        let mut node = self;
        node.cum_value += value;
        for &loc_id in sample.location_id.iter().rev() {
            let child = node.children.entry(loc_id).or_insert_with(|| {
                let mut child = new_flamegraph_node();
                if let Some(loc) = locations.get(&loc_id)
                    && let Some(line) = loc.line.first()
                    && let Some(func) = functions.get(&line.function_id)
                {
                    child.name = profile.string_at(func.name).to_owned();
                }
                child
            });
            child.cum_value += value;
            node = child;
        }
    }

    // go: pkg/util/profile/flamegraph.go flamegraphNode.sortedChildren L1
    fn sorted_children(&self) -> Vec<(u64, &FlamegraphNode)> {
        let mut children: Vec<(u64, &FlamegraphNode)> =
            self.children.iter().map(|(&id, c)| (id, c)).collect();
        children.sort_by(|(id_a, a), (id_b, b)| {
            b.cum_value.cmp(&a.cum_value).then_with(|| id_a.cmp(id_b))
        });
        children
    }
}

struct FlamegraphCollector<'a> {
    profile: &'a PprofProfile,
    locations: HashMap<u64, &'a PprofLocation>,
    functions: HashMap<u64, &'a PprofFunction>,
    rows: Vec<Vec<Datum>>,
    total: i64,
    root_child: i64,
}

// go: pkg/util/profile/flamegraph.go newFlamegraphCollector L1
fn new_flamegraph_collector(p: &PprofProfile) -> FlamegraphCollector<'_> {
    let mut locations = HashMap::with_capacity(p.location.len());
    for loc in &p.location {
        locations.insert(loc.id, loc);
    }
    let mut functions = HashMap::with_capacity(p.function.len());
    for func in &p.function {
        functions.insert(func.id, func);
    }
    FlamegraphCollector {
        profile: p,
        locations,
        functions,
        rows: Vec::new(),
        total: 0,
        root_child: 0,
    }
}

impl<'a> FlamegraphCollector<'a> {
    // go: pkg/util/profile/flamegraph.go flamegraphCollector.locationName L1
    fn location_name(&self, loc_id: u64) -> (String, String) {
        let Some(loc) = self.locations.get(&loc_id) else {
            return ("<unknown>".to_owned(), "<unknown>".to_owned());
        };
        let Some(line) = loc.line.first() else {
            return ("<unknown>".to_owned(), "<unknown>".to_owned());
        };
        let Some(func) = self.functions.get(&line.function_id) else {
            return ("<unknown>".to_owned(), "<unknown>".to_owned());
        };
        let func_name = self.profile.string_at(func.name).to_owned();
        let file_line = format!("{}:{}", self.profile.string_at(func.filename), line.line);
        (func_name, file_line)
    }

    // go: pkg/util/profile/flamegraph.go flamegraphCollector.collectChild L1
    fn collect_child(
        &mut self,
        loc_id: u64,
        node: &FlamegraphNode,
        depth: i64,
        indent: &str,
        parent_cum_value: i64,
        is_last_child: bool,
    ) {
        let (func_name, file_line) = self.location_name(loc_id);
        self.rows.push(vec![
            new_string_datum(pretty_identifier(&func_name, indent, is_last_child)),
            new_string_datum(percentage(node.cum_value, self.total)),
            new_string_datum(percentage(node.cum_value, parent_cum_value)),
            new_int_datum(self.root_child),
            new_int_datum(depth),
            new_string_datum(file_line),
        ]);

        if node.children.is_empty() {
            return;
        }

        let indent4_child_str = indent4_child(indent, is_last_child);
        let children = node.sorted_children();
        let last_idx = children.len().saturating_sub(1);
        for (i, (child_loc_id, child)) in children.into_iter().enumerate() {
            self.collect_child(
                child_loc_id,
                child,
                depth + 1,
                &indent4_child_str,
                node.cum_value,
                i == last_idx,
            );
        }
    }

    // go: pkg/util/profile/flamegraph.go flamegraphCollector.collect L1
    fn collect(&mut self, root: &FlamegraphNode) {
        self.rows.push(vec![
            new_string_datum("root"),
            new_string_datum("100%"),
            new_string_datum("100%"),
            new_int_datum(0),
            new_int_datum(0),
            new_string_datum("root"),
        ]);
        if root.children.is_empty() {
            return;
        }
        self.total = root.cum_value;
        let indent4_child_str = indent4_child("", false);
        let children = root.sorted_children();
        let last_idx = children.len().saturating_sub(1);
        for (i, (child_loc_id, child)) in children.into_iter().enumerate() {
            self.root_child = (i + 1) as i64;
            self.collect_child(
                child_loc_id,
                child,
                1,
                &indent4_child_str,
                root.cum_value,
                i == last_idx,
            );
        }
    }
}

/// Formats `value / total` as a Go-compatible percentage string (`flamegraph.go:176-189`):
/// `99.95..=100.05` -> `"100%"`, `>= 1.0` -> `"%.2f%%"`, `< 1.0` -> `"%.2g%%"`.
// go: pkg/util/profile/flamegraph.go percentage L1
pub fn percentage(value: i64, total: i64) -> String {
    let ratio = if total != 0 {
        ((value as f64) / (total as f64)).abs() * 100.0
    } else {
        0.0
    };
    if (99.95..=100.05).contains(&ratio) {
        "100%".to_owned()
    } else if ratio >= 1.0 {
        format!("{ratio:.2}%")
    } else {
        format!("{}%", format_float(ratio, b'g', 2, 64))
    }
}

// ---------------------------------------------------------------------------------------------
// Go pkg/util/profile/profile.go

/// `Collector` converts pprof protobuf payloads and Go goroutine debug dumps into
/// `PERFORMANCE_SCHEMA.*_profile_*` datum rows (`pkg/util/profile/profile.go:36`).
#[derive(Clone, Default)]
pub struct Collector {
    /// CPU sampling interval (defaults to `CPU_PROFILE_INTERVAL` = 30s; overridable in tests).
    pub cpu_profile_interval: Option<Duration>,
    /// Local CPU profiler hook (defaults to [`global_local_cpu_profiler`]).
    pub local_cpu_profiler: Option<LocalCpuProfileFn>,
    /// Local heap profiler hook (defaults to [`global_local_heap_profiler`]).
    pub local_heap_profiler: Option<LocalHeapProfileFn>,
}

impl Collector {
    /// Parses a pprof payload (gzipped or raw protobuf) and returns flamegraph tree rows
    /// (`pkg/util/profile/profile.go:39-45`).
    // go: pkg/util/profile/profile.go Collector.ProfileReaderToDatums L2 (accepts &[u8] instead of io.Reader; uses custom CheckValid pprof parser)
    pub fn profile_reader_to_datums(&self, data: &[u8]) -> Result<Vec<Vec<Datum>>, Error> {
        let p = parse_profile(data)?;
        self.profile_to_datums(&p)
    }

    // go: pkg/util/profile/profile.go Collector.profileToFlamegraphNode L1
    fn profile_to_flamegraph_node(&self, p: &PprofProfile) -> Result<FlamegraphNode, Error> {
        p.check_valid()?;
        let mut locations = HashMap::with_capacity(p.location.len());
        for loc in &p.location {
            locations.insert(loc.id, loc);
        }
        let mut functions = HashMap::with_capacity(p.function.len());
        for func in &p.function {
            functions.insert(func.id, func);
        }
        let mut root = new_flamegraph_node();
        for sample in &p.sample {
            root.add(sample, &locations, &functions, p);
        }
        Ok(root)
    }

    // go: pkg/util/profile/profile.go Collector.profileToDatums L1
    fn profile_to_datums(&self, p: &PprofProfile) -> Result<Vec<Vec<Datum>>, Error> {
        let root = self.profile_to_flamegraph_node(p)?;
        let mut col = new_flamegraph_collector(p);
        col.collect(&root);
        Ok(col.rows)
    }

    /// Collects a local CPU profile flamegraph using the registered shared CPU sampler
    /// (`pkg/util/profile/profile.go:71-84`).
    // go: pkg/util/profile/profile.go Collector.cpuProfileGraph L2 (delegates to tidb-server shared CPU sampler callback)
    async fn cpu_profile_graph(&self) -> Result<Vec<Vec<Datum>>, Error> {
        let profiler = self
            .local_cpu_profiler
            .as_ref()
            .map(Arc::clone)
            .or_else(global_local_cpu_profiler)
            .ok_or_else(|| errors::new("CPU profiling is not enabled in this build"))?;
        let secs = self
            .cpu_profile_interval
            .unwrap_or(CPU_PROFILE_INTERVAL)
            .as_secs()
            .max(1);
        let bytes = profiler(secs).await?;
        self.profile_reader_to_datums(&bytes)
    }

    /// Returns the local TiDB profile flamegraph for `name` (`pkg/util/profile/profile.go:87-108`).
    ///
    /// - `"cpu"` -> local shared CPU sampler
    /// - `"heap"` -> local jemalloc heap profiler
    /// - Go-runtime-only names (`"mutex"`, `"allocs"`, `"block"`, `"goroutine"`) -> returns
    ///   Go's `"cannot retrieve <name> profile"` error (ruling `R11`, matching `pprof.Lookup(name) == nil`).
    // go: pkg/util/profile/profile.go Collector.ProfileGraph L2 (cpu/heap via local profiler callbacks; Go-runtime-only mutex/allocs/block/goroutine return "cannot retrieve <name> profile" under R11)
    pub async fn profile_graph(&self, name: &str) -> Result<Vec<Vec<Datum>>, Error> {
        if name.trim().eq_ignore_ascii_case("cpu") {
            return self.cpu_profile_graph().await;
        }
        if name == "heap" {
            let profiler = self
                .local_heap_profiler
                .as_ref()
                .map(Arc::clone)
                .or_else(global_local_heap_profiler)
                .ok_or_else(|| errors::new("heap profiling is not enabled in this build"))?;
            let bytes = profiler().await?;
            return self.profile_reader_to_datums(&bytes);
        }
        Err(errors::new(format!("cannot retrieve {name} profile")))
    }

    /// Parses Go `pprof.Lookup("goroutine").WriteTo(..., 2)` output into
    /// `(FUNCTION, ID, STATE, LOCATION)` rows (`pkg/util/profile/profile.go:111-154`).
    // go: pkg/util/profile/profile.go Collector.ParseGoroutines L1
    pub fn parse_goroutines(&self, content: &[u8]) -> Result<Vec<Vec<Datum>>, Error> {
        let text = std::str::from_utf8(content)
            .map_err(|e| errors::new(format!("goroutine dump is not valid UTF-8: {e}")))?;
        let mut rows = Vec::new();
        for goroutine in text.split("\n\n") {
            let Some(col_index) = goroutine.find(':') else {
                return Err(errors::new(
                    "goroutine incompatible with current go version",
                ));
            };
            let prefix_len = "goroutine".len() + 1;
            if col_index < prefix_len || !goroutine.starts_with("goroutine ") {
                return Err(errors::new(
                    "goroutine incompatible with current go version",
                ));
            }
            let header_part = goroutine[prefix_len..col_index].trim();
            let Some((id_str, state_raw)) = header_part.split_once(' ') else {
                return Err(errors::new(format!(
                    "incompatible goroutine headers: {}",
                    &goroutine[prefix_len..col_index]
                )));
            };
            let id: i64 = id_str
                .trim()
                .parse()
                .map_err(|e| errors::new(format!("invalid goroutine id: {id_str}: {e}")))?;
            let state = state_raw.trim_matches(|c| c == '[' || c == ']');
            let stack_body = goroutine[col_index + 1..].trim();
            let stack: Vec<&str> = if stack_body.is_empty() {
                Vec::new()
            } else {
                stack_body.split('\n').collect()
            };
            let frames = stack.len() / 2;
            for i in 0..frames {
                let fn_name = stack[i * 2];
                let loc = stack[i * 2 + 1];
                let identifier = if i == 0 {
                    fn_name.to_owned()
                } else if i == frames - 1 {
                    format!("{TREE_LAST_NODE}{TREE_NODE_IDENTIFIER}{fn_name}")
                } else {
                    format!("{TREE_MIDDLE_NODE}{TREE_NODE_IDENTIFIER}{fn_name}")
                };
                rows.push(vec![
                    new_string_datum(identifier),
                    new_int_datum(id),
                    new_string_datum(state),
                    new_string_datum(loc.trim()),
                ]);
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
pub(crate) mod testutil {
    use std::io::Write as _;

    use flate2::Compression;
    use flate2::write::GzEncoder;

    fn push_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut byte = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if v == 0 {
                break;
            }
        }
    }

    fn push_tag(out: &mut Vec<u8>, field: u32, wire: u8) {
        push_varint(out, (u64::from(field) << 3) | u64::from(wire));
    }

    fn push_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
        push_tag(out, field, 2);
        push_varint(out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }

    /// Encodes a minimal valid pprof protobuf with 2 sample types (`samples`, `cpu`),
    /// functions, locations, and samples.
    pub(crate) fn encode_sample_pprof(
        functions: &[(u64, &str, &str)],
        locations: &[(u64, Option<(u64, i64)>)],
        samples: &[(&[u64], &[i64])],
        gzip: bool,
    ) -> Vec<u8> {
        let mut strings: Vec<String> = vec![String::new(), "samples".into(), "count".into()];
        let mut intern = |s: &str| -> i64 {
            if let Some(pos) = strings.iter().position(|x| x == s) {
                pos as i64
            } else {
                strings.push(s.to_owned());
                (strings.len() - 1) as i64
            }
        };

        let mut out = Vec::new();
        // sample_type (field 1): 1 value type
        let mut st = Vec::new();
        push_tag(&mut st, 1, 0);
        push_varint(&mut st, 1);
        push_tag(&mut st, 2, 0);
        push_varint(&mut st, 2);
        push_bytes(&mut out, 1, &st);

        // samples (field 2)
        for (locs, vals) in samples {
            let mut sb = Vec::new();
            let mut packed_locs = Vec::new();
            for &l in *locs {
                push_varint(&mut packed_locs, l);
            }
            push_bytes(&mut sb, 1, &packed_locs);
            for &v in *vals {
                push_tag(&mut sb, 2, 0);
                push_varint(&mut sb, v as u64);
            }
            push_bytes(&mut out, 2, &sb);
        }

        // locations (field 4)
        for &(id, line_opt) in locations {
            let mut lb = Vec::new();
            push_tag(&mut lb, 1, 0);
            push_varint(&mut lb, id);
            if let Some((fn_id, line_no)) = line_opt {
                let mut line_b = Vec::new();
                push_tag(&mut line_b, 1, 0);
                push_varint(&mut line_b, fn_id);
                push_tag(&mut line_b, 2, 0);
                push_varint(&mut line_b, line_no as u64);
                push_bytes(&mut lb, 4, &line_b);
            }
            push_bytes(&mut out, 4, &lb);
        }

        // functions (field 5)
        for &(id, name, filename) in functions {
            let name_idx = intern(name);
            let file_idx = intern(filename);
            let mut fb = Vec::new();
            push_tag(&mut fb, 1, 0);
            push_varint(&mut fb, id);
            push_tag(&mut fb, 2, 0);
            push_varint(&mut fb, name_idx as u64);
            push_tag(&mut fb, 4, 0);
            push_varint(&mut fb, file_idx as u64);
            push_bytes(&mut out, 5, &fb);
        }

        // string_table (field 6)
        for s in &strings {
            push_bytes(&mut out, 6, s.as_bytes());
        }

        if gzip {
            let mut enc = GzEncoder::new(Vec::new(), Compression::default());
            enc.write_all(&out).unwrap();
            enc.finish().unwrap()
        } else {
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::encode_sample_pprof;
    use super::*;

    #[test]
    fn percentage_matches_go_2g_formatting() {
        assert_eq!(percentage(0, 0), "0%");
        assert_eq!(percentage(0, 100), "0%");
        assert_eq!(percentage(100, 100), "100%");
        assert_eq!(percentage(9995, 10000), "100%");
        assert_eq!(percentage(10005, 10000), "100%");
        assert_eq!(percentage(1234, 10000), "12.34%");
        assert_eq!(percentage(1, 100), "1.00%");
        assert_eq!(percentage(567, 1_000_000), "0.057%");
        assert_eq!(percentage(12, 100_000_000), "1.2e-05%");
    }

    #[test]
    fn parse_profile_accepts_gzip_and_raw_and_rejects_malformed() {
        let raw = encode_sample_pprof(
            &[(1, "main.work", "main.go"), (2, "main.leaf", "leaf.go")],
            &[(10, Some((1, 42))), (20, Some((2, 99))), (30, None)],
            &[(&[20, 10], &[70]), (&[30], &[30])],
            false,
        );
        let gz = encode_sample_pprof(
            &[(1, "main.work", "main.go"), (2, "main.leaf", "leaf.go")],
            &[(10, Some((1, 42))), (20, Some((2, 99))), (30, None)],
            &[(&[20, 10], &[70]), (&[30], &[30])],
            true,
        );
        let col = Collector::default();
        let rows_raw = col.profile_reader_to_datums(&raw).unwrap();
        let rows_gz = col.profile_reader_to_datums(&gz).unwrap();

        let as_str = |r: &[Datum]| -> Vec<String> {
            vec![
                String::from_utf8_lossy(r[0].get_bytes()).into_owned(),
                String::from_utf8_lossy(r[1].get_bytes()).into_owned(),
                String::from_utf8_lossy(r[2].get_bytes()).into_owned(),
                r[3].get_int64().to_string(),
                r[4].get_int64().to_string(),
                String::from_utf8_lossy(r[5].get_bytes()).into_owned(),
            ]
        };
        let raw_strs: Vec<Vec<String>> = rows_raw.iter().map(|r| as_str(r)).collect();
        let gz_strs: Vec<Vec<String>> = rows_gz.iter().map(|r| as_str(r)).collect();
        assert_eq!(raw_strs, gz_strs);
        assert_eq!(
            as_str(&rows_raw[0]),
            vec!["root", "100%", "100%", "0", "0", "root"]
        );
        assert_eq!(
            as_str(&rows_raw[1]),
            vec!["├─main.work", "70.00%", "70.00%", "1", "1", "main.go:42"]
        );
        assert_eq!(
            as_str(&rows_raw[2]),
            vec!["│ └─main.leaf", "70.00%", "100%", "1", "2", "leaf.go:99"]
        );
        assert_eq!(
            as_str(&rows_raw[3]),
            vec!["└─<unknown>", "30.00%", "30.00%", "2", "1", "<unknown>"]
        );

        // Malformed / corrupt payloads must return Err and never panic.
        assert!(col.profile_reader_to_datums(b"").is_err());
        assert!(col.profile_reader_to_datums(b"\x1f\x8bcorrupt").is_err());
        assert!(col.profile_reader_to_datums(b"\xff\xff\xff\xff").is_err());
        // Invalid location reference fails CheckValid.
        let bad_loc = encode_sample_pprof(
            &[(1, "main.work", "main.go")],
            &[(10, Some((1, 1)))],
            &[(&[999], &[10])],
            false,
        );
        assert!(col.profile_reader_to_datums(&bad_loc).is_err());
    }

    #[test]
    fn children_sort_by_cum_desc_then_loc_id_asc() {
        let raw = encode_sample_pprof(
            &[
                (1, "fn_high_loc", "a.go"),
                (2, "fn_low_loc", "b.go"),
                (3, "fn_bigger", "c.go"),
            ],
            &[(20, Some((1, 1))), (10, Some((2, 2))), (30, Some((3, 3)))],
            &[(&[20], &[25]), (&[10], &[25]), (&[30], &[50])],
            false,
        );
        let rows = Collector::default().profile_reader_to_datums(&raw).unwrap();
        let names: Vec<String> = rows
            .iter()
            .map(|r| String::from_utf8_lossy(r[0].get_bytes()).into_owned())
            .collect();
        assert_eq!(
            names,
            vec!["root", "├─fn_bigger", "├─fn_low_loc", "└─fn_high_loc"]
        );
    }

    #[test]
    fn parse_goroutines_matches_go() {
        let dump = concat!(
            "goroutine 1 [running]:\n",
            "main.inner()\n",
            "\t/src/main.go:10 +0x1\n",
            "main.outer()\n",
            "\t/src/main.go:20 +0x2\n",
            "main.main()\n",
            "\t/src/main.go:30 +0x3\n\n",
            "goroutine 2 [chan receive, 5 minutes]:\n",
            "runtime.gopark()\n",
            "\t/usr/local/go/src/runtime/proc.go:400 +0x4\n",
        );
        let rows = Collector::default()
            .parse_goroutines(dump.as_bytes())
            .unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0].get_bytes(), b"main.inner()");
        assert_eq!(rows[0][1].get_int64(), 1);
        assert_eq!(rows[0][2].get_bytes(), b"running");
        assert_eq!(rows[0][3].get_bytes(), b"/src/main.go:10 +0x1");
        assert_eq!(
            String::from_utf8_lossy(rows[1][0].get_bytes()),
            "├─main.outer()"
        );
        assert_eq!(
            String::from_utf8_lossy(rows[2][0].get_bytes()),
            "└─main.main()"
        );
        assert_eq!(rows[3][1].get_int64(), 2);
        assert_eq!(rows[3][2].get_bytes(), b"chan receive, 5 minutes");

        // Malformed goroutine dump returns Err, never panics.
        assert!(Collector::default().parse_goroutines(b"bad").is_err());
        assert!(Collector::default().parse_goroutines(b"x: y").is_err());
    }

    #[tokio::test]
    async fn profile_graph_r11_errors_use_go_pprof_names() {
        let col = Collector::default();
        for (name, expected) in [
            ("mutex", "cannot retrieve mutex profile"),
            ("allocs", "cannot retrieve allocs profile"),
            ("block", "cannot retrieve block profile"),
            ("goroutine", "cannot retrieve goroutine profile"),
        ] {
            let err = col.profile_graph(name).await.unwrap_err();
            assert_eq!(err.to_string(), expected);
        }
    }
}
