//! go-file: pkg/statistics/cmsketch.go
//!
//! Count-Min sketch and TopN structures and query/decoding helpers (D11.1 parts 1 & 2).
//!
//! `TopN` (spec §2, N13 rule 3): Go caches the total count in the shared object on first
//! read (`sync.Once` in `calculateCount`), a write through a shared pointer. The Rust `TopN`
//! maintains `total_count` eagerly on construction and `&mut self` mutations (`append_top_n`,
//! `remove_val`), and keeps its items private, so the struct has no interior mutability and
//! `total_count` is always up to date.

#![allow(clippy::needless_range_loop)]

use std::cmp::Ordering;
use std::fmt::Write as _;

use protobuf::Message as _;
use tidb_base::Error;
use tidb_base::errors::trace;
use tidb_base::gostd::time::utc;
use tidb_chunk::Row;
use tidb_sessionctx::debugtrace::{TraceValue, enter_context_common, record_named_values};
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::{Datum, new_bytes_datum};

use crate::histogram::value_to_string_with_vars;

/// Go's `github.com/twmb/murmur3@v1.1.6` `Sum128` (seed 0, x64_128).
// go-dep: github.com/twmb/murmur3@v1.1.6 Sum128 L1
pub(crate) fn murmur3_sum128(data: &[u8]) -> (u64, u64) {
    const C1_128: u64 = 0x87c3_7b91_1142_53d5;
    const C2_128: u64 = 0x4cf5_ad43_2745_937f;

    let mut h1: u64 = 0;
    let mut h2: u64 = 0;
    let clen = data.len() as u64;

    let (chunks, rem) = data.as_chunks::<16>();
    for &chunk in chunks {
        let mut k1 = u64::from_le_bytes(chunk[0..8].try_into().expect("8 bytes"));
        let mut k2 = u64::from_le_bytes(chunk[8..16].try_into().expect("8 bytes"));

        k1 = k1.wrapping_mul(C1_128);
        k1 = k1.rotate_left(31);
        k1 = k1.wrapping_mul(C2_128);
        h1 ^= k1;

        h1 = h1.rotate_left(27);
        h1 = h1.wrapping_add(h2);
        h1 = h1.wrapping_mul(5).wrapping_add(0x52dc_e729);

        k2 = k2.wrapping_mul(C2_128);
        k2 = k2.rotate_left(33);
        k2 = k2.wrapping_mul(C1_128);
        h2 ^= k2;

        h2 = h2.rotate_left(31);
        h2 = h2.wrapping_add(h1);
        h2 = h2.wrapping_mul(5).wrapping_add(0x3849_5ab5);
    }

    let mut k1: u64 = 0;
    let mut k2: u64 = 0;
    let n = rem.len();
    if n >= 15 {
        k2 ^= u64::from(rem[14]) << 48;
    }
    if n >= 14 {
        k2 ^= u64::from(rem[13]) << 40;
    }
    if n >= 13 {
        k2 ^= u64::from(rem[12]) << 32;
    }
    if n >= 12 {
        k2 ^= u64::from(rem[11]) << 24;
    }
    if n >= 11 {
        k2 ^= u64::from(rem[10]) << 16;
    }
    if n >= 10 {
        k2 ^= u64::from(rem[9]) << 8;
    }
    if n >= 9 {
        k2 ^= u64::from(rem[8]);
        k2 = k2.wrapping_mul(C2_128);
        k2 = k2.rotate_left(33);
        k2 = k2.wrapping_mul(C1_128);
        h2 ^= k2;
    }
    if n >= 8 {
        k1 ^= u64::from(rem[7]) << 56;
    }
    if n >= 7 {
        k1 ^= u64::from(rem[6]) << 48;
    }
    if n >= 6 {
        k1 ^= u64::from(rem[5]) << 40;
    }
    if n >= 5 {
        k1 ^= u64::from(rem[4]) << 32;
    }
    if n >= 4 {
        k1 ^= u64::from(rem[3]) << 24;
    }
    if n >= 3 {
        k1 ^= u64::from(rem[2]) << 16;
    }
    if n >= 2 {
        k1 ^= u64::from(rem[1]) << 8;
    }
    if n >= 1 {
        k1 ^= u64::from(rem[0]);
        k1 = k1.wrapping_mul(C1_128);
        k1 = k1.rotate_left(31);
        k1 = k1.wrapping_mul(C2_128);
        h1 ^= k1;
    }

    h1 ^= clen;
    h2 ^= clen;

    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);

    h1 ^= h1 >> 33;
    h1 = h1.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h1 ^= h1 >> 33;
    h1 = h1.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h1 ^= h1 >> 33;

    h2 ^= h2 >> 33;
    h2 = h2.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h2 ^= h2 >> 33;
    h2 = h2.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h2 ^= h2 >> 33;

    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);

    (h1, h2)
}

/// CMSketch is used to estimate point queries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CMSketch {
    table: Vec<Vec<u32>>,
    count: u64,         // TopN is not counted in count
    default_value: u64, // In sampled data, if cmsketch returns a small value (less than avg value / 2), then this will returned.
    depth: i32,
    width: i32,
}

/// NewCMSketch returns a new CM sketch.
// go: NewCMSketch L1
pub fn new_cm_sketch(d: i32, w: i32) -> CMSketch {
    let depth = d as usize;
    let width = w as usize;
    let table = vec![vec![0u32; width]; depth];
    CMSketch {
        table,
        count: 0,
        default_value: 0,
        depth: d,
        width: w,
    }
}

impl CMSketch {
    // glue: read-only accessors for crate::debugtrace::trace_cm_sketch_info
    pub(crate) fn depth(&self) -> i32 {
        self.depth
    }

    // glue: read-only accessors for crate::debugtrace::trace_cm_sketch_info
    pub(crate) fn width(&self) -> i32 {
        self.width
    }

    // glue: read-only accessor for crate::debugtrace::trace_cm_sketch_info
    pub(crate) fn count(&self) -> u64 {
        self.count
    }

    /// MemoryUsage returns the total memory usage of a CMSketch.
    /// only calc the hashtable size(CMSketch.table) and the CMSketch.topN
    /// data are not tracked because size of CMSketch.topN take little influence
    /// We ignore the size of other metadata in CMSketch.
    // go: CMSketch.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        self.depth.wrapping_mul(self.width).wrapping_mul(4) as i64
    }

    // go: CMSketch.considerDefVal L1
    fn consider_def_val(&self, cnt: u64) -> bool {
        (cnt == 0
            || (cnt > self.default_value
                && cnt < 2u64.wrapping_mul(self.count / self.width as u64)))
            && self.default_value > 0
    }

    /// QueryBytes is used to query the count of specified bytes.
    // go: CMSketch.QueryBytes L1
    pub fn query_bytes(&self, d: &[u8]) -> u64 {
        let (h1, h2) = murmur3_sum128(d);
        self.query_hash_value(h1, h2)
    }

    /// queryHashValue estimates the count for the murmur3 hash `(h1, h2)`.
    // go: CMSketch.queryHashValue L1
    pub(crate) fn query_hash_value(&self, h1: u64, h2: u64) -> u64 {
        self.query_hash_value_with_trace(None, h1, h2)
    }

    /// queryHashValue with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of CMSketch.queryHashValue
    pub(crate) fn query_hash_value_with_trace(
        &self,
        sc: Option<&StatementContext>,
        h1: u64,
        h2: u64,
    ) -> u64 {
        let debug_trace = sc.is_some_and(|s| s.enable_optimizer_debug_trace);
        let _guard = sc.filter(|_| debug_trace).map(|s| {
            enter_context_common(
                s,
                "github.com/pingcap/tidb/pkg/statistics.(*CMSketch).queryHashValue",
            )
        });
        let depth = self.depth as usize;
        let width = self.width as u64;
        let mut vals = vec![0u32; depth];
        let mut origin_vals = if debug_trace {
            vec![0u32; depth]
        } else {
            Vec::new()
        };
        let mut min_value = u32::MAX;
        let mut use_default_value = false;
        // We want that when res is 0 before the noise is eliminated, the default value is not used.
        // So we need a temp value to distinguish before and after eliminating noise.
        let temp: u32 = 1;
        for i in 0..self.table.len() {
            let j = (h1.wrapping_add(h2.wrapping_mul(i as u64)) % width) as usize;
            let cell = self.table[i][j];
            if debug_trace {
                origin_vals[i] = cell;
            }
            if min_value > cell {
                min_value = cell;
            }
            let noise = self.count.wrapping_sub(cell as u64) / width.wrapping_sub(1);
            if cell == 0 {
                vals[i] = 0;
            } else if (cell as u64) < noise {
                vals[i] = temp;
            } else {
                vals[i] = cell.wrapping_sub(noise as u32).wrapping_add(temp);
            }
        }
        vals.sort_unstable();
        let mut res = vals[(depth - 1) / 2]
            .wrapping_add(vals[depth / 2].wrapping_sub(vals[(depth - 1) / 2]) / 2);
        if res > min_value.wrapping_add(temp) {
            res = min_value.wrapping_add(temp);
        }
        let result = if res == 0 {
            0
        } else {
            res = res.wrapping_sub(temp);
            if self.consider_def_val(res as u64) {
                use_default_value = true;
                self.default_value
            } else {
                res as u64
            }
        };
        if debug_trace && let Some(s) = sc {
            record_named_values(
                s,
                vec![
                    (
                        "Origin Values",
                        TraceValue::array(
                            origin_vals
                                .iter()
                                .map(|&v| TraceValue::uint(v as u64))
                                .collect(),
                        ),
                    ),
                    (
                        "Values",
                        TraceValue::array(
                            vals.iter().map(|&v| TraceValue::uint(v as u64)).collect(),
                        ),
                    ),
                    ("Use default value", TraceValue::bool(use_default_value)),
                    ("Result", TraceValue::uint(result)),
                ],
            );
        }
        result
    }

    /// TotalCount returns the total count in the sketch, it is only used for test.
    // go: CMSketch.TotalCount L1
    pub fn total_count(&self) -> u64 {
        self.count
    }

    /// Equal tests if two CM Sketch equal, it is only used for test.
    // go: CMSketch.Equal L1
    pub fn equal(&self, rc: &CMSketch) -> bool {
        self == rc
    }

    /// Copy makes a copy for current CMSketch.
    // go: CMSketch.Copy L1
    pub fn copy(&self) -> CMSketch {
        let mut tbl = Vec::with_capacity(self.depth as usize);
        for row in &self.table {
            tbl.push(row.clone());
        }
        CMSketch {
            count: self.count,
            width: self.width,
            depth: self.depth,
            table: tbl,
            default_value: self.default_value,
        }
    }

    /// GetWidthAndDepth returns the width and depth of CM Sketch.
    // go: CMSketch.GetWidthAndDepth L1
    pub fn get_width_and_depth(&self) -> (i32, i32) {
        (self.width, self.depth)
    }

    /// Default value accessor (for tests / proto serialization).
    // glue: accessor for CMSketch.defaultValue
    pub fn default_value(&self) -> u64 {
        self.default_value
    }

    /// Mutable setter for default value (for tests).
    // glue: setter for CMSketch.defaultValue
    pub fn set_default_value(&mut self, v: u64) {
        self.default_value = v;
    }

    /// Sets table rows and recomputes `count` (matches `CMSketchAndTopNFromProto`).
    // glue: constructor helper for tests / proto
    pub fn set_row_counters(&mut self, i: usize, counters: &[u32]) {
        self.count = 0;
        for (j, &counter) in counters.iter().enumerate() {
            self.table[i][j] = counter;
            self.count = self.count.wrapping_add(counter as u64);
        }
    }
}

/// QueryValue is used to query the count of specified value.
// go: QueryValue L1
pub fn query_value(
    sc: Option<&StatementContext>,
    c: Option<&CMSketch>,
    t: Option<&TopN>,
    val: &Datum,
) -> Result<u64, Error> {
    let tz = sc.map(|s| s.time_zone()).unwrap_or_else(utc);
    let (raw_data, err) = tablecodec::encode_value_datum(Some(&tz), Vec::new(), val);
    let err = match (sc, err) {
        (Some(sc), Err(e)) => sc.handle_error(e),
        (_, res) => res,
    };
    if let Err(e) = err {
        return Err(trace(e));
    }
    let (h1, h2) = murmur3_sum128(&raw_data);
    let (ret, ok) = top_n_query_with_trace(t, sc, &raw_data);
    if ok {
        return Ok(ret);
    }
    Ok(
        c.expect("CMSketch must be non-nil when value is not in TopN")
            .query_hash_value_with_trace(sc, h1, h2),
    )
}

/// CMSketchToProto converts CMSketch to its protobuf representation.
// go: CMSketchToProto L1
pub fn cm_sketch_to_proto(c: Option<&CMSketch>, topn: Option<&TopN>) -> tipb::CmSketch {
    let mut proto_sketch = tipb::CmSketch::new();
    if let Some(c) = c {
        let rows = proto_sketch.mut_rows();
        for row in &c.table {
            let mut proto_row = tipb::CmSketchRow::new();
            proto_row.set_counters(row.clone());
            rows.push(proto_row);
        }
        proto_sketch.set_default_value(c.default_value);
    }
    if let Some(topn) = topn {
        let proto_top_n = proto_sketch.mut_top_n();
        for data_meta in &topn.top_n {
            let mut item = tipb::CmSketchTopN::new();
            item.set_data(data_meta.encoded.clone());
            item.set_count(data_meta.count);
            proto_top_n.push(item);
        }
    }
    proto_sketch
}

/// CMSketchAndTopNFromProto converts CMSketch and TopN from its protobuf representation.
// go: CMSketchAndTopNFromProto L1
pub fn cm_sketch_and_top_n_from_proto(
    proto_sketch: Option<&tipb::CmSketch>,
) -> (Option<CMSketch>, Option<TopN>) {
    let Some(proto_sketch) = proto_sketch else {
        return (None, None);
    };
    let ret_top_n = top_n_from_proto(proto_sketch.get_top_n());
    let rows = proto_sketch.get_rows();
    if rows.is_empty() {
        return (None, ret_top_n);
    }
    let mut c = new_cm_sketch(rows.len() as i32, rows[0].get_counters().len() as i32);
    for (i, row) in rows.iter().enumerate() {
        c.count = 0;
        for (j, &counter) in row.get_counters().iter().enumerate() {
            c.table[i][j] = counter;
            c.count = c.count.wrapping_add(counter as u64);
        }
    }
    c.default_value = proto_sketch.get_default_value();
    (Some(c), ret_top_n)
}

/// TopNFromProto converts TopN from its protobuf representation.
// go: TopNFromProto L1
pub fn top_n_from_proto(proto_top_n: &[tipb::CmSketchTopN]) -> Option<TopN> {
    if proto_top_n.is_empty() {
        return None;
    }
    let mut top_n = new_top_n(proto_top_n.len());
    for e in proto_top_n {
        top_n.append_top_n(e.get_data().to_vec(), e.get_count());
    }
    top_n.sort();
    Some(top_n)
}

/// DecodeCMSketchAndTopN decode a CMSketch from the given byte slice.
// go: DecodeCMSketchAndTopN L1
pub fn decode_cm_sketch_and_top_n(
    data: Option<&[u8]>,
    top_n_rows: &[Row<'_>],
) -> Result<(Option<CMSketch>, Option<TopN>), Error> {
    if data.is_none() && top_n_rows.is_empty() {
        return Ok((None, None));
    }
    let data = data.unwrap_or(&[]);
    if data.is_empty() {
        return Ok((None, decode_top_n(top_n_rows)));
    }
    let cm = decode_cm_sketch(data).map_err(trace)?;
    Ok((cm, decode_top_n(top_n_rows)))
}

/// DecodeTopN decodes a TopN from the given byte slice.
// go: DecodeTopN L1
pub fn decode_top_n(top_n_rows: &[Row<'_>]) -> Option<TopN> {
    if top_n_rows.is_empty() {
        return None;
    }
    let mut top_n = new_top_n(top_n_rows.len());
    for row in top_n_rows {
        let data = row.get_bytes(0).to_vec();
        top_n.append_top_n(data, row.get_uint64(1));
    }
    top_n.sort();
    Some(top_n)
}

/// DecodeCMSketch decodes the given CMSketch from byte slice.
// go: DecodeCMSketch L1
pub fn decode_cm_sketch(data: &[u8]) -> Result<Option<CMSketch>, Error> {
    if data.is_empty() {
        return Ok(None);
    }
    let mut proto_sketch = tipb::CmSketch::new();
    proto_sketch
        .merge_from_bytes(data)
        .map_err(|e| trace(tidb_base::errors::new(e.to_string())))?;
    let rows = proto_sketch.get_rows();
    if rows.is_empty() {
        return Ok(None);
    }
    let mut c = new_cm_sketch(rows.len() as i32, rows[0].get_counters().len() as i32);
    for (i, row) in rows.iter().enumerate() {
        c.count = 0;
        for (j, &counter) in row.get_counters().iter().enumerate() {
            c.table[i][j] = counter;
            c.count = c.count.wrapping_add(counter as u64);
        }
    }
    c.default_value = proto_sketch.get_default_value();
    Ok(Some(c))
}

/// TopNMeta stores the unit of the TopN.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TopNMeta {
    /// Encoded.
    pub encoded: Vec<u8>,
    /// Count.
    pub count: u64,
}

/// TopN stores most-common values, which is used to estimate point queries.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TopN {
    top_n: Vec<TopNMeta>,
    total_count: u64,
}

/// NewTopN creates the new TopN struct by the given size.
// go: NewTopN L1
pub fn new_top_n(n: usize) -> TopN {
    TopN {
        top_n: Vec::with_capacity(n),
        total_count: 0,
    }
}

impl TopN {
    /// A TopN with the given items; the total count is computed here (Go computes it on the
    /// first `TotalCount` through `sync.Once`, module doc).
    // glue: constructor (Go `&TopN{TopN: items}`; N13 rule 3)
    pub fn new(top_n: Vec<TopNMeta>) -> TopN {
        let total_count = calculate_count_internal(&top_n);
        TopN { top_n, total_count }
    }

    /// The items (Go's exported field `TopN`, read-only here).
    // glue: accessor (Go field TopN.TopN)
    pub fn top_n(&self) -> &[TopNMeta] {
        &self.top_n
    }

    /// AppendTopN appends a topn into the TopN struct.
    // go: TopN.AppendTopN L1
    pub fn append_top_n(&mut self, data: Vec<u8>, count: u64) {
        self.total_count = self.total_count.wrapping_add(count);
        self.top_n.push(TopNMeta {
            encoded: data,
            count,
        });
    }

    /// String formats the TopN (Go `(*TopN).String()`).
    // go: TopN.String L1 [M-NAME]
    #[allow(clippy::inherent_to_string)]
    pub fn to_string(&self) -> String {
        let mut builder = String::new();
        let _ = write!(builder, "TopN{{length: {}, [", self.top_n.len());
        for i in 0..self.top_n.len() {
            let _ = write!(builder, "([");
            for (j, b) in self.top_n[i].encoded.iter().enumerate() {
                if j > 0 {
                    builder.push(' ');
                }
                let _ = write!(builder, "{b}");
            }
            let _ = write!(builder, "], {})", self.top_n[i].count);
            if i + 1 != self.top_n.len() {
                builder.push_str(", ");
            }
        }
        builder.push_str("]}");
        builder
    }

    /// DecodedString returns the value with decoded result (raw Go string bytes).
    // go: TopN.DecodedString L1
    pub fn decoded_string(
        &self,
        vars: Option<&SessionVars>,
        col_types: &[u8],
    ) -> Result<Vec<u8>, Error> {
        let mut builder = Vec::new();
        let _ = std::io::Write::write_fmt(
            &mut builder,
            format_args!("TopN{{length: {}, [", self.top_n.len()),
        );
        for i in 0..self.top_n.len() {
            let tmp_datum = new_bytes_datum(self.top_n[i].encoded.clone());
            let (val_bytes, err) = value_to_string_with_vars(
                vars,
                &tmp_datum,
                col_types.len(),
                if col_types.is_empty() {
                    None
                } else {
                    Some(col_types)
                },
            );
            err?;
            builder.push(b'(');
            builder.extend_from_slice(&val_bytes);
            let _ =
                std::io::Write::write_fmt(&mut builder, format_args!(", {})", self.top_n[i].count));
            if i + 1 != self.top_n.len() {
                builder.extend_from_slice(b", ");
            }
        }
        builder.extend_from_slice(b"]}");
        Ok(builder)
    }

    /// Copy makes a copy for current TopN.
    // go: TopN.Copy L1
    pub fn copy(&self) -> TopN {
        let mut top_n = Vec::with_capacity(self.top_n.len());
        for t in &self.top_n {
            top_n.push(TopNMeta {
                encoded: t.encoded.to_vec(),
                count: t.count,
            });
        }
        TopN::new(top_n)
    }

    /// QueryTopN returns the count for `d`, if not exists, returns `(0, false)`.
    // go: TopN.QueryTopN L1
    pub fn query_top_n(&self, d: &[u8]) -> (u64, bool) {
        self.query_top_n_with_trace(None, d)
    }

    /// QueryTopN with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of TopN.QueryTopN
    pub fn query_top_n_with_trace(&self, sc: Option<&StatementContext>, d: &[u8]) -> (u64, bool) {
        let debug_trace = sc.is_some_and(|s| s.enable_optimizer_debug_trace);
        let _guard = sc.filter(|_| debug_trace).map(|s| {
            enter_context_common(
                s,
                "github.com/pingcap/tidb/pkg/statistics.(*TopN).QueryTopN",
            )
        });
        let idx = self.find_top_n(d);
        if debug_trace && let Some(s) = sc {
            record_named_values(s, vec![("FindTopN idx", TraceValue::int(idx as i64))]);
        }
        let (result, found) = if idx < 0 {
            (0, false)
        } else {
            (self.top_n[idx as usize].count, true)
        };
        if debug_trace && let Some(s) = sc {
            record_named_values(
                s,
                vec![
                    ("Result", TraceValue::uint(result)),
                    ("Found", TraceValue::bool(found)),
                ],
            );
        }
        (result, found)
    }

    /// FindTopN finds the index of the given value in the TopN.
    // go: TopN.FindTopN L1
    pub fn find_top_n(&self, d: &[u8]) -> isize {
        if self.top_n.is_empty() {
            return -1;
        }
        if self.top_n.len() == 1 {
            if self.top_n[0].encoded.as_slice() == d {
                return 0;
            }
            return -1;
        }
        if self.top_n[self.top_n.len() - 1].encoded.as_slice() < d {
            return -1;
        }
        if self.top_n[0].encoded.as_slice() > d {
            return -1;
        }
        let idx = self.top_n.partition_point(|a| a.encoded.as_slice() < d);
        if idx >= self.top_n.len() || self.top_n[idx].encoded.as_slice() != d {
            return -1;
        }
        idx as isize
    }

    /// LowerBound searches on the sorted top-n items,
    /// returns the smallest index i such that the value at element i is not less than `d`.
    // go: TopN.LowerBound L1
    pub fn lower_bound(&self, d: &[u8]) -> (usize, bool) {
        let idx = self.top_n.partition_point(|a| a.encoded.as_slice() < d);
        if idx >= self.top_n.len() {
            return (idx, false);
        }
        (idx, self.top_n[idx].encoded.as_slice() == d)
    }

    /// BetweenCount estimates the row count for interval [l, r).
    // go: TopN.BetweenCount L1
    pub fn between_count(&self, l: &[u8], r: &[u8]) -> u64 {
        self.between_count_with_trace(None, l, r)
    }

    /// BetweenCount with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of TopN.BetweenCount
    pub fn between_count_with_trace(
        &self,
        sc: Option<&StatementContext>,
        l: &[u8],
        r: &[u8],
    ) -> u64 {
        let debug_trace = sc.is_some_and(|s| s.enable_optimizer_debug_trace);
        let _guard = sc.filter(|_| debug_trace).map(|s| {
            enter_context_common(
                s,
                "github.com/pingcap/tidb/pkg/statistics.(*TopN).BetweenCount",
            )
        });
        let (l_idx, _) = self.lower_bound(l);
        let (r_idx, _) = self.lower_bound(r);
        let mut ret: u64 = 0;
        for i in l_idx..r_idx {
            ret = ret.wrapping_add(self.top_n[i].count);
        }
        if debug_trace && let Some(s) = sc {
            crate::debugtrace::debug_trace_top_n_range(s, self, l_idx, r_idx);
            record_named_values(s, vec![("Result", TraceValue::uint(ret))]);
        }
        ret
    }

    /// Sort sorts the topn items.
    // go: TopN.Sort L1
    pub fn sort(&mut self) {
        self.top_n.sort_by(|i, j| i.encoded.cmp(&j.encoded));
    }

    /// Equal checks whether the two TopN are equal.
    // go: TopN.Equal L1
    pub fn equal(&self, cc: &TopN) -> bool {
        top_n_equal(Some(self), Some(cc))
    }

    /// RemoveVal removes the val from TopN if it exists.
    // go: TopN.RemoveVal L1
    pub fn remove_val(&mut self, val: &[u8]) {
        let pos = self.find_top_n(val);
        if pos == -1 {
            return;
        }
        let removed = self.top_n.remove(pos as usize);
        self.total_count = self.total_count.wrapping_sub(removed.count);
    }

    /// MemoryUsage returns the total memory usage of a topn.
    // go: TopN.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        let mut sum = 32; // size of array (24) + reference (8)
        for meta in &self.top_n {
            sum += 32 + meta.encoded.capacity() as i64; // 32 is size of byte array (24) + size of uint64 (8)
        }
        sum
    }
}

/// Nil-safe wrapper for `(*TopN).String()`.
// glue: Go nil-receiver TopN.String
pub fn top_n_string(c: Option<&TopN>) -> String {
    match c {
        None => "EmptyTopN".to_string(),
        Some(c) => c.to_string(),
    }
}

/// Nil-safe wrapper for `(*TopN).QueryTopN`.
// glue: Go nil-receiver TopN.QueryTopN
pub fn top_n_query(c: Option<&TopN>, d: &[u8]) -> (u64, bool) {
    top_n_query_with_trace(c, None, d)
}

/// Nil-safe debug-trace wrapper for `(*TopN).QueryTopN` (enters trace context even when `c` is
/// `None`, matching Go's nil-receiver `(*TopN).QueryTopN`).
// glue: Go nil-receiver TopN.QueryTopN with debug trace
pub fn top_n_query_with_trace(
    c: Option<&TopN>,
    sc: Option<&StatementContext>,
    d: &[u8],
) -> (u64, bool) {
    match c {
        Some(c) => c.query_top_n_with_trace(sc, d),
        None => {
            if let Some(s) = sc
                && s.enable_optimizer_debug_trace
            {
                let _guard = enter_context_common(
                    s,
                    "github.com/pingcap/tidb/pkg/statistics.(*TopN).QueryTopN",
                );
                record_named_values(
                    s,
                    vec![
                        ("Result", TraceValue::uint(0)),
                        ("Found", TraceValue::bool(false)),
                    ],
                );
            }
            (0, false)
        }
    }
}

/// Nil-safe wrapper for `(*TopN).BetweenCount`.
// glue: Go nil-receiver TopN.BetweenCount
pub fn top_n_between_count(c: Option<&TopN>, l: &[u8], r: &[u8]) -> u64 {
    top_n_between_count_with_trace(c, None, l, r)
}

/// Nil-safe debug-trace wrapper for `(*TopN).BetweenCount` (enters trace context even when `c` is
/// `None`, matching Go's nil-receiver `(*TopN).BetweenCount`).
// glue: Go nil-receiver TopN.BetweenCount with debug trace
pub fn top_n_between_count_with_trace(
    c: Option<&TopN>,
    sc: Option<&StatementContext>,
    l: &[u8],
    r: &[u8],
) -> u64 {
    match c {
        Some(c) => c.between_count_with_trace(sc, l, r),
        None => {
            if let Some(s) = sc
                && s.enable_optimizer_debug_trace
            {
                let _guard = enter_context_common(
                    s,
                    "github.com/pingcap/tidb/pkg/statistics.(*TopN).BetweenCount",
                );
                record_named_values(s, vec![("Result", TraceValue::uint(0))]);
            }
            0
        }
    }
}

/// Nil-safe wrapper for `(*TopN).Equal`.
// glue: Go nil-receiver TopN.Equal
pub fn top_n_equal(c: Option<&TopN>, cc: Option<&TopN>) -> bool {
    let tc = top_n_total_count(c);
    let tcc = top_n_total_count(cc);
    if tc == 0 && tcc == 0 {
        return true;
    } else if tc != tcc {
        return false;
    }
    let (Some(c), Some(cc)) = (c, cc) else {
        return false;
    };
    if c.top_n.len() != cc.top_n.len() {
        return false;
    }
    for i in 0..c.top_n.len() {
        if c.top_n[i].encoded != cc.top_n[i].encoded {
            return false;
        }
        if c.top_n[i].count != cc.top_n[i].count {
            return false;
        }
    }
    true
}

/// Num returns the ndv of the TopN.
///
///  TopN is declared directly in Histogram. So the Len is occupied by the Histogram. We use Num instead.
///
/// Go's nil receiver is `None`.
// go: TopN.Num L1
pub fn top_n_num(c: Option<&TopN>) -> usize {
    match c {
        None => 0,
        Some(c) => c.top_n.len(),
    }
}

/// TotalCount returns how many data is stored in TopN.
///
/// The count is computed at construction (module doc).
// go: TopN.TotalCount L1
pub fn top_n_total_count(c: Option<&TopN>) -> u64 {
    match c {
        None => 0,
        Some(c) if c.top_n.is_empty() => 0,
        Some(c) => c.total_count,
    }
}

/// calculateCountInternal.
// go: TopN.calculateCountInternal L1
fn calculate_count_internal(top_n: &[TopNMeta]) -> u64 {
    let mut total: u64 = 0;
    for t in top_n {
        total = total.wrapping_add(t.count);
    }
    total
}

/// SortTopnMeta sorts topnMeta by count descending, then encoded ascending.
// go: SortTopnMeta L1
pub fn sort_topn_meta(topn_metas: &mut [TopNMeta]) {
    topn_metas.sort_by(topn_meta_compare);
}

/// TopnMetaCompare compares topnMeta (count descending, encoded ascending).
// go: TopnMetaCompare L1
pub fn topn_meta_compare(i: &TopNMeta, j: &TopNMeta) -> Ordering {
    let c = j.count.cmp(&i.count);
    if c != Ordering::Equal {
        return c;
    }
    i.encoded.cmp(&j.encoded)
}

// glue: stub of TopN.calculateCount, blocked-by:D11.1 (replaced by TopN::new; spec §2)
// glue: stub of TopN.onceCalculateCount, blocked-by:D11.1 (replaced by TopN::new; spec §2)

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top_n_total_is_computed_at_construction() {
        let mut t = TopN::new(vec![
            TopNMeta {
                encoded: vec![1],
                count: 3,
            },
            TopNMeta {
                encoded: vec![2, 3],
                count: 4,
            },
        ]);
        assert_eq!(top_n_total_count(Some(&t)), 7);
        assert_eq!(top_n_num(Some(&t)), 2);
        assert_eq!(top_n_total_count(None), 0);
        assert_eq!(t.query_top_n(&[1]), (3, true));
        assert_eq!(t.query_top_n(&[9]), (0, false));
        assert_eq!(t.between_count(&[1], &[2, 3]), 3);
        let c = t.copy();
        assert!(t.equal(&c));
        assert_eq!(c.memory_usage(), 32 + 33 + 34);
        t.remove_val(&[1]);
        assert_eq!(top_n_total_count(Some(&t)), 4);
    }
}
