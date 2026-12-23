//! go-file: pkg/statistics/handle/storage/json.go
//!
//! Read-only JSON dump DTOs and conversion helpers for `/stats/dump/{db}/{table}` and
//! `/stats/dump/{db}/{table}/{snapshot}` (block `D03.2`, `specs/D03.2-http-status/spec.md` §5.2).
//!
//! All types here are pure value types with no interior mutability (`check_model_mutability.py`).

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::io::Read as _;
use std::sync::Arc;

use flate2::read::GzDecoder;
use tidb_base::Error;
use tidb_base::errors::trace;
use tidb_base::gostd::json::{
    Decoder, Raw, append_string, base64_std_encode, format_float, unmarshal_raw,
};
use tidb_base::mysql::TypeBlob;
use tidb_model::{TableInfo, TableItemID};
use tidb_parser::types::FieldType;

use crate::cmsketch::{CMSketch, TopN, cm_sketch_to_proto};
use crate::fmsketch::{FMSketch, fm_sketch_to_proto};
use crate::histogram::{Histogram, histogram_to_proto};
use crate::scalar::UTCWithAllowInvalidDateCtx;
use crate::table::{ExtendedStatsColl, Table};

/// Partition map key for table-level global statistics (`pkg/statistics/handle/util/util.go`).
pub const TIDB_GLOBAL_STATS: &str = "global";

/// Column stats usage timestamps (formatted in UTC as `YYYY-MM-DD HH:MM:SS`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColStatsTimeInfo {
    pub last_used_at: Option<String>,
    pub last_analyzed_at: Option<String>,
}

/// Go `util.JSONTable` (`pkg/statistics/handle/util/util.go:303-315`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JsonTable {
    pub columns: Option<BTreeMap<String, JsonColumn>>,
    pub indices: Option<BTreeMap<String, JsonColumn>>,
    pub partitions: Option<BTreeMap<String, Option<JsonTable>>>,
    pub database_name: String,
    pub table_name: String,
    pub ext_stats: Option<Vec<JsonExtendedStats>>,
    pub predicate_columns: Option<Vec<JsonPredicateColumn>>,
    pub count: i64,
    pub modify_count: i64,
    pub version: u64,
    pub is_historical_stats: bool,
}

/// Go `util.JSONExtendedStats` (`pkg/statistics/handle/util/util.go:325-331`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JsonExtendedStats {
    pub stats_name: String,
    pub string_vals: String,
    pub col_ids: Option<Vec<i64>>,
    pub scalar_vals: f64,
    pub tp: u8,
}

/// Go `util.JSONColumn` (`pkg/statistics/handle/util/util.go:334-344`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JsonColumn {
    pub histogram: Option<JsonHistogram>,
    pub cm_sketch: Option<JsonCmSketch>,
    pub fm_sketch: Option<JsonFmSketch>,
    pub stats_ver: Option<i64>,
    pub null_count: i64,
    pub tot_col_size: i64,
    pub last_update_version: u64,
    pub correlation: f64,
}

/// Go `util.JSONPredicateColumn` (`pkg/statistics/handle/util/util.go:361-365`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonPredicateColumn {
    pub last_used_at: Option<String>,
    pub last_analyzed_at: Option<String>,
    pub id: i64,
}

/// Go `tipb.Histogram` JSON representation (`go-tipb/analyze.pb.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonHistogram {
    pub ndv: i64,
    pub buckets: Option<Vec<JsonBucket>>,
}

/// Go `tipb.Bucket` JSON representation (`go-tipb/analyze.pb.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonBucket {
    pub count: i64,
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Option<Vec<u8>>,
    pub repeats: i64,
    pub ndv: Option<i64>,
}

/// Go `tipb.CMSketch` JSON representation (`go-tipb/analyze.pb.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonCmSketch {
    pub rows: Option<Vec<JsonCmSketchRow>>,
    pub top_n: Option<Vec<JsonCmSketchTopN>>,
    pub default_value: u64,
}

/// Go `tipb.CMSketchRow` JSON representation (`go-tipb/analyze.pb.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonCmSketchRow {
    pub counters: Option<Vec<u32>>,
}

/// Go `tipb.CMSketchTopN` JSON representation (`go-tipb/analyze.pb.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonCmSketchTopN {
    pub data: Option<Vec<u8>>,
    pub count: u64,
}

/// Go `tipb.FMSketch` JSON representation (`go-tipb/analyze.pb.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonFmSketch {
    pub mask: u64,
    pub hashset: Option<Vec<u64>>,
}

// glue: Go encoding/json.Unmarshal helpers (0-ULP f64 via std str::parse)
fn decode_opt_i64(d: &mut Decoder, v: &Raw, dst: &mut Option<i64>) {
    if matches!(v, Raw::Null) {
        *dst = None;
        return;
    }
    let mut n = 0i64;
    d.int(v, &mut n, i64::MIN, i64::MAX, "int64");
    *dst = Some(n);
}

// glue: gostd::json helper decoding nullable string
fn decode_opt_string(d: &mut Decoder, v: &Raw, dst: &mut Option<String>) {
    if matches!(v, Raw::Null) {
        *dst = None;
        return;
    }
    let mut s = String::new();
    d.string(v, &mut s);
    *dst = Some(s);
}

// glue: gostd::json helper decoding tipb.Bucket
fn decode_bucket(d: &mut Decoder, v: &Raw, dst: &mut JsonBucket) {
    const FIELDS: &[&str] = &["count", "lower_bound", "upper_bound", "repeats", "ndv"];
    d.object(v, "Bucket", "tipb.Bucket", FIELDS, |d, idx, fv| match idx {
        0 => d.int(fv, &mut dst.count, i64::MIN, i64::MAX, "int64"),
        1 => d.bytes(fv, &mut dst.lower_bound, "[]uint8", "uint8"),
        2 => d.bytes(fv, &mut dst.upper_bound, "[]uint8", "uint8"),
        3 => d.int(fv, &mut dst.repeats, i64::MIN, i64::MAX, "int64"),
        4 => decode_opt_i64(d, fv, &mut dst.ndv),
        _ => {}
    });
}

// glue: gostd::json helper decoding tipb.Histogram
fn decode_histogram(d: &mut Decoder, v: &Raw, dst: &mut Option<JsonHistogram>) {
    if matches!(v, Raw::Null) {
        *dst = None;
        return;
    }
    const FIELDS: &[&str] = &["ndv", "buckets"];
    let h = dst.get_or_insert_with(JsonHistogram::default);
    d.object(
        v,
        "Histogram",
        "tipb.Histogram",
        FIELDS,
        |d, idx, fv| match idx {
            0 => d.int(fv, &mut h.ndv, i64::MIN, i64::MAX, "int64"),
            1 => d.slice(fv, &mut h.buckets, "[]*tipb.Bucket", decode_bucket),
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding tipb.CMSketchRow
fn decode_cm_sketch_row(d: &mut Decoder, v: &Raw, dst: &mut JsonCmSketchRow) {
    const FIELDS: &[&str] = &["counters"];
    d.object(
        v,
        "CMSketchRow",
        "tipb.CMSketchRow",
        FIELDS,
        |d, idx, fv| {
            if idx == 0 {
                d.slice(fv, &mut dst.counters, "[]uint32", |d, ev, out: &mut u32| {
                    let mut n = 0u64;
                    d.uint(ev, &mut n, u64::from(u32::MAX), "uint32");
                    *out = n as u32;
                });
            }
        },
    );
}

// glue: gostd::json helper decoding tipb.CMSketchTopN
fn decode_cm_sketch_top_n(d: &mut Decoder, v: &Raw, dst: &mut JsonCmSketchTopN) {
    const FIELDS: &[&str] = &["data", "count"];
    d.object(
        v,
        "CMSketchTopN",
        "tipb.CMSketchTopN",
        FIELDS,
        |d, idx, fv| match idx {
            0 => d.bytes(fv, &mut dst.data, "[]uint8", "uint8"),
            1 => d.uint(fv, &mut dst.count, u64::MAX, "uint64"),
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding tipb.CMSketch
fn decode_cm_sketch(d: &mut Decoder, v: &Raw, dst: &mut Option<JsonCmSketch>) {
    if matches!(v, Raw::Null) {
        *dst = None;
        return;
    }
    const FIELDS: &[&str] = &["rows", "top_n", "default_value"];
    let cm = dst.get_or_insert_with(JsonCmSketch::default);
    d.object(
        v,
        "CMSketch",
        "tipb.CMSketch",
        FIELDS,
        |d, idx, fv| match idx {
            0 => d.slice(
                fv,
                &mut cm.rows,
                "[]*tipb.CMSketchRow",
                decode_cm_sketch_row,
            ),
            1 => d.slice(
                fv,
                &mut cm.top_n,
                "[]*tipb.CMSketchTopN",
                decode_cm_sketch_top_n,
            ),
            2 => d.uint(fv, &mut cm.default_value, u64::MAX, "uint64"),
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding tipb.FMSketch
fn decode_fm_sketch(d: &mut Decoder, v: &Raw, dst: &mut Option<JsonFmSketch>) {
    if matches!(v, Raw::Null) {
        *dst = None;
        return;
    }
    const FIELDS: &[&str] = &["mask", "hashset"];
    let fm = dst.get_or_insert_with(JsonFmSketch::default);
    d.object(
        v,
        "FMSketch",
        "tipb.FMSketch",
        FIELDS,
        |d, idx, fv| match idx {
            0 => d.uint(fv, &mut fm.mask, u64::MAX, "uint64"),
            1 => d.slice(fv, &mut fm.hashset, "[]uint64", |d, ev, out: &mut u64| {
                d.uint(ev, out, u64::MAX, "uint64");
            }),
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding util.JSONColumn
fn decode_json_column(d: &mut Decoder, v: &Raw, dst: &mut JsonColumn) {
    const FIELDS: &[&str] = &[
        "histogram",
        "cm_sketch",
        "fm_sketch",
        "stats_ver",
        "null_count",
        "tot_col_size",
        "last_update_version",
        "correlation",
    ];
    d.object(
        v,
        "JSONColumn",
        "util.JSONColumn",
        FIELDS,
        |d, idx, fv| match idx {
            0 => decode_histogram(d, fv, &mut dst.histogram),
            1 => decode_cm_sketch(d, fv, &mut dst.cm_sketch),
            2 => decode_fm_sketch(d, fv, &mut dst.fm_sketch),
            3 => decode_opt_i64(d, fv, &mut dst.stats_ver),
            4 => d.int(fv, &mut dst.null_count, i64::MIN, i64::MAX, "int64"),
            5 => d.int(fv, &mut dst.tot_col_size, i64::MIN, i64::MAX, "int64"),
            6 => d.uint(fv, &mut dst.last_update_version, u64::MAX, "uint64"),
            7 => d.float64(fv, &mut dst.correlation),
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding util.JSONExtendedStats
fn decode_json_extended_stats(d: &mut Decoder, v: &Raw, dst: &mut JsonExtendedStats) {
    const FIELDS: &[&str] = &["stats_name", "string_vals", "cols", "scalar_vals", "type"];
    d.object(
        v,
        "JSONExtendedStats",
        "util.JSONExtendedStats",
        FIELDS,
        |d, idx, fv| match idx {
            0 => d.string(fv, &mut dst.stats_name),
            1 => d.string(fv, &mut dst.string_vals),
            2 => d.slice(fv, &mut dst.col_ids, "[]int64", |d, ev, out: &mut i64| {
                d.int(ev, out, i64::MIN, i64::MAX, "int64");
            }),
            3 => d.float64(fv, &mut dst.scalar_vals),
            4 => {
                let mut n = 0u64;
                d.uint(fv, &mut n, u64::from(u8::MAX), "uint8");
                dst.tp = n as u8;
            }
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding util.JSONPredicateColumn
fn decode_json_predicate_column(d: &mut Decoder, v: &Raw, dst: &mut JsonPredicateColumn) {
    const FIELDS: &[&str] = &["last_used_at", "last_analyzed_at", "id"];
    d.object(
        v,
        "JSONPredicateColumn",
        "util.JSONPredicateColumn",
        FIELDS,
        |d, idx, fv| match idx {
            0 => decode_opt_string(d, fv, &mut dst.last_used_at),
            1 => decode_opt_string(d, fv, &mut dst.last_analyzed_at),
            2 => d.int(fv, &mut dst.id, i64::MIN, i64::MAX, "int64"),
            _ => {}
        },
    );
}

// glue: gostd::json helper decoding util.JSONTable
fn decode_json_table(d: &mut Decoder, v: &Raw, dst: &mut JsonTable) {
    const FIELDS: &[&str] = &[
        "columns",
        "indices",
        "partitions",
        "database_name",
        "table_name",
        "ext_stats",
        "predicate_columns",
        "count",
        "modify_count",
        "version",
        "is_historical_stats",
    ];
    d.object(
        v,
        "JSONTable",
        "util.JSONTable",
        FIELDS,
        |d, idx, fv| match idx {
            0 => d.map(
                fv,
                &mut dst.columns,
                "map[string]*util.JSONColumn",
                |_, k| Some(k.to_owned()),
                decode_json_column,
            ),
            1 => d.map(
                fv,
                &mut dst.indices,
                "map[string]*util.JSONColumn",
                |_, k| Some(k.to_owned()),
                decode_json_column,
            ),
            2 => d.map(
                fv,
                &mut dst.partitions,
                "map[string]*util.JSONTable",
                |_, k| Some(k.to_owned()),
                |d, ev, out: &mut Option<JsonTable>| {
                    if matches!(ev, Raw::Null) {
                        *out = None;
                    } else {
                        let pt = out.get_or_insert_with(JsonTable::default);
                        decode_json_table(d, ev, pt);
                    }
                },
            ),
            3 => d.string(fv, &mut dst.database_name),
            4 => d.string(fv, &mut dst.table_name),
            5 => d.slice(
                fv,
                &mut dst.ext_stats,
                "[]*util.JSONExtendedStats",
                decode_json_extended_stats,
            ),
            6 => d.slice(
                fv,
                &mut dst.predicate_columns,
                "[]*util.JSONPredicateColumn",
                decode_json_predicate_column,
            ),
            7 => d.int(fv, &mut dst.count, i64::MIN, i64::MAX, "int64"),
            8 => d.int(fv, &mut dst.modify_count, i64::MIN, i64::MAX, "int64"),
            9 => d.uint(fv, &mut dst.version, u64::MAX, "uint64"),
            10 => d.bool(fv, &mut dst.is_historical_stats),
            _ => {}
        },
    );
}

impl JsonTable {
    /// Decodes a `JsonTable` using Go's `encoding/json.Unmarshal` semantics (exact 0-ULP float64).
    // glue: Go encoding/json.Unmarshal for util.JSONTable
    pub fn unmarshal_json(data: &[u8]) -> Result<JsonTable, Error> {
        let raw = unmarshal_raw(data).map_err(|e| trace(tidb_base::errors::new(e)))?;
        let mut decoder = Decoder::new();
        let mut jt = JsonTable::default();
        decode_json_table(&mut decoder, &raw, &mut jt);
        decoder
            .finish()
            .map_err(|e| trace(tidb_base::errors::new(e.to_string())))?;
        Ok(jt)
    }
}

// glue: project tipb::Histogram into Go JSON DTO
fn json_histogram_from_proto(proto: &tipb::Histogram) -> JsonHistogram {
    let buckets = if proto.get_buckets().is_empty() {
        None
    } else {
        Some(
            proto
                .get_buckets()
                .iter()
                .map(|b| JsonBucket {
                    count: b.get_count(),
                    lower_bound: (!b.get_lower_bound().is_empty())
                        .then(|| b.get_lower_bound().to_vec()),
                    upper_bound: (!b.get_upper_bound().is_empty())
                        .then(|| b.get_upper_bound().to_vec()),
                    repeats: b.get_repeats(),
                    ndv: b.has_ndv().then(|| b.get_ndv()),
                })
                .collect(),
        )
    };
    JsonHistogram {
        ndv: proto.get_ndv(),
        buckets,
    }
}

// glue: project tipb::CmSketch into Go JSON DTO
fn json_cm_sketch_from_proto(proto: &tipb::CmSketch) -> JsonCmSketch {
    let rows = if proto.get_rows().is_empty() {
        None
    } else {
        Some(
            proto
                .get_rows()
                .iter()
                .map(|r| JsonCmSketchRow {
                    counters: (!r.get_counters().is_empty()).then(|| r.get_counters().to_vec()),
                })
                .collect(),
        )
    };
    let top_n = if proto.get_top_n().is_empty() {
        None
    } else {
        Some(
            proto
                .get_top_n()
                .iter()
                .map(|t| JsonCmSketchTopN {
                    data: (!t.get_data().is_empty()).then(|| t.get_data().to_vec()),
                    count: t.get_count(),
                })
                .collect(),
        )
    };
    JsonCmSketch {
        rows,
        top_n,
        default_value: proto.get_default_value(),
    }
}

// glue: project tipb::FmSketch into Go JSON DTO
fn json_fm_sketch_from_proto(proto: &tipb::FmSketch) -> JsonFmSketch {
    JsonFmSketch {
        mask: proto.get_mask(),
        hashset: (!proto.get_hashset().is_empty()).then(|| proto.get_hashset().to_vec()),
    }
}

// glue: format f64 matching Go encoding/json floatEncoder (rejects NaN / ±Inf)
fn write_go_f64(out: &mut String, f: f64) -> Result<(), Error> {
    if f.is_nan() {
        return Err(tidb_base::errors::new("json: unsupported value: NaN"));
    }
    if f.is_infinite() {
        let sign = if f.is_sign_negative() { "-Inf" } else { "+Inf" };
        return Err(tidb_base::errors::new(format!(
            "json: unsupported value: {sign}"
        )));
    }
    out.push_str(&format_float(f));
    Ok(())
}

impl JsonHistogram {
    // glue: Go encoding/json compact serializer for tipb.Histogram
    fn write_json(&self, out: &mut String) {
        out.push_str("{\"ndv\":");
        let _ = write!(out, "{}", self.ndv);
        if let Some(buckets) = self.buckets.as_deref()
            && !buckets.is_empty()
        {
            out.push_str(",\"buckets\":[");
            for (i, b) in buckets.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                b.write_json(out);
            }
            out.push(']');
        }
        out.push('}');
    }
}

impl JsonBucket {
    // glue: Go encoding/json compact serializer for tipb.Bucket
    fn write_json(&self, out: &mut String) {
        out.push_str("{\"count\":");
        let _ = write!(out, "{}", self.count);
        if let Some(lo) = self.lower_bound.as_deref()
            && !lo.is_empty()
        {
            out.push_str(",\"lower_bound\":");
            append_string(out, &base64_std_encode(lo));
        }
        if let Some(hi) = self.upper_bound.as_deref()
            && !hi.is_empty()
        {
            out.push_str(",\"upper_bound\":");
            append_string(out, &base64_std_encode(hi));
        }
        out.push_str(",\"repeats\":");
        let _ = write!(out, "{}", self.repeats);
        if let Some(ndv) = self.ndv {
            out.push_str(",\"ndv\":");
            let _ = write!(out, "{ndv}");
        }
        out.push('}');
    }
}

impl JsonCmSketch {
    // glue: Go encoding/json compact serializer for tipb.CMSketch
    fn write_json(&self, out: &mut String) {
        out.push('{');
        let mut need_comma = false;
        if let Some(rows) = self.rows.as_deref()
            && !rows.is_empty()
        {
            out.push_str("\"rows\":[");
            for (i, row) in rows.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push('{');
                if let Some(counters) = row.counters.as_deref()
                    && !counters.is_empty()
                {
                    out.push_str("\"counters\":[");
                    for (j, c) in counters.iter().enumerate() {
                        if j > 0 {
                            out.push(',');
                        }
                        let _ = write!(out, "{c}");
                    }
                    out.push(']');
                }
                out.push('}');
            }
            out.push(']');
            need_comma = true;
        }
        if let Some(top_n) = self.top_n.as_deref()
            && !top_n.is_empty()
        {
            if need_comma {
                out.push(',');
            }
            out.push_str("\"top_n\":[");
            for (i, item) in top_n.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push('{');
                if let Some(data) = item.data.as_deref()
                    && !data.is_empty()
                {
                    out.push_str("\"data\":");
                    append_string(out, &base64_std_encode(data));
                    out.push(',');
                }
                out.push_str("\"count\":");
                let _ = write!(out, "{}", item.count);
                out.push('}');
            }
            out.push(']');
            need_comma = true;
        }
        if need_comma {
            out.push(',');
        }
        out.push_str("\"default_value\":");
        let _ = write!(out, "{}", self.default_value);
        out.push('}');
    }
}

impl JsonFmSketch {
    // glue: Go encoding/json compact serializer for tipb.FMSketch
    fn write_json(&self, out: &mut String) {
        out.push_str("{\"mask\":");
        let _ = write!(out, "{}", self.mask);
        if let Some(hs) = self.hashset.as_deref()
            && !hs.is_empty()
        {
            out.push_str(",\"hashset\":[");
            for (i, v) in hs.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let _ = write!(out, "{v}");
            }
            out.push(']');
        }
        out.push('}');
    }
}

impl JsonColumn {
    // glue: Go encoding/json compact serializer for util.JSONColumn
    fn write_json(&self, out: &mut String) -> Result<(), Error> {
        out.push_str("{\"histogram\":");
        match &self.histogram {
            Some(h) => h.write_json(out),
            None => out.push_str("null"),
        }
        out.push_str(",\"cm_sketch\":");
        match &self.cm_sketch {
            Some(c) => c.write_json(out),
            None => out.push_str("null"),
        }
        out.push_str(",\"fm_sketch\":");
        match &self.fm_sketch {
            Some(f) => f.write_json(out),
            None => out.push_str("null"),
        }
        out.push_str(",\"stats_ver\":");
        match self.stats_ver {
            Some(v) => {
                let _ = write!(out, "{v}");
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"null_count\":");
        let _ = write!(out, "{}", self.null_count);
        out.push_str(",\"tot_col_size\":");
        let _ = write!(out, "{}", self.tot_col_size);
        out.push_str(",\"last_update_version\":");
        let _ = write!(out, "{}", self.last_update_version);
        out.push_str(",\"correlation\":");
        write_go_f64(out, self.correlation)?;
        out.push('}');
        Ok(())
    }
}

impl JsonExtendedStats {
    // glue: Go encoding/json compact serializer for util.JSONExtendedStats
    fn write_json(&self, out: &mut String) -> Result<(), Error> {
        out.push_str("{\"stats_name\":");
        append_string(out, &self.stats_name);
        out.push_str(",\"string_vals\":");
        append_string(out, &self.string_vals);
        out.push_str(",\"cols\":");
        match &self.col_ids {
            Some(cols) => {
                out.push('[');
                for (i, id) in cols.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    let _ = write!(out, "{id}");
                }
                out.push(']');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"scalar_vals\":");
        write_go_f64(out, self.scalar_vals)?;
        out.push_str(",\"type\":");
        let _ = write!(out, "{}", self.tp);
        out.push('}');
        Ok(())
    }
}

impl JsonPredicateColumn {
    // glue: Go encoding/json compact serializer for util.JSONPredicateColumn
    fn write_json(&self, out: &mut String) {
        out.push_str("{\"last_used_at\":");
        match &self.last_used_at {
            Some(s) => append_string(out, s),
            None => out.push_str("null"),
        }
        out.push_str(",\"last_analyzed_at\":");
        match &self.last_analyzed_at {
            Some(s) => append_string(out, s),
            None => out.push_str("null"),
        }
        out.push_str(",\"id\":");
        let _ = write!(out, "{}", self.id);
        out.push('}');
    }
}

impl JsonTable {
    /// Serializes this `JsonTable` as compact Go `encoding/json.Marshal` output (exact field
    /// ordering, `omitempty` semantics, HTML escaping, and Go float formatting).
    // glue: Go encoding/json.Marshal for util.JSONTable
    pub fn marshal_json(&self) -> Result<String, Error> {
        let mut out = String::with_capacity(256);
        self.write_json(&mut out)?;
        Ok(out)
    }

    // glue: recursive Go encoding/json compact serializer for util.JSONTable
    fn write_json(&self, out: &mut String) -> Result<(), Error> {
        out.push_str("{\"columns\":");
        match &self.columns {
            Some(cols) => {
                out.push('{');
                for (i, (k, v)) in cols.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    append_string(out, k);
                    out.push(':');
                    v.write_json(out)?;
                }
                out.push('}');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"indices\":");
        match &self.indices {
            Some(idxs) => {
                out.push('{');
                for (i, (k, v)) in idxs.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    append_string(out, k);
                    out.push(':');
                    v.write_json(out)?;
                }
                out.push('}');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"partitions\":");
        match &self.partitions {
            Some(parts) => {
                out.push('{');
                for (i, (k, v)) in parts.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    append_string(out, k);
                    out.push(':');
                    match v {
                        Some(pt) => pt.write_json(out)?,
                        None => out.push_str("null"),
                    }
                }
                out.push('}');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"database_name\":");
        append_string(out, &self.database_name);
        out.push_str(",\"table_name\":");
        append_string(out, &self.table_name);
        out.push_str(",\"ext_stats\":");
        match &self.ext_stats {
            Some(exts) => {
                out.push('[');
                for (i, item) in exts.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_json(out)?;
                }
                out.push(']');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"predicate_columns\":");
        match &self.predicate_columns {
            Some(preds) => {
                out.push('[');
                for (i, item) in preds.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_json(out);
                }
                out.push(']');
            }
            None => out.push_str("null"),
        }
        out.push_str(",\"count\":");
        let _ = write!(out, "{}", self.count);
        out.push_str(",\"modify_count\":");
        let _ = write!(out, "{}", self.modify_count);
        out.push_str(",\"version\":");
        let _ = write!(out, "{}", self.version);
        out.push_str(",\"is_historical_stats\":");
        out.push_str(if self.is_historical_stats {
            "true"
        } else {
            "false"
        });
        out.push('}');
        Ok(())
    }
}

/// Converts an optional [`ExtendedStatsColl`] to JSON dump items (returns `None` when empty).
// go: dumpJSONExtendedStats L1
pub fn dump_json_extended_stats(
    stats_coll: Option<&ExtendedStatsColl>,
) -> Option<Vec<JsonExtendedStats>> {
    let stats_coll = stats_coll?;
    if stats_coll.stats.is_empty() {
        return None;
    }
    let mut stats = Vec::with_capacity(stats_coll.stats.len());
    for (name, item) in &stats_coll.stats {
        stats.push(JsonExtendedStats {
            stats_name: name.clone(),
            col_ids: Some(item.col_ids.clone()),
            tp: item.tp,
            scalar_vals: item.scalar_vals,
            string_vals: item.string_vals.clone(),
        });
    }
    Some(stats)
}

/// Converts a column/index histogram and optional sketches to a [`JsonColumn`].
// go: dumpJSONCol L1
pub fn dump_json_col(
    hist: &Histogram,
    cmsketch: Option<&CMSketch>,
    topn: Option<&TopN>,
    fmsketch: Option<&FMSketch>,
    stats_ver: Option<i64>,
) -> JsonColumn {
    let proto_hist = histogram_to_proto(hist);
    let cm = if cmsketch.is_some() || topn.is_some() {
        let proto_cm = cm_sketch_to_proto(cmsketch, topn);
        Some(json_cm_sketch_from_proto(&proto_cm))
    } else {
        None
    };
    let fm = fmsketch.map(|s| {
        let proto_fm = fm_sketch_to_proto(Some(s));
        json_fm_sketch_from_proto(&proto_fm)
    });
    JsonColumn {
        histogram: Some(json_histogram_from_proto(&proto_hist)),
        cm_sketch: cm,
        fm_sketch: fm,
        stats_ver,
        null_count: hist.null_count,
        tot_col_size: hist.tot_col_size,
        last_update_version: hist.last_update_version,
        correlation: hist.correlation,
    }
}

/// Generates a [`JsonTable`] from a loaded [`TableInfo`], [`Table`] statistics, and optional
/// predicate column usage map.
// go: GenJSONTableFromStats L2 (pure value transform without Go sessionctx MemTracker/SQLKiller/pool)
pub fn gen_json_table_from_stats(
    db_name: &str,
    table_info: &TableInfo,
    tbl: &Table,
    col_stats_usage: Option<&HashMap<TableItemID, ColStatsTimeInfo>>,
) -> Result<JsonTable, Error> {
    let mut columns = BTreeMap::new();
    let mut indices = BTreeMap::new();
    let blob_tp = Arc::new(FieldType::new(TypeBlob));

    let mut outer_err: Option<Error> = None;
    tbl.for_each_column_immutable(|_, col| {
        let hist = match col
            .histogram
            .convert_to(&UTCWithAllowInvalidDateCtx, Arc::clone(&blob_tp))
        {
            Ok(h) => h,
            Err(e) => {
                outer_err = Some(trace(e));
                return true;
            }
        };
        let proto = dump_json_col(
            &hist,
            col.cm_sketch.as_deref(),
            col.top_n.as_deref(),
            col.fm_sketch.as_deref(),
            Some(col.stats_ver),
        );
        if let Some(info) = col.info.as_deref() {
            columns.insert(info.name.l.clone(), proto);
        }
        false
    });
    if let Some(err) = outer_err {
        return Err(err);
    }

    tbl.for_each_index_immutable(|_, idx| {
        let proto = dump_json_col(
            &idx.histogram,
            idx.cm_sketch.as_deref(),
            idx.top_n.as_deref(),
            None,
            Some(idx.stats_ver),
        );
        if let Some(info) = idx.info.as_deref() {
            indices.insert(info.name.l.clone(), proto);
        }
        false
    });

    let ext_stats = dump_json_extended_stats(tbl.extended_stats.as_deref());
    let predicate_columns = col_stats_usage.map(|usage_map| {
        let mut list: Vec<JsonPredicateColumn> = usage_map
            .iter()
            .map(|(id, usage)| JsonPredicateColumn {
                last_used_at: usage.last_used_at.clone(),
                last_analyzed_at: usage.last_analyzed_at.clone(),
                id: id.id,
            })
            .collect();
        list.sort_by_key(|c| c.id);
        list
    });

    Ok(JsonTable {
        columns: Some(columns),
        indices: Some(indices),
        partitions: None,
        database_name: db_name.to_owned(),
        table_name: table_info.name.l.clone(),
        ext_stats,
        predicate_columns,
        count: tbl.realtime_count,
        modify_count: tbl.modify_count,
        version: tbl.version,
        is_historical_stats: false,
    })
}

/// Decompresses gzip-compressed historical stats blocks (`mysql.stats_history.stats_data`) into a
/// [`JsonTable`].
// go: BlocksToJSONTable L2 (reads gzip stream before closing decoder instead of Go's Close-before-ReadAll)
pub fn blocks_to_json_table(blocks: &[Vec<u8>]) -> Result<JsonTable, Error> {
    if blocks.is_empty() {
        return Err(tidb_base::errors::new("Block empty error"));
    }
    let total_len: usize = blocks.iter().map(Vec::len).sum();
    let mut data = Vec::with_capacity(total_len);
    for blk in blocks {
        data.extend_from_slice(blk);
    }
    let mut decoder = GzDecoder::new(data.as_slice());
    let mut json_bytes = Vec::new();
    decoder
        .read_to_end(&mut json_bytes)
        .map_err(|e| trace(tidb_base::errors::new(e.to_string())))?;
    let json_tbl = JsonTable::unmarshal_json(&json_bytes)?;
    Ok(json_tbl)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tidb_base::mysql::TypeLonglong;
    use tidb_model::{ColumnInfo, IndexInfo};
    use tidb_parser::model::CIStr;
    use tidb_types::datum::{new_bytes_datum, new_int_datum};

    use super::*;
    use crate::cmsketch::{new_cm_sketch, new_top_n};
    use crate::column::Column;
    use crate::histogram::{Version2, new_histogram};
    use crate::index::Index;
    use crate::table::{ExtendedStatsItem, new_extended_stats_coll, new_hist_coll};

    #[test]
    fn to_proto_round_trip_and_json_dump_contract() {
        let mut hist = new_histogram(
            1,
            42,
            3,
            100,
            Arc::new(FieldType::new(TypeLonglong)),
            2,
            256,
        );
        hist.correlation = 0.0;
        let lo = new_int_datum(10);
        let hi = new_int_datum(20);
        hist.append_bucket_with_ndv(&lo, &hi, 5, 1, 0);

        let mut cm = new_cm_sketch(2, 2);
        cm.set_default_value(7);
        let mut topn = new_top_n(1);
        topn.append_top_n(vec![1, 2, 3], 9);

        let mut proto_fm_in = tipb::FmSketch::new();
        proto_fm_in.set_mask(3);
        proto_fm_in.set_hashset(vec![20, 10]);
        let fm = crate::fmsketch::fm_sketch_from_proto(Some(&proto_fm_in)).unwrap();

        let proto_cm = cm_sketch_to_proto(Some(&cm), Some(&topn));
        let (cm2, topn2) = crate::cmsketch::cm_sketch_and_top_n_from_proto(Some(&proto_cm));
        assert_eq!(cm2.unwrap().default_value(), 7);
        assert_eq!(topn2.unwrap().top_n().len(), 1);

        let proto_fm = fm_sketch_to_proto(Some(&fm));
        assert_eq!(proto_fm.get_mask(), 3);
        assert_eq!(proto_fm.get_hashset(), &[10, 20]);

        let col_info = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("A"),
            field_type: FieldType::new(TypeLonglong),
            ..ColumnInfo::default()
        });
        let idx_info = Arc::new(IndexInfo {
            id: 1,
            name: CIStr::new("Idx_A"),
            ..IndexInfo::default()
        });
        let tbl_info = TableInfo {
            id: 10,
            name: CIStr::new("T1"),
            columns: Some(vec![Arc::clone(&col_info)]),
            indices: Some(vec![Arc::clone(&idx_info)]),
            ..TableInfo::default()
        };

        let mut tbl = Table {
            hist_coll: new_hist_coll(10, true, 100, 5, 1, 1),
            version: 777,
            ..Table::default()
        };
        let mut col = Column::with_histogram(hist);
        col.info = Some(col_info);
        col.cm_sketch = Some(Arc::new(cm));
        col.top_n = Some(Arc::new(topn));
        col.fm_sketch = Some(Arc::new(fm));
        col.stats_ver = Version2;
        tbl.set_col(1, Arc::new(col));

        let mut idx_hist = new_histogram(1, 10, 0, 100, Arc::new(FieldType::new(TypeBlob)), 1, 0);
        idx_hist.append_bucket_with_ndv(
            &new_bytes_datum(vec![]),
            &new_bytes_datum(vec![0x01]),
            2,
            1,
            1,
        );
        let mut idx = Index::with_histogram(idx_hist);
        idx.info = Some(idx_info);
        idx.stats_ver = Version2;
        idx.histogram.correlation = 1.0;
        tbl.set_idx(1, Arc::new(idx));

        let mut ext = new_extended_stats_coll();
        ext.stats.insert(
            "s1".to_owned(),
            Arc::new(ExtendedStatsItem {
                col_ids: vec![1, 2],
                tp: 2,
                scalar_vals: 0.5,
                string_vals: "<ok>".to_owned(),
            }),
        );
        tbl.extended_stats = Some(Arc::new(ext));

        let mut usage = HashMap::new();
        usage.insert(
            TableItemID {
                table_id: 10,
                id: 1,
                is_index: false,
                is_sync_load_failed: false,
            },
            ColStatsTimeInfo {
                last_used_at: Some("2026-12-23 00:00:00".to_owned()),
                last_analyzed_at: None,
            },
        );

        let jt = gen_json_table_from_stats("TestDB", &tbl_info, &tbl, Some(&usage)).unwrap();
        let compact = jt.marshal_json().unwrap();
        // Exact Go formatting: 0.0 -> 0, 1.0 -> 1, *int64 ndv:0 emitted, empty lower_bound omitted,
        // HTML escaped, database_name preserves case, table_name lowercased.
        assert!(compact.contains(r#""database_name":"TestDB""#));
        assert!(compact.contains(r#""table_name":"t1""#));
        assert!(compact.contains(r#""correlation":0}"#));
        assert!(compact.contains(r#""correlation":1}"#));
        assert!(compact.contains(r#""ndv":0}"#));
        assert!(compact.contains(r#""string_vals":"\u003cok\u003e""#));
        assert!(!compact.contains(r#""lower_bound":"""#));

        // Gzip block round-trip through BlocksToJSONTable.
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(compact.as_bytes()).unwrap();
        let compressed = gz.finish().unwrap();
        let mid = compressed.len() / 2;
        let blocks = vec![compressed[..mid].to_vec(), compressed[mid..].to_vec()];
        let decoded = blocks_to_json_table(&blocks).unwrap();
        assert_eq!(decoded.marshal_json().unwrap(), compact);
    }

    #[test]
    fn blocks_to_json_table_preserves_exact_f64_correlation_zero_ulp() {
        let raw = br#"{"columns":{"b":{"histogram":{"ndv":10},"cm_sketch":null,"fm_sketch":null,"stats_ver":2,"null_count":0,"tot_col_size":80,"last_update_version":1,"correlation":0.9307921866521975}},"indices":{},"partitions":null,"database_name":"test","table_name":"t","ext_stats":null,"predicate_columns":[],"count":120,"modify_count":0,"version":1,"is_historical_stats":true}"#;
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(raw).unwrap();
        let compressed = gz.finish().unwrap();
        let decoded = blocks_to_json_table(&[compressed]).unwrap();
        assert_eq!(
            decoded.marshal_json().unwrap().as_bytes(),
            raw.as_slice(),
            "f64 correlation must round-trip with 0 ULP drift"
        );
    }

    #[test]
    fn blocks_to_json_table_empty_returns_go_error() {
        let err = blocks_to_json_table(&[]).unwrap_err();
        assert_eq!(err.to_string(), "Block empty error");
    }
}
