//! go-file: pkg/statistics/histogram.go
//!
//! D11.1 part 1 (VS1-29): the `Histogram` structure and its read methods. Building, merging,
//! splitting ranges, protobuf conversion, out-of-range estimation and the global-stats merge
//! are D11.1 part 2 (`blocked-by:D11.1`, specs/D11.1-statistics §1.3).
//!
//! Mapping (specs/D11.1-statistics §2):
//! - `Tp *types.FieldType` is `Arc<FieldType>`: Go points at the column's `FieldType` (or a
//!   clone with the binary collation for strings); the Rust `ColumnInfo` holds its type by
//!   value (N13 §8.2), so [`new_histogram`] takes an `Arc` and the callers copy the type once.
//! - `Bounds *chunk.Chunk` is a `Chunk` held by value; Go never shares it between histograms
//!   (`Copy` deep-copies it).
//! - The sizes in `MemoryUsage` are Go's `unsafe.Sizeof` values on 64-bit targets, so the
//!   stats cache accounts the same bytes as Go.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::trace;
use tidb_base::gostd::math::pow as go_pow;
use tidb_base::gostd::time::Location;
use tidb_base::mysql::{TypeBlob, has_unsigned_flag};
use tidb_chunk::Chunk;
use tidb_chunk::chunk::new_chunk_with_capacity;
use tidb_chunk::compare::compare as chunk_compare;
use tidb_kv::key::Key;
use tidb_parser::gocharset::CollationBin;
use tidb_parser::types::ETString;
use tidb_parser::types::FieldType;
use tidb_sessionctx::debugtrace::{TraceValue, enter_context_common, record_named_values};
use tidb_sessionctx::ranger::types::Range;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_tablecodec::tablecodec;
use tidb_types::context::Context as TypeContext;
use tidb_types::datum::*;
use tidb_types::field_type::new_field_type;

use crate::debugtrace::{debug_trace_buckets, debug_trace_locate_bucket};
use crate::scalar::{Scalar, common_prefix_length, convert_datum_to_scalar};

/// Histogram represents statistics for a column or index.
#[derive(Clone, Debug)]
pub struct Histogram {
    /// Tp.
    pub tp: Arc<FieldType>,

    // Histogram elements.
    //
    // A bucket bound is the smallest and greatest values stored in the bucket. The lower and upper bound
    // are stored in one column.
    //
    // A bucket count is the number of items stored in all previous buckets and the current bucket.
    // Bucket counts are always in increasing order.
    //
    // A bucket repeat is the number of repeats of the bucket value, it can be used to find popular values.
    /// Bounds.
    pub bounds: Chunk,
    /// Buckets.
    pub buckets: Vec<Bucket>,

    /// Used for estimating fraction of the interval [lower, upper] that lies within the [lower, value].
    /// For some types like `Int`, we do not build it because we can get them directly from `Bounds`.
    pub scalars: Vec<Scalar>,
    /// Column ID.
    pub id: i64,
    /// Number of distinct values. Note that It contains the NDV of the TopN which is excluded from histogram.
    pub ndv: i64,
    /// Number of null values.
    pub null_count: i64,
    /// LastUpdateVersion is the version that this histogram updated last time.
    pub last_update_version: u64,

    /// TotColSize is the total column size for the histogram.
    /// For unfixed-len types, it includes LEN and BYTE.
    pub tot_col_size: i64,

    /// Correlation is the statistical correlation between physical row ordering and logical ordering of
    /// the column values. This ranges from -1 to +1, and it is only valid for Column histogram, not for
    /// Index histogram.
    pub correlation: f64,
}

/// EmptyHistogramSize is the size of empty histogram, about 112 = 8*6 for int64 & float64, 24*2 for arrays, 8*2 for references.
///
/// Go's `unsafe.Sizeof(Histogram{})` on 64-bit targets (the Rust struct has another layout).
pub const EmptyHistogramSize: i64 = 112;

/// Bucket store the bucket count and repeat.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bucket {
    /// Count is the number of items till this bucket.
    pub count: i64,
    /// Repeat is the number of times the upper-bound value of the bucket appears in the data.
    /// For example, in the range [x, y], Repeat indicates how many times y appears.
    /// It is used to estimate the row count of values equal to the upper bound of the bucket, similar to TopN.
    pub repeat: i64,
    /// NDV is the number of distinct values in the bucket.
    pub ndv: i64,
}

/// EmptyBucketSize is the size of empty bucket, 3*8=24 now.
pub const EmptyBucketSize: i64 = 24;

/// NewHistogram creates a new histogram.
///
/// `tp` is Go's `*types.FieldType` argument; for a string type Go clones it before changing
/// the collation, here `Arc::make_mut` does (the caller's `Arc` is not written).
// go: NewHistogram L1 [M-SHARE, M-POOL]
pub fn new_histogram(
    id: i64,
    ndv: i64,
    null_count: i64,
    version: u64,
    mut tp: Arc<FieldType>,
    bucket_size: usize,
    tot_col_size: i64,
) -> Histogram {
    if tp.eval_type() == ETString {
        // The histogram will store the string value's 'sort key' representation of its collation.
        // If we directly set the field type's collation to its original one. We would decode the Key representation using its collation.
        // This would cause panic. So we apply a little trick here to avoid decoding it by explicitly changing the collation to 'CollationBin'.
        Arc::make_mut(&mut tp).set_collate(CollationBin);
    }
    let bounds = new_chunk_with_capacity(&[&*tp], 2 * bucket_size);
    Histogram {
        id,
        ndv,
        null_count,
        last_update_version: version,
        tp,
        bounds,
        buckets: Vec::with_capacity(bucket_size),
        scalars: Vec::new(),
        tot_col_size,
        correlation: 0.0,
    }
}

impl Histogram {
    /// GetLower gets the lower bound of bucket `idx`.
    // go: Histogram.GetLower L1
    pub fn get_lower(&self, idx: usize) -> Datum {
        self.bounds.get_row(2 * idx).get_datum(0, &self.tp)
    }

    /// LowerToDatum gets the lower bound of bucket `idx` to datum.
    // go: Histogram.LowerToDatum L1
    pub fn lower_to_datum(&self, idx: usize, d: &mut Datum) {
        *d = self.bounds.get_row(2 * idx).get_datum(0, &self.tp);
    }

    /// GetUpper gets the upper bound of bucket `idx`.
    // go: Histogram.GetUpper L1
    pub fn get_upper(&self, idx: usize) -> Datum {
        self.bounds.get_row(2 * idx + 1).get_datum(0, &self.tp)
    }

    /// UpperToDatum gets the upper bound of bucket `idx` to datum.
    // go: Histogram.UpperToDatum L1
    pub fn upper_to_datum(&self, idx: usize, d: &mut Datum) {
        *d = self.bounds.get_row(2 * idx + 1).get_datum(0, &self.tp);
    }

    /// MemoryUsage returns the total memory usage of this Histogram.
    ///
    /// The capacities are the Rust `Vec`'s; Go's `append` grows slices by other steps, so a
    /// histogram built by appending can report a different capacity (spec §4).
    // go: Histogram.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        if self.buckets.is_empty() && self.scalars.is_empty() && self.bounds.capacity() == 0 {
            return 0;
        }
        EmptyHistogramSize
            + self.bounds.memory_usage()
            + self.buckets.capacity() as i64 * EmptyBucketSize
            + self.scalars.capacity() as i64 * crate::scalar::EmptyScalarSize
    }

    /// AppendBucket appends a bucket into `hg`.
    // go: Histogram.AppendBucket L1
    pub fn append_bucket(&mut self, lower: &Datum, upper: &Datum, count: i64, repeat: i64) {
        self.append_bucket_with_ndv(lower, upper, count, repeat, 0);
    }

    /// AppendBucketWithNDV appends a bucket into `hg` and set value for field `NDV`.
    // go: Histogram.AppendBucketWithNDV L1
    pub fn append_bucket_with_ndv(
        &mut self,
        lower: &Datum,
        upper: &Datum,
        count: i64,
        repeat: i64,
        ndv: i64,
    ) {
        self.buckets.push(Bucket { count, repeat, ndv });
        self.bounds.append_datum(0, lower);
        self.bounds.append_datum(0, upper);
    }

    /// Len is the number of buckets in the histogram.
    // go: Histogram.Len L1
    pub fn len(&self) -> usize {
        self.buckets.len()
    }

    /// Whether the histogram has no bucket (`Len() == 0`).
    // glue: clippy len_without_is_empty
    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    /// ToString gets the string representation for the histogram.
    // go: Histogram.ToString L1
    pub fn to_string(&self, idx_cols: usize) -> String {
        let mut strs: Vec<String> = Vec::with_capacity(self.len() + 1);
        if idx_cols > 0 {
            strs.push(format!("index:{} ndv:{}", self.id, self.ndv));
        } else {
            strs.push(format!(
                "column:{} ndv:{} totColSize:{}",
                self.id, self.ndv, self.tot_col_size
            ));
        }
        for i in 0..self.len() {
            strs.push(self.bucket_to_string(i, idx_cols));
        }
        strs.join("\n")
    }

    /// BucketToString change the given bucket to string format.
    ///
    /// Go logs the errors of `ValueToString` (`terror.Log`) and prints the value it got.
    // go: Histogram.BucketToString L1
    pub fn bucket_to_string(&self, bkt_id: usize, idx_cols: usize) -> String {
        let (upper_val, err) = value_to_string(&self.get_upper(bkt_id), idx_cols);
        tidb_base::terror::log(err.err().map(tidb_base::errors::trace).as_ref());
        let (lower_val, err) = value_to_string(&self.get_lower(bkt_id), idx_cols);
        tidb_base::terror::log(err.err().map(tidb_base::errors::trace).as_ref());
        format!(
            "num: {} lower_bound: {} upper_bound: {} repeats: {} ndv: {}",
            self.bucket_count(bkt_id),
            String::from_utf8_lossy(&lower_val),
            String::from_utf8_lossy(&upper_val),
            self.buckets[bkt_id].repeat,
            self.buckets[bkt_id].ndv
        )
    }

    /// EqualRowCount estimates the row count where the column equals to value.
    /// matched: return true if this returned row count is from Bucket.Repeat or bucket NDV, which is more accurate than if not.
    // go: Histogram.EqualRowCount L1
    pub fn equal_row_count(&self, value: &Datum, has_bucket_ndv: bool) -> (f64, bool) {
        self.equal_row_count_with_trace(None, value, has_bucket_ndv)
    }

    /// EqualRowCount with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of Histogram.EqualRowCount
    pub fn equal_row_count_with_trace(
        &self,
        sc: Option<&StatementContext>,
        value: &Datum,
        has_bucket_ndv: bool,
    ) -> (f64, bool) {
        let debug_trace = sc.is_some_and(|s| s.enable_optimizer_debug_trace);
        let _guard = sc.filter(|_| debug_trace).map(|s| {
            enter_context_common(
                s,
                "github.com/pingcap/tidb/pkg/statistics.(*Histogram).EqualRowCount",
            )
        });
        let (_, bucket_idx, in_bucket, matched) = self.locate_bucket_with_trace(sc, value);
        let (count, is_matched) = if !in_bucket {
            (0.0, false)
        } else {
            if debug_trace && let Some(s) = sc {
                debug_trace_buckets(s, self, &[bucket_idx as isize]);
            }
            if matched {
                (self.buckets[bucket_idx].repeat as f64, true)
            } else if has_bucket_ndv && self.buckets[bucket_idx].ndv > 1 {
                (
                    (self.bucket_count(bucket_idx) - self.buckets[bucket_idx].repeat) as f64
                        / (self.buckets[bucket_idx].ndv - 1) as f64,
                    true,
                )
            } else {
                (self.not_null_count() / self.ndv as f64, false)
            }
        };
        if debug_trace && let Some(s) = sc {
            record_named_values(
                s,
                vec![
                    ("Count", TraceValue::float(count)),
                    ("Matched", TraceValue::bool(is_matched)),
                ],
            );
        }
        (count, is_matched)
    }

    /// GreaterRowCount estimates the row count where the column greater than value.
    /// It's deprecated. Only used for test.
    // go: Histogram.GreaterRowCount L1
    pub fn greater_row_count(&self, value: &Datum) -> f64 {
        let (hist_row_count, _) = self.equal_row_count(value, false);
        let gt_count = self.not_null_count() - self.less_row_count(value) - hist_row_count;
        go_max(0.0, gt_count)
    }

    /// LocateBucket locates where a value falls in the range of the Histogram.
    ///
    /// Return value:
    /// exceed: if the value is larger than the upper bound of the last Bucket of the Histogram.
    /// bucketIdx: assuming exceed if false, which Bucket does this value fall in (note: the range before a Bucket is also
    /// considered belong to this Bucket).
    /// inBucket: assuming exceed if false, whether this value falls in this Bucket, instead of falls between
    /// this Bucket and the previous Bucket.
    /// matchLastValue: assuming inBucket is true, if this value is the last value in this Bucket, which has a counter (Bucket.Repeat).
    ///
    /// Examples:
    /// ```text
    /// val0 |<-[bkt0]->| |<-[bkt1]->val1(last value)| val2 |<--val3--[bkt2]->| |<-[bkt3]->| val4
    /// locateBucket(val0): false, 0, false, false
    /// locateBucket(val1): false, 1, true, true
    /// locateBucket(val2): false, 2, false, false
    /// locateBucket(val3): false, 2, true, false
    /// locateBucket(val4): true, 3, false, false
    /// ```
    ///
    /// The bucket index is Go's `int`; `hg.Len() - 1` of a histogram whose bounds are not
    /// empty is never negative (a bucket appends two bounds).
    // go: Histogram.LocateBucket L1
    pub fn locate_bucket(&self, value: &Datum) -> (bool, usize, bool, bool) {
        self.locate_bucket_with_trace(None, value)
    }

    /// LocateBucket with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of Histogram.LocateBucket
    pub fn locate_bucket_with_trace(
        &self,
        sc: Option<&StatementContext>,
        value: &Datum,
    ) -> (bool, usize, bool, bool) {
        let (exceed, bucket_idx, in_bucket, match_last_value) = if self.bounds.num_rows() == 0 {
            // Empty histogram
            (true, 0, false, false)
        } else {
            let (index, matched) = self.bounds.lower_bound(0, value);
            if index >= self.bounds.num_rows() {
                // The value is larger than the max value in the histogram (exceed is true)
                (true, self.len() - 1, false, false)
            } else {
                let bucket_idx = index / 2;
                if index % 2 == 0 && !matched {
                    // The value is before this bucket
                    (false, bucket_idx, false, false)
                } else if (index % 2 == 1 && matched)
                    || chunk_compare(self.bounds.get_row(bucket_idx * 2 + 1), 0, value) == 0
                {
                    // The value matches the last value in this bucket
                    (false, bucket_idx, true, true)
                } else {
                    // The value is in the bucket and isn't the last value in this bucket
                    (false, bucket_idx, true, false)
                }
            }
        };
        if let Some(s) = sc
            && s.enable_optimizer_debug_trace
        {
            debug_trace_locate_bucket(
                s,
                value,
                exceed,
                bucket_idx as isize,
                in_bucket,
                match_last_value,
            );
        }
        (exceed, bucket_idx, in_bucket, match_last_value)
    }

    /// LessRowCountWithBktIdx estimates the row count where the column less than value.
    ///
    /// The bucket index is Go's `int` (`hg.Len()-1` is `-1` for an empty histogram whose
    /// bounds are not empty, which cannot be built).
    // go: Histogram.LessRowCountWithBktIdx L1 [M-FMA]
    pub fn less_row_count_with_bkt_idx(&self, value: &Datum) -> (f64, usize) {
        self.less_row_count_with_bkt_idx_with_trace(None, value)
    }

    /// LessRowCountWithBktIdx with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of Histogram.LessRowCountWithBktIdx
    pub fn less_row_count_with_bkt_idx_with_trace(
        &self,
        sc: Option<&StatementContext>,
        value: &Datum,
    ) -> (f64, usize) {
        let debug_trace = sc.is_some_and(|s| s.enable_optimizer_debug_trace);
        let _guard = sc.filter(|_| debug_trace).map(|s| {
            enter_context_common(
                s,
                "github.com/pingcap/tidb/pkg/statistics.(*Histogram).LessRowCountWithBktIdx",
            )
        });
        let (result, bucket_idx) = if self.bounds.num_rows() == 0 {
            // All the values are null.
            (0.0, 0)
        } else {
            let (exceed, bucket_idx, in_bucket, matched) = self.locate_bucket_with_trace(sc, value);
            if exceed {
                (self.not_null_count(), self.len() - 1)
            } else {
                if debug_trace && let Some(s) = sc {
                    debug_trace_buckets(s, self, &[bucket_idx as isize - 1, bucket_idx as isize]);
                }
                let mut pre_count = 0.0;
                if bucket_idx > 0 {
                    pre_count = self.buckets[bucket_idx - 1].count as f64;
                }
                if !in_bucket {
                    (pre_count, bucket_idx)
                } else {
                    let (cur_count, cur_repeat) = (
                        self.buckets[bucket_idx].count as f64,
                        self.buckets[bucket_idx].repeat as f64,
                    );
                    if matched {
                        (cur_count - cur_repeat, bucket_idx)
                    } else {
                        // [M-FMA] histogram.go:555
                        (
                            madd(
                                pre_count,
                                self.calc_fraction(bucket_idx, value),
                                cur_count - cur_repeat - pre_count,
                            ),
                            bucket_idx,
                        )
                    }
                }
            }
        };
        if debug_trace && let Some(s) = sc {
            record_named_values(
                s,
                vec![
                    ("Result", TraceValue::float(result)),
                    ("Bucket idx", TraceValue::int(bucket_idx as i64)),
                ],
            );
        }
        (result, bucket_idx)
    }

    /// LessRowCount estimates the row count where the column less than value.
    // go: Histogram.LessRowCount L1
    pub fn less_row_count(&self, value: &Datum) -> f64 {
        self.less_row_count_with_trace(None, value)
    }

    /// LessRowCount with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of Histogram.LessRowCount
    pub fn less_row_count_with_trace(&self, sc: Option<&StatementContext>, value: &Datum) -> f64 {
        let (result, _) = self.less_row_count_with_bkt_idx_with_trace(sc, value);
        result
    }

    /// BetweenRowCount estimates the row count where column greater or equal to a and less than b.
    // go: Histogram.BetweenRowCount L1
    pub fn between_row_count(&self, a: &Datum, b: &Datum) -> f64 {
        self.between_row_count_with_trace(None, a, b)
    }

    /// BetweenRowCount with optional optimizer debug tracing (`sc` corresponds to Go's `sctx`).
    // glue: debug-trace-enabled variant of Histogram.BetweenRowCount
    pub fn between_row_count_with_trace(
        &self,
        sc: Option<&StatementContext>,
        a: &Datum,
        b: &Datum,
    ) -> f64 {
        let less_count_a = self.less_row_count_with_trace(sc, a);
        let less_count_b = self.less_row_count_with_trace(sc, b);
        let range_est = less_count_b - less_count_a;
        let (low_equal, _) = self.equal_row_count_with_trace(sc, a, false);
        let ndv_avg = self.not_null_count() / self.ndv as f64;
        // If values fall in the same bucket, we may underestimate the fractional result. So estimate the low value (a) as an equals, and
        // estimate the high value as the default (because the input high value may be "larger" than the true high value). The range should
        // not be less than both the low+high - or the lesser of the estimate for the individual range of a or b is used as a bound.
        if range_est < go_max(low_equal, ndv_avg) && self.ndv > 0 {
            let result = go_min(less_count_b, self.not_null_count() - less_count_a);
            return go_min(result, low_equal + ndv_avg);
        }
        range_est
    }

    /// TotalRowCount returns the total count of this histogram.
    // go: Histogram.TotalRowCount L1
    pub fn total_row_count(&self) -> f64 {
        self.not_null_count() + self.null_count as f64
    }

    /// AbsRowCountDifference returns the absolute difference between the realtime row count
    /// and the histogram's total row count, representing data changes since the last ANALYZE.
    // go: Histogram.AbsRowCountDifference L1
    pub fn abs_row_count_difference(&self, realtime_row_count: i64) -> f64 {
        (realtime_row_count as f64 - self.total_row_count()).abs()
    }

    /// NotNullCount indicates the count of non-null values in column histogram and single-column index histogram,
    /// for multi-column index histogram, since we cannot define null for the row, we treat all rows as non-null, that means,
    /// notNullCount would return same value as TotalRowCount for multi-column index histograms.
    // go: Histogram.NotNullCount L1
    pub fn not_null_count(&self) -> f64 {
        if self.is_empty() {
            return 0.0;
        }
        self.buckets[self.len() - 1].count as f64
    }

    /// BucketCount returns the count of the bucket with index idx.
    // go: Histogram.BucketCount L1
    pub fn bucket_count(&self, idx: usize) -> i64 {
        if idx == 0 {
            return self.buckets[0].count;
        }
        self.buckets[idx].count - self.buckets[idx - 1].count
    }

    /// Copy deep copies the histogram.
    ///
    /// Go's `newHist := *hg` shares `Scalars`; the Rust copy clones it (it is never written
    /// after `PreCalculateScalar`).
    // go: Histogram.Copy L1
    pub fn copy(&self) -> Histogram {
        Histogram {
            tp: Arc::clone(&self.tp),
            bounds: self.bounds.copy_construct(),
            buckets: {
                let mut b = Vec::with_capacity(self.buckets.len());
                b.extend_from_slice(&self.buckets);
                b
            },
            scalars: self.scalars.clone(),
            id: self.id,
            ndv: self.ndv,
            null_count: self.null_count,
            last_update_version: self.last_update_version,
            tot_col_size: self.tot_col_size,
            correlation: self.correlation,
        }
    }

    /// DecodeTo decodes the histogram bucket values into `tp`.
    // go: Histogram.DecodeTo L1
    pub fn decode_to(
        &mut self,
        tp: Arc<FieldType>,
        time_zone: Option<&Arc<Location>>,
    ) -> Result<(), Error> {
        let old_bounds = std::mem::replace(&mut self.bounds, new_chunk_with_capacity(&[&*tp], 0));
        let n = old_bounds.num_rows();
        self.bounds = new_chunk_with_capacity(&[&*tp], n);
        self.tp = tp;
        for i in 0..n {
            let row = old_bounds.get_row(i);
            let datum = tablecodec::decode_column_value(row.get_bytes(0), &self.tp, time_zone)
                .map_err(trace)?;
            self.bounds.append_datum(0, &datum);
        }
        Ok(())
    }

    /// ConvertTo converts the histogram bucket values into `tp`.
    // go: Histogram.ConvertTo L1
    pub fn convert_to(&self, tctx: &TypeContext, tp: Arc<FieldType>) -> Result<Histogram, Error> {
        let mut hist = new_histogram(
            self.id,
            self.ndv,
            self.null_count,
            self.last_update_version,
            Arc::clone(&tp),
            self.len(),
            self.tot_col_size,
        );
        hist.correlation = self.correlation;
        for i in 0..self.bounds.num_rows() {
            let mut d = self.bounds.get_row(i).get_datum(0, &self.tp);
            let (d, err) = d.convert_to(tctx, &tp);
            if let Err(e) = err {
                return Err(trace(e));
            }
            hist.bounds.append_datum(0, &d);
        }
        hist.buckets = self.buckets.clone();
        Ok(hist)
    }

    /// GetIncreaseFactor will return a factor of data increasing after the last analysis.
    // go: Histogram.GetIncreaseFactor L1
    pub fn get_increase_factor(&self, total_count: i64) -> f64 {
        let column_count = self.total_row_count();
        if column_count == 0.0 {
            // avoid dividing by 0
            return 1.0;
        }
        total_count as f64 / column_count
    }

    // go: Histogram.typeMatch L1
    fn type_match(&self, ranges: &[Range]) -> bool {
        let kind = self.get_lower(0).kind();
        for ran in ranges {
            if !check_kind(&ran.low_val, kind) || !check_kind(&ran.high_val, kind) {
                return false;
            }
        }
        true
    }

    /// SplitRange splits the range according to the histogram lower bound.
    // go: Histogram.SplitRange L1
    pub fn split_range(
        &self,
        sc: &StatementContext,
        old_ranges: &[Range],
        encoded: bool,
    ) -> (Vec<Range>, bool) {
        if !self.type_match(old_ranges) {
            return (old_ranges.to_vec(), false);
        }
        // Treat the only buckets as (-inf, +inf), so we do not need split it.
        if self.len() == 1 {
            return (old_ranges.to_vec(), true);
        }
        let mut ranges: Vec<Range> = old_ranges.to_vec();
        let mut split: Vec<Range> = Vec::with_capacity(ranges.len());
        let mut start: usize = 0;
        while start < ranges.len() {
            // Find the first bound that greater than the LowVal.
            let mut idx = self.bounds.upper_bound(0, &ranges[start].low_val[0]);
            // Treat last bucket's upper bound as +inf, so we do not need split any more.
            if idx + 1 >= self.bounds.num_rows() {
                split.extend_from_slice(&ranges[start..]);
                break;
            }
            // Treat first buckets's lower bound as -inf, just increase it to the next lower bound.
            if idx == 0 {
                idx = 2;
            }
            // Get the next lower bound.
            if idx % 2 == 1 {
                idx += 1;
            }
            let lower_bound = self.bounds.get_row(idx);
            let mut i = start;
            // Find the first range that need to be split by the lower bound.
            while i < ranges.len() {
                if chunk_compare(lower_bound, 0, &ranges[i].high_val[0]) <= 0 {
                    break;
                }
                i += 1;
            }
            split.extend_from_slice(&ranges[start..i]);
            start = i;
            if start >= ranges.len() {
                break;
            }
            // Split according to the lower bound.
            let cmp = chunk_compare(lower_bound, 0, &ranges[start].low_val[0]);
            if cmp > 0 {
                let lower = lower_bound.get_datum(0, &self.tp);
                let new_range = Range {
                    low_exclude: ranges[start].low_exclude,
                    low_val: vec![ranges[start].low_val[0].clone()],
                    high_val: vec![lower.clone()],
                    high_exclude: true,
                    collators: ranges[start].collators.clone(),
                };
                if valid_range(sc, &new_range, encoded) {
                    split.push(new_range);
                }
                ranges[start].low_val[0] = lower;
                ranges[start].low_exclude = false;
                if !valid_range(sc, &ranges[start], encoded) {
                    start += 1;
                }
            }
        }
        (split, true)
    }

    /// IsIndexHist checks whether current histogram is one for index.
    // go: Histogram.IsIndexHist L1
    pub fn is_index_hist(&self) -> bool {
        self.tp.get_type() == TypeBlob
    }

    /// AvgCountPerNotNullValue gets the average row count per value by the data of histogram.
    // go: Histogram.AvgCountPerNotNullValue L1
    pub fn avg_count_per_not_null_value(&self, total_count: i64) -> f64 {
        let factor = self.get_increase_factor(total_count);
        let total_not_null = self.not_null_count() * factor;
        let cur_ndv = go_max(self.ndv as f64 * factor, 1.0);
        total_not_null / cur_ndv
    }

    /// OutOfRange checks if the datum is out of range.
    // go: Histogram.OutOfRange L1
    pub fn out_of_range(&self, val: &Datum) -> bool {
        if self.is_empty() {
            return false;
        }
        chunk_compare(self.bounds.get_row(0), 0, val) > 0
            || chunk_compare(self.bounds.get_row(self.bounds.num_rows() - 1), 0, val) < 0
    }

    /// OutOfRangeRowCount estimates the row count of part of `[l_datum, r_datum]` which is out of range of the histogram.
    // go: Histogram.OutOfRangeRowCount L1 [M-FMA]
    pub fn out_of_range_row_count(
        &self,
        vars: &SessionVars,
        l_datum: &Datum,
        r_datum: &Datum,
        realtime_row_count: i64,
        modify_count: i64,
        hist_ndv: i64,
    ) -> f64 {
        let sc = vars.stmt_ctx();
        let debug_trace = sc.enable_optimizer_debug_trace;
        let _guard = debug_trace.then(|| {
            let g = enter_context_common(
                sc,
                "github.com/pingcap/tidb/pkg/statistics.(*Histogram).OutOfRangeRowCount",
            );
            record_named_values(
                sc,
                vec![
                    (
                        "lDatum",
                        TraceValue::string(String::from_utf8_lossy(&l_datum.string())),
                    ),
                    (
                        "rDatum",
                        TraceValue::string(String::from_utf8_lossy(&r_datum.string())),
                    ),
                    ("modifyCount", TraceValue::int(modify_count)),
                    ("realtimeRowCount", TraceValue::int(realtime_row_count)),
                ],
            );
            g
        });
        let finish = |result: f64| -> f64 {
            if debug_trace {
                record_named_values(sc, vec![("Result", TraceValue::float(result))]);
            }
            result
        };
        if self.is_empty() {
            return finish(0.0);
        }
        if modify_count == 0 {
            return finish(0.0);
        }
        let mut common_prefix = 0;
        let first_lower = self.get_lower(0);
        let last_upper = self.get_upper(self.len() - 1);
        if first_lower.kind() == KindBytes || first_lower.kind() == KindString {
            common_prefix = common_prefix_length(&[
                first_lower.get_bytes(),
                last_upper.get_bytes(),
                l_datum.get_bytes(),
                r_datum.get_bytes(),
            ]);
        }

        let mut l = convert_datum_to_scalar(l_datum, common_prefix);
        let mut r = convert_datum_to_scalar(r_datum, common_prefix);
        let unsigned = has_unsigned_flag(self.tp.get_flag());
        if unsigned {
            if l < 0.0 {
                l = 0.0;
            }
            if r < 0.0 {
                r = 0.0;
            }
        }
        if debug_trace {
            record_named_values(
                sc,
                vec![
                    ("commonPrefix", TraceValue::int(common_prefix as i64)),
                    ("lScalar", TraceValue::float(l)),
                    ("rScalar", TraceValue::float(r)),
                    ("unsigned", TraceValue::bool(unsigned)),
                ],
            );
        }
        if l >= r {
            return finish(0.0);
        }

        let allow_use_modify_count = vars.get_opt_objective() != "determinate";

        let hist_l = convert_datum_to_scalar(&first_lower, common_prefix);
        let hist_r = convert_datum_to_scalar(&last_upper, common_prefix);
        let hist_width = hist_r - hist_l;
        let mut hist_invalid = false;
        if hist_width <= 0.0 {
            if !allow_use_modify_count {
                return finish(0.0);
            }
            hist_invalid = true;
        }
        if hist_width.is_infinite() && hist_width.is_sign_positive() {
            if !allow_use_modify_count {
                return finish(0.0);
            }
            hist_invalid = true;
        }
        let bound_l = hist_l - hist_width;
        let bound_r = hist_r + hist_width;

        let mut left_percent = 0.0;
        let mut right_percent = 0.0;

        if !hist_invalid {
            let mut actual_l = l;
            let mut actual_r = r;
            if actual_l < hist_l && actual_r > bound_l {
                if actual_l < bound_l {
                    actual_l = bound_l;
                }
                if actual_r > hist_l {
                    actual_r = hist_l;
                }
                left_percent = (go_pow(actual_r - bound_l, 2.0) - go_pow(actual_l - bound_l, 2.0))
                    / go_pow(hist_width, 2.0);
            }

            actual_l = l;
            actual_r = r;
            if actual_l < bound_r && actual_r > hist_r {
                if actual_l < hist_r {
                    actual_l = hist_r;
                }
                if actual_r > bound_r {
                    actual_r = bound_r;
                }
                right_percent = (go_pow(bound_r - actual_l, 2.0) - go_pow(bound_r - actual_r, 2.0))
                    / go_pow(hist_width, 2.0);
            }
        }

        // [M-FMA] histogram.go:1073: leftPercent*0.5 + rightPercent*0.5
        let total_percent = go_min(madd(left_percent * 0.5, right_percent, 0.5), 1.0);
        let mut row_count = total_percent * self.not_null_count();

        let one_value = if hist_ndv > 0 {
            self.not_null_count() / hist_ndv as f64
        } else {
            row_count
        };

        let result = if !allow_use_modify_count {
            go_min(row_count, one_value)
        } else {
            let added_rows = realtime_row_count as f64 - self.total_row_count();
            let added_pct = added_rows / realtime_row_count as f64;
            if added_pct > total_percent {
                let out_of_range_added = added_rows * total_percent;
                row_count = go_max(go_max(row_count, out_of_range_added), one_value);
            }
            go_min(row_count, modify_count as f64)
        };
        // LIFO defer order in Go (`histogram.go:1026` runs before `:941`): record bounds/percents
        // before recording `Result` and leaving the context.
        if debug_trace {
            record_named_values(
                sc,
                vec![
                    ("histL", TraceValue::float(hist_l)),
                    ("histR", TraceValue::float(hist_r)),
                    ("boundL", TraceValue::float(bound_l)),
                    ("boundR", TraceValue::float(bound_r)),
                    ("lPercent", TraceValue::float(left_percent)),
                    ("rPercent", TraceValue::float(right_percent)),
                    ("rowCount", TraceValue::float(row_count)),
                ],
            );
        }
        finish(result)
    }

    /// TruncateHistogram truncates the histogram to `num_bkt` buckets.
    // go: Histogram.TruncateHistogram L1
    pub fn truncate_histogram(&self, num_bkt: usize) -> Histogram {
        let mut hist = self.copy();
        hist.buckets.truncate(num_bkt);
        hist.bounds.truncate_to(num_bkt * 2);
        hist
    }
}

/// HistogramEqual tests if two histograms are equal.
// go: HistogramEqual L1
pub fn histogram_equal(a: &Histogram, b: &Histogram, ignore_id: bool) -> bool {
    if ignore_id {
        let mut b_copy = b.copy();
        b_copy.id = a.id;
        return a.to_string(0) == b_copy.to_string(0);
    }
    a.to_string(0) == b.to_string(0)
}

/// validRange checks if the range is valid; used by `SplitRange` to remove invalid ranges.
// go: validRange L1
fn valid_range(sc: &StatementContext, ran: &Range, encoded: bool) -> bool {
    let (mut low, mut high) = if encoded {
        (
            ran.low_val[0].get_bytes().to_vec(),
            ran.high_val[0].get_bytes().to_vec(),
        )
    } else {
        let mut low_buf = Vec::new();
        let err = tidb_codec::codec::encode_key(
            &sc.time_zone(),
            &mut low_buf,
            std::slice::from_ref(&ran.low_val[0]),
        );
        if let Err(e) = err
            && sc.handle_error(e).is_err()
        {
            return false;
        }
        let mut high_buf = Vec::new();
        let err = tidb_codec::codec::encode_key(
            &sc.time_zone(),
            &mut high_buf,
            std::slice::from_ref(&ran.high_val[0]),
        );
        if let Err(e) = err
            && sc.handle_error(e).is_err()
        {
            return false;
        }
        (low_buf, high_buf)
    };
    if ran.low_exclude {
        low = Key::from(low).prefix_next().to_vec();
    }
    if !ran.high_exclude {
        high = Key::from(high).prefix_next().to_vec();
    }
    low < high
}

// go: checkKind L1
fn check_kind(vals: &[Datum], mut kind: u8) -> bool {
    if kind == KindString {
        kind = KindBytes;
    }
    for val in vals {
        let mut val_kind = val.kind();
        if val_kind == KindNull || val_kind == KindMinNotNull || val_kind == KindMaxValue {
            continue;
        }
        if val_kind == KindString {
            val_kind = KindBytes;
        }
        if val_kind != kind {
            return false;
        }
        // Only check the first non-null value.
        break;
    }
    true
}

/// DeepSlice shallowly clones a slice.
// go: DeepSlice L1
pub fn deep_slice<T: Clone>(s: &[T]) -> Vec<T> {
    s.to_vec()
}

/// HistogramToProto converts Histogram to its protobuf representation.
/// Note that when this is used, the lower/upper bound in the bucket must be BytesDatum.
// go: HistogramToProto L1
pub fn histogram_to_proto(hg: &Histogram) -> tipb::Histogram {
    let mut proto_hg = tipb::Histogram::new();
    proto_hg.set_ndv(hg.ndv);
    let buckets = proto_hg.mut_buckets();
    for i in 0..hg.len() {
        let mut bkt = tipb::Bucket::new();
        bkt.set_count(hg.buckets[i].count);
        bkt.set_lower_bound(deep_slice(hg.get_lower(i).get_bytes()));
        bkt.set_upper_bound(deep_slice(hg.get_upper(i).get_bytes()));
        bkt.set_repeats(hg.buckets[i].repeat);
        bkt.set_ndv(hg.buckets[i].ndv);
        buckets.push(bkt);
    }
    proto_hg
}

/// HistogramFromProto converts Histogram from its protobuf representation.
/// Note that we will set BytesDatum for the lower/upper bound in the bucket; decode happens later.
// go: HistogramFromProto L1
pub fn histogram_from_proto(proto_hg: &tipb::Histogram) -> Histogram {
    let tp = Arc::new(new_field_type(TypeBlob));
    let buckets = proto_hg.get_buckets();
    let mut hg = new_histogram(0, proto_hg.get_ndv(), 0, 0, tp, buckets.len(), 0);
    for bucket in buckets {
        let lower = new_bytes_datum(bucket.get_lower_bound().to_vec());
        let upper = new_bytes_datum(bucket.get_upper_bound().to_vec());
        if bucket.has_ndv() {
            hg.append_bucket_with_ndv(
                &lower,
                &upper,
                bucket.get_count(),
                bucket.get_repeats(),
                bucket.get_ndv(),
            );
        } else {
            hg.append_bucket(&lower, &upper, bucket.get_count(), bucket.get_repeats());
        }
    }
    hg
}

/// GetIndexPrefixLens returns an array of cumulative encoded byte lengths for each column in an index key.
// go: GetIndexPrefixLens L1
pub fn get_index_prefix_lens(mut data: &[u8], num_cols: usize) -> Result<Vec<usize>, Error> {
    let mut prefix_lens = Vec::with_capacity(num_cols);
    let mut prefix_len = 0usize;
    while !data.is_empty() {
        let (col_data, rest) = tidb_codec::codec::cut_one(data)?;
        data = rest;
        prefix_len += col_data.len();
        prefix_lens.push(prefix_len);
    }
    Ok(prefix_lens)
}

/// ValueToString converts a possible encoded value to a formatted string. If the value is encoded, then
/// idxCols equals to number of origin values, else idxCols is 0.
// go: ValueToString L1 [M-ERRVAL]
pub fn value_to_string(value: &Datum, idx_cols: usize) -> (Vec<u8>, Result<(), Error>) {
    value_to_string_with_vars(None, value, idx_cols, None)
}

/// Full Go `ValueToString(vars, value, idxCols, idxColumnTypes)` (used by `TopN.DecodedString`).
// go-part: ValueToString (with optional SessionVars timezone and idxColumnTypes)
pub fn value_to_string_with_vars(
    vars: Option<&SessionVars>,
    value: &Datum,
    idx_cols: usize,
    idx_column_types: Option<&[u8]>,
) -> (Vec<u8>, Result<(), Error>) {
    let loc = vars.map(|v| v.location());
    value_to_string_with_loc(loc.as_ref(), value, idx_cols, idx_column_types)
}

/// Location-parameterized `ValueToString` helper for executors that capture `Location` without
/// retaining `SessionVars` (`N2`).
// glue: N2 Location-parameterized inner helper for ValueToString
pub fn value_to_string_with_loc(
    loc: Option<&Arc<tidb_base::gostd::time::Location>>,
    value: &Datum,
    idx_cols: usize,
    idx_column_types: Option<&[u8]>,
) -> (Vec<u8>, Result<(), Error>) {
    if idx_cols == 0 {
        return match value.to_string() {
            Ok(s) => (s, Ok(())),
            Err(e) => (Vec::new(), Err(e)),
        };
    }
    // Ignore the error and treat remaining part that cannot decode successfully as bytes.
    let (mut decoded_vals, remained, _err) =
        tidb_codec::codec::decode_range(value.get_bytes(), idx_cols, idx_column_types, loc);
    // Ignore err explicit to pass errcheck.
    if !remained.is_empty() {
        decoded_vals.push(new_bytes_datum(remained.to_vec()));
    }
    match datums_to_string(&decoded_vals, true) {
        Ok(s) => (s, Ok(())),
        Err(e) => (Vec::new(), Err(e)),
    }
}

/// `z + x * y` the way Go gc compiles it at the sites of `go_fma_sites.tsv` marked fused on
/// arm64, ppc64le, s390x, riscv64, loong64 and not on amd64 (GOAMD64=v1): histogram.go:555
/// (mapping rule `M-FMA`). Rust never contracts by itself, so the unfused form is Go's amd64.
// glue: M-FMA helper
#[inline(always)]
pub(crate) fn madd(z: f64, x: f64, y: f64) -> f64 {
    #[cfg(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    ))]
    {
        x.mul_add(y, z)
    }
    #[cfg(not(any(
        target_arch = "aarch64",
        all(target_arch = "powerpc64", target_endian = "little"),
        target_arch = "s390x",
        target_arch = "riscv64",
        target_arch = "loongarch64"
    )))]
    {
        z + x * y
    }
}

/// Go's `math.Max` (NaN and signed zeros as Go).
// glue: Go math.Max
pub(crate) fn go_max(x: f64, y: f64) -> f64 {
    tidb_base::gostd::math::max(x, y)
}

/// Go's `math.Min`.
// glue: Go math.Min
pub(crate) fn go_min(x: f64, y: f64) -> f64 {
    tidb_base::gostd::math::min(x, y)
}

/// The status of the column / index stats.
pub const AllLoaded: isize = 0;
/// AllEvicted indicates all statistics are evicted
pub const AllEvicted: isize = 1;

/// StatsLoadedStatus indicates the status of statistics
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatsLoadedStatus {
    pub(crate) stats_initialized: bool,
    pub(crate) evicted_status: isize,
}

/// NewStatsFullLoadStatus returns the status that the column/index fully loaded
// go: NewStatsFullLoadStatus L1
pub fn new_stats_full_load_status() -> StatsLoadedStatus {
    StatsLoadedStatus {
        stats_initialized: true,
        evicted_status: AllLoaded,
    }
}

/// NewStatsAllEvictedStatus returns the status that only loads count/nullCount/NDV and doesn't load CMSketch/TopN/Histogram.
/// When we load table stats, column stats is in AllEvicted status by default. CMSketch/TopN/Histogram of column is only
/// loaded when we really need column stats.
// go: NewStatsAllEvictedStatus L1
pub fn new_stats_all_evicted_status() -> StatsLoadedStatus {
    StatsLoadedStatus {
        stats_initialized: true,
        evicted_status: AllEvicted,
    }
}

impl StatsLoadedStatus {
    /// Copy copies the status
    // go: StatsLoadedStatus.Copy L1
    pub fn copy(&self) -> StatsLoadedStatus {
        StatsLoadedStatus {
            stats_initialized: self.stats_initialized,
            evicted_status: self.evicted_status,
        }
    }

    /// IsStatsInitialized indicates whether the column/index's statistics was loaded from storage before.
    /// Note that `IsStatsInitialized` only can be set in initializing
    // go: StatsLoadedStatus.IsStatsInitialized L1
    pub fn is_stats_initialized(&self) -> bool {
        self.stats_initialized
    }

    /// IsLoadNeeded indicates whether it needs load statistics during LoadNeededHistograms or sync stats
    /// If the column/index was loaded and any statistics of it is evicting, it also needs re-load statistics.
    // go: StatsLoadedStatus.IsLoadNeeded L1
    pub fn is_load_needed(&self) -> bool {
        if self.stats_initialized {
            return self.evicted_status > AllLoaded;
        }
        // If statsInitialized is false, it means there is no stats for the column/index in the storage.
        // Hence, we don't need to trigger the task of loading the column/index stats.
        false
    }

    /// IsEssentialStatsLoaded indicates whether the essential statistics is loaded.
    /// If the column/index was loaded, and at least histogram and topN still exists, the necessary statistics is still loaded.
    // go: StatsLoadedStatus.IsEssentialStatsLoaded L1
    pub fn is_essential_stats_loaded(&self) -> bool {
        self.stats_initialized && (self.evicted_status < AllEvicted)
    }

    /// IsAllEvicted indicates whether all the stats got evicted or not.
    // go: StatsLoadedStatus.IsAllEvicted L1
    pub fn is_all_evicted(&self) -> bool {
        self.stats_initialized && self.evicted_status >= AllEvicted
    }

    /// IsFullLoad indicates whether the stats are full loaded
    // go: StatsLoadedStatus.IsFullLoad L1
    pub fn is_full_load(&self) -> bool {
        self.stats_initialized && self.evicted_status == AllLoaded
    }

    /// StatusToString gets the string info of StatsLoadedStatus
    // go: pkg/statistics/column.go StatsLoadedStatus.StatusToString L1
    pub fn status_to_string(&self) -> &'static str {
        if !self.stats_initialized {
            return "unInitialized";
        }
        match self.evicted_status {
            AllLoaded => "allLoaded",
            AllEvicted => "allEvicted",
            _ => "unknown",
        }
    }
}

/// Version0 is the state that no statistics is actually collected, only the meta info.(the total count and the average col size)
pub const Version0: i64 = 0;
/// Version1 maintains the statistics in the following way.
/// Column stats: CM Sketch is built in TiKV using full data. Histogram is built from samples. TopN is extracted from CM Sketch.
/// TopN + CM Sketch represent all data. Histogram also represents all data.
/// Index stats: CM Sketch and Histogram is built in TiKV using full data. TopN is extracted from histogram. Then values covered by TopN is removed from CM Sketch.
/// TopN + CM Sketch represent all data. Histogram also represents all data.
/// Int PK column stats is always Version1 because it only has histogram built from full data.
/// Fast analyze is always Version1 currently.
pub const Version1: i64 = 1;
/// Version2 maintains the statistics in the following way.
/// Column stats: CM Sketch is not used. TopN and Histogram are built from samples. TopN + Histogram represent all data.
/// Index stats: CM SKetch is not used. TopN and Histograms are built from samples.
/// Then values covered by TopN is removed from Histogram. TopN + Histogram represent all data.
/// Both Column and Index's NDVs are collected by full scan.
pub const Version2: i64 = 2;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_histogram_reads() {
        let hg = new_histogram(
            1,
            0,
            0,
            0,
            Arc::new(tidb_types::field_type::new_field_type(
                tidb_base::mysql::TypeLonglong,
            )),
            0,
            0,
        );
        assert_eq!(hg.len(), 0);
        assert_eq!(hg.total_row_count(), 0.0);
        assert_eq!(hg.less_row_count(&new_int_datum(1)), 0.0);
        assert_eq!(hg.memory_usage(), 0);
        assert_eq!(hg.locate_bucket(&new_int_datum(1)), (true, 0, false, false));
    }
}
