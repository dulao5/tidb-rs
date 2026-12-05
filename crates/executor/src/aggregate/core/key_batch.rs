//! The group keys of one chunk in one contiguous buffer (spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.3 step 1): [`KeyBatch`], the key buffer of the flat
//! table.
//!
//! The bytes are those of `codec::hash_group_key` (Go's `codec.HashGroupKey`) row by row; only
//! where they are kept differs (one buffer and the end offsets instead of one `Vec` per row).
//! This is a deliberate second translation of `GetGroupKey` and `HashGroupKey` (marked
//! `go-dup`); the randomized test of spec §6.1 C3 (`core/tests.rs`) pins it to the first one.

// Go identifiers of the eval types and flags (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time::Location;
use tidb_base::mysql;
use tidb_chunk::Column;
use tidb_chunk::chunk::Chunk;
use tidb_codec::codec::{
    NilFlag, compactBytesFlag, convert_by_collation, decimalFlag, durationFlag, encode_mysql_time,
    floatFlag, jsonFlag, uintFlag, varintFlag,
};
use tidb_codec::{encode_compact_bytes, encode_decimal, encode_float, encode_int, encode_varint};
use tidb_expression::ExprRef;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::eval::rt::empty_column;
use tidb_expression::expression::{EvalState, eval_expr};
use tidb_parser::types::{
    ETDatetime, ETDecimal, ETDuration, ETInt, ETJson, ETReal, ETString, ETTimestamp,
    ETVectorFloat32, FieldType,
};
use tidb_sessionctx::errctx::Context as ErrCtx;

use super::KeyBuffer;

/// The encoding of one group-by column for every row of a chunk.
#[derive(Default)]
struct ColumnKeys {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    /// The row whose whole key Go's `HashGroupKey` replaced by an empty slice (an
    /// `EncodeMySQLTime` error returns a nil `buf[i]`): its earlier columns are dropped too.
    reset: Option<usize>,
    /// Scratch for one time value.
    tmp: Vec<u8>,
}

impl ColumnKeys {
    // glue: N6 step 2 (key batch)
    fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
        self.reset = None;
    }

    // glue: N6 step 2 (key batch: closes the current row)
    #[inline(always)]
    fn end_row(&mut self) -> Result<(), Error> {
        self.ends.push(to_u32(self.bytes.len())?);
        Ok(())
    }

    // glue: N6 step 2 (key batch: the rows after an error keep what they had, nothing of this column)
    fn pad(&mut self, n: usize) -> Result<(), Error> {
        let end = to_u32(self.bytes.len())?;
        self.ends.resize(n.max(self.ends.len()), end);
        Ok(())
    }

    // glue: N6 step 2 (key batch)
    #[inline(always)]
    fn piece(&self, i: usize) -> &[u8] {
        let start = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.bytes[start..self.ends[i] as usize]
    }
}

// glue: N6 step 2 (u32 offsets of a key batch)
#[inline(always)]
fn to_u32(n: usize) -> Result<u32, Error> {
    u32::try_from(n)
        .map_err(|_| Error::plain("internal error: the group keys of a chunk exceed 4 GiB"))
}

/// The group keys of one chunk: row `i` is `bytes[ends[i-1]..ends[i]]`. Reused across chunks.
#[derive(Default)]
pub(crate) struct KeyBatch {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    /// Per-column scratch for keys of several columns.
    cols: Vec<ColumnKeys>,
}

/// `HashGroupKey` of one column into `out`, row by row in one buffer. On an error the rows
/// before keep their bytes, the failing row keeps what Go's `buf[i]` held (or is reset), and
/// the rows after get nothing of this column, as Go leaves them.
// go-dup: N6 step 2 writes the keys into one contiguous buffer (spec §4.3 step 1); the bytes are pinned to codec::hash_group_key by core/tests.rs (C3)
// go: pkg/util/codec/codec.go HashGroupKey L2 (appends each row to one buffer with end offsets; encodeSignedInt / encodeBytes inlined with comparable=false; a time error resets the row through ColumnKeys.reset)
fn hash_group_key_batch(
    loc: &Arc<Location>,
    n: usize,
    col: &Column,
    out: &mut ColumnKeys,
    ft: &FieldType,
) -> Result<(), Error> {
    out.clear();
    let res = hash_group_key_rows(loc, n, col, out, ft);
    if res.is_err() {
        out.pad(n)?;
    }
    res
}

// go-part: HashGroupKey
fn hash_group_key_rows(
    loc: &Arc<Location>,
    n: usize,
    col: &Column,
    out: &mut ColumnKeys,
    ft: &FieldType,
) -> Result<(), Error> {
    let et = ft.eval_type();
    match et {
        ETInt => {
            let i64s = col.int64s();
            for (i, v) in i64s.iter().enumerate().take(n) {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    out.bytes.push(varintFlag);
                    encode_varint(&mut out.bytes, v.get());
                }
                out.end_row()?;
            }
        }
        ETReal => {
            let f64s = col.float64s();
            for (i, v) in f64s.iter().enumerate().take(n) {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    out.bytes.push(floatFlag);
                    encode_float(&mut out.bytes, v.get());
                }
                out.end_row()?;
            }
        }
        ETDecimal => {
            for i in 0..n {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    out.bytes.push(decimalFlag);
                    encode_decimal(
                        &mut out.bytes,
                        &col.get_decimal(i),
                        ft.get_flen(),
                        ft.get_decimal(),
                    )?;
                }
                out.end_row()?;
            }
        }
        ETDatetime | ETTimestamp => {
            for i in 0..n {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    let mut tmp = std::mem::take(&mut out.tmp);
                    tmp.clear();
                    tmp.push(uintFlag);
                    let r =
                        encode_mysql_time(loc, col.get_time(i), mysql::TypeUnspecified, &mut tmp);
                    if r.is_ok() {
                        out.bytes.extend_from_slice(&tmp);
                    } else {
                        // Go's EncodeMySQLTime returns a nil slice: the whole row is empty.
                        out.reset = Some(i);
                    }
                    out.tmp = tmp;
                    r?;
                }
                out.end_row()?;
            }
        }
        ETDuration => {
            let ds = col.go_durations();
            for (i, d) in ds.iter().enumerate().take(n) {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    out.bytes.push(durationFlag);
                    encode_int(&mut out.bytes, d.get());
                }
                out.end_row()?;
            }
        }
        ETJson => {
            for i in 0..n {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    out.bytes.push(jsonFlag);
                    out.bytes = col.get_json(i).hash_value(std::mem::take(&mut out.bytes));
                }
                out.end_row()?;
            }
        }
        ETString => {
            for i in 0..n {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    let key = convert_by_collation(col.get_bytes(i), ft);
                    out.bytes.push(compactBytesFlag);
                    encode_compact_bytes(&mut out.bytes, &key);
                }
                out.end_row()?;
            }
        }
        ETVectorFloat32 => {
            for i in 0..n {
                if col.is_null(i) {
                    out.bytes.push(NilFlag);
                } else {
                    out.bytes = col
                        .get_vector_float32(i)
                        .serialize_to(std::mem::take(&mut out.bytes));
                }
                out.end_row()?;
            }
        }
        _ => {
            return Err(errors::errorf(
                "unsupported type %s during evaluation",
                &[Arg::Stringer(
                    et.to_string().as_bytes().to_vec(),
                    "types.EvalType",
                )],
            ));
        }
    }
    Ok(())
}

impl KeyBuffer for KeyBatch {
    /// `GetGroupKey` into the batch: each group-by item is evaluated once (as L1), encoded
    /// column by column, then the columns are joined row by row.
    // go-dup: N6 step 2 encodes into a KeyBatch instead of one Vec per row (spec §4.3 step 1); same evaluation and error handling as agg_util::get_group_key
    // go: pkg/executor/aggregate/agg_util.go GetGroupKey L2 (KeyBatch output; per-column buffers joined row by row)
    fn encode(
        &mut self,
        eval_ctx: &dyn EvalContext,
        err_ctx: &ErrCtx,
        loc: &Arc<Location>,
        vec_enabled: bool,
        st: &EvalState,
        rpn: &mut RpnState,
        input: &Chunk,
        group_by_items: &[ExprRef],
    ) -> Result<(), Error> {
        let num_rows = input.num_rows();
        self.bytes.clear();
        self.ends.clear();
        let k = group_by_items.len();
        if self.cols.len() < k {
            self.cols.resize_with(k, ColumnKeys::default);
        }

        for (c, item) in group_by_items.iter().enumerate() {
            let mut tp = item.get_type(eval_ctx).into_owned();
            let mut buf = empty_column();

            // In strict sql mode like 'STRICT_TRANS_TABLES', cannot insert an invalid enum
            // value like 0. While in sql mode like '', can insert an invalid enum value like
            // 0, then the enum value 0 will have the enum name '', which may conflict with
            // user defined enum ''. Use enum value as groupKey instead of enum name.
            if tp.get_type() == mysql::TypeEnum {
                tp.add_flag(mysql::EnumSetAsIntFlag);
            }

            eval_expr(
                eval_ctx,
                st,
                rpn,
                vec_enabled,
                item,
                tp.eval_type(),
                input,
                &mut buf,
            )?;

            // Avoid error during the execution of `EncodeDecimal`.
            if tp.get_type() == mysql::TypeNewDecimal {
                tp.set_flen(0);
            }

            if let Err(err) = hash_group_key_batch(loc, num_rows, &buf, &mut self.cols[c], &tp) {
                err_ctx.handle_error(err)?;
            }
        }

        match k {
            0 => self.ends.resize(num_rows, 0),
            1 => {
                let c = &mut self.cols[0];
                std::mem::swap(&mut self.bytes, &mut c.bytes);
                std::mem::swap(&mut self.ends, &mut c.ends);
            }
            _ => {
                let total: usize = self.cols[..k].iter().map(|c| c.bytes.len()).sum();
                self.bytes.reserve(total);
                for i in 0..num_rows {
                    let start = self.bytes.len();
                    for c in &self.cols[..k] {
                        if c.reset == Some(i) {
                            self.bytes.truncate(start);
                        }
                        self.bytes.extend_from_slice(c.piece(i));
                    }
                    self.ends.push(to_u32(self.bytes.len())?);
                }
            }
        }
        Ok(())
    }

    // glue: N6 step 2 (key batch)
    #[inline(always)]
    fn num_keys(&self) -> usize {
        self.ends.len()
    }

    // glue: N6 step 2 (key batch)
    #[inline(always)]
    fn key(&self, i: usize) -> &[u8] {
        let start = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.bytes[start..self.ends[i] as usize]
    }

    // glue: N6 step 2 (key batch: what the buffer holds, in place of getGroupKeyMemUsage)
    fn go_mem_usage(&self) -> i64 {
        (self.bytes.capacity() + self.ends.capacity() * 4) as i64
    }
}
