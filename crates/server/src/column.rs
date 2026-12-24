//! go-file: pkg/server/internal/column/column.go
//!
//! Column definitions (`ColumnDefinition41`) and the text / binary row encodings of a result
//! set.

#![allow(non_upper_case_globals)]

use std::sync::{Arc, LazyLock};

use arc_swap::ArcSwap;
use tidb_base::Error;
use tidb_base::dbterror::ClassServer;
use tidb_base::errno;
use tidb_base::gofmt::Arg;
use tidb_base::mysql::*;
use tidb_chunk::row::Row;
use tidb_parser::gocharset::CharsetUTF8MB4;
use tidb_types::field_type::UnspecifiedLength;

pub use crate::convert::convert_column_info;
use crate::dump;
pub use crate::result_encoder::ResultEncoder;
use crate::util::append_format_float;

const MAX_COLUMN_NAME_SIZE: usize = 256;

/// `server/err.ErrInvalidType`.
pub static ErrInvalidType: LazyLock<Error> =
    LazyLock::new(|| ClassServer.new_std(errno::ErrInvalidType));

/// Info contains information of a column
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Info {
    /// `DefaultValue any`, as Go prints it with `%v` (`None`: nil). Only `COM_FIELD_LIST`
    /// sends it; [`convert_column_info`] cannot fill it (the Rust `ResultField` has the
    /// column's type, not its `ColumnInfo`), see spec D03.1 §4.
    pub default_value: Option<String>,
    pub schema: String,
    pub table: String,
    pub org_table: String,
    pub name: String,
    /// Optional raw (possibly non-UTF-8) column header bytes (`#582`). When `Some`, `dump_inner`
    /// truncates these bytes to `MAX_COLUMN_NAME_SIZE` (256) and passes them directly to
    /// `ResultEncoder::encode_meta`.
    pub raw_name: Option<Vec<u8>>,
    pub org_name: String,
    pub column_length: u32,
    pub charset: u16,
    pub flag: u16,
    pub decimal: u8,
    pub tp: u8,
}

impl Info {
    /// Dump dumps Info to bytes.
    // go: Info.Dump L1
    pub fn dump(&self, buffer: &mut Vec<u8>, d: Option<&mut ResultEncoder>) {
        self.dump_inner(buffer, d, false)
    }

    /// DumpWithDefault dumps Info to bytes, including column defaults. This is used for ComFieldList responses.
    // go: Info.DumpWithDefault L1
    pub fn dump_with_default(&self, buffer: &mut Vec<u8>, d: Option<&mut ResultEncoder>) {
        self.dump_inner(buffer, d, true)
    }

    // go: Info.dump L1
    fn dump_inner(&self, buffer: &mut Vec<u8>, d: Option<&mut ResultEncoder>, with_default: bool) {
        let mut own;
        let d = match d {
            Some(d) => d,
            None => {
                own = ResultEncoder::new(CharsetUTF8MB4);
                &mut own
            }
        };
        let mut name_dump = self.raw_name.as_deref().unwrap_or(self.name.as_bytes());
        let mut orgname_dump = self.org_name.as_bytes();
        if name_dump.len() > MAX_COLUMN_NAME_SIZE {
            name_dump = &name_dump[0..MAX_COLUMN_NAME_SIZE];
        }
        if orgname_dump.len() > MAX_COLUMN_NAME_SIZE {
            orgname_dump = &orgname_dump[0..MAX_COLUMN_NAME_SIZE];
        }
        dump::length_encoded_string(buffer, b"def");
        dump::length_encoded_string(buffer, &d.encode_meta(self.schema.as_bytes()));
        dump::length_encoded_string(buffer, &d.encode_meta(self.table.as_bytes()));
        dump::length_encoded_string(buffer, &d.encode_meta(self.org_table.as_bytes()));
        dump::length_encoded_string(buffer, &d.encode_meta(name_dump));
        dump::length_encoded_string(buffer, &d.encode_meta(orgname_dump));

        buffer.push(0x0c);
        dump::uint16(buffer, d.column_type_info_charset_id(self));
        dump::uint32(buffer, self.dump_length());
        buffer.push(dump_type(self.tp));
        dump::uint16(buffer, dump_flag(self.tp, self.flag));
        buffer.push(self.decimal);
        buffer.extend_from_slice(&[0, 0]);

        if with_default {
            match self.default_value.as_deref() {
                Some("CURRENT_TIMESTAMP") | Some("CURRENT_DATE") | None => buffer.push(251), // NULL
                Some(v) => dump::length_encoded_string(buffer, v.as_bytes()),
            }
        }
    }

    // go: Info.dumpCharset L1
    pub(crate) fn dump_charset(&self) -> u16 {
        match self.tp {
            // When passing Vector column to the SQL Client, pretend to be a non-binary String.
            TypeTiDBVectorFloat32 => DefaultCollationID as u16,
            _ => self.charset,
        }
    }

    // go: Info.dumpLength L1
    fn dump_length(&self) -> u32 {
        match self.tp {
            // When passing Vector column to the SQL Client, pretend to be a non-binary String.
            // Thus, we use maximum string length here.
            // As a downside, there is no way to get the max dimension of the
            // vector through binary protocol.
            TypeTiDBVectorFloat32 => MaxLongBlobWidth as u32,
            _ => self.column_length,
        }
    }
}

/// DumpFlag dumps flag of a column.
// go: DumpFlag L1
pub fn dump_flag(tp: u8, flag: u16) -> u16 {
    match tp {
        TypeSet => flag | SetFlag as u16,
        TypeEnum => flag | EnumFlag as u16,
        // When passing Vector column to the SQL Client, pretend to be a non-binary String.
        TypeTiDBVectorFloat32 => flag & !(BinaryFlag as u16),
        _ => flag,
    }
}

// go: dumpType L1
fn dump_type(tp: u8) -> u8 {
    match tp {
        TypeSet | TypeEnum => TypeString,
        // When passing Vector column to the SQL Client, pretend to be a non-binary String.
        TypeTiDBVectorFloat32 => TypeLongBlob,
        TypeTinyBlob | TypeMediumBlob | TypeLongBlob => TypeBlob,
        _ => tp,
    }
}

/// Formats a signed 64-bit integer in base 10 into `buf`, returning the formatted byte slice.
// glue: zero-alloc decimal formatter for dump_text_row and materialized row writers
pub fn format_i64_ascii(buf: &mut [u8; 24], val: i64) -> &[u8] {
    let neg = val < 0;
    let abs = val.unsigned_abs();
    let len = format_u64_ascii_tail(buf, abs);
    if neg {
        let start = buf.len() - len - 1;
        buf[start] = b'-';
        &buf[start..]
    } else {
        &buf[buf.len() - len..]
    }
}

/// Formats an unsigned 64-bit integer in base 10 into `buf`, returning the formatted byte slice.
// glue: zero-alloc unsigned decimal formatter for dump_text_row and materialized row writers
pub fn format_u64_ascii(buf: &mut [u8; 24], val: u64) -> &[u8] {
    let len = format_u64_ascii_tail(buf, val);
    &buf[buf.len() - len..]
}

// glue: writes unsigned decimal digits at tail of scratch array and returns byte length
fn format_u64_ascii_tail(buf: &mut [u8; 24], mut val: u64) -> usize {
    let mut pos = buf.len();
    loop {
        pos -= 1;
        buf[pos] = b'0' + (val % 10) as u8;
        val /= 10;
        if val == 0 {
            break;
        }
    }
    buf.len() - pos
}

/// DumpTextRow dumps a row to bytes.
// go: DumpTextRow L1
pub fn dump_text_row(
    buffer: &mut Vec<u8>,
    columns: &[Info],
    row: &Row<'_>,
    d: Option<&mut ResultEncoder>,
) -> Result<(), Error> {
    let mut own;
    let d = match d {
        Some(d) => d,
        None => {
            own = ResultEncoder::new(CharsetUTF8MB4);
            &mut own
        }
    };
    let mut tmp: Vec<u8> = Vec::new();
    let mut int_buf = [0u8; 24];
    for (i, col) in columns.iter().enumerate() {
        if row.is_null(i) {
            buffer.push(0xfb);
            continue;
        }
        match col.tp {
            TypeTiny | TypeShort | TypeInt24 | TypeLong => {
                dump::length_encoded_string(
                    buffer,
                    format_i64_ascii(&mut int_buf, row.get_int64(i)),
                );
            }
            TypeYear => {
                let year = row.get_int64(i);
                if year == 0 {
                    dump::length_encoded_string(buffer, b"0000");
                } else {
                    dump::length_encoded_string(buffer, format_i64_ascii(&mut int_buf, year));
                }
            }
            TypeLonglong => {
                if has_unsigned_flag(columns[i].flag as usize) {
                    dump::length_encoded_string(
                        buffer,
                        format_u64_ascii(&mut int_buf, row.get_uint64(i)),
                    );
                } else {
                    dump::length_encoded_string(
                        buffer,
                        format_i64_ascii(&mut int_buf, row.get_int64(i)),
                    );
                }
            }
            TypeFloat => {
                let mut prec = -1;
                if columns[i].decimal > 0
                    && isize::from(col.decimal) != NotFixedDec
                    && col.table.is_empty()
                {
                    prec = isize::from(col.decimal);
                }
                tmp.clear();
                append_format_float(&mut tmp, f64::from(row.get_float32(i)), prec, 32);
                dump::length_encoded_string(buffer, &tmp);
            }
            TypeDouble => {
                let mut prec = UnspecifiedLength;
                if col.decimal > 0
                    && isize::from(col.decimal) != NotFixedDec
                    && col.table.is_empty()
                {
                    prec = isize::from(col.decimal);
                }
                tmp.clear();
                append_format_float(&mut tmp, row.get_float64(i), prec, 64);
                dump::length_encoded_string(buffer, &tmp);
            }
            TypeNewDecimal => {
                dump::length_encoded_string(buffer, row.get_my_decimal(i).string().as_bytes());
            }
            TypeString | TypeVarString | TypeVarchar | TypeBit | TypeTinyBlob | TypeMediumBlob
            | TypeLongBlob | TypeBlob => {
                d.update_data_encoding(col.charset);
                dump::length_encoded_string(buffer, &d.encode_data(row.get_bytes(i)));
            }
            TypeDate | TypeDatetime | TypeTimestamp => {
                dump::length_encoded_string(buffer, &row.get_time(i).string());
            }
            TypeDuration => {
                let dur = row.get_duration(i, isize::from(col.decimal));
                dump::length_encoded_string(buffer, &dur.string());
            }
            TypeEnum => {
                d.update_data_encoding(col.charset);
                dump::length_encoded_string(buffer, &d.encode_data(&row.get_enum(i).string()));
            }
            TypeSet => {
                d.update_data_encoding(col.charset);
                dump::length_encoded_string(buffer, &d.encode_data(&row.get_set(i).string()));
            }
            TypeJSON => {
                // The collation of JSON type is always binary.
                // To compatible with MySQL, here we treat it as utf-8.
                d.update_data_encoding(DefaultCollationID as u16);
                dump::length_encoded_string(buffer, &d.encode_data(&row.get_json(i).string()));
            }
            TypeTiDBVectorFloat32 => {
                d.update_data_encoding(DefaultCollationID as u16);
                dump::length_encoded_string(
                    buffer,
                    &d.encode_data(row.get_vector_float32(i).string().as_bytes()),
                );
            }
            _ => {
                return Err(ErrInvalidType
                    .gen_with_stack("invalid type %v", vec![Arg::from(i64::from(columns[i].tp))]));
            }
        }
    }
    Ok(())
}

/// DumpBinaryRow dumps a row to bytes.
// go: DumpBinaryRow L1
pub fn dump_binary_row(
    buffer: &mut Vec<u8>,
    columns: &[Info],
    row: &Row<'_>,
    d: Option<&mut ResultEncoder>,
) -> Result<(), Error> {
    let mut own;
    let d = match d {
        Some(d) => d,
        None => {
            own = ResultEncoder::new(CharsetUTF8MB4);
            &mut own
        }
    };
    buffer.push(OKHeader);
    let null_bitmap_off = buffer.len();
    let num_bytes4_null = (columns.len() + 7 + 2) / 8;
    buffer.resize(buffer.len() + num_bytes4_null, 0);
    for (i, col) in columns.iter().enumerate() {
        if row.is_null(i) {
            let byte_pos = (i + 2) / 8;
            let bit_pos = ((i + 2) % 8) as u8;
            buffer[null_bitmap_off + byte_pos] |= 1 << bit_pos;
            continue;
        }
        match col.tp {
            TypeTiny => buffer.push(row.get_int64(i) as u8),
            TypeShort | TypeYear => dump::uint16(buffer, row.get_int64(i) as u16),
            TypeInt24 | TypeLong => dump::uint32(buffer, row.get_int64(i) as u32),
            TypeLonglong => dump::uint64(buffer, row.get_uint64(i)),
            TypeFloat => dump::uint32(buffer, row.get_float32(i).to_bits()),
            TypeDouble => dump::uint64(buffer, row.get_float64(i).to_bits()),
            TypeNewDecimal => {
                dump::length_encoded_string(buffer, row.get_my_decimal(i).string().as_bytes());
            }
            TypeString | TypeVarString | TypeVarchar | TypeBit | TypeTinyBlob | TypeMediumBlob
            | TypeLongBlob | TypeBlob => {
                d.update_data_encoding(col.charset);
                dump::length_encoded_string(buffer, &d.encode_data(row.get_bytes(i)));
            }
            TypeDate | TypeDatetime | TypeTimestamp => {
                dump::binary_date_time(buffer, row.get_time(i));
            }
            TypeDuration => {
                buffer.extend_from_slice(&dump::binary_time(row.get_duration(i, 0).duration));
            }
            TypeEnum => {
                d.update_data_encoding(col.charset);
                dump::length_encoded_string(buffer, &d.encode_data(&row.get_enum(i).string()));
            }
            TypeSet => {
                d.update_data_encoding(col.charset);
                dump::length_encoded_string(buffer, &d.encode_data(&row.get_set(i).string()));
            }
            TypeJSON => {
                // The collation of JSON type is always binary.
                // To compatible with MySQL, here we treat it as utf-8.
                d.update_data_encoding(DefaultCollationID as u16);
                dump::length_encoded_string(buffer, &d.encode_data(&row.get_json(i).string()));
            }
            TypeTiDBVectorFloat32 => {
                d.update_data_encoding(DefaultCollationID as u16);
                dump::length_encoded_string(
                    buffer,
                    &d.encode_data(row.get_vector_float32(i).string().as_bytes()),
                );
            }
            _ => {
                return Err(ErrInvalidType
                    .gen_with_stack("invalid type %v", vec![Arg::from(i64::from(col.tp))]));
            }
        }
    }
    Ok(())
}

/// Maximum number of distinct `@@character_set_results` wire encodings cached per
/// [`CachedColumnMeta`] (bounds per-plan memory on wide tables to a single primary charset; any
/// additional rare charsets are serialized on the fly without evicting the cached entry).
pub const MAX_CACHED_WIRE_CHARSETS: usize = 1;

/// Pre-serialized MySQL column-count + `ColumnDefinition41` wire packets for a single
/// `@@character_set_results` value (`rs-native-opt`, #658).
#[derive(Debug)]
pub struct CachedColumnWire {
    /// Exact `@@character_set_results` name (`""` for NULL, `"binary"`, `"utf8mb4"`, `"gbk"`, ...).
    pub charset_name: String,
    /// Concatenated framed MySQL packets (`[col_count][col_0]...[col_{N-1}]`) with 4-byte headers
    /// pre-populated for starting sequence number `1` (`seq = 1, 2, ..., (N+1) mod 256`).
    pub framed_bytes: Box<[u8]>,
    /// Byte offset of each packet's 4-byte header inside `framed_bytes` (`len == columns.len() + 1`).
    pub packet_offsets: Box<[u32]>,
}

impl CachedColumnWire {
    /// Builds pre-framed column-count + `ColumnDefinition41` wire bytes using the exact same
    /// [`Info::dump`] encoding as [`crate::conn::ClientConn::write_column_info`].
    ///
    /// Returns `None` if any individual packet payload reaches `MaxPayloadLen` (`0xffffff`) or
    /// the combined buffer exceeds `u32::MAX`, falling back to the uncached packet loop.
    // glue: pre-serialize column-count + ColumnDefinition41 wire packets (#658)
    pub fn build(columns: &[Info], mut encoder: Option<&mut ResultEncoder>) -> Option<Self> {
        let charset_name = encoder
            .as_deref()
            .map_or(CharsetUTF8MB4, ResultEncoder::charset_name)
            .to_owned();
        let max_payload = MaxPayloadLen as usize;
        let mut buf = Vec::with_capacity(16 + columns.len().saturating_mul(64));
        let mut offsets = Vec::with_capacity(columns.len() + 1);

        // Packet 0: length-encoded column count, sequence = 1.
        offsets.push(0u32);
        buf.extend_from_slice(&[0u8; 4]);
        dump::length_encoded_int(&mut buf, columns.len() as u64);
        let count_len = buf.len() - 4;
        if count_len >= max_payload {
            return None;
        }
        buf[0] = (count_len & 0xff) as u8;
        buf[1] = ((count_len >> 8) & 0xff) as u8;
        buf[2] = ((count_len >> 16) & 0xff) as u8;
        buf[3] = 1u8;

        // Packets 1..=N: one ColumnDefinition41 packet per column.
        for (idx, col) in columns.iter().enumerate() {
            let off = buf.len();
            let off_u32 = u32::try_from(off).ok()?;
            offsets.push(off_u32);
            buf.extend_from_slice(&[0u8; 4]);
            col.dump(&mut buf, encoder.as_deref_mut());
            let payload_len = buf.len() - (off + 4);
            if payload_len >= max_payload {
                return None;
            }
            buf[off] = (payload_len & 0xff) as u8;
            buf[off + 1] = ((payload_len >> 8) & 0xff) as u8;
            buf[off + 2] = ((payload_len >> 16) & 0xff) as u8;
            buf[off + 3] = 1u8.wrapping_add((idx + 1) as u8);
        }

        Some(Self {
            charset_name,
            framed_bytes: buf.into_boxed_slice(),
            packet_offsets: offsets.into_boxed_slice(),
        })
    }
}

/// Shared immutable protocol column definitions + lock-free per-charset wire-packet cache
/// stored inside a `PlanCacheValue`'s [`tidb_sessionctx::stmtctx::PlanCacheColSlot`]
/// (`rs-native-opt`, #658).
#[derive(Debug)]
pub struct CachedColumnMeta {
    /// Exact `current_db` used when `columns` was derived from `ResultField`s.
    pub default_db: String,
    /// `true` iff any output column name had an empty `db_name` with a non-empty `tbl_name`
    /// (requiring `default_db == current_db` on cache hits).
    pub depends_on_default_db: bool,
    /// Shared immutable protocol column definitions (`ResultSet::columns` & row encoders).
    pub columns: Arc<Vec<Info>>,
    /// Wait-free per-`@@character_set_results` wire cache (capped at `MAX_CACHED_WIRE_CHARSETS`).
    wire_cache: ArcSwap<Vec<Arc<CachedColumnWire>>>,
}

impl CachedColumnMeta {
    /// Constructs a new [`CachedColumnMeta`] from converted protocol column infos.
    // glue: constructor for per-PlanCacheValue CachedColumnMeta (#658)
    pub fn new(default_db: String, depends_on_default_db: bool, columns: Arc<Vec<Info>>) -> Self {
        Self {
            default_db,
            depends_on_default_db,
            columns,
            wire_cache: ArcSwap::from_pointee(Vec::new()),
        }
    }

    /// Returns `true` iff this cached metadata is valid for a session with `current_db`.
    // glue: explicit default_db invalidation check for CachedColumnMeta
    #[inline]
    pub fn matches_default_db(&self, current_db: &str) -> bool {
        !self.depends_on_default_db || self.default_db == current_db
    }

    /// Returns the number of charset wire buffers currently cached.
    #[doc(hidden)]
    // glue: wire cache slot-count introspection for tests (#658)
    pub fn cached_wire_count(&self) -> usize {
        self.wire_cache.load().len()
    }

    /// Returns the approximate heap bytes currently held by this [`CachedColumnMeta`] and all
    /// populated [`CachedColumnWire`] entries (for plan-cache memory-accounting verification).
    #[doc(hidden)]
    // glue: memory usage introspection for CachedColumnMeta (#658)
    pub fn actual_memory_usage(&self) -> i64 {
        let mut bytes = std::mem::size_of::<Self>() as i64 + 16 + self.default_db.capacity() as i64;
        bytes += std::mem::size_of::<Vec<Info>>() as i64
            + 16
            + (self.columns.capacity() * std::mem::size_of::<Info>()) as i64;
        for col in self.columns.iter() {
            bytes += (col.schema.capacity()
                + col.table.capacity()
                + col.org_table.capacity()
                + col.name.capacity()
                + col.org_name.capacity()
                + col.raw_name.as_ref().map_or(0, Vec::capacity)
                + col.default_value.as_ref().map_or(0, String::capacity))
                as i64;
        }
        let wires = self.wire_cache.load();
        bytes += 16 + (wires.capacity() * std::mem::size_of::<Arc<CachedColumnWire>>()) as i64;
        for w in wires.iter() {
            bytes += std::mem::size_of::<CachedColumnWire>() as i64
                + 16
                + w.charset_name.capacity() as i64
                + w.framed_bytes.len() as i64
                + (w.packet_offsets.len() * std::mem::size_of::<u32>()) as i64;
        }
        bytes
    }

    /// Looks up or builds the pre-serialized [`CachedColumnWire`] for `encoder`'s exact
    /// `@@character_set_results` charset.
    ///
    /// At most [`MAX_CACHED_WIRE_CHARSETS`] distinct charsets are retained in `wire_cache`; once
    /// the cap is reached, additional charsets are serialized on the fly and returned without
    /// evicting already-cached entries or exceeding the cap under concurrent inserts.
    // glue: lock-free per-charset lookup/insert for CachedColumnWire (#658)
    pub fn get_or_build_wire(
        &self,
        encoder: Option<&mut ResultEncoder>,
    ) -> Option<Arc<CachedColumnWire>> {
        let chs_name = encoder
            .as_deref()
            .map_or(CharsetUTF8MB4, ResultEncoder::charset_name);
        let guard = self.wire_cache.load();
        if let Some(found) = guard.iter().find(|w| w.charset_name == chs_name) {
            return Some(Arc::clone(found));
        }
        let at_cap = guard.len() >= MAX_CACHED_WIRE_CHARSETS;
        drop(guard);
        let built = Arc::new(CachedColumnWire::build(&self.columns, encoder)?);
        if at_cap {
            return Some(built);
        }
        let built_for_rcu = Arc::clone(&built);
        self.wire_cache.rcu(move |old| {
            if old.len() >= MAX_CACHED_WIRE_CHARSETS
                || old
                    .iter()
                    .any(|w| w.charset_name == built_for_rcu.charset_name)
            {
                return Arc::clone(old);
            }
            let mut next = (**old).clone();
            next.push(Arc::clone(&built_for_rcu));
            Arc::new(next)
        });
        Some(built)
    }
}
