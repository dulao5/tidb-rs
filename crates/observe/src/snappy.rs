//! go-dep-file: github.com/golang/snappy@v1.0.0 snappy.go, encode.go, encode_other.go, decode.go, decode_other.go
//!
//! The Snappy block format (not the stream format) as `plancodec.Compress` and its decoder
//! use it: `Encode` and `Decode` of the pure-Go implementation (`encode_other.go`,
//! `decode_other.go`, the build without assembly). Go TiDB on amd64 and arm64 runs the
//! assembly versions (`encode_amd64.s`, `encode_arm64.s`), which the module documents as
//! producing the same bytes; the govec `snappy` records (the module's golden input among
//! them) pin that the output equals Go's on each target.
//!
//! Only the functions TiDB reaches are ported: `Encode`, `MaxEncodedLen` and the block
//! encoder; `Decode`, `decodedLen` and the block decoder. The `Writer` / `Reader` of the
//! stream format are not used by TiDB's plan codec.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use tidb_base::gostd::binary::{put_uvarint, uvarint};

// snappy.go

const tagLiteral: u8 = 0x00;
const tagCopy1: u8 = 0x01;
const tagCopy2: u8 = 0x02;
const tagCopy4: u8 = 0x03;

/// maxBlockSize is the maximum size of the input to encodeBlock. It is not part of the
/// wire format per se, but some parts of the encoder assume that an offset fits into a
/// uint16.
///
/// Also, for the framing format (Writer type instead of Encode function),
/// <https://github.com/google/snappy/blob/master/framing_format.txt> says that "the
/// uncompressed data in a chunk must be no longer than 65536 bytes".
const maxBlockSize: usize = 65536;

// decode.go

/// ErrCorrupt reports that the input is invalid.
pub const ErrCorrupt: &str = "snappy: corrupt input";
/// ErrTooLarge reports that the uncompressed length is too large.
pub const ErrTooLarge: &str = "snappy: decoded block is too large";
const errUnsupportedLiteralLength: &str = "snappy: unsupported literal length";

const decodeErrCodeCorrupt: i32 = 1;
const decodeErrCodeUnsupportedLiteralLength: i32 = 2;

/// decodedLen returns the length of the decoded block and the number of bytes that the
/// length header occupied.
///
/// Go's 32-bit check (`wordSize == 32 && v > 0x7fffffff`) never applies on the 64-bit
/// targets.
// go-dep: github.com/golang/snappy@v1.0.0.decodedLen L1
fn decoded_len(src: &[u8]) -> Result<(usize, usize), &'static str> {
    let (v, n) = uvarint(src);
    if n <= 0 || v > 0xffffffff {
        return Err(ErrCorrupt);
    }
    Ok((v as usize, n as usize))
}

/// Decode returns the decoded form of src.
///
/// Decode handles the Snappy block format, not the Snappy stream format. Go's `dst` (a
/// buffer to reuse) is always nil in TiDB's callers: a new buffer is returned.
// go-dep: github.com/golang/snappy@v1.0.0.Decode L1 (dst is nil)
pub fn decode(src: &[u8]) -> Result<Vec<u8>, &'static str> {
    let (d_len, s) = decoded_len(src)?;
    let mut dst = vec![0u8; d_len];
    match decode_block(&mut dst, &src[s..]) {
        0 => Ok(dst),
        decodeErrCodeUnsupportedLiteralLength => Err(errUnsupportedLiteralLength),
        _ => Err(ErrCorrupt),
    }
}

// decode_other.go

/// decode writes the decoding of src to dst. It assumes that the varint-encoded length of
/// the decompressed bytes has already been read, and that len(dst) equals that length.
///
/// It returns 0 on success or a decodeErrCodeXxx error code on failure.
// go-dep: github.com/golang/snappy@v1.0.0.decode L1
fn decode_block(dst: &mut [u8], src: &[u8]) -> i32 {
    let (mut d, mut s): (usize, usize) = (0, 0);
    while s < src.len() {
        let (length, offset) = match src[s] & 0x03 {
            tagLiteral => {
                let mut x = u32::from(src[s] >> 2);
                match x {
                    0..=59 => s += 1,
                    60 => {
                        s += 2;
                        if s > src.len() {
                            return decodeErrCodeCorrupt;
                        }
                        x = u32::from(src[s - 1]);
                    }
                    61 => {
                        s += 3;
                        if s > src.len() {
                            return decodeErrCodeCorrupt;
                        }
                        x = u32::from(src[s - 2]) | u32::from(src[s - 1]) << 8;
                    }
                    62 => {
                        s += 4;
                        if s > src.len() {
                            return decodeErrCodeCorrupt;
                        }
                        x = u32::from(src[s - 3])
                            | u32::from(src[s - 2]) << 8
                            | u32::from(src[s - 1]) << 16;
                    }
                    _ => {
                        // x == 63
                        s += 5;
                        if s > src.len() {
                            return decodeErrCodeCorrupt;
                        }
                        x = u32::from(src[s - 4])
                            | u32::from(src[s - 3]) << 8
                            | u32::from(src[s - 2]) << 16
                            | u32::from(src[s - 1]) << 24;
                    }
                }
                // Go's `int(x) + 1` is a 64-bit int: never <= 0 on the 64-bit targets.
                let length = x as usize + 1;
                if length > dst.len() - d || length > src.len() - s {
                    return decodeErrCodeCorrupt;
                }
                dst[d..d + length].copy_from_slice(&src[s..s + length]);
                d += length;
                s += length;
                continue;
            }
            tagCopy1 => {
                s += 2;
                if s > src.len() {
                    return decodeErrCodeCorrupt;
                }
                (
                    4 + (usize::from(src[s - 2]) >> 2 & 0x7),
                    ((u32::from(src[s - 2]) & 0xe0) << 3 | u32::from(src[s - 1])) as usize,
                )
            }
            tagCopy2 => {
                s += 3;
                if s > src.len() {
                    return decodeErrCodeCorrupt;
                }
                (
                    1 + (usize::from(src[s - 3]) >> 2),
                    (u32::from(src[s - 2]) | u32::from(src[s - 1]) << 8) as usize,
                )
            }
            tagCopy4 => {
                s += 5;
                if s > src.len() {
                    return decodeErrCodeCorrupt;
                }
                (
                    1 + (usize::from(src[s - 5]) >> 2),
                    (u32::from(src[s - 4])
                        | u32::from(src[s - 3]) << 8
                        | u32::from(src[s - 2]) << 16
                        | u32::from(src[s - 1]) << 24) as usize,
                )
            }
            _ => unreachable!("a two-bit tag"),
        };

        if offset == 0 || d < offset || length > dst.len() - d {
            return decodeErrCodeCorrupt;
        }
        // Copy from an earlier sub-slice of dst to a later sub-slice.
        // If no overlap, use the built-in copy:
        if offset >= length {
            dst.copy_within(d - offset..d - offset + length, d);
            d += length;
            continue;
        }

        // Unlike the built-in copy function, this byte-by-byte copy always runs
        // forwards, even if the slices overlap. Conceptually, this is:
        //
        // d += forwardCopy(dst[d:d+length], dst[d-offset:])
        for i in 0..length {
            dst[d + i] = dst[d - offset + i];
        }
        d += length;
    }
    if d != dst.len() {
        return decodeErrCodeCorrupt;
    }
    0
}

// encode.go

/// Encode returns the encoded form of src.
///
/// Encode handles the Snappy block format, not the Snappy stream format. Go's `dst` (a
/// buffer to reuse) is always nil in TiDB's callers: a new buffer is returned.
// go-dep: github.com/golang/snappy@v1.0.0.Encode L1 (dst is nil)
pub fn encode(src: &[u8]) -> Vec<u8> {
    let n = max_encoded_len(src.len());
    if n < 0 {
        panic!("{ErrTooLarge}");
    }
    let mut dst = vec![0u8; n as usize];

    // The block starts with the varint-encoded length of the decompressed bytes.
    let mut header = Vec::with_capacity(10);
    let mut d = put_uvarint(&mut header, src.len() as u64);
    dst[..d].copy_from_slice(&header);

    let mut src = src;
    while !src.is_empty() {
        let mut p = src;
        src = &[];
        if p.len() > maxBlockSize {
            (p, src) = p.split_at(maxBlockSize);
        }
        if p.len() < minNonLiteralBlockSize {
            d += emit_literal(&mut dst[d..], p);
        } else {
            d += encode_block(&mut dst[d..], p);
        }
    }
    dst.truncate(d);
    dst
}

/// inputMargin is the minimum number of extra input bytes to keep, inside encodeBlock's
/// inner loop. On some architectures, this margin lets us implement a fast path for
/// emitLiteral, where the copy of short (<= 16 byte) literals can be implemented as a
/// single load to and store from a 16-byte register. That literal's actual length can be
/// as short as 1 byte, so this can copy up to 15 bytes too much, but that's OK as
/// subsequent iterations of the encoding loop will fix up the copy overrun, and this
/// inputMargin ensures that we don't overrun the dst and src buffers.
const inputMargin: usize = 16 - 1;

/// minNonLiteralBlockSize is the minimum size of the input to encodeBlock that could be
/// encoded with a copy tag. This is the minimum with respect to the algorithm used by
/// encodeBlock, not a minimum enforced by the file format.
///
/// The encoded output must start with at least a 1 byte literal, as there are no previous
/// bytes to copy. A minimal (1 byte) copy after that, generated from an emitCopy call in
/// encodeBlock's main loop, would require at least another inputMargin bytes, for the
/// reason above: we want any emitLiteral calls inside encodeBlock's main loop to use the
/// fast path if possible, which requires being able to overrun by inputMargin bytes. Thus,
/// minNonLiteralBlockSize equals 1 + 1 + inputMargin.
///
/// The C++ code doesn't use this exact threshold, but it could, as discussed at
/// <https://groups.google.com/d/topic/snappy-compression/oGbhsdIJSJ8/discussion>
/// The difference between Go (2+inputMargin) and C++ (inputMargin) is purely an
/// optimization. It should not affect the encoded form. This is tested by
/// TestSameEncodingAsCppShortCopies.
const minNonLiteralBlockSize: usize = 1 + 1 + inputMargin;

/// MaxEncodedLen returns the maximum length of a snappy block, given its uncompressed
/// length.
///
/// It will return a negative value if srcLen is too large to encode.
// go-dep: github.com/golang/snappy@v1.0.0.MaxEncodedLen L1
pub fn max_encoded_len(src_len: usize) -> i64 {
    let mut n = src_len as u64;
    if n > 0xffffffff {
        return -1;
    }
    // Compressed data can be defined as:
    //    compressed := item* literal*
    //    item       := literal* copy
    //
    // The trailing literal sequence has a space blowup of at most 62/60
    // since a literal of length 60 needs one tag byte + one extra byte
    // for length information.
    //
    // Item blowup is trickier to measure. Suppose the "copy" op copies
    // 4 bytes of data. Because of a special check in the encoding code,
    // we produce a 4-byte copy only if the offset is < 65536. Therefore
    // the copy op takes 3 bytes to encode, and this type of item leads
    // to at most the 62/60 blowup for representing literals.
    //
    // Suppose the "copy" op copies 5 bytes of data. If the offset is big
    // enough, it will take 5 bytes to encode the copy op. Therefore the
    // worst case here is a one-byte literal followed by a five-byte copy.
    // That is, 6 bytes of input turn into 7 bytes of "compressed" data.
    //
    // This last factor dominates the blowup, so the final estimate is:
    n = 32 + n + n / 6;
    if n > 0xffffffff {
        return -1;
    }
    n as i64
}

// encode_other.go

/// load32 reads the little-endian uint32 at `b[i..i+4]`.
// go-dep: github.com/golang/snappy@v1.0.0.load32 L1
fn load32(b: &[u8], i: usize) -> u32 {
    let b = &b[i..i + 4];
    u32::from(b[0]) | u32::from(b[1]) << 8 | u32::from(b[2]) << 16 | u32::from(b[3]) << 24
}

/// load64 reads the little-endian uint64 at `b[i..i+8]`.
// go-dep: github.com/golang/snappy@v1.0.0.load64 L1
fn load64(b: &[u8], i: usize) -> u64 {
    let b = &b[i..i + 8];
    u64::from(b[0])
        | u64::from(b[1]) << 8
        | u64::from(b[2]) << 16
        | u64::from(b[3]) << 24
        | u64::from(b[4]) << 32
        | u64::from(b[5]) << 40
        | u64::from(b[6]) << 48
        | u64::from(b[7]) << 56
}

/// emitLiteral writes a literal chunk and returns the number of bytes written.
///
/// It assumes that:
///
/// ```text
/// dst is long enough to hold the encoded bytes
/// 1 <= len(lit) && len(lit) <= 65536
/// ```
// go-dep: github.com/golang/snappy@v1.0.0.emitLiteral L1
fn emit_literal(dst: &mut [u8], lit: &[u8]) -> usize {
    let n = lit.len() - 1;
    let i = if n < 60 {
        dst[0] = (n as u8) << 2 | tagLiteral;
        1
    } else if n < 1 << 8 {
        dst[0] = 60 << 2 | tagLiteral;
        dst[1] = n as u8;
        2
    } else {
        dst[0] = 61 << 2 | tagLiteral;
        dst[1] = n as u8;
        dst[2] = (n >> 8) as u8;
        3
    };
    // copy(dst[i:], lit)
    let c = lit.len().min(dst.len() - i);
    dst[i..i + c].copy_from_slice(&lit[..c]);
    i + c
}

/// emitCopy writes a copy chunk and returns the number of bytes written.
///
/// It assumes that:
///
/// ```text
/// dst is long enough to hold the encoded bytes
/// 1 <= offset && offset <= 65535
/// 4 <= length && length <= 65535
/// ```
// go-dep: github.com/golang/snappy@v1.0.0.emitCopy L1
fn emit_copy(dst: &mut [u8], offset: usize, mut length: usize) -> usize {
    let mut i = 0;
    // The maximum length for a single tagCopy1 or tagCopy2 op is 64 bytes. The
    // threshold for this loop is a little higher (at 68 = 64 + 4), and the
    // length emitted down below is is a little lower (at 60 = 64 - 4), because
    // it's shorter to encode a length 67 copy as a length 60 tagCopy2 followed
    // by a length 7 tagCopy1 (which encodes as 3+2 bytes) than to encode it as
    // a length 64 tagCopy2 followed by a length 3 tagCopy2 (which encodes as
    // 3+3 bytes). The magic 4 in the 64±4 is because the minimum length for a
    // tagCopy1 op is 4 bytes, which is why a length 3 copy has to be an
    // encodes-as-3-bytes tagCopy2 instead of an encodes-as-2-bytes tagCopy1.
    while length >= 68 {
        // Emit a length 64 copy, encoded as 3 bytes.
        dst[i] = 63 << 2 | tagCopy2;
        dst[i + 1] = offset as u8;
        dst[i + 2] = (offset >> 8) as u8;
        i += 3;
        length -= 64;
    }
    if length > 64 {
        // Emit a length 60 copy, encoded as 3 bytes.
        dst[i] = 59 << 2 | tagCopy2;
        dst[i + 1] = offset as u8;
        dst[i + 2] = (offset >> 8) as u8;
        i += 3;
        length -= 60;
    }
    if length >= 12 || offset >= 2048 {
        // Emit the remaining copy, encoded as 3 bytes.
        dst[i] = ((length - 1) as u8) << 2 | tagCopy2;
        dst[i + 1] = offset as u8;
        dst[i + 2] = (offset >> 8) as u8;
        return i + 3;
    }
    // Emit the remaining copy, encoded as 2 bytes.
    dst[i] = ((offset >> 8) as u8) << 5 | ((length - 4) as u8) << 2 | tagCopy1;
    dst[i + 1] = offset as u8;
    i + 2
}

// go-dep: github.com/golang/snappy@v1.0.0.hash L1
fn hash(u: u32, shift: u32) -> u32 {
    u.wrapping_mul(0x1e35a7bd) >> shift
}

/// encodeBlock encodes a non-empty src to a guaranteed-large-enough dst. It assumes that
/// the varint-encoded length of the decompressed bytes has already been written.
///
/// It also assumes that:
///
/// ```text
/// len(dst) >= MaxEncodedLen(len(src)) &&
/// minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
/// ```
///
/// Go's `goto emitRemainder` is a `break 'outer`.
// go-dep: github.com/golang/snappy@v1.0.0.encodeBlock L1
fn encode_block(dst: &mut [u8], src: &[u8]) -> usize {
    let mut d = 0;
    // Initialize the hash table. Its size ranges from 1<<8 to 1<<14 inclusive.
    // The table element type is uint16, as s < sLimit and sLimit < len(src)
    // and len(src) <= maxBlockSize and maxBlockSize == 65536.
    const maxTableSize: usize = 1 << 14;
    // tableMask is redundant, but helps the compiler eliminate bounds
    // checks.
    const tableMask: u32 = maxTableSize as u32 - 1;
    let mut shift: u32 = 32 - 8;
    let mut table_size = 1 << 8;
    while table_size < maxTableSize && table_size < src.len() {
        shift -= 1;
        table_size *= 2;
    }
    // In Go, all array elements are zero-initialized, so there is no advantage
    // to a smaller tableSize per se. However, it matches the C++ algorithm,
    // and in the asm versions of this code, we can get away with zeroing only
    // the first tableSize elements.
    let mut table = [0u16; maxTableSize];

    // sLimit is when to stop looking for offset/length copies. The inputMargin
    // lets us use a fast path for emitLiteral in the main loop, while we are
    // looking for copies.
    let s_limit = src.len() - inputMargin;

    // nextEmit is where in src the next emitLiteral should start from.
    let mut next_emit = 0;

    // The encoded form must start with a literal, as there are no previous
    // bytes to copy, so we start looking for hash matches at s == 1.
    let mut s = 1;
    let mut next_hash = hash(load32(src, s), shift);

    'outer: loop {
        // Copied from the C++ snappy implementation:
        //
        // Heuristic match skipping: If 32 bytes are scanned with no matches
        // found, start looking only at every other byte. If 32 more bytes are
        // scanned (or skipped), look at every third byte, etc.. When a match
        // is found, immediately go back to looking at every byte. This is a
        // small loss (~5% performance, ~0.1% density) for compressible data
        // due to more bookkeeping, but for non-compressible data (such as
        // JPEG) it's a huge win since the compressor quickly "realizes" the
        // data is incompressible and doesn't bother looking for matches
        // everywhere.
        //
        // The "skip" variable keeps track of how many bytes there are since
        // the last match; dividing it by 32 (ie. right-shifting by five) gives
        // the number of bytes to move ahead for each iteration.
        let mut skip = 32;

        let mut next_s = s;
        let mut candidate;
        loop {
            s = next_s;
            let bytes_between_hash_lookups = skip >> 5;
            next_s = s + bytes_between_hash_lookups;
            skip += bytes_between_hash_lookups;
            if next_s > s_limit {
                break 'outer;
            }
            candidate = table[(next_hash & tableMask) as usize] as usize;
            table[(next_hash & tableMask) as usize] = s as u16;
            next_hash = hash(load32(src, next_s), shift);
            if load32(src, s) == load32(src, candidate) {
                break;
            }
        }

        // A 4-byte match has been found. We'll later see if more than 4 bytes
        // match. But, prior to the match, src[nextEmit:s] are unmatched. Emit
        // them as literal bytes.
        d += emit_literal(&mut dst[d..], &src[next_emit..s]);

        // Call emitCopy, and then see if another emitCopy could be our next
        // move. Repeat until we find no match for the input immediately after
        // what was consumed by the last emitCopy call.
        //
        // If we exit this loop normally then we need to call emitLiteral next,
        // though we don't yet know how big the literal will be. We handle that
        // by proceeding to the next iteration of the main loop. We also can
        // exit this loop via goto if we get close to exhausting the input.
        loop {
            // Invariant: we have a 4-byte match at s, and no need to emit any
            // literal bytes prior to s.
            let base = s;

            // Extend the 4-byte match as long as possible.
            //
            // This is an inlined version of:
            //	s = extendMatch(src, candidate+4, s+4)
            s += 4;
            let mut i = candidate + 4;
            while s < src.len() && src[i] == src[s] {
                i += 1;
                s += 1;
            }

            d += emit_copy(&mut dst[d..], base - candidate, s - base);
            next_emit = s;
            if s >= s_limit {
                break 'outer;
            }

            // We could immediately start working at s now, but to improve
            // compression we first update the hash table at s-1 and at s. If
            // another emitCopy is not our next move, also calculate nextHash
            // at s+1. At least on GOARCH=amd64, these three hash calculations
            // are faster as one load64 call (with some shifts) instead of
            // three load32 calls.
            let x = load64(src, s - 1);
            let prev_hash = hash(x as u32, shift);
            table[(prev_hash & tableMask) as usize] = (s - 1) as u16;
            let curr_hash = hash((x >> 8) as u32, shift);
            candidate = table[(curr_hash & tableMask) as usize] as usize;
            table[(curr_hash & tableMask) as usize] = s as u16;
            if (x >> 8) as u32 != load32(src, candidate) {
                next_hash = hash((x >> 16) as u32, shift);
                s += 1;
                break;
            }
        }
    }

    // emitRemainder:
    if next_emit < src.len() {
        d += emit_literal(&mut dst[d..], &src[next_emit..]);
    }
    d
}

#[cfg(test)]
mod tests {
    use super::*;

    // The round trips of golang/snappy's TestSmallCopy / TestSmallRand / TestSmallRegular
    // shapes; the bytes are pinned against Go by the govec `snappy` records.
    #[test]
    fn round_trips() {
        let mut inputs: Vec<Vec<u8>> = vec![Vec::new(), b"a".to_vec(), b"ab".to_vec()];
        for n in [1usize, 17, 100, 1000, 10000, 65535, 65536, 65537, 200_000] {
            inputs.push((0..n).map(|i| (i % 10) as u8 + b'a').collect());
            let mut x: u32 = 1;
            inputs.push(
                (0..n)
                    .map(|_| {
                        x = x.wrapping_mul(1103515245).wrapping_add(12345);
                        (x >> 16) as u8
                    })
                    .collect(),
            );
        }
        for src in inputs {
            let enc = encode(&src);
            assert!(enc.len() as i64 <= max_encoded_len(src.len()));
            assert_eq!(decode(&enc).unwrap(), src);
        }
    }

    #[test]
    fn decode_errors() {
        // TestDecode of golang/snappy: a few of its invalid inputs.
        assert_eq!(decode(b""), Err(ErrCorrupt));
        assert_eq!(decode(b"\x03\x00\x00\x00\x00"), Err(ErrCorrupt));
        assert_eq!(decode(b"\x02\x00\x00\x00\x00\x00"), Err(ErrCorrupt));
        assert_eq!(decode(b"\x01\x00\x61"), Ok(b"a".to_vec()));
        assert_eq!(
            decode(b"\x05\x0ca\x02\x01\x00"),
            Err(ErrCorrupt),
            "copy length beyond the decoded length"
        );
    }
}
