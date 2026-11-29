//! Isolated safe adapter over the C-backed `flate2` (`libz-sys` zlib) and `zstd`
//! (`zstd-sys` Zstandard) backends for MySQL wire protocol compression (D03.1-D5).

use std::io::{Read, Write};

use tidb_base::{Error, errors, mysql};

/// Default Zstandard compression level matching Go TiDB (`packetio.go:77, 322, 441`).
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;
/// Minimum positive Zstandard compression level accepted by libzstd.
pub const MIN_ZSTD_LEVEL: i32 = 1;
/// Maximum Zstandard compression level accepted by libzstd.
pub const MAX_ZSTD_LEVEL: i32 = 22;

/// Normalizes a MySQL wire Zstandard compression level byte into a valid libzstd level.
///
/// In the MySQL protocol, level `0` selects the default level (`3`), and positive values
/// are clamped to `[1, 22]`.
// glue: Zstandard compression level normalization for libzstd
pub fn normalize_zstd_level(level: i32) -> i32 {
    if level <= 0 {
        DEFAULT_ZSTD_LEVEL
    } else {
        level.clamp(MIN_ZSTD_LEVEL, MAX_ZSTD_LEVEL)
    }
}

/// Validates that `algorithm` is a supported MySQL compression algorithm (`zlib` or `zstd`).
// glue: validate compression algorithm matching Go switch default error
pub fn validate_algorithm(algorithm: isize) -> Result<(), Error> {
    match algorithm {
        mysql::CompressionZlib | mysql::CompressionZstd => Ok(()),
        _ => Err(errors::new("Unknown compression algorithm")),
    }
}

/// Compresses `data` using the selected MySQL wire compression algorithm.
// glue: isolated zlib/zstd compression backend adapter (D03.1-D5)
pub fn compress_payload(algorithm: isize, zstd_level: i32, data: &[u8]) -> Result<Vec<u8>, Error> {
    match algorithm {
        mysql::CompressionZlib => {
            let level = flate2::Compression::new(mysql::ZlibCompressDefaultLevel as u32);
            let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), level);
            encoder
                .write_all(data)
                .map_err(|e| errors::new(e.to_string()))?;
            encoder.finish().map_err(|e| errors::new(e.to_string()))
        }
        mysql::CompressionZstd => {
            let level = normalize_zstd_level(zstd_level);
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), level)
                .map_err(|e| errors::new(e.to_string()))?;
            encoder
                .write_all(data)
                .map_err(|e| errors::new(e.to_string()))?;
            encoder.finish().map_err(|e| errors::new(e.to_string()))
        }
        _ => Err(errors::new("Unknown compression algorithm")),
    }
}

/// Decompresses `compressed` into an exact buffer of `uncompressed_len` bytes using `algorithm`.
// glue: isolated zlib/zstd decompression backend adapter (D03.1-D5)
pub fn decompress_payload(
    algorithm: isize,
    compressed: &[u8],
    uncompressed_len: usize,
) -> Result<Vec<u8>, Error> {
    let mut out = vec![0u8; uncompressed_len];
    match algorithm {
        mysql::CompressionZlib => {
            let mut decoder = flate2::read::ZlibDecoder::new(compressed);
            decoder
                .read_exact(&mut out)
                .map_err(|e| errors::new(e.to_string()))?;
            Ok(out)
        }
        mysql::CompressionZstd => {
            let mut decoder = zstd::stream::read::Decoder::new(compressed)
                .map_err(|e| errors::new(e.to_string()))?;
            decoder
                .read_exact(&mut out)
                .map_err(|e| errors::new(e.to_string()))?;
            Ok(out)
        }
        _ => Err(errors::new("Unknown compression algorithm")),
    }
}
