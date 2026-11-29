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

/// Payload size threshold (64 KiB) above which synchronous zlib/zstd compression or
/// decompression is offloaded via `tokio::task::spawn_blocking` so large chunks do not stall
/// other connections sharing the Tokio async worker thread.
pub const ASYNC_OFFLOAD_THRESHOLD: usize = 64 * 1024;

/// Normalizes a MySQL wire Zstandard compression level byte into a valid MySQL protocol level.
///
/// In the MySQL protocol, level `0` selects the default level (`3`), and positive values
/// are clamped to `[1, 22]`.
// glue: Zstandard compression level normalization for MySQL protocol status reporting
pub fn normalize_zstd_level(level: i32) -> i32 {
    if level <= 0 {
        DEFAULT_ZSTD_LEVEL
    } else {
        level.clamp(MIN_ZSTD_LEVEL, MAX_ZSTD_LEVEL)
    }
}

/// Maps a MySQL wire Zstandard level (`0..=22`) onto four bounded libzstd effort levels
/// (`1 / 3 / 7 / 11`), matching Go `klauspost/compress/zstd.EncoderLevelFromZstd`
/// (`SpeedFastest / SpeedDefault / SpeedBetterCompression / SpeedBestCompression`).
///
/// Even with a known input size, raw libzstd level 22 costs ~0.3 s CPU per 1 MiB chunk; bounding
/// the encoder effort prevents client-controlled `--zstd-compression-level=22` connections from
/// exhausting server CPU or memory while keeping wire frames 100% standard Zstandard.
// glue: bounded four-tier zstd effort mapping matching Go klauspost EncoderLevelFromZstd
// go-gap: Go uses klauspost EncoderLevelFromZstd four-tier mapping (1..2 -> fastest, 3..5 -> default, 6..9 -> better, 10..22 -> best); level 0 maps to 3 (MySQL default) here whereas Go's EncoderLevelFromZstd(0) returns SpeedFastest (compressed wire bytes are not part of the parity contract)
pub fn map_zstd_encoder_level(level: i32) -> i32 {
    match normalize_zstd_level(level) {
        ..=2 => 1,
        3..=5 => 3,
        6..=9 => 7,
        _ => 11,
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
            // Use `zstd::bulk::compress` so libzstd knows the exact input size (<= 1 MiB) and
            // shrinks its window/hash tables accordingly instead of allocating a full-window
            // streaming context per flush.
            let level = map_zstd_encoder_level(zstd_level);
            zstd::bulk::compress(data, level).map_err(|e| errors::new(e.to_string()))
        }
        _ => Err(errors::new("Unknown compression algorithm")),
    }
}

/// Async wrapper over [`compress_payload`] that offloads payloads `>= ASYNC_OFFLOAD_THRESHOLD`
/// onto Tokio's blocking pool so large chunks do not starve other connections on the worker.
// glue: offload large zlib/zstd compression off Tokio async workers
pub async fn compress_payload_async(
    algorithm: isize,
    zstd_level: i32,
    data: Vec<u8>,
) -> Result<Vec<u8>, Error> {
    if data.len() >= ASYNC_OFFLOAD_THRESHOLD {
        tokio::task::spawn_blocking(move || compress_payload(algorithm, zstd_level, &data))
            .await
            .map_err(|e| errors::new(format!("compression worker failed: {e}")))?
    } else {
        compress_payload(algorithm, zstd_level, &data)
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

/// Async wrapper over [`decompress_payload`] that offloads payloads whose uncompressed length is
/// `>= ASYNC_OFFLOAD_THRESHOLD` onto Tokio's blocking pool.
// glue: offload large zlib/zstd decompression off Tokio async workers
pub async fn decompress_payload_async(
    algorithm: isize,
    compressed: Vec<u8>,
    uncompressed_len: usize,
) -> Result<Vec<u8>, Error> {
    if uncompressed_len >= ASYNC_OFFLOAD_THRESHOLD {
        tokio::task::spawn_blocking(move || {
            decompress_payload(algorithm, &compressed, uncompressed_len)
        })
        .await
        .map_err(|e| errors::new(format!("decompression worker failed: {e}")))?
    } else {
        decompress_payload(algorithm, &compressed, uncompressed_len)
    }
}
