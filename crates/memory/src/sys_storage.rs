//! go-file: pkg/util/sys/storage/sys_posix.go
//! go-file: pkg/util/sys/storage/sys_windows.go
//! go-file: pkg/util/sys/storage/sys_other.go
//!
//! Port of Go TiDB v8.5.8 `pkg/util/sys/storage` (block D00.3, ported whole into its lowest
//! user `tidb-memory`, N0 rank 1): queries available filesystem capacity for a directory.

use std::io;
use std::path::Path;

/// Returns the available capacity in bytes for unprivileged users on the filesystem containing
/// `path` (Go `stat.Bavail * uint64(stat.Bsize)`).
#[cfg(any(target_os = "linux", target_os = "macos"))]
// go: pkg/util/sys/storage/sys_posix.go GetTargetDirectoryCapacity L1
pub fn get_target_directory_capacity(path: &Path) -> io::Result<u64> {
    let stat = nix::sys::statfs::statfs(path).map_err(io::Error::from)?;
    #[allow(clippy::useless_conversion)]
    let bavail = u64::try_from(stat.blocks_available()).unwrap_or(0);
    #[allow(clippy::useless_conversion)]
    let bsize = u64::try_from(stat.block_size()).unwrap_or(0);
    Ok(bavail.saturating_mul(bsize))
}

/// Returns the available capacity in bytes for `path` on Windows.
///
/// Fallback returning `i64::MAX` to keep `#![deny(unsafe_code)]` without Win32 FFI.
#[cfg(target_os = "windows")]
// go: pkg/util/sys/storage/sys_windows.go GetTargetDirectoryCapacity L2 (no unsafe Win32 FFI under #![deny(unsafe_code)])
pub fn get_target_directory_capacity(_path: &Path) -> io::Result<u64> {
    Ok(i64::MAX as u64)
}

/// Fallback for platforms other than Linux, macOS, and Windows (matches Go `sys_other.go`).
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
// go: pkg/util/sys/storage/sys_other.go GetTargetDirectoryCapacity L1
pub fn get_target_directory_capacity(_path: &Path) -> io::Result<u64> {
    Ok(i64::MAX as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_directory_capacity_returns_positive_bytes_for_temp_dir() {
        let dir = std::env::temp_dir();
        let cap = get_target_directory_capacity(&dir).expect("statfs on temp dir");
        assert!(cap > 0, "expected positive available bytes on {dir:?}");
    }

    #[test]
    fn target_directory_capacity_errors_on_missing_path() {
        let missing = std::env::temp_dir().join("tidb-rs-nonexistent-statfs-dir-9b3e1f");
        assert!(get_target_directory_capacity(&missing).is_err());
    }
}
