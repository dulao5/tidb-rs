//! Local `Diagnostics` gRPC service logic (`ServerInfo` and `SearchLog`), matching Go
//! `github.com/pingcap/sysutil@v1.0.1-0.20240311050922-ae81ee01f3a5` (`service.go`,
//! `load_info.go`, `hardware_info.go`, `system_info.go`, `search_log.go`).
//!
//! Produces pure-Rust `tidb_kv::diag::{DiagServerInfoItem, DiagLogMessage}` payloads so the
//! status-port HTTP/2 gRPC handler (`crates/server-bin/src/rpc.rs`) can wire them without
//! duplicating system-introspection or log-scanning logic.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use flate2::read::GzDecoder;
use nix::net::if_::InterfaceFlags;
use regex::Regex;
use tidb_kv::diag::{DiagLogMessage, DiagServerInfoItem};
use time::{Date, Month, PrimitiveDateTime, Time, UtcOffset};

/// `diagnosticspb.ServerInfoType` discriminants.
pub const SERVER_INFO_TYPE_ALL: i32 = 0;
pub const SERVER_INFO_TYPE_HARDWARE: i32 = 1;
pub const SERVER_INFO_TYPE_SYSTEM: i32 = 2;
pub const SERVER_INFO_TYPE_LOAD: i32 = 3;

/// `diagnosticspb.LogLevel` discriminants.
pub const LOG_LEVEL_UNKNOWN: i32 = 0;
pub const LOG_LEVEL_DEBUG: i32 = 1;
pub const LOG_LEVEL_INFO: i32 = 2;
pub const LOG_LEVEL_WARN: i32 = 3;
pub const LOG_LEVEL_TRACE: i32 = 4;
pub const LOG_LEVEL_CRITICAL: i32 = 5;
pub const LOG_LEVEL_ERROR: i32 = 6;

/// Maximum log messages packed into a single `SearchLogResponse` frame (`sysutil/service.go:88`).
pub const SEARCH_LOG_BATCH_SIZE: usize = 1024;

const COMPRESS_SUFFIX: &str = ".gz";
const MAX_READ_CACHE_SIZE: u64 = 16 * 1024 * 1024;
const TIMESTAMP_LAYOUT_LEN: usize = "2006/01/02 15:04:05.000 -07:00".len();

/// Local diagnostics handler backed by `/proc`, `/sys`, `statvfs`/`getifaddrs`, and the
/// configured TiDB log file path (`sysutil.DiagnosticsServer`).
#[derive(Clone, Debug, Default)]
pub struct DiagnosticsServer {
    log_file: String,
}

impl DiagnosticsServer {
    // glue: constructor mirroring sysutil.NewDiagnosticsServer
    pub fn new(log_file: String) -> Self {
        Self { log_file }
    }

    /// `DiagnosticsServer.ServerInfo` (`sysutil/service.go:113-136`).
    ///
    /// Runs all synchronous `/proc`, `/sys`, `statvfs`, and `getifaddrs` reads on Tokio's
    /// blocking pool while keeping the 1 s CPU and 500 ms disk load intervals as async timers.
    // go: github.com/pingcap/sysutil@v1.0.1-0.20240311050922-ae81ee01f3a5.DiagnosticsServer.ServerInfo L2 (Linux /proc + /sys + nix statvfs/getifaddrs offloaded via spawn_blocking, N2)
    pub async fn server_info(&self, tp: i32) -> Vec<DiagServerInfoItem> {
        let unwrap_blocking = |kind: &'static str,
                               res: Result<Vec<DiagServerInfoItem>, tokio::task::JoinError>|
         -> Vec<DiagServerInfoItem> {
            match res {
                Ok(v) => v,
                Err(err) => {
                    let msg = err.to_string();
                    tidb_base::log_warn!(
                        "diagnostics server_info blocking task failed",
                        "kind" => kind,
                        "error" => msg.as_str()
                    );
                    Vec::new()
                }
            }
        };
        let mut items = match tp {
            SERVER_INFO_TYPE_LOAD => get_load_info().await,
            SERVER_INFO_TYPE_HARDWARE => unwrap_blocking(
                "hardware",
                tokio::task::spawn_blocking(get_hardware_info).await,
            ),
            SERVER_INFO_TYPE_SYSTEM => {
                unwrap_blocking("system", tokio::task::spawn_blocking(get_system_info).await)
            }
            SERVER_INFO_TYPE_ALL => {
                let (mut all, hw, sys) = tokio::join!(
                    get_load_info(),
                    tokio::task::spawn_blocking(get_hardware_info),
                    tokio::task::spawn_blocking(get_system_info),
                );
                all.extend(unwrap_blocking("hardware", hw));
                all.extend(unwrap_blocking("system", sys));
                all
            }
            _ => Vec::new(),
        };
        items.sort_by(|lhs, rhs| lhs.tp.cmp(&rhs.tp).then_with(|| lhs.name.cmp(&rhs.name)));
        items
    }

    /// Resolves log files and compiles regex filters for `DiagnosticsServer.SearchLog`
    /// (`sysutil/service.go:41-110`), returning a pull-based [`SearchLogStream`] so callers
    /// can stream 1024-message batches with backpressure and stop reading on cancellation.
    // go: github.com/pingcap/sysutil@v1.0.1-0.20240311050922-ae81ee01f3a5.DiagnosticsServer.SearchLog L2 (pull-based batch stream for bounded mpsc backpressure and drop cancellation, N2)
    pub fn prepare_search_log(
        &self,
        start_time: i64,
        end_time: i64,
        levels: &[i32],
        patterns: &[String],
    ) -> Result<SearchLogStream, String> {
        prepare_search_log_in(None, &self.log_file, start_time, end_time, levels, patterns)
    }

    /// `DiagnosticsServer.SearchLog` (`sysutil/service.go:41-110`), collecting all batches.
    ///
    /// Returns batches of up to `SEARCH_LOG_BATCH_SIZE` messages ready to be encoded as
    /// `SearchLogResponse` gRPC frames (always ending with a final partial or empty batch on
    /// success, matching Go `sysutil/service.go:80-110`).
    // glue: convenience collector over prepare_search_log + SearchLogStream::next_batch
    pub fn search_log(
        &self,
        start_time: i64,
        end_time: i64,
        levels: &[i32],
        patterns: &[String],
    ) -> Result<Vec<Vec<DiagLogMessage>>, String> {
        let mut stream = self.prepare_search_log(start_time, end_time, levels, patterns)?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.next_batch(|| false)? {
            batches.push(batch);
        }
        Ok(batches)
    }
}

/// Pull-based batch reader for `DiagnosticsServer.SearchLog` (`sysutil/service.go:80-110`).
pub struct SearchLogStream {
    iter: LogIterator,
    done: bool,
}

impl SearchLogStream {
    /// Reads the next batch of up to [`SEARCH_LOG_BATCH_SIZE`] log messages.
    ///
    /// Checks `is_cancelled()` while scanning lines so a dropped gRPC response stream aborts
    /// disk reads promptly. Matches Go `sysutil/service.go:80-110`: whenever the iterator reaches
    /// EOF, emits the remaining buffer — including an empty trailing frame when the total match
    /// count is `0` or an exact positive multiple of [`SEARCH_LOG_BATCH_SIZE`].
    // glue: pull-based batch step of SearchLogStream
    pub fn next_batch<F>(
        &mut self,
        mut is_cancelled: F,
    ) -> Result<Option<Vec<DiagLogMessage>>, String>
    where
        F: FnMut() -> bool,
    {
        if self.done || is_cancelled() {
            self.done = true;
            return Ok(None);
        }
        let mut messages = Vec::new();
        let mut drained = false;
        for _ in 0..SEARCH_LOG_BATCH_SIZE {
            if is_cancelled() {
                self.done = true;
                return Ok(None);
            }
            match self.iter.next_item(&mut is_cancelled)? {
                Some(item) => messages.push(item),
                None => {
                    drained = true;
                    break;
                }
            }
        }
        if is_cancelled() {
            self.done = true;
            return Ok(None);
        }
        if drained {
            self.done = true;
        }
        Ok(Some(messages))
    }

    /// Total raw log lines read from disk so far (used for backpressure/cancellation tests).
    pub fn lines_read(&self) -> usize {
        self.iter.lines_read
    }
}

fn prepare_search_log_in(
    base_dir: Option<&Path>,
    log_file: &str,
    start_time: i64,
    end_time: i64,
    levels: &[i32],
    patterns: &[String],
) -> Result<SearchLogStream, String> {
    let begin_time = start_time;
    let end_time = if end_time == 0 { i64::MAX } else { end_time };

    let log_files = resolve_files_in(base_dir, log_file, begin_time, end_time)?;

    let mut level_flag: u64 = 0;
    for &l in levels {
        if (0..64).contains(&l) {
            level_flag |= 1u64 << (l as u32);
        }
    }
    let mut compiled = Vec::with_capacity(patterns.len());
    for p in patterns {
        let re = Regex::new(p).map_err(|e| e.to_string())?;
        compiled.push(re);
    }

    Ok(SearchLogStream {
        iter: LogIterator {
            begin: begin_time,
            end: end_time,
            level_flag,
            patterns: compiled,
            file_index: 0,
            reader: None,
            pending: log_files,
            pre_log: None,
            lines_read: 0,
        },
        done: false,
    })
}

// ---------------------------------------------------------------------------
// Load Info (`sysutil/load_info.go`)
// ---------------------------------------------------------------------------

fn format_go_f64_2(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            "+Inf".to_owned()
        } else {
            "-Inf".to_owned()
        }
    } else {
        format!("{v:.2}")
    }
}

#[derive(Clone, Copy, Default)]
struct CpuTimes {
    user: f64,
    nice: f64,
    system: f64,
    idle: f64,
    iowait: f64,
    irq: f64,
    softirq: f64,
    steal: f64,
    guest: f64,
    guest_nice: f64,
}

impl CpuTimes {
    fn total(&self) -> f64 {
        self.user
            + self.nice
            + self.system
            + self.idle
            + self.iowait
            + self.irq
            + self.softirq
            + self.steal
            + self.guest
            + self.guest_nice
    }
}

fn read_cpu_times() -> Option<CpuTimes> {
    let text = fs::read_to_string("/proc/stat").ok()?;
    let line = text.lines().find(|l| l.starts_with("cpu "))?;
    let mut parts = line.split_whitespace();
    parts.next()?; // "cpu"
    let parse_next = |it: &mut std::str::SplitWhitespace<'_>| -> f64 {
        it.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0) as f64
    };
    Some(CpuTimes {
        user: parse_next(&mut parts),
        nice: parse_next(&mut parts),
        system: parse_next(&mut parts),
        idle: parse_next(&mut parts),
        iowait: parse_next(&mut parts),
        irq: parse_next(&mut parts),
        softirq: parse_next(&mut parts),
        steal: parse_next(&mut parts),
        guest: parse_next(&mut parts),
        guest_nice: parse_next(&mut parts),
    })
}

fn read_loadavg_item() -> Option<DiagServerInfoItem> {
    let text = fs::read_to_string("/proc/loadavg").ok()?;
    let cols: Vec<&str> = text.split_whitespace().collect();
    if cols.len() >= 3
        && let (Ok(l1), Ok(l5), Ok(l15)) = (
            cols[0].parse::<f64>(),
            cols[1].parse::<f64>(),
            cols[2].parse::<f64>(),
        )
    {
        return Some(DiagServerInfoItem {
            tp: "cpu".to_owned(),
            name: "cpu".to_owned(),
            pairs: vec![
                ("load1".to_owned(), format_go_f64_2(l1)),
                ("load5".to_owned(), format_go_f64_2(l5)),
                ("load15".to_owned(), format_go_f64_2(l15)),
            ],
        });
    }
    None
}

async fn get_cpu_load() -> Vec<DiagServerInfoItem> {
    let mut results = Vec::new();
    let (loadavg, t1) = tokio::task::spawn_blocking(|| (read_loadavg_item(), read_cpu_times()))
        .await
        .unwrap_or((None, None));
    if let Some(item) = loadavg {
        results.push(item);
    }

    let Some(t1) = t1 else {
        return results;
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    let Ok(Some(t2)) = tokio::task::spawn_blocking(read_cpu_times).await else {
        return results;
    };
    let total = t2.total() - t1.total();
    results.push(DiagServerInfoItem {
        tp: "cpu".to_owned(),
        name: "usage".to_owned(),
        pairs: vec![
            (
                "user".to_owned(),
                format_go_f64_2((t2.user - t1.user) / total),
            ),
            (
                "system".to_owned(),
                format_go_f64_2((t2.system - t1.system) / total),
            ),
            (
                "idle".to_owned(),
                format_go_f64_2((t2.idle - t1.idle) / total),
            ),
            (
                "nice".to_owned(),
                format_go_f64_2((t2.nice - t1.nice) / total),
            ),
            (
                "iowait".to_owned(),
                format_go_f64_2((t2.iowait - t1.iowait) / total),
            ),
            ("irq".to_owned(), format_go_f64_2((t2.irq - t1.irq) / total)),
            (
                "softirq".to_owned(),
                format_go_f64_2((t2.softirq - t1.softirq) / total),
            ),
            (
                "steal".to_owned(),
                format_go_f64_2((t2.steal - t1.steal) / total),
            ),
            (
                "guest".to_owned(),
                format_go_f64_2((t2.guest - t1.guest) / total),
            ),
            (
                "guest_nice".to_owned(),
                format_go_f64_2((t2.guest_nice - t1.guest_nice) / total),
            ),
        ],
    });
    results
}

fn read_proc_meminfo() -> Option<HashMap<String, u64>> {
    let text = fs::read_to_string("/proc/meminfo").ok()?;
    let mut map = HashMap::new();
    for line in text.lines() {
        let Some((k, rest)) = line.split_once(':') else {
            continue;
        };
        let Some(val_str) = rest.split_whitespace().next() else {
            continue;
        };
        if let Ok(kb) = val_str.parse::<u64>() {
            map.insert(k.trim().to_owned(), kb.saturating_mul(1024));
        }
    }
    Some(map)
}

fn get_mem_load() -> Vec<DiagServerInfoItem> {
    let Some(mem) = read_proc_meminfo() else {
        return Vec::new();
    };
    let mut results = Vec::new();
    if let Some(&total) = mem.get("MemTotal") {
        let available = mem.get("MemAvailable").copied().unwrap_or_else(|| {
            mem.get("MemFree").copied().unwrap_or(0)
                + mem.get("Buffers").copied().unwrap_or(0)
                + mem.get("Cached").copied().unwrap_or(0)
        });
        let used = total.saturating_sub(available);
        let used_pct = (used as f64) / (total as f64);
        results.push(DiagServerInfoItem {
            tp: "memory".to_owned(),
            name: "virtual".to_owned(),
            pairs: vec![
                ("total".to_owned(), total.to_string()),
                ("used".to_owned(), used.to_string()),
                ("free".to_owned(), available.to_string()),
                ("used-percent".to_owned(), format_go_f64_2(used_pct)),
                ("free-percent".to_owned(), format_go_f64_2(1.0 - used_pct)),
            ],
        });
    }
    if let (Some(&swap_total), Some(&swap_free)) = (mem.get("SwapTotal"), mem.get("SwapFree")) {
        let swap_used = swap_total.saturating_sub(swap_free);
        results.push(DiagServerInfoItem {
            tp: "memory".to_owned(),
            name: "swap".to_owned(),
            pairs: vec![
                ("total".to_owned(), swap_total.to_string()),
                ("used".to_owned(), swap_used.to_string()),
                ("free".to_owned(), swap_free.to_string()),
                (
                    "used-percent".to_owned(),
                    format_go_f64_2((swap_used as f64) / (swap_total as f64)),
                ),
                (
                    "free-percent".to_owned(),
                    format_go_f64_2((swap_free as f64) / (swap_total as f64)),
                ),
            ],
        });
    }
    results
}

fn get_nic_load() -> Vec<DiagServerInfoItem> {
    let Ok(text) = fs::read_to_string("/proc/net/dev") else {
        return Vec::new();
    };
    let mut results = Vec::new();
    for line in text.lines().skip(2) {
        let Some((name, rest)) = line.split_once(':') else {
            continue;
        };
        let cols: Vec<u64> = rest
            .split_whitespace()
            .filter_map(|s| s.parse::<u64>().ok())
            .collect();
        if cols.len() < 16 {
            continue;
        }
        // Columns: rx_bytes(0), rx_packets(1), rx_errs(2), rx_drop(3), rx_fifo(4), rx_frame(5),
        // rx_compressed(6), rx_multicast(7), tx_bytes(8), tx_packets(9), tx_errs(10), tx_drop(11),
        // tx_fifo(12), tx_colls(13), tx_carrier(14), tx_compressed(15).
        // Note: `"bytes-ent"` matches upstream sysutil/load_info.go:122 literally.
        results.push(DiagServerInfoItem {
            tp: "net".to_owned(),
            name: name.trim().to_owned(),
            pairs: vec![
                ("bytes-ent".to_owned(), cols[8].to_string()),
                ("bytes-recv".to_owned(), cols[0].to_string()),
                ("packets-sent".to_owned(), cols[9].to_string()),
                ("packets-recv".to_owned(), cols[1].to_string()),
                ("errin".to_owned(), cols[2].to_string()),
                ("errout".to_owned(), cols[10].to_string()),
                ("dropin".to_owned(), cols[3].to_string()),
                ("dropout".to_owned(), cols[11].to_string()),
                ("fifoin".to_owned(), cols[4].to_string()),
                ("fifoout".to_owned(), cols[12].to_string()),
            ],
        });
    }
    results
}

#[derive(Clone, Copy)]
struct DiskIoStat {
    read_count: u64,
    merged_read_count: u64,
    read_bytes: u64,
    write_count: u64,
    merged_write_count: u64,
    write_bytes: u64,
}

fn read_disk_io_counters() -> Option<BTreeMap<String, DiskIoStat>> {
    let text = fs::read_to_string("/proc/diskstats").ok()?;
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 14 {
            continue;
        }
        let name = cols[2];
        let parse = |idx: usize| cols[idx].parse::<u64>().unwrap_or(0);
        // Linux sector size is 512 bytes (matching gopsutil/v3/disk/disk_linux.go);
        // skip idle devices whose I/O counters are all zero (matching gopsutil IOCounters).
        let read_count = parse(3);
        let merged_read_count = parse(4);
        let read_bytes = parse(5).saturating_mul(512);
        let write_count = parse(7);
        let merged_write_count = parse(8);
        let write_bytes = parse(9).saturating_mul(512);
        if read_count == 0
            && merged_read_count == 0
            && read_bytes == 0
            && write_count == 0
            && merged_write_count == 0
            && write_bytes == 0
        {
            continue;
        }
        out.insert(
            name.to_owned(),
            DiskIoStat {
                read_count,
                merged_read_count,
                read_bytes,
                write_count,
                merged_write_count,
                write_bytes,
            },
        );
    }
    Some(out)
}

async fn get_disk_load() -> Vec<DiagServerInfoItem> {
    let Ok(Some(prev)) = tokio::task::spawn_blocking(read_disk_io_counters).await else {
        return Vec::new();
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let Ok(Some(curr)) = tokio::task::spawn_blocking(read_disk_io_counters).await else {
        return Vec::new();
    };
    let rate = |p: u64, c: u64| format_go_f64_2((c.wrapping_sub(p) as f64) / 0.5);
    let mut results = Vec::new();
    for (name, c) in &curr {
        let Some(p) = prev.get(name) else {
            continue;
        };
        // Note: `tp = "net"` matches upstream sysutil/load_info.go:162 literally.
        results.push(DiagServerInfoItem {
            tp: "net".to_owned(),
            name: name.clone(),
            pairs: vec![
                ("read_count/s".to_owned(), rate(p.read_count, c.read_count)),
                (
                    "merged_read_count/s".to_owned(),
                    rate(p.merged_read_count, c.merged_read_count),
                ),
                (
                    "write_count/s".to_owned(),
                    rate(p.write_count, c.write_count),
                ),
                (
                    "merged_write_count/s".to_owned(),
                    rate(p.merged_write_count, c.merged_write_count),
                ),
                ("read_bytes/s".to_owned(), rate(p.read_bytes, c.read_bytes)),
                (
                    "write_bytes/s".to_owned(),
                    rate(p.write_bytes, c.write_bytes),
                ),
            ],
        });
    }
    results
}

async fn get_load_info() -> Vec<DiagServerInfoItem> {
    let (cpu, disk, mem_and_nic) = tokio::join!(
        get_cpu_load(),
        get_disk_load(),
        tokio::task::spawn_blocking(|| {
            let mut items = get_mem_load();
            items.extend(get_nic_load());
            items
        }),
    );
    let mut results = cpu;
    if let Ok(items) = mem_and_nic {
        results.extend(items);
    }
    results.extend(disk);
    results
}

// ---------------------------------------------------------------------------
// Hardware Info (`sysutil/hardware_info.go`)
// ---------------------------------------------------------------------------

fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "386",
        other => other,
    }
}

fn read_sysfs_physical_cores() -> Option<usize> {
    let entries = fs::read_dir("/sys/devices/system/cpu").ok()?;
    let mut core_groups: HashSet<String> = HashSet::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(suffix) = name_str.strip_prefix("cpu") else {
            continue;
        };
        if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let topo = entry.path().join("topology");
        let list = fs::read_to_string(topo.join("core_cpus_list"))
            .or_else(|_| fs::read_to_string(topo.join("thread_siblings_list")));
        if let Ok(s) = list {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                core_groups.insert(trimmed.to_owned());
            }
        }
    }
    (!core_groups.is_empty()).then_some(core_groups.len())
}

fn read_cpu_hardware_info() -> Option<DiagServerInfoItem> {
    let logical_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let mut physical_pairs: HashSet<(String, String)> = HashSet::new();
    let mut cur_phys = String::new();
    let mut cur_core = String::new();
    let mut mhz: Option<f64> = None;
    let mut cache_kb: Option<i32> = None;

    if let Ok(text) = fs::read_to_string("/proc/cpuinfo") {
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                if !cur_phys.is_empty() && !cur_core.is_empty() {
                    physical_pairs
                        .insert((std::mem::take(&mut cur_phys), std::mem::take(&mut cur_core)));
                } else {
                    cur_phys.clear();
                    cur_core.clear();
                }
                continue;
            }
            let Some((k, v)) = trimmed.split_once(':') else {
                continue;
            };
            let key = k.trim();
            let val = v.trim();
            match key {
                "physical id" => cur_phys = val.to_owned(),
                "core id" => cur_core = val.to_owned(),
                "cpu MHz" if mhz.is_none() => {
                    mhz = val.parse::<f64>().ok();
                }
                "cache size" if cache_kb.is_none() => {
                    cache_kb = val
                        .split_whitespace()
                        .next()
                        .and_then(|s| s.parse::<i32>().ok());
                }
                _ => {}
            }
        }
        if !cur_phys.is_empty() && !cur_core.is_empty() {
            physical_pairs.insert((cur_phys, cur_core));
        }
    }

    if mhz.is_none()
        && let Ok(khz_str) =
            fs::read_to_string("/sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_max_freq")
        && let Ok(khz) = khz_str.trim().parse::<f64>()
    {
        mhz = Some(khz / 1000.0);
    }

    let physical_cores = if !physical_pairs.is_empty() {
        physical_pairs.len()
    } else {
        read_sysfs_physical_cores().unwrap_or(logical_cores)
    };

    Some(DiagServerInfoItem {
        tp: "cpu".to_owned(),
        name: "cpu".to_owned(),
        pairs: vec![
            ("cpu-arch".to_owned(), go_arch().to_owned()),
            ("cpu-logical-cores".to_owned(), logical_cores.to_string()),
            ("cpu-physical-cores".to_owned(), physical_cores.to_string()),
            (
                "cpu-frequency".to_owned(),
                format!("{}MHz", format_go_f64_2(mhz.unwrap_or(0.0))),
            ),
            ("cache".to_owned(), cache_kb.unwrap_or(0).to_string()),
        ],
    })
}

fn unescape_mount_field(s: &str) -> String {
    s.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

// glue: unify nix Statvfs block count (u32 on macOS, u64 on 64-bit Linux) and block size widths
fn statvfs_bytes<B: Into<u64>, S: Into<u64>>(
    blocks: B,
    blocks_free: B,
    blocks_available: B,
    bsize: S,
) -> (u64, u64, u64) {
    let bsize = bsize.into();
    let total = blocks.into().saturating_mul(bsize);
    let free_all = blocks_free.into().saturating_mul(bsize);
    let avail = blocks_available.into().saturating_mul(bsize);
    (total, free_all, avail)
}

fn get_disk_hardware_info() -> Vec<DiagServerInfoItem> {
    let Ok(text) = fs::read_to_string("/proc/mounts") else {
        return Vec::new();
    };
    let mut results = Vec::new();
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 4 {
            continue;
        }
        let device = cols[0];
        if !device.starts_with("/dev/") {
            continue;
        }
        let mountpoint = unescape_mount_field(cols[1]);
        let fstype = cols[2];
        let opts = cols[3];
        let Ok(st) = nix::sys::statvfs::statvfs(mountpoint.as_str()) else {
            continue;
        };
        let bsize = if st.fragment_size() > 0 {
            st.fragment_size()
        } else {
            st.block_size()
        };
        let (total, free_all, avail) =
            statvfs_bytes(st.blocks(), st.blocks_free(), st.blocks_available(), bsize);
        let used = total.saturating_sub(free_all);
        let used_pct = if used + avail > 0 {
            (used as f64) / ((used + avail) as f64) * 100.0
        } else {
            0.0
        };
        results.push(DiagServerInfoItem {
            tp: "disk".to_owned(),
            name: device[5..].to_owned(),
            pairs: vec![
                ("fstype".to_owned(), fstype.to_owned()),
                ("opts".to_owned(), opts.to_owned()),
                ("path".to_owned(), mountpoint),
                ("total".to_owned(), total.to_string()),
                ("free".to_owned(), avail.to_string()),
                ("used".to_owned(), used.to_string()),
                (
                    "free-percent".to_owned(),
                    format_go_f64_2((100.0 - used_pct) / 100.0),
                ),
                ("used-percent".to_owned(), format_go_f64_2(used_pct / 100.0)),
            ],
        });
    }
    results
}

struct NicHardwareAcc {
    mac: String,
    flags: InterfaceFlags,
    addrs: Vec<String>,
}

impl Default for NicHardwareAcc {
    fn default() -> Self {
        Self {
            mac: String::new(),
            flags: InterfaceFlags::empty(),
            addrs: Vec::new(),
        }
    }
}

fn ipv4_prefix_len(mask: Ipv4Addr) -> u32 {
    u32::from(mask).leading_ones()
}

fn ipv6_prefix_len(mask: Ipv6Addr) -> u32 {
    u128::from(mask).leading_ones()
}

fn get_net_hardware_info() -> Vec<DiagServerInfoItem> {
    let Ok(addrs) = nix::ifaddrs::getifaddrs() else {
        return Vec::new();
    };
    let mut by_name: BTreeMap<String, NicHardwareAcc> = BTreeMap::new();
    for ifa in addrs {
        let entry = by_name.entry(ifa.interface_name.clone()).or_default();
        entry.flags |= ifa.flags;
        if let Some(addr) = ifa.address {
            if let Some(v4) = addr.as_sockaddr_in() {
                let ip = v4.ip();
                let prefix = ifa
                    .netmask
                    .and_then(|m| m.as_sockaddr_in().map(|m4| ipv4_prefix_len(m4.ip())))
                    .unwrap_or(32);
                let cidr = format!("{ip}/{prefix}");
                if !entry.addrs.contains(&cidr) {
                    entry.addrs.push(cidr);
                }
            } else if let Some(v6) = addr.as_sockaddr_in6() {
                let ip = v6.ip();
                let prefix = ifa
                    .netmask
                    .and_then(|m| m.as_sockaddr_in6().map(|m6| ipv6_prefix_len(m6.ip())))
                    .unwrap_or(128);
                let cidr = format!("{ip}/{prefix}");
                if !entry.addrs.contains(&cidr) {
                    entry.addrs.push(cidr);
                }
            } else if let Some(link) = addr.as_link_addr()
                && let Some(bytes) = link.addr()
                && bytes.iter().any(|&b| b != 0)
            {
                entry.mac = bytes
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<Vec<_>>()
                    .join(":");
            }
        }
    }

    let mut results = Vec::with_capacity(by_name.len());
    for (name, acc) in by_name {
        let flag = |f: InterfaceFlags| {
            if acc.flags.contains(f) {
                "true".to_owned()
            } else {
                "false".to_owned()
            }
        };
        results.push(DiagServerInfoItem {
            tp: "net".to_owned(),
            name,
            pairs: vec![
                ("mac".to_owned(), acc.mac),
                ("is-up".to_owned(), flag(InterfaceFlags::IFF_UP)),
                (
                    "is-broadcast".to_owned(),
                    flag(InterfaceFlags::IFF_BROADCAST),
                ),
                (
                    "is-multicast".to_owned(),
                    flag(InterfaceFlags::IFF_MULTICAST),
                ),
                ("is-loopback".to_owned(), flag(InterfaceFlags::IFF_LOOPBACK)),
                (
                    "is-point-to-point".to_owned(),
                    flag(InterfaceFlags::IFF_POINTOPOINT),
                ),
                ("addresses".to_owned(), acc.addrs.join(",")),
            ],
        });
    }
    results
}

fn get_hardware_info() -> Vec<DiagServerInfoItem> {
    let mut results = Vec::new();
    if let Some(cpu) = read_cpu_hardware_info() {
        results.push(cpu);
    }
    if let Some(mem) = read_proc_meminfo()
        && let Some(&total) = mem.get("MemTotal")
    {
        results.push(DiagServerInfoItem {
            tp: "memory".to_owned(),
            name: "memory".to_owned(),
            pairs: vec![("capacity".to_owned(), total.to_string())],
        });
    }
    results.extend(get_disk_hardware_info());
    results.extend(get_net_hardware_info());
    results
}

// ---------------------------------------------------------------------------
// System Info (`sysutil/system_info.go`)
// ---------------------------------------------------------------------------

fn walk_proc_sys(base: &Path, dir: &Path, pairs: &mut Vec<(String, String)>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok().map(|e| e.path())).collect();
    entries.sort();
    for path in entries {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            walk_proc_sys(base, &path, pairs);
        } else if meta.is_file()
            && let Ok(content) = fs::read_to_string(&path)
            && let Ok(rel) = path.strip_prefix(base)
        {
            let key = rel.to_string_lossy().replace('/', ".");
            pairs.push((key, content.trim().to_owned()));
        }
    }
}

fn get_system_info() -> Vec<DiagServerInfoItem> {
    let mut results = Vec::new();
    let proc_sys = Path::new("/proc/sys");
    if proc_sys.is_dir() {
        let mut pairs = Vec::new();
        walk_proc_sys(proc_sys, proc_sys, &mut pairs);
        results.push(DiagServerInfoItem {
            tp: "system".to_owned(),
            name: "sysctl".to_owned(),
            pairs,
        });
    }
    if let Ok(content) = fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled") {
        results.push(DiagServerInfoItem {
            tp: "system".to_owned(),
            name: "kernel".to_owned(),
            pairs: vec![(
                "transparent_hugepage_enabled".to_owned(),
                content.trim().to_owned(),
            )],
        });
    }
    results
}

// ---------------------------------------------------------------------------
// Search Log (`sysutil/search_log.go`)
// ---------------------------------------------------------------------------

struct LogFile {
    file: File,
    begin: i64,
    compressed: bool,
}

fn resolve_files_in(
    base_dir: Option<&Path>,
    log_file_path: &str,
    begin_time: i64,
    end_time: i64,
) -> Result<Vec<LogFile>, String> {
    if log_file_path.is_empty() {
        return Err("empty log file location configuration".to_owned());
    }
    let target = Path::new(log_file_path);
    let has_empty_parent = target.parent().is_none_or(|p| p.as_os_str().is_empty());
    let log_dir = if has_empty_parent {
        Path::new(".")
    } else {
        target.parent().unwrap_or_else(|| Path::new("."))
    };
    let read_dir_path = match base_dir {
        Some(base) if target.is_relative() => base.join(log_dir),
        _ => log_dir.to_path_buf(),
    };
    let ext = target
        .extension()
        .map(|e| format!(".{}", e.to_string_lossy()))
        .unwrap_or_default();
    let file_prefix = &log_file_path[..log_file_path.len() - ext.len()];
    let ext_gz = format!("{ext}{COMPRESS_SUFFIX}");

    let entries = fs::read_dir(&read_dir_path).map_err(|e| e.to_string())?;
    let mut log_files = Vec::new();

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            continue;
        }
        // Match Go `filepath.Join(filepath.Dir(logFilePath), name)`: Go cleans `"." + "/" + name`
        // to `"name"`, so a bare filename like `"tidb.log"` has `file_prefix = "tidb"` and matches
        // `"tidb.log"` / `"tidb-2026-....log.gz"` without a leading `"./"`. Note: for paths like
        // `"./logs/tidb.log"`, `Path::parent()` keeps `"./logs"` so `join` stays aligned with
        // `file_prefix` (strictly more permissive than Go's cleaned `filepath.Dir`).
        let match_path = if has_empty_parent {
            entry.file_name().to_string_lossy().into_owned()
        } else {
            log_dir
                .join(entry.file_name())
                .to_string_lossy()
                .into_owned()
        };
        if !match_path.starts_with(file_prefix) {
            continue;
        }
        let compressed = match_path.ends_with(COMPRESS_SUFFIX);
        if !match_path.ends_with(&ext) && !match_path.ends_with(&ext_gz) {
            continue;
        }
        let Ok(mut file) = File::open(&path) else {
            continue;
        };
        let first_item = if !compressed {
            let mut reader = BufReader::new(&file);
            read_first_valid_log(&mut reader, 10)
        } else {
            let mut reader = BufReader::new(GzDecoder::new(&file));
            read_first_valid_log(&mut reader, 10)
        };
        let Ok(first_item) = first_item else {
            continue;
        };
        let first_item_time = first_item.time;

        let last_item_time = if !compressed {
            let Ok(last_item) = read_last_valid_log(&mut file, 10) else {
                continue;
            };
            last_item.time
        } else {
            i64::MAX
        };

        if file.seek(SeekFrom::Start(0)).is_err() {
            continue;
        }
        if begin_time > last_item_time || end_time < first_item_time {
            continue;
        }
        log_files.push(LogFile {
            file,
            begin: first_item_time,
            compressed,
        });
    }

    log_files.sort_by_key(|f| f.begin);

    let mut idx = 0;
    for (i, lf) in log_files.iter().enumerate().skip(1) {
        if lf.begin < begin_time {
            idx = i;
        } else {
            break;
        }
    }
    Ok(log_files.split_off(idx))
}

fn read_line_lossy<R: BufRead>(reader: &mut R) -> io::Result<Option<String>> {
    let mut buf = Vec::new();
    let n = reader.read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Ok(None);
    }
    while buf.last().is_some_and(|&b| b == b'\n' || b == b'\r') {
        buf.pop();
    }
    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

fn read_first_valid_log<R: BufRead>(
    reader: &mut R,
    try_lines: usize,
) -> Result<DiagLogMessage, String> {
    let mut tried = 0;
    while let Some(line) = read_line_lossy(reader).map_err(|e| e.to_string())? {
        if let Ok(item) = parse_log_item(&line) {
            return Ok(item);
        }
        tried += 1;
        if tried >= try_lines {
            break;
        }
    }
    Err("not a valid log file".to_owned())
}

fn read_last_valid_log(file: &mut File, try_lines: usize) -> Result<DiagLogMessage, String> {
    let mut tried = 0;
    let mut end_cursor = file.metadata().map_err(|e| e.to_string())?.len();
    loop {
        let (lines, read_bytes) = read_last_lines(file, end_cursor)?;
        if read_bytes == 0 {
            break;
        }
        end_cursor = end_cursor.saturating_sub(read_bytes);
        for line in lines.iter().rev() {
            if let Ok(item) = parse_log_item(line) {
                return Ok(item);
            }
        }
        tried += lines.len();
        if tried >= try_lines {
            break;
        }
    }
    Err("not a valid log file".to_owned())
}

fn read_last_lines(file: &mut File, end_cursor: u64) -> Result<(Vec<String>, u64), String> {
    let mut lines: Vec<u8> = Vec::new();
    let mut first_non_newline_pos = 0usize;
    let mut cursor = end_cursor;
    let mut size: u64 = 256;
    while cursor > 0 {
        size = (size * 2).min(MAX_READ_CACHE_SIZE).min(cursor);
        cursor -= size;
        file.seek(SeekFrom::Start(cursor))
            .map_err(|e| e.to_string())?;
        let mut chunk = vec![0u8; size as usize];
        file.read_exact(&mut chunk).map_err(|e| e.to_string())?;
        let chunk_len = chunk.len();
        chunk.extend_from_slice(&lines);
        lines = chunk;

        for i in 0..chunk_len.saturating_sub(1) {
            if i >= lines.len().saturating_sub(1) {
                break;
            }
            if (lines[i] == b'\n' || lines[i] == b'\r')
                && lines[i + 1] != b'\n'
                && lines[i + 1] != b'\r'
            {
                first_non_newline_pos = i + 1;
                break;
            }
        }
        if first_non_newline_pos > 0 {
            break;
        }
    }
    let tail = &lines[first_non_newline_pos..];
    let read_bytes = tail.len() as u64;
    let s = String::from_utf8_lossy(tail).replace("\r\n", "\n");
    let parts = s.split('\n').map(str::to_owned).collect();
    Ok((parts, read_bytes))
}

/// `ParseLogLevel` (`sysutil/search_log.go:307-324`).
pub fn parse_log_level(s: &str) -> i32 {
    match s {
        "debug" | "DEBUG" => LOG_LEVEL_DEBUG,
        "info" | "INFO" => LOG_LEVEL_INFO,
        "warn" | "WARN" => LOG_LEVEL_WARN,
        "trace" | "TRACE" => LOG_LEVEL_TRACE,
        "critical" | "CRITICAL" => LOG_LEVEL_CRITICAL,
        "error" | "ERROR" => LOG_LEVEL_ERROR,
        _ => LOG_LEVEL_UNKNOWN,
    }
}

/// `parseTimeStamp` (`sysutil/search_log.go:367-373`) for layout `"2006/01/02 15:04:05.000 -07:00"`.
pub fn parse_timestamp(s: &str) -> Result<i64, String> {
    let b = s.as_bytes();
    if b.len() != TIMESTAMP_LAYOUT_LEN
        || b[4] != b'/'
        || b[7] != b'/'
        || b[10] != b' '
        || b[13] != b':'
        || b[16] != b':'
        || b[19] != b'.'
        || b[23] != b' '
        || (b[24] != b'+' && b[24] != b'-')
        || b[27] != b':'
    {
        return Err(format!("invalid timestamp: {s}"));
    }
    let digits_only = |r: std::ops::Range<usize>| b[r].iter().all(u8::is_ascii_digit);
    if !digits_only(0..4)
        || !digits_only(5..7)
        || !digits_only(8..10)
        || !digits_only(11..13)
        || !digits_only(14..16)
        || !digits_only(17..19)
        || !digits_only(20..23)
        || !digits_only(25..27)
        || !digits_only(28..30)
    {
        return Err(format!("invalid timestamp: {s}"));
    }
    let parse_u8 = |r: std::ops::Range<usize>| {
        s[r].parse::<u8>()
            .map_err(|_| format!("invalid timestamp: {s}"))
    };
    let year: i32 = s[0..4]
        .parse()
        .map_err(|_| format!("invalid timestamp: {s}"))?;
    let month = Month::try_from(parse_u8(5..7)?).map_err(|_| format!("invalid timestamp: {s}"))?;
    let day = parse_u8(8..10)?;
    let hour = parse_u8(11..13)?;
    let minute = parse_u8(14..16)?;
    let second = parse_u8(17..19)?;
    let millis: u16 = s[20..23]
        .parse()
        .map_err(|_| format!("invalid timestamp: {s}"))?;
    let off_h = parse_u8(25..27)? as i8;
    let off_m = parse_u8(28..30)? as i8;
    let sign: i8 = if b[24] == b'-' { -1 } else { 1 };

    let date = Date::from_calendar_date(year, month, day).map_err(|e| e.to_string())?;
    let t = Time::from_hms_milli(hour, minute, second, millis).map_err(|e| e.to_string())?;
    let offset = UtcOffset::from_hms(sign * off_h, sign * off_m, 0).map_err(|e| e.to_string())?;
    let dt = PrimitiveDateTime::new(date, t).assume_offset(offset);
    Ok((dt.unix_timestamp_nanos() / 1_000_000) as i64)
}

/// `parseLogItem` (`sysutil/search_log.go:335-357`).
pub fn parse_log_item(s: &str) -> Result<DiagLogMessage, String> {
    let time_left = s
        .find('[')
        .ok_or_else(|| format!("invalid log string: {s}"))?;
    let time_right = s
        .find(']')
        .ok_or_else(|| format!("invalid log string: {s}"))?;
    if time_left > time_right {
        return Err(format!("invalid log string: {s}"));
    }
    let time_ms = parse_timestamp(&s[time_left + 1..time_right])?;
    let rest = &s[time_right + 1..];
    let level_left = rest
        .find('[')
        .ok_or_else(|| format!("invalid log string: {s}"))?;
    let level_right = rest
        .find(']')
        .ok_or_else(|| format!("invalid log string: {s}"))?;
    if level_left > level_right {
        return Err(format!("invalid log string: {s}"));
    }
    let level = parse_log_level(&rest[level_left + 1..level_right]);
    let message = rest[level_right + 1..].trim().to_owned();
    Ok(DiagLogMessage {
        time: time_ms,
        level,
        message,
    })
}

enum LogReader {
    Plain(BufReader<File>),
    Gzip(BufReader<GzDecoder<File>>),
}

impl LogReader {
    fn read_line(&mut self) -> io::Result<Option<String>> {
        match self {
            LogReader::Plain(r) => read_line_lossy(r),
            LogReader::Gzip(r) => read_line_lossy(r),
        }
    }
}

struct LogIterator {
    begin: i64,
    end: i64,
    level_flag: u64,
    patterns: Vec<Regex>,
    file_index: usize,
    reader: Option<LogReader>,
    pending: Vec<LogFile>,
    pre_log: Option<DiagLogMessage>,
    lines_read: usize,
}

impl LogIterator {
    fn open_current(&mut self) -> Result<(), String> {
        let lf = &self.pending[self.file_index];
        let mut f = lf.file.try_clone().map_err(|e| e.to_string())?;
        f.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
        self.reader = Some(if lf.compressed {
            LogReader::Gzip(BufReader::new(GzDecoder::new(f)))
        } else {
            LogReader::Plain(BufReader::new(f))
        });
        Ok(())
    }

    fn next_item<F>(&mut self, is_cancelled: &mut F) -> Result<Option<DiagLogMessage>, String>
    where
        F: FnMut() -> bool,
    {
        if is_cancelled() {
            return Ok(None);
        }
        if self.reader.is_none() {
            if self.pending.is_empty() {
                return Ok(None);
            }
            self.open_current()?;
        }

        loop {
            if is_cancelled() {
                return Ok(None);
            }
            let line_opt = match self.reader.as_mut() {
                Some(r) => r.read_line().map_err(|e| e.to_string())?,
                None => return Ok(None),
            };
            let Some(raw_line) = line_opt else {
                self.file_index += 1;
                if self.file_index >= self.pending.len() {
                    return Ok(None);
                }
                self.open_current()?;
                continue;
            };
            self.lines_read += 1;
            let line = raw_line.trim();
            if self.pre_log.is_none() && line.len() < TIMESTAMP_LAYOUT_LEN {
                continue;
            }
            let item = match parse_log_item(line) {
                Ok(parsed) => {
                    self.pre_log = Some(parsed.clone());
                    parsed
                }
                Err(_) => {
                    let Some(prev) = &self.pre_log else {
                        continue;
                    };
                    DiagLogMessage {
                        time: prev.time,
                        level: prev.level,
                        message: line.to_owned(),
                    }
                }
            };
            if item.time > self.end {
                return Ok(None);
            }
            if item.time < self.begin {
                continue;
            }
            if item.level > LOG_LEVEL_UNKNOWN
                && self.level_flag != 0
                && (self.level_flag & (1u64 << (item.level as u32))) == 0
            {
                continue;
            }
            if !self.patterns.is_empty()
                && !self.patterns.iter().all(|re| re.is_match(&item.message))
            {
                continue;
            }
            return Ok(Some(item));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    #[tokio::test]
    async fn server_info_collects_hardware_system_and_load() {
        let srv = DiagnosticsServer::new(String::new());

        let hw = srv.server_info(SERVER_INFO_TYPE_HARDWARE).await;
        assert!(hw.iter().any(|i| i.tp == "cpu" && i.name == "cpu"));
        assert!(hw.iter().any(|i| i.tp == "memory" && i.name == "memory"));
        assert!(hw.iter().any(|i| i.tp == "net"));
        // Verify sorted by (tp, name).
        assert!(
            hw.windows(2).all(|w| (w[0].tp.as_str(), w[0].name.as_str())
                <= (w[1].tp.as_str(), w[1].name.as_str()))
        );

        let sys = srv.server_info(SERVER_INFO_TYPE_SYSTEM).await;
        assert!(sys.iter().any(|i| i.tp == "system" && i.name == "sysctl"));

        let load = srv.server_info(SERVER_INFO_TYPE_LOAD).await;
        assert!(load.iter().any(|i| i.tp == "cpu" && i.name == "cpu"));
        assert!(load.iter().any(|i| i.tp == "memory" && i.name == "virtual"));
    }

    #[test]
    fn search_log_errors_filters_multiline_gzip_and_batching() {
        // 1. Empty log path returns Go's exact error string.
        let empty = DiagnosticsServer::new(String::new());
        let err = empty.search_log(0, i64::MAX, &[], &[]).unwrap_err();
        assert_eq!(err, "empty log file location configuration");

        // 2. Setup rotated .gz + current .log in temp dir.
        let dir = std::env::temp_dir().join(format!("tidb-rs-diag-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let rotated_gz = dir.join("tidb-2026-01-01.log.gz");
        {
            let f = File::create(&rotated_gz).unwrap();
            let mut gz = GzEncoder::new(f, Compression::default());
            writeln!(
                gz,
                "[2026/01/01 00:00:01.000 +00:00] [INFO] [main.rs:1] [\"older gz msg\"]"
            )
            .unwrap();
            gz.finish().unwrap();
        }

        let log_path = dir.join("tidb.log");
        {
            let mut f = File::create(&log_path).unwrap();
            writeln!(
                f,
                "[2026/01/01 00:01:00.000 +00:00] [INFO] [main.rs:2] [\"hello world\"]"
            )
            .unwrap();
            writeln!(f, "continuation stack line").unwrap();
            writeln!(
                f,
                "[2026/01/01 00:02:00.000 +00:00] [WARN] [main.rs:3] [\"warn hello\"]"
            )
            .unwrap();
            writeln!(
                f,
                "[2026/01/01 00:03:00.000 +00:00] [MYSTERY] [main.rs:4] [\"unknown level\"]"
            )
            .unwrap();
            for i in 0..1030 {
                writeln!(
                    f,
                    "[2026/01/01 00:04:00.{:03} +00:00] [ERROR] [batch.rs:1] [\"err-{i}\"]",
                    i % 1000
                )
                .unwrap();
            }
        }

        let srv = DiagnosticsServer::new(log_path.to_string_lossy().into_owned());

        // Invalid regex returns Err.
        assert!(
            srv.search_log(0, i64::MAX, &[], &["[invalid".to_owned()])
                .is_err()
        );

        // Full window across .gz + .log with level=WARN (UNKNOWN is always kept per Go).
        let t0 = parse_timestamp("2026/01/01 00:00:00.000 +00:00").unwrap();
        let t_mid = parse_timestamp("2026/01/01 00:03:30.000 +00:00").unwrap();
        let batches = srv.search_log(t0, t_mid, &[LOG_LEVEL_WARN], &[]).unwrap();
        let msgs: Vec<_> = batches.into_iter().flatten().collect();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].level, LOG_LEVEL_WARN);
        assert!(msgs[0].message.contains("warn hello"));
        assert_eq!(msgs[1].level, LOG_LEVEL_UNKNOWN);
        assert!(msgs[1].message.contains("unknown level"));

        // Multiline continuation inherits previous timestamp/level + pattern AND matching.
        let batches = srv
            .search_log(
                t0,
                t_mid,
                &[LOG_LEVEL_INFO],
                &["continuation".to_owned(), "stack".to_owned()],
            )
            .unwrap();
        let msgs: Vec<_> = batches.into_iter().flatten().collect();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].level, LOG_LEVEL_INFO);
        assert_eq!(msgs[0].message, "continuation stack line");

        // .gz rotated log file included when window starts at t0.
        let batches = srv
            .search_log(t0, t_mid, &[LOG_LEVEL_INFO], &["older gz".to_owned()])
            .unwrap();
        let msgs: Vec<_> = batches.into_iter().flatten().collect();
        assert_eq!(msgs.len(), 1);
        assert!(msgs[0].message.contains("older gz msg"));

        // Batching (> 1024 messages splits into 2 frames: 1024 + 6).
        let t_err = parse_timestamp("2026/01/01 00:03:59.000 +00:00").unwrap();
        let batches = srv.search_log(t_err, 0, &[LOG_LEVEL_ERROR], &[]).unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), SEARCH_LOG_BATCH_SIZE);
        assert_eq!(batches[1].len(), 6);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn search_log_bare_filename_matches_current_and_rotated_files() {
        let dir =
            std::env::temp_dir().join(format!("tidb-rs-diag-bare-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let rotated_gz = dir.join("tidb-2026-01-01.log.gz");
        {
            let f = File::create(&rotated_gz).unwrap();
            let mut gz = GzEncoder::new(f, Compression::default());
            writeln!(
                gz,
                "[2026/01/01 00:00:01.000 +00:00] [INFO] [main.rs:1] [\"bare gz msg\"]"
            )
            .unwrap();
            gz.finish().unwrap();
        }
        let log_path = dir.join("tidb.log");
        {
            let mut f = File::create(&log_path).unwrap();
            writeln!(
                f,
                "[2026/01/01 00:01:00.000 +00:00] [WARN] [main.rs:2] [\"bare log msg\"]"
            )
            .unwrap();
        }
        // Unrelated file in the same directory must NOT match.
        {
            let mut f = File::create(dir.join("other.log")).unwrap();
            writeln!(
                f,
                "[2026/01/01 00:00:30.000 +00:00] [ERROR] [other.rs:1] [\"should skip\"]"
            )
            .unwrap();
        }

        // Bare filename `"tidb.log"` (empty parent -> `"."`) must match `"tidb.log"` and
        // `"tidb-2026-01-01.log.gz"` without a stray `"./"` prefix breaking `starts_with("tidb")`.
        let mut stream = prepare_search_log_in(Some(&dir), "tidb.log", 0, i64::MAX, &[], &[])
            .expect("bare filename resolution must succeed");
        let mut msgs = Vec::new();
        while let Some(batch) = stream.next_batch(|| false).unwrap() {
            msgs.extend(batch);
        }
        assert_eq!(msgs.len(), 2, "got {msgs:?}");
        assert!(msgs[0].message.contains("bare gz msg"));
        assert!(msgs[1].message.contains("bare log msg"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn search_log_stream_stops_early_when_cancelled() {
        let dir =
            std::env::temp_dir().join(format!("tidb-rs-diag-cancel-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let total_lines = 5_000usize;
        let log_path = dir.join("tidb.log");
        {
            let mut f = File::create(&log_path).unwrap();
            for i in 0..total_lines {
                writeln!(
                    f,
                    "[2026/01/01 00:00:{:02}.{:03} +00:00] [INFO] [s.rs:1] [\"line-{i}\"]",
                    (i / 1000) % 60,
                    i % 1000
                )
                .unwrap();
            }
        }

        let srv = DiagnosticsServer::new(log_path.to_string_lossy().into_owned());
        let mut stream = srv.prepare_search_log(0, i64::MAX, &[], &[]).unwrap();

        let first = stream.next_batch(|| false).unwrap().unwrap();
        assert_eq!(first.len(), SEARCH_LOG_BATCH_SIZE);
        assert_eq!(stream.lines_read(), SEARCH_LOG_BATCH_SIZE);

        // Once cancelled, next_batch returns Ok(None) without reading further lines.
        assert!(stream.next_batch(|| true).unwrap().is_none());
        assert_eq!(stream.lines_read(), SEARCH_LOG_BATCH_SIZE);
        assert!(stream.lines_read() < total_lines / 2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn search_log_exact_batch_multiple_emits_trailing_empty_frame() {
        let dir =
            std::env::temp_dir().join(format!("tidb-rs-diag-exact-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let log_path = dir.join("tidb.log");
        let write_lines = |count: usize| {
            let mut f = File::create(&log_path).unwrap();
            for i in 0..count {
                writeln!(
                    f,
                    "[2026/01/01 00:00:{:02}.{:03} +00:00] [INFO] [s.rs:1] [\"line-{i}\"]",
                    (i / 1000) % 60,
                    i % 1000
                )
                .unwrap();
            }
        };

        let srv = DiagnosticsServer::new(log_path.to_string_lossy().into_owned());

        // 0 matching lines: Go always emits one empty final frame.
        write_lines(0);
        let batches = srv.search_log(0, i64::MAX, &[], &[]).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].is_empty());

        // Exactly 1 * 1024 matching lines: Go emits 1 full frame + 1 trailing empty frame.
        write_lines(SEARCH_LOG_BATCH_SIZE);
        let batches = srv.search_log(0, i64::MAX, &[], &[]).unwrap();
        assert_eq!(batches.len(), 2, "expected 1024 + trailing empty frame");
        assert_eq!(batches[0].len(), SEARCH_LOG_BATCH_SIZE);
        assert!(batches[1].is_empty());

        // Exactly 2 * 1024 matching lines: Go emits 2 full frames + 1 trailing empty frame.
        write_lines(SEARCH_LOG_BATCH_SIZE * 2);
        let batches = srv.search_log(0, i64::MAX, &[], &[]).unwrap();
        assert_eq!(
            batches.len(),
            3,
            "expected 1024 + 1024 + trailing empty frame"
        );
        assert_eq!(batches[0].len(), SEARCH_LOG_BATCH_SIZE);
        assert_eq!(batches[1].len(), SEARCH_LOG_BATCH_SIZE);
        assert!(batches[2].is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_timestamp_rejects_signed_fields() {
        assert!(parse_timestamp("2026/01/01 00:00:00.000 +00:00").is_ok());
        assert!(parse_timestamp("2026/+1/01 00:00:00.000 +00:00").is_err());
        assert!(parse_timestamp("2026/01/+1 00:00:00.000 +00:00").is_err());
        assert!(parse_timestamp("+026/01/01 00:00:00.000 +00:00").is_err());
        assert!(parse_timestamp("2026/01/01 00:00:00.+01 +00:00").is_err());
    }

    #[test]
    fn statvfs_bytes_handles_macos_u32_blocks_and_linux_u64_blocks() {
        // macOS `fsblkcnt_t` is `u32` while `c_ulong` (`fragment_size`/`block_size`) is `u64`.
        let (total_mac, free_mac, avail_mac) = statvfs_bytes(u32::MAX, 200u32, 100u32, 4096u64);
        assert_eq!(total_mac, u64::from(u32::MAX) * 4096);
        assert_eq!(free_mac, 200 * 4096);
        assert_eq!(avail_mac, 100 * 4096);

        // 64-bit Linux uses `u64` for both block counts and block size.
        let (total_lin, free_lin, avail_lin) =
            statvfs_bytes(1_000_000u64, 400_000u64, 300_000u64, 4096u64);
        assert_eq!(total_lin, 4_096_000_000);
        assert_eq!(free_lin, 1_638_400_000);
        assert_eq!(avail_lin, 1_228_800_000);

        // Overflow saturates instead of wrapping.
        let (sat_total, _, _) = statvfs_bytes(u64::MAX, 0u64, 0u64, 4096u64);
        assert_eq!(sat_total, u64::MAX);
    }
}
