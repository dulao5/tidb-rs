# Post-S3/S4/S5 Benchmark Report: InfoSchema v2 at 700k Tables (`tidb-rs` vs Go TiDB `v8.5.8`)

- **Date**: `2026-12-24`
- **Host**: `diana-on-leon-vm` (`aarch64`, 10 vCPU, 15 GiB RAM + 8 GiB swap — dev VM; per `specs/D06.3-infoschema/part2-560-spec.md` §4.4, RSS / allocator bytes / scan-time ratios are authoritative, while p99 / max-stall numbers are dev-VM trend references until final dedicated bare-metal/cloud acceptance; `.251` is not used).
- **`tidb-rs` commit**: `ff5d4c57` for §2 (`evict-churn`) & §3 (`ddl-mem-curve`), `098642c1` for §1 (`--mode all`) — both on branch `diana/560-s6-bench-and-spec` (merge-base `cba651a9`, zero production `InfoSchemaV2` logic diff from `cba651a9`; `--release`, `tikv_jemallocator::Jemalloc`, includes S1 `#1435`, S2 `#1439`, S3 `#1441`, S4 `#1442`, S5 `#1444`, D06.5 Phase 3 `#1453`).
- **Go reference**: TiDB `v8.5.8` (`8b857efa2036`, via `go test -c -overlay`).
- **Dataset**: `700,000` tables = `100` DBs × `7,000` tables, 10 columns + 2 secondary indexes (`avg_json_bytes = 6,093 B`), 10% mixed-case (`o != l`) table names, 1% must-load partitioned tables (`7,000` tables), zero-RAM-overhead template-backed in-memory `kv.Storage` / `kv.Snapshot`.

---

## 1. Bounded `512 MiB` Full Suite (`--scales 700000 --cache-mb 512 --mode all`)

### Cold Load, Memory (RSS / Allocator) & Second Reload

| Tables | Cache (MiB) | Engine | Scan Wall (ms) | Build Wall (ms) | Total Wall (ms) | Total CPU (ms) | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | RSS B/tbl | Alloc B/tbl | 2nd Reload (ms) |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 700,000 | 512 | go | 8545.5 | 1245.8 | 9791.3 | 18137.9 | 576.6 | 576.6 | 212.5 | 613 | 300 | 12514.0 |
| 700,000 | 512 | rust | 7137.4 | 316.8 | 7454.2 | 7450.0 | 294.5 | 294.5 | 261.2 | 428 | 390 | 7369.9 |

### Hot Working-Set Memory (`10k` / `50k` Tables Warmed)

| Tables | Cache (MiB) | Phase | Engine | Warm (ms) | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | Go NumGC | Go GC Pause Max (ms) |
|---:|---:|---|---|---:|---:|---:|---:|---:|---:|
| 700,000 | 512 | `warmup_10000` | go | 799.6 | 720.7 | 720.7 | 281.8 | 363 | 0.26 |
| 700,000 | 512 | `warmup_10000` | rust | 441.9 | 370.6 | 370.6 | 338.4 | - | - |
| 700,000 | 512 | `warmup_50000` | go | 3067.9 | 1159.5 | 1159.5 | 559.0 | 368 | 0.26 |
| 700,000 | 512 | `warmup_50000` | rust | 1761.6 | 673.8 | 673.8 | 643.8 | - | - |

### S5 3-Way Meta Scan Comparison (Rust)

| Tables | Avg JSON (B) | (i) Strict AST Wall / CPU (ms) | (ii) Mode B Zero-AST Wall / CPU (ms) | (iii) Raw Fast Wall / CPU (ms) | Mode B Speedup vs Strict | Mode B / Raw Ratio |
|---:|---:|---:|---:|---:|---:|---:|
| 700,000 | 6093 | 24644.0 / 24640.0 | 5224.3 / 5230.0 | 2085.5 / 2080.0 | **4.72x** | 2.51x |

### Incremental `ApplyDiff` DDL Latency (`200` Ops)

| Tables | Cache (MiB) | Engine | Ops | p50 (us) | p99 (us) | Max (us) |
|---:|---:|---|---:|---:|---:|---:|
| 700,000 | 512 | go | 200 | 326.5 | 645.3 | 1695.3 |
| 700,000 | 512 | rust | 200 | 153.8 | 291.8 | 2080.6 |

### Concurrent Query Latency (4 Regimes, `1.5 s`/point, `10k` Hot Set)

| Regime | Readers | Engine | Point QPS | Pt p50 (us) | Pt p99 (us) | Pt p99.9 (us) | Pt Max Stall (ms) | List p50 (us) | List p99 (us) | List Max Stall (ms) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `concurrent_steady_read` | 1 | go | 136,239 | 1.5 | 5.9 | 11.1 | 0.48 | 667.5 | 8497.5 | 27.24 |
| `concurrent_steady_read` | 1 | rust | 491,255 | 0.6 | 1.1 | 6.3 | 0.02 | 248.9 | 327.1 | 0.60 |
| `concurrent_steady_read` | 4 | go | 326,579 | 2.2 | 98.8 | 267.5 | 19.61 | 890.1 | 7499.6 | 19.34 |
| `concurrent_steady_read` | 4 | rust | 1,512,894 | 0.7 | 1.3 | 2.5 | 0.03 | 346.6 | 424.6 | 0.92 |
| `concurrent_steady_read` | 8 | go | 364,126 | 3.2 | 166.2 | 543.1 | 15.69 | 1024.5 | 9039.4 | 27.13 |
| `concurrent_steady_read` | 8 | rust | 1,830,733 | 1.2 | 3.8 | 14.8 | 0.99 | 392.3 | 986.4 | 2.83 |
| `concurrent_reload` | 4 | go | 237,636 | 2.9 | **115.2** | **332.1** | 12.38 | 1079.1 | 5069.1 | 8.64 |
| `concurrent_reload` | 4 | rust | **323,956** | 1.7 | 287.5 | 487.3 | **1.03** | **395.4** | **863.2** | **1.16** |
| `concurrent_ddl` | 4 | go | 219,448 | 3.0 | 176.1 | 417.2 | 20.26 | 1245.3 | 7051.6 | 16.76 |
| `concurrent_ddl` | 4 | rust | 783,015 | 1.7 | 3.8 | 181.6 | 0.92 | 501.2 | 647.0 | 0.89 |
| `concurrent_gc` | 4 | go | 134,828 | 2.8 | 239.9 | 650.5 | 19.81 | 1403.3 | 12094.2 | 22.75 |
| `concurrent_gc` | 4 | rust | 569,272 | 1.5 | 41.5 | 70.1 | 8.32 | 523.1 | 4502.9 | 12.27 |

### `GCOldVersion` Pause Stats (`concurrent_gc` Window)

| Tables | Cache (MiB) | Engine | Calls | Removed | p50 (us) | p99 (us) | Max (ms) |
|---:|---:|---|---:|---:|---:|---:|---:|
| 700,000 | 512 | go | 67 | 68,608 | 1394.0 | 6413.8 | 9.34 |
| 700,000 | 512 | rust | 54 | 55,296 | 1784.0 | 10116.3 | 11.47 |

---

## 2. Over-Capacity SIEVE Eviction Churn (`--mode evict-churn`, `700k` Tables, `50k` Hot Set, `3 s`/point)

| Tables | Cache (MiB) | Hot Set | Readers | Engine | Point QPS | Pt p50 (us) | Pt p99 (us) | Pt p99.9 (us) | Pt Max Stall (ms) | Hit Ratio | Evictions | Cache Entries | VmRSS (MiB) | Alloc (MiB) |
|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 700,000 | 64 | 50,000 | 1 | go | 18,286 | 62.3 | 120.6 | 282.1 | 1.51 | 24.2% | 17,109 | 12,148 | 822.8 | 269.4 |
| 700,000 | 64 | 50,000 | 1 | rust | **28,570** | **37.7** | **58.9** | **75.7** | **0.29** | 16.8% | 30,569 | 8,431 | **341.8** | 292.2 |
| 700,000 | 64 | 50,000 | 4 | go | 48,673 | 71.3 | 410.9 | 1067.2 | 22.40 | 29.3% | 48,865 | 12,149 | 830.3 | 270.2 |
| 700,000 | 64 | 50,000 | 4 | rust | **110,000** | **41.1** | **51.0** | **70.0** | **0.33** | 19.7% | 128,592 | 8,432 | **352.0** | 294.5 |
| 700,000 | 64 | 50,000 | 8 | go | 50,244 | 73.1 | 1672.1 | 4990.3 | 30.59 | 30.7% | 49,730 | 12,153 | 843.0 | 270.4 |
| 700,000 | 64 | 50,000 | 8 | rust | **139,064** | **45.6** | **146.3** | **239.6** | **4.15** | 18.3% | 168,358 | 8,441 | **362.2** | 296.0 |
| 700,000 | 128 | 50,000 | 1 | go | 26,178 | 57.6 | 104.7 | 244.0 | 1.58 | 48.5% | 14,148 | 24,310 | 991.8 | 354.5 |
| 700,000 | 128 | 50,000 | 1 | rust | **36,360** | **36.9** | **44.5** | **50.3** | **0.12** | 33.8% | 26,264 | 16,865 | **407.9** | 358.1 |
| 700,000 | 128 | 50,000 | 4 | go | 68,138 | 5.7 | 373.5 | 905.1 | 28.77 | 54.1% | 43,839 | 24,310 | 1006.0 | 355.7 |
| 700,000 | 128 | 50,000 | 4 | rust | **137,588** | 40.6 | **50.1** | **55.6** | **0.30** | 37.2% | 123,625 | 16,865 | **420.0** | 360.8 |
| 700,000 | 128 | 50,000 | 8 | go | 71,204 | 9.0 | 1412.8 | 3749.4 | 35.96 | 55.1% | 45,516 | 24,309 | 1015.7 | 355.6 |
| 700,000 | 128 | 50,000 | 8 | rust | **175,691** | 43.5 | **136.9** | **216.8** | **1.13** | 36.0% | 162,579 | 16,869 | **428.6** | 363.7 |

**Notes (§2):**
- **Live `Alloc (MiB)` parity**: Go invokes `runtime.GC()` after readers stop (outside the timed window) before sampling `HeapAlloc`, matching Rust jemalloc `stats::allocated` live bytes (`64 MiB`: Go `269.4–270.4` vs Rust `292.2–296.0 MiB`; `128 MiB`: Go `354.5–355.7` vs Rust `358.1–363.7 MiB`). Rust `VmRSS` remains **57–59% lower** (`342–429` vs `823–1,016 MiB`).
- **Entry-capacity accounting difference**: Both engines enforce the exact `64 / 128 MiB` byte cap, but Go's reflection size walk accounts `~5.5 KiB/entry` (`12,148 / 24,310` resident entries), whereas Rust's S3 `TableCommon` estimate accounts `~7.9 KiB/entry` (`8,431 / 16,865` entries, **~30% fewer resident entries**). This biases *against* Rust (2.5–3.5× more evictions/misses), so Rust's QPS, p99, p99.9, max-stall, and RSS wins hold *a fortiori*; however, `Hit Ratio`, `Cache Entries`, `Evictions`, and `Pt p50` (e.g., at `128 MiB` / 4 readers Go's `5.7 us` is a cache hit while Rust's `40.6 us` is a cache miss) are **not** a same-entry-capacity comparison.
- **Minor harness detail**: Rust synchronizes reader goroutines/threads on a start barrier before timing while Go does not (negligible over a 3 s window).

---

## 3. Sustained DDL + 4-Cycle (Reload → GC Drain) Memory Curve (`--mode ddl-mem-curve`, `700k` Tables, `512 MiB`, `10k` Mixed DDL)

| Step | Engine | Elapsed (ms) | Ops/Removed | GC Rounds | p99 (us) | Max (ms) | byName | Resident | pid2tid | Cache | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | RSS B/tbl | Alloc B/tbl |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `00_cold_load` | go | 9089.1 | 700,000 | 0 | 0.0 | 0.00 | 700,730 | 7,000 | 14,000 | 7,730 | 571.9 | 571.9 | 212.4 | 604 | 300 |
| `00_cold_load` | rust | 7834.5 | 700,000 | 0 | 0.0 | 0.00 | 700,763 | 7,000 | 14,000 | 7,763 | 294.1 | 294.1 | 261.2 | 427 | 390 |
| `01_warmup_10k` | go | 883.0 | 10,000 | 0 | 0.0 | 0.00 | 700,730 | 7,000 | 14,000 | 17,630 | 714.3 | 714.3 | 281.7 | 817 | 404 |
| `01_warmup_10k` | rust | 422.6 | 10,000 | 0 | 0.0 | 0.00 | 700,763 | 7,000 | 14,000 | 17,663 | 370.1 | 370.1 | 338.4 | 541 | 505 |
| `02_ddl_wave_1` | go | 497.4 | 2,000 | 0 | 368.6 | 1.10 | 703,230 | 8,500 | 14,010 | 19,130 | 715.1 | 715.1 | 295.7 | 818 | 425 |
| `02_ddl_wave_1` | rust | 297.0 | 2,000 | 0 | 238.7 | 1.48 | 703,263 | 8,500 | 14,010 | 19,163 | 386.4 | 386.4 | 355.6 | 566 | 531 |
| `03_ddl_wave_2` | go | 523.3 | 2,000 | 0 | 384.8 | 1.13 | 705,730 | 10,000 | 14,020 | 20,630 | 715.3 | 715.3 | 309.8 | 818 | 446 |
| `03_ddl_wave_2` | rust | 309.1 | 2,000 | 0 | 236.1 | 0.32 | 705,763 | 10,000 | 14,020 | 20,663 | 402.6 | 402.6 | 372.8 | 590 | 557 |
| `04_ddl_wave_3` | go | 573.1 | 2,000 | 0 | 404.8 | 1.16 | 708,230 | 11,500 | 14,030 | 22,130 | 715.7 | 715.7 | 323.8 | 819 | 467 |
| `04_ddl_wave_3` | rust | 327.4 | 2,000 | 0 | 241.5 | 0.30 | 708,263 | 11,500 | 14,030 | 22,163 | 418.8 | 418.8 | 390.0 | 614 | 583 |
| `05_ddl_wave_4` | go | 582.0 | 2,000 | 0 | 419.7 | 1.18 | 710,730 | 13,000 | 14,040 | 23,630 | 715.9 | 715.9 | 337.9 | 819 | 488 |
| `05_ddl_wave_4` | rust | 358.5 | 2,000 | 0 | 253.0 | 0.42 | 710,763 | 13,000 | 14,040 | 23,663 | 435.2 | 435.2 | 407.3 | 639 | 609 |
| `06_ddl_wave_5` | go | 628.4 | 2,000 | 0 | 438.4 | 1.32 | 713,230 | 14,500 | 14,050 | 25,130 | 726.7 | 726.7 | 352.0 | 836 | 509 |
| `06_ddl_wave_5` | rust | 349.8 | 2,000 | 0 | 249.1 | 0.28 | 713,263 | 14,500 | 14,050 | 25,163 | 451.4 | 451.4 | 424.5 | 663 | 634 |
| `07_ddl_gc_drain` | go | 104.7 | 7,500 | 9 | 17204.0 | 17.20 | 705,730 | 14,500 | 14,050 | 25,130 | 726.7 | 726.7 | 350.9 | 836 | 508 |
| `07_ddl_gc_drain` | rust | 41.3 | 7,500 | 9 | 6201.5 | 6.20 | 705,763 | 14,500 | 14,050 | 20,039 | 451.4 | 451.4 | 384.9 | 663 | 575 |
| `08_cycle_1_reload` | go | 11223.4 | 700,000 | 0 | 0.0 | 0.00 | 1,411,460 | 26,475 | 28,050 | 32,835 | 1340.8 | 1340.8 | 553.1 | 1755 | 811 |
| `08_cycle_1_reload` | rust | 7817.8 | 700,000 | 0 | 0.0 | 0.00 | 1,411,526 | 26,475 | 28,050 | 27,777 | 752.2 | 752.2 | 626.3 | 1114 | 937 |
| `09_cycle_1_gc_drain` | go | 2406.2 | 705,730 | 691 | 7199.0 | 7.36 | 705,730 | 26,475 | 28,050 | 32,835 | 1242.7 | 1339.9 | 468.2 | 1608 | 683 |
| `09_cycle_1_gc_drain` | rust | 2132.9 | 705,763 | 691 | 13476.6 | 23.03 | 705,763 | 26,475 | 28,050 | 7,738 | 718.9 | 751.2 | 377.4 | 1064 | 564 |
| `10_cycle_2_reload` | go | 11764.0 | 700,000 | 0 | 0.0 | 0.00 | 1,411,460 | 38,450 | 42,050 | 40,540 | 1579.6 | 1579.6 | 665.4 | 2113 | 979 |
| `10_cycle_2_reload` | rust | 7646.4 | 700,000 | 0 | 0.0 | 0.00 | 1,411,526 | 38,450 | 42,050 | 15,476 | 742.0 | 751.2 | 616.4 | 1098 | 922 |
| `11_cycle_2_gc_drain` | go | 2656.9 | 705,730 | 691 | 10422.6 | 12.10 | 705,730 | 38,450 | 42,050 | 40,540 | 1351.9 | 1578.7 | 580.6 | 1772 | 852 |
| `11_cycle_2_gc_drain` | rust | 2012.0 | 705,763 | 691 | 13703.2 | 20.20 | 705,763 | 38,450 | 42,050 | 7,738 | 696.7 | 751.2 | 428.5 | 1030 | 640 |
| `12_cycle_3_reload` | go | 11182.4 | 700,000 | 0 | 0.0 | 0.00 | 1,411,460 | 50,425 | 56,050 | 48,245 | 1816.6 | 1816.6 | 779.7 | 2468 | 1150 |
| `12_cycle_3_reload` | rust | 7546.7 | 700,000 | 0 | 0.0 | 0.00 | 1,411,526 | 50,425 | 56,050 | 15,476 | 798.9 | 798.9 | 673.1 | 1183 | 1007 |
| `13_cycle_3_gc_drain` | go | 2407.5 | 705,730 | 691 | 7327.1 | 7.71 | 705,730 | 50,425 | 56,050 | 48,245 | 1703.1 | 1815.7 | 694.6 | 2298 | 1023 |
| `13_cycle_3_gc_drain` | rust | 1212.3 | 705,763 | 691 | 5061.2 | 6.12 | 705,763 | 50,425 | 56,050 | 7,738 | 775.9 | 797.9 | 485.2 | 1149 | 725 |
| `14_cycle_4_reload` | go | 11236.0 | 700,000 | 0 | 0.0 | 0.00 | 1,411,460 | 62,400 | 70,050 | 55,950 | 2035.2 | 2060.4 | 893.0 | 2796 | 1320 |
| `14_cycle_4_reload` | rust | 7196.4 | 700,000 | 0 | 0.0 | 0.00 | 1,411,526 | 62,400 | 70,050 | 15,476 | 849.1 | 849.1 | 723.3 | 1259 | 1082 |
| `15_cycle_4_gc_drain` | go | 2479.0 | 705,730 | 691 | 7597.2 | 8.62 | 705,730 | 62,400 | 70,050 | 55,950 | 1942.7 | 2060.4 | 807.9 | 2657 | 1192 |
| `15_cycle_4_gc_drain` | rust | 1133.5 | 705,763 | 691 | 4275.0 | 4.46 | 705,763 | 62,400 | 70,050 | 7,738 | 800.7 | 848.0 | 535.4 | 1186 | 800 |
| `16_post_gc_warmup_10k` | go | 733.6 | 10,000 | 0 | 0.0 | 0.00 | 705,730 | 62,400 | 70,050 | 65,851 | 1578.2 | 2060.4 | 878.1 | 2111 | 1297 |
| `16_post_gc_warmup_10k` | rust | 380.6 | 10,000 | 0 | 0.0 | 0.00 | 705,763 | 62,400 | 70,050 | 17,639 | 798.9 | 848.0 | 610.8 | 1183 | 913 |

**Notes (§3):**
- **Linear unbounded growth confirmed in both Go v8.5.8 and current Rust**: across cycles 1–4 (`09`/`11`/`13`/`15`), every full reload adds exactly `+11,975` entries to `Resident` (`table_info_resident`: `26,475 → 38,450 → 50,425 → 62,400`) and `+14,000` entries to `pid2tid` (`28,050 → 42,050 → 56,050 → 70,050`) that `GCOldVersion` never removes. Post-drain `Alloc` climbs monotonically every cycle:
  - Rust: `377.4 → 428.5 (+51.1) → 485.2 (+56.7) → 535.4 (+50.2) MiB` (`cycle_4` vs `cycle_2` slope **`+24.9%`**, `~53.5 MiB/cycle`, matching `7,000` retained `TableInfo` × `~7.5 KiB` + `4,975` tombs + `14,000` `pid2tid`).
  - Go: `468.2 → 580.6 (+112.4) → 694.6 (+114.0) → 807.9 (+113.3) MiB` (`cycle_4` vs `cycle_2` slope **`+39.1%`**, `~113.7 MiB/cycle`, combining the same `tableInfoResident`/`pid2tid` leak with Go's un-evicted SIEVE entries below).
- **SIEVE eviction during GC**: Rust's `gc_old_version` proactively evicts collected versions from the SIEVE `table_cache` (returning `Cache` to `7,738` after every cycle drain), whereas Go v8.5.8's `GCOldVersion` (`pkg/infoschema/infoschema_v2.go:489-518`) never touches `tableCache` (`Cache` climbs `7,730 → 25,130 → 32,835 → 40,540 → 48,245 → 55,950 → 65,851`). Part of the Go vs Rust post-drain `Alloc` gap (`807.9` vs `535.4 MiB`) is therefore stale cache entries retained by Go.
- **Constant `+33` virtual table offset**: `tidb-rs` registers 33 more built-in virtual tables (`INFORMATION_SCHEMA` / `METRICS_SCHEMA` / etc.) than Go `v8.5.8`, causing the constant `+33` difference in `byName` (`700,763` vs `700,730`) and cold `Cache` (`7,763` vs `7,730`).
- **v2-only GC drain in Go harness**: `goRunDDLMemCurve` runs `GCOldVersion` only when v2 is enabled (`cache_mb > 0`), which is always active for this `512 MiB` run.
