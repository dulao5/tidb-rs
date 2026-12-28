# Block `D06.6` Specification: Virtual Tables (`INFORMATION_SCHEMA`, `PERFORMANCE_SCHEMA`, `METRICS_SCHEMA`)

Status: **Draft for review** (reviewer: Lucky)  
Reference baseline: Go TiDB **v8.5.8** (`8b857efa2`)  
Block scope: `D06.6` (`110` functions in `data/func_blocks.tsv`: `58` already converged, `52` remaining)  
Paired follow-up block: `D10.11` (`buildMemTable` allowlist removal after `D06.6` closes)

---

## 1. Current State & Complete Inventory

`D06.6` owns the virtual schema table definitions, cluster topology helpers, and `PERFORMANCE_SCHEMA` row-retrieval helpers across 6 Go files:

| Go file | Total | Matched | Remaining | Notes |
|---|---:|---:|---:|---|
| `pkg/infoschema/metrics.go` | 6 | 6 | 0 | Converged (`SHOW2`) |
| `pkg/infoschema/metrics/metrics.go` | 2 | 2 | 0 | Converged |
| `pkg/infoschema/metrics_schema.go` | 8 | 8 | 0 | Converged (`SHOW2`) |
| `pkg/infoschema/perfschema/init.go` | 1 | 1 | 0 | Converged (`SHOW2`) |
| `pkg/infoschema/cluster.go` | 5 | 4 | 1 | `GetInstanceAddr` (already implemented in `session.rs:4122` as `// glue:`) |
| `pkg/infoschema/perfschema/tables.go` | 19 | 16 | 3 | `perfSchemaTable.{getRows,IterRecords}`, `dataForRemoteProfile` |
| `pkg/infoschema/tables.go` | 69 | 21 | 48 | See §1.1 breakdown |
| **Total** | **110** | **58** | **52** | **3 active `D06.6` stubs in `tidb-rs`** |

### 1.1 Breakdown of the 52 Remaining `D06.6` Functions

1. **Already implemented in `tidb-rs`, needing `// go:` tags / minor extraction (`18` functions)**:
   - `pkg/infoschema/cluster.go:151` `GetInstanceAddr` — already implemented at `crates/session/src/session.rs:4122` (`SessionCore::get_instance_addr`, `L2`: the Security Enhanced Mode check is the shared function `tidb_executor::glue::hides_instance_details`).
   - `pkg/infoschema/tables.go:1017` `GetTableTiDBHotRegionsHistoryCols` — already implemented at `crates/infoschema/src/memtables.rs:2257` (`L1`).
   - `pkg/infoschema/tables.go:1100` `GetTableTiKVRegionPeersCols` — already implemented at `crates/infoschema/src/memtables.rs:2354` (`L1`).
   - `pkg/infoschema/tables.go` in `crates/executor/src/cluster_info.rs` (**11 functions**, currently `// glue: D06.6`):
     - `ServerInfo.isLoopBackOrUnspecifiedAddr` (`:1811`)
     - `ServerInfo.ResolveLoopBackAddr` (`:1821`)
     - `GetClusterServerInfo` (`:1840`)
     - `FormatTiDBVersion` (`:1912`)
     - `GetPDServerInfo` (`:1935`)
     - `getMicroServiceServerInfo` (`:2019`)
     - `isTiFlashStore` (`:2099`)
     - `isTiFlashWriteNode` (`:2108`)
     - `GetStoreServerInfo` (`:2118`)
     - `FormatStoreServerVersion` (`:2185`)
     - `FilterClusterServerInfo` (`:2732`)
   - `pkg/infoschema/tables.go` in `crates/executor/src/memtable_reader.rs:2130` (**3 functions**):
     - `FetchClusterServerInfoWithoutPrivilegeCheck` (`:2629`, already implemented as `// glue:`)
     - `serverInfoItemToRows` (`:2681`, extract inline loop from `fetch_cluster_server_info_without_privilege_check`)
     - `getServerInfoByGRPC` (`:2699`, extract inline `diag.fetch_server_info` call)
   - `pkg/infoschema/tables.go:2423` `infoschemaTable.IterRecords` — 1-line no-op (`return Ok(())`, `L1`) on `infoschemaTable` in `crates/infoschema/src/memtables.rs`.

2. **Thin cluster-info wrappers to extract/port in `crates/executor/src/cluster_info.rs` (`6` functions)**:
   - `GetTiDBServerInfo` (`:1885`) — extract from `get_cluster_server_info` (`cluster_info.rs:408-420`).
   - `GetTSOServerInfo` (`:2010`) — 1-line wrapper calling `get_micro_service_server_info(..., "tso")`.
   - `GetSchedulingServerInfo` (`:2015`) — 1-line wrapper calling `get_micro_service_server_info(..., "scheduling")`.
   - `getEtcdMembers` (`:2086`) — extract from `get_pd_server_info` (`cluster_info.rs:172`).
   - `GetTiFlashStoreCount` (`:2193`) — counts non-write TiFlash stores over `get_store_server_info`.
   - `GetTiFlashServerInfo` (`:2616`) — filters `get_store_server_info` to `"tiflash"` (returns `ErrUnsupportedOp` if `disaggregated_tiflash` is set).

3. **New read-side virtual-table data providers (`6` functions + `15` `INFORMATION_SCHEMA` table schemas)**:
   - `pkg/infoschema/tables.go:2253` `SysVarHiddenForSem` (`sys_var_hidden_for_sem`; the privilege check is `tidb_executor::glue::sees_restricted_sys_vars`).
   - `pkg/infoschema/tables.go:2265` `GetDataFromSessionVariables` (`L1`): iterates `variable::get_sys_vars()`, skips `sys_var_hidden_for_sem`, resolves each via `get_session_or_global_system_var`, returns `[VARIABLE_NAME, VARIABLE_VALUE]` rows (shared by both `INFORMATION_SCHEMA.SESSION_VARIABLES` and `PERFORMANCE_SCHEMA.SESSION_VARIABLES`).
   - `pkg/infoschema/tables.go:2285` `GetDataFromSessionConnectAttrs` (`L1`): reads `SessionManager::get_con_attrs(user)` (already implemented in `crates/server/src/session_mgr.rs:827`), sorts keys per connection ID, emits `(PROCESSLIST_ID, ATTR_NAME, ATTR_VALUE, ORDINAL_POSITION)` (shared by `PERFORMANCE_SCHEMA.SESSION_CONNECT_ATTRS` and `PERFORMANCE_SCHEMA.SESSION_ACCOUNT_CONNECT_ATTRS`).
   - `pkg/infoschema/perfschema/tables.go:236` `perfSchemaTable.getRows`
   - `pkg/infoschema/perfschema/tables.go:290` `perfSchemaTable.IterRecords`
   - `pkg/infoschema/perfschema/tables.go:307` `dataForRemoteProfile`

4. **`infoschemaTable` write-path mutation methods (`4` functions) & `VirtualTable` dummy struct (`18` functions)** — see Decision D2:
   - `infoschemaTable.{WritableConstraint,AddRecord,RemoveRecord,UpdateRecord}` (`:2468,2483,2488,2493`)
   - `VirtualTable.{Cols,VisibleCols,HiddenCols,WritableCols,DeletableCols,FullHiddenColsAndVisibleCols,Indices,DeletableIndices,WritableConstraint,RecordPrefix,IndexPrefix,AddRecord,RemoveRecord,UpdateRecord,Allocators,Meta,GetPhysicalID,Type}` (`:2526-2611`)

### 1.2 Remaining `INFORMATION_SCHEMA` Tables (`78/93` ported -> `93/93`)

In `crates/infoschema/src/memtables.rs`, `ALL_GO_INFORMATION_SCHEMA_TABLES` lists all `93` Go v8.5.8 tables; `78` are already registered (`68` base + `10` auto-generated `CLUSTER_*` tables via `cluster::init`). The remaining `15` are:

| Category | Tables (`15`) | Go v8.5.8 Runtime Behavior | Plan in `D06.6` |
|---|---|---|---|
| MySQL-compat empty virtual tables (`12`) | `COLUMN_STATISTICS`, `EVENTS`, `FILES`, `GLOBAL_STATUS`, `GLOBAL_VARIABLES`, `OPTIMIZER_TRACE`, `PARAMETERS`, `PLUGINS`, `ROUTINES`, `SESSION_STATUS`, `TABLESPACES`, `TRIGGERS` | Unexported `table*` constants in `pkg/infoschema/tables.go:77-120`; not matched in `executor/builder.go:buildMemTable` switch, fall through to `TableScanExec` over `infoschemaTable.IterRecords` -> **always 0 rows** | Register exact Go column schemas + `tableIDMap` IDs in `memtables.rs`; executor returns 0 rows (`TableScanExec` / empty `MemTableReaderExec`) |
| Session variables (`1`) | `SESSION_VARIABLES` (`TableSessionVar`) | `executor/infoschema_reader.go:191` -> `infoschema.GetDataFromSessionVariables(ctx, sctx)` | Register schema + ID in `memtables.rs`; port `SysVarHiddenForSem` + `GetDataFromSessionVariables` and wire `infoschema_reader.rs` |
| Index usage (`2`) | `TIDB_INDEX_USAGE`, `CLUSTER_TIDB_INDEX_USAGE` | `executor/infoschema_reader.go:233-236` -> `pkg/statistics/handle/usage/indexusage` (permanently `X` per `D12.13` spec & `infoschema_reader.rs:2766-2767`) | Register schema + ID in `memtables.rs` (`CLUSTER_TIDB_INDEX_USAGE` auto-generated by `cluster::init`); keep `SELECT` blocked with `blocked("X", ...)` before `open()` (see Decision D3) |

### 1.3 Active `D06.6` Stubs to Eliminate (`3` -> `0`)

Once all `93/93` `INFORMATION_SCHEMA` tables are registered in `TABLE_NAME_TO_COLUMNS`, all three `D06.6` stubs are removed:
1. `crates/planner/src/core/preprocess.rs:1125` (`blocked("D06.6", "information_schema table")`) + `is_unported_information_schema_table` helper in `crates/infoschema/src/memtables.rs:3245`.
2. `crates/poc/session/src/router/precheck.rs:284` (`Reason::Blocked("D06.6")` for `SHOW COLUMNS/INDEX/CREATE TABLE FROM information_schema.<unported>`).
3. `crates/executor/src/builder.rs:692` (`blocked("D06.6", "SHOW TABLES/TABLE STATUS FROM information_schema ...")`) — unlocks `SHOW TABLES FROM information_schema` and `SHOW TABLE STATUS FROM information_schema` on the new stack!

---

## 2. Architecture & Layer Placement (`layers.toml` / `N0`)

Per `layers.toml`, `tidb-infoschema` (rank 9) stays free of `tidb-store` (rank 11), `tidb-domain` (rank 12), `tidb-executor` (rank 14), `tidb-session` (rank 15), and `tidb-server` (rank 16):

- **`tidb-infoschema` (rank 9)**:
  - All `93` `INFORMATION_SCHEMA` table schemas and `tableIDMap` IDs in `crates/infoschema/src/memtables.rs` (including `GetTableTiDBHotRegionsHistoryCols` & `GetTableTiKVRegionPeersCols` `L1`).
  - `infoschemaTable.IterRecords` (`L1`), and read-side `VirtualTable` handling per Decision D2.
- **`tidb-executor` (rank 14)**:
  - `crates/executor/src/cluster_info.rs`: tags all `11` existing `// glue: D06.6` helpers + extracts the `6` thin wrappers (`GetTiDBServerInfo`, `GetTSOServerInfo`, `GetSchedulingServerInfo`, `getEtcdMembers`, `GetTiFlashServerInfo`, `GetTiFlashStoreCount`).
  - `crates/executor/src/memtable_reader.rs`: tags `FetchClusterServerInfoWithoutPrivilegeCheck` + extracts `serverInfoItemToRows` and `getServerInfoByGRPC`.
  - `crates/executor/src/infoschema_reader.rs`: wires `INFORMATION_SCHEMA.SESSION_VARIABLES` (`GetDataFromSessionVariables`, `SysVarHiddenForSem`) and the `12` empty `INFORMATION_SCHEMA` virtual tables (zero-row retriever) while keeping `TIDB_INDEX_USAGE` / `CLUSTER_TIDB_INDEX_USAGE` fenced with `blocked("X", ...)` before `open()`.
  - `crates/executor/src/perfschema_reader.rs` (new, Slice 2): reuses `GetDataFromSessionVariables` and implements `GetDataFromSessionConnectAttrs`, `perfSchemaTable.{getRows,IterRecords}`, `dataForRemoteProfile` (calling `DiagStorage::http_get_node` for TiKV/PD HTTP `/debug/pprof/...`), and the flamegraph decoder (`pkg/util/profile`, `343` LOC in Go, on-demand `D00.3` per Constitution §4.4, decoding gzipped `google.perftools.profiles.Profile` via `flate2` + minimal `prost::Message` struct without adding native `pprof` to `tidb-executor`).
- **`tidb-session` (rank 15) & `tidb-server` (rank 16)**:
  - `crates/session/src/session.rs:4122`: tags existing `SessionCore::get_instance_addr` with `// go: pkg/infoschema/cluster.go GetInstanceAddr L2`.
  - `SessionContext` (`N0` interface inversion in `crates/executor/src/glue.rs`): exposes `collect_local_cpu_profile(duration)` and `collect_local_heap_profile()` callbacks wired from `tidb-server`'s existing `pprof_http` CPU sampler and jemalloc heap dumper (no new crate edges).

---

## 3. Decisions Needed Before Implementation

### Decision D1 — `PERFORMANCE_SCHEMA` Profile Tables (`13` tables) & `pkg/util/profile` (`D00.3`)

`pkg/infoschema/perfschema/tables.go:getRows` dispatches `16` non-empty tables:
- `3` session tables: `session_variables`, `session_connect_attrs`, `session_account_connect_attrs` (all data already exists in `SessionVars` and `SessionManager::get_con_attrs`).
- `4` Go-runtime-only TiDB profile tables: `tidb_profile_mutex`, `tidb_profile_allocs`, `tidb_profile_block`, `tidb_profile_goroutines` (no Go runtime on `tidb-rs`; HTTP `/debug/pprof/{mutex,allocs,block,goroutines}` already return HTTP `404` under owner ruling `R11`).
- `2` local TiDB profile tables: `tidb_profile_cpu`, `tidb_profile_memory` (`tidb-rs` already has a shared CPU sampler and jemalloc heap profiler in `tidb-server`).
- `7` remote profile tables via `dataForRemoteProfile`: `tikv_profile_cpu`, `pd_profile_{cpu,memory,mutex,allocs,block,goroutines}` (`DiagStorage::http_get_node` already supports TiKV/PD HTTP with cluster TLS).

Options:
- **Option 1A (Recommended)**: Port `pkg/util/profile` (`flamegraph.go` + `profile.go`, `343` LOC, on-demand `D00.3`) into `tidb-executor` (using existing `flate2` + `prost` + `tidb_base::texttree`, zero new third-party crates).
  - `session_variables`, `session_connect_attrs`, `session_account_connect_attrs`, and the `17` empty `PERFORMANCE_SCHEMA` tables match Go v8.5.8 1:1.
  - `tidb_profile_cpu` & `tidb_profile_memory` use the existing CPU sampler and jemalloc heap profiler via `SessionContext` callbacks; `tikv_profile_cpu` & all `6` `pd_profile_*` tables fetch live remote profiles via `dataForRemoteProfile` + `DiagStorage::http_get_node` and render Go-identical flamegraph/goroutine rows.
  - For the `4` Go-runtime-only tables (`tidb_profile_{mutex,allocs,block,goroutines}`): return Go-format error `"cannot retrieve <name> profile"` (matching `pkg/util/profile/profile.go:94` when `pprof.Lookup(name) == nil`, consistent with `R11` and requiring no new divergence ruling).
- **Option 1B**: Port only `session_variables` / `session_connect_attrs` / `session_account_connect_attrs` / `17` empty tables in `D06.6`, and keep all `13` `*_profile_*` tables returning `blocked("D00.3", ...)` (or `R11` error for the 4 Go-only ones). Simpler S2, but leaves `tikv_profile_cpu` / `pd_profile_*` / `tidb_profile_{cpu,memory}` unavailable and defers `dataForRemoteProfile`.

### Decision D2 — `infoschemaTable` Write Methods (`4`) & `VirtualTable` Dummy Methods (`18`)

In Go `pkg/infoschema/tables.go`:
- `infoschemaTable.{WritableConstraint,AddRecord,RemoveRecord,UpdateRecord}` (`:2468,2483,2488,2493`) and `VirtualTable.{WritableConstraint,AddRecord,RemoveRecord,UpdateRecord}` (`:2566,2581,2586,2591`) are `table.Table` write/mutation methods returning `nil` / `table.ErrUnsupportedOp`. `D06.4` spec §1.2 deliberately omits mutation methods from `tidb-infoschema::table::Table` on the read-only node.
- `VirtualTable` (`type VirtualTable struct{}` at `:2523-2613`) is a Go dummy struct embedded only by `perfSchemaTable` (`perfschema/tables.go:118`) so `perfSchemaTable` satisfies Go's `table.Table` interface; `perfSchemaTable` overrides `11` of the `14` read-side methods itself (all already ported as `// go: perfSchemaTable.* L1`), inheriting only `RecordPrefix`, `IndexPrefix`, and `Allocators` (currently `// glue: VirtualTable.*` at `crates/infoschema/src/perfschema/tables.rs:225-238`).

Options:
- **Option 2A (Recommended)**:
  - Reclassify the `8` write-path `table.Table` mutation methods (`infoschemaTable.{WritableConstraint,AddRecord,RemoveRecord,UpdateRecord}` and `VirtualTable.{WritableConstraint,AddRecord,RemoveRecord,UpdateRecord}`) to **`X`** (write-path `table.Table` methods omitted per `D06.4` spec §1.2).
  - Tag the `3` inherited `VirtualTable.{RecordPrefix,IndexPrefix,Allocators}` methods (or provide a small `pub struct DummyVirtualTable` implementing all `14` read-side `VirtualTable.*` methods as `L1` in `crates/infoschema/src/memtables.rs`, ~45 LOC, so every read-side method has a real `// go:` marker and zero read-side functions are reclassified to `X`).
- **Option 2B**: Reclassify all `18` `VirtualTable.*` methods + `4` `infoschemaTable` write methods (`22` total) to `X` as Go interface-embedding / write-path boilerplate.

### Decision D3 — `TIDB_INDEX_USAGE` & `CLUSTER_TIDB_INDEX_USAGE` Schema Registration

- **Option 3A (Recommended)**: Register `TableTiDBIndexUsage` (and auto-generated `ClusterTableTiDBIndexUsage`) schemas + IDs in `crates/infoschema/src/memtables.rs` so `INFORMATION_SCHEMA` has all `93/93` tables for `SHOW TABLES FROM information_schema`, `SHOW TABLE STATUS FROM information_schema`, `DESC`, and `SHOW CREATE TABLE`, while keeping `SELECT` / `EXPLAIN ANALYZE` on both tables returning `blocked("X", ...)` before `open()` (already enforced at `crates/executor/src/builder.rs:4272` for `CLUSTER_TIDB_INDEX_USAGE` and matching `D12.13` spec `infoschema_reader.rs:2766-2767`). This eliminates all `3` `D06.6` stubs cleanly.
- **Option 3B**: Keep `TIDB_INDEX_USAGE` / `CLUSTER_TIDB_INDEX_USAGE` unregistered (leaving `SHOW TABLES FROM information_schema` missing 2 tables vs Go v8.5.8).

---

## 4. Two-Slice Delivery Plan

### Slice 1 (`D06.6-S1`): `INFORMATION_SCHEMA` 93/93 + Cluster-Info Convergence + `SESSION_VARIABLES`
- Register all `15` remaining `INFORMATION_SCHEMA` table schemas & IDs in `crates/infoschema/src/memtables.rs` (`93/93` total).
- Remove `is_unported_information_schema_table` and all `3` `D06.6` stubs (`preprocess.rs:1125`, `poc/session/src/router/precheck.rs:284`, `executor/src/builder.rs:692`); unlock `SHOW TABLES / TABLE STATUS FROM information_schema` (updating existing `blocked-by:D06.6` router tests to assert real Go-matching behavior).
- Port `SysVarHiddenForSem` (`L2`), `GetDataFromSessionVariables` (`L1`), and `infoschemaTable.IterRecords` (`L1`); wire `INFORMATION_SCHEMA.SESSION_VARIABLES` and the `12` empty virtual tables in `build_mem_table` / `infoschema_reader.rs` (keeping `TIDB_INDEX_USAGE` / `CLUSTER_TIDB_INDEX_USAGE` fenced with `blocked("X", ...)` before `open()`).
- Tag all `18` already-implemented `D06.6` functions (`GetInstanceAddr`, `GetTableTiDBHotRegionsHistoryCols`, `GetTableTiKVRegionPeersCols`, `11` `cluster_info.rs` helpers, `3` `memtable_reader.rs` helpers) and extract the `6` thin wrappers (`GetTiDBServerInfo`, `GetTSOServerInfo`, `GetSchedulingServerInfo`, `getEtcdMembers`, `GetTiFlashServerInfo`, `GetTiFlashStoreCount`).
- Handle `VirtualTable` + `infoschemaTable` write methods per Decision D2.
- **Estimated size**: ~700–900 LOC (`tidb-rs`) + paired tracker PR.

### Slice 2 (`D06.6-S2`): `PERFORMANCE_SCHEMA` Runtime Retrieval + `D06.6` Close-Out
- Port `GetDataFromSessionConnectAttrs` (`L1`) and `perfSchemaTable.{getRows,IterRecords}` (`L1`/`L2`).
- Per Decision D1: port `dataForRemoteProfile` (`L1`) + `pkg/util/profile` (`flamegraph.go` + `profile.go`, on-demand `D00.3`) and wire `SessionContext` local CPU/heap profile callbacks from `tidb-server`.
- Allow `PERFORMANCE_SCHEMA` tables through `build_mem_table` (`crates/planner/src/core/logical_plan_builder.rs`) and `memtable_reader.rs` (also prepares `D10.11` close-out).
- Close `D06.6` in `data/blocks_done.tsv` (`0` missing, `0` extra, `0` `D06.6` stubs, `0` allowlist).
- **Estimated size**: ~600–850 LOC (`tidb-rs`) + paired tracker close-out PR.

---

## 5. Verification Plan

1. **Unit tests**:
   - `tidb-infoschema`: schema parity checks for all `15` newly registered `INFORMATION_SCHEMA` tables (column names, types, lengths, charsets, table IDs matching Go `tableNameToColumns` & `tableIDMap`), `93/93` table count check, `VirtualTable` & `infoschemaTable.IterRecords`.
   - `tidb-executor`: `GetDataFromSessionVariables`, `GetDataFromSessionConnectAttrs` (ordering, `same_account` filter, empty attrs), `cluster_info` extracted helpers (`GetTiDBServerInfo`, `GetTSOServerInfo`, `GetSchedulingServerInfo`, `GetTiFlashServerInfo`, `GetTiFlashStoreCount`), `pkg/util/profile` flamegraph tree & `ParseGoroutines` golden tests, `dataForRemoteProfile` mock HTTP server tests (order preservation, missing status addr warning, error warning).
   - `tidb-session` & `poc-session`: end-to-end `SELECT * FROM information_schema.session_variables`, all `12` empty `INFORMATION_SCHEMA` tables, `SHOW TABLES / TABLE STATUS FROM information_schema`, `DESC information_schema.triggers`, `SELECT * FROM information_schema.tidb_index_usage` (`1235` `blocked-by:X`), and `SELECT * FROM performance_schema.{session_variables,session_connect_attrs,session_account_connect_attrs,events_statements_summary_by_digest,tidb_profile_*}`.
2. **Policy & tracker checks**:
   - `cargo fmt --check $(tools/first-party.sh)`, `cargo clippy --no-deps $(tools/first-party.sh) --all-targets --locked -- -D warnings`, all `scripts/check_*.py` (lowering `stub_ratchet.tsv` as `D06.6` stubs drop to 0).
   - `parts.py scan/report/check`, `tracker.py check`, `check_blocks_done_converge.py --base-ref origin/main`, `govec go vet && go test ./... -run TestBlockCoverage`.
3. **Live mixed-cluster differential E2E vs Go TiDB v8.5.8**:
   - Compare `SHOW TABLES FROM information_schema` (all 93 names), `SHOW TABLE STATUS FROM information_schema`, `DESC` / `SELECT` on the `12` empty tables, `SELECT * FROM information_schema.session_variables` & `performance_schema.session_variables`, `performance_schema.session_connect_attrs` / `session_account_connect_attrs` (with client connect attrs), and `performance_schema.{tidb_profile_cpu,tidb_profile_memory,tikv_profile_cpu,pd_profile_cpu,pd_profile_goroutines}` against live Go v8.5.8 + PD + TiKV.
