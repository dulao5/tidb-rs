# D14.0：tasks

- [x] T1 crate `tidb-execdetails`（rank 4）、layers.toml
- [x] T2 依赖：client-go detail 类型、tdigest、`gostd::math` 的 `Sin`/`Asin`/`Min`/`Max`（M-FMA）
- [x] T3 `execdetails.go`：ExecDetails、SyncExecDetails、P90、Percentile、RuntimeStats、RuntimeStatsColl、TiFlash 统计、FormatDuration
- [x] T4 `opt_trace.go`：优化器 trace 与 JSON
- [x] T5 govec `execdetails` 领域与回放；反证
- [x] T6 `tracing/util.go`：移植 5 个（spec §3.4），6 个改归 `X`（spec §4 第 1 条）；`injectTraceClient` 标注 L3（issue #1555）
- [x] T7 `MergeTiFlashRUConsumption`：改归 `DEF.MPP`，随 MPP / TiFlash 客户端（spec §4 第 2 条，issue #1555）
- [x] T8 D00.1 的后续：`StatementContext` 接入 `SyncExecDetails` / `RuntimeStatsColl`、`GetExecDetails`、`ResetForRetry` 重置 exec details；`DistSQLContext`（还要等 D07.2）
