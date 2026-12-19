# D06.4 table 抽象（tasks）

spec：[spec.md](spec.md)。状态截至 2026-11-14：第 1 部分进行中（本 PR）。

## 第 1 部分：VS1 需要的读取路径（VS1-12）

- [x] T1 `pkg/table`：`Table` / `Index` 接口的读取部分、错误变量、`Type`
- [x] T2 `table/column.go`：列、查找、列值转换、默认值、零值、`FillVirtualColumnValue`
- [x] T3 `tables/tables.go`：`TableCommon`、`TableFromMeta`、`DecodeRawRowData`、`GetChangingColVal`、主键辅助函数、`CanSkip`、restored data、表扫描、`SetPBColumnsDefaultValue`
- [x] T4 `tables/index.go`：`NewIndex`、`Meta` / `TableMeta`
- [x] T5 `util/generatedexpr`、`util.ColumnsToProto`（D00.3，首次需要）
- [x] T6 govec `table` 领域与回放；InfoSchema 改用真正的 `TableFromMeta`
- [x] T7 amd64 向量（tracker#77 CI artifact）

## 第 2 部分（`blocked-by:D06.4`，块完成前移植或改为永久豁免）

tracker 豁免理由写 "D06.4 part 2"。

- [x] 分区表：`tables/partition.go`（A3 `#958`/`#960`/`#963` + `#1158`，77 移植 + 13 `go-exception` = 90/90）；`BuildPartitionTableScanFromInfos` 仅 TiFlash 调用（`plan_to_pb.go:314`），已移交 `DEF.MPP`
- 缓存表：`tables/cache.go`、`tables/state_remote.go`（详细设计与已定方案 A 的 C1–C4 切片见 [cached-table-spec.md](cached-table-spec.md) §2.1、§6）：
  - [x] C1 读侧核心状态机（24 移植 + 11 写路径桩）、无内部 SQL 会话的 `mysql.table_cache_meta` KV 承载、`ImmutableKvCache`、`ControlRuntime` 隔离接线、InfoSchema 生命周期与系统变量/指标同步
  - [x] C2 `get_cache_table`、`CacheTableSnapshot`、`PointGet` / `BatchPointGet` 接线、`WithReturnCommitTS` 契约与 `ReadFromTableCacheCounter`
  - [x] C3 `LogicalUnionScan` / `PhysicalUnionScan` / `UnionScanExec`（`memTableReader`/`memIndexReader`/`memIndexLookUpReader`）缓存表范围与索引扫描、`IndexJoin` 内侧支持及全套 Go 对齐集成测试
  - [x] C4 `#559` 对照 Go TiDB `v8.5.8` 性能基准测试与报告（见 `docs/perf/cached-table-benchmark.md`；9 类查询 × 10k/100k × t=1/t=8 全量 36/36 超越 Go，无需另开列存缓存 spec）
- [x] 临时表：`temptable/*`、`TempTableFromMeta`、`TemporaryTable.*`、`Allocators` 的 `AllocatorContext` — 读侧临时表已按 Go `distsql.go:393-396` 作为 dummy reader 处理（`crates/executor/src/distsql.rs:235-293`），不发 TiKV 请求；其余均为写侧/DDL（`CREATE TEMPORARY TABLE` / `tblsession`），已改标 `X`
- [x] 索引读取辅助函数：`index.GenIndexKey`、`BuildRowcodecColInfoForIndexColumns`、`BuildFieldTypesForIndexColumns`、`TryAppendCommonHandleRowcodecColInfos` 已移植；`getIndexedValue`、`FetchValues`、`fetchIndexRow`、`NeedRestoredData`、`GenIndexValueFromIndex` 经核查均仅由写路径/DDL/Lightning/`mutation_checker` 调用，已标 `go-exception: X`
- [x] 部分索引条件：`ExtractColumnsFromCondition`、`DedupIndexColumns`、`extractColumnsFromExpr` 经核查仅由 DDL 部分索引回填调用（`ddl/index.go:3977,3981`、`ddl/copr/copr_ctx.go`），已标 `go-exception: X`
- [x] `RowWithCols`（0 非测试调用方）、`IterRecords`（仅 `ddl/testutil/testutil.go:88`）：已标 `go-exception: X`
- [x] SHOW COLUMNS：`NewColDesc`、`ColDescFieldNames`（B3-2 SHOW2 已移植）
- [x] 默认值表达式：`EvalColDefaultExpr`、`getColDefaultExprValue` 已保持 `blocked-by:D09.2` 桩并在 `func_blocks.tsv` 移交 `D09.2`

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] P1-1 （D08.12）`GetTimeValue`：列默认值的时间值（`table/column.go` `getColDefaultValue`；改写器的 DEFAULT 也用），需要 parser driver 的 `ValueExpr` 和 `EvalSimpleAst`。它调用的 `getTimeCurrentTimeStamp` 已在 `crates/expression/src/helper.rs` 移植。
  - 第 1 部分：已移植（字符串、`ValueExpr`、`FuncCallExpr` 分支），字符串分支由 govec `table` 的 `time_value` / `default_value` 覆盖；`UnaryOperationExpr` 分支是 `blocked-by:D09.2` 的桩。cast 领域中的 "owned by D06.4" 豁免在块完成时删除。
