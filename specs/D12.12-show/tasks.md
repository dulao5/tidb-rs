# D12.12 SHOW 语句：tasks

状态截至 2026-12-08：[spec.md](spec.md) 已由维护者确认切片顺序，`SHOW1A`、`SHOW1B`、`SHOW2`、`SHOW3` 已合并，`SHOW4`、`SHOW5` 已完成。

**通用完成条件**：本切片范围内函数 `converge.py` 100%；边界桩在 tracker `data/stubs.tsv` 登记，桩棘轮按规则更新；govec 向量在 arm64 与 amd64（来自 tracker CI）均 0 diff；CI 全绿；PR 正文写明本切片语句数增量（`unsupported → match`）、`PoC replaced:`、`External contract` 与文末 ID 定义；由 Lucky 评审、Maya 合并。

| # | 任务 | 块 | integrationtest 语句数 | Go 行 | 依赖 | 替换 PoC | 完成条件 | 状态 |
|---|---|---|---:|---:|---|---|---|---|
| SHOW1A | 共享 `SHOW` 骨架（`resolveShowStmt`、`LogicalShow`/`PhysicalShow`、`buildShow`/`buildShowSchema`、`ShowBaseExtractor`、`ShowExec` 骨架与动态列宽、路由器）+ `SHOW CREATE {VIEW, SEQUENCE, DATABASE}` | D02.1、D09.0、D09.16、D10.1、D10.2、D10.6、D10.11、D12.12 | 37（`VIEW` 18 + `SEQUENCE` 18 + `DATABASE` 1） | 1,083 | — | none（原型对这 37 条返回 `1235`；`WARNINGS`/`ERRORS`/`VARIABLES` 仍走原型） | `functions.tsv` 中 38 个分块函数（另含 `D02.1` `ShowStmt.NeedLimitRSRow` 及升级 `VS1-28` 已登记的 `LogicalShow.FindBestTask`，共 40 个函数）converge 100%；govec `preprocess`（115）/ `findbest`（3,035）/ `show`（130）0 diff；本地 patched TiKV 混合集群对照一致 | 已完成 |
| SHOW1B | `SHOW CREATE TABLE`（含 `AppendPartitionInfo` 与只读 `NextGlobalAutoID`）+ `SHOW TABLE ... NEXT_ROW_ID` + `tools/ab` `HYPO INDEX` 会话跳过 | D00.3、D06.2、D09.16、D12.12 | 381（`CREATE TABLE` 375 + `NEXT_ROW_ID` 6） | 1,007 | SHOW1A | none | `functions.tsv` 中 41 个函数（`D00.3`: 1、`D06.2`: 28、`D09.16`: 1、`D12.12`: 11）converge 100%；`show_next_row_id.go` 100% govec 文件覆盖；govec `show`（169 条）arm64/amd64 0 diff；桩净减 2（`303 → 301`）；本地 patched TiKV `integrationtest` 对照一致 | 已完成 |
| SHOW2 | 目录与元数据 `SHOW`（`INDEX`、`COLUMNS` + `DESC <tbl>`、`TABLES`、`DATABASES`、`COLLATION`、`CHARSET`、`OPEN TABLES`、`MASTER STATUS`、`PRIVILEGES`、`BUILTINS`）+ 虚拟库注册 | D00.3、D02.2、D04.1、D06.4、D06.6、D08.2、D12.12 | 116（112 可执行，4 视图 `blocked-by:D09.1`）+ 22 `DESC` | ~2,750 | SHOW1B | none | `functions.tsv` 中 46 个函数（`D00.3`: 1、`D04.1`: 1、`D06.4`: 2、`D06.6`: 25、`D12.12`: 17）converge 100%；`metrics_schema.go` 与 `perfschema/init.go` 100% govec 文件覆盖；govec `show`（249 条）arm64/amd64 0 diff；桩净增 0（`434 / 434`）；本地 patched TiKV `integrationtest` 对照一致 | 已完成 |
| SHOW3 | `SHOW [GLOBAL\|SESSION] BINDINGS` + `tools/ab` `SESSION_BINDING` 跳过扩展 + `#933` 未移植 `INFORMATION_SCHEMA` 表 `D06.6` 路由预检 | D06.6、D12.12、D13.2 | 34（25 `GLOBAL` + 9 `SESSION`） | ~140 | SHOW1A | none | `functions.tsv` 中 3 个函数（`D12.12`: `ShowExec.fetchShowBind`、`visibleChecker.Enter`、`visibleChecker.Leave`）converge 100%；`D13.2` `BindInfoSnapshot` 保留非 `deleted` 行、全局 `time_zone` 解码与零延迟刷新；govec `show`（274 条，`+25` `exec_bindings`）arm64/amd64 0 diff；桩净增 0（`423 / 423`）；本地 patched TiKV `integrationtest` 25/25 `SHOW GLOBAL BINDINGS` match、9/9 `SHOW [SESSION] BINDINGS` 按 `SESSION_BINDING` 跳过、`#933` 验证通过 | 已完成 |
| SHOW4 | `SHOW STATS_{HISTOGRAMS, TOPN, LOCKED, BUCKETS}` + `StatsHandle::get_locked_tables` 与增量统计刷新 | D11.1、D11.2、D12.12 | 19 | 319 | SHOW1A | none | `functions.tsv` 中 12 个 `D12.12` 函数（`pkg/executor/show_stats.go`）converge 100%；`DomainStatsReadSnapshot::read_stats_table_locked` 直接 KV 读取 `mysql.stats_table_locked`；govec `show` 新增 `exec_stats` 向量 arm64/amd64 0 diff；桩净增 0；本地 patched TiKV `integrationtest` 19/19 match | 已完成 |
| SHOW5 | `SHOW GRANTS [FOR <user> [USING ...]]` + 语法动作 `Username`/`Rolename`/`UsingRoles`/`ShowStmt#7/#13` + `tools/ab` `SET ROLE` 会话角色跳过与权限重载退避 | D02.2、D04.1、D09.0、D09.16、D12.12 | 8 + 25 `FOR`（31 可直接比对，2 条 `A` 侧独占 `SET ROLE` 跳过） | 406 | SHOW1A | none | `functions.tsv` 中 11 个函数（`D04.1`: 10、`D12.12`: 1）converge 100%；govec `show`（332 条，`+4` `plan_schema`、`+28` `exec_grants`）arm64/amd64 0 diff；桩净增 0；本地 patched TiKV `integrationtest`（`executor/simple` 3/3、`privilege/privileges` 28/30 match + 2 条 `SET ROLE` 跳过，0 mismatch） | 已完成 |

---

## 所用 ID 定义

见 [spec.md 文末 ID 定义](spec.md#所用-id-定义)。
