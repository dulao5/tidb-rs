# D08.7 时间函数（tasks）

本块已合并工作项"EXTRACT 与 DATE_ADD / DATE_SUB 表达式函数"（#714）：EXTRACT（第一个 PR，#790，13 个 Go 函数、3 个 PB 签名）与 DATE_ADD / DATE_SUB 一族（第二个 PR，#714，64 个 Go 函数、56 个 PB 签名），见 [spec.md](spec.md) §1–§9（合计 77 / 559 个 Go 函数、59 / 145 个 PB 签名）。

以下规划用 **8 个有序切片 PR（`TIME1`–`TIME8`）** 完成 D08.7 全部剩余工作：按周报集成测试（integrationtest）阻塞 SELECT / EXPLAIN 回退语句数从高到低排序（前 5 项解封 218 条、前 15 项解封 289 条、全量约 314 条），每个切片对应一个内聚函数族并落在独立顶层文件 `crates/expression/src/builtin_time_*.rs` 中。

## 全局协作与工程规则

- **双仓配对 PR**：每个切片在 `tidb-rs-tracker` 与 `tidb-rs` 使用相同分支名提交配对 PR；正式 `amd64` / `arm64` `.jsonl.gz` 向量一律取自 `tidb-rs-tracker` CI artifact，严禁把 `arm64` 本地向量重标为 `amd64`。
- **独立 `timefuncs` 向量域（不碰 `cast.jsonl.gz`）**：所有剩余函数进入新域名 `timefuncs`（`govec/domains/timefuncs.go` + `crates/expression/tests/govec_timefuncs.rs`，见 spec §11），严禁修改 `cast.jsonl.gz` 以防与并行 PR 二进制冲突。
- **严谨碰撞边界**：本系列切片 **禁止修改** `builtin_string`、`builtin_control`、`builtin_info`（含 `builtin_string.go` / `builtin_control.go` / `builtin_info.go` 对应模块）与 `IndexMerge`。
- **顶层文件约束**：因 `tools/expr-gen/gen_pb_sigs.py` 与 `distsql_builtin::gen_tests::scan_expression_sigs` 只扫描 `crates/expression/src/*.rs` 第一层，所有新时间模块必须在顶层（spec §10.2），不可建 `builtin_time/` 子目录。

---

## 切片总览表

| 切片 | 顶层文件 | Go 函数类数 | `builtin_time.go` | `builtin_time_vec.go` | `builtin_time_vec_generated.go` | Go 函数合计 | 消除 D08.3 PB 桩数 | `timefuncs` govec op | 阻塞排序 / 解封语句焦点 |
|---|---|--:|--:|--:|--:|--:|--:|---|---|
| 已合入（#790/#714） | `builtin_time.rs` | 2 | 64 | 13 | 0 | 77 | 59 | `cast` 域 `extract*`/`dateadd*` | `EXTRACT`、`DATE_ADD`/`DATE_SUB` |
| `TIME1` | `builtin_time_literals.rs` | 3 | 10 | 6 | 0 | 16 | 0 | `litbuild` + `timeclone` | 第 1（99 条）：类型化字面量 `DATE/TIME/TIMESTAMP '...'` + `timefuncs` 与非 UTC CI 建基 |
| `TIME2` | `builtin_time_format.rs` | 4 | 19 | 13 | 0 | 32 | 6 | `fmtbuild` + `timeclone` | 第 2 `str_to_date`（47）+ 第 5 `date_format`（21）+ `time_format`/`get_format` |
| `TIME3` | `builtin_time_parts.rs` | 16 | 51 | 35 | 0 | 86 | 16 | `partbuild` + `timeclone` | 第 3 `dayname`（33）+ `year`/`month`/`date`/`day` + 全部日期时间分量提取 |
| `TIME4` | `builtin_time_tz.rs` + `util.rs` | 3 | 22 | 12 | 0 | 34（+1 `P1-1`） | 5 | `tzbuild` + `timeclone` | 第 4 `unix_timestamp`（30）+ `from_unixtime` + `convert_tz` + **`P1-1` `timeZone2int`** |
| `TIME5` | `builtin_time_arith.rs` | 8 | 30 | 18 | 0 | 48 | 7 | `arithbuild` + `timeclone` | `timestampadd`、`timestampdiff`、`timestamp`、`datediff`、`from_days`、`to_days`、`to_seconds`、`last_day` |
| `TIME6` | `builtin_time_addsub.rs` | 3 | 73 | 0 | 60 | 133 | 30 | `addsubbuild` + `timeclone` | `addtime`、`subtime`、`timediff`（100% 覆盖 `builtin_time_vec_generated.go`） |
| `TIME7` | `builtin_time_week.rs` | 8 | 32 | 21 | 0 | 53 | 10 | `weekbuild` + `timeclone` | `week`、`yearweek`、`makedate`、`maketime`、`period_add`、`period_diff`、`sec_to_time`、`time_to_sec` |
| `TIME8` | `builtin_time_clock.rs` | 11 | 52 | 28 | 0 | 80 | 12 | `clockbuild` + `timeclone` | `now`、`curdate`、`curtime`、`utc_*`、`sysdate`、`tidb_*` + D08.7 全块收尾 |
| **剩余小计（`TIME1`–`TIME8`）** | — | **56** | **289** | **133** | **60** | **482（+1）** | **86** | 8 ops + `timeclone` | — |
| **D08.7 总计** | — | **58** | **353** | **146** | **60** | **559** | **145** | — | — |

---

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] `P1-1`（D08.12）`timeZone2int`（`pkg/expression/util.go`）：时间函数用的时区偏移 → **分配至 `TIME4`**（放 `crates/expression/src/util.rs`，更新 `govec/domains/cast_pending_d0812.go:54` 为已移植并通过单元测试及 `timefuncs` `ConvertTz` 回放；不进入 `timefuncsCoverage`）。

## 从 D08.3 继承

- [x] `D08.3-1`（D08.3 第 2 部分）`getSignatureByPB` 中本块签名的 145 个 pb code（`Extract*` 3 个与 `AddDate*` / `SubDate*` 56 个已随 #714 移植，剩余 **86** 个全部为 `Ctor::Base`、`blocked-by:D08.7`）→ **分片消除**：`TIME2`(-6)、`TIME3`(-16)、`TIME4`(-5)、`TIME5`(-7)、`TIME6`(-30)、`TIME7`(-10)、`TIME8`(-12)，合计 `-86`；`distsql_builtin.rs:641` 的 `stubs` 基线从 `237` 递减至 `151`（含其他块合入后实际降至 `97`，`D08.7` 桩归零），并在 `distsql_builtin.rs` 与 `govec_pushdown.rs` 移除 `"(D08.7)"`。

---

## 分切片详细任务清单

### TIME1：类型化时间字面量 + `timefuncs` 领域与非 UTC CI 建基（阻塞 #1：99 条语句，#975 / tracker#247 已合入）

- [x] **T1.1 Rust 实现（`crates/expression/src/builtin_time_literals.rs` + `builtin_time.rs` + `eval/mod.rs`）**
  - 函数类与签名（16 个 Go 函数：`builtin_time.go` 10、`builtin_time_vec.go` 6；0 PB sig）：
    - `dateLiteralFunctionClass` / `builtinDateLiteralSig`（4 方法，`OwnArgs` 处理 0 行 chunk 的 `NO_ZERO_DATE` / `NO_ZERO_IN_DATE` 预检）；
    - `timeLiteralFunctionClass` / `builtinTimeLiteralSig`（4 方法）；
    - `timestampLiteralFunctionClass` / `builtinTimestampLiteralSig`（4 方法，1–2 参兼容）；
    - 共享自由辅助 `isDuration`（放入 `crates/expression/src/builtin_time.rs` `pub(crate)`）。
  - 在 `eval/mod.rs` 新增 `SigExtra::TimeLiteral(Time)` 与 `SigExtra::DurationLiteral(Duration)`；在 `builtin_registry.rs` 注册 `ast::DateLiteral`、`ast::TimeLiteral`、`ast::TimestampLiteral`；确认 `bf.args` 置空及 `UnCacheableFunctions` 行为与 Go 一致。
- [x] **T1.2 `govec` `timefuncs` 建域与 CI 非 UTC 检查**
  - 在 `tidb-rs-tracker` 新增 `govec/domains/timefuncs.go`（`Blocks: ["D08.7"]`, `Gzip: true`）与 `govec/domains/timefuncs_pending.go`：已移植 77 个函数用 `"covered by the cast domain (tidb-rs#714)"` 豁免，其余用待后续切片说明；更新 `govec/domains/cast_pending_d087.go` 把 `"a later part of D08.7"` 改为 `"covered by the timefuncs domain (D08.7 spec §11)"`（确保 `"D08.7"` 后紧跟 `" spec"` 以通过 `coverage_test.go` `citationRe` 校验）。
  - 生成 `litbuild` + `timeclone`（涵盖合法/非法字面量、微秒 fsp 0–6、零日期/部分零日期、`n == 0` chunk、非 Constant `args[0]` panic），取 tracker CI `amd64`/`arm64` `timefuncs.jsonl.gz` 写入 `tidb-rs`。
  - 新增 `crates/expression/tests/govec_timefuncs.rs`，并在 `.github/workflows/ci.yml` 增加 Linux `TZ: America/Sao_Paulo` 步骤同时跑 `govec_timefuncs` 与 `builtin_time*` 单元测试。
- [x] **T1.3 验收**
  - `go test ./govec -run TestBlockCoverage` 通过；`govec_timefuncs` 在 `UTC` 与 `TZ=America/Sao_Paulo` 下 0 differ；会话级 SQL 测试覆盖 `DATE '...'` / `TIME '...'` / `TIMESTAMP '...'`（及 ODBC 写法 `{d/t/ts '...'}`）精确结果与列元数据。

---

### TIME2：日期时间格式化与解析（阻塞 #2 `str_to_date` 47 + #5 `date_format` 21，68+ 条语句，#980 / tracker#251 已合入）

- [x] **T2.1 Rust 实现（`crates/expression/src/builtin_time_format.rs` + `builtin_time.rs`）**
  - 函数类与签名（32 个 Go 函数：`builtin_time.go` 19、`builtin_time_vec.go` 13）：
    - `strToDateFunctionClass`（含 `getRetTp`）→ `builtinStrToDateDateSig`、`builtinStrToDateDatetimeSig`、`builtinStrToDateDurationSig`（注意 `StrToDateDate` 零日期错误在 `evalTime` vs `vecEvalTime` 用 `ErrWrongValueForType` vs `ErrWrongValue`）；
    - `dateFormatFunctionClass` → `builtinDateFormatSig`；
    - `timeFormatFunctionClass` → `builtinTimeFormatSig`（含 `formatTime`、`ArgsFallback::OwnArgs` 处理非 NULL `EvalDuration` 出错时用 `ZeroDuration` 继续与向量 `vecEvalStringByRows` 回退）；
    - `getFormatFunctionClass` → `builtinGetFormatSig`（含 `getFormat`）；
    - 自由辅助 `getExpressionFsp`（放入 `crates/expression/src/builtin_time.rs` `pub(crate)`）。
  - 在 `builtin_registry.rs` 注册 `ast::StrToDate`、`ast::DateFormat`、`ast::TimeFormat`、`ast::GetFormat`。
- [x] **T2.2 PB 下推与下游同步**
  - 重跑 `tools/expr-gen/gen_pb_sigs.py` 消除 **6 个 PB 桩**：`StrToDateDate`、`StrToDateDatetime`、`StrToDateDuration`、`DateFormatSig`、`TimeFormat`、`GetFormat`（`distsql_builtin.rs` 桩计数 `-6`，`237 -> 231`）。
  - 更新 `crates/planner/tests/govec_rewrite.rs:57`：`("D08.7", 14)` → `("D08.7", 12)`（`get_format(date, 'usa')`）。
- [x] **T2.3 向量与测试**
  - `timefuncs` 追加 `fmtbuild` + `timeclone`（覆盖各类 format specifier、非常量 format、非法时间串、`GetFormat` 全 4×5 组合与无效 selector、多种 SQLMode、`NO_ZERO_DATE` 行/向量报错对照）；补会话级 SQL + 列元数据（`flen`/`charset`/`collation`）测试；在 `UTC` 与 `TZ=America/Sao_Paulo` 跑通。

---

### TIME3：星期/月份名与日期时间分量提取（阻塞 #3 `dayname` 33 + Top 15 多项，#997 / tracker#259 已合入）

- [x] **T3.1 `DAYNAME` 多求值类型基础设施（`eval/mod.rs` + `builtin_cast.rs` + tracker 豁免同步）**
  - 按 spec §12.1 为 `SigDesc` 增加可选的 `ImplicitNumericDrivers` 并在 `BuiltinFunc::{eval_int, eval_real, vec_eval}` 支持 `builtinDayNameSig` 的隐式 Int/Real 路径。
  - 在 `RpnNode::Call` 增加 `as_type: Option<EvalType>`（默认 `None`），并在 `BuiltinFunc::{eval_int, eval_real}` 与 `RpnProgram::compile_into`（`eval/mod.rs:1287-1367`）打通 `builtinCastStringAsIntSig`（`can_implicit_eval_int`）与 `builtinCastStringAsRealSig`（`can_implicit_eval_real`）透传（根节点与嵌套子表达式均产出目标 `ETInt`/`ETReal` 列）；更新 `specs/D08.8-cast/spec.md §4.5` 与 `crates/expression/src/builtin_cast.rs:813-817, 854` 注释。
  - 更新 `tidb-rs-tracker` 中 `govec/domains/cast_pending.go:33-34`（`CanImplicitEvalInt` / `CanImplicitEvalReal`）与 `govec/domains/expr_pending.go:77`（`implicitEvalReal`）的 3 条裸 `D08.7` 豁免说明为 `"ported (...): replayed by the timefuncs domain through DAYNAME (D08.7 spec §12.1)"`（不碰 `cast.jsonl.gz` / `expr.jsonl.gz`）。
- [x] **T3.2 Rust 实现（`crates/expression/src/builtin_time_parts.rs`）**
  - 函数类与签名（86 个 Go 函数：`builtin_time.go` 51、`builtin_time_vec.go` 35）：
    - `dayNameFunctionClass` / `builtinDayNameSig`（10 方法：`evalIndex`/`evalInt`/`evalReal`/`evalString` 与 `vecEval*`/`Clone`/`vectorized`）；
    - `monthNameFunctionClass` / `builtinMonthNameSig`；
    - `yearFunctionClass` / `builtinYearSig`、`monthFunctionClass` / `builtinMonthSig`、`quarterFunctionClass` / `builtinQuarterSig`；
    - `dayOfMonthFunctionClass` / `builtinDayOfMonthSig`（同时注册 `ast::Day` 与 `ast::DayOfMonth`）、`dayOfWeekFunctionClass` / `builtinDayOfWeekSig`、`dayOfYearFunctionClass` / `builtinDayOfYearSig`；
    - `weekDayFunctionClass` / `builtinWeekDaySig`、`weekOfYearFunctionClass` / `builtinWeekOfYearSig`（保留 `row` `InvalidZero` vs `vec` `IsZero` 差异）；
    - `hourFunctionClass` / `builtinHourSig`、`minuteFunctionClass` / `builtinMinuteSig`、`secondFunctionClass` / `builtinSecondSig`、`microSecondFunctionClass` / `builtinMicroSecondSig`（全部用 `#[eval_fn(Int, lazy)]` + `OwnArgs` 复刻行吞错与向量 `vecEvalIntByRows`）；
    - `dateFunctionClass` / `builtinDateSig`、`timeFunctionClass` / `builtinTimeSig`（复用 `TIME2` 的 `get_expression_fsp`）。
- [x] **T3.3 PB 下推、向量与测试**
  - 重跑 `gen_pb_sigs.py` 消除 **16 个 PB 桩**：`DayName`、`MonthName`、`Year`、`Month`、`DayOfMonth`、`DayOfWeek`、`DayOfYear`、`WeekDay`、`WeekOfYear`、`Quarter`、`Hour`、`Minute`、`Second`、`MicroSecond`、`Date`、`Time`（`distsql_builtin.rs` `-16`，`231 -> 215`）。
  - `timefuncs` 追加 `partbuild`（外加针对 `CAST(DAYNAME(...) AS SIGNED/UNSIGNED/DOUBLE)`、`WHERE DAYNAME(...)` 的 `dayname` 隐式求值测试）+ `timeclone`；在 `UTC` 与 `TZ=America/Sao_Paulo` 通过。

---

### TIME4：Unix 时间戳、时区转换与 `P1-1` `timeZone2int`（阻塞 #4 `unix_timestamp` 30，#1004 / tracker#260 已合入）

- [x] **T4.1 Rust 实现（`crates/expression/src/builtin_time_tz.rs` + `builtin_time.rs` + `util.rs`）**
  - 函数类与辅助（34 个 D08.7 函数：`builtin_time.go` 22、`builtin_time_vec.go` 12 + `P1-1` 1 个 D08.12 函数）：
    - `unixTimestampFunctionClass` → `builtinUnixTimestampCurrentSig`、`builtinUnixTimestampIntSig`（`OwnArgs`，`AdjustedGoTime(loc)`，吞 `ErrWrongValue` 返 `0`）、`builtinUnixTimestampDecSig`（`OwnArgs`，`GoTime(get_time_zone(ctx))`，吞 `EvalTime` 错）；
    - `fromUnixTimeFunctionClass` → `builtinFromUnixTime1ArgSig`、`builtinFromUnixTime2ArgSig`（`OwnArgs` 保行/向量参数顺序，`with_type_mut` 遵守 N13 修改 string `CAST AS DECIMAL` 精度）；
    - `convertTzFunctionClass`（含 `getDecimal`）→ `builtinConvertTzSig`（含 `convertTz`、`OwnArgs` 区分行吞错与 `InvalidZero()` vs 向量传播参数错、`LazyLock` 静态时区偏移正则）；
    - 自由辅助 `getTimeZone`、`convertTimeToMysqlTime`（放入 `builtin_time.rs` `pub(crate)`）、`goTimeToMysqlUnixTimestamp`、`evalFromUnixTime`、`fieldString`；
    - **`P1-1`**：在 `crates/expression/src/util.rs` 移植 `pub fn time_zone2int(tz: &str) -> i32`（`// go: timeZone2int L1`）。
  - 注册 `ast::UnixTimestamp`、`ast::FromUnixTime`、`ast::ConvertTz`。
- [x] **T4.2 必改下游测试、路由系统变量同步与跟踪更新**
  - 修改 `crates/planner/tests/partition_table.rs:543` 与 `crates/planner/tests/partition_pruning.rs:715`：把占位函数从 `"unix_timestamp(\`ts\`)"` 改为另一个仍未移植块的函数，确保测试继续真实测到 `blocked-by` 延迟错误路径。
  - 将 `"timestamp"` 加入 `IGNORED_SYSVARS`（`crates/poc/session/src/lib.rs:862`）与 `SYNCED_SYSVARS`（`crates/poc/session/src/router/sync.rs:17`），并在 `router/sync.rs:159, 231` 处理 `!sv.has_global_scope()` 的 `SetValue::Default` 回退至 `sv.value.to_owned()`（`"0"`）而非调 `get_global_system_var`。
  - 重跑 `gen_pb_sigs.py` 消除 **5 个 PB 桩**：`UnixTimestampCurrent`、`UnixTimestampInt`、`UnixTimestampDec`、`FromUnixTime1Arg`、`FromUnixTime2Arg`（`distsql_builtin.rs` `-5`，`215 -> 210`）。
  - 更新 `govec_rewrite.rs:57`：`("D08.7", 12)` → `("D08.7", 10)`（`unix_timestamp(g)`）。
  - 更新 `govec/domains/cast_pending_d0812.go:54` 中的 `timeZone2int` 条目为已移植，并勾选本文件 `P1-1`。
- [x] **T4.3 向量与多时区测试**
  - `timefuncs` 追加 `tzbuild`（覆盖 `UTC`、`FixedZone`、`"America/Sao_Paulo"` 夏令时 gap `2018-11-04 00:30:00` 与 overlap `2019-02-17 00:30:00`、`1970-01-01 00:00:01` / `3001-01-18 23:59:59.999999` 界限、各类 `stmtTimeUnixNano`；向量内避开 `"SYSTEM"`）+ `timeclone`。
  - 编写 Rust 单元测试 `convert_tz_and_time_zone2int_offsets` 专项覆盖 `"SYSTEM"`（`load_location("Local")`）、`+14:00` / `-13:59` 边界、无效时区静默 NULL 与 `get_time_zone` 回退，在 `UTC` 与 `TZ=America/Sao_Paulo` CI 下通过。

---

### TIME5：时间戳与天数算术（`TIMESTAMPADD` / `TIMESTAMPDIFF` / `TIMESTAMP` / `DATEDIFF` / `FROM_DAYS` / `TO_DAYS` / `TO_SECONDS` / `LAST_DAY`，#1010 / tracker#262 已合入）

- [x] **T5.1 Rust 实现（`crates/expression/src/builtin_time_arith.rs` + `eval/mod.rs`）**
  - 函数类与辅助（48 个 Go 函数：`builtin_time.go` 30、`builtin_time_vec.go` 18）：
    - `timestampAddFunctionClass` / `builtinTimestampAddSig`（含 `resolveType`）、自由辅助 `addUnitToTime`、`validAddTime`、`validAddMonth`（注意 `time.Local` 与 `MONTH` 调 `core_time::add_date`）；
    - `timestampDiffFunctionClass` / `builtinTimestampDiffSig`；
    - `timestampFunctionClass` / `builtinTimestamp1ArgSig`、`builtinTimestamp2ArgsSig`（`eval/mod.rs` 新增 `SigExtra::Timestamp { is_float: bool }`，复用 `TIME2` `get_expression_fsp`）；
    - `dateDiffFunctionClass` / `builtinDateDiffSig`、`fromDaysFunctionClass` / `builtinFromDaysSig`、`toDaysFunctionClass` / `builtinToDaysSig`、`toSecondsFunctionClass` / `builtinToSecondsSig`（保留 `row` `InvalidZero` vs `vec` 省略差异）、`lastDayFunctionClass` / `builtinLastDaySig`。
  - 注册 8 个 `ast::*` 函数名。
- [x] **T5.2 PB 下推、向量与多时区测试**
  - 重跑 `gen_pb_sigs.py` 消除 **7 个 PB 桩**：`TimestampAdd`、`TimestampDiff`、`DateDiff`、`FromDays`、`ToDays`、`ToSeconds`、`LastDay`（`distsql_builtin.rs` `-7`，`210 -> 203`）。
  - 更新 `govec_rewrite.rs:57`：`("D08.7", 10)` → `("D08.7", 8)`（`timestampdiff(day, g, i)`）。
  - `timefuncs` 追加 `arithbuild`（`TimestampAdd` 避开受宿主 `time.Local` 影响的历史 LMT/DST gap 日与 0001/9999 边界）+ `timeclone`；Rust 单测独立验证 `TimestampAdd` 在当前 `local()` 下对边界及 `TZ=America/Sao_Paulo` DST gap 的 warning/NULL 处理。

---

### TIME6：`ADDTIME` / `SUBTIME` / `TIMEDIFF`（完整覆盖 `builtin_time_vec_generated.go`）

- [x] **T6.1 前置 `upstream-pitfall` 裁定确认**
  - 开立英文 `upstream-pitfall` issue（`#998`）报告 `builtin_{add,sub}_string_and_{duration,string}.vecEvalString`（`builtin_time_vec_generated.go:353, 451, 994, 1092`）在 `isNull` 后追加 `tc.AppendWarning(nil)` 导致 Go 向量路径每行多出一条空 `Warning 1105` 且 `@@warning_count` 翻倍的问题（`SHOW WARNINGS` 不 panic；仅 `govec` warning 序列化会 panic）；登记 `docs/testing/rulings.toml` `R73`，负责人 2026-12-12 裁定采用方案 A（与 Go 行求值路径一致，不追加空 `Warning 1105`；`approver = "zhigang-du"`）。
- [x] **T6.2 Rust 实现（`crates/expression/src/builtin_time_addsub.rs`）**
  - 函数类与签名（133 个 Go 函数：`builtin_time.go` 73、**`builtin_time_vec_generated.go` 全部 60 个**）：
    - `addTimeFunctionClass`（11 签名）、`subTimeFunctionClass`（11 签名）、`timeDiffFunctionClass`（含 `getArgEvalTp`，8 签名）；
    - 9 个自由辅助：`getBf4TimeAddSub`、`getFsp4TimeAddSub`、`strDatetimeAddDuration`、`strDurationAddDuration`、`strDatetimeSubDuration`、`strDurationSubDuration`、`calculateTimeDiff`、`calculateDurationTimeDiff`、`convertStringToDuration`；
    - 轻量 `go-dep` `util/parser.{Number,Space0,Char}` 辅助函数（仅 `builtinAddStringAndStringSig` 逐行版用）。
  - 7 个全空签名与 `AddStringAndString` / `SubStringAndString` 用 `#[eval_fn(..., lazy)]` + `ArgsFallback::OwnArgs`（spec §12.2 A 类）；`AddDateAnd*` / `SubDateAnd*` 与 `AddStringAndString` 保持 B 类 `f.vector()` 差异；注册 `ast::AddTime`、`ast::SubTime`、`ast::TimeDiff`。
- [x] **T6.3 PB 下推、向量与验收**
  - 重跑 `gen_pb_sigs.py` 消除 **30 个 PB 桩**：`NullTimeDiff` + 7 个 `*TimeDiff` + 11 个 `Add*` + 11 个 `Sub*`（`distsql_builtin.rs` `-30`，`203 -> 173`）。
  - `timefuncs` 追加 `addsubbuild` + `timeclone`；检查 `converge.py` 中 `builtin_time_vec_generated.go` 达到 60/60 完全收拢，在 `UTC` 与 `TZ=America/Sao_Paulo` 通过。

---

### TIME7：日历构造、周期与周历函数

- [x] **T7.1 Rust 实现（`crates/expression/src/builtin_time_week.rs`）**
  - 函数类与辅助（53 个 Go 函数：`builtin_time.go` 32、`builtin_time_vec.go` 21）：
    - `makeDateFunctionClass` / `builtinMakeDateSig`；
    - `makeTimeFunctionClass` / `builtinMakeTimeSig`（含 `makeTime`、`getVecIntParam`、`OwnArgs`）；
    - `periodAddFunctionClass` / `builtinPeriodAddSig`、`periodDiffFunctionClass` / `builtinPeriodDiffSig`（含 `validPeriod`、`period2Month`、`month2Period`、`errors::errIncorrectArgs`）；
    - `secToTimeFunctionClass` / `builtinSecToTimeSig`（用 `tidb_base::gostd::conv::f64_to_u64` + `format_float`）、`timeToSecFunctionClass` / `builtinTimeToSecSig`；
    - `weekFunctionClass` / `builtinWeekWithModeSig`、`builtinWeekWithoutModeSig`（含 `DefaultWeekFormatMode` 与 `OwnArgs`）；
    - `yearWeekFunctionClass` / `builtinYearWeekWithModeSig`、`builtinYearWeekWithoutModeSig`。
  - 注册 8 个 `ast::*` 函数名。
- [x] **T7.2 下游解锁、系统变量同步、PB 下推与测试**
  - **移除 `crates/planner/src/util/null_misc.rs:701-704` 中 4 个 `week_*` / `yearweek_*` `BLOCKED` 条目**并跑通单元测试。
  - 将 `"default_week_format"` 加入 `IGNORED_SYSVARS`、`SYNCED_SYSVARS` 与 `tools/ab/src/mysqltest.rs:512`（`affects_results`）。
  - 重跑 `gen_pb_sigs.py` 消除 **10 个 PB 桩**：`MakeDate`、`MakeTime`、`PeriodAdd`、`PeriodDiff`、`SecToTime`、`TimeToSec`、`WeekWithMode`、`WeekWithoutMode`、`YearWeekWithMode`、`YearWeekWithoutMode`（`distsql_builtin.rs` `-10`，`173 -> 163`）。
  - `timefuncs` 追加 `weekbuild`（覆盖不同 `default_week_format`、NULL mode、无效/零日期、`IsZero` vs `InvalidZero`、正负越界小时）+ `timeclone`，在 `UTC` 与 `TZ=America/Sao_Paulo` 通过。

---

### TIME8：语句时钟、`SYSDATE`、TiDB TSO / Staleness 与全块收尾

- [x] **T8.1 跨 crate 胶水与前置 issue**
  - 开立 `upstream-pitfall` issue 记录 `builtinTiDBBoundedStalenessSig.Clone` 返回 `&builtinTidbParseTsoSig{}` 的 Go typo（`builtin_time.go:6787-6791`）；Rust 保留正确的 `clone_from_base` 克隆类型。
  - `crates/kv/src/txn.rs` 添加 `pub fn extract_logical(ts: u64) -> i64`（`// go-dep: client-go oracle.ExtractLogical L1`）。
  - `crates/sessionctx/src/variable/expr_vars.rs`、`crates/sessionctx/src/expropt/sessionvars.rs` 与 `crates/session/src/sessionexpr.rs`（`SessionView` / `ExprSessionVars` / `StaticExprSessionVars`）补齐 `get_system_var("tidb_current_ts")`（`vars.state.txn_ctx.start_ts`）与共享 `StmtCtx` `Arc<Mutex<StmtCache>>` 句柄的 `StmtSafeTSCacheKey`（确保同语句规划期与执行期的不同 `SessionView` 共享同一 `SafeTS` 缓存）。
  - `crates/expression/src/builtin.rs:425` `required_optional_eval_props()` 补充 `builtinTiDBBoundedStalenessSig`（`SessionVarsPropReader | KVStorePropReader`）与 `builtinTiDBCurrentTsoSig`（`SessionVarsPropReader`）。
  - 路由与系统变量对接：`crates/poc/session/src/router/precheck.rs:48-54, 432-438` 在 `Walker::expr` 对 `Expr::FuncCall` `name == "tidb_current_tso"` 置 `self.reads_tidb_current_ts = true`（补 `router/tests.rs` 单测）；将 `"tidb_sysdate_is_now"` 加入 `IGNORED_SYSVARS`、`SYNCED_SYSVARS` 与 `tools/ab/src/mysqltest.rs:512`（`affects_results`）。
- [x] **T8.2 Rust 实现（`crates/expression/src/builtin_time_clock.rs`）**
  - 函数类与辅助（80 个 Go 函数：`builtin_time.go` 52、`builtin_time_vec.go` 28）：
    - `nowFunctionClass`（注册 `ast::Now`、`CurrentTimestamp`、`LocalTime`、`LocalTimestamp`）→ `builtinNowWithArgSig`（`OwnArgs`，`NOW(NULL)` 返非 NULL）、`builtinNowWithoutArgSig`；
    - `currentDateFunctionClass`（`Curdate`、`CurrentDate`）→ `builtinCurrentDateSig`；
    - `currentTimeFunctionClass`（`CurrentTime`、`Curtime`）→ `builtinCurrentTime0ArgSig`、`builtinCurrentTime1ArgSig`（`OwnArgs`）；
    - `utcDateFunctionClass` / `builtinUTCDateSig`、`utcTimeFunctionClass` / `builtinUTCTimeWithArgSig` / `builtinUTCTimeWithoutArgSig`、`utcTimestampFunctionClass` / `builtinUTCTimestampWithArgSig`（`OwnArgs`，保持行/向量 NULL 差异）/ `builtinUTCTimestampWithoutArgSig`；
    - `sysDateFunctionClass` / `builtinSysDateWithFspSig` / `builtinSysDateWithoutFspSig`（`tidb_sysdate_is_now = false` 时读 `gostd::time::now().in_loc`）；
    - `tidbParseTsoFunctionClass` / `builtinTidbParseTsoSig`（注意 `local()`→`location(ctx)`）、`tidbParseTsoLogicalFunctionClass` / `builtinTidbParseTsoLogicalSig`（`#[eval_fn(Int, novec)]`）、`tidbBoundedStalenessFunctionClass` / `builtinTiDBBoundedStalenessSig`（`#[eval_fn(Time, lazy)]` + `ArgsFallback::OwnArgs`，逐行 `handle_invalid_time_error` + 延迟读 `GetStmtMinSafeTime` vs 向量原样错误 + 预读 `GetStmtMinSafeTime`）、`tidbCurrentTsoFunctionClass` / `builtinTiDBCurrentTsoSig`（`#[eval_fn(Int, novec)]`）；
    - 7 个自由辅助：`GetStmtTimestamp`、`evalNowWithFsp`、`evalUTCTimestampWithFsp`、`GetStmtMinSafeTime`、`CalAppropriateTime`、`calAppropriateTime`、`getFspByIntArg`。
- [x] **T8.3 向量、PB 收尾与规划器对接**
  - 重跑 `tools/expr-gen/gen_pb_sigs.py` 消除最后 **12 个 PB 桩**：`NowWithArg`、`NowWithoutArg`、`CurrentDate`、`CurrentTime0Arg`、`CurrentTime1Arg`、`UTCDate`、`UTCTimeWithArg`、`UTCTimeWithoutArg`、`UTCTimestampWithArg`、`UTCTimestampWithoutArg`、`SysDateWithFsp`、`SysDateWithoutFsp`（`distsql_builtin.rs` `-12`，`163 -> 151`，D08.7 桩归零）。
  - 删除 `crates/expr-pushdown/src/distsql_builtin.rs:126` 桩注释中的 `, D08.7` 以及 `distsql_builtin.rs:636` 与 `crates/expr-pushdown/tests/govec_pushdown.rs:720` 中的 `"(D08.7)"`。
  - 在 `crates/planner/tests/govec_rewrite.rs:390` 为 `es::new_eval_context` 设定 0 参 `es::with_current_time(Arc::new(|| Ok(unix(1700000000, 0))))`（对齐 `govec/domains/rewrite.go:176`），并从 `EXPECTED_BLOCKED` 中移除 `("D08.7", ...)`（8 → 0）。
  - `timefuncs` 追加 `clockbuild`（`<clock>` 仅掩码 `tidb_sysdate_is_now = false` 的 `SysDate*` 非 NULL 值；`NOW`/`CURRENT_*`/`UTC_*`/`UNIX_TIMESTAMP()` 通过多组 `stmtTimeUnixNano` 与 TZ 精确比对；覆盖 `TiDB*` 与 `tso` / `SafeTS` 上下文）+ `timeclone`。
- [x] **T8.4 D08.7 全块正式闭环**
  - 运行全量收敛：`python3 scripts/converge.py --block D08.7 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv crates/expression/src/builtin_time*.rs` 确认 `559/559`（0 missing, 0 extra, 0 duplicated）。
  - 在 `tidb-rs-tracker` 清空 `timefuncs_pending.go`、`go test ./govec -run TestBlockCoverage` 全绿、`parts.py scan --write` 移除 `data/stubs.tsv:84` 的 `D08.7` 行（`-1`）、将 `D08.7` 写入 `data/blocks_done.tsv`。
  - 在 `tidb-rs` 确认 `scripts/check_stub_ratchet.py`（`expr-pushdown: 1` 在第 126 行仍有其余块时保持 `0` 差值）、`check_one_translation.py`、`check_layers.py`、`check_model_mutability.py`、`check_rulings.py` 全绿，并在 `UTC` 与 `TZ=America/Sao_Paulo` 双时区跑通全量测试。
