# D14.2 slow log、stmt summary、Top SQL（tasks）

本块尚未整体开工；plan digest 已提前移植（spec.md §1，#854），statements summary 已最小移植（spec.md §3，#863），其他块中等 SQL digest 的边界已接上（spec.md §4，#864）。下面是从其他块移交来的条目，开工时并入正式的任务列表。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D00.1）SQL / plan digest：`StatementContext.SQLDigest`、`StatementContext.InitSQLDigest`、`StatementContext.ResetSQLDigest`、`StatementContext.GetPlanDigest`、`StatementContext.SetPlanDigest` 已移植（#854，spec.md §1）；`parser.NormalizeDigest` / `parser.Digest` 一并移植。
- [x] P1-1b （D00.1）`StatementContext.GetResourceGroupTagger`：照 Go 带上 SQL / plan digest（#864，spec.md §4）
- [ ] P1-2 （D07.0）`ResourceGroupTagBuilder.EncodeTagWithKey`：Top SQL 的 resource group tag，需要 digest

## statements summary 最小移植（#863，spec.md §3）

- [x] S-1 v1 map、evicted 列表、读取器（`tidb-observe::stmtsummary`），系统变量的 `SetGlobal`
- [x] S-2 `information_schema.statements_summary` / `_history` 的列定义、规划（`LogicalMemTable`、`PhysicalMemTable`、`StatementsSummaryExtractor`）和执行（`MemTableReaderExec`）
- [x] S-3 `ExecStmt.SummaryStmt`（`FinishExecuteStmt`）、`StmtType`、`SessionVars.StartTime`
- [ ] S-4 未采集的列（spec.md §3.4）：解析时间（D05.3）、内存 / 磁盘（D15.1）、CPU（Top SQL）、RU（N10）、client-go 明细
- [x] S-4a 计划编码（PE-1，slow log 规格 spec.md §5，随 slow log 规格 PR 合入）：PLAN 列。golang/snappy `Encode` / `Decode`、plancodec 的编码与 `DecodePlan`、`EncodeFlatPlan`、`getEncodedPlan`（genHint=false）、`getPlanTree`、`ExecStmt.GetEncodedPlan`；PLAN_HINT（D13.3）与 BINARY_PLAN（PE-2）仍是读取器边界
- [x] S-4b 二进制计划（PE-2，spec.md §5）：BINARY_PLAN 列。`BinaryPlanStrFromFlatPlan`、`binaryDataFromFlatPlan`、`binaryOpTreeFromFlatOps`、`binaryOpFromFlatOp`（含代价与运行时信息）、`plancodec.BinaryPlanDiscardedEncoded`、gogoproto 的 `ExplainData.Marshal`（`labels` 按 Go 打包写出，rust-protobuf 不打包）、`getBinaryPlan`、`ExecStmt.GetBinaryPlan`；代价模型 v1（例外 B5）与分区表读取的分区（D09.12）沿用已有的边界桩，遇到时读该列报 `blocked`；`EXPLAIN FORMAT='binary'` 仍是边界（D10.9）
- [x] SL-1 slow log 写出（spec.md §5.5）：`slowLogEncoder.EncodeEntry`、`newSlowQueryLogger` / `newSlowQueryLogConfig`（`tidb-log` 的 slow sink）；`SlowLogFormat`（加 §5.4 的 `# Blocked_fields:` 行）、`writeSlowLogItem`、`kvExecDetailFormat`、`SlowQueryLogItems`；`SetSlowLogItems`、`CompleteSlowLogItemsForRules`、`SlowLogRuleFieldAccessors` 的 `Setter`（含 `Plan_digest`）；`LogSlowQuery` 的阈值路径（`WRITE_SLOW_LOG` hint、`tidb_enable_slow_log`、阈值、debug 级别强制写）；`recordSet.OnFetchReturned`；服务器把 `StmtExecDetails` 交给会话（`conn.handleStmt`、`executePlanCacheStmt`）；生产调用处 `finish_execute_stmt`（`--new-stack fallback|strict`），在边界停下的语句不写。规则与限流（SL-2）在执行前报 `blocked`（`check_slow_log_boundary`，SL-2 已删除）；`Prev_stmt`（SL-3）列入 `Blocked_fields`。测试：`slow_log_format_matches_go_text`、`uncollected_fields_are_listed_not_written`、`slow_query_reader_ignores_blocked_fields_line`（与 tracker 的 Go 测试 `TestSlowQueryReaderIgnoresBlockedFieldsLine` 用同一条记录）、会话级 `slow_log_entry_is_written_with_threshold_zero`、`blocked_statement_is_not_slow_logged`（`crates/session/tests/slow_log.rs`）
- [ ] S-5 `statements_summary_evicted`、集群表、v2（持久化）

## slow log 与逐字段比较（#855，spec.md §5）

按 spec.md §5.5 的顺序；未采集字段的写法等负责人决定（§5.9）后再做 SL-1。

- [ ] PE-1 计划编码：golang/snappy 的 `Encode`、`plancodec.EncodePlanNode` / `Compress`、`EncodeFlatPlan`、`getEncodedPlan`、`getPlanTree`；summary 的 `PLAN` 解除边界
- [ ] PE-2 二进制计划：`BinaryPlanStrFromFlatPlan` 等、`getBinaryPlan`；summary 的 `BINARY_PLAN` 解除边界
- [ ] WK-1 每周测试中 statements summary 的逐列比较（`tools/weekly/slowlog_match.py` 的 summary 部分）
- [ ] SL-1 slow log 写出：编码器与文件、`SlowLogFormat`、`SetSlowLogItems`、`LogSlowQuery` 的阈值路径、`OnFetchReturned`、`Write_sql_response_total` 的传递、未采集字段的标记
- [ ] WK-2 每周测试中 slow log 的逐字段比较与 `slowlog-expected.json`
- [x] SL-2 `tidb_slow_log_rules` 的匹配、`tidb_slow_log_max_per_sec` 的限流（spec.md §5.5、§5.7）：`PrepareSlowLogItemsForRules`、`updateAllRuleFields`、`mergeConditionFields`、`Match`、`ShouldWriteSlowLog`、`CompleteSlowLogItemsForRules`（跳过生效字段）、各访问器的 `Match`（含 `Plan_digest`）；`golang.org/x/time/rate` 的 `Limiter`（`tidb-base::rate`）、zap 采样核心与 `SampleLoggerFactory`（`tidb-log`）；`LogSlowQuery` 的规则与限流路径；§5.4 的 `SET` 检查（只在 tidb-rs 上执行的 `SET`）与执行前的边界 `check_slow_log_rules_boundary`（集群来的规则照 Go 接受）；删除 SL-1 的 `check_slow_log_boundary`。测试：`adapter_slow_log` 的规则用例（Go `adapter_test.go`、`slow_log_test.go`）、`slow_log_rule_on_uncollected_field_is_rejected`、会话级 `slow_log_rule_decides_which_statements_are_written`、`uncollected_global_slow_log_rule_blocks_statements_before_execution`、`collected_global_slow_log_rule_runs_and_logs`、`rate_limited_slow_log_writes_one_sample_message`；`blocked_statement_is_not_slow_logged` 改用 `SLEEP`（D08.9）的边界
- [x] SL-3 `updatePrevStmt` / `SessionVars.PrevStmt`：`Prev_stmt` 与 `PREV_SAMPLE_TEXT`（spec.md §3.5、§5.5、§5.7）：`ExecStmt.updatePrevStmt`（`FinishExecuteStmt` 中 `LogSlowQuery`、`SummaryStmt` 之后；停在边界的语句不更新）、`SessionVars.prev_stmt`；读取方 `SetSlowLogItems` 的 `Prev_stmt`（不再列入 `Blocked_fields`）、`SummaryStmt` 的 `PREV_SAMPLE_TEXT`、`autoCommitAfterStmt` 的 `previous statement` 注解。测试：会话级 `commit_slow_log_carries_prev_stmt`、`commit_summary_samples_the_previous_statement`、`failed_commit_names_the_previous_statement`。另：集群全局规则引用未采集字段时的 WARN（§5.7），测试 `uncollected_cluster_slow_log_rules_are_warned_once`
