# D12.8 merge join 执行器：spec

状态：VSJ-11（tidb-rs#771）实现中，本 spec 随实现一起提交。块：D12.8（ROADMAP L2）；crate `tidb-executor`（N0 rank 14），另改 `tidb-sessionctx` 的两个语句上下文字段（§4.6）。

引用：TiDB `v8.5.8`，路径相对于 `pkg/executor/`，另有说明的除外。

相关：[VS-Join plan](../VS-Join/plan.md) §9.1 决定 2（落盘动作不注册）、决定 3（merge join 执行器放第二期）；[VS-Join tasks](../VS-Join/tasks.md) VSJ-11 一行；[D12.6 spec](../D12.6-hash-join/spec.md)（`joiner`、行容器的内存部分、Core / 外壳的写法）；[D12.7 spec](../D12.7-index-join-exec/spec.md)（同样的切分、builder 接线与路由回退测试）；[N3](../exceptions/N3-A1-concurrency-memory/spec.md)（取消、内存，含 A1）；[mappings.md](../../docs/porting/mappings.md)；CLAUDE.md 规则 14（同步 Core + 外壳）。

## 1. 这个块在 Go 里做什么

### 1.1 内容

| Go 文件 | 本任务移植 | 内容 |
|---|---|---|
| `join/merge_join.go` | 全部 11 个函数 | `MergeJoinExec`（`Open` / `Next` / `Close` / `compare`）与 `MergeJoinTable`（`init`、`finish`、`selectNextGroup`、`fetchNextChunk`、`fetchNextInnerGroup`、`fetchNextOuterGroup`、`hasNullInJoinKey`） |
| `builder.go` | 1 个 | `buildMergeJoin`（:1574-1646） |

函数清单是 `specs/VS-Join/functions.tsv` 中 item 为 VSJ-11 的 12 行，全部移植，没有 `not_ported` 的行。块 D12.8 在 ROADMAP 中的其余部分（`ShuffleMergeJoin` 等）不在本任务。

### 1.2 执行流程（`join/merge_join.go`，逐条与源码核对过）

- **前提**：两个子执行器按连接键有序（升序，`Desc` 时降序）。外侧（outer）是 `LeftOuterJoin` 等的左表、`RightOuterJoin` 的右表；另一侧是内侧（inner）。规划器保证内侧没有过滤条件（builder 检查，§1.3）。
- **`init`**（:85-122，`Open` 调用，先内侧后外侧）：分配子执行器的 chunk（`TryNewCacheChunk`）、按连接键建 `VecGroupChecker`；内侧另建 `RowContainer`，它的内存 / 磁盘 tracker 挂到执行器的 tracker 上（标签 `LabelForInnerTable`），`tidb_enable_tmp_storage_on_oom=ON`（默认）时在会话 tracker 上注册行容器的落盘动作（:100-108）；外侧分配 `filtersSelected`。每侧一个自己的 tracker（标签 -4 / -5），挂到执行器 tracker，记上子 chunk 的大小。
- **`fetchNextChunk`**（:167-176）：读一次子执行器；**先**记 chunk 大小的变化，**再**看 `exec.Next` 的错误；读到 0 行时 `executed = true`。
- **`selectNextGroup`**（:154-165）：取 group checker 的下一组 `[begin, end)`；内侧这组的第一行连接键含 NULL 时整组跳过（`groupRowsSelected` 为空）；否则把组内行号作为 chunk 的 `Sel`。
- **`fetchNextInnerGroup`**（:178-247）：清 `Sel`、重置行容器；跳过连接键含 NULL 的组；当前组到 chunk 末尾、子执行器还没读完时，组可能跨 chunk：组不空就把当前 chunk 交给行容器（`rowContainer.Add`，tracker 退回这个 chunk 的大小），从行容器的空闲表要一个新 chunk，再读子执行器；新 chunk 的第一组与上一组键相同（`SplitIntoGroups` 的返回值）就接着选这组。整组为空时 `goto fetchNext` 重来。最后的组行迭代器：行容器有 chunk 时先遍历行容器，再遍历当前 chunk 的选中行（`multiIterator`）。
- **`fetchNextOuterGroup`**（:249-280）：当前 chunk 的组用完、子执行器没读完时，读下一个 chunk（外连接且外侧没有过滤条件时把 `requiredRows` 传给子 chunk），对过滤条件做一次向量化求值（`filtersSelected`），切组。然后选下一组。外侧的组只在一个 chunk 之内，键相同的行可能分在相邻两个 chunk 的两组里。
- **`Next`**（:327-404）：循环到结果 chunk 满：内侧组用完就取下一内侧组；外侧组用完就取下一外侧组，外侧读完即返回；比较两组当前行的键（`compare`，:406-420，按 `CompareFuncs` 逐键比较，内侧组为空时视为外侧更小 / `Desc` 时更大）。内侧落后：丢掉内侧组；外侧落后：外侧组每行 `OnMissMatch`；键相同：外侧组每行先看过滤结果（不满足就 `OnMissMatch`），再用 `TryToMatchInners` 与整个内侧组匹配；结果 chunk 满且内侧组没匹配完时直接返回，下次 `Next` 从同一外侧行、同一内侧位置接着匹配（`hasMatch` / `hasNull` 保留）。
- **`Close`**（:293-306）：先内侧后外侧 `finish`（:124-152：退回 chunk 的记账、关闭行容器、清空字段），清 `hasMatch` / `hasNull` 与 tracker，最后 `BaseExecutor.Close`。
- **取消与 KILL**：merge join 自己不检查；子执行器的 `exec.Next` 检查（Go 与 Rust 相同）。merge join 没有 goroutine。

### 1.3 builder（`builder.go:1574-1646`）

先建左子执行器、再建右子执行器（任一出错就返回）；`DefaultValues` 为 nil 时按内侧的列数补 NULL；`LeftOuterSemiJoin` / `AntiLeftOuterSemiJoin` 的输出列去掉最后一列（匹配标记列）再算 `markChildrenUsedCols`；`NewJoiner`（外连接时 `RightOuterJoin` 的外侧在右）；建左右两个 `MergeJoinTable`，`RightOuterJoin` 时左表是内侧，否则右表是内侧；内侧有过滤条件时返回 `ErrBuildExecutor`（8118）加说明 "merge join's inner filter should be empty."；最后执行器计数器加一。

### 1.4 调用方与路由

- 生产调用方是 `executorBuilder.build` 对 `*PhysicalMergeJoin` 的分派（builder.go:268）。计划由 D10.3 的物理 join 枚举产生；伪统计信息下主键等值 join 两侧都按主键有序，最便宜的计划就是 merge join。
- 路由（plan §4.1 规则 b）：`precheck.rs` 在 VSJ-07 之前见到 `JOIN` 一律回退原型，所以本任务合入后生产路径上 join 语句仍不进新栈。`--new-stack=off`（默认）整条语句在原型上执行，本任务的代码一行都不运行；`--new-stack=strict` 与会话级测试（直接调新栈）能执行到这里。
- 会话测试 `every_fallback_point_restores_the_session` 原来的 join 用例（主键等值 join）停在执行器 builder 的 D12.0 默认分支；本任务后它在新栈上执行完（新测试 `join_on_the_primary_key_runs_as_a_merge_join`），所以该用例改为没有等值条件的笛卡尔积：计划是 hash join，`buildHashJoin` 尚未接入 builder，仍停在 D12.0（§5.3）。govec findbest / postprocess 的回放只到规划器，不建执行器，没有用例停在这里，`EXPECTED_BLOCKED` 不变。

### 1.5 依赖

全部已移植：`joiner`（D12.6，含 `TryToMatchInners` / `OnMissMatch`）、`RowContainer` 的内存部分（D12.6 的 D01.10 部分）、`VecGroupChecker`（D12.0）、`vectorized_filter`、`CompareFunc` / `get_cmp_function`（D08.4）、`PhysicalMergeJoin`（D10.3 第一期）、读表执行器（D12.1）。

## 2. 函数清单的划分

12 个全部移植（§1.1）。清单外没有随本任务移植的 Go 函数。`ShuffleMergeJoin`（`shuffle.go`）与 IndexMergeJoin 执行器不在本任务（后者见 D12.7 §2.1）。

## 3. 边界桩

| Rust 位置 | Go 位置 | 类型 | 什么时候走到 |
|---|---|---|---|
| `MergeJoinTable::init` 中的注释桩 | `join/merge_join.go:100-108`（`ActionSpill` 与 `FallbackOldAndSetNewAction`） | `glue: blocked-by:D01.10`（只是注释，不返回错误） | 每次打开内侧：落盘动作不注册（§6 第 1 条） |
| `new_joiner`（已有，D12.6） | `join/joiner.go` 的 `leftOuterSemiJoiner` / `antiLeftOuterSemiJoiner` | `blocked-by:D12.6`（VS-Subquery） | 计划是 `LeftOuterSemiJoin` / `AntiLeftOuterSemiJoin` 的 merge join（子查询，规划器在 D09.6 已先停下） |

删除：`builder.rs` 中 `build` 默认分支对 `MergeJoin` 的覆盖（原来落在 `("D12.0", "an executor for this plan")`）。

`check_stub_ratchet.py`：executor 107 → 108，净增的一个就是上表第一行（同 D12.6 `hash_join_v1_core.rs` 的同一注释桩）。

## 4. Go → Rust 的结构映射

### 4.1 文件与类型

| Go | Rust |
|---|---|
| `MergeJoinTable` | `crates/executor/src/join/merge_join_core.rs` 的 `MergeJoinTable` |
| `MergeJoinExec` 的算法状态（`CompareFuncs`、`Joiner`、`IsOuterJoin`、`Desc`、两张表、`hasMatch`、`hasNull`） | 同文件的 `MergeJoinCore` |
| `MergeJoinExec`（`BaseExecutor`、tracker、`Open` / `Next` / `Close`） | `crates/executor/src/join/merge_join.rs` 的 `MergeJoinExec`（持有 `core`） |
| `executorBuilder.buildMergeJoin` | `builder.rs` 的 `build_merge_join`（建子执行器）+ `build_merge_join_from_child_execs`（其余部分，`go-part`） |
| `MergeJoinExec.StmtCtx` | 不保留：builder 写、从来不读 |
| 会话值 `EnableVectorizedExpression`、求值上下文、`MaxChunkSize()` | `MergeJoinCtx`（builder 取值，N2；`max_chunk_size` 在 `Open` 时再读一次，同 Go 在 `init` 里读） |

### 4.2 Core 与外壳的切分（规则 14）

- **Core**（同步、不读子执行器、可单独测试）：分组（`select_next_group`、`fetch_next_inner_group`、`fetch_next_outer_group`）、键比较（`compare`）、`Next` 的匹配与拼接循环（`next_step`）。Go 调 `fetchNextChunk` 的地方，Core 的步骤返回 `GroupStep::NeedChunk`；`Next` 调 `fetchNextInnerGroup` / `fetchNextOuterGroup` 的地方，`next_step` 返回 `NextStep::FetchInnerGroup` / `FetchOuterGroup(requiredRows)`。步骤的断点用私有的阶段枚举记住（`goto fetchNext` 与第二个循环是 `InnerGroupPhase` 的状态），再次调用时从断点接着做。Go 的语句顺序不变。
- **外壳**：持有子执行器与执行器的内存 / 磁盘 tracker，`Open` / `Next` / `Close`；在 Core 返回的地方读子执行器（`fetch_next_chunk`，即 Go 的 `fetchNextChunk`，记账在看错误之前），再调 Core。没有并发、没有 task。

### 4.3 组行迭代器保存为位置（M-ROW）

Go 的 `groupRowsIter` / `childChunkIter` 是持有 chunk 指针的迭代器，跨 `Next` 调用保存。Rust 不保存借用 chunk 的迭代器：`GroupRowsIter` 只记"行容器的 chunk 数、是否接着遍历子 chunk、当前 (chunk, 行)"；用到迭代器的地方用它和行容器、子 chunk 临时造一个 `GroupRows`（实现 `tidb_chunk::iterator::Iterator`，交给 `joiner.try_to_match_inners`），用完把位置写回。遍历的行与顺序与 Go 的 `Iterator4Chunk` / `iterator4RowContainer` / `multiIterator` 相同（单测 `group_rows_walk_the_row_container_then_the_child_chunk`）。

### 4.4 生命周期：`Close` 与 `Drop`

- `Close` 照 Go：内侧 `finish`、外侧 `finish`、清标志与 tracker、`base.close`。`finish` 第二次调用时（再次 `Close`）Go 对 nil 解引用而 panic，Rust 跳过已释放的字段（§6 第 5 条）。
- `Drop`（Rust 独有，N3 §3.5）：语句 future 在 `.await` 中途被取消、没有 `Close` 就丢弃执行器时，把执行器两个 tracker 的用量清零并从语句 tracker 上摘下（不重置 KILL 信号）。行容器与子 chunk 的记账都在执行器 tracker 之下，所以语句 tracker 回到原值（单测 `drop_in_the_middle_releases_the_statement_memory`）。

### 4.5 内存记账（A1）

两侧各自的 tracker 与行容器的 tracker 挂在执行器 tracker 上，执行器 tracker 挂在语句 tracker 上（Go 从会话的 `StmtCtx.MemTracker` 取，Rust 从 `ExecCtx.stmt` 取，M-CTX）。Go 的 `Consume` 超额时在动作链里 panic，Rust 返回错误（8175，文案同 Go），从 `Next` 返回（单测 `memory_quota_exceeded_without_spill`）。

### 4.6 语句上下文的 `TableIDs` / `IndexNames`（`tidb-sessionctx`）

建第二个子执行器（右表的 TableReader）时要往 `StmtCtx.TableIDs` 追加表 ID；此时第一个子执行器已经持有共享的 `StatementContext`（`Arc`），原来的 `stmt_ctx_mut()`（`Arc::get_mut`）会 panic（builder 里原有 TODO："多子节点的 builder 落地前改为内部可变"）。本任务把这两个字段改为加锁的私有字段（`Mutex<Vec<_>>`），通过 `stmt_ctx()` 上的 `append_table_id` / `table_ids_len` / `truncate_table_ids` / `table_ids()`（`index_names` 同理）读写；builder 的读表、IndexReader、IndexLookUp 与点查 / 批量点查的写法随之改，读者（会话的 `ProcessInfo`、测试）改为调用读取方法（拿一份拷贝）。值与 Go 相同；只是写入不再要求独占上下文。

### 4.7 其他映射

- `groupRowsSelected` 拷贝进子 chunk 的 `Sel`（Go 共享同一个切片）；之后不再改它，结果相同。
- `VectorizedFilter` 直接取 chunk（Go 取 `childChunkIter`，遍历同一组行）。
- `NewJoiner` 出错时（两种 semi 变体）写 `b.err` 返回 `None`（Go 在 `NewJoiner` 里 panic）。
- `exec.Next` 的 failpoint `ConsumeRandomPanic`、`testMergeJoinRowContainerSpill` 不移植。

## 5. 测试计划与结果

### 5.1 Rust 单测（实际写的，全部通过）

- `crates/executor/src/join/merge_join_tests.rs`（12 个，mock 子执行器；结果与按定义的嵌套循环结果比较）：
  - `duplicate_keys_and_groups_spanning_chunks`：两侧都有重复键，内侧组跨多个 chunk（进行容器），外侧同键行分在两个 chunk，inner / left outer / right outer / semi / anti semi，三种 chunk 划分，结果 chunk 大小 1、2、3、1024。
  - `null_keys`：两侧 NULL 键（内侧跳过、外侧不匹配），升序与降序，一侧全是 NULL。
  - `empty_sides`：一侧或两侧为空。
  - `outer_filter_and_other_conditions`：外侧过滤条件（不满足的行 `OnMissMatch`）与其他连接条件（`hasMatch` / `hasNull`）。
  - `random_cases_match_nested_loops`：1500 组随机用例（五种连接类型、升降序、两侧随机 chunk 划分、外侧过滤条件、其他条件、结果 chunk 大小），固定种子。实现时做过变异检查（改坏 Core 的分支时测试失败或不终止）。
  - `group_rows_walk_the_row_container_then_the_child_chunk`：组行迭代器先遍历行容器再遍历子 chunk 的选中行（§4.3）。
  - `child_errors_reach_next`：内侧 / 外侧子执行器出错时从 `Next` 返回。
  - `close_in_the_middle_then_reopen`：读一半 `Close`，再 `Open` 从头读出相同结果，tracker 归零。
  - `drop_in_the_middle_releases_the_statement_memory`：读一半直接丢弃，语句 tracker 回到原值（§4.4）。
  - `memory_quota_exceeded_without_spill`：内侧组超过语句额度时返回 8175（§6 第 1 条）。
  - `builder_builds_a_runnable_merge_join`：经 `build_merge_join_from_child_execs` 建出的执行器能执行（含 `RightOuterJoin` 的内外侧交换）。
  - `builder_errors`：计划不是 `PhysicalMergeJoin`；内侧有过滤条件时的 "merge join's inner filter should be empty.: [executor:8118]Failed to build executor"；`LeftOuterSemiJoin` / `AntiLeftOuterSemiJoin` 返回 `blocked-by:D12.6`。
- `crates/executor/src/executor_required_rows_test.rs`：Go 单测 `TestMergeJoinRequiredRows`（executor_required_rows_test.go:718）的移植 `merge_join_required_rows`：`RightOuterJoin` / `LeftOuterJoin` 下外侧子执行器收到的 `requiredRows` 序列与 Go 相同；Go 的另两种连接类型（两个 semi 变体）断言为 `blocked`。计划按 Go `BuildMergeJoinPlan` 的字段直接构造（该构造函数属 D10.1，未移植）。
- `crates/session/src/tests.rs`：`join_on_the_primary_key_runs_as_a_merge_join`（mock 存储里 10 行，主键 inner join 与 left join 在新栈上执行完，结果与 `TableIDs` 正确）；`every_fallback_point_restores_the_session` 的 join 用例改为笛卡尔积（§1.4）。

**没有移植的 Go 单测**（原因）：`join/merge_join_test.go` 的 `TestMergeJoinInDisk`、`TestShuffleMergeJoinInDisk`（落盘，未移植）、`TestVectorizedMergeJoin`、`TestVectorizedShuffleMergeJoin`（要 testkit 存储与 SQL，且涉及 shuffle）；`benchmark_test.go` 的 `BenchmarkMergeJoinExec`（基准）。

### 5.2 govec

不加。merge join 的函数都以执行器状态和子执行器为输入，govec 的生成器里没有可用的域；同 D12.6 / D12.7 的执行器部分，靠单测（含随机差分）与 VSJ-07 / VSJ-12 的端到端验收。

### 5.3 端到端

会话层：`join_on_the_primary_key_runs_as_a_merge_join`（§5.1）。生产路径上由 VSJ-07 放开路由后的验收覆盖（plan §6，TPC-H Q12 选中 MergeJoin）。

## 6. 与 Go 的已知差异

1. **不注册落盘动作**（`merge_join.go:100-108`）：Go 在 `tidb_enable_tmp_storage_on_oom=ON`（默认）时给内侧行容器注册落盘动作，内侧组超过 `tidb_mem_quota_query` 时先落盘、继续执行；Rust 没有移植落盘（VS-Spill），不注册，超额时按 Go 动作链（落盘一环除外）走到取消，返回 8175。与 hash join 同（plan §9.1 决定 2 选 A，hash join 的裁定是 R51）；负责人的决定只点名了 hash join 和 index join，所以 merge join 另登记裁定 R55（待负责人批准）。
2. **组行迭代器保存为位置**（§4.3）：没有可见差异。
3. **`groupRowsSelected` 拷贝进 `Sel`**（§4.7）：没有可见差异。
4. **`Consume` 超额返回错误而不是 panic**（§4.5）：错误码与文案相同。
5. **`finish` 可以调用两次**（§4.4）：Go 第二次 `Close` 会 panic，Rust 第二次是空操作。
6. **`Drop` 释放记账**（§4.4）：Rust 独有。
7. **failpoint 不移植**（§4.7）。
8. **执行器计数器** `ExecutorCounterMergeJoinExec`：执行器的指标（D14.1）未移植，同其他执行器。
9. **`StmtCtx` 字段不保留**（§4.1）。
10. **`DefaultValues == nil` 写成 `is_empty()`**：规划器从不产生非 nil 的空切片，结果相同。
11. **builder 分成两段**（§4.1）：`build_merge_join_from_child_execs` 让测试直接传子执行器（Go 的测试用 mock 计划返回子执行器）。顺序与 Go 相同。
12. **`StmtCtx.TableIDs` / `IndexNames` 加锁**（§4.6）：值相同。

## 7. 已决定的点

### 7.1 需要负责人决定

无（没有宪章第九条 1 的四类事项）。说明：§6 第 1 条的超额行为按 plan §9.1 决定 2（已批复 A）的同一原则处理；该决定与裁定 R51 的文字只写了 hash join / index join，所以 merge join 另登记裁定 R55（`approver = "pending-owner"`），由协调人请负责人批准。

### 7.2 维护者已定（按本 spec 的建议）

1. Core / 外壳的切分按 §4.2，断点用阶段枚举，Go 的语句顺序不变。
2. 组行迭代器保存为位置（§4.3）。
3. 落盘动作不注册，注册点留 `glue: blocked-by:D01.10` 注释桩（§3、§6 第 1 条），stub 基线加一。
4. `StatementContext` 的 `TableIDs` / `IndexNames` 改为内部可变（§4.6），解决多子节点 builder 的共享上下文问题（Join / Union / Apply 都要用）。
5. 不加 govec（§5.2）。
6. 会话回退测试的 join 用例改为笛卡尔积（§1.4）。

## 8. 交给后续任务的注意点

1. VS-Spill 移植行容器落盘时，在 `MergeJoinTable::init` 的注释桩处注册落盘动作，并撤销（或缩小）§6 第 1 条的差异。
2. VSJ-07 放开路由后，端到端验收要覆盖 merge join 的外连接、重复键跨 chunk 与 NULL 键。
3. hash join 接入 builder 后，`every_fallback_point_restores_the_session` 的 join 用例要再换停点。

## 本文所用 ID

- A1：内存记账与配额的设计，并入 N3 spec
- D01.10：落盘容器
- D08.4：比较函数（`CompareFunc`）
- D09.6：子查询的规划
- D10.1：物理算子定义与 task；D10.3：物理 join 枚举
- D12.0：执行器框架与 builder 的分派（含 `VecGroupChecker`）
- D12.1：读表执行器
- D12.6：hash join 执行器与 joiner；D12.7：index join 执行器；D12.8：本块，merge join 执行器
- D14.1：执行器的指标
- N0：crate 分层；N2：会话与语句上下文的设计；N3：并发、取消与错误边界
- R51：偏差台账中 hash join 超额不落盘的裁定
- R55：偏差台账中 merge join 超额不落盘的裁定（待负责人批准）
- VS-Join：多表连接纵向切片；VSJ-07：join 的 EXPLAIN 与路由放开；VSJ-11：本任务；VSJ-12：第二期验收
- VS-Spill、VS-Subquery：承接落盘与子查询 join 的后续命名切片
- M-CTX、M-ROW：`docs/porting/mappings.md` 中的映射规则
- L1 / L2：来源标注的等级（L1 逐行对应；L2 有理由的改写）
