# tidb-rs 工程方法、进度定位、技术负债与性能规划

> 基线：tidb-rs `origin/main` 88f5c060、tidb-rs-tracker `origin/main` 8c03b80（2026-12-10）。
> 两个仓库：**tidb-rs**（Rust 代码、spec、规则、CI）和 **tidb-rs-tracker**（Go 侧分析数据、govec 向量、进度数据和 Pages）。

## 1. 总原则

- **Go v8.5.8 就是规格，连 bug 一起**（`CONSTITUTION.md` 第 1 条）。只有安全或数据正确性问题可以偏离：上游 v8.5.8 之后已修的，移植修复并标 `go-fix`；没修的，实现正确行为，开 `upstream-pitfall` issue，记一条 ruling。
- **复现到的错行/panic（Art. 9.3）**：在 v8.5.8 上实测复现、且 MySQL 或 Go 另一条路径是对的，经维护者确认、评审无异议即可修，登记 `divergence` ruling，approver 为负责人，日报汇总。警告/元数据/文本差异、有争议的、涉及性能或与 TiKV/TiFlash/Go TiDB 交互的，必须由负责人决定。
- **进度只按一个口径算**：新栈在 strict 模式下运行、结果与 Go 相同的语句（Rule 15）。

## 2. 如何分析 Go TiDB v8.5.8

| 步骤 | 工具 / 产物 | 说明 |
|---|---|---|
| 锁定参考树 | `tidb-reference.lock`、`scripts/tidb-reference.sh` | 记录 tag、commit、tarball sha256；解出只读树到 `~/.cache/tidb-rs/tidb-v8.5.8`；CI 用 `--check` 校验。client-go/PD 版本由 `client-go-reference.sh` 从 go.mod 推出 |
| 函数清单 | tracker `cmd/inventory` → `data/go_funcs.tsv` | `pkg/` 下 28,214 个函数/方法，含行号、行数、是否生成代码 |
| 覆盖映射 | `cmd/covmap` → `tests.tsv / features.tsv / cov_status.tsv` | 每个 Go 测试覆盖哪些函数 |
| 引用图 | `cmd/refgraph` → `work/go_refs.tsv`（18 万条边，生成物不入库）、`data/go_file_refs.tsv`（入库） | 静态引用；接口分派记为 `iface` 边 |
| 分块 | `scripts/blocks/rules.py` + `assign.py` → `data/blocks.tsv`（109 块）、`func_blocks.tsv` | 每个函数恰好属于一个块（2k–10k 行 Go）；大文件按函数拆；逻辑规则的方法归规则所在块 |
| 块依赖与分层 | `deps.py` → `block_edges.tsv`；`layers.py` | P1–P5 的 84 个块构成一个强连通分量，所以没有无环的移植顺序：按阶段推进，先接口、其余用边界桩 |
| 平台差异 | `scripts/go_fma_sites.py` → `go_fma_sites.tsv` | gc 在 arm64 上融合 FMA、amd64 不融合；映射规则 M-FMA / M-F2I |
| 基线升级演练 | `docs/porting/sync-drill-8.5.x.md`、`tools/sync-drill` | v8.5.8 → release-8.5：4,607 个已移植函数中 39 个变了，估 5–6 人日；建议每两个补丁版本升一次 |

**溯源标记**（`docs/porting/provenance.md`）：文件头 `//! go-file:`，函数 `// go: <Sym> L1|L2 (原因)`，另有 `go-fix:`、`go-exception:`、`glue:` 等。
- **L1**：业务逻辑忠实移植；Go 语言层面的模式（goroutine、channel、GC、panic 控制流）按约 30 条全局映射规则 M-* 替换（`docs/porting/mappings.md`）。判据：“换掉这些模式后，Go 的单元测试不改断言就能通过”。
- **L2**：Rust 风格重写，必须写理由。**L3**：同源替换，必须有 ADR（例如 client-rust 替代 client-go）。
- **收敛检查** `scripts/converge.py --block <B>`：范围内每个 Go 函数要么有标记，要么登记为桩或“不移植”。spec 里记录 “matched n/n, missing 0, extra 0”。
- **一个 Go 符号只有一份翻译**：`scripts/check_one_translation.py`，已有重复列在允许表里，只减不增。

## 3. govec：从 Go 提取真实行为

**是什么**：tracker 里一个独立 Go 模块，直接链接 TiDB v8.5.8 源码（同一 commit），用生成的输入调用真实 Go 函数，把实际输出记成 JSONL 向量。不是插桩，是直接调 API 的测试夹具。

- **输入来源**：从 Go 测试里抄来的用例表（`cmd/minelits` 提取字面量）、边界值、固定种子的随机用例。
- **记录格式**：首行是头（domain、commit、go 版本、GOARCH、seed、记录数、fixes），之后每行 `{op, args, out, err, warnings, src}`；panic 记为 `{"name":"panic"}`。
- **领域（domain）**：约 65 个已提交向量的领域，如 decimal、time、json、cast、timefuncs、findbest、explain、logicalrules、joinreorder、aggexec、plancache、ranger、pointget。每个新的函数族建自己的领域（例如时间函数 `timefuncs`、即将开始的 JSON 函数用独立领域），避免互相冲突。
- **自检**：`TestBlockCoverage`（块内每个函数要么被覆盖、要么有合法豁免）、`TestTargetsDiffer`（amd64/arm64 差异必须逐条登记理由）、`TestRehomedListedInTasks`（转交给别的块的函数必须出现在对方的 tasks.md）。
- **双平台**：amd64 和 arm64 各一份向量；amd64 向量必须来自 CI 产物，不能把 arm64 的改名冒充。
- **Rust 侧消费**：`.gz` 原样复制到 `crates/<crate>/tests/vectors/v8.5.8/<target>/`，回放测试 `tests/govec_<domain>.rs` 按 `target_arch` 选文件，逐条比对；被阻塞的记录数逐块钉死。
- **时区**：CI 另用 `TZ=America/Sao_Paulo` 跑时间相关回放，防止 Go `time.Local` 泄漏造成假一致。
- **上游修复**：`govec/fixes/` 链接打了补丁的模块副本，使 `go-fix` 项记录的是修复后的行为。

## 4. 领域、广度与深度

**领域分类（D 编号）**：D00 接口与上下文、D01 类型与编码、D02 解析器、D03 协议、D04 权限、D05 会话与变量、D06 元数据、D07 KV/DistSQL、D08 表达式、D09 逻辑优化、D10 物理优化与代价、D11 统计、D12 执行器、D13 plan cache/binding/hint、D14 可观测性、D15 资源控制；另有 `DEF.MPP`（TiFlash/MPP）、`EXC.B`（弃用/非默认路径）、`X`（不移植）。

**广度——阶段 P1–P5**（`specs/ROADMAP.md`）：

| 阶段 | 块数 | Go 行数 | 内容 |
|---|--:|--:|---|
| P1 基础 | 22 | 5.4 万 | 常量、类型、编码、上下文、sysvar、表达式核心 |
| P2 读路径 | 11 | 4.0 万 | |
| P3 优化器 | 29 | 7.8 万 | |
| P4 执行器 | 14 | 4.7 万 | |
| P5 外围 | 13 | 6.3 万 | |
| X 不移植 | — | 16.2 万 | DDL、写路径、ANALYZE 等 |

**深度——纵向切片（vertical slice）**：从协议到 TiKV 打通一类真实语句，只移植该类语句需要的函数，其余用边界桩。已完成 VS1（点查 + 单表扫描）、VS2（sysbench 只读）、VS-Join（TPC-H）等；后续命名切片：VS-Spill、VS-StaleRead、VS-NonPrepCache、VS-HashJoinV2、VS-Rollup-Window、VS-PocDomain-Retire 等。

**波次（wave）**：按每周 integrationtest 中被阻塞语句数排优先级，把一个大块切成若干小 PR。例：D08.6 字符串函数 Wave 1（STR1–STR4b，已完成）、D08.7 时间函数 TIME1–TIME8（TIME3 已合并，4–8 待提）。

**结构规则**：
- **分层**（`layers.toml`，N0）：每个块只属于一个 crate，crate 只能依赖更低 rank。
- **Rule 13**：PoC 冻结，每个新栈 PR 写明 `PoC replaced:`。
- **Rule 14**：重算子拆成同步 `*Core` + 并发外壳。
- **Rule 15**：同时开放的块 ≤ 15；每个切片以收尾结束——涉及的块要么完成，要么剩余函数指派给一个具名的后续切片。

**边界桩**：`tidb_base::blocked("Dxx.y", …)` 返回 1235 + `blocked-by:<块>`。桩分临时（所等的块完成时必须消失）、永久（有例外或“不移植”决定）、委托（同集群的 Go TiDB 处理，如 DDL）。`scripts/check_stub_ratchet.py` 计数代码中的 `blocked-by` 调用点（当前 365；tracker `stubs.tsv` 另有登记数 266，口径不同），只许下降。

## 5. 新任务如何规划：spec → PR → QA

```
选题 → spec（spec-only PR）→ 切片 PR 对（tracker + tidb-rs）→ 单人评审 → CI 门禁 → 按序合并 → QA（ab / 每晚 / 每周）→ 收尾登记
```

1. **选题**：skill `find-next-block` 读 ROADMAP、当前切片的 tasks.md、tracker 的 `blocks_done.tsv / block_parts.tsv / block_edges.tsv / stubs.tsv`；或按每周报告中阻塞语句数排序（例如目前 JSON 函数 323、生成列约 205）。Maya 开 issue 并分配给 Nora/Diana/Duet。
2. **Spec**：`specs/<Dxx.y-名称>/spec.md`（中文，引用 Go 文件:行号，列出“与 Go 的已知差异”，决定分“负责人决定 / 维护者已定”）+ `tasks.md`（切片表、每片的 Go 函数数、移除的桩数、govec 领域与 op、预计解锁的语句数、勾选项）。范例：`specs/D08.7-time-funcs/`。spec 先单独提 PR；标“待确认”的 spec 会阻塞依赖它的代码合并。
3. **切片 PR 对**：tracker PR（向量、桩登记、`block_parts.tsv`）+ tidb-rs PR，**分支名必须相同**（tracker CI 按同名分支检出 tidb-rs）。PR 描述写：移植的 Go 文件、收敛数、govec 计数、已知差异、桩增减、合并顺序 “tracker#N → #M”、`PoC replaced:`、未检查项。
4. **评审**：每个 PR 只分给一位评审（Lucky 或 Lydia，按负载），必须对当前 head Approve；用户可见的改动，评审在自己的集群（Go v8.5.8 + 打补丁的 TiKV）上独立验证。
5. **CI 门禁**：cargo check/fmt/clippy/test、release golden 测试、arm64 govec 回放、TiKV 求值器预言机、分层检查、桩棘轮、一份翻译检查、ruling 检查、参考树校验；tracker 侧 `parts.py check/scan`、govec 双平台重生成比对。
6. **合并**：tracker PR 先合、tidb-rs PR 后合（`merge_pair.sh`，`--match-head-commit`）；不能有待负责人的 ruling、未确认 spec、未解决的 Request changes。会把语句新路由到新栈的 PR，合并前要跑一次 `tools/weekly/run.sh ab`（fallback 匹配数不降，strict 无新增不一致/panic/1105）。
7. **QA**：
   - `tools/ab`：A=Go、B=tidb-rs，连同一个 TiKV，统一比较器（精确 / 无序 / 有序前 K / 限定）；覆盖普查要求每条语句归入 new_stack / fallback / error / skipped 且总数等于分母；篡改过的负对照必须报不一致。
   - 每晚（UTC 18:00，ab + locks）和每周（周五 UTC 09:00，ab、sysbench、faults、locks、tpch、tpcc、integrationtest、tiflash）：`report.py` 给出 RED / INCOMPLETE / REGRESSED / GREEN，与只减不增的期望文件（`integrationtest-expected.json`、`plan-digest-expected.json`、`slowlog-expected.json`）比较，结果贴到 issue #54。
8. **收尾**：块完成写入 tracker `blocks_done.tsv`（含收敛数和证据 PR），更新 tasks.md 勾选、ROADMAP 状态列和里程碑 issue。

## 6. 如何找到上次做到哪里

**最可靠的顺序**（因为 tasks.md 勾选目前落后于实际合并，见下方“已知滞后”）：

```sh
# 1. 实际合并了什么（真相来源）
git -C tidb-rs fetch && git -C tidb-rs log --oneline origin/main -30
gh pr list -R dulao5/tidb-rs --state open; gh pr list -R dulao5/tidb-rs-tracker --state open
gh issue list -R dulao5/tidb-rs -l nora-claimed   # 也可 diana-claimed / duet-ready / duet-blocked

# 2. tracker 进度数据
python3 scripts/blocks/parts.py check     # 校验数据文件
python3 scripts/blocks/parts.py report    # 生成 reports/parts.md：每块各部分的状态
python3 scripts/blocks/parts.py scan ../tidb-rs   # stubs.tsv 与代码是否一致
tail -1 metrics/daily_snapshots.tsv       # wip_open_blocks、done、stub_count

# 3. tidb-rs 侧
python3 scripts/check_stub_ratchet.py --list      # 所有 blocked-by 桩，按区域
python3 scripts/converge.py --block D08.7 --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv <rs 文件>
```

| 来源 | 内容 |
|---|---|
| tracker `data/blocks_done.tsv` | 已关闭的块（当前 38 个），含收敛数和证据 PR |
| tracker `data/block_parts.tsv` | 每块各部分 planned / in-progress / done |
| tracker `data/stubs.tsv` | 每个桩在等哪个块 |
| `metrics/daily_snapshots.tsv` | 12-09：wip_open_blocks=6（上限 15），done 38，tracker 登记桩（`stubs.tsv`，wip_stub_count）266 |
| Pages `/progress/` | 每日树图：每块按 `// go:` 标记比例着色 |
| Pages `/activity/` | 7 天 PR、评审、CI、每晚构建、WIP 对上限 |
| tidb-rs `specs/<块>/tasks.md` | 切片勾选 |
| issue #54 | 每周报告；#49 P2 里程碑 |
| Maya 的日报 | 负责人私信里每天一条新消息 |

**已知滞后（2026-12-10 写作时发现，已要求随后续切片 PR 补上）**：D08.7 `tasks.md` 的 25 个勾选全空，但 TIME1–TIME3 已合并；D08.6 Wave 1 表格仍写“未开始”，但 STR1–STR4b 全部合并；tracker `block_parts.tsv` 没有 TIME1–TIME3 的行。修正方向：在 PR 模板和合并脚本里加一项“已更新 tasks.md / block_parts.tsv”，由合并方检查。

## 7. 当前技术负债

### 7.1 临时 ruling（随某项工作落地而删除）

| Ruling | 现状 | 删除条件 |
|---|---|---|
| R64 | CTE 存储超内存配额时返回 8175，Go 会落盘（R51 / R55 已于 SP8a #1284 回收） | VS-Spill（D01.10）SP8b 移植 CTE 落盘 |
| R62 | 遇到 TiFlash/MPP 边界时改用 TiKV 重新规划（行相同，EXPLAIN/性能不同） | MPP 执行 #853 |
| R66 | DML 的 PREPARE 推迟到 EXECUTE 才检查表/列/权限（为 tiup bench） | 写路径移植 |
| R58–R60 | EXPLAIN ANALYZE 缺 RU、cop RPC/backoff、点查快照统计 | N10 资源控制；EA2/EA3 |
| R44 | 副本读拒绝 learner | client-rust 支持 learner 读 |

### 7.2 结构性负债

- **服务进程仍在 PoC 里**：`tidb-server` 的入口、连接适配器（`PocSessionCtx`）、路由器都在 `crates/poc`；`--new-stack` 默认是 `off`。PoC 约 6.1 万行（poc-session 3.5 万、poc-domain 1.4 万）；`tidb-distsql` 和 `tidb-meta` 还依赖 `poc-kv`。退役路线：D06.5 Phase 3（删 poc-domain，剩 34 个函数归 `VS-PocDomain-Retire`；门槛是 70 万张表时 RSS ≤ 1.2× Go、reload 与 p99 不差于 Go，#560），然后把入口和路由移到新栈、默认 strict。
- **代码中的边界桩 365 处**（`check_stub_ratchet.py` 统计的 `blocked-by` 调用点；与 tracker `stubs.tsv` 的登记数 266 口径不同）：按块前几名为 D02.2 解析器运行时 43、D01.10 落盘 28、X 27、D06.4 缓存表/临时表 26、D05.4 stale read 23、D13.1 plan cache 22、D09.14 逻辑算子 17、D08.9 杂项函数 14。
- **README 和部分模块头注释过时**（描述的是 PoC 时代），需要更新。
- **`go-bug-kept` 标签 issue 55 个未关闭（共 57 个，2026-12-10）**：照抄的 Go bug（TiDB/TiKV 求值差异、窗口类型推导、两个基数估计 bug、运行时统计合并错误等），基线升级或单独决策时处理。
- **TODO/FIXME**：约 86 万行中 203 处，多数是随 Go 移植过来的。

### 7.3 尚未实现的功能

| 功能 | 状态 |
|---|---|
| 写路径、DDL、ANALYZE、悲观/乐观事务 | 不移植（X），由同集群 Go TiDB 承担；预设计见 §8 |
| TiFlash/MPP | 12-07 起重新纳入；规划器 #852（spec 待评审），执行 #853 |
| 落盘（spill） | 算子侧代码已有，底层 `chunk_in_disk` 读写是桩 |
| 窗口函数 | 规划器有，物理枚举是桩，无执行器 |
| JSON 函数（D08.10） | Nora 下一项；JSON 类型本身已完成，但解析速度只有 Go 的 1.5–1.8×（目标 ≥3×，#23） |
| 生成列 | 虚拟生成列是桩（约 205 条语句被阻塞） |
| IndexMerge 执行器 | IM2 已解除阻塞（#988 已批准） |
| 缓存表、临时表、stale read、非 prepared plan cache | 桩（D06.4、D05.4、D13.1） |

## 8. 为高级功能预留的设计

| 方向 | 已留的位置 |
|---|---|
| 写路径与事务 | `specs/exceptions/write-path-drill.md`：N2 会话里留事务槽（`Arc<TxnShared>`）；执行器通过窄接口写事务状态；悲观重试每次新建 `StmtCtx`；**写 RPC 不允许靠 drop 取消**（N3 §3.3）；autoid 分配器为共享句柄。后续需要：带 staging 的 memdb ART、client-rust 的悲观锁/fair locking/async commit/1PC |
| 多协议/多方言 | ADR 0010：rank ≤ 15 不见线协议类型；`Dialect` 已存在（只有 MySQL）；digest 与 plan cache key 计划基于规范化 AST |
| 流量入口 | ADR 0009 四种模式；影子读已实现；Phase 2 由 TiProxy 注入读时间戳 |
| MPP | `specs/DEF.MPP-mpp-planner`：MP0–MP8 规划器部分 |
| 自适应 IN 列表（N12，草案） | plan cache 槽位与列表长度无关；超大列表转 `InListSemiJoin`（目标 60 万元素 ≤ 2 s，Go 42 s）；预留 `INSERT … VALUES` 批量槽 |
| 可观测性（N9，草案） | 统一的语句执行记录，供 slow log、summary、EXPLAIN ANALYZE 共用；可选 OpenTelemetry |
| 资源控制（N10，草案） | RU 计量与加权公平限流 |
| 审计插件 | 代码中 10 处 `TODO(audit-plugin #448)` 标出 Go 的插件调用点 |
| 新能力（移植之后） | C1 JSON_TABLE、C2 缓存表新设计、C3 PG/DuckDB 风格语法 |

## 9. 性能：现状与规划

### 9.1 门槛

新栈在延迟、每语句分配次数、吞吐上都不能差于 Go（#263，按置信区间判断，回退阻塞合并）。C5 检查点（约 3 月，go/no-go）：TPC-H、sysbench、TPC-C 上结果相同、延迟更低、CPU 更低。

### 9.2 已测结果

| 场景 | 结果 |
|---|---|
| TPC-H SF1（12-08，main 1af8e860 + 后续合并，strict） | 22/22 行结果与 plan digest、EXPLAIN 全部与 Go 相同；总耗时 Go 15,279 ms vs tidb-rs 14,696 ms = **0.96×**（单条 0.83×–1.07×，最差 Q21）；两边都关 copr cache |
| prepared 点查（VS1 门槛 1） | 吞吐 1.076×（1 线程）/ 1.061×（8 线程），p50/p99 通过，每语句 CPU 61 µs vs Go 75 µs；**每语句分配 302 次 vs Go 224 次，未通过** |
| HashAgg（N6 扁平分组表） | SQL 级进程 CPU 0.30× / 0.60× Go，峰值内存 0.9 GB vs 2.8 GB |
| 运行时（N3） | 引入无回退 |
| 表达式门槛 | 多数通过；amd64 上 Concat 一次 0.83× |
| JSON 解析 | 1.5–1.8×，未达 ≥3× 目标 |

Go 侧 TPC-H 剖析（#702）：根算子 CPU 中 HashJoin 占 65%、HashAgg 占 32%，所以 HashJoin 是下一个最大杠杆。

### 9.3 已经为性能做的设计

N1（计划 arena + Arc 路径复制，使 plan cache 命中零拷贝，Go 每次命中都深拷贝）、N3/A1（单池无转手、按实际字节计内存）、N4（RPN、单一函数体）、N5a（chunk 零拷贝解码、64 字节对齐）、N6（扁平哈希表）、N13（元数据 Arc 共享）、A3（plan cache / copr cache 零拷贝命中）、Rule 14（Core/外壳分离，换调度器时 Core 不用重写）。

### 9.4 后续规划

**近期（有数据支撑，可直接做）**：
1. 点查分配：client-rust region cache 和 `copr/client_rust.rs` 边界约 11 次分配/点查（`Arc<CachedRegion>`、`Bytes` key、`Arc<str>` 地址、借用 key range），目标低于 Go 的 224 次（#658、#686）。
2. HashJoin：把 N6 的扁平表、内联定长 key、预取用到 HashJoin v1；之后 VS-HashJoinV2。
3. 小热点：SIEVE 每次命中加 Mutex；每次 EXECUTE 分配 `param_types`。
4. 落盘（VS-Spill）：已完成 #609 B2 落盘文件流及 R51/R55 回收（#1284），剩 SP8b 去掉 R64。
5. JSON 解析重写（A4 / #23）。

**Phase 6 重设计（已登记，需证据触发，`specs/exceptions/candidates.md`）**：

| 编号 | 内容 | 触发条件 |
|---|---|---|
| S1 | 全局 push 式 Morsel 流水线调度，替换 Go 风格外壳 | 剖析显示 TPC-H 损失在外壳；或 64 会话测试失败；需 ≥32 核机器 |
| S2 | 全局内存仲裁 + 统一缓冲池：先缩缓存、再落盘、最后 kill；`io_uring` + `O_DIRECT` | 出现 8175/8176 而可重建缓存占着内存；落盘 IO 进入剖析 |
| S3 | 由 plan cache 热度触发的 Cranelift 分层 JIT（`RpnProgram` 作输入） | A5 SIMD 试点后根侧表达式仍占主导；前置 #311–#314 |
| S4 | NUMA 多路亲和、评估 Arrow StringView / Decimal128 布局 | 真实多路扩展损失；有 Arrow 消费方（#172 GPU、#173 文件读取） |

**负责人已登记的“超越 Go”机会**：#559 缓存表（预解码列式缓存，Go 受 GC 和解码拖累）、#560 InfoSchema v2 70 万表（Go 的 p99 受 GC 影响）、#267 arena + 零释放内存纪律、#170 SIMD、#171 NUMA/>64 核。
