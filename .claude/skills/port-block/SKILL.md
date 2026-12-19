---
name: port-block
description: Port one block (or one part of a block) of Go TiDB v8.5.8 to tidb-rs — spec first, provenance markers, boundary stubs, govec vectors, converge, tracker PR, done criteria, and the recurring review rules. Use when asked to port / implement a block, a part (Dxx.y, a VS task row) or a set of Go functions in tidb-rs. 移植一个功能块或块的一部分时使用。
---

# port-block：移植一个块（或块的一部分）

依据：[CONSTITUTION.md](../../../CONSTITUTION.md)（宪章）、[methodology.md](../../../docs/porting/methodology.md)、[provenance.md](../../../docs/porting/provenance.md)、[mappings.md](../../../docs/porting/mappings.md)、[specs/templates/plan.md](../../../specs/templates/plan.md)、共享元数据规则 [N13 spec](../../../specs/exceptions/N13-shared-metadata/spec.md)。本文件只汇总流程和评审中反复出现的要求；规则冲突时以上述文档为准。

块的选择用 `find-next-block`；提交前用 `audit-block` 自查一遍。

## 0. 开工前

1. **Go 源码只读参照树**：`go_tree=$(scripts/tidb-reference.sh)`，然后读 `$go_tree/pkg/...`。不要读 master 或其他分支的克隆（见 [reference-tree.md](../../../docs/porting/reference-tree.md)）。
2. **worktree 与构建目录**：在主 checkout 的同级目录建 worktree，`git worktree add ../tidb-rs-<名字> -b <分支> origin/main`；tracker 同理（`../tracker-<名字>`）。每个 worktree 用自己的 `target/`（共用 target 会读到别的 worktree 的源码，2026-11-22 起停用，#282）；PR 合并后删掉自己的 `target/`。构建前看 `df -h /`，剩余不到 10 GB 就停下报告，不要删别人的目录。
3. **读**：本块（或任务行）的 spec、plan、tasks；`specs/ROADMAP.md` 中的块定义；最近合并的同类块的 spec 和 PR（照它们的写法）。
4. **禁止**：`cargo fmt --all`（会改 third_party），用 `cargo fmt -p <crate>`；裸 `git stash`；在代码、spec、提交、PR 中写上游链接（上游编号只写成反引号里的纯文本）。

## 1. spec 先行

- spec 的"决定"一节按宪章第九条分两部分：**需要负责人决定**只列第九条 1 的四类，其余写进**维护者已定**，不去问负责人。
- 移植中复现了 Go 的结果错误（错误的行、panic，而 MySQL 或 Go 的其他路径给出正确结果）：按第九条 3 处理，开 `upstream-pitfall` issue 并请协调人确认，确认后按正确行为实现并登记裁定，不等负责人回复；只影响元数据、warning 或有争议的，仍按第九条 1 先问。

- 在 `specs/<块 ID>-<名称>/` 写 `spec.md`（中文、平实，负责人评审的是 spec 不是代码），格式照 `specs/D06.1-model/spec.md`；planner / expression 类的块用 `specs/templates/plan.md` 写 plan。
- spec 必须与 Go 源码逐条核对（评审多次发现正负号写反、声称 Go 做了实际没做的事）。引用 Go 代码写文件和行号（基于参照树）。
- **与 Go 的每一处差异**都写进 spec 的"已知差异"一节或代码的文档注释。没有登记的用户可见差异不允许以"写路径"之类的理由带过。
- **Go 本身的问题，分两类登记**，都在 tidb-rs 开 issue（英文，写清在 v8.5.8 上怎么复现），spec 的"已知差异"一节引用这个 issue。不去 pingcap/tidb 提：
  - Go 的**行为有错**（bug）：默认照 Go 移植，issue 加标签 `upstream-pitfall`。例外（宪章第一条 2，负责人 2026-11-21 确认）：照搬会造成安全问题、结果错误、数据损坏或丢失、泄露无关数据的，**按正确行为实现**（上游已修复的标 `go-fix` 并引用修复 commit），issue 照样加 `upstream-pitfall`，并在 `docs/testing/rulings.toml` 登记一条裁定（新条目先写 `approver = "pending-owner"`，由协调人请负责人批准；必须填 `test` 字段，指向钉住这一差异的测试）；"正确行为"参考上游结论和 MySQL 8.0 的行为，两者不一致或都没有时在 issue 里写明选择，由负责人批准该裁定时一并确认；
  - 负责人 2026-12-18 补充（宪章第一条 2 的补充）：**不追 v8.5.8 之后上游的非致命修复**（只影响 warning、报错、元数据、plan cache、可观测性的都算非致命），照 v8.5.8 移植，issue 标 `go-bug-kept`，留到 v8.5.8...master 的上游同步时整体合入；致命的指安全、数据正确性、性能达不到门禁、影响可用性（panic、hang）。反过来，**Rust 正常写法自然就正确的地方不去复刻 Go 的 bug**（例如 Go 共享可变状态导致元信息被改写），保持正确行为并登记裁定。精力放在照搬到 Rust 时容易引入的问题上（Go -> tokio 清单）。
  - 每个 `upstream-pitfall` issue **再加一个且只加一个**状态标签（负责人 2026-11-26）：`go-bug-kept`（照搬了 Go，是技术负债，将来要修）或 `go-bug-fixed`（没有照搬、行为正确；用户看得到的差异登记裁定，只是内部实现不同的写进 spec 的已知差异）；
  - Go **缺少某个功能**：照 Go 移植（缺的照样缺），issue 加标签 `go-gap`，之后单独与内核团队讨论（VISION 的贯穿原则）。
- 依赖 gc 实现细节的行为（如零大小对象的指针相等）写明，并用单元测试固定。
- spec 标着"待确认"时不得合并依赖它的代码。

## 2. 写代码

- **结构对应**：模块对应 Go 包，文件对应文件，函数对应函数（snake_case，类型名不变），按 Go 的源码顺序。
- **来源标注**（provenance.md）：文件头 `//! go-file: pkg/...go`；每个函数 `// go: <Symbol> L1`（`L1 [M-xx]` 引用映射规则，`L2 (<理由>)`，L3 需要 ADR）；拆分出的辅助函数 `// go-part:`；标准库 `// go-std:`；第三方模块 `// go-dep:`；没有 Go 对应物的胶水 `// glue: <理由>`。
- **一型一译**：一个 Go 函数、一个 Go 类型在 Rust 中只有一个翻译。写之前先 grep：`grep -rn "// go: <Symbol> " crates/`、`grep -rn "struct <Type>\b" crates/`。已经有了就调用它（必要时移到更低层的 crate），不要另写一份。确实需要第二份（如性能原因）时，在第二处标注上方写 `// go-dup: <理由>`。`scripts/check_one_translation.py` 在 CI 中检查。
- **承载方式**按 mappings.md：共享元数据用 `Arc`、只读，修改只经 `make_mut`，只对真正要改的节点调用 `make_mut`，每条语句的路径上不做深拷贝，`Arc::clone(&x)`（`clippy::clone_on_ref_ptr`）；内部可变性不进共享元数据（`check_model_mutability.py`）；跨连接共享的状态用 `parking_lot` 等不会毒化的锁；不跨 `.await` 持锁；同步函数里不阻塞等待 future（改成返回 boxed future 的方法）。
- **顺序照抄 Go**：`defer`、事务结束、生命周期相关的先后顺序（如 PREPARE 结束自动提交事务、关闭的预处理语句在事务结束时才移除），以及报错的先后顺序（先做 Go 先做的权限检查、`sql_select_limit` 检查，再报"不支持"）。
- **取消安全**：Go 用 `defer` 收尾的地方用 drop guard；持有后台 worker 的结构实现 `Drop`，通知结束并中止 worker；配一个在中途 drop 的测试。
- **路由器与回退**（新栈和原型之间的路由，`--new-stack` 各模式）：
  - 新栈一旦产生了副作用（执行器已经打开、已经发出结果、会话状态已经改了），之后再遇到 `blocked` 就**不能回退**到原型，直接报错，否则语句会执行两次。进入新栈之前，先检查回退需要的前置条件（如会话是否空闲 `is_idle()`）。
  - 回退之后、以及新栈执行之后，会话状态要和 Go 一样：语句是否结束、命令是否结束、事务是否结束。在回退模式下为这些写测试。
  - 计数器和指标只在语句真正执行之后才增加，不在构建计划之前加。被回退的语句不能计进新栈。
  - 新栈里的 panic 像 Go 的 `clientConn.Run` 一样恢复成错误 1105，不能拖垮连接。
- **新代码不进默认路径**：新移植的代码在默认的 `--new-stack=off` 模式下不能运行，做成 `Option` 构建，并测试 `off` 模式下一个也没建。
- **命名**：标识符、环境变量、配置值、测试名、文件名里不出现项目 ID（VS1-xx、Dxx.y、Nxx、M-xx 等），按含义命名。注释、spec、PR 中出现 ID 时，句子本身用平实的话说清楚，ID 放在括号里。给人看的文字（PR 正文、spec、issue、评论）在**文末给出所用 ID 的定义**，每个 ID 一行。
- **注释**：Go 注释原样复制，缩进 4 格的段落用 ```` ```text ```` 包起来。
- 尺寸和内存布局的测试加 `#[cfg(target_pointer_width = "64")]`。关于 Go 类型的事实（如"在 Go 中大小为零"）写成 Rust 类型旁边的 trait 常量，不要在别处硬编码类型判断。
### 并发翻译清单（Go → tokio）

Go 里阻塞一个 goroutine 没有代价；照字面翻译成 Rust，阻塞的是一个 tokio worker 线程，排在这个线程上的其他 task（常常正是会唤醒它的那个）都停下来。例：#1261，规划器同步等 stats sync-load（Go 在 goroutine 里 `select` 等结果），翻译成在 session worker 上同步等，sync-load 需要的 KV 任务在同一个池里排不上，冷启动时等到超时；评审中另发现在异步路径上调用 `to_socket_addrs()`（阻塞的 DNS 解析）。写到下面这些 Go 写法时逐行对照（规则 ID 见 mappings.md）：

| Go 写法 | 正确的翻译 | 常见错译 |
|---|---|---|
| `<-ch`、`select` 带 `time.After` 超时 | 异步路径：tokio channel + `select!` / `tokio::time::timeout(d, rx.recv()).await`，同时监听取消（M-CH）。同步代码里非等不可（如规划器等 sync-load）：多线程运行时用 `tokio::task::block_in_place` 包住等待，current-thread 运行时不等、报错或改为提前加载 | `std::sync::mpsc` 的 `recv` / `recv_timeout`、`Condvar::wait_timeout` 直接在 worker 上等（#1261） |
| `sync.Mutex` 包住阻塞调用 | `parking_lot` 锁（M-LOCK），临界区只做内存操作：先取出数据、放掉 guard，再 `.await` 或做 I/O；确实要跨 `.await` 持有的用 `tokio::sync::Mutex` | std / parking_lot 的 guard 或 `RefCell` 借用跨 `.await`（clippy `await_holding_lock` / `await_holding_refcell_ref` 报错）；锁里做 RPC、落盘 |
| `singleflight.Group` | 表里存共享的结果（`Shared` future、`watch` 或 `Notify` + 槽位），跟随者 `.await`；领头者的工作放进 task，用 drop guard 在取消和 panic 时删掉表项、唤醒跟随者 | 跟随者用 `Condvar` 同步等；领头者的 future 被 drop 后表项永远留着，后来者一直等 |
| `sync.WaitGroup`、`errgroup` | 保存 `JoinHandle` 逐个 `.await`，或 `tidb_runtime::wait_group::WaitGroup::wait().await`（M-WG） | 自旋、`thread::sleep` 轮询计数，或在 worker 上 `Condvar` 等归零 |
| `ctx.Done()`、`context.WithTimeout` | 取消令牌（`KillCancel` / `ChildToken`，M-GOCTX）和工作一起放进 `select!`；deadline 用 `tokio::time::timeout` / `sleep_until`；不经过 `Next` 的长循环放 `checkpoint().await`（M-KILL）；收尾放 drop guard | 不监听取消；`thread::sleep` 轮询标志；future 被 drop 时 Go `defer` 的收尾没有执行 |
| `go f()` | 数据面 `ExecPool::spawn`（M-GO）；后台循环放控制面运行时 `ControlRuntime`；阻塞的工作 `BlockingPool::spawn_blocking`（M-BLOCK） | 裸 `tokio::spawn`（没有时间片统计和停顿检测）、执行器里 `std::thread::spawn`，或随手用 `Handle::current()` 碰上的那个运行时 |
| `time.Sleep` | `tokio::time::sleep(d).await`，和取消一起 `select!`；同步代码必须睡（如 `SLEEP()` 函数）时经 `block_in_place`（见 `run_sleep_blocking`） | 在 worker 上 `std::thread::sleep` |
| 请求路径上的阻塞系统调用：DNS、文件、socket | `tokio::net::lookup_host`、`tokio::net::TcpStream`、`tokio::fs`，或 `spawn_blocking`（M-BLOCK）；只在启动时、运行时外执行的可以同步 | `to_socket_addrs()`、`std::net::TcpStream::connect`、`std::fs::*` 写在 `async fn` 或它同步调用的函数里 |
| server-streaming RPC（Go 每攒满一批 `stream.Send`，客户端断开即返回） | 有界 `tokio::sync::mpsc`（容量 1–几批）+ 流式 body，生产端在 `spawn_blocking` 里逐批 `blocking_send`，发送失败（接收端被 drop：LIMIT / KILL / 断连）即停止读取 | 在内存里收齐全部结果再一次性编码；生产端不看取消、读完所有文件（#1265 评审）|
| 同步调用异步（Go 没有这个问题） | 多线程运行时 `block_in_place(\|\| handle.block_on(fut))`；current-thread 运行时不能阻塞，报错（见 `run_sync_load`） | 在 async 上下文里 `Handle::block_on`（panic）或 `futures::executor::block_on`（current-thread 上等 TiKV I/O 会死锁） |
| `sync.Cond` | `tokio::sync::Notify`（先拿到 `notified()` 再检查条件，避免丢唤醒）或 `watch` | 在 async 代码里 `Condvar::wait` |
| `make(chan T, n)` | 有界 `mpsc::channel(n)`，容量照抄 Go（M-CH）；无缓冲 channel 是 rendezvous（N3 spec 3.1 第 4 条：容量 1 加确认） | `unbounded_channel`（没有背压，内存无界，改变了 Go 的流控）；`std::sync::mpsc::channel`（无界，且接收是阻塞的） |

机器检查分两层（CI 的 clippy 和脚本）：
1. **阻塞原语一律要理由**：根目录 `clippy.toml` 的 `disallowed-methods` 禁用 `Condvar::wait*`（std 和 parking_lot）、`mpsc::Receiver::recv` / `recv_timeout`、`to_socket_addrs`、`thread::sleep`、`futures::executor::block_on`、`Handle::block_on`，同步、异步代码都查（`crates/executor/clippy.toml` 重复这份清单，clippy 只读最近的一份）。确需调用的，在所在函数上写 `#[expect(clippy::disallowed_methods, reason = "...")]`，理由写具体：为什么不在异步路径上（启动时、专用线程、测试），或已包在 `block_in_place` / `spawn_blocking` 里。已知未修的写 `#[allow(clippy::disallowed_methods, reason = "KNOWN HAZARD: follow-up ...")]`，`grep -rn "KNOWN HAZARD" crates/` 可列出。#1261 那种同步函数里的等待也在这一层被拦下。
2. **异步代码里直接写的阻塞调用**：`scripts/check_async_blocking.py` 检查 `async fn` / `async` 块里的阻塞调用（还包括 std 的 socket / 文件 I/O、线程 `join()`、tokio 的 `blocking_*`），按 crate 计数，只降不升；确实不会长时间阻塞的，在该行或上一行写 `// async-blocking-ok: <理由>`。

clippy 的 `await_holding_lock` / `await_holding_refcell_ref` 检查跨 `.await` 持锁。clippy 清单之外的阻塞（如同步函数里的 std 文件、socket I/O）仍要人看：移植时遇到同步函数里的等待、sleep、文件或网络 I/O，查清它的调用方在哪个运行时上，在 PR 正文写明。

## 3. 边界桩（宪章第四条 3）

- 需要未排期或未完成块的能力时写桩，不要只拉进单个上游函数。桩返回 `tidb_base::blocked::blocked("<块>", "<说明>")`（错误 1235，路由器据此回退），标注 `// glue: stub of <Symbol>, blocked-by:<块> (<缺什么>)`。不用其他错误代替。
- **不要静默**：Go 会走某个分支、而我们还做不了的地方，必须在 Go 分支的同一位置变成显式的 `blocked-by`，不能留空值、默认值或空列表。
- **桩棘轮**（`scripts/check_stub_ratchet.py`，基线 `scripts/stub_ratchet.tsv`）：`blocked-by` 的数量按区域只降不升；移植后桩变少时用 `--write` 调低基线。只有两种情况允许上升，且 PR 正文要逐条列出净增的标注：
  1. 同一个 PR 删掉了覆盖这些分支的整函数桩，新代码在每个跟不了的 Go 分支上各标一个（细化，不是新缺口）；
  2. 同一个 PR 新纳入一个 Go 类型或接口，它超出本切片的方法写成桩，每个都在 tracker 登记并说明不可达的理由。
  PR 正文写成"桩 −a / +b（tracker 行数），棘轮计数 −x / +y（以脚本实际报告为准）"。通常每个桩在棘轮里算两次（glue 注释一次、`blocked()` 调用一次），但只有注释、或 `blocked()` 旁边没有 glue 注释的只算一次。
- 每个桩在 tracker 登记：`python3 scripts/blocks/parts.py scan --write <tidb-rs worktree>`，然后给每一行补 `note`（缺什么、为什么）。tracker PR 必须在 rebase 之后的分支上扫描；如果另一个改桩的 PR 先合了，在最新的 main 上再扫一次。
- 推迟到后续任务的要求，写进那个任务的完成条件，并写明对应的测试名。

## 4. 测试与 govec

- 不依赖存储的 Go 单测随代码移植；能用向量回放的不手工翻译。
- **govec**（tracker 的 `govec/`）：每个移植的函数都要有向量覆盖（domain 的 `Coverage`），豁免必须属实。已经移植的函数不能以"尚未移植"为由豁免。对关键的边界形状加生成记录。
- 向量必须能由生成器逐字节重新生成（文件头除外）。**amd64 向量必须来自 tracker CI 的产物**（Go 在 amd64 上实际运行的结果），不能从 arm64 改名或转换。
- 回放中出现 `blocked` 的条数按块固定（如 `EXPECTED_BLOCKED`），以免本应通过的路径悄悄变成 `blocked`。Go 能解析而 Rust 不能解析的记录必须让测试失败，不能静默收集。
- 测试不依赖主机时区和当天日期：会读时区的回放在非 UTC 的 `TZ` 下也跑一遍（CI 已有 `TZ=America/Sao_Paulo` 的步骤，新增的这类测试加进去）。
- 疑似每条语句一次的额外分配或拷贝，先登记到性能剖析清单，不提前优化。

## 5. 收敛与提交

1. 本地检查，跟 CI 一样：
   - `cargo check --workspace --locked`
   - 改动 crate 的测试（包括 govec 回放）
   - `cargo clippy --no-deps --all-targets --locked $(tools/first-party.sh) -- -D warnings`
   - `cargo fmt -p <crate> --check`
   - `python3 scripts/check_layers.py`
   - `python3 scripts/check_model_mutability.py`
   - `python3 scripts/check_one_translation.py`
2. converge：`scripts/converge.py --block <块> [--part specs/<...>/functions.tsv --item <任务>] --func-blocks ../tidb-rs-tracker/data/func_blocks.tsv <Rust 文件...>`。范围内的函数 100% 有 `// go:` 标注，或者登记为桩、不移植。
3. 更新 tasks.md 中本任务行的状态。tracker 中更新 `data/block_parts.tsv` / `blocks_done.tsv`。
4. **两个 PR**：先开 tracker PR（向量、桩登记），再开 tidb-rs PR。PR 正文写：做了什么、对应 spec 的章节、converge 数字、govec 条数、已知的 Go 差异、桩列表、本 PR 移植的 Go 文件（逐个列出，CI 会报告没有列出的）、合并顺序"tracker#N → #M"、文末所用 ID 的定义。不加任何 AI 署名（不写 `Co-Authored-By:` 模型行，也不写 "Generated with …" 行；负责人决定 2026-12-15）。
5. 等 CI 通过，失败就修。不要自己合并；评审由评审者做（目前是 Lucky）。
6. 和本块无关的改动单独提交，并在 PR 正文中说明。

## 6. 完成标准

- 范围内函数 converge 100%；
- 所有桩已在 `stubs.tsv` 登记，且都有 note；
- govec 向量覆盖全部移植函数，amd64 / arm64 两个目标都有，amd64 的来自 CI；
- `check_one_translation.py` 没有新的重复；
- 评审通过；每周构建的默认模式不退化（宪章第七条 4）。

## 7. 维护本文件

每次合并 PR 时看一下评审意见：同一类意见出现第二次，就把它写成上面的一条规则（写清楚怎么做，不写"注意质量"之类的话）。能用脚本检查的规则，改成 CI 检查（宪章第二条 5），本文件只保留指向脚本的一句话。
