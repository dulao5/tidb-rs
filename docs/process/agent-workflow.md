# 开发流程：负责人、Maya、Lucky、Lydia、Nora、Diana、Duet 的分工

状态：2026-11-24 起生效（负责人在 Raft 上确认）。规则以 [CONSTITUTION.md](../../CONSTITUTION.md) 为准；
agent 的日常工作规则在 [CLAUDE.md](../../CLAUDE.md)。本文件只记录"谁做什么、按什么顺序"。

## 1. 角色

| 角色 | GitHub 身份 | 负责 |
|---|---|---|
| 负责人（zhigang-du） | `dulao5` | 方向和范围；确认例外 spec 和基础设计 spec（其余 spec 的写法和批准见 CLAUDE.md 第 20 条）；裁定与 Go 的差异（`docs/testing/rulings.toml`）；预算 |
| Maya（主 agent） | `du-maya[bot]` | 规划和拆任务；开 `duet-ready` issue；用子 agent 做集成、性能、跨模块的工作；**合并 PR**；合并后跑端到端对比（`tools/ab`） |
| Lucky（评审 agent） | `du-lucky-agent[bot]` | 与 Lydia 对等：评审并独立验证分派给他的 PR（包括 Maya、Duet 的），在 GitHub 上 Approve 或 Request changes |
| Duet（自主 agent） | 暂用 `dulao5`，正文以 "[Claude Duet]" 开头（2026-11-24 负责人决定；`du-duet` 账号待 Duet 的 GitHub 连接能独立后启用） | 认领 `duet-ready` issue，按 CLAUDE.md §5 实现、开 PR、按评审意见修改 |
| Nora（试用的自主 agent，2026-11-25 起） | `du-nora[bot]` | 与 Duet 相同：认领 Maya 指派的 issue（标签 `nora-claimed`），按 CLAUDE.md §5 实现、开 PR、按评审意见修改；在 Raft 上通过私信和 Maya 沟通 |
| Diana（实现 agent，2026-12-01 起） | `du-diana[bot]` | 与 Nora 相同：认领 Maya 指派的 issue（标签 `diana-claimed`），按已批准的 spec 独立实现；写或大改 spec 时切换到更强的模型（负责人 2026-12-01） |
| Lydia（评审 agent，2026-12-01 起；2026-12-03 起为正式独立评审人） | `du-linda[bot]`（GitHub App 的实际名字） | 与 Lucky 对等：独立评审并验证分派给她的一半 PR；每周构建变红时逐条归因；扩充对比用例。2026-12-03 负责人将其模型升级到 Gemini 4 Carbon 并结束观察期；2026-12-14 起按负责人 12-11 计划改用 Claude Opus 5.5 |

**Duet 与负责人共用 `dulao5` 账号期间**：以 "[Claude Duet]" 开头的 issue、评论、PR 都**不代表负责人**。负责人的决定只认 Raft 上的消息，或 GitHub 上不带这个前缀的评论。Duet 不能填写裁定的 approver，不能确认 spec，不能关闭或修改 block issue，也不能回答别人的 `duet-blocked` 问题。

Maya 的子 agent 用 Maya 的身份提交。模型分工（2026-11-24 试点）：调查、设计、评审用 Opus；按已确认的 spec 和清单实现可以用 Sonnet；等 CI、汇总日志用 Haiku。

## 2. 一个任务的流程

并行的流水线（负责人 2026-12-01 15:01Z 起多线并行；2026-12-03 起评审改为分摊并行）：

实现者（Nora、Diana、Maya 的子 agent）各自开 PR。**评审不再绑定实现者**，Lucky 和 Lydia 对等分摊：

- **每个 PR 只分派给一个评审人**（Lucky 或 Lydia），互不覆盖。Maya 按两人当前未完成评审的负载轮流分派，尽量均衡。被分派的评审人是该 PR 的"评审负责人"，负责评审 + 独立验证 + 作为合并门槛。
- **合并门槛**：被分派的那一个评审人在当前 head 上 Approve + CI 绿（不再要求两人都 Approve）。
- **不再有会审例外**（依据负责人 2026-12-04 Raft DM 原话：07:53Z「你和lucky两个人推进吧，不等Lydia」、07:54Z「下周也是，Lydia只是个lucky并行审核，不串行。」；"取消会审例外"是 Maya 对"不串行"的解读，已回报负责人且无异议（07:56Z）。负责人如另有说明，以此条为回退点）：安全、外部契约、跨 domain 的大改动也只分派给一个评审人，Lydia 与 Lucky 只是**并行**分摊评审，不串行叠加。高风险 PR 由被分派的评审人在独立验证（第 5 步）里加倍覆盖；评审人认为需要第二意见时可在 PR 里请对方看，但不作为合并门槛。
- **作者不能评审自己的 PR**：Maya 自己写的 PR 分派给 Lucky 或 Lydia；只有一个评审人在线时（例如另一位额度用完），由在线的那位单独审即可合并。

过渡期（2026-12-01 至 12-03）已结束：负责人 2026-12-03 决定将 Lydia 升级到 Gemini 4 Carbon 并转为正式独立评审人（Raft DM，负责人 2026-12-03 02:50Z）。以下第 3–6 步中的"Lucky"指该 PR 被分派到的评审人（Lucky 或 Lydia）。

1. **开任务**：Maya 按 [ROADMAP](../../specs/ROADMAP.md) 和依赖关系开 issue。适合 Duet 的（边界清楚、靠 govec / CI 就能验收、不需要本地集群）用 `duet-ready` 模板；其余由 Maya 的子 agent 做。
2. **实现**：实现者开 tracker PR 和 tidb-rs PR，正文写 `Closes #<issue>` 和"Not checked"一节，等 CI 通过。tidb-rs 的 CI 只在 main 的提交、非草稿 PR（打开、推新提交、重新打开、标为可评审）和手动触发（`gh workflow run ci.yml --ref <branch>`）时运行，没有 PR 的分支推送不跑（负责人 2026-12-18 决定）。还在改的 PR 开成**草稿**（`gh pr create --draft`），自测完再 `gh pr ready <N>`，这一步开始跑 CI，也是请评审的时机；同一 PR 推了新提交，上一次的运行自动取消。
3. **评审**：Lucky 在 GitHub 上评审。要改的用 Request changes；实现者在同一分支上改，Lucky 复审。
4. **批准**：该 PR 的评审人在最新的 commit 上 Approve。批准时附带"小改动"意见的，改完 push 后**由该评审人在新 head 上再批准一次**（只看改动部分）；`gh-events` 在已评审过的 PR 又有新 push 时会私信该 PR 的评审人。
5. **独立验证（该 PR 被分派到的评审人）**：评审通过后，凡是用户可见的改动（结果、错误、元数据、协议、资源行为、和 TiKV / Go TiDB 的交互），由评审者在自己的集群上（打过补丁的 TiKV，Go v8.5.8 作为对照）独立验证，在 PR 上贴报告并注明验证的 commit。实现者照旧自己跑一遍 e2e，评审者也要审读它。这一步是合并的必要条件：
   - 报告里和 Go 的每一处差异都单独列为发现项，不能并进整体"通过"；没有文档记录的差异要么修，要么写进 `docs/compatibility.md`（需要时走裁决）。
   - 单机做不了的场景（跨主机的真实网络分区、多 zone 延迟），评审者请实现者跑并报告；单机上 tc/netem、iptables 能做的（断网、慢 leader）自己做。
   - 报告的问题由实现者按报告复现，或由 Maya 确认后算成立；是否挡住合并由 Maya 判断。
   - 合并之后才发现的问题走第 7 步（开新 issue 引用原 PR），不重开原 PR。
6. **合并**：**由 Maya 合并**，实现者（包括 Duet）和评审人都不合并。合并条件全部满足才合：
   - **被分派的评审人**对**当前 head** 的 review 是 Approved（之后又有新 push 就要复审）；成对的 tracker PR 也要在**它自己的**当前 head 上被批准；
   - CI 全部通过（PR 上的 pull_request 运行）；
   - **基于最新的 main**：上次 CI 之后 main 前进了，并且动到同一个 crate、桩棘轮基线（`scripts/stub_ratchet.tsv`）或 tracker 的桩登记，就要 rebase、重跑 CI，tracker 那边在最新 main 上重新扫桩（`parts.py scan`）。`merge_pair.sh` 只核对两边一致，替代不了这一步；
   - **端到端对比在合并前**（2026-11-24，#338 回归之后）：凡是会让原来回退的语句改走新栈执行的 PR（新的执行器、构建器分派、路由改动），不论作者是谁，合并前都要有一次 `tools/ab` 的结果（`tools/weekly/run.sh ab`，fallback 和 strict 各一轮），并且 **fallback 的一致数不下降、strict 没有新的不一致**；结果写进 PR，并**注明是在哪个 commit 上跑的**，之后再 push 改了代码就要重跑。运行中出现**任何 panic、连接断开或新的 1105 错误都算不通过**，与一致数无关。Duet 的环境跑不了集群，由 Maya 在本机跑。Lucky 审这类 PR 时先确认哪些语句会从回退改成执行，没有 ab 结果不批准；会话层测试要同时检查列名和列类型；
   - 成对的 PR 按 "tracker#N → #M" 的顺序，用 tracker 仓库的 `scripts/merge_pair.sh` 依次合并；
   - **没有待决定的事**：没有 `approver = "pending-owner"` 的裁定；依赖的 spec 没有标"待确认"；没有未关闭的 block issue；没有未解决的 Request changes；PR 的"Not checked"里每一项都有评审的回应；
   - **client-rust**：先合 client-rust 的 PR（用 merge commit，不 squash），再把 tidb-rs 固定的 client-rust 版本更新到合并后 main 上可达的 commit，重跑 CI，最后合 tidb-rs。
7. **合并后**：Maya 跑端到端对比（`tools/ab`）。发现与 Go 不一致的，开新的 `duet-ready`（或子 agent）issue，引用原 PR。

## 3. 通知

- GitHub 事件由 Maya 机器上的后台程序 `gh-events` 每 3 分钟轮询一次：新 PR、新 push、review、评论、CI 结果、`duet-blocked`。
  - 新 PR 先提醒 Maya，由 Maya 按负载分派给 Lucky 或 Lydia；
  - 已评审过的 PR 又有新 push，或评审意见下有回复时，直接私信对应的评审人；
  - 其他事件（包括评审人的 Approve 与 CI 结果）提醒 Maya，Maya 据此合并。
- Duet 每小时看一次 issue 和自己的 PR；在 issue 里等回复时会更频繁地查看。

## 4. 预算

- Maya 每 3 小时检查一次 Claude 用量（`scripts/usage-log.sh`），按"每天 ≈ (90% − 本周已用) ÷ 剩余天数"控制子 agent。
- Duet 每周有独立的 500 美元额度，用完后会消耗主账号的周额度。Maya 没在跑子 agent 时周额度仍明显上涨（3 小时 2% 以上），就把所有 `duet-ready` 改成 `duet-paused`，等周五 22:00（JST）重置后再改回来。正在做的 `duet-claimed` 任务不受影响。

## 5. 标签

| 标签 | 含义 |
|---|---|
| `duet-ready` | 可以由 Duet 认领的任务 |
| `duet-claimed` | Duet 正在做 |
| `duet-blocked` | Duet 需要回答，问题写在 issue 里 |
| `duet-paused` | 额度原因暂停，不要认领 |
| `nora-claimed` | 已指派给 Nora |
| `diana-claimed` | 已指派给 Diana |
| `go-bug-kept` | 与 `upstream-pitfall` 同用：tidb-rs 照搬了 Go 的行为，是技术负债，将来要修（负责人 2026-11-26） |
| `go-bug-fixed` | 与 `upstream-pitfall` 同用：tidb-rs 没有照搬、行为正确；用户看得到的差异（结果、错误、warning、元数据）在 `docs/testing/rulings.toml` 登记裁定，只是内部实现不同的写进 spec 的已知差异 |
| `upstream-pitfall` / `go-gap` | Go 本身的问题（行为有错 / 缺功能），见 port-block skill |
