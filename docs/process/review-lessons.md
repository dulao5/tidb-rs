# 评审中反复出现的问题（review lessons）

评审（Lucky、Lydia）和合并（Maya）中**反复出现**的问题，写成可以照着自查的条目。开 PR 前对照一遍；评审时也按这里查。新的条目由 Maya 在合并后补充，每条写明来源 PR，便于回查。

借鉴自 ngaut/tidb 的 `docs/agents/agents-review-guide.md`（Apache-2.0），内容按本项目改写。

## 证据

- **"Go 上会 panic / 结果错误"必须在 Go v8.5.8 上用 SQL 实际复现过**，不能只靠读代码推断。复现的 SQL 和两边的原始输出贴在 issue 上。（#1017 / R73：说 `SHOW WARNINGS` 会 panic，实测只是每个非法行多出一条空 `Warning 1105`，于是从 Art. 9.3 变成要 owner 决定的事项。#1019 / R74 则是评审在 3 节点集群上独立复现后才确认。）
- **没跑过的测试不能报"通过"**。`cargo check` 不编译测试代码；测试必须调用仓库里真实存在的 API。（#939 试用任务的第二轮提交：测试调用了不存在的 API，只跑过 `cargo check` 就报告完成；经 Raft 上的评审发现，未推送到 GitHub，最终版本是 #1016。）
- 修 bug 的 PR 贴出**修复前失败、修复后通过**的原始输出（CLAUDE.md 第 17 条）。

## 和 Go 的行为对齐

- 单元测试里注入的固定值，可能掩盖真实集群上的缺失。依赖后台状态（safe_ts、低精度 TS、统计信息、缓存刷新）的函数要在 playground 上对比一次。（#1019：client-rust 的 safe_ts 后台刷新没有打开，`TIDB_BOUNDED_STALENESS` 在真实集群上总返回下界。）
- 列元数据（名字、类型、长度、flags、`table` 名）要和值一起比对。（weekly run 48913481681 的 integrationtest：递归 CTE 输出列的 `table` 名、UNION / HAVING 的 `NOT_NULL`，汇总在 #1030 的表格里，由 Diana 的修复 PR 跟进。）

## 成对 PR 与 CI

- tracker 和 tidb-rs 的分支名必须相同；**先推 tidb-rs，再推 tracker**（tracker 的 CI 会检出同名的 tidb-rs 分支）。为了拿 CI artifact 先推 tracker 时，记得之后重跑一次 tracker CI。
- govec 向量要同时更新 `arm64/` 和 `amd64/` 两份。amd64 的那份从 `ubuntu-latest` 那次运行的 artifact 同步，可以先开 draft PR 拿到 artifact 再转正式 PR，省一轮 CI。（TIME6、TIME7）
- 新增 `blocked(...)` 临时桩时，**同一轮**更新 `scripts/stub_ratchet.tsv` 和 tracker 的 `data/stubs.tsv`，否则 tidb-rs 的 stub ratchet 或 tracker main 的 `parts.py scan` 会变红。（#1016）
- 合并后 tracker main 的 CI 要看一眼是否还是绿的。

## 裁定（rulings）

- `class = "divergence"` 的裁定，approver 是负责人（CONSTITUTION 第九条第 1 款 (a)），第九条第 3 款的除外：
  - **第九条第 3 款（可复现的 Go 结果错误 / panic）**：协调人在 issue 上确认复现成立、评审人没有异议后，直接写 `approver = "maintainer-9.3"`、`approved = "<确认当天>"`（负责人 2026-12-17 决定；此前的条目沿用 `zhigang-du`），`source` 写明"第九条第 3 款"和确认出处，**不等负责人**，当天的每日汇总里逐条告诉负责人（负责人可以推翻）。
  - **其他需要负责人决定的差异**（只涉及元数据、warning、报错文案，有争议，或协调人、评审人任一方有疑问）：负责人决定之前写 `approver = "pending-owner"`（不写 `approved`），合并门槛会挡住；负责人决定后改成 `approver = "zhigang-du"` 和决定日期，`source` 注明出处。（R73 属于这一类，R74 属于第 3 款。）
- 裁定编号在合并前可能被别的 PR 占用，提交前 rebase 到最新 main，检查编号是否冲突。（TIME8 的 R74）
