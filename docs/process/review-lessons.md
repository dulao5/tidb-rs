# 评审中反复出现的问题（review lessons）

评审（Lucky、Lydia）和合并（Maya）中**反复出现**的问题，写成可以照着自查的条目。开 PR 前对照一遍；评审时也按这里查。新的条目由 Maya 在合并后补充，每条写明来源 PR，便于回查。

借鉴自 ngaut/tidb 的 `docs/agents/agents-review-guide.md`（Apache-2.0），内容按本项目改写。

## 证据

- **"Go 上会 panic / 结果错误"必须在 Go v8.5.8 上用 SQL 实际复现过**，不能只靠读代码推断。复现的 SQL 和两边的原始输出贴在 issue 上。（#1017 / R73：说 `SHOW WARNINGS` 会 panic，实测只是多出一条空 `Warning 1105`，于是从 Art. 9.3 变成要 owner 决定的事项。#1019 / R74 则是评审在 3 节点集群上独立复现后才确认。）
- **没跑过的测试不能报"通过"**。`cargo check` 不编译测试代码；测试必须调用仓库里真实存在的 API。（#1016）
- 修 bug 的 PR 贴出**修复前失败、修复后通过**的原始输出（CLAUDE.md 第 17 条）。

## 和 Go 的行为对齐

- 单元测试里注入的固定值，可能掩盖真实集群上的缺失。依赖后台状态（safe_ts、低精度 TS、统计信息、缓存刷新）的函数要在 playground 上对比一次。（#1019：client-rust 的 safe_ts 后台刷新没有打开，`TIDB_BOUNDED_STALENESS` 在真实集群上总返回下界。）
- 列元数据（名字、类型、长度、flags、`table` 名）要和值一起比对。（#1030：CTE 输出列的 `table` 名、UNION 的 `NOT_NULL`。）

## 成对 PR 与 CI

- tracker 和 tidb-rs 的分支名必须相同；**先推 tidb-rs，再推 tracker**（tracker 的 CI 会检出同名的 tidb-rs 分支）。为了拿 CI artifact 先推 tracker 时，记得之后重跑一次 tracker CI。
- govec 向量要同时更新 `arm64/` 和 `amd64/` 两份。amd64 的那份从 `ubuntu-latest` 那次运行的 artifact 同步，可以先开 draft PR 拿到 artifact 再转正式 PR，省一轮 CI。（TIME6、TIME7）
- 新增 `blocked(...)` 临时桩时，**同一轮**更新 `scripts/stub_ratchet.tsv` 和 tracker 的 `data/stubs.tsv`，否则 tidb-rs 的 stub ratchet 或 tracker main 的 `parts.py scan` 会变红。（#1016）
- 合并后 tracker main 的 CI 要看一眼是否还是绿的。

## 裁定（rulings）

- `class = "divergence"` 的裁定只能由 owner 批准：没有 owner 批准记录时写 `approver = "pending-owner"`（不写 `approved`）；有记录时写 `approver = "zhigang-du"` 和 `approved = "YYYY-MM-DD"`，并在 `source` 里注明 owner 批准的出处。合并门槛要求 PR 里没有 `pending-owner` 的裁定。
- 裁定编号在合并前可能被别的 PR 占用，提交前 rebase 到最新 main，检查编号是否冲突。（TIME8 的 R74）
