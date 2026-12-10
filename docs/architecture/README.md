# tidb-rs 架构与工程文档

| 文件 | 内容 |
|---|---|
| [architecture.md](architecture.md) | 架构：两套栈与路由、服务器框架、协议、运行时、解析、优化器、执行器、schema/stats/plan/cop cache、chunk、分层、与 Go 的有意差异 |
| [engineering.md](engineering.md) | 工程方法：如何分析 Go v8.5.8、govec、领域/广度/深度、spec → PR → QA、如何找到上次做到哪里、技术负债、预设计、性能规划 |
| [architecture-diagram.html](architecture-diagram.html) | 架构图（C4 式逐级放大，7 张）：系统上下文、进程内结构、协议流入流出、SQL 处理流程、运行时、内存模型、分层 |
| [engineering-diagram.html](engineering-diagram.html) | 工程工作流图：仓库分工、Go 分析、govec、广度 × 深度、任务生命周期、进度来源、负债与性能 |
| [index.html](index.html) | 以上四项的入口页 |

HTML 图在浏览器中打开（本地 `open docs/architecture/index.html`，或 GitHub 上下载后打开）。

基线：tidb-rs `main` 88f5c060、tidb-rs-tracker `main` 8c03b80（2026-12-10）。数字（行数、桩数、块数、性能比值）是该日的快照；更新时请同步改正文和图。
