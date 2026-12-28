# D15.2 资源控制（tasks）

本块尚未开块（resource group / runaway）。

## 从 P1 继承

以下函数在 `D14.2` 收尾时移交本块；每个函数在 tracker 的豁免表中写的是 "owned by D15.2"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] （D14.2）`StmtRUSummary.Add`、`StmtRUSummary.Merge`、`avgSumFloat`：语句摘要的 RU 统计列（`D14.2 spec §3.4`，`pkg/util/stmtsummary/statement_summary.go`）

## 资源组限额

- [x] （#1518）`RU_PER_SEC` 令牌桶限速、等待、`penalty`、错误 8251 / 8252（spec §8；实现主要在 `client-rust`）

## 跨块说明（供 `D12.14` 承接）

- `pkg/resourcemanager/*`（83 个 Go 协程池/运行时调度函数）在 `D15.2` 归类为 `X`（由 Tokio 原生替代）；读侧消费者为 `ADMIN CHECK TABLE` 默认路径 `FastCheckTableExec`（`pkg/executor/check_table_index.go:302-353`，归属 `D12.14`）。后续若移植 `D12.14` 的 `FastCheckTableExec`，需用 Tokio 原生实现并发度 3 的 worker pool，并保留 Go `workerpool` 的任务 panic 恢复与首错即取消语义。
