# D15.2 资源控制（tasks）

本块尚未开块（resource group / runaway）。

## 从 P1 继承

以下函数在 `D14.2` 收尾时移交本块；每个函数在 tracker 的豁免表中写的是 "owned by D15.2"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [ ] （D14.2）`StmtRUSummary.Add`、`StmtRUSummary.Merge`、`avgSumFloat`：语句摘要的 RU 统计列（`D14.2 spec §3.4`，`pkg/util/stmtsummary/statement_summary.go`）
