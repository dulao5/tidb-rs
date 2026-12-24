# D07.3 distsql 请求构建与结果（tasks）

本块已完成：第 1 部分（#424）、第 2 部分（#436）、收尾（issue #1557，spec §3.4）。下面是从其他块移交来的条目。

## 从 P1 继承

P1 收尾（#48）时，各块把剩下的函数移交给真正使用它们的块。每个函数在 tracker 的豁免表中写的是"owned by <本块>"，本块完成前要移植并由 govec 覆盖（或改为正式豁免），然后从 tracker 豁免表中删除。

- [x] P1-1 （D00.1）`DistSQLContext.AppendWarning`、`DistSQLContext.Detach`、`StatementContext.GetOrInitDistSQLFromCache`：`pkg/distsql/context` 的字段类型属于 D14.0（runtime stats）和 D07.2（coprocessor 客户端）——已随 D07.3 第 1 部分（#418）移植到 `tidb-sessionctx`（`distsql_ctx.rs`、`stmtctx.rs`）并补单测
