# 围栏清单（例外与 X 类）

状态：初版（#262，2026-11-21）。格式见 [模板](../templates/fence.md)。这里只登记**今天从 SQL
能走到**的永久围栏，也就是例外或"不移植"（X）决定让用户看到"不支持"的地方。临时的
`blocked-by:<块>` 桩不在这里（tracker stubs.tsv，数量只降不升：`scripts/check_stub_ratchet.py`）。
行为不同而不是拒绝的差异写在偏差台账 `docs/testing/rulings.toml`。

tidb-rs 现在是只读计算节点：写路径、DDL、ANALYZE、导入、备份等由集群中的 Go TiDB 承担
（ROADMAP "不移植（X）"、宪章第四条 3 的"委托"类）。这些语句由规划器的入口拒绝，报 1235，消息带
`(blocked-by:<块>)` 标记，所以对照测试中按容差 T1 计为 unsupported。原型引擎已删除（#1627），本文
原来引用的原型代码和固定文案不再存在。

## F1 写语句与 DDL（委托给 Go TiDB）

- **边界**：所有写入和集群管理语句：`INSERT`、`REPLACE`、`UPDATE`、`DELETE`、`LOAD DATA`、
  `IMPORT INTO`、DDL（`CREATE` / `DROP` / `ALTER` / `TRUNCATE` / `RENAME` 表、库、索引）、
  `ANALYZE`、`ADMIN`、`SPLIT`、`BACKUP` / `RESTORE`、`GRANT` / `CREATE USER`、`LOCK TABLES`、`SAVEPOINT`
  等。`SELECT`、`SET`、`USE`、`SHOW` 等读语句和会话语句放行。`INSERT` / `REPLACE` / `UPDATE` /
  `DELETE` 的 PREPARE 放行，执行时才拒绝（R66）；假设索引（`CREATE INDEX ... TYPE HYPO`）放行。
- **理由**：ROADMAP "不移植（X）"：写路径、DDL、ANALYZE、导入、BRIE 由 Go TiDB 承担（D09.15、
  D09.17、D11.3、D12.14 等 X 块）；宪章第四条 3 "委托"：SQL 入口报明确的错误。
- **围栏位置**：`crates/planner/src/core/planbuilder.rs` 的 `PlanBuilder::build`（建普通索引、删普通索引和其他
  没有专门处理的语句）与 `crates/planner/src/optimize.rs` 的只读检查（其余语句）。
- **用户看到的确切错误**：`ERROR 1235 (42000): This version of TiDB doesn't yet support
  '<语句名> (blocked-by:<块>)'`，例如 `INSERT` 为 `'INSERT INTO (blocked-by:D09.15)'`，`ALTER TABLE`
  为 `'ALTER TABLE (blocked-by:D09.15)'`，`CREATE INDEX` 为 `'a CreateIndex statement (blocked-by:X)'`。
- **重开条件**：负责人决定 tidb-rs 承担写路径（结束只读阶段）。
- **测试**：`crates/server/tests/sql_end_to_end/refusals.rs::writes_and_ddl`（23 种语句，逐字比对消息）。

## F2 显式事务（已撤销，#547）

原来 `BEGIN`、`START TRANSACTION`、`COMMIT`、`ROLLBACK`、`SET autocommit = 0` 报 1235（"只读节点只有
autocommit"）。显式只读事务的例外 N11 D8 已由负责人批准（#146），这个围栏撤销。

## F3 ROLLBACK TO SAVEPOINT（写路径）

- **边界**：`ROLLBACK TO [SAVEPOINT] <名字>`。`SAVEPOINT <名字>` 本身由 F1 挡住。
- **理由**：savepoint 是事务内写缓冲的检查点，属于写路径（X；D05.2 plan 第 237 行建议 Savepoint 归 X）。
- **围栏位置**：`crates/planner/src/core/planbuilder.rs` 的 `PlanBuilder::build_simple`，执行器 `crates/executor/src/simple.rs` 再挡一次。
- **用户看到的确切错误**：`ERROR 1235 (42000): This version of TiDB doesn't yet support 'ROLLBACK TO SAVEPOINT (blocked-by:X)'`。
- **重开条件**：负责人决定 tidb-rs 承担写路径（结束只读阶段）。
- **测试**：`crates/server/tests/sql_end_to_end/refusals.rs::writes_and_ddl`。

## 其余条目（今天从 SQL 走不到围栏，或还没有围栏）

下面的例外"原则同意"或 spec 还在草案阶段。tidb-rs 今天照 Go 移植，或由 `blocked-by`
桩挡住，**还没有专门的围栏代码**。定稿实现时按模板补五段和测试：

| 例外 / X | 计划中的用户可见行为 | 现状 |
|---|---|---|
| B1 静态分区裁剪 | `tidb_partition_prune_mode = 'static'` 在使用该取值的语句上报错（N8 §3.3） | 照 Go 接受（`ss_tidb_partition_prune_mode`），没有围栏 |
| B2 v1 统计信息 | 只读 v2，v1 表按无统计处理 | 不报错，无围栏（行为差异，定稿时进台账） |
| B3 / B4 cascades 优化器 | 不移植；设置 `tidb_enable_cascades_planner` 的处理待 spec | 照 Go 接受该变量；`go-exception: EXC.B3` 标注的函数不移植 |
| B5 代价模型 v1 | `tidb_cost_model_version = 1` 在使用时报错 | 照 Go 接受，没有围栏 |
| D1 TiFlash / MPP | 只读阶段不做，边界桩隔开 | 读 TiFlash 副本的路径由 `blocked-by` 桩挡住 |
| N11 D10 | `tidb_replica_read` 非 leader 值报错 | 草案；现状见 `docs/compatibility.md` "TiKV client gaps"（显式只读事务的 D8 已定稿并实现，见 F2） |
| X：`SET GLOBAL` | 存放在 `mysql.global_variables` 里的变量报 1235，在同集群的 Go TiDB 上设置。实例变量只改本进程，照 Go 接受；所控制的子系统不在 tidb-rs 里的（如 `tidb_enable_ddl`）报 1235 | `SessionVars::set_global_sys_var`（`crates/sessionctx/src/variable/session.rs`）和 `crates/executor/src/set.rs` 的 `blocked("X", …)`；测试 `d053_c1_set_global_instance_scope_and_privileges` |
