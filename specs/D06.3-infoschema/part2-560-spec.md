# D06.3 InfoSchema v2 Part 2 与 `#560`（700k 表内存、加载与 p99 性能）：spec

状态：待审定（`2026-12-21`）。本文档承接 [`spec.md`](./spec.md)（Part 1 与 `InfoCache` / 规划器同步查找基础），统一定义：

1. **前置修复（已拆出，不挂 `rs-native-opt`，排在 S1 之前，与 S1/S2 并行推进）**：§7.2.1 审计发现的现网 `main` 正确性/安全问题拆为两个独立前置 PR：
   - **前置修复 PR 1（`dulao5/tidb-rs#1430`）**：`InfoSchemaV2::table_exists_checked` + `VisibleChecker::enter`（仅 `Ok(false)` 即 `ErrTableNotExists` 跳过 `SelectPriv`，其余非 `ErrTableNotExists` 元数据/存储错误落回 `SelectPriv` 检查，既不泄露行也不经报错泄露表名，且不影响有权限用户查看 binding）。
   - **前置修复 PR 2（`dulao5/tidb-rs#1431`）**：`snapshot_reader()` / `schema_table_infos()` 严格解码与 `version > 5` 按表隔离、`record_incompatible_table` 经 `has_incompatible: AtomicBool` 在列表层隐藏（保留多版本 `by_name`/`by_id` 与直接查 `1105` 优先）、`apply_drop_table_v2` / `apply_drop_schema_v2` 不兼容表 tombstone、以及 `table_by_id_resident_checked` / `LatestTableLookup::Incompatible` / `LatestTableByNameLookup::Incompatible` 与全部 `_checked` / 透传 `1105` 调用方修复。
2. **D06.3 Part 2 收口范围**（S2）：剩余 24 个函数（23 个移植 + 1 个豁免为 `X`）、消除全部 2 个 `blocked-by:D06.3` 临时桩（含高优先级预加载表防驱逐 `PreloadedInfoSchema`）、更新 `govec` `infoschema` 领域，并立即将 `D06.3` 写入 `data/blocks_done.tsv` 收口（不等待 `#560` 性能切片）。
3. **`#560` 700k 表 InfoSchema v2 性能专项**（S1、S3–S5）：遵循“先实测、再优化”原则，建立 Go TiDB `v8.5.8` 与 `tidb-rs` 同口径可复现 100k / 300k / 700k 表基准（S1），再以 3 个独立 `rs-native-opt` 切片分别消除 p99 停顿悬崖（S3）、压缩索引布局与热路径零分配（S4）、落地 Stage-1 零 AST 流式键名校验全量扫描与非饿死分批重载（S5）。

所属 crate：`tidb-infoschema`（N0 rank 9）、`tidb-domain`、`tidb-sessiontxn`、`tidb-planner`、`tidb-executor`、`tidb-session`、`poc-session`（严格遵守 `layers.toml` 分层秩次，不引入反向依赖）。基准源码：TiDB `v8.5.8`（Go 路径默认相对于 `pkg/`）。

> **估算声明**：本文中所有在 S1 基准实测之前根据源码结构体字段与容器开销推算的内存字节数、分配次数、锁持有时间与容量占比，均显式标注为**估计（基于源码结构推算，待 S1 基准实测验证）**，不作为实测结论。

> **PR 标记约定**：前置修复 PR（`dulao5/tidb-rs#1430`、`dulao5/tidb-rs#1431`）属于现网正确性/安全修复，**不挂 `rs-native-opt`**、不等待 S1。所有 `#560` 性能切片（S3–S5）PR 必须携带标签 `rs-native-opt`，并在 PR 正文注明 `not a Go port / 不对应 Go 实现`；每个切片 PR 必须附 S1 同口径前后对照基准数据，并通过全量 `govec_infoschema`（220 场景 + 种子 1–8）与 Go/Rust 语义等价测试。

---

## 1. D06.3 精确账本与收口边界

### 1.1 函数统计（总计 270 个）

基于 `scripts/converge.py --block D06.3` 与 `tidb-rs-tracker/data/func_blocks.tsv` 核对（295 个中 25 个已归 `X`）：

| 类别 | 数量 | 说明与位置 |
|---|--:|---|
| 已匹配（`converge.py`） | **202** | Part 1（184 个：PR 1a 120 + PR 1b 64）+ `cache.rs`（16 个，含 `InfoCache.gcOldVersion` 已完成，`crates/infoschema/src/cache.rs:449`）+ `init`（1 个，`crates/infoschema/src/infoschema.rs:195`）+ `TableIsView`（1 个，`crates/planner/src/core/plan_cache_utils.rs:117`） |
| 永久豁免 | **44** | v1（42 个，负责人 `2026-11-14` 决定，见 [`spec.md`](./spec.md) §1.2）+ `internal/sizer.go` 的 `Sizeof`、`sizeOf`（2 个，A3，见 [`spec.md`](./spec.md) §5.3） |
| Part 2 待移植 | **23** | 全部位于 `pkg/infoschema/infoschema.go`（§1.2），对 D06.2 / D06.4 / D06.5 / D06.6 **零未满足依赖** |
| Part 2 划为 `X` | **1** | `SessionExtendedInfoSchema.DetachTemporaryTableInfoSchema`（`pkg/infoschema/infoschema.go:915`） |
| **合计** | **270** | `202 + 44 + 23 + 1 = 270`（`missing 66` 另不含缺少文件的 `sizer.go` 2 个） |

### 1.2 剩余 24 个 Part 2 函数全量清单

| Go 符号（`pkg/infoschema/infoschema.go`） | 行号 | 处理方式 | 目标与说明 |
|---|--:|---|---|
| `NewSessionTables` | 705 | 移植 | `crates/infoschema/src/infoschema.rs`：构造空 `SessionTables` |
| `SessionTables.TableByName` | 713 | 移植 | 按 `schema.l` / `table.l` 查找 |
| `SessionTables.TableExists` | 723 | 移植 | 委托 `TableByName` |
| `SessionTables.TableByID` | 729 | 移植 | 按 `idx2table[id]` 查找 |
| `SessionTables.AddTable` | 735 | 移植 | `ensure_schema` + 重名/重 ID 返回 `ErrTableExists` + `debug_assert_eq!(db.id, tbl.meta().dbid)` |
| `SessionTables.RemoveTable` | 754 | 移植 | 删除表与 `idx2table`，空库时删除 `schema_map` 条目 |
| `SessionTables.Count` | 774 | 移植 | 返回 `idx2table.len()` |
| `SessionTables.SchemaByID` | 779 | 移植 | 遍历 `schema_map` 匹配 `db_info.id == id`（按 M-MAPORDER 确定性序或 `BTreeMap`） |
| `SessionTables.ensureSchema` | 789 | 移植 | 不存在时创建 `SchemaTables` |
| `SessionTables.schemaTables` | 799 | 移植 | 返回对应库的可变/不可变引用 |
| `SessionExtendedInfoSchema.TableByName` | 822 | 移植 | 优先级：`local_temporary_tables` → `mdl_tables` → `base` |
| `SessionExtendedInfoSchema.TableInfoByName` | 839 | 移植 | 委托 `TableByName` + `get_table_info` |
| `SessionExtendedInfoSchema.TableInfoByID` | 845 | 移植 | 委托 `TableByID` + `get_table_info` |
| `SessionExtendedInfoSchema.FindTableInfoByPartitionID` | 851 | 移植 | 委托 `FindTableByPartitionID` + `get_table_info` |
| `SessionExtendedInfoSchema.TableByID` | 859 | 移植 | 先查 `table_id_is_valid(id)`，优先级同 `TableByName` |
| `SessionExtendedInfoSchema.SchemaByID` | 880 | 移植 | 优先级同上（即使原库已删除仍返回保留的过期 `DBInfo`） |
| `SessionExtendedInfoSchema.UpdateTableInfo` | 898 | 移植 | 懒初始化 `mdl_tables` 并调用 `add_table(db, tbl)`（经内部可变性，§2.1） |
| `SessionExtendedInfoSchema.HasTemporaryTable` | 910 | 移植 | `local_temporary_tables.count() > 0 \|\| base.has_temporary_table()` |
| `SessionExtendedInfoSchema.DetachTemporaryTableInfoSchema` | 915 | **`X`（永久）** | Go `v8.5.8` 唯一调用方为 `pkg/table/temptable/infoschema.go:44`（`DetachLocalTemporaryTableInfoSchema`）；`pkg/table/temptable` 在 D06.4 收口时已整体划为 `X`（只读节点无本地临时表写路径/分离语义） |
| `TableIsSequence` | 255 | 移植 | 调用 `TableByName` 并返回 `tbl.meta().is_sequence()`（出错返 `false`） |
| `SchemaByTable` | 291 | 移植 | 含 `dbid <= 0` 时回退 `TableByID(table_info.id)` 再取 `SchemaByID(tbl.meta().dbid)`（§2.2） |
| `AllSchemaNames` | 392 | 移植 | 调用 `is.all_schema_names()` 提取每个 `CIStr.o` |
| `GetSequenceByName` | 473 | 移植 | 读侧 `SequenceTable` trait（仅 `LASTVAL` / `get_sequence_id`；`NEXTVAL` / `SETVAL` 维持 `X`，§2.2） |
| `FindTableByTblOrPartID` | 927 | 移植 | 先查 `TableByID`，未命中再查 `FindTableByPartitionID` |

### 1.3 待消除的 2 个 `blocked-by:D06.3` 桩与收口边界

`tidb-rs-tracker/data/stubs.tsv` 中当前仅存 **2** 个 `D06.3` 临时桩：

1. **`crates/planner/src/core/preprocess.rs:try_lock_mdl_inner`**（定义 `:1553`，桩在 `:1640-1645`）：因缺少 `SessionExtendedInfoSchema.UpdateTableInfo` 而在事务快照与 domain 表定义不一致时返回 `blocked("D06.3", ...)`。S2 完成后彻底消除（§2.1）。
2. **`crates/planner/src/core/plan_cache_utils.rs:not_resident`**（定义 `:137`，调用点 `:151, :162, :172, :182`）：因同步规划阶段表未命中 SIEVE 缓存时返回 `blocked("D06.3", ...)`。S2 通过语句级表引用钉住（`PreloadedInfoSchema`）+ 异步边界回填重试彻底消除（§2.3）。

> **非 D06.3 归属说明**：`crates/infoschema/src/infoschema_v2.rs:2391` 中 `apply_recover_schema` 的 `Mutator.ListSimpleTables` 桩归属 `D06.2`（Part 2），不计入 `D06.3`。

**块收口边界**：**S2 合入后**（0 个 `D06.3` 桩、`DetachTemporaryTableInfoSchema` 划入 `X` 后 `converge.py` 达成 `225/269` 移植 + `44` 永久豁免（合计覆盖原 `270` 个函数中非 `X` 的 `269` 个）、`govec_infoschema` 更新并通过），立即在 `tidb-rs-tracker/data/blocks_done.tsv` 关闭 `D06.3`，**不等待 `#560` 性能切片 S3–S5**。

---

## 2. S2 设计：Part 2 正确性、钉住预加载表与 D06.3 收口

### 2.1 `SessionTables`、`SessionExtendedInfoSchema` 与 `try_lock_mdl_inner` 接线

#### 内部可变性与接口适配

Go 的 `SessionExtendedInfoSchema.UpdateTableInfo` 通过指针接收者原地懒初始化并写入 `MdlTables`。Rust 规划器侧持有的是共享不可变引用 `&dyn InfoSchemaLookup`（`crates/planner/src/core/preprocess.rs:1557`），且当前 `tidb_sessiontxn::sctx::InfoSchemaRef` 与 `tidb_executor::glue::InfoSchemaRef` 均为具体类型 `Arc<InfoSchemaV2>`。为保持最小侵入且符合 Rust 借用安全与 N3/M-LOCK 约束：

```rust
pub struct SessionTables {
    schema_map: BTreeMap<String, SchemaTables>, // BTreeMap 保障确定性遍历序（M-MAPORDER）
    idx2table: HashMap<i64, TableRef>,
}

pub struct SessionExtendedInfoSchema {
    base: Arc<dyn InfoSchema>, // 生产路径包裹 InfoSchemaV2（或经 PreloadedInfoSchema 叠层）
    local_temporary_tables: RwLock<Option<SessionTables>>, // 只读栈生产为 None；单测/govec 可注入
    mdl_tables: RwLock<Option<SessionTables>>,
}
```

- **锁约定（M-LOCK）**：`local_temporary_tables` 与 `mdl_tables` 使用 `parking_lot::RwLock`，绝不跨 `await` 持锁；读方法（`table_by_name` / `table_by_id` / `schema_by_id`）仅短持读锁查内存 map，不阻塞 `base`；`update_table_info(&self, db: Arc<DBInfo>, tbl: TableRef) -> Result<(), Error>` 在写锁内 `get_or_insert_with(SessionTables::new)` 并调用 `add_table(db, tbl)`。
- **注意 `base` 的同步/异步分离**：`crates/infoschema/src/infoschema.rs` 新增面向内存与异步双端清晰的 `InfoSchema` / `SessionInfoSchema` trait（满足 `Send + Sync`），同步规划路径继续经 `InfoSchemaLookup`（`crates/planner/src/core/plan_cache_utils.rs:52`）零阻塞调用：
  - 在 `InfoSchemaLookup` 上增加可选方法（默认返回 `Err` / `None`）：`fn update_table_info(&self, _db: Arc<DBInfo>, _tbl: TableRef) -> Result<(), Error>`，仅 `SessionExtendedInfoSchema` 覆写并写入 `mdl_tables`；或者在 `SessionExtendedInfoSchema` 的 `InfoSchemaLookup` 实现中直接共享 `Arc<RwLock<Option<SessionTables>>>`，使得 `snapshot()` 返回的新 `Arc<dyn InfoSchemaLookup>` 与原事务会话共享同一份 `mdl_tables`——这样同一事务后续语句自动看到已通过 MDL 锁更新的最新表定义，与 Go 语义一致！
  - `crates/infoschema/src/infoschema.rs` 中 `SessionTables` 的 `SchemaByID` 遍历使用 `BTreeMap`（确定性顺序，M-MAPORDER）。
- **与 `GetTxnInfoSchema` / `GetDomainInfoSchema` 的接线**：
  - `crates/sessiontxn/src/isolation/base.rs:210,785`（`get_txn_info_schema_base` / `get_txn_info_schema`）
  - `crates/session/src/txnmanager.rs:115`（`TxnManager::get_txn_info_schema`）
  - `crates/session/src/session.rs:1406`（`SessCtx::get_domain_info_schema`）
  - 在不一次性改写所有仍要求 `Arc<InfoSchemaV2>` 的下游执行器调用点的前提下，为事务上下文提供惰性绑定的 `mdl_tables: Arc<RwLock<Option<SessionTables>>>`（随事务开启/重置清空，随 `SessionExtendedInfoSchema` 共享），同时保持 `base_v2(&self) -> Arc<InfoSchemaV2>` 访问器供需要底层 `InfoSchemaV2` 快照的 `executor` 与 `downcast` 路径使用（例如 `crates/session/src/session.rs:1419-1423`）。
  - 在 `crates/planner/src/core/preprocess.rs:1634-1646`：当 `!same_table` 时，从 `domain_is.schema_by_id(tbl.dbid)`（或 `domain_accessor` 补充 `latest_schema_by_id`；若 `db` 缺失按 Go 报错）取出 `Arc<DBInfo>`，复用 `domain_is.full_table_by_name` 或 `table_from_meta` 构造 `TableRef`，调用 `is.update_table_info(db, tbl_ref)?`（若 `mdl_tables` 中同表已存在则返回 `ErrTableExists`，与 Go `AddTable` 一致），彻底移除 `blocked-by:D06.3` 桩！
  - 在 `crates/poc/session/src/router/mod.rs:2688-2699`：移除注释及逻辑中针对 `D06.3` `UpdateTableInfo` 的特判说明（保留对其他非 `D06.3` 块 `AS OF` 边界错误的通用转发，避免误伤其他块），并补测 `PREPARE ... AS OF` 跨 schema 变更场景在新栈正常通过。

> **实现核查点**：`try_lock_mdl_inner`（`preprocess.rs:1630-1632`）在 `tbl.revision != table_info.revision && !vars.is_pessimistic_read_consistency()` 时会调用 `check_table_change` 并可能返回一个隐藏了新索引的副本 `tbl`。传给 `update_table_info` 的 `TableRef` 必须使用 `check_table_change` 返回后的 `tbl`（而非原始 `domain` 表），与 Go 语义一致。若原 `domain_is` 返回的 `TableRef` 底层 `meta` 与副本指针不同，则用副本 `Arc<TableInfo>` 经 `table_from_meta`（或 `mock_table_from_meta`）构建新 `TableRef` 存入 `mdl_tables`，严禁修改共享 `Arc<TableInfo>`（N13）。

### 2.2 5 个接口辅助函数与只读 `SequenceTable`

1. **`SchemaByTable(is, table_info)`**（`pkg/infoschema/infoschema.go:291`）：
   - `table_info == None` → `None`；
   - `table_info.dbid > 0` → `is.schema_by_id(table_info.dbid)`；
   - `table_info.dbid <= 0` → **回退路径**：先调用 `is.table_by_id(table_info.id)` 取表对象，若命中再调用 `is.schema_by_id(tbl.meta().dbid)`（`async` 版本用于 `InfoSchemaV2` 异步查找，同步规划接口继续复用 `InfoSchemaLookup`）。
2. **`AllSchemaNames(is)`**（`:392`）：调用 `is.all_schema_names()` 并收集 `CIStr.o` 为 `Vec<String>`。
3. **`FindTableByTblOrPartID(is, id)`**（`:927`）：先 `is.table_by_id(id)`；命中返回 `(Some(tbl), None)`；未命中则调用 `is.find_table_by_partition_id(id)` 返回 `(tbl, part_def)`。
4. **`TableIsSequence(is, schema, table)`**（`:255`）：调用 `is.table_by_name(schema, table)`；成功返回 `tbl.meta().is_sequence()`，错误返回 `false`。
5. **`GetSequenceByName(is, schema, sequence)`**（`:473`）：
   - 在 `crates/infoschema/src/table/mod.rs`（或 `infoschema.rs`）定义只读 **`SequenceTable` trait**（仅含 `fn get_sequence_id(&self) -> i64;`），并为 `TableCommon`（或 `Table` 的 `as_sequence_table(&self) -> Option<&dyn SequenceTable>`）实现；`NEXTVAL` / `SETVAL` / `GetSequenceBaseEndRound` 维持 `X`（见 `crates/infoschema/src/tables/mod.rs:66-72`）。
   - `GetSequenceByName` 调 `is.table_by_name(schema, sequence)`；若 `!tbl.meta().is_sequence()` 返回 `ErrWrongObject.gen_with_stack_by_args(schema, sequence, "SEQUENCE")`；否则返回 `Arc<dyn SequenceTable>`（如 `Arc<dyn Table>` 视图或包装）。
   - 若未来 `crates/infoschema/src/infoschema.rs:init` 需接线 `util.GetSequenceByName` 钩子，仅在存在真实调用方时接入（避免空钩子）。

### 2.3 最高正确性优先级：语句级预加载表钉住（消除 `not_resident`）

#### 根因

在 700k 表 + 较紧 `tidb_schema_cache_size`（或高并发 DDL/扫描驱逐）下，`load_stmt_tables`（`crates/session/src/session.rs:396`）当前通过 `is.table_by_name(...)` 把表加载进 SIEVE 后**立即丢弃返回的 `TableRef`**。在 `load_stmt_tables().await` 返回到同步规划器调用 `table_by_name_resident` / `table_by_id_resident` 的窗口期内，其他并发语句可能将刚加载的表从 SIEVE 驱逐，导致规划器命中 `not_resident()`（`crates/planner/src/core/plan_cache_utils.rs:137`）并误报 **`1235 blocked-by:D06.3`**！

#### 设计：通用 `PreloadedInfoSchema` + 异步边界补洞重试

将现有的视图专用 `PreloadedViewIS`（`crates/executor/src/infoschema_reader.rs:3932`）上提并泛化为共享的 **`PreloadedInfoSchema`**（置于 `crates/planner/src/core/plan_cache_utils.rs` 或 `crates/infoschema`，供 `session` / `planner` / `executor` 复用，消除重复实现）：

```rust
#[derive(Clone, Default)]
pub struct PinnedTables {
    /// `(schema.l, table.l) -> TableRef`
    pub by_name: HashMap<(String, String), TableRef>,
    /// `table_id -> TableRef`
    pub by_id: HashMap<i64, TableRef>,
    /// `partition_id -> TableRef`（从被预加载分区表的 PartitionInfo 展开，保障 find_table_by_tbl_or_part_id 永不 miss）
    pub by_part_id: HashMap<i64, TableRef>,
}

pub struct PreloadedInfoSchema {
    inner: Arc<dyn InfoSchemaLookup>,
    pinned: Arc<PinnedTables>,
}
```

1. **叠层顺序（严格不可颠倒）**：
   `SessionExtendedInfoSchema`（`local_temporary_tables` → `mdl_tables`）→ `PreloadedInfoSchema`（`pinned`）→ `InfoSchemaV2`（SIEVE）。
   - `SessionExtendedInfoSchema` 永远优先于 `PreloadedInfoSchema`，确保 `UpdateTableInfo` 写入的新版表定义不会被语句预加载的旧 `TableRef` 遮蔽。
   - `PreloadedInfoSchema::snapshot()` 仅 `Arc::clone(&self.pinned)` 与 `self.inner.snapshot()`，零 map 复制。
2. **绝不泄露到长生命周期对象的不变量（Non-Retention Invariant）**：
   - `PreloadedInfoSchema` 与 `Arc<PinnedTables>` **仅在单次 `execute_stmt` / `prepare_stmt` / `router::prepare_cacheability` 编译栈帧内存在**，随 RAII guard / 作用域退出（含正常返回、错误与 future 取消）立即释放。
   - **计划缓存条目（`PlanCacheValue`，含非预处理计划缓存条目）、预处理语句（`PreparedStmtInfo` / `PreparedStmtCore` / `StmtCache`）、SQL 绑定缓存（`SessionBindingHandle`）及 `SessCtx` / `SessionCore` 长生命周期字段严禁持有 `PreloadedInfoSchema`、`Arc<PinnedTables>` 或任何间接包裹了 `PreloadedInfoSchema` 的 `InfoSchemaLookup` 引用**（防止跨语句滞留已 `DROP` 的表对象导致内存泄漏或读到过期 schema）。
   - 单元测试硬约束：通过 `Arc::downgrade(&pinned)` 保留 `Weak<PinnedTables>`，断言语句编译结束（含成功、出错、重试后）`weak.upgrade().is_none()` 且 `Arc::strong_count` 立即归零。
3. **`load_stmt_tables` / `load_stmt_tables_into` 返回并钉住 `TableRef`**：
   - 收集范围不变（主表、CTE 尝试、`EXECUTE` 解包、`PREPARE` 预解析、递归视图内表，以及 `live_domain_is` 的版本偏差表），但将 `is.table_by_name` 成功返回的每一个 `TableRef` 写入对应版本 `schema_meta_version` 的局部 `PinnedTables`（同时登记 `by_name`、`by_id` 及 `partition.definitions` 中的所有 `by_part_id`）。
   - 对 `live_domain_is`（`crates/session/src/session.rs:485-495`）单独持有局部 `domain_pinned: Arc<PinnedTables>`，供 `try_lock_mdl_inner` 查最新 domain 表时使用，杜绝紧 SIEVE 下 MDL 回退路径的驱逐 miss。
   - 对于 `load_tables` 中 `is_incompatible_metadata(&err)`（Layer 3 `1105`），仍立刻透传错误；对于 `ErrTableNotExists`，不写入 `pinned`（留给规划器报 `1146`）。
4. **残余未命中（Residual Miss）追加钉住与进展驱动重试（彻底删除 `blocked("D06.3")`）**：
   - 将 `crates/planner/src/core/plan_cache_utils.rs:137` 的 `not_resident()` 替换为**非 `blocked` 的内部重试哨兵错误** `ErrTableNotResident`（携带缺失目标是 `ByName(schema, table)` 还是 `ById(table_id)` 及 `schema_version`），**严禁再调用 `blocked("D06.3", ...)`**。
   - 保持 `incompatible_error_by_name` / `incompatible_error_by_id`（D06.5 Layer 3 `1105`）和 `ErrTableNotExists`（`1146`）优先级高于 `ErrTableNotResident`。
   - **如何向当前语句的钉住集合追加新表**：语句作用域独占持有 `pinned: Arc<PinnedTables>`（以及 `domain_pinned: Arc<PinnedTables>`），`PinnedTables` 不含内部锁。每次异步边界（`execute_stmt`、`prepare_stmt`、`router::prepare_cacheability`，复用/扩展 `handle_sieve_miss_retry`，`crates/session/src/session.rs:953`）捕获 `ErrTableNotResident` 后：
     1. 先丢弃上一轮同步编译创建的 `PreloadedInfoSchema` 与叠层 `SessionExtendedInfoSchema` 包装（释放对 `pinned` 的额外 `Arc` 引用，使引用计数回到 `1`）；
     2. 异步调用 `is.table_by_name` / `is.table_by_id_checked` 加载目标表（`refill = true`）；
     3. 若加载成功，对局部 `pinned`（或 `domain_pinned`）调用 **`Arc::make_mut(&mut pinned)`** 原地插入 `by_name`、`by_id` 及分区表全部 `by_part_id`（零锁、零竞态、编译期完全不可变；独占引用下为 O(1) 原地追加，零整表复制）；
     4. 用新的 `Arc::clone(&pinned)` 重建薄包装叠层 `SessionExtendedInfoSchema -> PreloadedInfoSchema -> InfoSchemaV2` 后重新进入同步规划。
   - **基于进展（Progress-Based）的终止条件**（替代现网固定 `MAX_SIEVE_MISS_RETRIES = 8`，`crates/session/src/session.rs:389`）：
     - 固定 8 次上限无法保证“SIEVE 仅容 1 张表、单条 SQL 引用 20 张表时永不失败”，因此改为**进展驱动**：记录本轮重试前后的 `(pinned.by_id.len(), domain_pinned.by_id.len())`；只要本轮成功钉入了**至少 1 张此前未钉入的新表**（总计数严格增加），即清零 `no_progress_retries` 并继续循环，**不受固定 8 次上限截断**；
     - 仅对**无新表进展**（如同一张表反复 miss 未能钉入）设安全上界 **`MAX_NO_PROGRESS_RETRIES = 2`**；
     - 另对单语句极端病理引用表数设防 OOM 硬上限 **`MAX_PINNED_TABLES_PER_STMT = 4096`**。
   - **无进展 / 超限时的明确错误（严禁返回 `blocked` / `1235`）**：
     - 若加载返回 `ErrTableNotExists`（`1146`）或 `is_incompatible_metadata`（`1105`），直接透传对应错误；
     - 若无进展重试达 `MAX_NO_PROGRESS_RETRIES`（如并发 DDL 删除/改版本导致目标表无法钉入，或无活跃 `InfoSchema`），或触发 `MAX_PINNED_TABLES_PER_STMT` 防 OOM 上限，返回与 Go 及现有 `handle_sieve_miss_retry`（`crates/session/src/session.rs:968,989`）一致的 **`tidb_domain::ErrInfoSchemaChanged`（`[domain:8028]`）**，**绝不返回 `1235 blocked-by:D06.3`**。
   - 如此保证：**无论 SIEVE 容量缩到多小（甚至 1 个条目）或并发驱逐多剧烈，只要 TiKV 中表存在且兼容（且未超出单语句 4,096 表防 OOM 上限），即使单条 SQL 引用 20 张以上表，规划器也绝不会因为 SIEVE 驱逐而返回 `1235` 错误！**

### 2.4 `govec` 更新与 D06.3 收口验证清单

1. **tracker `govec/domains/infoschema.go`**：
   - 将已移植的 Part 2 函数（`SessionTables` 10 个、`SessionExtendedInfoSchema` 8 个、5 个接口辅助函数）从 `Exempt` 中移出并加入生成场景（覆盖：`SessionTables` 增删查计数/空库清理/过期 `DBInfo` 保留；`SessionExtendedInfoSchema` 三层优先级、无效 tableID、`UpdateTableInfo` 懒初始化与重复添加报错、`HasTemporaryTable`；`SchemaByTable` 的 `dbid <= 0` 回退；`FindTableByTblOrPartID`；`TableIsSequence`；`AllSchemaNames`）。
   - 清理过期条目：`TableIsView`、`init`、`InfoCache` 中已完成项与 `cache.rs` 覆盖范围保持准确；`DetachTemporaryTableInfoSchema` 明确标为 `X`（理由：唯一调用方 `pkg/table/temptable/infoschema.go:44` 已在 D06.4 收口时划为 `X`）。
   - `GetSequenceByName` 若因 `util.SequenceTable` 写侧方法无法构造完整 Go mock，在测试中仅验证读侧 `get_sequence_id` 与非 sequence 返回 `ErrWrongObject` 并在 `Exempt` 注明。
2. **收口检查**：
   - `scripts/converge.py --block D06.3`：`DetachTemporaryTableInfoSchema` 移入 `X` 后为 `225/269` 移植 + `44` 永久豁免（42 v1 + 2 `sizer.go`），`0` 缺失、`0` 多余、`0` 重复。
   - `data/stubs.tsv`：`0` 个 `blocked-by:D06.3` 桩。
   - 紧 SIEVE 压力回归单测：构造 `tidb_schema_cache_size` 仅够容纳 1 张表的 `InfoSchemaV2`，在 `load_stmt_tables` 与 `Compile` 之间并发触发驱逐，验证 `SELECT`、`JOIN`（含**单条 SQL 引用 20 张表、超过原固定 8 次上限**）、分区表查询、视图查询、`PREPARE`、MDL 更新、残余未命中进展驱动重试全部成功且零 `1235` 错误；并断言语句返回/报错/取消后 `Weak<PinnedTables>::upgrade().is_none()`；以及对无进展/并发删表返回 `ErrInfoSchemaChanged`（`[domain:8028]`）而非 `1235`。
   - `data/blocks_done.tsv` 登记 `D06.3` 收口。

---

## 3. `#560` 现状瓶颈推算（全部为估计，待 S1 实测验证）

根据当前源码结构（`crates/infoschema/src/infoschema_v2.rs`、`sieve.rs`、`tables/mod.rs`、`table/mod.rs`、`meta/mod.rs`、`crates/domain/src/domain.rs`、`crates/parser/src/model.rs`）识别出 5 个高杠杆瓶颈：

| 瓶颈 | 源码位置 | 影响机制（**估计，基于源码结构推算，待 S1 基准实测验证**） | 对应切片 |
|---|---|---|---|
| **SIEVE 262k 条目悬崖** | `crates/infoschema/src/sieve.rs:27-33, 312-326, 422` | `SNAP_SHARDS = 64` × `SNAP_MAX_SHARD_ENTRIES = 4_096` = `262,144`。当缓存表数达 700k（均值 `~10,938/shard`）时，全部 64 个分片超过上限，**无锁读快照被彻底禁用**，每次 `get()` 全部退回单一全局 `self.mu.lock()`，与 `set()`/`remove()`/`evict()` 串行竞争 | S3 |
| **`table_info_mem_size` 低估** | `crates/infoschema/src/table/mod.rs:375-397`、`tables/mod.rs:432` | 仅统计 `TableInfo` 及其部分字段长度，未计入 `TableCommon`（6 个 `Vec<ColumnRef>` 缓存）、`Column`/`Index` 封装结构、`FieldType` 字符串、jemalloc 分配粒度与 `Vec` 冗余容量。导致 `512 MiB` 上限下实际缓存远超 `512 MiB` RSS，并提前触发 262k 悬崖 | S3 |
| **`GCOldVersion` 双写锁全表扫** | `crates/infoschema/src/infoschema_v2.rs:921-954` | 同时持有 `by_name.write()` 与 `by_id.write()`，逆序扫描整棵 700k–1.4M 条目的 `BTreeMap` 查找最多 1,024 个待删项；即使可删项为 0，也全量扫树并阻塞全部读查询（可能达数十毫秒级停顿，**估计**） | S3 |
| **索引布局冗余与热路径分配** | `crates/infoschema/src/infoschema_v2.rs:63-70, 120-141, 466-486, 1518-1632`；`crates/parser/src/model.rs:237` | 每张单版本表存两份 `TableItem`（`by_name` + `by_id`，每份 128 B + 4 次堆分配）外加 `NameKey`（56 B + 2 次堆分配），合计约 **~595–685 B/表、~10 次堆分配/表**（700k 表约 **~417–480 MiB**、**~7M 个小对象**；若名长 >16 B 或多版本未回收则更高——**估计**）。每次 `table_by_name_resident` 还克隆 `CIStr` 构造 `TableByNameHelper.end`，并在 `incompatible_by_name` 为空时仍执行两次 `to_lower()` 分配与读锁 | S4 |
| **全量加载严格解码与 2.8M 次独立写锁** | `crates/domain/src/domain.rs:1670-1672`、`crates/infoschema/src/meta/mod.rs:1052-1159`、`crates/infoschema/src/infoschema_v2.rs:959-1099`、`builder.rs:1104-1106` | 全量加载对 700k 张表**无条件调用 `unmarshal_json_strict`** 完整构造 `TableInfo`；`reset_before_full_load` 克隆全量 700k `TableItem` 到临时 `Vec` 后执行 1.4M 次独立 `btree_set` 写锁；`create_schema_tables_for_db` 再执行 1.4M 次独立写锁（合计 **~2.8M 次独立写锁**，**估计**） | S5 |

---

## 4. S1 设计：可复现 700k 表基准与胜出判据（先实测）

**前置约束**：S1 未合入并产出一份基线报告前，**不合入任何 S3–S5 性能优化代码**。S1 可与 S2 并行推进。

### 4.1 基准工具布局

在仓库内新增可复现的 Go `v8.5.8` 与 `tidb-rs` 同口径对比工具（建议置于 `tools/bench/infoschema-700k/`，含 Go 基准程序、Rust 基准二进制/ignored bench、`run.sh` 驱动脚本与 JSON 输出解析器）：

- **数据规模**：**100,000 / 300,000 / 700,000** 张表（多库分布，例如 100 库 × 1k / 3k / 7k 表；包含少量典型特殊属性表如分区/TTL/TiFlash 模拟真实 must-load 占比，同时覆盖混合大小写表名与 10–30 字节真实命名分布）。
- **缓存配置**：
  - **有界模式**：`tidb_schema_cache_size = 512 MiB`（默认），分别测试 `10k` 与 `50k` 热表工作集；
  - **无界模式**：`tidb_schema_cache_size = 0`（Go 为 v1 全量常驻，Rust 为不限容量 v2 全量加载热表或全量驻留对照），同时测 700k 全缓存压力（`tidb_schema_cache_size = 16 GiB` 触发 Rust 当前 262k 悬崖）。
- **内存后端**：支持基于相同预生成 KV 快照的内存存储（隔离 TiKV 网络抖动，测纯 `InfoSchema` + `meta` 解码/索引/SIEVE/GC 开销）以及可选的真实/mock 延迟读取模式（反映 `loadTableInfo` 并发 miss）。

### 4.2 同口径采集指标（Go `v8.5.8` vs `tidb-rs`）

1. **常驻内存（RSS 与分配器字节）**：
   - 进程 RSS（`/proc/self/status` `VmRSS` 与 `VmHWM` 峰值，折算 `bytes/table`）；
   - Rust：`tikv-jemalloc-ctl` 的 `allocated`、`active`、`resident`；
   - Go：`runtime.MemStats`（`HeapAlloc`、`HeapInuse`、`HeapSys`、`NumGC`、`PauseNs`、`PauseTotalNs`），并支持 `GODEBUG=gctrace=1` 交叉核验 Go GC STW 暂停分布。
2. **全量加载耗时（wall time & CPU time）**：
   - 首次冷启动全量加载（meta scan + `InitWithDBInfos`）；
   - 第二次全量重载（含 `reset_before_full_load` 旧条目打 tomb 与新条目写入）；
   - **S5 扫描策略专项对比（100k / 300k / 700k 表）**：拆分测量 meta 扫描阶段的三种模式 CPU 与 wall time：(i) 现网全量 `unmarshal_json_strict`（构造完整 AST）、(ii) **已锁定的局部 Mode B 零 AST 流式键名校验**（§7.2）、(iii) 纯 `id`/`name`/`version`/`must_load` 快速扫描（仅作成本下界参照，不作生产方案）。若 (ii) 在 700k 表下较 (iii) 出现明显退化，持实测数据回找 Maya 重议。
3. **增量 `ApplyDiff` 延迟（p50 / p99）**：
   - DDL 扰动（`CREATE TABLE` / `ALTER TABLE` / `DROP TABLE` / `RENAME TABLE` 混合流）。
4. **并发查询延迟（p50 / p99 / p99.9 / max stall ms）**：
   - 点查（`TableByName` / `TableByID`）与列举（`SchemaSimpleTableInfos` / `IterateAllTableItems`），在 4 种工况下分别采集：
     - (a) 稳态纯读（1 / 4 / 8 读线程）；
     - (b) 后台全量重载并发执行期间；
     - (c) 持续 `ApplyDiff` DDL 扰动期间；
     - (d) 后台 `GCOldVersion` 并发执行期间。

### 4.3 量化胜出目标（`tidb-rs` vs Go `v8.5.8`）

以下为 `#560` 的验收门槛（以安静专用裸机/云主机同机实测为准）：

| 指标（700k 表） | 目标（`tidb-rs` 相对于 Go `v8.5.8`） |
|---|---|
| 索引与稳态 RSS（有界 `512 MiB` 与无界模式） | **RSS `<= Go`**，且在纯索引常驻（700k 表、热表 10k）下显著低于 Go（目标降幅待 S1 锁定基线后量化确认，预期 `>= 2x` 空间优势需以实测校准） |
| 首次冷加载 / 第二次全量重载 wall time | **`<= Go`**（无 700k 全量严格 JSON 解码退化） |
| 稳态点查 / 列举 p50 & p99 | **`<= Go`**，无 262k 悬崖导致的吞吐塌陷 |
| 重载 / DDL 扰动 / GC 并发下的查询 p99 与 max stall | **p99 保持平稳**（无双写锁全表扫尖峰、无全量重载写锁饥饿），**max stall 显著低于 Go GC STW 暂停** |

### 4.4 测量环境约束

- **开发机 `diana-on-leon-vm`**（10 vCPU、15 GiB RAM + 8 GiB swap，已核验）：可用于功能验证、RSS / `allocated` 绝对内存对照（须先在 S1 确认 700k 表 Go 与 Rust 基线均安全落入 15 GiB 物理内存而不触及 swap）以及微基准趋势对比。
- **正式 p99 与 max-stall 对决**：**必须在由 Maya 协调的安静专用裸机或云主机上执行**（例如研究侧 AWS 专用实例，经负责人批准）；**严禁在 `.251` 上采信 p99 / max-stall 数据**（该机运行多台 VM，噪声过大）。VM 上测得的 p99 与 max-stall 数值仅用于趋势参考，不作验收结论。

---

## 5. S3 设计（`rs-native-opt`）：消除 p99 停顿与竞争悬崖

> 本切片是 p99 收益最高的第一性能优化 PR，不改外部语义。

### 5.1 消除 SIEVE 262k 悬崖与修正 `table_info_mem_size`

#### 问题

`crates/infoschema/src/sieve.rs:27-33` 中 `SNAP_SHARDS = 64`、`SNAP_MAX_SHARD_ENTRIES = 4_096`，当任意分片条目数 `> 4_096`（总表数约 `> 262,144`）时，`maybe_publish_shard`（`:312-326`）停止发布只读快照，`get()` / `contains()` / `peek()` 全部退回单一全局 `self.mu.lock()`（`:422`）。同时若强行放大快照副本数，全量克隆 700k 条目 `HashMap<TableCacheKey, Arc<SharedSlot<V>>>` 又会增加约 **~33.6 MiB** 额外内存（**估计（基于源码结构推算，待 S1 基准实测验证）**）。

#### 方案：分片索引锁与淘汰链表解耦

将 `Sieve<K, V>` 改为**高分片数（如 `1024`）索引 map + 独立淘汰状态锁**：

```rust
const MAP_SHARDS: usize = 1_024; // 2^10；700k 表均值 ~684 条/分片

struct Sieve<K, V> {
    shards: Box<[RwLock<HashMap<K, Arc<EntryMeta<V>>>>; MAP_SHARDS]>,
    evict_mu: Mutex<EvictState<K>>, // 仅含 size, capacity, ll, hand
    shard_hasher: RandomState,
    len: AtomicUsize,
    hook: ArcSwap<HookSlot>,
}
```

- **读热路径（`get` / `contains` / `peek`）**：仅获取单个分片的 `shards[shard].read()`，**完全不碰全局 `evict_mu`**，**零 262k 悬崖**（700k、5M 条目均保持分片并发读），**零快照 `HashMap` 重复拷贝内存**！命中后仅当 `!slot.visited.load(Ordering::Relaxed)` 时执行 `slot.visited.store(true, Ordering::Relaxed)`，避免热键 cache line 伪共享写入。
  - 若 S1 实测显示纯读 8+ 线程在单个极热表上 `RwLock` reader 计数仍有明显 cache-line 争用，再对热点分片叠加小容量 `ArcSwapOption` 快照（例如仅当单分片读多写少且全局快照条目总数 `< 64k` 时发布），由 S1/S3 基准数据决定是否启用。
- **写/淘汰路径（`set` / `remove` / `purge` / `set_capacity_and_wait_evict`）**：
  - **严格单向锁序**：永远 `evict_mu` → 单个 `shards[i].write()`；绝不同时持有两个分片锁，绝不在持分片锁时申请 `evict_mu`。
  - **严格保留 L1 SIEVE 淘汰语义**：同样的 `ll`（slab 下标双向链表）、`hand` 移动、`Set` 每次最多淘汰 10 个、`Remove` 调整 `hand`、`Purge` 后保留 `Hand::Stale(key)`（见 [`spec.md`](./spec.md) §5.2 与 §9 第 5 条）。
  - 注意：`EntryMeta<V>` 存放 `value: V`、`visited: AtomicBool`、`element: usize`（或 `AtomicUsize` 在 `evict_mu` 下写）、`size: u64`；`evict` 选定受害键后仅短持受害分片写锁移除并扣减 `size`。
  - **验证注意**：`d161_sieve_read_snap_invalidation_linearizability`（`sieve.rs:615`）直接断言 `read_snaps`，随新结构改为验证分片并发读写与淘汰线性化，并跑 `d161_sieve_concurrent_stress`、`d161_bench_sieve_get` 与 S1 700k 基准。

#### 修正 `table_info_mem_size`

扩展 `crates/infoschema/src/table/mod.rs:375` 与 `TableCommon::mem_size`（`tables/mod.rs:279,432`）：
- 计入 `TableCommon` 结构体、`columns` / `public_columns` / `visible_columns` / `hidden_columns` / `writable_columns` / `full_hidden_cols_and_visible_columns` 的 `Vec` 容量开销、`indices`、`record_prefix` / `index_prefix`；
- 计入每列 `Column` 封装、`FieldType` 字符串（`elems`、`charset`、`collate`）、默认值及生成表达式；每索引 `Index` 封装及 `IndexColumn.name`；每 `Arc` 控制块与字符串分配头开销；
- 与 `Sieve::EntryMeta` 自身 `size_of` 不重复计费；
- 保持 `spec.md` §5.3 约定：`govec` 只校验容量=1 与容量充足，不依赖与 Go 反射值相等。
- **语义无影响声明**：修正 `table_info_mem_size` 仅改变哪些表继续常驻 SIEVE 缓存（使实际 RSS 更贴合 `tidb_schema_cache_size` 预算），**没有任何用户可见语义影响**——尤其是 S2 的 `PreloadedInfoSchema` 已保证即使 SIEVE 容量极紧或驱逐更频繁，也绝不会导致 `1235` 错误。

### 5.2 锁最小化 `GCOldVersion`（消除双写锁全表扫）

`crates/infoschema/src/infoschema_v2.rs:921-954` 当前同时持有 `by_name.write()` 和 `by_id.write()` 扫描全表。改为三阶段锁最小化流程：

1. **串行化 GC**：`Data` 增加 `gc_mu: Mutex<()>`（`try_lock()` 失败说明已有 GC 在运行，本次可直接跳过），避免多个后台 GC 重复扫树。
2. **分块读锁采集候选（不阻塞读者，不饿死写者）**：
   - 在 `by_name.read()` 下从逆序游标开始每块扫描最多 `CHUNK_SCAN = 4_096` 条目，记录跨块状态 `(last_key, prev_db_l, prev_tbl_l, anchored)`，每块结束释放读锁（后台任务可合作式 `yield_now()`）。
   - 严格沿用 **`#195` 保留语义**（[`spec.md`](./spec.md) §4 第 7 条）：每张表保留 `<= cut_ver` 的最新条目（anchor），仅收集其后的更旧条目，单轮上限 `1,024`（或见下述 tombstone 排水策略）。
3. **小批量独立写锁 + 删前二次校验（绝不同时持两把写锁）**：
   - 将候选拆分为每批 `DELETE_BATCH = 64` 项：
     - 持 `by_name.write()`：对每项**二次确认**其之上仍存在同一张表且 `schema_version <= cut_ver` 的更晚条目（防范极端并发插入/边界变化），确认后删除；立即释放 `by_name.write()`。
     - 持 `by_id.write()`：删除对应 `(table_id, schema_version)`；立即释放 `by_id.write()`。
     - 锁外调用 `self.table_cache.remove(...)` 释放旧版本 `TableRef`（保留 D06.4 Part 2 的主动 SIEVE 清理）。
   - **线性化论证**：被删除的条目必已被某 `ver' <= cut_ver` 的更新条目取代，且无活跃读者持有 `< cut_ver` 的版本，故在 `by_name` 与 `by_id` 分步删除窗口内，任何合法读者均不可观察到被删条目。
4. **全量重载后 tombstone 排水评估**：
   - 每次 700k 全量重载会产生约 700k tomb + 700k 新项；若仅靠每次 DDL 触发删 1,024 项，需约 684 次 DDL 才能排干（**估计**）。S1 实测后评估：在 `ControlRuntime` 执行的 `InfoCache::gc_old_version` 中，当单轮 `deleted == 1024` 且存在超额历史条目时，允许带合作式让出（每轮间 `yield_now()` + 检查关闭信号）连续执行有限多轮（如上限 64 轮/触发或直至 `deleted < 1024`），确保内存及时回落同时绝不阻塞前景查询。
5. `gc_old_fk_version`（`infoschema_v2.rs:908`）按需同步采用分块读锁策略。

---

## 6. S4 设计（`rs-native-opt`）：紧凑 A3 索引布局与零分配热查找

### 6.1 紧凑 `Data` 索引结构

目标：将单版本表索引内存从 **~595–685 B/表、~10 次堆分配/表** 降至 **~200 B/表级、~2 次堆分配/表**（全部为**估计（基于源码结构推算，待 S1 基准实测验证）**），同时 100% 保留 Go 可观测行为与安全 Rust（零 `unsafe`）：

```rust
/// 共享不可变表索引条目：by_name 与 by_id 共享同一个 Arc<CompactTableItem>。
struct CompactTableItem {
    db_name: Arc<CIStr>,              // 每个数据库共享 1 份，不在 700k 表上重复拷贝
    db_id: i64,
    table_id: i64,
    schema_version: i64,
    table_name_l: Arc<str>,           // 与 by_name 内层 map 键共享同 1 次堆分配
    table_name_o: Option<Box<str>>,   // 仅当 o != l 时分配；o == l 时为 None（0 额外分配）
    tomb: bool,
}

/// 同一 (db_l, table_l) 或 table_id 下的多版本链（按 schema_version 升序排列）。
/// GC 稳态下绝大多数表仅含 1 个版本，内联单元素避免额外 Vec 堆分配。
enum VersionChain {
    One(Arc<CompactTableItem>),
    Many(Vec<Arc<CompactTableItem>>),
}
```

- **`by_name`**：`RwLock<BTreeMap<Arc<str> /*db_l*/, BTreeMap<Arc<str> /*table_l*/, VersionChain>>>`
  - 利用标准库 `Arc<str>: Borrow<str>`，按 `(&str, &str)` 查找**完全零分配、零 `CIStr` 克隆、零 `unsafe`**！
  - `db_name` 由 `Data` 内置轻量 interner（仅存库级条目，库数通常远小于表数）复用 `Arc<CIStr>`。
- **`by_id`**：`RwLock<BTreeMap<i64 /*table_id*/, VersionChain>>`
  - 共享同一个 `Arc<CompactTableItem>`，查找仅 `get(&id)`，零分配、零重复键！
- **粗估字节账本（估计（基于源码结构推算，待 S1 基准实测验证））**（假设单版本、`o == l`、12 B 表名）：
  - `Arc<str>`（共享 `table_l`）：`16 B header + 16 B` ≈ `32 B`（1 alloc）；
  - `CompactTableItem`（含 `Arc` 头）：`16 + 8 + 8 + 8 + 8 + 16 + 16 + 8` ≈ `88 B → 96 B jemalloc bin`（1 alloc）；
  - `by_name` 槽位：`16 + 16 = 32 B × ~1.4` ≈ `45 B`；
  - `by_id` 槽位：`8 + 16 = 24 B × ~1.4` ≈ `34 B`；
  - 合计 ≈ **`~207 B/table`、2 allocs/table**（700k 表约 **`~145 MiB`**，较当前推算 **`~417–480 MiB`、~10 allocs/table** 下降约 **~2.9–3.3x**；若 S1 实测仍需进一步压低 RSS，再评估扁平字符串 slab 紧凑方案）。
- **`incompatible_by_id` / `incompatible_by_name` 空集快路径**：
  - 复用前置修复 PR 2（`dulao5/tidb-rs#1431`）引入的 `has_incompatible: AtomicBool`（随 `record` / `clear` / `replace` 写锁更新，§7.2）。
  - 在 `incompatible_error_by_name`（`infoschema_v2.rs:466`）与 `incompatible_error_by_id`（`:478`）入口先检查 `if !self.has_incompatible.load(Ordering::Acquire) { return None; }`——常规零不兼容表路径**零分配、零锁**；非空时 `table_by_name` / `table_by_name_resident` 直接传已小写的 `&schema.l`、`&tbl.l` 省去多余 `to_lower()`。
- **借用零分配 `table_by_name_resident` / `table_by_id_resident`**：
  - 删除 `TableByNameHelper` 中 `end.db_name = schema.clone()` / `end.table_name = tbl.clone()` 的堆分配，直接以 `(&str, &str)` 查询两级 `BTreeMap` 并逆序扫描 `VersionChain`。

### 6.2 精确 Go 语义与怪癖保全

| Go 怪癖 / 语义 | 在紧凑布局下的保全方式 |
|---|---|
| **`CIStr` 全量（`o + l`）去重**（[`spec.md`](./spec.md) §9 第 4 条：`SchemaSimpleTableInfos`、`IterateAllTableItems`、`allSchemas`） | 仅改大小写 rename（`t` → `T`）时，两版本 `table_name_l` 相同而 `table_name_o` 不同，均保留在同一 `VersionChain::Many` 中；遍历 `VersionChain` 逆序输出时**仍按完整 `(o, l)` 判重**，结果与 Go 逐字节一致！ |
| **`applyModifySchema*V2` 共享 `DBInfo` 替换**（[`spec.md`](./spec.md) §4 第 1 条） | `schema_map` 仍保存 `Arc<DBInfo>`，`replace_shared_db_info`（`infoschema_v2.rs:621`）行为不变。 |
| **`M-MAPORDER` 字节序遍历** | 两级 `BTreeMap` 外层按 `db_l`、内层按 `table_l`、`VersionChain` 按 `schema_version` 逆序，遍历序列与原 `BTreeMap<(String, String, i64), TableItem>.values().rev()` 完全一致。 |
| **`schema_simple_table_infos` 零克隆** | 直接定位 `by_name[&schema.l]` 单库子树迭代并按 `(o, l)` 去重，消除 `infoschema_v2.rs:1880-1895` 拷贝整库 `Vec<TableItem>`。 |

---

## 7. S5 设计（`rs-native-opt`）：两阶段轻量全量扫描与非饿死分批重载

### 7.1 现网代码核查与 N11 Layer 3 约束

经核查当前真实代码：
- `Domain::fetch_schemas_with_tables`（`crates/domain/src/domain.rs:1670-1672`）目前对所有库无条件调用 `Mutator::scan_db_tables_strict`（`crates/infoschema/src/meta/mod.rs:1052-1159`），对 700k 张表的每一张都执行了完整的 `tb_info.unmarshal_json_strict(value)`（构造完整的 `TableInfo` AST / 列 / 索引 / 分区），而**不是** Go 的轻量级 `GetAllNameToIDAndTheMustLoadedTableInfo`（`meta/mod.rs:1007`，`pkg/meta/meta.go:1196`）。
- 完整严格解码最初源自 N11 Layer 3（`specs/D06.5-domain/spec.md:332` `D7 = (a1)`）：在 `load_info_schema_strict`（`crates/domain/src/domain.rs:1441`）中隔离 `TableInfo.Version > 5` 或含未知非零 JSON 字段的表（记录进 `incompatible_by_id`/`by_name` 返回 `1105`），并在 `unknown_diff_trigger.is_some()` 时判定是否可自愈清除节点级 diff 拒服。
- 延迟加载路径 `load_table_info_once`（`crates/infoschema/src/infoschema_v2.rs:2242`）**已启用 `.with_strict_meta_decode(true)`**，且在 `:2307` 检查 `tbl_info.version > TableInfoVersion5`。

### 7.2 两阶段元数据扫描设计（Mode A + 局部 Mode B 零 AST 键名校验，已定）

> **Maya 最终决定（`2026-12-21`，`#1429` §9.1）**：
> - 采用 **Mode A + 全冷表入口严格解码条件**：冷表上任何会把表内容交给用户或规划器的路径，都必须先经过严格解码，严禁静默绕过。
> - 对列表路径（`SHOW TABLES`、`INFORMATION_SCHEMA.TABLES` 仅查表名快路径、`SHOW STATS_META` / `SHOW STATS_HEALTHY` 等）锁定 **Option (b)——局部 Mode B 零 AST 流式 JSON 键名校验**：在启动/全量加载 Stage 1 对 `version <= 5` 的普通冷表直接校验原始 JSON 键名，不兼容表与现网一样从 `scan.name2_id` 排除，零行为变更、零访问历史依赖。
> - **现网 `main` 漏洞修复已前置拆出（不挂 `rs-native-opt`，不留在 S5）**：`dulao5/tidb-rs#1430`（`table_exists_checked` + `VisibleChecker::enter`）与 `dulao5/tidb-rs#1431`（`snapshot_reader()` / `schema_table_infos()` 严格解码与按表隔离、`record_incompatible_table` 经 `has_incompatible: AtomicBool` 列表隐藏、`apply_drop_table_v2` / `apply_drop_schema_v2` 不兼容表 tombstone、`table_by_id_resident_checked` / `LatestTableLookup::Incompatible` / `LatestTableByNameLookup::Incompatible` 及全部 `_checked` / 透传 `1105` 调用方修复）排在 S1 之前，与 S1/S2 并行推进。S5 仅包含 Stage-1 零 AST 流式键名校验（`scan_db_tables_fast_with_strict_keys`）与非饿死分批重载。
> - S1 必须在 100k / 300k / 700k 表规模下实测该零 AST 流式键名校验的 CPU 与 wall-time 开销（§4.2）；若明显拖慢 700k 全量加载，再持实测数据与 Maya 重议。

#### 单向等价不变量（Soundness Invariant）

> **单向等价不变量（Soundness Invariant）**：凡是 Stage 1 零 AST 校验器接受（Accept）的任意输入字节串，`TableInfo::unmarshal_json_strict` 必然也接受、零未知字段（含零值与非零值均无未知键），且提取出的 `(id, name.O, version, must_load)` 与 Stage 2 严格解码完全一致。任何不确定的情形一律安全回退 Stage 2（允许假阴性回退，严禁假阳性放行）。

#### 基于 `unmarshal_json_strict` 真实契约的局部 Mode B 零 AST 校验

经核查 `crates/model/src/table.rs:973-1160`、`crates/model/src/types_gen.rs`、`crates/model/src/any.rs`、`crates/model/src/gotime.rs`、`crates/parser/src/model.rs:246-320`、`crates/parser/src/types/field_type.rs:842-900` 与 `crates/base/src/gostd/json.rs:693-904,1003-1369`，现网 `TableInfo::unmarshal_json_strict` 实际检查：
- 顶层 `TableInfo::JSON_FIELDS` 及所有共享同一 `Decoder` 的可达嵌套结构体各自的 `JSON_FIELDS`（共 23 份 `JSON_FIELDS` 常量覆盖 `TableInfo`、`ColumnInfo`、`ChangeStateInfo`、`IndexInfo`、`IndexColumn`、`VectorIndexInfo`、`ConstraintInfo`、`FKInfo`、`PartitionInfo`、`PartitionDefinition`、`PartitionState`、`UpdateIndexInfo`、`ViewInfo`、`SequenceInfo`、`TableLockInfo`、`SessionInfo`、`TiFlashReplicaInfo`、`PolicyRefInfo`、`StatsOptions`（已内嵌提升 `StatsWindowSettings` 的 4 个字段）、`ExchangePartitionInfo`、`TTLInfo`、`TableAffinityInfo`、`SoftdeleteInfo`）以及 `ViewInfo.definer` 使用的 `USER_IDENTITY_FIELDS`（`["Username", "Hostname", "CurrentUser", "AuthUsername", "AuthHostname", "AuthPlugin"]`，`types_gen.rs:10856,10904`）；
- `check_table_info_leaf_objects_strict`（`table.rs:1080-1160`）额外覆盖自建局部 `Decoder` 的叶对象：`CIStr::JSON_FIELDS`（`crates/parser/src/model.rs:246`：`["O", "L"]`）与 `FieldType::JSON_NAMES`（`crates/parser/src/types/field_type.rs:842`：9 个字段）；
- 对未知键调用 `raw_is_zero_value`（`gostd/json.rs:815`）：零值（`null` / `false` / 数值零 / `""` / `[]` / `{}`）放行并记 `log_unknown_zero_field_once`；非零值或解码错误拒绝并返结构化 `1105`。

**自由格式值、Map、字节切片与自定义解码叶字段跳过规则（经 `types_gen.rs` 全量可达结构体核实）**：

| 字段类别 | 真实字段与 JSON 键（源码位置） | Stage 1 校验 / 跳过规则（保全单向不变量） |
|---|---|---|
| **`interface{}` / `AnyValue` 自由格式值** | `ColumnInfo.origin_default_value`（`origin_default`）、`ColumnInfo.default_value`（`default`）（`types_gen.rs:1464,1469`；`any.rs:48`） | 按完整 JSON 语法跳过整个值（仅校验语法平衡、字符串转义、合法 token 与嵌套深度 `<= 10000`），**不把内部对象键当作未知结构体字段**，避免无谓回退 Stage 2。**数值溢出边界**：因 `Decoder::any_opt`（`gostd/json.rs:1196-1220`）拒绝超出有限 `f64` 范围的数字（如 `1e309`），跳过过程中若遇到可能溢出的数字字面量，须确认有限 `f64` 解析成功，否则回退 Stage 2。 |
| **`map[string]struct{}` 字段** | `ColumnInfo.dependences`（`dependences`，`Option<Box<BTreeMap<String, ()>>>`，`types_gen.rs:1481,1854-1863`） | 外层对象键为任意字符串，不作结构体字段白名单校验；**值须严格检查**——因 `decode_json` 对每个 map value 调用 `d.object(v, "", "struct {}", &[], ...)`，仅 `null` 或空对象 `{}` 保证无未知字段且类型合法，遇任何非空对象值或非对象值一律回退 Stage 2。 |
| **`map[int64]bool` 字段** | `PartitionInfo.ddl_changed_index`（`ddl_changed_index`，`Option<BTreeMap<i64, bool>>`，`types_gen.rs:3284,3853-3861`） | 外层键须按 `d.int_key` 规则可解析为 `i64`（注意 `gostd/json.rs:1362` 允许前导 `+`），值须为 `bool` 或 `null`；否则回退 Stage 2。（注：正常序列化下非 `null` 的 `partition`（含 `{}`、空白差异或缺失/乱序）会被 `is_table_info_must_load_impl` 判为 `must_load == true` 回退 Stage 2，但因该辅助函数按字节子串顺序匹配，仍显式保留本规则以防伪造子串或后续扩展遗漏。） |
| **`[]uint8`（base64 或整型数组）** | `ColumnInfo.origin_default_value_bit`（`origin_default_bit`）、`ColumnInfo.default_value_bit`（`default_bit`）（`types_gen.rs:1467,1472,1832,1840`） | 非自由格式 JSON 对象：`Decoder::bytes`（`gostd/json.rs:1301`）仅接受 `null`、合法标准 base64 字符串或 `0..=255` 整型数组；Stage 1 遇非 `null` 值直接回退 Stage 2（或显式严格校验 base64 / u8 数组），严禁按任意 JSON 跳过。 |
| **`json.RawMessage`** | **无**（经遍历确认 `raw_args` 仅位于 `Job` 与 `SubJob`，不在 `TableInfo` 可达子树内） | 不适用；若未来 `TableInfo` 新增 `RawMessage` 字段，须同步登记并由差分 Fuzz Oracle 守卫。 |
| **自定义解码叶对象与标量边界** | `CIStr`（`null` / 仅含 `O`,`L` 的对象 / 单字符串）；`FieldType`（9 字段，`Elems: []string`，`ElemsIsBinaryLit: []bool`）；`StatsWindowSettings.window_start` / `window_end`（`gotime::decode_time`，`null` 或严格 RFC 3339 字符串）；标量 `int` / `uint` / `float64` / `bool` / `string` | `window_start` / `window_end` 遇非 `null` 直接回退 Stage 2；`int` / `uint` 拒绝小数点、科学计数法（如 `1e2`）与前导 `+` 并校验位宽 `[min, max]`（否则回退 Stage 2）；`StatsOptions.sample_rate` 校验有限 `f64`；`CIStr` 若为字符串则按字符串语法跳过，若为对象则校验 `["O", "L"]`。 |

**键名大小写折叠与回退规则（对齐 `crates/base/src/gostd/json.rs:693-727` `find_field`）**：
- 直接复用既有 `JSON_FIELDS` / `JSON_NAMES` / `USER_IDENTITY_FIELDS` 作为唯一键名真源，禁止手抄双份白名单。
- 匹配语义与 `find_field` 一致：**精确匹配优先，再 ASCII `eq_ignore_ascii_case` 折叠匹配**。
- 因 `gostd/json.rs` 的 `fold_name` 还会对非 ASCII Unicode 码点执行 `simple_fold`（可能将非 ASCII 字符折叠为 ASCII 字母），且 `find_json_member` 对转义/重复键可能与顺序应用语义产生差异，**凡键名含任何非 ASCII 字节、任何 JSON 转义序列（如 `\u004f`）、非法 UTF-8，或同一对象内出现重复键（含大小写碰撞重复键），Stage 1 一律立即回退 Stage 2**，确保单向等价不变量零漏洞。

据此，新增 `Mutator::scan_db_tables_fast_with_strict_keys` 替代全量路径的 `scan_db_tables_strict`：

1. **阶段 1（单遍流式零 AST 扫描，无 `Raw` DOM 树、无 `TableInfo` 分配）**：
   - 使用字节级流式 JSON 扫描器 `validate_table_info_json_zero_ast(value)`：
     - 单遍同时提取 `id`、`name.O`（兼容 `meta/mod.rs:1136` 的 `"O"` 提取语义，缺失时退回 `name.L` / `key_id`）、`version`（缺失视为 `0`），而 `must_load` 判定**直接复用既有零 AST 字节级对齐 helper `is_table_info_must_load_impl(value, true, &checkAttributesInOrder)`**（定义于 `crates/infoschema/src/meta/mod.rs:441-472`，`scan_db_tables_strict` 调用点位于 `:1148`，对齐 Go `pkg/meta/meta.go:1131-1171` `isTableInfoMustLoad`）作用于同一份 `value` 字节串：属性缺失、属性重排以及空 `{}`/`[]` 值（如 `"ttl_info":{}`、`"partition":{}`、`"Lock":{}`、`"tiflash_replica":{}`、`"policy_ref_info":{}`、`"affinity":{}`、`"fk_info":{}` 均得 `must_load == true`；`"fk_info":[]` 按 `checkForeignKeyAttributesZero`（`meta/mod.rs:410`）与 `"fk_info":null` 等价，后续属性顺序匹配时得 `must_load == false`）与 Go 及 Stage 2（`scan_db_tables_strict`）产生 **100% 相同**的结果。该函数本身仅为零 AST 字节子串扫描，开销可忽略不计，且完整保全与 oracle `extracted_tuple_matches` 的一致；
     - 同步校验顶层及 `unmarshal_json_strict` 覆盖的全部嵌套对象键名、自由格式值/Map 跳过规则与标量 token 类别；
     - 对绝大多数合法 `version <= 5` 且不含未知键的普通冷表：**零堆上 DOM 树、零 `TableInfo` / `ColumnInfo` / `IndexInfo` 分配**，直接写入 `scan.name2_id`！
   - 若满足以下任一条件，立即回退至 **阶段 2**：
     1. `is_special || is_mysql`（内存库与 L4 核心系统表校验）；
     2. `must_load == true`（由 `is_table_info_must_load_impl(value, true, &checkAttributesInOrder)` 判定，涵盖 TTL / TiFlash / 分区 / 特殊属性 / 外键 / `Lock` / `affinity` 非零，以及属性缺失、乱序或非零等值空 `{}`/`[]`）；
     3. 提取到的 `version > 5`（立即精确隔离 L3 不兼容表）；
     4. 遇到**任何未知键**（无论是零值还是非零值——零值交由 Stage 2 精确记告警放行，非零值交由 Stage 2 精确报结构化 `1105` 并从 `scan.name2_id` 排除，零重复报错逻辑）；
     5. 遇到 JSON 语法异常、嵌套深度 `> 10000`、控制字符 `< 0x20`、键名含转义序列（如 `\uXXXX`）或非 ASCII 字节、非法 UTF-8、同对象重复/歧义键、`id`/`name`/`version` 解析失败、自由格式 `AnyValue` 超 `f64` 范围数字、非 `null` 的 `origin_default_bit`/`default_bit`/`window_start`/`window_end`、`dependences` 非空对象值或任何已知字段类型/位宽不符。
   - **为什么在全量 Stage 1 而非 `SHOW TABLES` 时校验**：`SHOW TABLES` / `I_S.TABLES` 快路径内存中不持有原始 JSON 字节；若在查询期校验须重新扫 TiKV（退化为全库 KV 扫描），而在 Stage 1 扫描时 `value: &[u8]` 已在手中，零额外 I/O 且在发布 `InfoSchemaV2` 之前即确保 `by_name` 干净。
2. **阶段 2（完整 `unmarshal_json_strict` 严格解码）**：
   - 仅对上述命中集合执行完整 `unmarshal_json_strict` 与 `version > TableInfoVersion5` 检查，报错文案、`log_unknown_zero_field_once` 指标与 `scan.incompatible` 隔离行为与现网 **100% 一致**；
   - `scan.incompatible` 中的表与现网（`meta/mod.rs:1093-1134, 1147` 与 `builder.rs:1176-1179`）一致，**不写入 `scan.name2_id`**；
   - 所有冷表在首次访问触发 `load_table_info_once`（`infoschema_v2.rs:2242`）时，继续执行完整 `unmarshal_json_strict`（含完整值解析与类型校验）与 `version > 5` 检查；若发现运行期新写入的不兼容元数据，调用 `data.record_incompatible_table(...)` 返 `1105` 并经 `has_incompatible` 列表过滤即时隐藏（由前置修复 PR 2 `#1431` 落地）。
3. **关键安全护栏（L2 未知 diff 自愈场景）**：
   - 当 `unknown_diff_trigger.is_some()` 或 `self.upgrade_guard.has_diff_refusal()` / `needs_schema_recovery_probe()` 为真时，**必须继续执行全量 `scan_db_tables_strict`**（完整 AST 严格解码），确保没有任何异常冷表绕过 L2 拒服自愈检查。
4. **必测差分 Fuzz Oracle（Equivalence Oracle）**：
   - 以 `TableInfo::unmarshal_json_strict` 为真值预言机，基于 `govec` 全量 `TableInfo` 样本叠加系统性变异：
     - **逐层注入未知键**（顶层、`cols[]`、`index_info[]`、`idx_cols[]`/`affect_column[]`/`vector_info`、`constraint_info[]`、`fk_info[]`、`partition` 及 `definitions`/`adding_definitions`/`dropping_definitions`、`view` 及 `definer`、`stats_options`、`ttl_info`、`policy_ref_info`、`FieldType`、`CIStr`），同时覆盖零值与非零值未知字段；
     - **键名大小写混合组合**（验证精确优先与 ASCII `eq_ignore_ascii_case` 折叠匹配，以及 `o`/`O`、`l`/`L`）；
     - **含 JSON 转义序列的键名**（如 `\u004f`）及**非 ASCII 可折叠字符键名**（验证一律回退 Stage 2）；
     - **同对象重复键**（含大小写碰撞重复键）；
     - **顶层键重排与 `checkAttributesInOrder` 属性缺失**（验证 `must_load` 与 Go 及 Stage 2 的 `is_table_info_must_load_impl` 完全一致）；
     - **各 `checkAttributesInOrder` 属性及 `fk_info` 的空 `{}` / `[]` 值**（如 `"ttl_info":{}`、`"partition":{}`、`"Lock":{}`、`"tiflash_replica":{}`、`"policy_ref_info":{}`、`"affinity":{}`、`"fk_info":{}` 及 `"fk_info":[]`，验证 `stage1_accepts(bytes)` / `must_load` 与 Go 及 Stage 2 的 `is_table_info_must_load_impl` 完全一致）；
     - **已知字段类型替换与边界值**（整型变字符串/浮点/科学计数法/前导 `+`/越界/对象/数组，字符串变数字/bool/对象，bool 变数字/字符串）；
     - **自由格式值 / Map / Bytes 变异**：`default` / `origin_default` 放入深层嵌套对象与未知键、超 `f64` 数字（如 `1e309`）；`dependences` 放入任意字符串键与 `{}` / `null` / 非空 `{ "k": 1 }` 值；`origin_default_bit` / `default_bit` 放入合法/非法 base64、`u8` 数组、越界数组与对象；`ddl_changed_index` 放入合法/非法整型键与非 bool 值；
     - 对每一个输入断言单向不变量：`stage1_accepts(bytes) => strict_accepts_with_zero_unknown_keys(bytes) && extracted_tuple_matches`（`extracted_tuple` 为 `(id, name.O, version, must_load)`，其中 `must_load` 须与 Go 及 Stage 2 的 `is_table_info_must_load_impl(bytes, true, &checkAttributesInOrder)` 完全一致，且零未知键包括零值与非零值）。

> **为什么不选 (a) 仅过滤已访问表 或 (c) 接受可见性差异**：
> - **(a)** 在首次访问前，含未知非零字段（可能影响表可见性/状态）的 `version <= 5` 冷表仍会出现在 `SHOW TABLES` / `I_S.TABLES` 快路径 / `SHOW STATS_*` 中，且结果随访问历史漂移；
> - **(c)** 改变既有 N11 安全基线（现网全量严格解码会在启动时排除不兼容表）。
> - **(b)** 100% 保全现网 N11 语义，唯一代价是 Stage 1 单遍零 AST 键名校验的 CPU 开销（**估计（基于源码结构推算，待 S1 基准实测验证）**显著低于完整 `Raw` DOM + `TableInfo` AST 构造，需由 S1 在 100k / 300k / 700k 表下实测确认）。

#### `record_incompatible_table` 与列表隐藏 + `1105` 优先语义（前置修复 PR 2，`dulao5/tidb-rs#1431`）

现网 `Data::record_incompatible_table`（`infoschema_v2.rs:361-393`）仅写入 `incompatible_by_id` 与 `incompatible_by_name`，不移除/屏蔽 `by_name` 中的条目，导致运行期懒加载或增量路径标记某表不兼容后，它仍会出现在 `SHOW TABLES`、`I_S.TABLES`（快路径）与 `SHOW STATS_*` 中直到下次全量重载。

**修复方案（保留多版本 `by_name` / `by_id` 完整，在列表层过滤；已拆入前置修复 PR 2 `#1431`）**：
- **不原地删除 `by_name` / `by_id` 条目**：避免破坏多版本 B-tree 的 GC anchor / `tomb` 语义、历史 `AS OF` 快照视图，以及 `handle_incompatible_apply_table`（`builder.rs:866`）和 `try_load_schema_diffs`（`domain.rs:1837`）对 `table_item_by_id` 的原始映射需求。
- 新增 `has_incompatible: AtomicBool`（随 `record` / `clear` / `replace` 写锁更新，后续 S4 直接复用），在所有**用户可见列表接口**（`schema_simple_table_infos`、`iterate_all_table_items`、严格隔离版 `schema_table_infos`）中以 `has_incompatible.load(Ordering::Acquire)` 快路径门控过滤：仅当 `has_incompatible == true` 时读取 `incompatible_by_id` / `incompatible_by_name` 跳过对应 `table_id` 或 `(db_l, tbl_l)`（正常空集零锁、零开销；同时检查 `table_id` 防止表被重命名后漏网）。
- **直接查找仍必返 `1105`、绝不退化为 `1146`**：已逐行核验 `table_by_name`（`infoschema_v2.rs:1539-1548`）与 `table_by_name_resident`（`:1619-1628`）在 `!h.found` 时查 `incompatible_error_by_name`、在 `h.found` 时查 `incompatible_error_by_id(itm.table_id)`；`table_by_id_checked`（`:1298-1300`）先查 `incompatible_error_by_id(id)`。但 `table_by_id_resident`（`:1725-1748`）漏检 `incompatible_error_by_id(id)`，已拆入前置修复 PR 2 `#1431` 一并补齐。

### 7.2.1 全仓冷表读取入口审计与落点

以下表格逐项列出全仓读冷表或向用户/执行器/规划器暴露表元数据的入口（基于当前工作树源码逐行核验）。所有现网 `main` 正确性/安全修复均已拆出为两个前置修复 PR（**不挂 `rs-native-opt`，排在 S1 之前，与 S1/S2 并行推进**）：
- **前置修复 PR 1（`dulao5/tidb-rs#1430`）**：`InfoSchemaV2::table_exists_checked` + `VisibleChecker::enter`；
- **前置修复 PR 2（`dulao5/tidb-rs#1431`）**：`snapshot_reader()` / `schema_table_infos()` 严格解码与 `version > 5` 按表隔离、`record_incompatible_table` 经 `has_incompatible: AtomicBool` 列表隐藏、`apply_drop_table_v2` / `apply_drop_schema_v2` 不兼容表 tombstone、以及 `table_by_id_resident_checked` / `LatestTableLookup::Incompatible` / `LatestTableByNameLookup::Incompatible` 与全部 `_checked` / 透传 `1105` 调用方修复。

#### A. `InfoSchemaV2` 核心方法（`crates/infoschema/src/infoschema_v2.rs`）

| 入口与源码位置 | 经严格解码？ | 透传 `1105`？ | 主要调用方 / 风险 | 状态 / 落点 |
|---|---|---|---|---|
| `load_table_info_once` (`:2219-2344`, Reader `:2242`) | **是**（`.with_strict_meta_decode(true)` + `:2307` `version > 5`） | **是**（`mysql` 返 systable 错，普通表 `record_incompatible_table` 返 `1105`） | 所有异步冷表回填共用入口 | 现网已满足；运行期隔离表列表隐藏由**前置修复已拆出（`#1431`）**覆盖 |
| `table_by_name` (`:1501-1577`) / `table_by_name_blocking` (`:1639-1647`) | **是**（委托 `load_table_info_once`） | **是**（部分调用方吞错，见 D 组） | 规划/执行/DDL/SHOW/统计 | 入口保持不变；吞错调用方**前置修复已拆出（`#1431`）**（见 D 组） |
| `table_by_name_resident` (`:1584-1633`) | 仅查缓存 + `incompatible_by_*`（不读 TiKV） | **是**（部分调用方吞错，见 C 组） | `InfoSchemaLookup`、`Domain`、`preprocess`、`session` | 入口保持不变；`latest_table_by_name_resident` 吞错**前置修复已拆出（`#1431`）**（见 C 组） |
| `table_by_id_checked` (`:1292-1348`) | **是**（先查 `incompatible_error_by_id`，冷表走 `load_table_info_once`） | **是**（`:1338-1340` 透传；非不兼容错误返 `Ok(None)`） | `domain.rs:1841`、`session.rs:620` | 保持；作为其他 ID 路径改造目标 |
| **`table_by_id` (`:1287-1289`)** | **是**（底层走 `table_by_id_checked`） | **否 — 吞 `1105`！**（`.ok().flatten()`） | `show.rs:1447`、`executor/builder.rs` 多处、`point_get.rs:103`、`batch_point_get.rs:144`、`sample.rs:117`、`keydecoder.rs:136`、`infoschema_reader.rs:2342,3757`、`show_ddl_jobs.rs:604`、`bundle_builder.rs:82`、`apply_drop_table_v2` `:2571`、`statistics/src/handle/util.rs:98,129,131` | **前置修复已拆出（`#1431`）**：用户/执行器/诊断路径全部改用 `table_by_id_checked` 透传 `1105`；内部 `bundle_builder.rs:82`、`apply_drop_table_v2` `:2571` 与 `statistics` 后台至少记告警且不因 `1105` 丢失 `tomb` |
| **`table_info_by_id` (`:1765-1768`)** | **是**（经 `table_by_id`） | **否 — 吞 `1105`！** | 兼容包装（生产调用走 `util.rs`） | **前置修复已拆出（`#1431`）**：新增 `table_info_by_id_checked` 供用户路径使用 |
| **`table_by_id_blocking` (`:1652-1659`)** | **是**（经 `table_by_id`） | **否 — 吞 `1105`！** | `find_table_by_tbl_or_part_id_blocking`（`:1665,1669`） | **前置修复已拆出（`#1431`）**：新增 `table_by_id_blocking_checked` 透传 `1105` |
| **`find_table_by_partition_id` (`:2056-2094`) / `find_table_info_by_partition_id` (`:1917-1927`)** | **是**（经 `table_by_id`） | **否 — 吞 `1105`！** | `infoschema_reader.rs:3381,3782`、`keydecoder.rs:154`、`statistics/src/handle/util.rs:101` | **前置修复已拆出（`#1431`）**：新增 `find_table_by_partition_id_checked` / `find_table_info_by_partition_id_checked` 透传 `1105` |
| **`find_table_by_tbl_or_part_id_blocking` (`:1664-1675`)** | **是**（经 `table_by_id_blocking`） | **否 — 吞 `1105`！** | `expression_codec_fn.rs:372` | **前置修复已拆出（`#1431`）**：改用 `_checked` 透传 `1105`（或由函数签名显式返回/记录错误） |
| **`table_by_id_resident` (`:1725-1748`)** | 仅查缓存（**漏检 `incompatible_error_by_id`！**） | **否 — 返回 `Result<_, ()>`** | `InfoSchemaLookup`（`plan_cache_utils.rs:167,177` 上层补查了，安全）；`Domain::latest_table_by_id_resident`（`domain.rs:4239`）与 `SnapshotDomainAccessor`（`session.rs:1281`）**未补查**！ | **前置修复已拆出（`#1431`）**：新增 `table_by_id_resident_checked`（入口先查 `self.data.incompatible_error_by_id(id)` 并返回 `Result<Option<TableRef>, Error>`） |
| **`table_exists` (`:2097-2101`)** | **是**（经 `table_by_name`） | **否 — 吞非 `ErrTableNotExists` 错误为 `false`！** | `VisibleChecker::enter`（`show.rs:237`）：错误被折为 `false`，导致跳过 `SelectPriv` 检查 | **前置修复已拆出（`#1430`）**：新增 `table_exists_checked(&self, schema, table) -> Result<bool, Error>`（仅 `ErrTableNotExists => Ok(false)`）；`VisibleChecker::enter` 仅在 `Ok(false)` 时跳过 `SelectPriv`，其余非 `ErrTableNotExists` 错误落回 `SelectPriv` 检查（既不泄露行也不经报错泄露表名，且不影响有权限用户查看 binding） |
| **`snapshot_reader` (`:1793-1804`) & `schema_table_infos` (`:1808-1859`)** | **否 — 严重绕过！**（`:1803` 未设 `.with_strict_meta_decode(true)`，`list_tables` 走非严格 `unmarshal_json` 且不查 `version > 5`） | **否**（mock 模式 `:1829` 也调 `table_by_id` 吞 `1105`） | 几乎所有 `I_S.*` 慢路径、`SHOW FULL TABLES`、`SHOW TABLE STATUS`、`SHOW STATS_*`、`TABLE_STORAGE_STATS`、`apply_drop_schema_v2`、`helper.rs:488,540` | **前置修复已拆出（`#1431`）**：(1) `snapshot_reader()` 设 `.with_strict_meta_decode(true)`；(2) `schema_table_infos` 改调按表隔离的严格扫描（逐表 `unmarshal_json_strict` + `version > 5`：`mysql` 核心表返 `Err(incompatible_systable_err)`，普通不兼容表 `record_incompatible_table` 并从返回列表排除，不毒化同库其他表）；(3) mock 模式 `:1829` 改调 `table_by_id_checked` 并按表隔离 |
| **`schema_simple_table_infos` (`:1863-1913`)** | **否 — 直接读 `by_name`** | **否 — 不过滤 `incompatible_by_*`** | `SHOW TABLES`（`show.rs:763`）、`SHOW STATS_META`/`HEALTHY`（`show_stats.rs:690,789`）、`schema_table_infos` mock 分支（`:1824`） | **`has_incompatible` 列表隐藏：前置修复已拆出（`#1431`）**；**全量 Stage 1 零 AST 键名校验：S5（`rs-native-opt`）** |
| **`iterate_all_table_items` (`:1372-1397`)** | **否 — 直接读 `by_name`** | **否 — 不过滤 `incompatible_by_*`** | `I_S.TABLES` 仅查库/表名快路径（`infoschema_reader.rs:974`） | **`has_incompatible` 列表隐藏：前置修复已拆出（`#1431`）**；**全量 Stage 1 零 AST 键名校验：S5（`rs-native-opt`）** |
| `table_item_by_id` (`:1353-1366`) / `table_item_by_partition_id` (`:2037-2043`) / `table_id_by_partition_id` (`:2047-2053`) / `table_is_cached` (`:1401-1424`) | 纯内存索引（不暴露 `TableInfo` 字段） | 不适用（仅返名/ID/bool） | `builder.rs:866`（报错取表名）、`domain.rs:1837`（判 `mysql` 归属）、`infoschema_reader.rs:3564`（缓存状态）、`plan_cache_utils.rs:190`、`util.rs:138` | **保留原始映射**（供报错与 `mysql` 校验）；随后取 `TableRef` 的路径均走 `checked`（`#1431`） |
| `list_tables_with_special_attribute` (`:2719-2773`) | **是**（仅读 `table_info_resident`，全部来自 Stage 2 / `ApplyDiff` 严格解码） | 不适用 | `bundle_builder.rs:2689,2703`、`show_stats.rs:674,773`、`util.rs:149` | 保持（依赖 Stage 2 与 `ApplyDiff` 持续严格解码） |
| `table_info_by_name` (`:1752-1761`) | **是**（委托 `table_by_name`） | **是** | `crates/store/src/cached_table.rs:210` | 保持 |
| `get_table_referred_foreign_keys` (`:2141-2149`) | **是**（仅由已严格解码的 FK 表写入） | 不适用 | `Data::add/delete_referred_foreign_keys` | 保持 |
| `table_is_sequence` / `get_sequence_by_name` / `schema_by_table` / `find_table_by_tbl_or_part_id`（S2 新增） | 按 S2 设计委托 `table_by_name` / `table_by_id_checked` | **须是** | 规划器/执行器辅助函数 | **S2 交付**：Go 签名 `table_is_sequence` / `find_table_by_tbl_or_part_id` 保持 Go 兼容语义，同步提供 `table_is_sequence_checked` / `find_table_by_tbl_or_part_id_checked` 透传 `1105` |
| `schema_by_name` / `schema_by_id` / `schema_exists` / `all_schemas` / `all_schema_names` | 仅库级 `DBInfo`（非冷表 `TableInfo` 路径） | 不适用（`DBInfo` 属 D06.5 范围） | 全局 | 本次冷表审计外，维持现状 |

#### B. `Mutator` 与 `meta` 层（`crates/infoschema/src/meta/mod.rs`、`crates/meta/src/`）

| 入口与源码位置 | 尊重 `strict_meta_decode`？ | 检查 `version > 5`？ | 状态 / 落点 |
|---|---|---|---|
| `Mutator::get_table` (`:1301-1319`) | **是**（经 `decode_table_info_bytes` `:762`） | **否**（由调用方检查） | 保持；所有表定义读取方须传 `with_strict_meta_decode(true)` 并查 `version > 5` |
| `Mutator::iter_tables` (`:967-985`) | **是**（经 `decode_table_info_bytes`） | **否** | 无生产冷表调用（仅测试）；未来调用须启用 strict + 版本检查 |
| `Mutator::list_tables` (`:1163-1176`) | **是**（经 `decode_table_info_bytes`） | **否**；且遇首个坏表即 `err?` 终止整库扫描 | 保持 Go 兼容语义；`schema_table_infos` 按表隔离严格扫描（含 `version > 5` 检查）**前置修复已拆出（`#1431`）** |
| `Mutator::get_all_name_to_id_and_the_must_loaded_table_info` (`:1007-1046`) | 仅对 `must_load` 子集尊重；非 `must_load` **不校验键名也不查 `version > 5`** | **否** | 保持 Go 对照/测试用途；生产全量加载切换为 **S5（`rs-native-opt`）** `scan_db_tables_fast_with_strict_keys` |
| `Mutator::scan_db_tables_strict` (`:1052-1159`) | **无条件严格**（`:1084` `unmarshal_json_strict`） | **是**（`:1115`） | `unknown_diff_trigger` / `has_diff_refusal` / `needs_schema_recovery_probe` 及 `mysql` 探测（`domain.rs:3675`）继续使用；常规全量加载切换至 **S5（`rs-native-opt`）** `scan_db_tables_fast_with_strict_keys` |
| `Mutator::check_table_exists` (`:1323-1329`) | 仅 `h_get` 存在性（不解码 JSON） | **否** | 当前仅 `govec_meta.rs` 测试调用；未来若接入用户可见路径须经严格解码或零 AST 校验 |
| `Domain::get_snapshot_meta` (`domain.rs:1104-1106`) | 默认 **`strict=false`** | **否** | 标注契约：返给调用方的快照 `Mutator` 若用于读 `TableInfo`，须显式 `.with_strict_meta_decode(true)`（其他 `meta::new_reader` 均仅读非表元信息：`domain.rs:999` MDL、`autoid/mod.rs:328` auto-id、`show_ddl_jobs.rs:234`/`show_ddl_job_queries.rs:48` DDL job、`show_bdr_role.rs:62` BDR、`executor/builder.rs:1608` schema version） |
| `crates/meta/src/reader.rs:77,93` / `infoschema.rs:91`（独立 PoC `tidb-meta`） | 使用 `serde_json`，不走 `InfoSchemaV2` | 不在 S5 范围 | 仅 `crates/poc/domain/src/sync.rs:3215-3258` 使用（`poc/session/src/lib.rs:1704` 另有 `check_l3_table_by_name`）；不在 `InfoSchemaV2` 范围，另行按需跟踪 |

#### C. `Domain`、`Builder` 与 `SnapshotDomainAccessor`

| 入口与源码位置 | 经严格解码？ | 透传 `1105`？ | 状态 / 落点 |
|---|---|---|---|
| `Domain::load_info_schema_strict` (`domain.rs:1441-1578`) / `fetch_schemas_with_tables` (`:1659-1742`) | **是**（调用点 `:1371,1406` 均 `strict=true`） | **是** | **S5（`rs-native-opt`）**：常规切至 `scan_db_tables_fast_with_strict_keys`；`unknown_diff_trigger` / `has_diff_refusal` / `needs_schema_recovery_probe` 保留 `scan_db_tables_strict` |
| `Domain::try_load_schema_diffs` (`domain.rs:1749-1856`) -> `Builder::apply_diff` (`builder.rs:104-162`) / `apply_create_table` (`:901-979`) / `get_table_ids` (`:555-618`) / `apply_refresh_meta` (`:242-362`) | **是**（调用点 `domain.rs:1146,1213,1215,1356` 均 `strict=true`） | **是**（`handle_incompatible_apply_table` 隔离或返 `mysql` systable 错；`:1841` 用 `table_by_id_checked`） | 保持；**前置修复已拆出（`#1431`）**确保 `domain.rs:1840` 不吞 `table_by_id_checked` 返回的 `Err(1105)` |
| `Builder::apply_drop_table_v2` (`infoschema_v2.rs:2556-2605`) | 经 `table_by_id`（`:2571`） | **否 — 吞 `1105` 未写 `tomb`** | **前置修复已拆出（`#1431`）**：`:2564` 已清 `incompatible` 标记，改用 `table_by_id_checked` 或按 `table_item_by_id` 兜底写 `tomb`，避免残留幽灵索引 |
| `Builder::apply_drop_schema_v2` (`infoschema_v2.rs:2523-2552`) | 经 `schema_table_infos`（`:2532`，现网绕过） | **否**（`:2536-2539` 吞错） | **前置修复已拆出（`#1431`）**：随 `schema_table_infos` 严格隔离修复；补收被隔离表的 `table_id` 以正确写 `tomb` 并对 `mysql` 报错不静默吞掉 |
| `Builder::apply_recover_schema` (`infoschema_v2.rs:2384-2398`) | 普通路径经严格 `m`（`read_table_from_meta` 为 D06.2 桩） | **是** | 保持 |
| `Domain::probe_mdl_schema_only` (`domain.rs:3633-3699`) | **是**（`strict=true` + `scan_db_tables_strict` `:3675`） | **是** | 保持 |
| **`Domain::latest_table_by_id_resident` (`domain.rs:4234-4247`) & `SnapshotDomainAccessor::latest_table_by_id_resident` (`session.rs:1276-1291`)** | 经 `table_by_id_resident`（漏检 `incompatible_error_by_id`） | **否** | **前置修复已拆出（`#1431`）**：改用 `table_by_id_resident_checked`，在 `LatestTableLookup` 增加 `Incompatible(Error)` 分支透传 `1105` |
| **`Domain::latest_table_by_name_resident` (`domain.rs:4250-4264`) & `SnapshotDomainAccessor::latest_table_by_name_resident` (`session.rs:1294-1309`)** | 经 `table_by_name_resident` | **否 — `Err(_)` 吞成 `NotFound`！** | **前置修复已拆出（`#1431`）**：在 `LatestTableByNameLookup` 增加 `Incompatible(Error)` 透传 `1105`（防止 `preprocess.rs:1605` 把 `1105` 误报成 `1146`） |

#### D. 执行器 / 规划器 / 存储 / 统计调用方

| 调用方与源码位置 | 底层入口 | 当前状态与风险 | 状态 / 落点 |
|---|---|---|---|
| `I_S.TABLES` 快路径（`infoschema_reader.rs:970-1017`） | `iterate_all_table_items` | **绕过严格解码 + 不隐藏运行期隔离表** | **`has_incompatible` 列表隐藏：前置修复已拆出（`#1431`）**；**Stage 1 零 AST 校验：S5（`rs-native-opt`）** |
| `SHOW TABLES`（`show.rs:758-773`） | `schema_simple_table_infos` | **绕过严格解码 + 不隐藏运行期隔离表** | 同上 |
| `SHOW STATS_META` / `SHOW STATS_HEALTHY`（`show_stats.rs:690,789`） | `schema_simple_table_infos` + `list_tables_with_special_attribute` | **绕过严格解码 + 不隐藏运行期隔离表** | 同上 |
| `I_S.TABLES` 慢路径（`:1019`）、`COLUMNS`（`:4283` 无表名时）、`PARTITIONS`（`:1167`）、`STATISTICS`（`:527`）、`KEY_COLUMN_USAGE`（`:806`）、`TABLE_CONSTRAINTS`（`:1591`）、`REFERENTIAL_CONSTRAINTS`（`:647`）、`VIEWS`（`:1457`）、`SEQUENCES`（`:1704`）、`CHECK_CONSTRAINTS`（`:1353`）、`TIDB_CHECK_CONSTRAINTS`（`:1407`）、`SHOW FULL TABLES`（`show.rs:781`）、`SHOW TABLE STATUS`（`infoschema_reader.rs:2938`）、`SHOW STATS_LOCKED/HISTOGRAM/BUCKETS/TOP_N/EXTENDED` 与 `SHOW COLUMN_STATS_USAGE`（`show_stats.rs:67,140,298,398,579,905`）、`TABLE_STORAGE_STATS` 无表名（`infoschema_reader.rs:5115`） | `schema_table_infos` | **严重绕过**（现网 `snapshot_reader()` 未开 strict） | **前置修复已拆出（`#1431`）**：随 `schema_table_infos` 严格隔离修复（普通表隔离隐藏、`mysql` 核心表返 `1105`）；`COLUMNS` 指定表名走 `:3805` `table_by_name` ✅ |
| `list_schemas_and_tables` 按 ID/分区 ID（`infoschema_reader.rs:3757,3782`） | `table_by_id` / `find_table_by_partition_id` | **吞 `1105` 并静默跳过** | **前置修复已拆出（`#1431`）**：改调 `_checked`（隔离并记录，或与点查语义一致透传 `1105`；`mysql` 核心表必返 `1105`） |
| `TABLE_STORAGE_STATS` 指定表名（`infoschema_reader.rs:5128`） | `table_by_name` | `if let Ok` 跳过任意错误（含 `1105`） | **已定照 Go 行为（Maya 裁定）**：`table_by_name` 任意错误（含 `1105`）均跳过该行、不报错（安全跳过，不暴露不兼容表；对照 Go `infoschema_reader.go:2456`，`#1431` 补测试验证） |
| `Helper::find_table_index_of_region` / `get_tables_info_with_key_range`（`crates/store/src/driver/helper.rs:488,540`） | `schema_table_infos` | **绕过 + `.ok().flatten().unwrap_or_default()` 吞错** | **前置修复已拆出（`#1431`）**：随 `schema_table_infos` 严格隔离修复，且不吞 `Err(1105)`（至少 `log_warn!` 或返 `Result`） |
| `VisibleChecker::enter`（`show.rs:237`） | `table_exists` | **吞非 `ErrTableNotExists` 错误为 `false`，跳过权限检查！** | **前置修复已拆出（`#1430`）**：改调 `table_exists_checked`，仅 `Ok(false)` 跳过 `SelectPriv`，其余错误落回 `SelectPriv` 检查（不泄露行或表名，不影响有权限用户查看 binding） |
| `ShowExec::get_table`（`show.rs:1447`） | `table_by_id` | **吞 `1105` 变 `"table %s not found"`** | **前置修复已拆出（`#1431`）**：改调 `table_by_id_checked` |
| `get_regions_info_for_table`（`infoschema_reader.rs:2342`） | `table_by_id` | **吞 `1105` 变 `ErrTableNotExists`** | **前置修复已拆出（`#1431`）**：改调 `table_by_id_checked` |
| `table_or_partition_not_exist`（`infoschema_reader.rs:3370,3381`） | `table_by_name` / `find_table_by_partition_id` | **`Err(_) => true` 吞 `1105` 误判不存在** | **前置修复已拆出（`#1431`）**：改返 `Result<bool, Error>`，仅 `ErrTableNotExists` 返 `true`，透传 `1105` |
| `executor/src/builder.rs`（`:1534` `table_by_name` `if let Ok`；`:1866,1881,3543,4027,4470,5335,6719` `table_by_id`）、`point_get.rs:103`、`batch_point_get.rs:144`、`sample.rs:117`、`keydecoder.rs:136,154`、`show_ddl_jobs.rs:604`、`ddl.rs:124,222` | `table_by_name` / `table_by_id` / `find_table_by_partition_id` | **吞 `1105`**（部分误报 `1146` 或静默回退） | **前置修复已拆出（`#1431`）**：改用 `_checked` 变体；`if let Ok` / `map_err(\|_\| ErrTableNotExists)` 仅匹配 `ErrTableNotExists` 并透传 `1105` |
| `planner/src/core/expression_rewriter.rs:711` | `table_is_view` | **`.unwrap_or(false)` 吞 `1105`**（对比 `logical_plan_builder.rs:1796` 已用 `?`） | **前置修复已拆出（`#1431`）**：仅对 `ErrTableNotExists` 返 `false`，透传 `1105` |
| `planner/src/optimize.rs:1206`（`hypo_index_checker`） | `table_by_name` | **`let Ok(t) = ... else` 把 `1105` 误报为 `"doesn't exist"`** | **前置修复已拆出（`#1431`）**：透传 `is_incompatible_metadata` 错误 |
| `planner/src/core/expression_codec_fn.rs:372` | `find_table_by_tbl_or_part_id_blocking` | **吞 `1105`**（对比 `:171` `table_by_name_blocking?` ✅） | **前置修复已拆出（`#1431`）**：改用 `_checked` 透传或至少告警 |
| `statistics/src/handle/util.rs:98,101,129,131` | `table_by_id` / `find_table_by_partition_id` | 内部 stats 吞 `1105` 为 `None` | **前置修复已拆出（`#1431`）**：遇 `1105` 记告警（不向用户暴露 `TableInfo`） |
| 已确认透传 `1105` 的路径（无需改动） | — | `infoschema_reader.rs:3034,3805,4066`、`show.rs:737`、`show_ddl_jobs.rs:389,439`、`show_next_row_id.rs:91`、`session/src/session.rs:539,620`、`session/src/sessionexpr.rs:1237`、`planner/src/core/preprocess.rs:1101`、`planner/src/core/plan_cache_utils.rs:126,167,177`、`planner/src/core/expression_codec_fn.rs:171` | 保持（测试守卫防回退） |

### 7.3 非饿死分批重载（`reset_before_full_load` + `InitWithDBInfos`）

消除全量重载期间 **~2.8M 次独立写锁** 与 **700k `TableItem` 临时克隆 Vec**（**估计（基于源码结构推算，待 S1 基准实测验证）**）：

1. **`reset_before_full_load` 分批收集与写入**：
   - 在分块读锁下收集需打 tomb 的最新 pivot 键（基于 S4 的 `CompactTableItem`，仅克隆轻量 `Arc` 或键标识，不再深拷贝 `CIStr` 字符串）；
   - 按 `RELOAD_WRITE_BATCH = 256`–`512` 项为一批获取写锁批量插入 `tomb: true`（`schema_version = new_ver`），批间释放写锁并调用 `tokio::task::yield_now().await`（避免长时间阻塞读锁与 `ExecPool` 尾延迟）。
2. **`create_schema_tables_for_db` 批量入库**：
   - 将 `add_name_only`（`infoschema_v2.rs:542`）升级为批量 `add_name_only_batch(&[(Arc<DBInfo>, TableNameInfo)], schema_version)`，同样按 `256`–`512` 项分批写入 `by_name` 与 `by_id`，将 700k 表的写锁获取从 ~2.8M 次压降至 **~5.5k 次**（**估计**），且单次写锁持有时间控制在亚毫秒级。
   - **一致性论证**：重载写入的全部新项与 tomb 项均带尚未发布到 `InfoCache` 的 `schema_version = new_ver`；所有在途读者持有 `< new_ver` 的版本，天然跳过这些条目，因此分批释放写锁不会暴露半成品 schema。
3. **注**：`Builder::init_with_db_infos` 已经是 `async fn`（`crates/infoschema/src/builder.rs:1076`），支持在批间安全 `yield_now()`；若 `InfoSchemaV2` 测试同步构造路径复用核心批量函数，只需保持同步批量写锁不 yield 即可。

---

## 8. 切片计划与测试验收矩阵

### 8.1 前置修复与 S1–S5 依赖并行计划

```mermaid
flowchart LR
  P1["前置修复 PR 1 (#1430): table_exists_checked + VisibleChecker"] --> S1["S1: 700k 基准套件 (Go vs Rust)"]
  P2["前置修复 PR 2 (#1431): schema_table_infos 隔离 + has_incompatible + _checked"] --> S1
  S2["S2: D06.3 Part 2 + PreloadedInfoSchema + govec (可与前置修复/S1 并行)"] --> Close["D06.3 写入 blocks_done.tsv 收口"]
  S1 --> S3["S3: rs-native-opt SIEVE 与分块 GC"]
  S3 --> S4["S4: rs-native-opt 紧凑 A3 索引与零分配查找"]
  S4 --> S5["S5: rs-native-opt 零 AST 键名校验与分批重载"]
```

| 阶段 / 切片 | 可并行性 | 标记 | 交付与完成条件 |
|---|---|---|---|
| **前置修复 PR 1（`dulao5/tidb-rs#1430`）** | 排在 S1 之前，可与 `#1431`/S1/S2 并行 | 现网修复（**非 `rs-native-opt`**） | `InfoSchemaV2::table_exists_checked` + `VisibleChecker::enter`（仅 `Ok(false)` 即 `ErrTableNotExists` 跳过 `SelectPriv`，其余非 `ErrTableNotExists` 错误落回 `SelectPriv` 检查，不泄露行或表名且不影响有权限用户查看 binding） |
| **前置修复 PR 2（`dulao5/tidb-rs#1431`）** | 排在 S1 之前，可与 `#1430`/S1/S2 并行 | 现网修复（**非 `rs-native-opt`**） | `snapshot_reader()` / `schema_table_infos()` 严格解码与 `version > 5` 按表隔离、`record_incompatible_table` 经 `has_incompatible: AtomicBool` 列表隐藏、`apply_drop_table_v2` / `apply_drop_schema_v2` 不兼容表 tombstone、`table_by_id_resident_checked` / `LatestTableLookup::Incompatible` / `LatestTableByNameLookup::Incompatible` 与全部 `_checked` / 透传 `1105` 调用方修复 |
| **S1** | 可与 `#1430`/`#1431`/S2 并行 | 基准基础设施 | `tools/bench/infoschema-700k/`（Go `v8.5.8` + `tidb-rs`），产出 100k / 300k / 700k 基线报告（含 RSS、`allocated`、加载耗时、**局部 Mode B 零 AST 流式键名校验 vs 全量严格解码 vs 纯正则扫描三方对比**、`ApplyDiff` p50/p99、4 工况查询 p50/p99/p99.9/max stall、Go GC trace）并确认 700k 在开发机 15 GiB RAM 可行性 |
| **S2** | 可与 `#1430`/`#1431`/S1 并行 | `D06.3` 收口 | 23 个 Part 2 函数 + 1 个 `X`（`DetachTemporaryTableInfoSchema`）+ `try_lock_mdl_inner` 接线 + `PreloadedInfoSchema`（`Arc::make_mut`、进展驱动重试、`ErrInfoSchemaChanged [domain:8028]`、不滞留不变量）消除 `not_resident` + 移除 `router/mod.rs` D06.3 特判 + 更新 `govec_infoschema` + **关闭 `D06.3` 到 `data/blocks_done.tsv`** |
| **S3** | 依赖 S1 基线 | `rs-native-opt` | SIEVE 分片索引锁/淘汰解耦（消除 262k 悬崖）+ `table_info_mem_size` 补全（仅影响驻留，零用户可见语义变化）+ 锁最小化分块 `GCOldVersion`（保留 `#195`）+ S1 前后对比数据 + 全量 `govec_infoschema`（220 + 种子 1–8） |
| **S4** | 依赖 S3（建议独立 PR） | `rs-native-opt` | `CompactTableItem` + 两级 `by_name` + `Arc<CIStr>` 库名 intern + 借用零分配查找 + 复用 `#1431` 的 `has_incompatible: AtomicBool` 快路径 + S1 前后对比数据 + 全量 `govec_infoschema` |
| **S5** | 依赖 S4 | `rs-native-opt` | 两阶段扫描（**Mode A + 局部 Mode B 零 AST 键名校验**，`scan_db_tables_fast_with_strict_keys` + `unknown_diff_trigger` 全量严格解码 + §7.2 差分 Fuzz Oracle）+ 分批非饿死重载 + S1 前后对比数据 + 全量 `govec_infoschema` + Go/Rust 语义等价测试 |

### 8.2 测试与验收矩阵

| 维度 | 验证内容 | 所属阶段 / 切片 |
|---|---|---|
| D06.3 收口 | `converge.py`（`DetachTemporaryTableInfoSchema` 移入 `X` 后 `225/269` 移植 + `44` 永久豁免，0 缺失/多余/重复）；`data/stubs.tsv` 中 0 个 `D06.3` 桩 | S2 |
| 紧 SIEVE 零 `1235` 与不滞留不变量 | 容量仅容 1 张表 + 并发驱逐下：`SELECT`、`JOIN`（**单条 SQL 引用 20 张表、突破原固定 8 次上限**）、分区表、嵌套视图、`PREPARE`、`try_lock_mdl_inner` 新版表更新、残余未命中进展驱动重试全部通过且零 `1235`；无进展/并发删表返回 `ErrInfoSchemaChanged`（`[domain:8028]`）而非 `1235`；用 `Weak<PinnedTables>::upgrade().is_none()` 断言语句正常返回、报错、取消及重试后 `PinnedTables` 立即归零释放，且不被 `PlanCacheValue` / `PreparedStmtInfo` / `PreparedStmtCore` / `StmtCache` / `SessionBindingHandle` / `SessCtx` 持有 | S2 |
| MDL 更新与会话隔离 | 同事务 `UpdateTableInfo` 后续查询见新版表、跨事务不污染、`check_table_change` 隐藏索引副本不改共享 `Arc`、重复添加报错、`PREPARE ... AS OF` 行为验证 | S2 |
| **`table_exists_checked` 与 `VisibleChecker::enter` 回归** | `ErrTableNotExists` 返 `Ok(false)` 跳过 `SelectPriv`；其余非 `ErrTableNotExists` 元数据/存储错误落回 `SelectPriv` 检查，验证既不泄露行也不经报错泄露表名，且有权限用户查看 binding 不受影响 | 前置修复 PR 1（`#1430`） |
| **冷表列表隔离与全入口零吞 `1105` 回归（§7.2.1）** | 对 `schema_table_infos`（含 `I_S.COLUMNS` / `TABLES` 慢路径 / `SHOW FULL TABLES` / `SHOW TABLE STATUS` / `SHOW STATS_*` / `TABLE_STORAGE_STATS` / `helper.rs` 及 mock 分支：`mysql` 核心表返 `1105`、普通不兼容表按表隔离不毒化同库其他表）、`record_incompatible_table` 经 `has_incompatible` 列表隐藏、`table_by_id_checked` / `find_table_by_partition_id_checked` / `table_by_id_blocking_checked` / `table_by_id_resident_checked`、`latest_table_by_name_resident` / `latest_table_by_id_resident`（`Incompatible` 分支）、`apply_drop_table_v2` / `apply_drop_schema_v2` tombstone、`show.rs:1447`、`infoschema_reader.rs:2342,3381,3757,3782`、`executor/builder.rs`、`point_get`、`batch_point_get`、`sample`、`keydecoder`、`ddl`、`expression_rewriter.rs:711`、`optimize.rs:1206`、`expression_codec_fn.rs:372` 逐项验证不兼容冷表（`version > 5` 及 `version <= 5` 未知非零字段）无绕过、不吞 `1105`；另按 Go `infoschema_reader.go:2456` 与 Maya 裁定验证 `TABLE_STORAGE_STATS` 指定表名（`:5128`）遇任意 `table_by_name` 错误（含 `1105`）安全跳过该行、不报错 | 前置修复 PR 2（`#1431`） |
| `govec_infoschema` 全回归 | 220 场景 + 种子 1–8（1,760 场景），含大小写 rename `CIStr` `(o, l)` 重复怪癖、`applyModifySchema*V2` 共享 `DBInfo` 替换、`#195` GC 截止版本保留 | S2–S5 |
| SIEVE 并发与淘汰语义 | `sieve::tests` 全量通过 + 700k 缓存条目下 8+ 线程无悬崖吞吐验证 + 精确 `at most 10 evictions per Set` 与 `Hand::Stale` | S3 |
| 分块 GC 正确性 | 并发插入更新版本 + 截止版本 GC 交叉压测（验证二次校验永不误删 anchor），无双写锁停顿尖峰 | S3 |
| 两阶段扫描等价性与局部 Mode B | 对齐 Go `GetAllNameToIDAndTheMustLoadedTableInfo` 与现网严格扫描：对比 must-load 集合一致、lazy-load 严格解码一致、`version > 5` 即时隔离一致、`unknown_diff_trigger` 触发全量严格解码、`TableInfo` 字段逐字节一致；注入 **`version <= 5` 含未知非零 JSON 字段（顶层及嵌套如 `cols[]` / `index_info[]` / `FieldType` / `CIStr`）与未知零值字段** 的冷表，验证零值放行告警、非零值回退 Stage 2 报结构化 `1105` 并从 `scan.name2_id` 排除 | S5 |
| **Stage-1 零 AST 差分 Fuzz Oracle** | 以 `TableInfo::unmarshal_json_strict` 为真值预言机，基于 `govec` 全量 `TableInfo` 样本叠加系统性变异（逐层未知键含零值与非零值、键名大小写混合、`\uXXXX` 转义键名、非 ASCII 可折叠字符键名、重复键、**顶层键重排与 `checkAttributesInOrder` 属性缺失**、**各 `checkAttributesInOrder` 属性及 `fk_info` 的空 `{}` / `[]` 值如 `"ttl_info":{}` / `"fk_info":{}` / `"fk_info":[]`（核对 `must_load` 与 Go 及 Stage 2 的 `is_table_info_must_load_impl` 完全一致）**、字段类型与位宽替换、`default`/`origin_default` 自由格式嵌套对象与 `1e309`、`dependences` 任意键与 `{}`/`null`/非空对象、`origin_default_bit`/`default_bit` base64/`u8` 数组/对象、`ddl_changed_index` 键与值），断言单向不变量：`stage1_accepts(bytes) => strict_accepts_with_zero_unknown_keys(bytes) && extracted_tuple_matches` | S5 |
| **S5 局部 Mode B 列表与首次访问前后对比** | 构造 `version <= 5` 且含未知非零 JSON 字段的冷表，分别测试 **全量启动时即存在** 与 **全量启动后、首次访问前被新版本 Go 节点写入** 两种情形，对比 **首次访问前 / 后** 的 `SHOW TABLES`、`I_S.TABLES`（仅查 `TABLE_SCHEMA` / `TABLE_NAME` 快路径）、`SHOW STATS_META` / `SHOW STATS_HEALTHY` 与现网严格模式一致（启动时已坏的表前后均不可见；运行期变坏的表在首次访问触发 `record_incompatible_table` 后立即从上述列表隐藏），且直接 `SELECT` / `table_by_name` / `table_by_id_checked` **前后均返 `1105` 而非 `1146`** | S5 |
| 正式性能验收 | 在安静专用裸机/云主机（**非 `.251`**）跑 S1 全套 100k / 300k / 700k 对照 Go `v8.5.8`（含局部 Mode B 键名扫描耗时核查），达成 §4.3 胜出目标 | S5 收尾 |

---

## 9. 已定决策与仍待实测/确认的开放边界

### 9.1 已定决策（Decisions）

1. **【已定 — Maya `2026-12-21`】S5 与 N11 Layer 3（`D7 = (a1)`）的冷表严格解码与列表一致性**：采用 **Mode A + 全冷表入口严格解码条件**，且对列表路径锁定 **Option (b)（局部 Mode B：在全量 Stage 1 对 `version <= 5` 冷表做零 AST 流式 JSON 键名校验）**。唯一复审触发点：**S1 须实测 700k 表下零 AST 流式键名校验开销**；若出现明显加载退化，持实测数据回找 Maya 重议。
2. **【已定 — `2026-12-21`】现网 `main` 漏洞拆出为两个前置修复 PR（非 `rs-native-opt`，排在 S1 之前，与 S1/S2 并行）**：
   - **`dulao5/tidb-rs#1430`**：`InfoSchemaV2::table_exists_checked` + `VisibleChecker::enter`（仅 `Ok(false)` 即 `ErrTableNotExists` 跳过 `SelectPriv`，其余非 `ErrTableNotExists` 错误落回 `SelectPriv` 检查，既不泄露行也不经报错泄露表名，且不影响有权限用户查看 binding）。
   - **`dulao5/tidb-rs#1431`**：`snapshot_reader()` / `schema_table_infos()` 严格解码与 `version > 5` 按表隔离、`record_incompatible_table` 经 `has_incompatible: AtomicBool` 在列表层隐藏、`apply_drop_table_v2` / `apply_drop_schema_v2` 不兼容表 tombstone、`table_by_id_resident_checked` / `LatestTableLookup::Incompatible` / `LatestTableByNameLookup::Incompatible` 与全部 `_checked` / 透传 `1105` 调用方修复。

### 9.2 仍待实测/确认的开放边界（Open Items）

1. **`PreloadedInfoSchema` 与 `router/mod.rs:2692` 边界核查**：`crates/poc/session/src/router/mod.rs:2692-2699` 是面向所有 `Reason::Blocked(block)` 的通用 `AS OF` 转发逻辑（仅注释举例引用了 `D06.3`）。S2 实现时应仅删除 `D06.3` 注释/特判，确认不破坏其他未完成块在 `AS OF` 下的错误转发语义。
2. **开发机 700k Go 基线内存余量**：`diana-on-leon-vm` 可用内存约 `14 GiB`（`15 GiB` 总量 + `8 GiB` swap）。S1 须先以 100k → 300k → 700k 阶梯测试 Go `v8.5.8` 无界模式（v1 全量 `TableInfo` 常驻）在 700k 表下的峰值 RSS；若 Go v1 在 700k 表下超过物理内存，需将 Go v1 700k 无界全量内存测试一并移至专用高内存裸机/云主机执行。
3. **`Sieve::get` 在 `1024` 分片 `RwLock` 下的极热单键争用**：若 S1/S3 实测在 8+ 线程抢读**同一张热表**时 `RwLock` 共享读计数出现 cache-line 抖动，则按 §5.1 仅对热点分片叠加小预算 `ArcSwapOption` 快照，否则保持更省内存且更简单的纯分片 `RwLock` 实现。
4. **非零 `o != l` 表名分布与 `CompactTableItem` 二次压测**：§6.1 估算是基于 `o == l` 的常见分布；S1 基准应包含混合大小写表名场景（如 10% `o != l`）以真实反映 `table_name_o: Option<Box<str>>` 分支的 RSS 与分配器表现。

---

## 10. `#560` 收口实测复盘与 S6 设计（`rs-native-opt`）

状态：已按评审意见修订（`2026-12-24`，评审：Lucky；已获维护者 Maya 口径确认）。本节在 S1（`#1435`）、S2（`#1439`，D06.3 已收口）、S3（`#1441`）、S4（`#1442`）、S5（`#1444`）以及 `D06.5` Phase 3（`#1446` / `#1449` / `#1453`，`poc-domain` 已删除）全部合入 `main` 后，补齐剩余两项基准缺口（`--mode evict-churn` 与 4 轮周期 `--mode ddl-mem-curve`），并据此锁定 `#560` 收口切片 **S6a / S6b / S6c（延后）** 的实现设计与验收口径。

> **测量环境与口径标注（§4.4）**：本节全部 700k 实测数据均采自开发机 **`diana-on-leon-vm`**（`aarch64`, 10 vCPU, 15 GiB RAM + 8 GiB swap，**非 `.251`**），`tidb-rs` 实测提交 **`ff5d4c57`**（§10.1(b) `evict-churn` 与 §10.1(c) 4 轮 `ddl-mem-curve`）与 **`098642c1`**（§10.1(a) `--mode all`），均位于分支 `diana/560-s6-bench-and-spec`（merge-base `cba651a9`，相对 `cba651a9` 零 `InfoSchemaV2` 生产逻辑差异，仅含基准驱动与 `#[doc(hidden)]` 只读观测方法；`--release`, `tikv_jemallocator::Jemalloc`），对照 Go TiDB `v8.5.8`（`8b857efa2036`, `go test -c -overlay`）。数据集为 `700,000` 表 = `100` 库 × `7,000` 表，10 列 + 2 二级索引（`avg_json_bytes = 6,093 B`），10% 混合大小写表名（`o != l`），1% must-load 分区表（`7,000` 张）。RSS / `Alloc` / 加载 CPU 比值与回归定位有效；p99 / max-stall 为开发 VM 趋势参考，最终 `#560` 验收须在安静专用裸机/云主机复跑确认。完整原始表格见 [`tools/bench/infoschema-700k/report-2026-12-24-post-s5.md`](../../tools/bench/infoschema-700k/report-2026-12-24-post-s5.md)。

### 10.1 Post-S3/S4/S5 700k 同机实测总表（Go `v8.5.8` vs `tidb-rs` `098642c1` / `ff5d4c57`）

#### (a) 冷加载、稳态内存、DDL 与 4 工况并发读（`700k` 表，`512 MiB` 缓存，`--mode all`，`098642c1`）

| 指标（`700,000` 表，`512 MiB`，`diana-on-leon-vm`） | Go `v8.5.8` | `tidb-rs` (`098642c1`) | 对比结论 |
|---|---:|---:|---|
| 首次冷加载 Wall / CPU | `9,791 ms` / `18,138 ms` | **`7,454 ms` / `7,450 ms`** | **Rust 胜**（-24% wall, 2.43x CPU） |
| 二次全量重载 Wall | `12,514 ms` | **`7,370 ms`** | **Rust 胜**（-41%） |
| 冷加载纯索引 `RSS B/tbl` / `Alloc B/tbl` | `613` / **`300`** B/tbl | **`428`** / `390` B/tbl | RSS **Rust 胜 (-30%)**；冷态 Alloc +30%（见 §10.2 规则） |
| 热表 `10k` / `50k` 预热后 `VmRSS` | `720.7` / `1,159.5 MiB` | **`370.6` / `673.8 MiB`** | **Rust 胜**（-49% / -42%） |
| 增量 `ApplyDiff`（200 ops）`p50` / `p99` | `326.5` / `645.3 us` | **`153.8` / `291.8 us`** | **Rust 胜**（2.1–2.2x） |
| `concurrent_steady_read`（4 读者）QPS / `p99` / `max` | `326.6k` / `98.8 us` / `19.61 ms` | **`1,512.9k` / `1.3 us` / `0.03 ms`** | **Rust 胜**（4.6x QPS, 76x p99） |
| `concurrent_steady_read`（8 读者）QPS / `p99` / `max` | `364.1k` / `166.2 us` / `15.69 ms` | **`1,830.7k` / `3.8 us` / `0.99 ms`** | **Rust 胜**（5.0x QPS, 44x p99） |
| `concurrent_ddl`（4 读者）QPS / `p99` / `max` | `219.4k` / `176.1 us` / `20.26 ms` | **`783.0k` / `3.8 us` / `0.92 ms`** | **Rust 胜**（3.6x QPS, 46x p99） |
| `concurrent_gc`（4 读者）QPS / `p99` / `max` | `134.8k` / `239.9 us` / `19.81 ms` | **`569.3k` / `41.5 us` / `8.32 ms`** | **Rust 胜**（4.2x QPS, 5.8x p99） |
| **`concurrent_reload`（4 读者）QPS / `p99` / `p99.9` / `max`** | `237.6k` / **`115.2 us`** / **`332.1 us`** / `12.38 ms` | **`324.0k`** / `287.5 us` / `487.3 us` / **`1.03 ms`** | **唯一落后项（Gap 1）**：`p99` 2.50x、`p99.9` 1.47x 劣于 Go |

#### (b) 超容 SIEVE 淘汰抖动压测（`--mode evict-churn`，`700k` 表，`50,000` 热表工作集，每档 `3s`，`ff5d4c57`）

| 缓存预算 | 读者 | 引擎 | Point QPS | Pt p50 (us) | Pt p99 (us) | Pt p99.9 (us) | Pt Max Stall (ms) | Hit Ratio¹ | 窗口淘汰次数¹ | 驻留表数¹ | VmRSS (MiB) | Alloc (MiB)² |
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `64 MiB` | 1 | go | 18,286 | 62.3 | 120.6 | 282.1 | 1.51 | 24.2% | 17,109 | 12,148 | 822.8 | 269.4 |
| `64 MiB` | 1 | **rust** | **28,570** | **37.7** | **58.9** | **75.7** | **0.29** | 16.8% | 30,569 | 8,431 | **341.8** | 292.2 |
| `64 MiB` | 4 | go | 48,673 | 71.3 | 410.9 | 1067.2 | 22.40 | 29.3% | 48,865 | 12,149 | 830.3 | 270.2 |
| `64 MiB` | 4 | **rust** | **110,000** | **41.1** | **51.0** | **70.0** | **0.33** | 19.7% | 128,592 | 8,432 | **352.0** | 294.5 |
| `64 MiB` | 8 | go | 50,244 | 73.1 | 1672.1 | 4990.3 | 30.59 | 30.7% | 49,730 | 12,153 | 843.0 | 270.4 |
| `64 MiB` | 8 | **rust** | **139,064** | **45.6** | **146.3** | **239.6** | **4.15** | 18.3% | 168,358 | 8,441 | **362.2** | 296.0 |
| `128 MiB` | 1 | go | 26,178 | 57.6 | 104.7 | 244.0 | 1.58 | 48.5% | 14,148 | 24,310 | 991.8 | 354.5 |
| `128 MiB` | 1 | **rust** | **36,360** | **36.9** | **44.5** | **50.3** | **0.12** | 33.8% | 26,264 | 16,865 | **407.9** | 358.1 |
| `128 MiB` | 4 | go | 68,138 | 5.7 | 373.5 | 905.1 | 28.77 | 54.1% | 43,839 | 24,310 | 1006.0 | 355.7 |
| `128 MiB` | 4 | **rust** | **137,588** | 40.6 | **50.1** | **55.6** | **0.30** | 37.2% | 123,625 | 16,865 | **420.0** | 360.8 |
| `128 MiB` | 8 | go | 71,204 | 9.0 | 1412.8 | 3749.4 | 35.96 | 55.1% | 45,516 | 24,309 | 1015.7 | 355.6 |
| `128 MiB` | 8 | **rust** | **175,691** | 43.5 | **136.9** | **216.8** | **1.13** | 36.0% | 162,579 | 16,869 | **428.6** | 363.7 |

> ¹ **同预算条目数偏差说明**：两边执行相同的字节预算上限，但 Go 反射估算单表约 `5.5 KiB`（`12,148 / 24,310` 条），Rust S3 `TableCommon` 估算单表约 `7.9 KiB`（`8,431 / 16,865` 条，少约 **30%**）。该差异偏向 Go、不利于 Rust（Rust 承受 **2.5–3.5×** 更多淘汰与回填），因此 Rust 的 QPS / p99 / p99.9 / max-stall / VmRSS 胜出结论依然成立；但 `Hit Ratio`、驻留表数、淘汰次数与 `Pt p50`（例如 `128 MiB` 4 读者下 Go `5.7 us` 为命中而 Rust `40.6 us` 为未命中）**不属于同条目容量对比**。
> ² **存活 `Alloc` 同口径**：Go 在读者停止后（计时窗口外）先执行 `runtime.GC()` 再采样 `HeapAlloc`，与 Rust jemalloc `stats::allocated` 对齐（`64 MiB` 档 Rust 略高 `+8–9%`，`128 MiB` 档几乎持平 `+1–2%`；`VmRSS` 则全程低 **57–59%**）。

**`evict-churn` 结论（Gap 2a）**：即便在驻留表数少 30%、淘汰频次高 2.5–3.5× 的不利条件下，Rust 8 读者吞吐仍领先 Go **`2.47–2.77x`**、`p99` 低 **`10.3–11.4x`**、`p99.9` 低 **`17.3–20.8x`**、`max stall` 低 **`7.4–31.8x`**、`VmRSS` 低 **`57–59%`**。**S3 的 1024 分片 SIEVE 不存在淘汰抖动瓶颈，S6 无需修改 `Sieve`。**

#### (c) 持续高频 DDL + 4 轮（全量重载 → GC 排水）周期内存曲线（`--mode ddl-mem-curve`，`700k` 表，`512 MiB`，`10,000` 混合 DDL，`ff5d4c57`）

| 阶段节点（`700,000` 表，`512 MiB`） | 引擎 | 耗时 (ms) | `byName`¹ | `Resident` | `pid2tid` | Cache¹,² | VmRSS (MiB) | VmHWM (MiB) | Alloc (MiB) | RSS B/tbl | Alloc B/tbl |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `00_cold_load` | go / **rust** | 9,089 / **7,835** | 700,730 / 700,763 | 7,000 / 7,000 | 14,000 / 14,000 | 7,730 / 7,763 | 571.9 / **294.1** | 571.9 / **294.1** | **212.4** / 261.2 | 604 / **427** | **300** / 390 |
| `01_warmup_10k` | go / **rust** | 883 / **423** | 700,730 / 700,763 | 7,000 / 7,000 | 14,000 / 14,000 | 17,630 / 17,663 | 714.3 / **370.1** | 714.3 / **370.1** | **281.7** / 338.4 | 817 / **541** | **404** / 505 |
| `06_ddl_wave_5`（累计 10k DDL） | go / **rust** | 628 / **350** | 713,230 / 713,263 | 14,500 / 14,500 | 14,050 / 14,050 | 25,130 / 25,163 | 726.7 / **451.4** | 726.7 / **451.4** | **352.0** / 424.5 | 836 / **663** | **509** / 634 |
| `07_ddl_gc_drain`（9 轮删 7,500） | go / **rust** | 104.7 / **41.3** | 705,730 / 705,763 | 14,500 / 14,500 | 14,050 / 14,050 | 25,130 / **20,039** | 726.7 / **451.4** | 726.7 / **451.4** | **350.9** / 384.9 | 836 / **663** | **508** / 575 |
| `08_cycle_1_reload` | go / **rust** | 11,223 / **7,818** | 1,411,460 / 1,411,526 | 26,475 / 26,475 | 28,050 / 28,050 | 32,835 / 27,777 | 1,340.8 / **752.2** | 1,340.8 / **752.2** | **553.1** / 626.3 | 1,755 / **1,114** | **811** / 937 |
| `09_cycle_1_gc_drain`（691 轮） | go / **rust** | 2,406 / **2,133** | 705,730 / 705,763 | 26,475 / 26,475 | 28,050 / 28,050 | 32,835 / **7,738** | 1,242.7 / **718.9** | 1,339.9 / **751.2** | 468.2 / **377.4** | 1,608 / **1,064** | 683 / **564** |
| `11_cycle_2_gc_drain`（691 轮） | go / **rust** | 2,657 / **2,012** | 705,730 / 705,763 | 38,450 / 38,450 | 42,050 / 42,050 | 40,540 / **7,738** | 1,351.9 / **696.7** | 1,578.7 / **751.2** | 580.6 / **428.5** | 1,772 / **1,030** | 852 / **640** |
| `13_cycle_3_gc_drain`（691 轮） | go / **rust** | 2,408 / **1,212** | 705,730 / 705,763 | 50,425 / 50,425 | 56,050 / 56,050 | 48,245 / **7,738** | 1,703.1 / **775.9** | 1,815.7 / **797.9** | 694.6 / **485.2** | 2,298 / **1,149** | 1,023 / **725** |
| `15_cycle_4_gc_drain`（691 轮） | go / **rust** | 2,479 / **1,134** | 705,730 / 705,763 | 62,400 / 62,400 | 70,050 / 70,050 | 55,950 / **7,738** | 1,942.7 / **800.7** | 2,060.4 / **848.0** | 807.9 / **535.4** | 2,657 / **1,186** | 1,192 / **800** |
| `16_post_gc_warmup_10k` | go / **rust** | 734 / **381** | 705,730 / 705,763 | 62,400 / 62,400 | 70,050 / 70,050 | 65,851 / **17,639** | 1,578.2 / **798.9** | 2,060.4 / **848.0** | 878.1 / **610.8** | 2,111 / **1,183** | 1,297 / **913** |

> ¹ **常量 `+33` 虚拟表偏移**：`tidb-rs` 注册的内建虚拟表比 Go `v8.5.8` 多 33 张，导致 `byName`（`700,763` vs `700,730`）与初始 `Cache`（`7,763` vs `7,730`）存在恒定 `+33` 差值。
> ² **GC 清理 SIEVE 差异**：Rust `gc_old_version` 主动从 SIEVE 驱逐已回收版本（每轮排水后 `Cache` 精确回落至 `7,738`）；Go `v8.5.8` `GCOldVersion`（`pkg/infoschema/infoschema_v2.go:489-518`）不触碰 `tableCache`（每轮累加 `+7,705` 至 `65,851`）。因此排水后 Go 与 Rust 的 `Alloc` 差值（`807.9` vs `535.4 MiB`）有一部分来自 Go 滞留的过期缓存条目。

**`ddl-mem-curve` 关键根因（Go `v8.5.8` 原生无界增长 + 逐周期精确归因）**：
1. **Go `v8.5.8` 源码事实与无界泄漏确认**：
   - Go `Data.add`（`pkg/infoschema/infoschema_v2.go:254-260`）把每张带特殊属性（如分区表）的表写入 `tableInfoResident`；
   - `resetTableInfoResidentBeforeFullLoad`（`pkg/infoschema/infoschema_v2.go:613-637`）在**每次全量重载**时为历史上曾出现过的每个 `(db, tableID)` 再追加一条 tomb（即便该键已为 tomb）；
   - `GCOldVersion`（`pkg/infoschema/infoschema_v2.go:489-510`）仅清理 `byName` / `byID`（与 `referredForeignKeys`），**从未清理 `tableInfoResident` 或 `pid2tid`**；
   - 此外 `ListTablesWithSpecialAttribute`（`pkg/infoschema/infoschema_v2.go:1802`）全量 `Descend` 遍历 `tableInfoResident`，因此不仅内存随重载次数无界增长，查询 CPU 开销也随重载次数线性退化。
   - 现网 Rust 忠实复现了这一行为：两边的 `Resident` 与 `pid2tid` 条目数完全一致，每轮重载恒定净增 **`+11,975` 条 `Resident`**（`7,000` 份 `TableInfo` + `4,975` 条 tomb）和 **`+14,000` 条 `pid2tid`**，GC 排水后零回收。
   - **合规依据**：在 `gc_old_version` 中清理 `table_info_resident` / `pid2tid` 是刻意偏离 Go 的 **`rs-native-opt`**，按项目负责人原则属于**消除无界内存增长的资源/可用性修复**。
2. **内存精确归因（实测斜率 + S6a `#1584` 验证后的 100% 拆解）**：
   - **逐周期线性泄漏（实测已 100% 锁定，并在 S6a `#1584` 彻底消除）**：改前周期 1→4 排水后 Rust `Alloc` 为 `377.4 → 428.5 (+51.1) → 485.2 (+56.7) → 535.4 (+50.2) MiB`，**`cycle_4` vs `cycle_2` 斜率 `+24.9%`**（均值 **`~53.5 MiB/周期`**），与每轮新增的 `7,000` 份滞留 `TableInfo`（`~52.5 MiB`）+ `4,975` tomb + `14,000` `pid2tid`（`~1 MiB`）严丝合缝（Go 同口径为 `+113.7 MiB/周期`，斜率 `+39.1%`，叠加了 `~60 MiB/周期` 的未驱逐 SIEVE 过期条目）。S6a（`#1584`，`82376d15`）合入分块 GC 后，`Resident` / `pid2tid` 4 轮排水后恒定为 `11,975` / `13,950`，排水后 `Alloc` 降至 `323.5 → 323.5 → 323.7 → 323.7 MiB`（**斜率 `+0.06%`**，`VmHWM` 恒定 `750.8 MiB` = `0.36x Go`）。
   - **S6a 之后剩余的一次性差值（`00_cold_load` `261.2 MiB` → `09_cycle_1_gc_drain` `323.5 MiB`，`+62.3 MiB`，已 100% 归因，周期 2–4 零增长）**：
     - **`+32.4 MiB`（`insert_name_only_chunk` 首轮重载未共享 `Arc<str>` 键）**：冷加载时 `by_name` `BTreeMap` 键与 `CompactTableItem::table_name_l` 共享同一个 `Arc<str>`（`48 B` jemalloc 档位）；首轮重载时 `add_name_only_batch` 为每张表新分配 `Arc<str>`，而 `inner.get_mut` 保留了冷加载旧键（`700,000 × 48 B = 32.04 MiB`；周期 2–4 替换值侧旧 `Arc<str>` 不再增长）。**S6b** 的不可变 `BaseIndex` 每次重建共享单份 `Arc<str>` 的紧凑切片，自然彻底消除这 `~32.4 MiB`；
     - **`+15.5 MiB`（基准夹具 `store.overlay`）**：内存模拟 KV 留存 10k DDL 波次中 `2,500` 份修改表的完整 JSON（`2,500 × ~6.1 KiB`，直至 `16_post_gc_warmup_10k` 后才 `clear_overlay()`）；
     - **`+~14.4 MiB`（DDL 稳态增量与保留 tomb 锚点）**：`5,000` 条 `by_name` / `2,500` 条 `by_id` tomb 锚点 + `5,000` 条 `table_info_resident` 轻量 tomb 锚点（`+1.3 MiB`）+ `10,000` 条 `version_timestamps` + SIEVE 经历 `27,777` 峰值后的分片槽容量（自 `07_ddl_gc_drain` 起全程恒定）。

---

### 10.2 Gap 3 统一无矛盾的接受 / 拒绝判据

针对冷加载 `Alloc B/tbl` 较 Go 高 30%（`390` vs `300 B/tbl`）而 `RSS B/tbl` 已低 30%（`427` vs `604 B/tbl`）的现象，采纳单一口径规则（**硬门禁 + 明确豁免的进阶目标**，并按 S6a / `#560` 收口（S6b 后）分段验收）：

- **可测量的 `resident_cache_delta_bytes` 定义**：
  - `resident_cache_delta_bytes(step) = max(0, cache_size_bytes(step) - cache_size_bytes(00_cold_load))`，其中 `cache_size_bytes` 取 `Data::cache_size()`（`ddl_mem_curve` 每步 JSON 已直接输出，扣减冷加载已含的 must-load + 虚拟表缓存字节数避免重复计入；例如 `15_cycle_4_gc_drain` 下 `62.3 <= 62.5 MiB` 故为 `0`，`16_post_gc_warmup_10k` 下为 `137.2 - 62.5 = 74.7 MiB`）。
  - 校验第 4 项绝对上界时，须扣减或预先清理基准夹具 `store.overlay`（非 `InfoSchemaV2` 自身堆内存，10k DDL 约 `15.5 MiB`），仅度量 `InfoSchemaV2` 自身存活堆。
- **硬门禁（四项须在对应阶段满足；任一不满足即拒绝关闭 `#560`）**：
  1. **`VmRSS` 硬门禁（S6a & `#560` 收口）**：冷加载与 `16_post_gc_warmup_10k`（10k DDL + 4 轮重载+GC 排水后）`RSS B/tbl <= 0.75x Go`，且曲线任意节点 `VmRSS <= Go`；
  2. **`VmHWM` 硬门禁（S6a & `#560` 收口，S6b 须含 compaction 峰值）**：`ddl-mem-curve` 全程峰值（含 S6b delta compaction 期间两代 `BaseIndex` 共存窗口）`VmHWM <= 0.60x Go`；
  3. **多轮周期无泄漏斜率硬门禁（S6a 核心门禁 & `#560` 收口，`N >= 4` 轮 `reload → GC drain`）**：排水后 `Alloc` 斜率 **`15_cycle_4_gc_drain` vs `11_cycle_2_gc_drain` <= `+2%`**，且 `table_info_resident` / `pid2tid` 条目数在每轮排水后保持平稳（不随轮次递增）；
  4. **排水后绝对上界硬门禁（仅在 `#560` 收口 / S6b 之后验收，不作为 S6a 门禁）**：因 S6a 仍沿用现网 `BTreeMap` 索引（存在上述 `~32.4 MiB` `insert_name_only_chunk` 一次性 `Arc<str>` 余量，高于冷堆 10% ≈ `26 MiB`），该项明确后置至 S6b 落地后验收；因 Go 自身也泄漏 `tableInfoResident`/`pid2tid`，`<= Go` 不足以防泄漏，S6b 收口时必须同时满足 **`15_cycle_4_gc_drain` 的 `InfoSchemaV2 Alloc`（扣 `store.overlay`）`<= 00_cold_load Alloc + resident_cache_delta_bytes + 10%`**（且 `<= Go`）。
- **S6a 阶段门禁口径**：4 轮周期斜率 `<= +2%`（第 3 项）+ 第 1/2 项 RSS/VmHWM 不退化 + 全套差分/并发测试通过（已在 `#1584` 达成：斜率 `+0.06%`）。
- **冷加载 `Alloc B/tbl` 规则（进阶目标 + 显式豁免）**：
  - **进阶目标（stretch target）**：冷加载 `Alloc B/tbl <= 1.15x Go`。
  - **豁免条款**：当且仅当上述 `VmRSS <= 0.75x Go` 与 `VmHWM <= 0.60x Go` 两项硬门禁均通过时，冷加载 `Alloc B/tbl` 允许最高至 **`1.30x Go`**（现网 `390` vs `300 B/tbl`）。**理由**：Go 进程常驻内存包含 GOGC 倍数余量（`VmRSS` 达存活 `HeapAlloc` 的 `2.0x+`），集群运维实际承担的容器内存成本是 `VmRSS` / `VmHWM` 而非 Go `HeapAlloc`。若 **S6b** 的扁平有序切片 `BaseIndex` 自然将冷加载 `Alloc` 压至 `<= 1.15x Go`，则一并达成进阶目标；否则 **S6c** 保持延后，除非冷加载 `Alloc` 升级为硬门禁。

---

### 10.3 S6 拆分为三切片（S6a / S6b / S6c）与详细设计

按风险与依赖拆分为三个独立切片（均须标注 **`rs-native-opt`** 并在 PR 中明确列出所偏离的 Go 源码位置）：

| 切片 | 顺序与前置依赖 | 偏离的 Go 源码（`pkg/infoschema/infoschema_v2.go`） | 核心交付与风险定位 |
|---|---|---|---|
| **S6a** | **最先合入**（`#1584`，评审 Lucky；基于 `main`） | `GCOldVersion`（`:489-510`）、`resetTableInfoResidentBeforeFullLoad`（`:613-637`） | 在现网索引结构上实现 `table_info_resident` 与 `pid2tid` 的分块 GC，小改动、低风险，立刻消除 `+53.5 MiB/周期` 无界内存增长与 `ListTablesWithSpecialAttribute` 线性退化 |
| **S6b** | **待 `#1581`（PR-C）合入后**（评审 Lucky） | `resetBeforeFullLoad`（`:561-612`）、`GCOldVersion`（`:489-518`）、`Data.byName`/`byID` BTree（`:70-92`） | 锁外 CoW `BaseIndex` 构建 + 单次 `ArcSwap` 切换 + 分片版本水位门控 `DeltaIndex` + 带写序号复核与冷却限频的锁外 delta 压缩 + 乱序老版本全量插代 + 世代 O(1) 回收；解决 Gap 1（`concurrent_reload` p99）并保持 `#1581` `mutation_epoch` 不变量 |
| **S6c** | **延后（不排期）** | `Data.byName`/`byID` BTree（`:70-92`） | 仅在冷态 `Alloc B/tbl` 转为硬门禁且 S6b 未达 `<= 1.15x Go` 时启用（若 S6b 的 `BaseIndex` 扁平切片已达标则自然合入 S6b，不再单列） |

---

#### 10.3.1 S6a 设计（`rs-native-opt`，`#1584`）：`table_info_resident` 与 `pid2tid` 分块 GC

1. **精确剪枝规则（保留 `#195` 快照语义与 Go 跨组去重一致性）**：
   - **`table_info_resident`**：键序按 `(db_name_l, table_id)` 分组、组内按 `schema_version` 降序排列。对每个 `(db_name_l, table_id)` 组，在给定截止版本 `cut_ver` 下：
     - 严格大于 `cut_ver` 的版本一律原样保留；
     - 保留满足 `schema_version <= cut_ver` 的最新条目作为 `#195` 锚点（**即使该锚点是 `tomb` 也必须保留**），仅删除严格早于该锚点的旧条目（`Superseded`）。
     - **保留 tomb 锚点的必要性（`#1584` M1）**：Go `ListTablesWithSpecialAttribute`（`pkg/infoschema/infoschema_v2.go:1800-1811`）在整树倒序扫描中仅按 `lastTableID`（而非 `(db, tableID)`）去重；跨库 rename 往返（如 `dba.t → dbb.t → dba.t`，表 ID 不变）且两组相邻时，`(dbb, tid)` 的 tomb 会抑制 `(dba, tid)`。删除该 tomb 会导致输出依赖 GC 时机；保留单条 tomb 锚点即可保持与 Go 100% 行为一致，同时彻底消除每轮全量重载的线性增长（每张曾被删的表仅保留 1 条无 `TableInfo` 的轻量 tomb 锚点；若未来需按 `(db, tableID)` 去重修掉 Go 该怪癖，须单独走 9.3 裁定，不混入 S6a）。
   - **`pid2tid`**：按 `partition_id` 分组、组内按 `schema_version` 降序。因 `search_partition_item_by_partition_id` 严格按单个 `partition_id` 查找、无跨组去重，应用 `#195` 锚点 + 孤立 `tomb` 回收（先删所有 `Superseded`，写锁复核无更老条目后再删 `OrphanTomb`）。
2. **锁最小化分块执行与无竞态水位线**：
   - 沿用 S3 分块模式（`GC_CHUNK_SCAN = 4,096` 读锁分块 + `GC_DELETE_BATCH = 64` 写锁二次校验移除，`Arc<TableInfo>` 移至写锁外 `drop`）；
   - 通过 `*_write_gen`（写锁内递增并置 `*_gc_clean_ver = i64::MIN`）+ 完整无截断扫描后在读锁内校验 `*_write_gen` 一致才推进 `*_gc_clean_ver`，实现同截止版本后续 GC 轮次 0 锁 O(1) 跳过；`InfoCache::gc_old_version` 经 `gc_old_version_with_aux` 在 `by_name` 结束后继续排干辅助索引。
3. **语义等价验证**：
   - 多轮重载 + 混合 CREATE/ALTER/RENAME/DROP/重建差分测试 + 相邻组跨库 rename 往返探针（`dba.t → dbb.t → dba.t`）+ 相邻分区 `pid2tid` 孤立 tomb 回归 + 并发读压测。

---

#### 10.3.2 S6b 设计（`rs-native-opt`）：锁外 CoW `BaseIndex` + 分片 `DeltaIndex` + 锁外压缩 + 世代 O(1) 回收

##### 根因与 `#1581` 衔接说明
- **现网根因**：`reset_before_full_load_async` 与 `add_name_only_batch_async` 以 256 项为批在原 `RwLock<BTreeMap>` 上原地写入 700k tomb + 700k 新项，每次 700k 重载触发约 **~10,940 次写锁获取**，阻塞并发读者。
- **关于 `#1581`（PR-C）的 `mutation_epoch` 推算标注**：基线 `cba651a9`/`ff5d4c57` 早于 `#1581`，因此“现网分批重载在 `#1581` 下触发 ~10,940 次 `Data::mutation_epoch` 递增并反复打穿旧快照 `VersionHotCache` 热槽”属于**基于 `#1581` 实现的理论推算（projected）**；S6b 在 `#1581` 合入后落地时，验收测试须**直接实测** 700k 重载期间的实际 `mutation_epoch` 递增次数（断言切换前 `== 0`、原子切换瞬间 `== 1`）。

##### 核心数据结构（零 `unsafe`，含分片版本水位门控、compaction 写序号与冷却控制）

```rust
const DELTA_SHARDS: usize = 64;
/// 触发锁外 delta 压缩的“高于最新基线”条目阈值（可配置，默认 4,096）。
const DELTA_COMPACT_THRESHOLD: usize = 4_096;
/// 两次锁外 delta 压缩之间的最小冷却间隔（可配置，默认 30s，防持续 DDL 频繁重建 700k BaseIndex）。
const DELTA_COMPACT_MIN_INTERVAL: Duration = Duration::from_secs(30);
/// 单次触发窗口内因竞态中止后的最大重试次数（超限则退回下一冷却窗口）。
const DELTA_COMPACT_MAX_RETRIES: usize = 2;

/// 锁外一次性构建完成的不可变全量基线快照（对应一次 full load 或 compaction 的 `base_version`）。
/// 单表仅存单版本，无需 `VersionChain` 或 `BTreeMap` 节点指针，紧凑连续布局；每库内
/// `(Arc<str>, Arc<CompactTableItem>)` 共享单份 `table_name_l`，消除重载 `Arc<str>` 重复。
struct BaseIndex {
    base_version: i64,
    /// 按 `db_l` 有序；每库内按 `table_l` 有序的紧凑切片（无锁 O(log N) 二分，
    /// `SchemaSimpleTableInfos` 连续顺序扫描零锁）。
    by_name: Box<[(Arc<str>, Box<[(Arc<str>, Arc<CompactTableItem>)]>)]>,
    /// 平行扁平有序数组（8B `i64` 键紧密排列，零 B-tree 节点开销）。
    by_id_keys: Box<[i64]>,
    by_id_vals: Box<[Arc<CompactTableItem>]>,
    entry_count: usize,
}

/// 增量 `ApplyDiff` / `Data::add` / `remove` 写路径的 64 分片覆盖层。
/// 经 `Arc<DeltaIndex>` 被新旧 `IndexState` O(1) 共享。
/// 每分片维护 `shard_max_ver: AtomicI64`（空分片为 `i64::MIN`）：任何读者当
/// `shard_max_ver[s] < floor_ver` 时直接跳过分片读锁（0 锁读），因此 compaction 切换
/// 新 `BaseIndex` 后当前读者**立即**恢复 0 锁读，无需等待 GC 清理供旧快照使用的历史 delta。
struct DeltaIndex {
    /// 按 `hash(db_l) % 64` 分片；写路径在分片写锁内更新 `by_name_shard_max_ver[s]`。
    by_name_shards: [RwLock<BTreeMap<Arc<str>, BTreeMap<Arc<str>, VersionChain>>>; DELTA_SHARDS],
    by_name_shard_max_ver: [AtomicI64; DELTA_SHARDS],
    /// 按 `(table_id as u64) % 64` 分片；写路径在分片写锁内更新 `by_id_shard_max_ver[s]`。
    by_id_shards: [RwLock<BTreeMap<i64, VersionChain>>; DELTA_SHARDS],
    by_id_shard_max_ver: [AtomicI64; DELTA_SHARDS],
    /// 总 delta 条目数（供观测/GC）；以及“版本号 > gens[0].base_version”的待压缩计数
    /// （compaction 切换后重置为仅统计 > compact_ver 的条目，避免对已压缩条目重复触发）。
    entry_count: AtomicUsize,
    entries_above_latest_base: AtomicUsize,
    /// 在 `reload_write_mu` 下随每次外部 `delta` 写入递增；当存在活跃 compaction
    /// (`active_compact_ver = Some(cv)`) 且本次**外部写入**触及 `write_ver <= cv` 时同步
    /// 递增 `stale_write_seq`（`GCOldVersion` 清理不递增，见第 3 点证明），用于 compaction
    /// 切换前复核，防止迟到/乱序 diff 被新 base 遮盖。
    write_seq: AtomicU64,
    stale_write_seq: AtomicU64,
    /// 因竞态中止的 compaction 尝试次数（供监控/告警，暴露持续干扰）。
    compaction_aborts: AtomicU64,
}

/// 经 `ArcSwap` 发布的顶层索引视图；读者仅做一次无锁 `index.load()`。
struct IndexState {
    /// 仍被活跃快照需要的全量/压缩基线世代，严格按 `base_version` 降序（`gens[0]` 最新；稳态 1 份）。
    gens: Vec<Arc<BaseIndex>>,
    /// 共享增量覆盖层（O(1) 克隆 `Arc`，无需复制 delta 内容）。
    delta: Arc<DeltaIndex>,
}
```

在 `Data` 中以 **`index: ArcSwap<IndexState>`** + 写者串行锁 **`reload_write_mu: Mutex<()>`**（**仅**写路径持有，**读者永不触碰**；同时保护 `gens_insert_seq: u64`、`active_compact_ver: Option<i64>`、`writes_above_active_compact: usize`、`last_compact_attempt_at: Option<Instant>`、`full_reload_in_flight: bool`）+ 单飞标志 **`compacting: AtomicBool`** 取代原直接暴露的 `by_name` / `by_id`。

##### 关键操作语义、并发写串行、Compaction 竞态复核与乱序全量插代证明

1. **读路径（分片最大版本水位零锁门控 + `BaseIndex` 零锁回退）**：
   - 无锁读取 `let state = self.data.index.load();`，在 `state.gens`（按 `base_version` 降序）中线性定位满足 `g.base_version <= query_ver` 的最新世代 `gen_opt`（设 `floor_ver = gen_opt.map_or(i64::MIN, |g| g.base_version)`）。
   - **按名 / 按 ID 点查与 `shard_max_ver` 内存序契约**：
     - 写路径在**分片写锁内**先插入条目再以 `Ordering::Release` 抬高 `shard_max_ver[s]`；GC 仅在同时持有 `reload_write_mu` 与**分片写锁**下删完条目后向下重算 `shard_max_ver[s]`；读者以 `Ordering::Acquire` 读取 `max_v = shard_max_ver[s]`。
     - 门控条件严格保持 **`max_v == i64::MIN || max_v < floor_ver`**（不可改为 `<=`，因同版本 `ver == floor_ver` 写入仍须查分片）：满足时**跳过全部锁**，直接对 `gen_opt` 无锁二分查找（无论其他分片是否有未压缩 DDL，或本分片仅残留 `< floor_ver` 的旧快照历史 delta，当前读者均实现 **0 锁读**；compaction 切换瞬间除恰好含 `ver == compact_ver` 的分片外其余分片立刻恢复 0 锁读！）；
     - 否则：仅获取该单分片读锁（1/64 争用面），查找满足 `floor_ver <= item.schema_version <= query_ver` 的最新版本：命中非 tomb 返回之、命中 tomb 返回不存在（屏蔽 `gen_opt` 旧项）、未命中则释放分片读锁并落回 `gen_opt` 无锁二分。
   - **列表路径（`schema_simple_table_infos` / `iterate_all_table_items`）**：
     - 单库 `schema_simple_table_infos(db)` 仅检查 `db_l` 所属单分片的 `by_name_shard_max_ver[shard]`：若 `< floor_ver`（含 `i64::MIN`）则直接零锁顺序扫描 `gen_opt.by_name` 连续切片；否则在该单分片读锁下做切片与该库 `delta` 子树的线性归并（保留 `(o, l)` 全量 `CIStr` 去重怪癖与 `has_incompatible` 列表隐藏）。
     - 全库 `iterate_all_table_items` 仅对 `by_name_shard_max_ver[s] >= floor_ver` 的分片逐片短读锁归并；全部 `< floor_ver` 时全零锁顺序扫描。
2. **全量重载、`ApplyDiff` 串行化、切换后迟到写不变量与“老版本全量加载中间插代”**：
   - **阶段 1（100% 锁外构建，`0` 写锁、`0` `mutation_epoch` 递增，不持 `reload_write_mu`）**：
     - `Builder` 在本地缓冲构建不可变 `Arc<BaseIndex>`（`base_version = new_ver`），全程不阻塞并发读者，也不阻塞正在落入 `delta` 的增量 `ApplyDiff`。
   - **阶段 2（最终切换与 `ApplyDiff` 经 `reload_write_mu` 严格串行）**：
     - 所有写路径（`init_with_db_infos` 最终切换、`ApplyDiff` / `Data::add` / `Data::remove`、delta 压缩最终切换、`GCOldVersion` 世代切换）**均须获取 `reload_write_mu`**（持锁时间均为微秒级，且**读者永不触碰 `reload_write_mu`**）。
     - **切换后迟到写不变量（`write_ver <= gens[0].base_version`）**：
       - `stale_write_seq` 仅保护 compaction 窗口**期间**落入的迟到写；若一条 `write_ver <= gens[0].base_version` 的写入在 compaction 切换或全量重载**之后**才到达，它会落入 `delta` 中 `floor_ver` 之下，对 `V >= floor_ver` 的读者不可见（`shard_max_ver` 不会超过 `floor_ver` 且查找过滤 `>= floor_ver`）。
       - **安全不变量**：在 TiDB 单调演进的 schema 版本模型下，任何在最新基线 `gens[0]` 发布后才到达的 `write_ver <= gens[0].base_version` 增量写入，必然是**已经完整反映在 `gens[0]` 中的历史 diff 重放或同版本幂等覆写**，不会携带 `gens[0]` 缺失的新变更（同版本重载测试若需覆盖 `gens[0]` 本身，须经全量重载替换该代，而非增量写入）。
       - 实现上在 `Domain::try_load_schema_diffs` 中对 `diff.version <= latest_base_ver` 记录结构化 debug 日志（`get_snapshot_info_schema` / 重试路径与后台 compaction 并发时可合法触发，因此不采用会 panic 的 `debug_assert!`）。
     - **写路径 `ApplyDiff` 竞态证明**：
       - 若 `ApplyDiff(v_diff)` 先于切换完成：`v_diff < new_ver` 的效果已包含在全量快照 `new_base(new_ver)` 中，对 `V >= new_ver` 读者由 `floor_ver = new_ver` 屏蔽旧 delta，对 `V < new_ver` 旧快照读者仍经旧世代 + `delta` 可见；`v_diff > new_ver` 写入共享 `Arc<DeltaIndex>`，对新读者立即可见。
       - 若 `ApplyDiff(v_diff)` 在切换后获得 `reload_write_mu`：`v_diff > new_ver` 直接写入共享 `Arc<DeltaIndex>` 并抬高分片 `shard_max_ver`，立即可见；`v_diff <= new_ver` 受上述“切换后迟到写不变量”约束。
       - 同版本重载（`new_ver == existing G_k.base_version`）：替换 `gens` 中同版本世代，并清除 `delta` 中 `schema_version == new_ver` 的同版本条目以兼容同版本重载单测。
     - **老版本全量加载（`new_ver < gens[0].base_version`）的中间/尾部插代语义**：
       - 注：生产路径中 `Domain::get_snapshot_info_schema` 缓存未命中时与 Go 一致加载进独立的临时 `new_data()`，不写入共享 `Data`；因此共享 `Data` 上的老版本中间/尾部插代仅由直接调用 `Data` / `Builder::init_with_db_infos` 的调用方与单测触发，仍按下列规则严格保证正确性。
       - 将 `new_base(new_ver)` 按 `base_version` **严格降序**插入 `gens` 对应位置（例如 `[G_200, G_100]` 插入 `G_150` → `[G_200, G_150, G_100]`，或尾部插入 `G_50` → `[G_200, G_100, G_50]`），并递增 `gens_insert_seq`。
       - **可见性证明**：
         - `query_ver >= 200` 仍命中 `G_200`（`floor_ver = 200`），完全不受 `G_150` 影响；
         - `150 <= query_ver < 200` 命中新插入的 `G_150`（`floor_ver = 150`）：因 `G_150` 是 `v = 150` 的完整权威快照，用 `floor_ver = 150` 屏蔽 `delta` 中 `< 150` 的条目并叠加 `delta` 中 `[150, query_ver]` 的条目（如 `v = 160`）与原单树语义逐项等价；
         - `100 <= query_ver < 150` 仍命中 `G_100`（`floor_ver = 100`），叠加 `delta` 中 `[100, query_ver]`；若 `query_ver < gens.last().base_version` 则 `gen_opt = None`、`floor_ver = i64::MIN`，全量查 `delta`。
       - **`#195` GC 锚点交互**：见第 4 点（对任意有序 `gens` 列表统一按 `base_version <= cut_ver` 找最新 `anchor_idx` 截断，无需特殊分支）。
       - **与 Compaction 交互**：插入或替换任何世代均在 `reload_write_mu` 下递增 `gens_insert_seq`；正在锁外执行的 compaction 在切换复核阶段检测到 `gens_insert_seq` 变化即安全中止并重试。
     - 切换执行 **1 次** `self.index.store(Arc::new(new_state))` 与 **1 次** `self.bump_mutation_epoch()`（维持 `#1581` Rule A，重载期间切换前 `0` 次、切换瞬间 `1` 次），并重算 `entries_above_latest_base`（若 `new_ver > prev_gens0`）。
3. **锁外 Delta 压缩（含写序号竞态复核 + 任意尝试冷却 + Drop Guard + 无 GC 活锁证明）**：
   - 因生产集群极少触发全量重载，而 `GCOldVersion` 不删除被 DDL 表的最新版本，需通过锁外压缩有界化 `delta` 并恢复零锁读；同时因单次压缩重建 700k `BaseIndex`（瞬态两代共存约 `~170–210 MiB`），必须防频繁重建风暴、防 GC 活锁与防迟到 diff 遮盖。
   - **触发与限频条件（须同时满足）**：
     1. `delta.entries_above_latest_base.load(Ordering::Relaxed) >= DELTA_COMPACT_THRESHOLD`（默认 `4,096`，可配置）；
     2. 距上次**任意压缩尝试结束**时间 `last_compact_attempt_at` `>= DELTA_COMPACT_MIN_INTERVAL`（默认 `30 s`，测试/压测可配置；无论上次成功还是重试用尽中止均更新 `last_compact_attempt_at`，防止连续 DDL 触发重建风暴）；
     3. 单飞 `compacting.compare_exchange(false, true, ...)` 成功，当前无全量重载在进行（`!full_reload_in_flight`），且当前存活世代数 **`gens.len() < MAX_LIVE_GENERATIONS`（硬上限 `2`）**——若长事务或旧快照压住 GC 水位导致已存在 2 代 `BaseIndex`，则直接跳过本次压缩（`SkippedGenerationCap`），继续由分片 `DeltaIndex` 服务，绝不无限堆叠 700k `BaseIndex` 副本。
   - **退出保护与中止语义（RAII Drop Guard）**：
     - 压缩入口立刻构造 `CompactionGuard`，保证**所有退出路径**（成功切换、重试用尽中止、`compact_ver <= start_base_ver` 早退、锁外构建 panic 或任务取消）在离开作用域时必然清空 `active_compact_ver = None`（在 `reload_write_mu` 下）、更新 `last_compact_attempt_at = Some(Instant::now())` 并重置 `compacting.store(false, Ordering::Release)`；丢弃的 `new_base` 始终在释放 `reload_write_mu` 之后 `drop`。
     - **中止正确性与可观测性**：放弃本轮压缩时 `gens` 与 `delta` 均原封不动，读路径继续通过分片 overlay 正确服务（零读错，仅推迟恢复 0 锁快路径）；每次中止递增 `delta.compaction_aborts` 并在重试用尽时输出 `log_warn!` 告警。
     - **已接受的大小写 rename 列表差异**：新 `BaseIndex(compact_ver)` 仅保留 `compact_ver` 时刻的存活表（不保留已被大小写 rename 覆盖的旧拼写幽灵项），与 `reset_before_full_load` 行为一致；因此压缩后 `V >= compact_ver` 的列表不再携带 Go B-tree 的旧拼写幽灵项（作为 `rs-native-opt` 已接受差异）。
   - **三阶段竞态安全协议（免 GC 活锁 + 防迟到 `<= compact_ver` diff 遮盖）**：
     1. **短锁登记（`reload_write_mu` `< 1 us`）**：读取当前 `base = Arc::clone(&gens[0])`（`start_base_ver = base.base_version`）、当前 `delta` 中最大版本号 `compact_ver`（若 `compact_ver <= start_base_ver` 则早退）；记录 `start_stale_seq = delta.stale_write_seq` 与 `start_gens_insert_seq = gens_insert_seq`，设置 `active_compact_ver = Some(compact_ver)` 与 `writes_above_active_compact = 0` 后释放 `reload_write_mu`。
        - **`stale_write_seq` 规则与免 GC 活锁证明**：
          - 仅当外部写路径（`ApplyDiff` / `Data::add` / `remove`）写入 **`write_ver <= active_compact_ver`** 时递增 `delta.stale_write_seq`；正常向前 `ApplyDiff(v > compact_ver)` **不**递增 `stale_write_seq`，仅递增 `writes_above_active_compact`。
          - **`GCOldVersion(cut_ver)` 明确不递增 `stale_write_seq`（且仅截断比 `gens[0]` 更旧的尾部世代时不递增 `gens_insert_seq`），但当 `active_compact_ver = Some(cv)` 时，将本次 GC 的截断水位钳制为 `effective_cut = min(cut_ver, cv)`**。**正确性证明**：
            - 若不钳制且 `cut_ver > cv`，`drop x(id=5)@v<=cv` 后若在压缩扫描期间新建 `x(id=6)@v'>cv` 并触发 `GC(cut>=v')`，`by_name` 清理 `x@v` 的墓碑会导致 `build_compacted_base`（由 `by_name` 派生 `by_id`）把旧基线的 `(5, x)` 带入新基线 `by_id`，使已删表 `id=5` 按 ID 复活；
            - 将 GC 截断水位钳制为 `effective_cut = min(cut_ver, cv)` 后，任何 `<= cv` 的最新 `#195` 锚点（含墓碑）在压缩扫描期间均不会被 `> cv` 的条目清掉，从而保持 `build_compacted_base` 在 `[start_base_ver, cv]` 上的输入完全稳定，同时 `GCOldVersion` 仍无需中止 compaction，彻底消除 GC 活锁与 `by_id` 复活；
            - 此外 `by_name → by_id` 的 GC 清理传播仅在 `by_id` 槽位指向**同一 `Arc<CompactTableItem>`（`Arc::ptr_eq`）** 时才删除，防止 rename `x→y`（同 `(tid, ver)` 共享 `by_id` 槽）的 `x` 墓碑误删 `by_id` 中存活的 `y` 或误驱逐 `y` 的 SIEVE 缓存项。
     2. **锁外归并构建（不持 `reload_write_mu`）**：逐分片短读锁读取 `delta` 中满足 `start_base_ver <= item.schema_version <= compact_ver` 的最新有效条目（显式过滤掉 `> compact_ver` 的并发新 DDL），与 `base` 线性归并构建新 `Arc<BaseIndex>`（`base_version = compact_ver`，跳过 tomb）。
     3. **短锁复核与原子切换（`reload_write_mu` `< 10 us`）**：在 `reload_write_mu` 下**复核**：
        - 若 `delta.stale_write_seq != start_stale_seq || gens_insert_seq != start_gens_insert_seq`：递增 `delta.compaction_aborts`，在**释放 `reload_write_mu` 后** `drop(new_base)`；若重试次数 `< DELTA_COMPACT_MAX_RETRIES`（默认 `2`）则进入下一次尝试，否则记录 `log_warn!` 并退出（由 `CompactionGuard` 写入 `last_compact_attempt_at` 进入 `DELTA_COMPACT_MIN_INTERVAL` 冷却，清 `active_compact_ver = None` 与 `compacting = false`）；
        - 若复核通过：不存在任何在步骤 1 之后落入的外部 `<= compact_ver` 写入或 `gens` 插入/替换，且所有并发向前 DDL 均满足 `v > compact_ver` 并完整留在共享 `Arc<DeltaIndex>` 中。此时取最新 `state.gens`（即使并发 GC 期间已裁掉比 `gens[0]` 更旧的尾部世代也安全）并在头部插入 `new_base(compact_ver)`（保留旧 `gens[0]` 供仍活跃的 `V < compact_ver` 读者，**不**直接删 `delta` 中 `[start_base_ver, compact_ver]` 条目），递增 `gens_insert_seq`，将 `entries_above_latest_base` 在 O(1) 置为 `writes_above_active_compact`，执行 **1 次** `self.index.store(Arc::new(new_state))` 与 **1 次** `self.bump_mutation_epoch()`，退出时由 `CompactionGuard` 记录 `last_compact_attempt_at` 并清状态。
        - **即刻零锁收益**：切换瞬间，当前读者（`V >= compact_ver`, `floor_ver = compact_ver`）遇到所有 `shard_max_ver < compact_ver` 的分片立即跳过读锁；待后续 `GCOldVersion(cut_ver >= compact_ver)` 淘汰旧世代后，历史 delta 被整体清扫并重置 `shard_max_ver = i64::MIN`。
4. **`GCOldVersion(cut_ver)` 世代 O(1) 回收（兼容中间插代与免 compaction 活锁）**：
   - 在 `reload_write_mu` 下在降序 `gens` 中找第一个满足 `gens[i].base_version <= cut_ver` 的索引 `anchor_idx`：
     - **找到 `anchor_idx`（设 `anchor_base_ver = gens[anchor_idx].base_version`）**：保留 `gens[0..=anchor_idx]`，将 `gens[anchor_idx + 1..]` 移出并发布新 `IndexState`（**仅截断尾部旧世代，不递增 `gens_insert_seq`**），被移出的旧 `Arc<BaseIndex>` 移至**所有锁外** `drop`（单次释放 700k–2.1M 条目，从 `1–3.7 s` 压降至亚毫秒级）；在 `delta` 各分片中删除所有 `schema_version < anchor_base_ver` 的条目，并对 `[anchor_base_ver, cut_ver]` 内条目按 `#195` 每键锚点规则清理（若分片变空或最大版本下降，在分片写锁内向下重算 `shard_max_ver`；**不递增 `stale_write_seq`**，见第 3 点证明）。
     - **未找到（`cut_ver < gens.last().base_version`，或 `gens` 为空）**：`gens` 不变，`delta` 仅按标准 `#195` 每键 `<= cut_ver` 锚点规则清理。
   - 同步执行 S6a 的 `table_info_resident`/`pid2tid` 回收与 SIEVE 过期版本驱逐；返回 `(total_removed, remaining_entries)` 与现有 `InfoCache::gc_old_version` 排水循环 100% 兼容。

---

### 10.4 S6a / S6b 分阶段测试与 `#560` 收口验收矩阵

| 维度 | 验证内容 | 所属切片 | 目标门槛 |
|---|---|---|---|
| **S6a 正确性与差分测试** | `govec_infoschema` 全量（220 场景 + 种子 1–8）；多轮重载 + 混合 DDL + DROP + 重建差分单测 + 相邻组跨库 rename 往返探针（`dba.t → dbb.t → dba.t`）+ `pid2tid` 孤立 tomb 并发与回归测试 | **S6a（`#1584`）** | 100% PASS，零退化（已达成：82 lib + 12 集成全绿） |
| **S6a 700k 4 轮周期曲线** | `--scales 700000 --cache-mb 512 --ddl-ops 10000 --mode ddl-mem-curve` + `concurrent_gc` 回归核查 | **S6a（`#1584`）** | `15_cycle_4_gc_drain` vs `11_cycle_2_gc_drain` `Alloc` 斜率 **`<= +2%`**；`Resident` / `pid2tid` 排水后平稳不涨；`concurrent_gc` p99 不退化（已达成：斜率 **`+0.06%`**，`Resident` 恒定 `11,975`，`pid2tid` 恒定 `13,950`；绝对上界后置至 S6b 后收口验收） |
| **S6b 语义等价全回归** | `govec_infoschema` 全量 + `tidb-infoschema`/`domain`/`planner`/`session` 单测：覆盖同版本重载、**老版本全量加载中间/尾部插代（可见性 + `#195` GC 锚点 + 与 compaction 交互）**、`ApplyDiff` 覆盖 `BaseIndex`（CREATE/ALTER/RENAME/DROP/大小写 rename `(o, l)` 去重）、`AS OF` 跨多代 `BaseIndex` 隔离、`#195` 锚点保留、**compaction 完成后重放 `<= compact_ver` 历史 diff 验证 `V >= compact_ver` 读不变（S3 不变量）**、`CachedTableImpl` 旧世代 GC 即时释放 | **S6b** | 100% PASS，零退化 |
| **S6b 并发线性化与 `#1581` 热槽实测** | 多线程并发全量重载 + `ApplyDiff` + delta 压缩 + `GCOldVersion` + 固定快照读者压测；**必含专项竞态用例**：(1) compaction 锁外扫描期间注入迟到/乱序 `<= compact_ver` 外部 diff，验证 `stale_write_seq` 触发中止重试、绝不遮盖该 diff，且重试用尽后 `last_compact_attempt_at` 触发冷却、`CompactionGuard` 清零状态并递增 `compaction_aborts`；(2) compaction 期间**同时持续注入向前 `> compact_ver` DDL 与并发 `GCOldVersion` 排水**，验证不活锁、单次收敛且新 DDL 全程可见（S2）；(3) compaction 期间并发老版本全量插代，验证 `gens_insert_seq` 触发安全中止重试 | **S6b** | 实测全量重载期间切换前 `mutation_epoch` 递增 **`== 0`**、原子切换瞬间 **`== 1`**；读写 100% 线性化，连续 5/5 轮 PASS |
| **S6b 700k `concurrent_reload`（Gap 1）** | `--scales 700000 --cache-mb 512 --mode all` | **S6b** | `concurrent_reload` 4 读者 `p99 <= Go`（预期 `< 15 us` vs Go `115 us`），`p99.9 <= Go`，`QPS >= Go` |
| **S6b 700k 非空 Delta 与 Compaction 峰值门禁（S4 + 限频）** | (1) 10k 混合 DDL 后（`delta` 非空、压缩前）与压缩后分别实测 `concurrent_steady_read`（4 & 8 读者）与 `concurrent_ddl`（4 读者）；(2) 持续 DDL 触发 delta compaction（含 `DELTA_COMPACT_MIN_INTERVAL` 冷却限频验证）+ GC 排水，测量**包含 compaction 两代共存窗口的峰值 `VmHWM`** | **S6b** | 非空 `delta` 下 QPS / `p99` / `p99.9` 持续显著优于 Go（相对空 delta 退化 `< 15%`），压缩后恢复空 delta 基线；**含 compaction 峰值 `VmHWM <= 0.60x Go`**；冷却期内（含中止后）不重复触发全量重建 |
| **S6b 700k `evict-churn` & 4 轮 `ddl-mem-curve`（含绝对上界收口）** | `--mode evict-churn`（`64 / 128 MiB`）+ `--mode ddl-mem-curve`（`512 MiB`, 4 周期，含 compaction） | **S6b** | `evict-churn` 全面领先 Go；`ddl-mem-curve` 满足 §10.2 **全部 4 项硬门禁**（含排水后绝对上界：`InfoSchemaV2 Alloc` 扣 `store.overlay` `<= 00_cold_load Alloc + resident_cache_delta_bytes + 10%`），单轮世代 GC 排水 `< 100 ms`，冷加载 `Alloc B/tbl` 力争达成 `<= 1.15x Go` 进阶目标（若在 `(1.15x, 1.30x]` 且 `VmRSS <= 0.75x Go` & `VmHWM <= 0.60x Go` 则依 §10.2 豁免，S6c 保持延后） |
| **正式终验与关 Issue** | S6a → S6b 依次合入后，在安静专用裸机/云主机复跑 Go `v8.5.8` vs `tidb-rs` 全套 700k 对决（§4.4），结果回填本节并关闭 **`#560`** | 收口 | 全项达成 §4.3 与 §10.2 硬门禁 |
