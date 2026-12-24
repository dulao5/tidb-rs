# D14.0 执行统计数据结构：spec

状态：已完成（收尾见 §3.4、§4 第 1、2 条，issue #1555）。

收敛检查：D14.0 matched 112/112（0 个缺文件、0 个缺函数、0 个本块的桩）。`tracing/util.go` 的 6 个函数改归 `X`（§4 第 1 条），`MergeTiFlashRUConsumption` 改归 `DEF.MPP`（§4 第 2 条），不再计入本块。govec `execdetails` 领域见 plan.md。

## 1. 范围

tracker 中 D14.0 原有 119 个函数，4 个 Go 文件；收尾时 7 个改归其他块（§4 第 1、2 条），剩 112 个：

| Go 文件 | 函数数 | Rust | 内容 |
|---|--:|---|---|
| `pkg/util/execdetails/execdetails.go` | 85 | `tidb-execdetails::execdetails` | `ExecDetails` 的 `String` / `ToZapFields`（慢日志），`SyncExecDetails` 与 P90 汇总（语句摘要），`Percentile`，`RuntimeStatsColl` 与各种 `RuntimeStats`（`EXPLAIN ANALYZE`），TiFlash 扫描与等待统计，`FormatDuration` |
| `pkg/util/tracing/opt_trace.go` | 21 | `tidb-execdetails::tracing::opt_trace` | 优化器 trace 的结构与 JSON |
| `pkg/util/tracing/util.go` | 11（移植 5，改归 `X` 6） | `tidb-execdetails::tracing::util`、`tidb-kv::context` | region 与 trace info 的载体（§3.4） |
| `pkg/store/driver/tikv_driver.go` | 2（`injectTraceClient` 的两个方法） | `tidb-store::driver::tikv` | 给发往 TiKV 的请求加上 `SourceStmt`（§3.4，L3，ADR 0008） |

依赖的外部代码，按 L1 一并移植（`// go-dep:` 标注）：

| 依赖 | Rust | 内容 |
|---|---|---|
| client-go `util/execdetails.go`、`util/misc.go`（`v2.0.8-0.20260803075849-c3b50791b9fb`） | `tidb-execdetails::clientgo` | `CommitDetails`、`LockKeysDetails`、`ScanDetail`、`TimeDetail`、`WriteDetail`、`TiKVExecDetails`、`ReqDetailInfo`、`RUDetails` 的 `String` / `Merge` / `Clone`，`FormatBytes`、`BytesToString` |
| `github.com/influxdata/tdigest@v0.0.1` | `tidb-execdetails::tdigest` | `Percentile` 超过 1000 个值后改用的 t-digest |
| Go 1.25.12 `math`：`Sin`、`Asin`（及 `trigReduce`、`satan`、`xatan`）、`Min`、`Max` | `tidb-base::gostd::math` | t-digest 的 scale 函数。Rust 的 libm 末位不同；Go 的 `Min`/`Max` 对 NaN 返回 NaN |

crate `tidb-execdetails`：N0 rank 4（`layers.toml` 去掉 `planned`），依赖 `tidb-base` 和 `tipb`（`ExecutorExecutionSummary`）。

## 2. 依赖

- `tidb-base`：`gostd::time`（`Duration.String`）、`gostd::strconv`、`gostd::sort`（Go 的 pdqsort）、`gostd::conv`（M-F2I）、`gostd::json`、`kv::StoreType`。
- `tipb`：`ExecutorExecutionSummary`、`TiFlashScanContext`、`TiFlashWaitSummary`。Go 的 tipb（`f9f651ef5fbc`）中向量索引字段叫 `total_vector_idx_*`，Rust 的 tipb 叫 `vector_idx_*`，字段号相同（100–108）。

## 3. 设计

### 3.1 浮点

- **M-FMA**：tracker `scripts/go_fma_sites.py` 扫描 `pkg/util/execdetails`、`pkg/util/tracing`：所有目标都没有融合的位置。依赖代码不在登记表的扫描范围内，融合位置读自 go1.25.12 linux/arm64 二进制的 `go tool objdump`（每条 `FMADDD` / `FMSUBD` / `FNMSUBD` 对应到表达式），amd64（GOAMD64=v1）不融合：
  - tdigest：`tdigest.go:154、173、181、182、186、187、260`。gc 把 `x/2.0` 写成 `x*0.5`、`2.0*x` 写成 `x+x`（都精确），并在每个融合表达式里重新计算 `index = q*processedWeight`，所以 Rust 的融合式按指令实际的操作数写出。
  - `math`：`sin.go:227、236、238`，`asin.go:40`，`atan.go:69、70`。
  - 其中 `tdigest.go:154、186、187` 的乘法是 `w*0.5`（精确），融合与否结果相同，反证测不出来；其余位置在两个目标上确实给出不同的结果：两个目标的向量有 152 条不同（tracker `targetDiffs`），也就是说 Go TiDB 在 amd64 与 arm64 上，超过 1000 个 cop task 时 `EXPLAIN ANALYZE`、慢日志和语句摘要中的 P80/P90/P95 末位不同。在 amd64 和 arm64 混合的集群中，同一个 digest 的 statement summary 会因为语句在哪个实例上执行而在最后几位不同。这和 M-F2I、M-FMA 属于同一类平台差异，不单独开 upstream-pitfall（Lucky 评审 #78）。
- **M-F2I**：`time.Duration(f)`、`uint64(x*(4/Pi))` 等用 `gostd::conv`。

### 3.2 同步与所有权

- `SyncExecDetails`、`RuntimeStatsColl` 内部是 `Mutex`（M-SYNC）。`RootRuntimeStats` 在 Go 中只在集合的锁下修改、不加锁读取，Rust 中有自己的锁。`CopRuntimeStats` 以 `Arc<Mutex<..>>` 交出：它的 `String` 会就地排序 / 处理百分位数（Go 通过结构体副本共享的切片和 t-digest 指针做到同样的事）。
- client-go 类型中的 `Mu struct { sync.Mutex; ... }` 是普通字段：共享的持有者加锁（M-SYNC）。
- `RuntimeStats` 接口是 trait；`Merge` 中 Go 的类型断言是 `as_any().downcast_ref`。
- `[]zap.Field` 是 `Vec<LogField>`。

### 3.3 优化器 trace

- `LogicalOptimizeTracer.curRuleTracer` 指向的步骤可能被 `removeUselessStep` 从 `Steps` 中删掉，Go 之后仍向这个（看不见的）对象追加。Rust 把步骤放在 arena 中，`Steps` 和 `curRuleTracer` 都是下标，行为与 Go 相同。
- JSON：结构体的 tag（字段顺序、`json:"-"`、map 按 key 排序，int key 按字符串排序、HTML 转义、nil 为 `null`、NaN/±Inf 报 `UnsupportedValueError`）写成 `marshal_json`。
- `map[string]any` 的 cost 参数是 `CostParam`（planner 记录 float64、int、string、bool）。

### 3.4 tracing 载体（`tracing/util.go`、`injectTraceClient`）

Go 把 span 和 trace info 放在 `context.Context` 里。按映射规则 M-GOCTX，Rust 把它们放在显式的字段里：span 是 `Option<SpanHandle>`（`ExecCtx.trace_span`、`tidb_kv::Context::trace_span`、会话的 `trace_span`），trace info 是 `tidb_kv::Context` 的 `Option<TraceInfo>`。`None` 对应 Go 中没有 span（或 noop span）、没有 trace info。span 只在 `TRACE` 语句中存在（D14.3 的 `SpanRecorder`），其他语句一路都是 `None`，不分配。

| Go | Rust | 等级 | 说明 |
|---|---|---|---|
| `StartRegion`（util.go:92） | `tracing::util::start_region` | L2 | 有父 span 时开一个子 span（Go 的 `span.Tracer().StartSpan(regionType, ChildOf(...))`），否则返回不做事的 `RegionGuard`（Go 的 `Span` 为 nil）。Go 同时开一个 `runtime/trace` 的 region：这是 Go 运行时执行追踪器的标记，Rust 没有对应物，按永远关闭处理（与 D14.2 spec §5.7 对 `trace.IsEnabled()` 的处理相同），所以是 L2 |
| `StartRegionEx`（util.go:109） | `tracing::util::start_region_ex` | L1 [M-GOCTX] | Go 返回派生的 context，Rust 返回派生 context 携带的 span：`Some` 表示 region 开了 span（Go 的 `ContextWithSpan(ctx, r.Span)`），`None` 表示调用方沿用原来的 context |
| `Region.End`（util.go:124） | `Drop for RegionGuard` | L2 | Go 的 `defer r.End()` 是 drop guard（M-DEFER），提前返回、出错、future 被取消时都会结束 span；只结束 span，没有 `runtime/trace` region |
| `TraceInfoFromContext`（util.go:132） | `tidb_kv::Context::trace_info` | L1 [M-GOCTX] | |
| `ContextWithTraceInfo`（util.go:141） | `tidb_kv::Context::with_trace_info` | L1 [M-GOCTX] | 与 Go 一样，传入 nil（`None`）时原样返回，不清除父 context 已有的 trace info |
| `injectTraceClient.SendRequest` / `SendRequestAsync`（tikv_driver.go:421、435） | `driver::tikv::source_stmt_from_ctx` | L3（ADR 0008） | Go 包装 client-go 的 RPC client，发送前把 `TraceInfoFromContext(ctx)` 写进 `req.Context.SourceStmt.{ConnectionId, SessionAlias}`；`SendRequestAsync` 是异步 batch get（`performance.enable-async-batch-get`）的发送路径。client-rust 只有一条异步发送路径：tidb-rs 从 context 取出 trace info，client-rust 的 `set_source_stmt` 写进 snapshot 发出的每个请求（get、batch get、scan，以及经 `CopSender` 的 TiKV coprocessor）；绕过 client-rust、直接发往 TiDB 的 coprocessor 请求在 `copr::client_rust::apply_source_stmt_to_cop_req` 中做同样的事 |

`StartRegionEx` 的调用方：`SctxTraceSpanGuard::enter`（span 放在会话上的四处：`executor.Compile`、`ExecStmt.PointGet`、`executor.handleNoDelayExecutor`、`executor.EvalSubQuery`，即 Go 的 compiler.go:46、adapter.go:341、adapter.go:1034、select.go:609）、`ActiveTraceSpanGuard::enter`（span 放在会话上的 `session.doCommitWithRetry`、`session.CommitTxn`、`session.ExecuteStmt`、`session.runStmt`，即 Go 的 session.go:800、928、2020、2303）、`TableReaderExecutor.Open`（table_reader.go:230）、`UnionScanExec.Open`（union_scan.go:76）、`distsql.Select`（distsql.go:59）、`tikvTxn.BatchGet`（txn_driver.go:188）。维护者已定：`Executor.Next` 的包装（executor.go:452）仍把 region 写在函数内，因为 Go 每次 `Next` 都拼接 `reflect.TypeOf(e).String()+".Next"`，Rust 只在有 span 时才拼接名字，避免每次 `Next` 分配一个字符串；span 的行为与 `start_region_ex` 相同。

## 4. 偏离与豁免

1. **`tracing/util.go` 的 6 个函数改归 `X`（不移植）**，其余 5 个见 §3.4。依据（Go v8.5.8 的调用处）：
   - `CallbackRecorder.RecordSpan`（util.go:37）、`NewRecordedTrace`（util.go:43）：只有 `pkg/util/tracing/util_test.go` 调用。`TRACE` 语句不用它们：`pkg/executor/trace.go:216-219` 直接用 `basictracer.NewInMemoryRecorder()` 和 `tracer.StartSpan("trace")`，对应 D14.3 的 `SpanRecorder`。
   - `SpanFromContext`（util.go:57）、`ChildSpanFromContxt`（util.go:66）：只有 util_test.go 调用；生产代码直接调用 `opentracing.SpanFromContext`（如 `pkg/util/logutil/log.go:384`、`pkg/executor/select.go:550`），Rust 中是 `trace_span()`。
   - `noopSpan`（util.go:52）：只被上面两个函数调用。
   - `StartRegionWithNewRootSpan`（util.go:78）：唯一的调用处是 `pkg/server/conn.go:1328`，只在配置 `opentracing.enable = true`（默认 false）时执行，用全局 tracer（jaeger）为每个命令开一个根 span `server.dispatch`。D00.2 spec §3（第三方运行时：tracing）已定 tracing（jaeger）不移植，Rust 的 `clientConn.dispatch` 没有这一段（`crates/server/src/conn.rs`，`L2 (omits pprof/TopSQL/OpenTracing)`）。已知差异：`opentracing.enable = true` 时 Go 把 span 发给 jaeger，tidb-rs 不发。
2. **`MergeTiFlashRUConsumption` 改归 `DEF.MPP`**（以及 client-go `RUDetails.Update`）：TiFlash 的 RU 消耗，要解码 kvproto `resource_manager.Consumption`，而 Rust 的 kvproto crate 依赖 grpcio。Go v8.5.8 的两个调用处都只处理 TiFlash：`pkg/distsql/select_result.go:660`（条件 `r.storeType == kv.TiFlash`）和 `pkg/executor/internal/mpp/local_mpp_coordinator.go:633`（MPP）。随 MPP / TiFlash 客户端一起做。
3. **按值保存，不保存调用方的指针**（L2）：`SyncExecDetails.MergeExecDetails` / `MergeLockKeysExecDetails` / `MergeSharedLockKeysExecDetails`、`RuntimeStatsWithCommit.MergeCommitDetails` 第一次收到的 detail，Go 保存调用方的指针，之后的 `Merge` 写回调用方的对象；`RuntimeStatsColl.RegisterStats` 同样保存并在之后合并进调用方注册的 stats。Rust 保存副本 / 取走所有权，之后的合并不影响调用方。TiDB 的调用方在传入之后不再读这些对象。但有一处例外（Lucky 评审 #78）：Go 第一次 `MergeExecDetails(nil, commitDetail)` 保存的是 client-go 提交器自己的 `*CommitDetails`（txn.go:822）。async commit 时，client-go 在后台 goroutine 中提交 secondary（2pc.go:2001），`CommitTxn` 返回后还会继续写这个对象，所以 Go 之后的慢日志、statement summary 可能包含一部分 secondary 提交的时间，多少取决于时机。tidb-rs 不和 client-rust 共享对象，记录的是合并时的快照；Go 的结果本身不确定，所以接受这一偏离。
4. **`Percentile` 的 `Clone` 是深拷贝**：Go 的结构体复制共享 `values` 的底层数组和 t-digest 指针（例如 `basicCopRuntimeStats.Clone`），之后在副本上 `Merge` 会改动原对象的 t-digest。Rust 不共享。govec 的 `bcop` 记录因此放在每条记录的最后（之后不再读集合）。`basicCopRuntimeStats` 的 `String` 只读 `sumVal`，不受影响。
5. **`*util.CommitDetails` 等的 `nil`**：`Option`；Go 解引用 nil 的地方（`MergeLockKeysExecDetails(nil)` 合并进已有 detail、`RURuntimeStats` 的 nil `RUDetails`、`mergeExecSummary` 缺必填字段、无当前规则时 `AppendRuleTracerStepToCurrent`、nil map 的 `AppendCandidate`）Rust 同样 panic，govec 记录这些 panic。
6. **依赖中的上游问题照搬**：tdigest `AddCentroidList` 内层循环结束后外层 `i++` 会跳过一个 centroid（`room == 0` 时跳过当前的）；`ExecDetails.ToZapFields` 的 `Slowest_prewrite_rpc_detail` 少一个 `{`。
7. **tidb-base 的修正**：`gostd::strconv::parse_float("NaN")` 原来返回 Rust 的 `f64::NAN`，改为 Go 的 `math.NaN()`（payload 1），带符号的 `"+NaN"` 是语法错误（与 Go 的 `special` 相同）。govec 的 `gomath` 记录发现了这个差异。
