# Go 参照树与本地构建目录

状态：2026-11-21 起生效（#265）。依据 [宪章](../../CONSTITUTION.md) 第一条：行为以 Go TiDB v8.5.8 为准，所以读到的 Go 代码必须确实是 v8.5.8。

## 1. Go 参照树

**规则**：移植、评审、脚本读的 Go 源码，一律来自 `tidb-reference.lock` 固定的版本，通过 `scripts/tidb-reference.sh` 取得。不要读 master 或别的分支的本地克隆（本机 `~/src/pingcap/tidb-all-source-code/tidb` 停在 master，和 v8.5.8 不同）。

`tidb-reference.lock` 记录四项：仓库、tag（`v8.5.8`）、完整 commit（`8b857efa20363d50a8fa2ea7dd9809a85a61b115`）、源码包的 sha256。源码包是 GitHub 按 tag 生成的 tar.gz；包头里带有 commit（`git get-tar-commit-id` 可读出），脚本两项都核对。2026-11-21 核对过：解开的树与完整克隆中 `v8.5.8` 的内容逐文件相同，两次下载的 sha256 相同。

用法：

| 命令 | 作用 |
|---|---|
| `scripts/tidb-reference.sh` | 没有就下载、校验、解开，打印树的路径（已经有且未过期时不联网） |
| `scripts/tidb-reference.sh --check` | 只检查，从不下载：树缺失或与 lock 不符时退出码 1 |
| `TIDB_REFERENCE_CACHE=<目录>` | 源码包和默认树的位置，默认 `~/.cache/tidb-rs`（树在 `<目录>/tidb-v8.5.8`，约 130 MB） |
| `TIDB_REFERENCE_DIR=<目录>` | 改用这个树。可以是已有的 git 克隆：HEAD 必须是固定的 commit，已跟踪文件不能有改动，也不能有未跟踪的文件（被 `.gitignore` 忽略的 `.go` 文件也算；其他被忽略的文件是构建产物，不算）；脚本只检查，不会覆盖它 |

解开的树里有一个 `.tidb-reference-stamp`，记录它来自哪个 lock；lock 改了，旧树就是"过期"，`--check` 报错，不带参数运行会重新解开。解开时先放在临时目录 `<树>.tmp.<进程号>`，完成后再改名；中途被打断（Ctrl-C、出错退出）时，脚本先恢复写权限再删掉临时目录，不会留下删不掉的只读目录。

解开的树是**只读的**（`chmod -R a-w`），不能随手往这棵共享的树里写文件。只读用来防止误写（工具生成的测试文件、不小心的编辑），不防有意的修改：有人先 `chmod u+w` 再改，只读挡不住，只能靠 `--check` 在下次检查时发现权限变了。`--check` 发现可写的文件就报错（树可能被改过），不带参数运行会把它恢复成只读。需要给某个 Go 包加文件的工具，用 `go test -overlay` 叠加进去，不写进树里：`eval-gate.sh` 就是这样加入 `gate_vec_test.go` 的。

在 shell 里取路径：`go_tree=$(scripts/tidb-reference.sh)`，然后读 `$go_tree/pkg/...`。

已经改用它的地方：

- `scripts/eval-gate.sh`、`scripts/integrationtest.sh`：`TIDB_SRC` 不给时用参照树；给了就先用 `--check` 核对，不符直接退出。
  - integrationtest 在 `run.tsv` 的 `tests_commit` 中记录测试文件来自哪个 commit：默认目录记 lock 的 commit（不用 `git -C <目录> rev-parse`，那样参照树放在别的 git 仓库下面时，记下的是那个仓库的 commit）；`-d` 给的目录只有在它是某个 git 克隆的 `tests/integrationtest/t` 时才记那个克隆的 HEAD，否则记 `unknown`。
  - integrationtest 的测试文件原来取自本机停在 master 的克隆，从 #269 起取自 v8.5.8。所以那以后的运行中，文件数、语句总数和各类计数会跳一下。这是分母变了，不是退化，也不是进步。tracker 的报表在每次运行的说明里写明测试文件来自哪个版本。
- CI `ci.yml` 的 `reference tree lock` 任务：按 lock 的哈希缓存源码包，缓存为空时下载一次（脚本校验 sha256 和 commit），然后运行 `--check`，并核对 lock 与宪章第一条写的 tag、commit 一致。
- CI `eval-gate.yml`：Go 一侧的源码从参照树来，不再单独 checkout。
- tracker 的 govec 通过 Go 模块代理引用 TiDB（`govec/go.mod` 中的伪版本 `...-8b857efa2036`），tracker CI 核对这个伪版本与本 lock 的 commit 一致。tracker 的 integration 报表判断测试文件是否来自参照树时，也从 `govec/go.mod` 取这个 commit，不另存一份。

更换基线：改 lock 的四行，运行脚本，按上游同步流程（[sync-drill-8.5.x.md](sync-drill-8.5.x.md)）处理，同时更新宪章第一条和 tracker 的 `govec/go.mod`。

## 2. client-go 与 PD client 参照树

状态：2026-11-30 起生效（#597）。client-rust 替代 client-go（[ADR 0008](../adr/0008-client-rust-replaces-client-go.md)）时，对照的 Go 代码必须是 TiDB v8.5.8 实际编译进去的那一版 client-go 和 PD client，不能是 client-go 的 master 或别的提交。

**规则**：对照 client-go / PD client 的 spec、评审和工具，一律读 `scripts/client-go-reference.sh` 取得的树，只引用这棵树里的路径和行号。

版本和哈希**不另存**：脚本从 Go 参照树（§1）的 `go.mod` 读出两个模块的版本，从 `go.sum` 读出它们的模块哈希（`h1:`），所以 `tidb-reference.lock` 一改，这两个模块跟着变，没有第二份要同步的数据。目前（TiDB v8.5.8）是：

| 模块 | 版本（`go.mod`） | 哈希（`go.sum`） |
|---|---|---|
| `github.com/tikv/client-go/v2` | `v2.0.8-0.20260803075849-c3b50791b9fb`（:121） | `h1:1WCvEFubCqIkvKQo8q8SGsQce0dXp+lAWKoSFsww1MM=`（:866） |
| `github.com/tikv/pd/client` | `v0.0.0-20260804033407-85a975a5ca78`（:122） | `h1:QvsJcN4iEicVrTKY42NbrNW/WjBcNCHRmiwEZ1NulCg=`（:868） |

（伪版本最后一段是 client-go / PD 仓库的提交号前 12 位，即 client-go `c3b50791b9fb`、PD `85a975a5ca78`。）

校验方法和 Go 自己的一样：模块 zip 里每个文件算 sha256，按文件名排序，写成 `<sha256>  <模块>@<版本>/<路径>` 一行一个，整段再算 sha256 并做 base64，就是 `go.sum` 的 `h1:`（`golang.org/x/mod/sumdb/dirhash` 的 Hash1）。脚本用 python3 实现，不需要装 Go。下载的 zip 必须先与 `go.sum` 一致才解开；解开的树再算一遍，也必须一致。

| 命令 | 作用 |
|---|---|
| `scripts/client-go-reference.sh` | 没有就从 Go 模块代理（`proxy.golang.org`）下载 zip、校验、解开，打印两棵树的路径（client-go 在前，一行一个） |
| `scripts/client-go-reference.sh client-go` / `pd-client` | 只处理并打印其中一个 |
| `scripts/client-go-reference.sh --check` | 只检查，从不下载：树缺失、过期，或任何文件被改过、多出或少了（重新算哈希）时退出码 1 |
| `TIDB_REFERENCE_MIRROR=release` | 与 §1 相同的备用来源：从本仓库的 release `reference-client-go-<TiDB tag>`（现在是 `reference-client-go-v8.5.8`）用 `gh api` 下载附件 `client-go-<版本>.zip`、`pd-client-<版本>.zip`，校验方法不变。附件就是模块代理上原样的 zip |
| `CLIENT_GO_REFERENCE_PROXY=<URL>` | 换一个 Go 模块代理（也可以是 `file://` 目录，测试用） |
| `CLIENT_GO_REFERENCE_CACHE=<目录>` | 放 zip 和树的目录，默认 `<TIDB_REFERENCE_CACHE>/gomod`，即 `~/.cache/tidb-rs/gomod` |

树的根就是模块根（`<树>/internal/locate/region_cache.go`），和 §1 一样是只读的，带一个 `.client-go-reference-stamp` 记录它来自哪个模块、版本和哈希。注意模块 zip 不含仓库里自成模块的子目录（例如 client-go 的 `integration_tests/`、PD 仓库中 `client/` 以外的部分），也不含 git 历史。

在 shell 里取路径：`cg=$(scripts/client-go-reference.sh client-go)`，然后读 `$cg/internal/locate/...`。

CI `ci.yml` 的 `reference tree lock` 任务也覆盖这两个模块：取得（缓存里没有时下载并校验）、`--check`，再运行 `scripts/test_client_go_reference.sh`（用本地 `file://` 代理确认：干净的下载能通过，被改过的 zip 被拒绝，树中改动或多出的文件让 `--check` 失败）。

### 和更新的 client-go 比较

TiDB 升级、或者想知道 client-go 之后改了什么（例如 client-rust 要跟进某个修复）时，用同样的模块 zip 取新版本，再和参照树比较，不要拿一个停在 master 的本地克隆当基准：

```sh
cg=$(scripts/client-go-reference.sh client-go)
new=v2.0.8-0.<时间>-<12 位提交号>        # 新 TiDB 的 go.mod 中的版本，或 client-go 的某个伪版本
mkdir -p /tmp/cg-new && cd /tmp/cg-new
curl -fsSLO "https://proxy.golang.org/github.com/tikv/client-go/v2/@v/$new.zip"
unzip -q "$new.zip"
git diff --no-index --stat "$cg" "github.com/tikv/client-go/v2@$new"
git diff --no-index "$cg/internal/locate" "github.com/tikv/client-go/v2@$new/internal/locate"
```

装了 Go 时，也可以用 `go mod download -json github.com/tikv/client-go/v2@$new` 取得解开的目录（输出中的 `Dir`），它的 `Sum` 应该和新 TiDB 的 `go.sum` 一致。比较时会多出 `.client-go-reference-stamp` 一个文件，忽略即可。用 git 克隆比较两个提交（`git diff c3b50791b9fb <新提交> -- internal/locate`）也行，但要知道克隆里有 zip 中没有的子模块目录。

**更换基线**：client-go 和 PD client 的版本只随 TiDB 的基线一起换（§1 "更换基线"）。改完 `tidb-reference.lock` 后运行一次脚本即可；用 release 备用来源的环境，需要维护者先把新版本的两个 zip（从模块代理原样下载）上传到 release `reference-client-go-<新 tag>`。引用 client-go 的 spec（如 [client-go-parity.md](../../specs/D07.1-store/client-go-parity.md)）按上面的比较逐项复核行号。

## 3. 共享的 cargo 构建目录

**规则**：同一台机器上的所有 worktree 共用一个 target 目录，不各自生成完整的 target（每个约 10 GB 以上）。

做法：worktree 都建在主 checkout 的同级目录（`../tidb-rs-<名字>`）。cargo 会读取当前目录各级父目录中的 `.cargo/config.toml`，所以在共同的父目录放一个

```toml
[build]
target-dir = "<主 checkout>/target"
```

就对主 checkout 和所有 worktree 生效，不改仓库自己的 `.cargo/config.toml`（CI 仍用默认的 `target/`），也不改用户全局的 cargo 配置。`scripts/shared-target.sh` 写这个文件（已存在且内容相同时不动），`scripts/shared-target.sh --check` 检查当前 worktree 是否用的是共享目录。环境变量 `CARGO_TARGET_DIR` 仍然优先。

注意：

- 多个 worktree 同时构建时，cargo 在目录锁上排队（"Blocking waiting for file lock"），这是预期的。并行的 agent 也在同一把锁上排队。
- 这个父目录下的**其他 cargo 项目**（如放在同一层的 client-rust fork）也会构建到 `tidb-rs/target` 里。脚本发现这种项目时会提示。不想共享的项目，在它自己的 `.cargo/config.toml` 里设 `target-dir`，或者设 `CARGO_TARGET_DIR`。
- 在任何一个 worktree 里运行 `cargo clean`，都会清掉所有 worktree 的产物。只想清某个包时，用 `cargo clean -p <包>`。
- 各 worktree 的路径不同，工作区内的 crate（包括 `third_party/` 下的路径依赖）在每个 worktree 第一次构建时仍会重编，crates.io 的依赖只编一次。

### 增量重建基线（2026-11-21，Apple M4 Pro 12 核，dev profile，`cargo build --locked -p tidb-server-bin`）

| 场景 | 时间 | 重编的单元 |
|---|---|---|
| 新 worktree 第一次构建（共享目录已有主 checkout 的产物） | 18 s | 67 / 392 |
| 没有改动 | 0.4 s | 0 |
| 改 `crates/server-bin/src/main.rs`（最上层） | 1 s | 1 |
| 改 `crates/executor/src/lib.rs` | 1 s | 5 |
| 改 `crates/expression/src/lib.rs` | 3 s | 13 |
| 改 `crates/types/src/lib.rs`（最底层之一） | 4 s | 27 |

"改"指在文件末尾加一个 `pub const`。各自独立 target 时，新 worktree 第一次构建要编全部 392 个单元，并多占一份目录。数字明显变差时（例如某次改动让底层 crate 的重建超过 30 s），在 PR 中说明原因。
