#!/usr/bin/env bash
# One-command Ubuntu 24.04 end-to-end runner for the #560 700k-table InfoSchema benchmark:
#   1. Host preflight (RAM >= 32 GiB, cgroup memory.max, swap disabled, disk space & non-tmpfs
#      for both --out and --data-dir, physical-core-disjoint CPU pinning via lscpu, ulimit -n)
#   2. Install all system dependencies (apt, rustup + rust-toolchain.toml, exact Go matching
#      TiDB go.mod, tiup + pd/tikv pinned to tidb-reference.lock)
#   3. Fetch verified Go TiDB source via scripts/tidb-reference.sh and build BOTH Go tidb-server
#      and Rust tidb-server (--release) from source, strictly verifying `-V` commit SHAs
#   4. Seed 700,000 tables once into --data-dir and run all configured E2E tiers via e2e_run.sh
#   5. Produce a consolidated Markdown report at <out>/REPORT.md
#
# Typical usage on a fresh 64 GiB Ubuntu 24.04 machine (run inside tmux):
#   tmux new -s bench700k
#   git clone https://github.com/dulao5/tidb-rs.git && cd tidb-rs
#   sudo swapoff -a
#   tools/bench/infoschema-700k/ubuntu_one_shot.sh
#
# Fast 16k-table validation:
#   tools/bench/infoschema-700k/ubuntu_one_shot.sh --smoke --allow-low-mem
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
lock_file="$root/tidb-reference.lock"
export PATH="$HOME/.cargo/bin:$HOME/.local/go/bin:/usr/local/go/bin:$HOME/.tiup/bin:$PATH"

tidb_tag=$(sed -n 's/^tag=//p' "$lock_file")
tidb_commit=$(sed -n 's/^commit=//p' "$lock_file")
if [ -z "$tidb_tag" ] || [ -z "$tidb_commit" ]; then
  echo "ERROR: failed to read tag/commit from $lock_file" >&2
  exit 2
fi

ts_utc=$(date -u +%Y%m%d-%H%M%S)
out="${WORK_DIR:-$HOME/infoschema-700k-run-$ts_utc}"
data_dir=""
tiers="main,cache256,readers16"
tables=700000
dbs=100
smoke=0
skip_deps=0
skip_build=0
dry_run=0
allow_low_mem=0
allow_dirty=0
worktree_dirty=0
worktree_status=""
target_cpus=""
other_cpus=""
base_port=36000
swap_host_threshold_pages="${SWAP_HOST_THRESHOLD_PAGES:-256}"
pd_bin=""
tikv_bin=""
go_tidb_bin=""
go_tidb_source=""
rust_bin=""

usage() {
  cat <<'EOF'
Usage: tools/bench/infoschema-700k/ubuntu_one_shot.sh [options]

Options:
  -o, --out <dir>              Output root directory (default: $HOME/infoschema-700k-run-<UTC>)
  --data-dir <dir>             Shared PD/TiKV cluster data dir (default: <out>/cluster-data)
  --tiers <csv>                Comma-separated tiers to run (default: main,cache256,readers16)
                                 main:      512 MiB cache, 8 readers, ABBA, all 7 regimes, two-phase cold
                                 cache256:  256 MiB cache, 8 readers, ABBA, cold_uniform + cold_zipf, two-phase cold
                                 readers16: 512 MiB cache, 16 readers, ABBA, steady_* + concurrent_*
  --tables <N>                 Seeded table count (default: 700000)
  --dbs <N>                    Seeded database count (default: 100)
  --smoke                      Fast 16k-table end-to-end validation (sets tables=16000, dbs=16, tiers=main)
  --skip-deps                  Skip apt / rustup / Go / tiup installation
  --skip-build                 Skip building Go & Rust tidb-server (use --go-tidb-bin / --rust-bin or existing build)
  --dry-run                    Run preflight checks and print planned steps/commands without executing
  --allow-low-mem              Allow running on < 32 GiB RAM or restricted memory cgroup (for testing)
  --allow-dirty                Allow running on a dirty tidb-rs working tree in full mode (records git status)
  --target-cpus <list>         CPU set for target tidb-server (forwarded to e2e_run.sh)
  --other-cpus <list>          CPU set for PD/TiKV/DDL/client/reload (forwarded to e2e_run.sh)
  --base-port <port>           Base TCP port for cluster (default: 36000)
  --swap-host-threshold-pages <N>
                               Host swap-page delta invalidation threshold (default: 256)
  --pd-bin <path>              Use an existing pd-server binary
  --tikv-bin <path>            Use an existing tikv-server binary
  --go-tidb-bin <path>         Use an existing Go tidb-server binary
  --rust-bin <path>            Use an existing tidb-rs tidb-server binary
  -h, --help                   Show this help message
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    -o|--out) out="$2"; shift 2 ;;
    --data-dir) data_dir="$2"; shift 2 ;;
    --tiers) tiers="$2"; shift 2 ;;
    --tables) tables="$2"; shift 2 ;;
    --dbs) dbs="$2"; shift 2 ;;
    --smoke)
      smoke=1
      tables=16000
      dbs=16
      tiers="main"
      shift ;;
    --skip-deps) skip_deps=1; shift ;;
    --skip-build) skip_build=1; shift ;;
    --dry-run) dry_run=1; shift ;;
    --allow-low-mem) allow_low_mem=1; shift ;;
    --allow-dirty) allow_dirty=1; shift ;;
    --target-cpus) target_cpus="$2"; shift 2 ;;
    --other-cpus) other_cpus="$2"; shift 2 ;;
    --base-port) base_port="$2"; shift 2 ;;
    --swap-host-threshold-pages) swap_host_threshold_pages="$2"; shift 2 ;;
    --pd-bin) pd_bin="$2"; shift 2 ;;
    --tikv-bin) tikv_bin="$2"; shift 2 ;;
    --go-tidb-bin)
      go_tidb_bin="$2"
      case "$go_tidb_bin" in
        */.tiup/components/tidb/*) go_tidb_source="tiup-prebuilt" ;;
        *) go_tidb_source="user-supplied" ;;
      esac
      shift 2 ;;
    --rust-bin) rust_bin="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "ERROR: unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

log() {
  printf '[one-shot %s] %s\n' "$(date -u +%H:%M:%S)" "$*" >&2
}

run_sudo() {
  if [ "$(id -u)" -eq 0 ]; then
    "$@"
  elif command -v sudo >/dev/null 2>&1; then
    sudo "$@"
  else
    echo "ERROR: need root or sudo to run: $*" >&2
    exit 1
  fi
}

# Normalize architecture names.
uname_m=$(uname -m)
case "$uname_m" in
  x86_64)  go_arch="amd64"; protoc_arch="x86_64" ;;
  aarch64) go_arch="arm64"; protoc_arch="aarch_64" ;;
  *) echo "ERROR: unsupported Linux architecture: $uname_m" >&2; exit 1 ;;
esac

if [ "$dry_run" = 0 ]; then
  mkdir -p "$out/bin"
  out=$(cd "$out" && pwd)
fi
if [ -z "$data_dir" ]; then
  data_dir="$out/cluster-data"
fi

# ---------------------------------------------------------------------------
# Helper: Physical-core-disjoint CPU pinning via `lscpu -e=CPU,CORE,SOCKET`
# ---------------------------------------------------------------------------
resolve_cpu_pinning() {
  local res
  res=$(python3 - "$target_cpus" "$other_cpus" "$smoke" <<'PY'
import collections
import subprocess
import sys

given_target, given_other, smoke_s = sys.argv[1], sys.argv[2], sys.argv[3]
smoke = smoke_s == "1"

def parse_cpu_set(spec):
    out = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            out.update(range(int(lo), int(hi) + 1))
        else:
            out.add(int(part))
    return out

def format_cpu_list(cpus):
    s = sorted(set(cpus))
    if not s:
        return ""
    ranges = []
    start = prev = s[0]
    for c in s[1:]:
        if c == prev + 1:
            prev = c
        else:
            ranges.append(f"{start}" if start == prev else f"{start}-{prev}")
            start = prev = c
    ranges.append(f"{start}" if start == prev else f"{start}-{prev}")
    return ",".join(ranges)

# Parse online CPU -> (socket, core) from `lscpu -e=CPU,CORE,SOCKET`.
cpu_to_core = {}
core_to_cpus = collections.defaultdict(list)
try:
    out = subprocess.check_output(
        ["lscpu", "-e=CPU,CORE,SOCKET"], text=True, stderr=subprocess.DEVNULL
    )
    for line in out.splitlines()[1:]:
        cols = line.split()
        if len(cols) < 2 or not cols[0].isdigit():
            continue
        cpu = int(cols[0])
        core = int(cols[1]) if cols[1].isdigit() else cpu
        sock = int(cols[2]) if len(cols) >= 3 and cols[2].isdigit() else 0
        key = (sock, core)
        cpu_to_core[cpu] = key
        core_to_cpus[key].append(cpu)
except Exception:
    pass

if not cpu_to_core:
    # Fallback when lscpu is unavailable: treat each online logical CPU as its own core.
    import os
    n = os.cpu_count() or 1
    for cpu in range(n):
        cpu_to_core[cpu] = (0, cpu)
        core_to_cpus[(0, cpu)].append(cpu)

phys_cores = sorted(core_to_cpus.keys())
all_cpus = sorted(cpu_to_core.keys())

if not given_target and not given_other:
    if len(phys_cores) >= 2:
        t_cnt = len(phys_cores) // 2
        if len(phys_cores) <= 10 and t_cnt > 4:
            t_cnt = 4
        t_cpus = [c for k in phys_cores[:t_cnt] for c in core_to_cpus[k]]
        o_cpus = [c for k in phys_cores[t_cnt:] for c in core_to_cpus[k]]
        given_target = format_cpu_list(t_cpus)
        given_other = format_cpu_list(o_cpus)
    elif len(all_cpus) >= 2:
        if not smoke:
            sys.stderr.write(
                f"ERROR: host has only {len(phys_cores)} physical core ({len(all_cpus)} logical CPUs); "
                "cannot assign disjoint physical cores to target and cluster without SMT sibling sharing.\n"
            )
            sys.exit(1)
        given_target = str(all_cpus[0])
        given_other = format_cpu_list(all_cpus[1:])
        sys.stderr.write(
            f"[one-shot] WARNING: host has only 1 physical core; smoke mode using SMT split "
            f"target={given_target}, other={given_other}\n"
        )
    else:
        if not smoke:
            sys.stderr.write("ERROR: host has only 1 CPU; cannot isolate target and cluster.\n")
            sys.exit(1)
        given_target = str(all_cpus[0])
        given_other = str(all_cpus[0])
elif bool(given_target) != bool(given_other):
    sys.stderr.write("ERROR: --target-cpus and --other-cpus must either both be set or both be omitted.\n")
    sys.exit(1)

t_set = parse_cpu_set(given_target)
o_set = parse_cpu_set(given_other)
t_cores = {cpu_to_core[c] for c in t_set if c in cpu_to_core}
o_cores = {cpu_to_core[c] for c in o_set if c in cpu_to_core}
shared = sorted(t_cores & o_cores)
if shared:
    msg = (
        f"target_cpus ({given_target}) and other_cpus ({given_other}) share physical core(s) "
        f"{shared} (SMT siblings would contend across target and cluster)."
    )
    if not smoke:
        sys.stderr.write(f"ERROR: {msg}\n")
        sys.exit(1)
    sys.stderr.write(f"[one-shot] WARNING: {msg}\n")

print(f"{given_target}|{given_other}|{len(t_cores)}|{len(o_cores)}|{len(phys_cores)}")
PY
)
  IFS='|' read -r target_cpus other_cpus target_phys_cores other_phys_cores total_phys_cores <<< "$res"
}

existing_ancestor() {
  local p="$1"
  while [ ! -e "$p" ] && [ "$p" != "/" ]; do
    p=$(dirname "$p")
  done
  printf '%s' "$p"
}

# ---------------------------------------------------------------------------
# Step 1: Host Preflight
# ---------------------------------------------------------------------------
preflight() {
  local ncpu mem_kb mem_gib swap_kb swap_gib active_swaps cgroup_rel cgroup_mem_max cgroup_gib
  local out_check out_fs out_avail_kb out_avail_gib
  local data_check data_fs data_avail_kb data_avail_gib
  local soft_nofile hard_nofile
  local dirty_count=0 worktree_summary="clean"

  worktree_status=$(git -C "$root" status --porcelain 2>/dev/null || true)
  if [ -n "$worktree_status" ]; then
    worktree_dirty=1
    dirty_count=$(printf '%s\n' "$worktree_status" | wc -l | xargs)
    worktree_summary="DIRTY (${dirty_count} entries)"
  fi

  ncpu=$(nproc)
  mem_kb=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
  mem_gib=$(awk -v k="$mem_kb" 'BEGIN {printf "%.2f", k / 1048576}')
  swap_kb=$(awk '/^SwapTotal:/ {print $2}' /proc/meminfo)
  swap_gib=$(awk -v k="$swap_kb" 'BEGIN {printf "%.2f", k / 1048576}')
  active_swaps=$(awk 'NR>1 {c++} END {print c+0}' /proc/swaps 2>/dev/null || echo 0)

  cgroup_mem_max="unknown"
  cgroup_rel=$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup 2>/dev/null || true)
  if [ -n "$cgroup_rel" ] && [ -r "/sys/fs/cgroup${cgroup_rel}/memory.max" ]; then
    cgroup_mem_max=$(cat "/sys/fs/cgroup${cgroup_rel}/memory.max")
  elif [ -r /sys/fs/cgroup/memory.max ]; then
    cgroup_mem_max=$(cat /sys/fs/cgroup/memory.max)
  fi

  out_check=$(existing_ancestor "$out")
  out_fs=$(df -T "$out_check" | awk 'NR==2 {print $2}')
  out_avail_kb=$(df -Pk "$out_check" | awk 'NR==2 {print $4}')
  out_avail_gib=$(awk -v k="$out_avail_kb" 'BEGIN {printf "%.2f", k / 1048576}')

  data_check=$(existing_ancestor "$data_dir")
  data_fs=$(df -T "$data_check" | awk 'NR==2 {print $2}')
  data_avail_kb=$(df -Pk "$data_check" | awk 'NR==2 {print $4}')
  data_avail_gib=$(awk -v k="$data_avail_kb" 'BEGIN {printf "%.2f", k / 1048576}')

  resolve_cpu_pinning

  # Raise open-file limit if permitted by hard limit.
  hard_nofile=$(ulimit -Hn 2>/dev/null || echo 0)
  if [ "$hard_nofile" = "unlimited" ] || [ "${hard_nofile:-0}" -ge 65536 ]; then
    ulimit -n 65536 2>/dev/null || true
  elif [ "${hard_nofile:-0}" -gt 0 ]; then
    ulimit -n "$hard_nofile" 2>/dev/null || true
  fi
  soft_nofile=$(ulimit -Sn 2>/dev/null || echo 0)

  local env_summary
  env_summary=$(cat <<EOF
Host: $(hostname)
OS: $(. /etc/os-release 2>/dev/null && printf '%s' "${PRETTY_NAME:-unknown}" || uname -srm)
Kernel: $(uname -r) ($uname_m)
CPUs: $ncpu logical ($total_phys_cores physical cores)
CPU pinning: target=$target_cpus ($target_phys_cores physical cores), other=$other_cpus ($other_phys_cores physical cores)
Memory: ${mem_gib} GiB (Swap: ${swap_gib} GiB, active swap entries: ${active_swaps})
Cgroup memory.max: $cgroup_mem_max
Output dir: $out (fs=$out_fs, free=${out_avail_gib} GiB)
Cluster data dir: $data_dir (fs=$data_fs, free=${data_avail_gib} GiB)
Open files (ulimit -Sn/-Hn): $soft_nofile / $hard_nofile
tidb-rs HEAD: $(git -C "$root" rev-parse --short=12 HEAD) ($(git -C "$root" rev-parse --abbrev-ref HEAD))
tidb-rs worktree: $worktree_summary
Go reference lock: $tidb_tag ($tidb_commit)
Tiers: $tiers (tables=$tables, dbs=$dbs, smoke=$smoke)
EOF
)
  if [ "$worktree_dirty" = 1 ]; then
    env_summary+=$'\n'"tidb-rs git status --porcelain:"
    env_summary+=$'\n'"$(printf '%s\n' "$worktree_status" | sed 's/^/  /')"
  fi
  log "Host preflight:"
  printf '%s\n' "$env_summary" >&2
  if [ "$dry_run" = 0 ]; then
    printf '%s\n' "$env_summary" >"$out/env.txt"
  fi

  if [ "$worktree_dirty" = 1 ]; then
    if [ "$smoke" = 0 ] && [ "$allow_dirty" = 0 ]; then
      echo "ERROR: tidb-rs working tree ($root) is dirty (${dirty_count} entries in 'git status --porcelain'). Commit or stash local edits so -V SHA matches the benchmarked source, or pass --allow-dirty to override." >&2
      exit 1
    fi
    log "WARNING: tidb-rs working tree ($root) is dirty (${dirty_count} entries); -V SHA does not reflect local edits."
  fi

  if [ "$smoke" = 0 ]; then
    if [ "${swap_kb:-0}" -gt 0 ] || [ "${active_swaps:-0}" -gt 0 ]; then
      echo "ERROR: swap is enabled (SwapTotal=${swap_gib} GiB, active swap entries=${active_swaps}). Full 700k comparison requires swap disabled; run 'sudo swapoff -a' and re-run." >&2
      exit 1
    fi
    if [ "$out_fs" = "tmpfs" ]; then
      if [ "$allow_low_mem" = 0 ]; then
        echo "ERROR: --out path ($out_check) is on tmpfs; 700k build/logs/data must live on disk, not tmpfs. Pass --out on a disk-backed filesystem." >&2
        exit 1
      fi
      log "WARNING: --out path ($out_check) is on tmpfs; prefer a disk-backed filesystem."
    fi
    if [ "$data_fs" = "tmpfs" ]; then
      if [ "$allow_low_mem" = 0 ]; then
        echo "ERROR: --data-dir path ($data_check) is on tmpfs; 700k cluster data (~3 GiB) must live on disk so it does not consume RAM. Pass --data-dir on a disk-backed filesystem." >&2
        exit 1
      fi
      log "WARNING: --data-dir path ($data_check) is on tmpfs; prefer a disk-backed filesystem."
    fi
  fi

  if [ "$smoke" = 0 ] && [ "$allow_low_mem" = 0 ]; then
    if [ "$mem_kb" -lt $((32 * 1024 * 1024)) ]; then
      echo "ERROR: host MemTotal is ${mem_gib} GiB (< 32 GiB). 700k Go vs Rust comparison requires >= 32 GiB RAM (64 GiB recommended) to avoid swap invalidation; pass --allow-low-mem to override." >&2
      exit 1
    fi
    if [[ "$cgroup_mem_max" =~ ^[0-9]+$ ]] && [ "$cgroup_mem_max" -lt $((32 * 1024 * 1024 * 1024)) ]; then
      cgroup_gib=$(awk -v b="$cgroup_mem_max" 'BEGIN {printf "%.2f", b / 1073741824}')
      echo "ERROR: cgroup memory.max is ${cgroup_gib} GiB (< 32 GiB); run outside a restricted memory cgroup or pass --allow-low-mem." >&2
      exit 1
    fi
    if [ "$out_avail_kb" -lt $((20 * 1024 * 1024)) ]; then
      echo "ERROR: free disk on --out ($out_check) is ${out_avail_gib} GiB (< 20 GiB needed for builds + logs)." >&2
      exit 1
    fi
    if [ "$data_avail_kb" -lt $((20 * 1024 * 1024)) ]; then
      echo "ERROR: free disk on --data-dir ($data_check) is ${data_avail_gib} GiB (< 20 GiB needed for 700k cluster data + WAL)." >&2
      exit 1
    fi
  fi

  if [ "$soft_nofile" != "unlimited" ] && [ "${soft_nofile:-0}" -lt 16384 ]; then
    log "WARNING: ulimit -n is $soft_nofile (< 16384); TiKV + 700k benchmark may hit EMFILE."
  fi
}

# ---------------------------------------------------------------------------
# Step 2: Install Dependencies (Ubuntu 24.04)
# ---------------------------------------------------------------------------
install_deps() {
  log "Step 2: Installing system dependencies (apt, rustup, Go, tiup pd/tikv)..."

  # 2a. Ubuntu 24.04 apt packages (bounded timeouts so a slow mirror falls through to
  # explicit tool/library checks and official protoc/pip fallbacks below).
  if command -v apt-get >/dev/null 2>&1; then
    run_sudo timeout 180 env DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 update \
      || log "WARNING: apt-get update failed or timed out; continuing with explicit tool checks"
    run_sudo timeout 240 env DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 install -y --no-install-recommends \
      build-essential cmake pkg-config libssl-dev zlib1g-dev protobuf-compiler \
      curl git python3 python3-pymysql util-linux ca-certificates unzip tmux \
      || log "WARNING: apt-get install failed or timed out; verifying required tools below"
  else
    log "apt-get not found; assuming system build tools and python3/pymysql are already installed."
  fi

  for req_tool in cc c++ cmake pkg-config curl git python3 taskset lscpu unzip; do
    if ! command -v "$req_tool" >/dev/null 2>&1; then
      echo "ERROR: required tool '$req_tool' is missing after dependency setup" >&2
      exit 1
    fi
  done
  pkg-config --exists openssl zlib || {
    echo "ERROR: openssl and/or zlib development headers missing (pkg-config check failed)" >&2
    exit 1
  }

  # Verify PyMySQL (fallback to pip if apt package unavailable).
  if ! python3 -c 'import pymysql' 2>/dev/null; then
    log "PyMySQL not found via apt; installing via pip..."
    python3 -m pip install --break-system-packages pymysql || python3 -m pip install --user pymysql
    python3 -c 'import pymysql'
  fi

  # Verify protoc (fallback to official release zip if apt lacked it).
  if ! command -v protoc >/dev/null 2>&1; then
    local protoc_ver="29.3"
    local protoc_url="https://github.com/protocolbuffers/protobuf/releases/download/v${protoc_ver}/protoc-${protoc_ver}-linux-${protoc_arch}.zip"
    log "protoc missing; downloading $protoc_url..."
    curl -fsSL --retry 5 -o /tmp/protoc.zip "$protoc_url"
    if [ "$protoc_arch" = "x86_64" ]; then
      echo "3e866620c5be27664f3d2fa2d656b5f3e09b5152b42f1bedbf427b333e90021a  /tmp/protoc.zip" | sha256sum -c -
    fi
    run_sudo unzip -q -o /tmp/protoc.zip -d /usr/local bin/protoc 'include/*'
    rm -f /tmp/protoc.zip
  fi
  protoc --version >&2

  # 2b. Rust toolchain (from rust-toolchain.toml).
  export PATH="$HOME/.cargo/bin:$PATH"
  if ! command -v rustup >/dev/null 2>&1; then
    log "Installing rustup..."
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain none
    export PATH="$HOME/.cargo/bin:$PATH"
  fi
  log "Ensuring Rust toolchain from $root/rust-toolchain.toml..."
  (cd "$root" && rustup toolchain install)
  (cd "$root" && rustc --version >&2 && cargo --version >&2)

  # 2c. Fetch verified Go TiDB reference tree (needed to determine exact Go version & build Go).
  log "Ensuring verified Go TiDB $tidb_tag reference source via scripts/tidb-reference.sh..."
  TIDB_SRC=$("$root/scripts/tidb-reference.sh")
  export TIDB_SRC

  # 2d. Go toolchain matching $TIDB_SRC/go.mod EXACTLY (neither older nor newer).
  local req_go
  req_go=$(awk '/^go [0-9]+\.[0-9]+/ {print $2; exit}' "$TIDB_SRC/go.mod")
  if [ -z "$req_go" ]; then
    echo "ERROR: failed to read Go version from $TIDB_SRC/go.mod" >&2
    exit 1
  fi
  export PATH="$HOME/.local/go/bin:/usr/local/go/bin:$PATH"
  local cur_go_bin cur_go_ver need_go=1
  cur_go_bin=$(command -v go || true)
  if [ -n "$cur_go_bin" ]; then
    cur_go_ver=$("$cur_go_bin" env GOVERSION 2>/dev/null | sed 's/^go//')
    if [ "$cur_go_ver" = "$req_go" ]; then
      need_go=0
      GO_BIN="$cur_go_bin"
      log "Using existing Go $cur_go_ver ($GO_BIN) matching $TIDB_SRC/go.mod exactly"
    else
      log "Existing Go $cur_go_ver ($cur_go_bin) != required exact version $req_go; installing exact $req_go..."
    fi
  fi
  if [ "$need_go" = 1 ]; then
    local go_tgz="/tmp/go${req_go}.linux-${go_arch}.tar.gz"
    log "Installing exact Go ${req_go} (linux-${go_arch}) into $HOME/.local/go..."
    curl -fsSL --retry 5 -o "$go_tgz" "https://go.dev/dl/go${req_go}.linux-${go_arch}.tar.gz"
    mkdir -p "$HOME/.local"
    rm -rf "$HOME/.local/go"
    tar -C "$HOME/.local" -xzf "$go_tgz"
    rm -f "$go_tgz"
    GO_BIN="$HOME/.local/go/bin/go"
    export PATH="$HOME/.local/go/bin:$PATH"
  fi
  export GO_BIN
  "$GO_BIN" version >&2

  # 2e. TiUP + pd/tikv binaries matching $tidb_tag.
  local need_tikv=0 need_pd=0
  if [ -z "$tikv_bin" ] && [ ! -x "$HOME/.tiup/components/tikv/${tidb_tag}/tikv-server" ]; then
    need_tikv=1
  fi
  if [ -z "$pd_bin" ] && [ ! -x "$HOME/.tiup/components/pd/${tidb_tag}/pd-server" ]; then
    need_pd=1
  fi
  if [ "$need_tikv" = 1 ] || [ "$need_pd" = 1 ]; then
    if ! command -v tiup >/dev/null 2>&1; then
      log "Installing tiup..."
      curl --proto '=https' --tlsv1.2 -sSf https://tiup-mirrors.pingcap.com/install.sh | sh
      export PATH="$HOME/.tiup/bin:$PATH"
    fi
    for attempt in 1 2 3 4 5; do
      if tiup mirror set https://tiup-mirrors.pingcap.com; then
        break
      fi
      log "tiup mirror set failed (attempt $attempt); retrying in 5s..."
      sleep 5
    done
    if [ "$need_tikv" = 1 ]; then
      for attempt in 1 2 3 4 5; do
        if tiup install "tikv:${tidb_tag}"; then
          break
        fi
        log "tiup install tikv:${tidb_tag} failed (attempt $attempt); retrying in 10s..."
        sleep 10
      done
    fi
    # PD with tarball fallback (mirrors weekly.yml workaround for occasional pd.json 404).
    if [ "$need_pd" = 1 ]; then
      if [ -x "$HOME/pd-fallback/pd-server" ]; then
        pd_bin="$HOME/pd-fallback/pd-server"
      elif ! { tiup install "pd:${tidb_tag}" || { sleep 10; tiup install "pd:${tidb_tag}"; }; }; then
        log "tiup install pd:${tidb_tag} failed; falling back to direct release tarball..."
        mkdir -p "$HOME/pd-fallback"
        curl --proto '=https' --tlsv1.2 -fsSL --retry 5 \
          "https://tiup-mirrors.pingcap.com/pd-${tidb_tag}-linux-${go_arch}.tar.gz" \
          | tar -xz -C "$HOME/pd-fallback"
        pd_bin="$HOME/pd-fallback/pd-server"
      fi
    fi
  fi
}

# ---------------------------------------------------------------------------
# Step 3: Build BOTH Go TiDB v8.5.8 and Rust tidb-rs from Source
# ---------------------------------------------------------------------------
build_both_engines() {
  # Required for grpcio-sys 0.10 on Ubuntu 24.04 (GCC 13).
  export CXXFLAGS="${CXXFLAGS:+${CXXFLAGS} }-include cstdint"
  export CARGO_INCREMENTAL=0
  export PATH="$HOME/.cargo/bin:$HOME/.local/go/bin:/usr/local/go/bin:$HOME/.tiup/bin:$PATH"

  if [ -z "${TIDB_SRC:-}" ]; then
    TIDB_SRC=$("$root/scripts/tidb-reference.sh")
    export TIDB_SRC
  fi
  GO_BIN="${GO_BIN:-$(command -v go || echo "$HOME/.local/go/bin/go")}"
  export GO_BIN

  # 3a. Build Rust tidb-rs release binary.
  if [ -z "$rust_bin" ]; then
    log "Step 3a: Building Rust tidb-rs (tidb-server-bin --release --locked)..."
    rust_bin=$(cd "$root" && cargo build --release --locked -p tidb-server-bin --bin tidb-server --message-format=json |
      python3 -c 'import json,sys
for l in sys.stdin:
    m = json.loads(l)
    if m.get("reason") == "compiler-artifact" and m["target"]["name"] == "tidb-server" and m.get("executable"):
        print(m["executable"])')
    [ -x "$rust_bin" ] || { echo "ERROR: failed to locate built Rust tidb-server" >&2; exit 1; }
  fi

  # 3b. Build Go TiDB v8.5.8 from pinned $TIDB_SRC (never modifies read-only $TIDB_SRC).
  if [ -z "$go_tidb_bin" ]; then
    local req_go actual_go
    req_go=$(awk '/^go [0-9]+\.[0-9]+/ {print $2; exit}' "$TIDB_SRC/go.mod")
    actual_go=$("$GO_BIN" env GOVERSION 2>/dev/null | sed 's/^go//')
    if [ -n "$req_go" ] && [ "$actual_go" != "$req_go" ]; then
      echo "ERROR: Go toolchain version '$actual_go' ($GO_BIN) != exact required '$req_go' from $TIDB_SRC/go.mod" >&2
      exit 1
    fi
    go_tidb_bin="$out/bin/go-tidb-server"
    log "Step 3b: Building Go TiDB $tidb_tag ($tidb_commit) from $TIDB_SRC -> $go_tidb_bin..."
    local build_ts go_ldflags
    build_ts=$(date -u '+%Y-%m-%d %H:%M:%S')
    go_ldflags="-X \"github.com/pingcap/tidb/pkg/parser/mysql.TiDBReleaseVersion=${tidb_tag}\""
    go_ldflags+=" -X \"github.com/pingcap/tidb/pkg/util/versioninfo.TiDBBuildTS=${build_ts}\""
    go_ldflags+=" -X \"github.com/pingcap/tidb/pkg/util/versioninfo.TiDBGitHash=${tidb_commit}\""
    go_ldflags+=" -X \"github.com/pingcap/tidb/pkg/util/versioninfo.TiDBGitBranch=heads/${tidb_tag}\""
    go_ldflags+=" -X \"github.com/pingcap/tidb/pkg/util/versioninfo.TiDBEdition=Community\""
    (
      cd "$TIDB_SRC"
      CGO_ENABLED=1 GO111MODULE=on "$GO_BIN" build -tags codes -ldflags "$go_ldflags" -o "$go_tidb_bin" ./cmd/tidb-server
    )
    [ -x "$go_tidb_bin" ] || { echo "ERROR: failed to build Go tidb-server" >&2; exit 1; }
    go_tidb_source="built-from-source"
  fi
}

verify_binaries() {
  local want_rust_sha rust_ver go_ver
  want_rust_sha=$(git -C "$root" rev-parse --short=7 HEAD)

  if [ -z "$pd_bin" ]; then
    if [ -x "$HOME/.tiup/components/pd/${tidb_tag}/pd-server" ]; then
      pd_bin="$HOME/.tiup/components/pd/${tidb_tag}/pd-server"
    elif [ -x "$HOME/pd-fallback/pd-server" ]; then
      pd_bin="$HOME/pd-fallback/pd-server"
    else
      pd_bin=$(command -v pd-server || true)
    fi
  fi
  if [ -z "$tikv_bin" ]; then
    tikv_bin="$HOME/.tiup/components/tikv/${tidb_tag}/tikv-server"
    [ -x "$tikv_bin" ] || tikv_bin=$(command -v tikv-server || true)
  fi
  if [ -z "$rust_bin" ] && [ -x "$root/target/release/tidb-server" ]; then
    rust_bin="$root/target/release/tidb-server"
  fi
  if [ -z "$go_tidb_bin" ] && [ -x "$HOME/.tiup/components/tidb/${tidb_tag}/tidb-server" ]; then
    go_tidb_bin="$HOME/.tiup/components/tidb/${tidb_tag}/tidb-server"
    go_tidb_source="tiup-release-fallback"
  elif [ "$go_tidb_source" = "user-supplied" ]; then
    case "$(readlink -f "$go_tidb_bin" 2>/dev/null || printf '%s' "$go_tidb_bin")" in
      */.tiup/components/tidb/*) go_tidb_source="tiup-prebuilt" ;;
    esac
  fi
  if [ -z "$go_tidb_source" ]; then
    go_tidb_source="unknown"
  fi

  for pair in "pd-server:$pd_bin" "tikv-server:$tikv_bin" "go-tidb-server:$go_tidb_bin" "rust-tidb-server:$rust_bin"; do
    local label="${pair%%:*}" path="${pair#*:}"
    if [ -z "$path" ] || [ ! -x "$path" ]; then
      echo "ERROR: $label binary not found or not executable: '$path'" >&2
      exit 1
    fi
  done

  rust_ver=$("$rust_bin" -V 2>&1 || true)
  go_ver=$("$go_tidb_bin" -V 2>&1 || true)
  {
    echo "=== Binary Verification ==="
    echo "pd-server:      $pd_bin ($("$pd_bin" -V 2>&1 | head -n 1 || true))"
    echo "tikv-server:    $tikv_bin ($("$tikv_bin" -V 2>&1 | head -n 1 || true))"
    echo "go-tidb:        $go_tidb_bin (source=$go_tidb_source)"
    printf '%s\n' "$go_ver"
    echo "rust-tidb:      $rust_bin"
    printf '%s\n' "$rust_ver"
  } | tee "$out/versions.txt" >&2

  if ! printf '%s\n' "$rust_ver" | grep -q "$want_rust_sha"; then
    echo "ERROR: rust tidb-server -V did not contain HEAD short SHA $want_rust_sha (binary=$rust_bin). Rebuild or point --rust-bin at a matching build." >&2
    exit 1
  fi
  if ! printf '%s\n' "$go_ver" | grep -q "${tidb_commit:0:12}"; then
    echo "ERROR: go tidb-server -V did not contain locked commit ${tidb_commit:0:12} (binary=$go_tidb_bin). Rebuild from $tidb_tag or pass a matching --go-tidb-bin." >&2
    exit 1
  fi
}

# ---------------------------------------------------------------------------
# Step 4: Build Per-Tier e2e_run.sh Arguments & Execute
# ---------------------------------------------------------------------------
build_tier_args() {
  local tier="$1"
  tier_args=(
    --tables "$tables"
    --dbs "$dbs"
    --reuse-data-dir "$data_dir"
    --base-port "$base_port"
    -o "$out/tier-${tier}"
  )
  [ -n "$pd_bin" ] && tier_args+=(--pd-bin "$pd_bin")
  [ -n "$tikv_bin" ] && tier_args+=(--tikv-bin "$tikv_bin")
  [ -n "$go_tidb_bin" ] && tier_args+=(--go-tidb-bin "$go_tidb_bin")
  [ -n "$rust_bin" ] && tier_args+=(--rust-bin "$rust_bin")
  [ -n "$target_cpus" ] && tier_args+=(--target-cpus "$target_cpus")
  [ -n "$other_cpus" ] && tier_args+=(--other-cpus "$other_cpus")

  if [ "$smoke" = 1 ]; then
    tier_args+=(
      --cache-mb 64
      --hot-tables 4
      --rows-per-table 500
      --range-width 25
      --readers 4
      --warmup-s 1
      --duration-s 6
      --ddl-interval-ms 300
      --reload-interval-s 2
      --order "go,rust"
    )
    return
  fi

  case "$tier" in
    main)
      tier_args+=(
        --cache-mb 512
        --readers 8
        --warmup-s 3
        --duration-s 60
        --two-phase-cold
        --cold-phase-s 60
        --steady-duration-s 60
        --steady-window-s 10
        --steady-stable-windows 3
        --steady-delta-pp 1.0
        --steady-min-lookups 5000
        --steady-max-wait-s 300
        --ddl-interval-ms 500
        --reload-interval-s 15
        --regimes "baseline_do1,cold_uniform,cold_zipf,steady_point,steady_range,concurrent_ddl,concurrent_reload_ddl"
        --order "go,rust,rust,go"
      )
      ;;
    cache256)
      tier_args+=(
        --cache-mb 256
        --readers 8
        --warmup-s 3
        --duration-s 60
        --two-phase-cold
        --cold-phase-s 60
        --steady-duration-s 60
        --steady-window-s 10
        --steady-stable-windows 3
        --steady-delta-pp 1.0
        --steady-min-lookups 5000
        --steady-max-wait-s 300
        --regimes "cold_uniform,cold_zipf"
        --order "go,rust,rust,go"
      )
      ;;
    readers16)
      tier_args+=(
        --cache-mb 512
        --readers 16
        --warmup-s 3
        --duration-s 60
        --ddl-interval-ms 500
        --reload-interval-s 15
        --regimes "steady_point,steady_range,concurrent_ddl,concurrent_reload_ddl"
        --order "go,rust,rust,go"
      )
      ;;
    *)
      echo "ERROR: unknown tier '$tier' (expected main|cache256|readers16)" >&2
      exit 2
      ;;
  esac
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
preflight

IFS=',' read -ra tier_list <<< "$tiers"
for t in "${tier_list[@]}"; do
  t=$(echo "$t" | xargs)
  [ -z "$t" ] && continue
  build_tier_args "$t"
done

if [ "$dry_run" = 1 ]; then
  log "DRY-RUN: planned execution:"
  [ "$skip_deps" = 0 ] && log "  - Install Ubuntu 24.04 apt packages, rustup toolchain, Go (from tidb-v8.5.8 go.mod), tiup pd/tikv:$tidb_tag"
  [ "$skip_build" = 0 ] && log "  - Build Rust tidb-server (--release --locked -p tidb-server-bin) & Go tidb-server ($tidb_tag @ $tidb_commit)"
  for t in "${tier_list[@]}"; do
    t=$(echo "$t" | xargs)
    [ -z "$t" ] && continue
    build_tier_args "$t"
    printf '  - Tier %-10s: SWAP_HOST_THRESHOLD_PAGES=%s %q %s\n' \
      "$t" "$swap_host_threshold_pages" "$here/e2e_run.sh" "${tier_args[*]}" >&2
  done
  log "  - Emit consolidated report: $out/REPORT.md"
  exit 0
fi

if [ "$skip_deps" = 0 ]; then
  install_deps
fi

if [ "$skip_build" = 0 ]; then
  build_both_engines
fi

verify_binaries

log "Step 4: Running tiers [$tiers] (700k metadata seeded once into $data_dir and reused across tiers)..."
for t in "${tier_list[@]}"; do
  t=$(echo "$t" | xargs)
  [ -z "$t" ] && continue
  build_tier_args "$t"
  log "=== Starting tier: $t ==="
  SWAP_HOST_THRESHOLD_PAGES="$swap_host_threshold_pages" \
    "$here/e2e_run.sh" "${tier_args[@]}" 2>&1 | tee "$out/tier-${t}.log"
  log "=== Completed tier: $t (summary: $out/tier-${t}/summary.md) ==="
done

# ---------------------------------------------------------------------------
# Step 5: Consolidated Report
# ---------------------------------------------------------------------------
emit_validity_section() {
  local go_note="$1"
  python3 - "$out" "$tiers" "$worktree_dirty" "$go_note" <<'PY'
import os
import re
import sys

out_dir, tiers_csv, dirty_flag, go_note = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
marker_re = re.compile(r"\b(INVALID|WARNING|UNSTABILIZED|SANITY_MISMATCH)\b")

items = []
if dirty_flag == "1":
    items.append(
        "[run] WARNING: tidb-rs working tree had uncommitted changes (`git status --porcelain` recorded under Environment); `-V` SHA does not uniquely identify local edits."
    )
if go_note:
    items.append(f"[run] WARNING: {go_note}")

for raw_tier in tiers_csv.split(","):
    tier = raw_tier.strip()
    if not tier:
        continue
    summary_path = os.path.join(out_dir, f"tier-{tier}", "summary.md")
    if not os.path.isfile(summary_path):
        items.append(f"[tier={tier}] INVALID: missing `{summary_path}`")
        continue
    with open(summary_path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            if marker_re.search(s):
                items.append(f"[tier={tier}] {s}")

if not items:
    print("- None (all tiers passed with no `INVALID`, `WARNING`, `UNSTABILIZED`, or `SANITY_MISMATCH` markers).")
else:
    for item in items:
        print(f"- {item}")
PY
}

go_tidb_note=""
case "$go_tidb_source" in
  tiup-release-fallback|tiup-prebuilt)
    go_tidb_note="Go tidb-server used PingCAP's prebuilt tiup release binary (\`$go_tidb_bin\`) via \`--skip-build\`/\`--go-tidb-bin\` rather than building from pinned source; it may have been compiled with a different Go toolchain and build flags."
    ;;
  user-supplied)
    go_tidb_note="Go tidb-server used a prebuilt binary supplied via \`--go-tidb-bin\` (\`$go_tidb_bin\`) rather than building from pinned source; verify its Go toolchain and build flags in the \`-V\` output below."
    ;;
esac

report="$out/REPORT.md"
{
  echo "# InfoSchema 700k Final Go vs Rust E2E Report (#560)"
  echo
  echo "Generated: \`$(date -u '+%Y-%m-%d %H:%M:%SZ')\`"
  echo
  echo "## Validity"
  echo
  emit_validity_section "$go_tidb_note"
  echo
  echo "## Environment"
  echo
  echo '```text'
  cat "$out/env.txt"
  echo '```'
  echo
  echo "## Verified Binaries"
  echo
  if [ -n "$go_tidb_note" ]; then
    echo "> **Note**: $go_tidb_note"
    echo
  fi
  echo '```text'
  cat "$out/versions.txt"
  echo '```'
  echo
  for t in "${tier_list[@]}"; do
    t=$(echo "$t" | xargs)
    [ -z "$t" ] && continue
    echo "---"
    echo
    echo "## Tier: \`$t\`"
    echo
    if [ -f "$out/tier-${t}/summary.md" ]; then
      cat "$out/tier-${t}/summary.md"
    else
      echo "_Missing \`$out/tier-${t}/summary.md\`_"
    fi
    echo
  done
} >"$report"

log "All tiers complete. Consolidated report written to: $report"
echo "$report"
