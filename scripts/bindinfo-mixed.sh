#!/usr/bin/env bash
# Mixed-cluster Go TiDB v8.5.8 + tidb-rs E2E checks for D13.2 SQL Binding (spec §5.3 #7):
#   1. Go write <-> rs read (CREATE / SET DISABLED / SET ENABLED / DROP, ADMIN RELOAD & lease, EXPLAIN hint)
#   2. rs write <-> Go read (incremental time_index reload + EXPLAIN hint + ADMIN CHECK TABLE mysql.bind_info)
#   3. Go + rs concurrent CREATE GLOBAL BINDING on the same SQL (LockBindInfoSQL + ts_r current read)
#   4. Go owner GC vs tidb-rs non-owner guard (is_bindinfo_owner() == false; Go owner GCs Go- & rs-dropped
#      tombstones after 10*go_lease while rs non-owner never deletes them and enabled bindings survive)
#   5. Bidirectional live SESSION_STATES migration (Go <-> rs)
#   6. CaptureBaselines idempotency across Go & rs
#
# Prerequisites (configured in BOTH Go TiDB --db.config and tidb-rs --config):
#   - Shared security.session-token-signing-cert / security.session-token-signing-key (required by stage 5).
#   - Short performance.bind-info-lease so stage 4 finishes in <=45s and separates rs's 110*rs_lease
#     window from Go's 10*go_lease cutoff (recommended: Go 300ms, tidb-rs 15ms).
#
# Usage:
#   openssl req -x509 -newkey rsa:2048 -nodes -keyout /tmp/d132-session.key \
#     -out /tmp/d132-session.crt -days 1 -subj "/CN=d132-mix"
#   cat >/tmp/d132-go.toml <<'EOF'
#   [performance]
#   bind-info-lease = "300ms"
#   [security]
#   session-token-signing-cert = "/tmp/d132-session.crt"
#   session-token-signing-key  = "/tmp/d132-session.key"
#   EOF
#   cat >/tmp/d132-rs.toml <<'EOF'
#   [performance]
#   bind-info-lease = "15ms"
#   [security]
#   session-token-signing-cert = "/tmp/d132-session.crt"
#   session-token-signing-key  = "/tmp/d132-session.key"
#   EOF
#   scripts/playground.sh start -t d132-mix -o 26000 -c /tmp/d132-go.toml
#   cargo run -p tidb-server-bin --bin tidb-server -- --config /tmp/d132-rs.toml \
#     --pd 127.0.0.1:28379 -P 30001 --status-port 36081 --socket "" --new-stack strict &
#   scripts/bindinfo-mixed.sh 127.0.0.1:28379 30000 30001
set -euo pipefail

pd=${1:?pd host:port}
go_port=${2:?Go TiDB port}
rs_port=${3:?tidb-rs port}

"$(cd "$(dirname "$0")/.." && pwd)/tools/tikv-patched.sh" --check-pd "$pd" >/dev/null

m_go() { mysql -h 127.0.0.1 -P "$go_port" -u root -N -B -e "$1"; }
m_rs() { mysql -h 127.0.0.1 -P "$rs_port" -u root -N -B -e "$1"; }
m_go_raw() { mysql -h 127.0.0.1 -P "$go_port" -u root -N -B -r -e "$1"; }
m_rs_raw() { mysql -h 127.0.0.1 -P "$rs_port" -u root -N -B -r -e "$1"; }
sql_escape() {
    local s=$1
    s=${s//\\/\\\\}
    s=${s//\'/\'\'}
    printf '%s' "$s"
}
fail() { echo "FAIL: $*" >&2; exit 1; }

now_ms() {
    python3 -c 'import time; print(int(time.time() * 1000))'
}

parse_go_duration_ms() {
    python3 - "$1" <<'PY'
import re, sys
s = sys.argv[1].strip()
units = {"ns": 1e-6, "us": 1e-3, "µs": 1e-3, "μs": 1e-3, "ms": 1.0, "s": 1000.0, "m": 60000.0, "h": 3600000.0}
pos, total = 0, 0.0
for m in re.finditer(r"(\d+(?:\.\d+)?)(ns|us|µs|μs|ms|s|m|h)", s):
    if m.start() != pos:
        sys.exit(1)
    total += float(m.group(1)) * units[m.group(2)]
    pos = m.end()
if pos != len(s) or pos == 0:
    sys.exit(1)
print(int(round(total)))
PY
}

wait_eq() {
    local label=$1 fn=$2 sql=$3 want=$4 timeout=${5:-15}
    local got=""
    for _ in $(seq 1 "$timeout"); do
        got=$($fn "$sql" 2>/dev/null | tail -n 1 || true)
        if [ "$got" = "$want" ]; then
            return 0
        fi
        sleep 1
    done
    fail "$label: expected '$want', got '$got' (sql: $sql)"
}

get_node_bind_info_lease() {
    local fn=$1
    $fn "SELECT @@tidb_config" 2>/dev/null | python3 -c '
import json, sys
raw = sys.stdin.read().strip()
if not raw:
    sys.exit(1)
cfg = json.loads(raw)
print(cfg["performance"]["bind-info-lease"])
'
}

echo "=== Prerequisite checks (session-token signing cert & bind-info-lease) ==="
if ! m_go_raw "SHOW SESSION_STATES" >/dev/null 2>&1; then
    fail "prereq: Go TiDB SHOW SESSION_STATES failed; configure security.session-token-signing-cert and security.session-token-signing-key on Go TiDB (see Usage header)"
fi
if ! m_rs_raw "SHOW SESSION_STATES" >/dev/null 2>&1; then
    fail "prereq: tidb-rs SHOW SESSION_STATES failed; configure security.session-token-signing-cert and security.session-token-signing-key on tidb-rs (see Usage header)"
fi

go_lease_raw=$(get_node_bind_info_lease m_go_raw) || fail "prereq: could not read Go performance.bind-info-lease from SELECT @@tidb_config"
go_lease_ms=$(parse_go_duration_ms "$go_lease_raw") || fail "prereq: could not parse Go bind-info-lease '$go_lease_raw'"
if [ "$go_lease_ms" -lt 150 ] || [ "$go_lease_ms" -gt 500 ]; then
    fail "prereq: Go performance.bind-info-lease is '$go_lease_raw' (${go_lease_ms}ms); stage 4 requires 150ms..500ms (recommended 300ms for Go, 15ms for tidb-rs; see Usage header)"
fi

rs_lease_raw=$(get_node_bind_info_lease m_rs_raw) || fail "prereq: could not read tidb-rs performance.bind-info-lease from SELECT @@tidb_config"
rs_lease_ms=$(parse_go_duration_ms "$rs_lease_raw") || fail "prereq: could not parse tidb-rs bind-info-lease '$rs_lease_raw'"
if [ "$rs_lease_ms" -le 0 ] || [ $((110 * rs_lease_ms + 300)) -ge $((10 * go_lease_ms)) ]; then
    fail "prereq: tidb-rs performance.bind-info-lease is '$rs_lease_raw' (${rs_lease_ms}ms) vs Go '$go_lease_raw' (${go_lease_ms}ms); stage 4 requires 110*rs_lease + 300ms < 10*go_lease (recommended Go 300ms, tidb-rs 15ms)"
fi
echo "  Go bind-info-lease=${go_lease_raw} (${go_lease_ms}ms), tidb-rs bind-info-lease=${rs_lease_raw} (${rs_lease_ms}ms)"

echo "=== Setup test schema (via Go TiDB) ==="
m_go "CREATE DATABASE IF NOT EXISTS d132_mix;
USE d132_mix;
DROP TABLE IF EXISTS t_bind, t_cap;
CREATE TABLE t_bind (a INT PRIMARY KEY, b INT, c INT, KEY idx_b(b), KEY idx_c(c));
INSERT INTO t_bind VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);
CREATE TABLE t_cap (a INT PRIMARY KEY, b INT, KEY idx_b(b));
INSERT INTO t_cap VALUES (1, 10), (2, 20);
DELETE FROM mysql.bind_info WHERE source != 'builtin';"
m_go "ADMIN RELOAD BINDINGS"
m_rs "ADMIN RELOAD BINDINGS"

echo "=== 1. Go write <-> rs read (CREATE / SET / DROP + ADMIN RELOAD & lease) ==="
m_go "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100 USING SELECT /*+ USE_INDEX(t_bind, idx_c) */ * FROM t_bind WHERE b = 10 AND c = 100"
m_rs "ADMIN RELOAD BINDINGS"
got_rs=$(m_rs "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" | tail -n 1)
[ "$got_rs" = "1" ] || fail "1a: tidb-rs did not use Go-created binding (got $got_rs)"
m_rs "USE d132_mix; EXPLAIN SELECT * FROM t_bind WHERE b = 10 AND c = 100" | grep -q "idx_c" || fail "1a: tidb-rs EXPLAIN did not apply Go-created USE_INDEX(idx_c) hint"
m_rs "SHOW GLOBAL BINDINGS" | grep -q "d132_mix.*t_bind" || fail "1b: tidb-rs SHOW GLOBAL BINDINGS missing Go row"

m_go "USE d132_mix; SET BINDING DISABLED FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100"
wait_eq "1c: rs lease sees disabled" m_rs "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" "0" 12
m_go "USE d132_mix; SET BINDING ENABLED FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100"
m_rs "ADMIN RELOAD BINDINGS"
got_rs=$(m_rs "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" | tail -n 1)
[ "$got_rs" = "1" ] || fail "1d: tidb-rs did not see re-enabled Go binding (got $got_rs)"

m_go "USE d132_mix; DROP GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100"
wait_eq "1e: rs lease sees drop" m_rs "SHOW GLOBAL BINDINGS" "" 12

echo "=== 2. rs write <-> Go read (incremental time_index reload + ADMIN CHECK TABLE) ==="
m_rs "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100 USING SELECT /*+ USE_INDEX(t_bind, idx_c) */ * FROM t_bind WHERE b = 10 AND c = 100"
m_go "ADMIN CHECK TABLE mysql.bind_info"
wait_eq "2a: Go periodic time_index reload sees rs CREATE" m_go "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" "1" 12
m_go "USE d132_mix; EXPLAIN SELECT * FROM t_bind WHERE b = 10 AND c = 100" | grep -q "idx_c" || fail "2a: Go EXPLAIN did not apply rs-created USE_INDEX(idx_c) hint"
m_go "SHOW GLOBAL BINDINGS" | grep -q "idx_c" || fail "2b: Go SHOW GLOBAL BINDINGS missing rs-created binding"

m_rs "USE d132_mix; SET BINDING DISABLED FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100"
m_go "ADMIN CHECK TABLE mysql.bind_info"
wait_eq "2c: Go periodic reload sees rs DISABLED" m_go "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" "0" 12

m_rs "USE d132_mix; SET BINDING ENABLED FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100"
m_go "ADMIN CHECK TABLE mysql.bind_info"
m_go "ADMIN RELOAD BINDINGS"
got_go=$(m_go "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" | tail -n 1)
[ "$got_go" = "1" ] || fail "2d: Go did not see rs ENABLED (got $got_go)"

m_rs "USE d132_mix; DROP GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100"
m_go "ADMIN CHECK TABLE mysql.bind_info"
wait_eq "2e: Go periodic reload sees rs DROP tombstone" m_go "SHOW GLOBAL BINDINGS" "" 12

echo "=== 3. Concurrent Go + rs CREATE GLOBAL BINDING on the same SQL ==="
err_file=$(mktemp)
(
    for i in $(seq 1 15); do
        idx=$([ $((i % 2)) -eq 0 ] && echo idx_b || echo idx_c)
        m_go "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100 USING SELECT /*+ USE_INDEX(t_bind, $idx) */ * FROM t_bind WHERE b = 10 AND c = 100" \
            || echo "go iter $i failed" >>"$err_file"
    done
) &
pid_go=$!
(
    for i in $(seq 1 15); do
        idx=$([ $((i % 2)) -eq 0 ] && echo idx_c || echo idx_b)
        m_rs "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100 USING SELECT /*+ USE_INDEX(t_bind, $idx) */ * FROM t_bind WHERE b = 10 AND c = 100" \
            || echo "rs iter $i failed" >>"$err_file"
    done
) &
pid_rs=$!
wait "$pid_go" "$pid_rs"
if [ -s "$err_file" ]; then
    cat "$err_file" >&2
    rm -f "$err_file"
    fail "3a: concurrent CREATE GLOBAL BINDING had errors"
fi
rm -f "$err_file"
m_go "ADMIN CHECK TABLE mysql.bind_info"
enabled_cnt=$(m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_bind%' AND status = 'enabled'")
[ "$enabled_cnt" = "1" ] || fail "3b: expected exactly 1 enabled row after concurrent CREATE, got $enabled_cnt"
m_go "ADMIN RELOAD BINDINGS"
m_rs "ADMIN RELOAD BINDINGS"
go_show_cnt=$(m_go "SHOW GLOBAL BINDINGS" | wc -l | tr -d ' ')
rs_show_cnt=$(m_rs "SHOW GLOBAL BINDINGS" | wc -l | tr -d ' ')
[ "$go_show_cnt" = "1" ] && [ "$rs_show_cnt" = "1" ] || fail "3c: SHOW GLOBAL BINDINGS count mismatch go=$go_show_cnt rs=$rs_show_cnt"

echo "=== 4. Go owner GC vs tidb-rs non-owner guard (GCGlobalBinding) ==="
# Note: tidb-rs intentionally defaults is_bindinfo_owner() = false until etcd owner election (#1373)
# lands (N11 §4.1), so in a mixed cluster Go TiDB is the sole bindinfo owner and tidb-rs must never
# run GCGlobalBinding. (tidb-rs owner-enabled GC is covered by crates/domain/tests/bind_info_write.rs.)
m_go "DELETE FROM mysql.bind_info WHERE source != 'builtin'"
m_go "ADMIN RELOAD BINDINGS"
m_rs "ADMIN RELOAD BINDINGS"

# Create 3 distinct bindings: 1 survivor (enabled) + 2 to soft-delete (one via Go, one via tidb-rs).
m_go "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100 USING SELECT /*+ USE_INDEX(t_bind, idx_c) */ * FROM t_bind WHERE b = 10 AND c = 100"
m_go "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 USING SELECT /*+ USE_INDEX(t_bind, idx_b) */ * FROM t_bind WHERE b = 10"
m_rs "USE d132_mix; CREATE GLOBAL BINDING FOR SELECT * FROM t_bind WHERE c = 100 USING SELECT /*+ USE_INDEX(t_bind, idx_c) */ * FROM t_bind WHERE c = 100"

# Record drop start time BEFORE both DROPs so elapsed time is an upper bound on tombstone age.
t0_ms=$(now_ms)
m_go "USE d132_mix; DROP GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10"
m_rs "USE d132_mix; DROP GLOBAL BINDING FOR SELECT * FROM t_bind WHERE c = 100"

# 4a. Non-owner guard: wait past tidb-rs's 10*rs_lease cutoff + 100*rs_lease GC tick, while staying
# strictly before Go's 10*go_lease cutoff. Both tombstones must remain untouched in mysql.bind_info.
guard_target_ms=$(( (110 * rs_lease_ms + 250 + 10 * go_lease_ms - 400) / 2 ))
if [ "$guard_target_ms" -lt $((110 * rs_lease_ms + 200)) ]; then
    guard_target_ms=$((110 * rs_lease_ms + 200))
fi
now_after_drop=$(now_ms)
sleep_ms=$((guard_target_ms - (now_after_drop - t0_ms)))
if [ "$sleep_ms" -gt 0 ]; then
    python3 -c "import time; time.sleep(${sleep_ms} / 1000.0)"
fi
elapsed_guard_ms=$(($(now_ms) - t0_ms))
if [ "$elapsed_guard_ms" -ge $((10 * go_lease_ms)) ]; then
    fail "4a: guard check elapsed ${elapsed_guard_ms}ms >= Go 10*lease ($((10 * go_lease_ms))ms); increase Go bind-info-lease"
fi
del_before_go_gc=$(m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_bind%' AND status = 'deleted'")
en_before_go_gc=$(m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_bind%' AND status = 'enabled'")
[ "$del_before_go_gc" = "2" ] || fail "4a: tidb-rs non-owner guard failed: expected 2 deleted tombstones at ${elapsed_guard_ms}ms (past rs 110*lease, before Go 10*lease), got $del_before_go_gc"
[ "$en_before_go_gc" = "1" ] || fail "4a: expected 1 enabled survivor binding, got $en_before_go_gc"
echo "  4a PASS: both tombstones intact at ${elapsed_guard_ms}ms (> rs 110*lease=$((110 * rs_lease_ms))ms, < Go 10*lease=$((10 * go_lease_ms))ms)"

# 4b. Go owner GC: wait for Go's 100*go_lease GC ticker to physically remove BOTH Go-dropped and
# rs-dropped tombstones once older than 10*go_lease, without harming the enabled survivor or indexes.
gc_wait_s=$(( (100 * go_lease_ms + 999) / 1000 + 15 ))
wait_eq "4b: Go owner GC removes both Go- and rs-dropped tombstones" m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_bind%' AND status = 'deleted'" "0" "$gc_wait_s"
en_after_go_gc=$(m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_bind%' AND status = 'enabled'")
[ "$en_after_go_gc" = "1" ] || fail "4b: Go owner GC touched active enabled binding (expected 1, got $en_after_go_gc)"
m_go "ADMIN CHECK TABLE mysql.bind_info"
m_go "ADMIN RELOAD BINDINGS"
m_rs "ADMIN RELOAD BINDINGS"
go_surv=$(m_go "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" | tail -n 1)
rs_surv=$(m_rs "USE d132_mix; SELECT * FROM t_bind WHERE b = 10 AND c = 100; SELECT @@last_plan_from_binding" | tail -n 1)
[ "$go_surv" = "1" ] && [ "$rs_surv" = "1" ] || fail "4b: surviving binding not active after GC (go=$go_surv rs=$rs_surv)"
sleep 0.5
en_post=$(m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_bind%' AND status = 'enabled'")
[ "$en_post" = "1" ] || fail "4b: surviving binding disappeared after post-GC rs reload ticks (got $en_post)"
m_go "ADMIN CHECK TABLE mysql.bind_info"
echo "  4b PASS: Go owner GC physically deleted both Go- & rs-dropped tombstones, kept active binding, ADMIN CHECK TABLE clean"

echo "=== 5. Bidirectional live SESSION_STATES migration (Go <-> rs) ==="
# 5a. tidb-rs SHOW SESSION_STATES -> Go SET SESSION_STATES
rs_state_out=$(m_rs_raw "USE d132_mix;
CREATE SESSION BINDING FOR SELECT * FROM t_bind WHERE c = 200 USING SELECT /*+ USE_INDEX(t_bind, idx_c) */ * FROM t_bind WHERE c = 200;
SHOW SESSION_STATES;") || fail "5a: tidb-rs SHOW SESSION_STATES failed (check security.session-token-signing-cert/-key)"
rs_state=$(printf '%s\n' "$rs_state_out" | tail -n 1 | cut -f1)
[ -n "$rs_state" ] || fail "5a: empty rs SHOW SESSION_STATES"
rs_state_escaped=$(sql_escape "$rs_state")
go_migrated=$(m_go "SET SESSION_STATES '$rs_state_escaped';
USE d132_mix;
SELECT * FROM t_bind WHERE c = 200;
SELECT @@last_plan_from_binding;" | tail -n 1) || fail "5b: Go SET SESSION_STATES failed"
[ "$go_migrated" = "1" ] || fail "5b: Go failed to apply tidb-rs SESSION_STATES binding (got $go_migrated)"

# 5b. Go SHOW SESSION_STATES -> tidb-rs SET SESSION_STATES
go_state_out=$(m_go_raw "USE d132_mix;
CREATE SESSION BINDING FOR SELECT * FROM t_bind WHERE b = 20 USING SELECT /*+ USE_INDEX(t_bind, idx_b) */ * FROM t_bind WHERE b = 20;
SHOW SESSION_STATES;") || fail "5c: Go SHOW SESSION_STATES failed (check security.session-token-signing-cert/-key)"
go_state=$(printf '%s\n' "$go_state_out" | tail -n 1 | cut -f1)
[ -n "$go_state" ] || fail "5c: empty Go SHOW SESSION_STATES"
go_state_escaped=$(sql_escape "$go_state")
rs_migrated=$(m_rs "SET SESSION_STATES '$go_state_escaped';
USE d132_mix;
SELECT * FROM t_bind WHERE b = 20;
SELECT @@last_plan_from_binding;" | tail -n 1) || fail "5d: tidb-rs SET SESSION_STATES failed"
[ "$rs_migrated" = "1" ] || fail "5d: tidb-rs failed to apply Go SESSION_STATES binding (got $rs_migrated)"

echo "=== 6. CaptureBaselines idempotency across Go & rs ==="
m_rs "USE d132_mix; SELECT * FROM t_cap WHERE b = 10; SELECT * FROM t_cap WHERE b = 20;" >/dev/null
m_go "USE d132_mix; SELECT * FROM t_cap WHERE b = 10; SELECT * FROM t_cap WHERE b = 20;" >/dev/null
m_rs "ADMIN CAPTURE BINDINGS"
m_go "ADMIN CAPTURE BINDINGS"
m_rs "ADMIN CAPTURE BINDINGS"
m_go "ADMIN CHECK TABLE mysql.bind_info"
cap_cnt=$(m_go "SELECT COUNT(*) FROM mysql.bind_info WHERE original_sql LIKE '%t_cap%' AND status = 'enabled'")
[ "$cap_cnt" = "1" ] || fail "6a: expected exactly 1 enabled captured binding for t_cap, got $cap_cnt"

echo "=== Cleanup ==="
m_go "USE d132_mix; DROP GLOBAL BINDING FOR SELECT * FROM t_bind WHERE b = 10 AND c = 100; DROP GLOBAL BINDING FOR SELECT * FROM t_cap WHERE b = 10; DROP DATABASE IF EXISTS d132_mix;"
m_go "ADMIN CHECK TABLE mysql.bind_info"
echo "ALL D13.2 MIXED-CLUSTER CHECKS PASSED"
