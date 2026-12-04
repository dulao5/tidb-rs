#!/usr/bin/env bash
# Create and load TPC-C tables through Go TiDB (writes always go through Go TiDB; tidb-rs is
# read-only).
#
#   scripts/tpcc-prepare.sh [-H host] [-P port] [-d db] [-w warehouses] [-r regions] [-j threads]
#
# Defaults: 127.0.0.1:27000 (playground offset 23000), db tpcc, 1 warehouse, no split, 4 loader
# threads. The database is dropped and recreated.
#
# -r N > 1 splits order_line, customer, and stock with `SPLIT TABLE ... BY (...)` after loading so
# prefix and range scans (including Stock-Level tail scans and Order-Status order-line scans) cross
# region boundaries. ANALYZE TABLE is run on all 9 tables at the end, and non-empty row counts plus
# secondary indexes (customer.idx_customer, orders.idx_order) are verified.
set -euo pipefail

host=127.0.0.1
port=27000
db=tpcc
warehouses=1
regions=0
threads=4
user=${MYSQL_USER:-root}
while getopts "H:P:d:w:r:j:" opt; do
    case $opt in
        H) host=$OPTARG ;;
        P) port=$OPTARG ;;
        d) db=$OPTARG ;;
        w) warehouses=$OPTARG ;;
        r) regions=$OPTARG ;;
        j) threads=$OPTARG ;;
        *) sed -n '2,13p' "$0" >&2; exit 2 ;;
    esac
done

if [ -d "${HOME:-}/.tiup/bin" ] && ! command -v tiup >/dev/null 2>&1; then
    export PATH="$HOME/.tiup/bin:$PATH"
fi

sql() { mysql -h "$host" -P "$port" -u "$user" -N "$@"; }

echo "== recreating database $db on $host:$port"
sql -e "DROP DATABASE IF EXISTS \`$db\`; CREATE DATABASE \`$db\`"
# Disable fast-reorg / distributed task (matching scripts/sysbench-prepare.sh) so index creation
# does not fail on low-free-space runners. (Global setting on throwaway playgrounds.)
sql -e "SET GLOBAL tidb_enable_dist_task = OFF; SET GLOBAL tidb_ddl_enable_fast_reorg = OFF"

echo "== tiup bench tpcc prepare: warehouses=$warehouses threads=$threads"
tiup bench tpcc -H "$host" -P "$port" -U "$user" -D "$db" \
    --warehouses "$warehouses" -T "$threads" prepare --no-check

tables=(warehouse district customer history item stock orders new_order order_line)

echo "== verifying all 9 tables and secondary indexes"
for t in "${tables[@]}"; do
    rows=$(sql -e "SELECT COUNT(*) FROM \`$db\`.\`$t\`" 2>/dev/null || echo 0)
    if ! [ "$rows" -gt 0 ] 2>/dev/null; then
        echo "$t is empty or missing (rows=$rows)" >&2
        exit 1
    fi
done
for pair in "customer:idx_customer" "orders:idx_order"; do
    t=${pair%%:*}
    idx=${pair##*:}
    cnt=$(sql -e "SELECT COUNT(*) FROM information_schema.statistics
        WHERE table_schema='$db' AND table_name='$t' AND index_name='$idx'" 2>/dev/null || echo 0)
    if ! [ "$cnt" -gt 0 ] 2>/dev/null; then
        echo "$t missing secondary index $idx" >&2
        exit 1
    fi
done

if [ "$regions" -gt 1 ]; then
    echo "== splitting customer, stock, and order_line ($regions target regions)"
    # Build explicit SPLIT TABLE ... BY (...) tuples at valid common-handle boundaries so scans
    # within a district and across items straddle real region boundaries.
    cust_splits=$(awk -v w="$warehouses" -v r="$regions" 'BEGIN {
        total = w * 10 * 3000
        out = ""
        for (i = 1; i < r; i++) {
            pos = int(total * i / r)
            wid = int(pos / 30000) + 1
            rem = pos % 30000
            did = int(rem / 3000) + 1
            cid = (rem % 3000) + 1
            if (out != "") out = out ", "
            out = out sprintf("(%d, %d, %d)", wid, did, cid)
        }
        print out
    }')
    stock_splits=$(awk -v w="$warehouses" -v r="$regions" 'BEGIN {
        total = w * 100000
        out = ""
        for (i = 1; i < r; i++) {
            pos = int(total * i / r)
            wid = int(pos / 100000) + 1
            iid = (pos % 100000) + 1
            if (out != "") out = out ", "
            out = out sprintf("(%d, %d)", wid, iid)
        }
        print out
    }')
    # Include a split inside (w=1, d=1, o_id=2990, ol_number=5) so both Stock-Level's last-20-order
    # range scan (ol_o_id in [2981, 3000]) and os_order_lines's single-order prefix scan cross a
    # region boundary.
    ol_splits=$(awk -v w="$warehouses" -v r="$regions" 'BEGIN {
        total = w * 10 * 3000
        out = ""
        for (i = 1; i < r; i++) {
            pos = int(total * i / r)
            wid = int(pos / 30000) + 1
            rem = pos % 30000
            did = int(rem / 3000) + 1
            oid = (rem % 3000) + 1
            if (out != "") out = out ", "
            out = out sprintf("(%d, %d, %d, 1)", wid, did, oid)
        }
        if (out != "") out = out ", "
        out = out "(1, 1, 2990, 5)"
        print out
    }')
    sql -e "SPLIT TABLE \`$db\`.customer BY $cust_splits" >/dev/null
    sql -e "SPLIT TABLE \`$db\`.stock BY $stock_splits" >/dev/null
    sql -e "SPLIT TABLE \`$db\`.order_line BY $ol_splits" >/dev/null
fi

for t in "${tables[@]}"; do
    echo "== analyzing $t"
    sql -e "ANALYZE TABLE \`$db\`.\`$t\`"
    rows=$(sql -e "SELECT COUNT(*) FROM \`$db\`.\`$t\`")
    regs=$(sql -e "SELECT COUNT(*) FROM information_schema.tikv_region_status
        WHERE db_name='$db' AND table_name='$t' AND is_index=0")
    printf "   %-12s rows=%-8s record_regions=%s\n" "$t" "$rows" "$regs"
done
