// Command load drives tidb-server with short read statements, to train a profile-guided build
// (tools/pgo/build.sh) and to compare the CPU cost of servers.
//
//	load prepare <port>
//	    creates and fills test.sbtest1, the cached table test.cachet and test.orders (needs a
//	    server that writes)
//	load run <workloads> <seconds> <connections> <statements/s, 0 = no limit> name=port=pid ...
//	    workloads: all, or a comma-separated list of the names in `workloads`
//
// `run` prints, per workload and server: CPU microseconds per statement (Linux only, from
// /proc/<pid>/stat), statements per second, and the p50 and p99 latency in microseconds.
package main

import (
	"context"
	"database/sql"
	"fmt"
	_ "github.com/go-sql-driver/mysql"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type query struct {
	sql string
	arg func(r *rand.Rand) []any
}
type workload struct {
	name      string
	text, txn bool
	qs        []query
}

func id(n int) func(*rand.Rand) []any {
	return func(r *rand.Rand) []any { return []any{r.Intn(n) + 1} }
}
func rg(w int) func(*rand.Rand) []any {
	return func(r *rand.Rand) []any { a := r.Intn(100000-w) + 1; return []any{a, a + w - 1} }
}

// ids returns n random primary keys of sbtest1, codes n random values of the unique key of orders.
func ids(n int) func(*rand.Rand) []any {
	return func(r *rand.Rand) []any {
		v := make([]any, n)
		for i := range v {
			v[i] = r.Intn(100000) + 1
		}
		return v
	}
}
func codes(n int) func(*rand.Rand) []any {
	return func(r *rand.Rand) []any {
		v := make([]any, n)
		for i := range v {
			v[i] = code(r.Intn(100000))
		}
		return v
	}
}
func code(i int) string { return fmt.Sprintf("ORD-%08d", i*7919%100000) }
func in(n int) string   { return "(" + strings.TrimSuffix(strings.Repeat("?,", n), ",") + ")" }

// lookups are the short reads that oltp does not contain: several keys at once, unique and
// composite keys, reads of rows through an index, and a small index join.
func lookups() []query {
	order := func(r *rand.Rand) []any { return []any{r.Intn(10) + 1, r.Intn(10) + 1, r.Intn(1000) + 1} }
	return []query{
		{"SELECT id, c FROM sbtest1 WHERE id IN " + in(10), ids(10)},
		{"SELECT id, c FROM sbtest1 WHERE id IN " + in(100), ids(100)},
		{"SELECT o, amount FROM orders WHERE code = ?", codes(1)},
		{"SELECT o, amount FROM orders WHERE code IN " + in(10), codes(10)},
		{"SELECT carrier, amount, ts FROM orders WHERE w = ? AND d = ? AND o = ?", order},
		{"SELECT id, c FROM sbtest1 WHERE k = ?", id(10000)},
		{"SELECT id FROM sbtest1 WHERE k = ?", id(10000)},
		{"SELECT o, carrier, ts FROM orders WHERE w = ? AND d = ? AND c = ? ORDER BY o DESC LIMIT 1",
			func(r *rand.Rand) []any { return []any{r.Intn(10) + 1, r.Intn(10) + 1, r.Intn(100) + 1} }},
		{"SELECT a.o, b.c FROM orders a JOIN sbtest1 b ON a.c = b.id WHERE a.w = ? AND a.d = ? AND a.o BETWEEN ? AND ?",
			func(r *rand.Rand) []any {
				o := r.Intn(990) + 1
				return []any{r.Intn(10) + 1, r.Intn(10) + 1, o, o + 9}
			}},
	}
}

func oltp(w int) []query {
	v := []query{}
	for i := 0; i < 10; i++ {
		v = append(v, query{"SELECT c FROM sbtest1 WHERE id=?", id(100000)})
	}
	return append(v, query{"SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?", rg(w)}, query{"SELECT SUM(k) FROM sbtest1 WHERE id BETWEEN ? AND ?", rg(w)},
		query{"SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c", rg(w)}, query{"SELECT DISTINCT c FROM sbtest1 WHERE id BETWEEN ? AND ? ORDER BY c", rg(w)})
}

var workloads = []workload{
	{"do1-ps", false, false, []query{{"DO 1", nil}}},
	{"cached-pg-ps", false, false, []query{{"SELECT c FROM cachet WHERE id = ?", id(100000)}}},
	{"cached-il-ps", false, false, []query{{"SELECT id, c FROM cachet WHERE k = ?", id(10000)}}},
	{"point-ps", false, false, []query{{"SELECT c FROM sbtest1 WHERE id=?", id(100000)}}},
	{"oltp-ro-ps", false, true, oltp(100)},
	{"oltp-ro-text10", true, true, oltp(10)},
	{"range10-text", true, false, []query{{"SELECT c FROM sbtest1 WHERE id BETWEEN ? AND ?", rg(10)}}},
	{"join-ps", false, false, []query{{"SELECT a.id, b.c FROM sbtest1 a JOIN sbtest1 b ON a.id=b.id WHERE a.id BETWEEN ? AND ? ORDER BY b.c LIMIT 20", rg(50)},
		{"SELECT k, COUNT(*) FROM sbtest1 WHERE id BETWEEN ? AND ? GROUP BY k", rg(100)}}},
	{"lookup-ps", false, false, lookups()},
	{"lookup-text", true, false, lookups()},
	// Large statements: the whole table in one statement. Without arguments they are executed
	// and their rows are read and dropped by the driver.
	{"scan-ps", false, false, []query{{"SELECT id, k, c FROM sbtest1 WHERE k > 5000", nil}}},
	{"sort-ps", false, false, []query{{"SELECT id, c FROM sbtest1 ORDER BY c", nil}}},
	{"agg-ps", false, false, []query{{"SELECT k, COUNT(*), SUM(id), MAX(c) FROM sbtest1 GROUP BY k", nil},
		{"SELECT COUNT(DISTINCT c) FROM sbtest1", nil}}},
	{"hashjoin-ps", false, false, []query{{"SELECT /*+ HASH_JOIN(a, b) */ COUNT(*), MAX(b.c) FROM sbtest1 a JOIN sbtest1 b ON a.k = b.id", nil}}},
	{"window-ps", false, false, []query{{"SELECT MAX(r) FROM (SELECT ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) r FROM sbtest1) t", nil}}},
}

func must(e error) {
	if e != nil {
		panic(e)
	}
}

func cpu(pid string) float64 {
	b, e := os.ReadFile("/proc/" + pid + "/stat")
	if e != nil {
		return 0
	}
	f := strings.Fields(string(b)[strings.LastIndex(string(b), ")")+2:])
	u, _ := strconv.ParseFloat(f[11], 64)
	s, _ := strconv.ParseFloat(f[12], 64)
	return (u + s) / 100
}

func open(port string, text bool, conns int) *sql.DB {
	db, e := sql.Open("mysql", "root@tcp(127.0.0.1:"+port+")/test?tls=false&interpolateParams="+strconv.FormatBool(text))
	must(e)
	db.SetMaxIdleConns(conns)
	return db
}

func prepare(port string) {
	db := open(port, true, 8)
	for _, t := range []string{"sbtest1", "cachet"} {
		_, e := db.Exec("CREATE TABLE " + t + " (id INT NOT NULL AUTO_INCREMENT, k INT NOT NULL DEFAULT 0, c CHAR(120) NOT NULL DEFAULT '', pad CHAR(60) NOT NULL DEFAULT '', PRIMARY KEY (id), KEY k_1 (k))")
		must(e)
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for a := w * 500; a < 100000; a += 4000 {
					var b strings.Builder
					b.WriteString("INSERT INTO " + t + " VALUES ")
					for i := a + 1; i <= a+500; i++ {
						if i > a+1 {
							b.WriteByte(',')
						}
						h := fmt.Sprintf("%011d", (i*7919)%99999999999)
						c := strings.TrimSuffix(strings.Repeat(h+"-", 10), "-")
						fmt.Fprintf(&b, "(%d,%d,'%s','%s')", i, (i-1)%10000+1, c, c[:59])
					}
					_, e := db.Exec(b.String())
					must(e)
				}
			}(w)
		}
		wg.Wait()
		_, e = db.Exec("ANALYZE TABLE " + t)
		must(e)
	}
	_, e := db.Exec("ALTER TABLE cachet CACHE")
	must(e)
	prepareOrders(db)
}

// prepareOrders fills orders: 10 warehouses (w) x 10 districts (d) x 1,000 orders (o).
func prepareOrders(db *sql.DB) {
	_, e := db.Exec("CREATE TABLE orders (w INT NOT NULL, d INT NOT NULL, o INT NOT NULL, c INT NOT NULL, carrier INT, code VARCHAR(32) NOT NULL, amount DECIMAL(12,2) NOT NULL, ts DATETIME NOT NULL, PRIMARY KEY (w, d, o) CLUSTERED, UNIQUE KEY code (code), KEY customer (w, d, c, o))")
	must(e)
	for a := 0; a < 100000; a += 1000 {
		var b strings.Builder
		b.WriteString("INSERT INTO orders VALUES ")
		for i := a; i < a+1000; i++ {
			if i > a {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "(%d,%d,%d,%d,%d,'%s',%d.%02d,'2026-01-%02d 10:%02d:00')",
				i/10000+1, i/1000%10+1, i%1000+1, i*37%100+1, i%10, code(i), i%5000, i%100, i%28+1, i%60)
		}
		_, e := db.Exec(b.String())
		must(e)
	}
	_, e = db.Exec("ANALYZE TABLE orders")
	must(e)
}

func bench(w workload, port, pid string, sec, conns, rate int) (us float64, qps int, p50, p99 float64) {
	db := open(port, w.text, conns)
	defer db.Close()
	lats := make([][]float64, conns)
	ctx := context.Background()
	phase := func(d time.Duration, keep bool) {
		var wg sync.WaitGroup
		for i := 0; i < conns; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				c, e := db.Conn(ctx)
				must(e)
				defer c.Close()
				st := map[string]*sql.Stmt{}
				if !w.text {
					for _, x := range w.qs {
						if st[x.sql] == nil {
							s, e := c.PrepareContext(ctx, x.sql)
							must(e)
							defer s.Close()
							st[x.sql] = s
						}
					}
				}
				r := rand.New(rand.NewSource(int64(i)))
				end := time.Now().Add(d)
				n := len(w.qs)
				if w.txn {
					n += 2
				}
				gap := time.Duration(0)
				if rate > 0 {
					gap = time.Second * time.Duration(conns*n) / time.Duration(rate)
				}
				next := time.Now().Add(time.Duration(r.Float64() * float64(gap)))
				for time.Now().Before(end) {
					if gap > 0 {
						time.Sleep(time.Until(next))
						next = next.Add(gap)
						if next.Before(time.Now()) {
							next = time.Now()
						}
					}
					one := func(f func() error) {
						s := time.Now()
						must(f())
						if keep {
							lats[i] = append(lats[i], float64(time.Since(s).Microseconds()))
						}
					}
					if w.txn {
						one(func() error { _, e := c.ExecContext(ctx, "BEGIN"); return e })
					}
					for _, x := range w.qs {
						var a []any
						if x.arg != nil {
							a = x.arg(r)
						}
						one(func() error {
							if x.arg == nil {
								_, e := st[x.sql].Exec()
								return e
							}
							var rs *sql.Rows
							var e error
							if w.text {
								rs, e = c.QueryContext(ctx, x.sql, a...)
							} else {
								rs, e = st[x.sql].Query(a...)
							}
							if e != nil {
								return e
							}
							for rs.Next() {
							}
							defer rs.Close()
							return rs.Err()
						})
					}
					if w.txn {
						one(func() error { _, e := c.ExecContext(ctx, "COMMIT"); return e })
					}
				}
			}(i)
		}
		wg.Wait()
	}
	phase(700*time.Millisecond, false)
	a := cpu(pid)
	phase(time.Duration(sec)*time.Second, true)
	b := cpu(pid)
	var l []float64
	for _, x := range lats {
		l = append(l, x...)
	}
	sort.Float64s(l)
	n := len(l)
	if n == 0 {
		fmt.Fprintf(os.Stderr, "\n%s on port %s: no statement finished within %d s\n", w.name, port, sec)
		os.Exit(1)
	}
	return (b - a) / float64(n) * 1e6, n / sec, l[n/2], l[n*99/100]
}

func main() {
	if os.Args[1] == "prepare" {
		prepare(os.Args[2])
		return
	}
	sec, _ := strconv.Atoi(os.Args[3])
	conns, _ := strconv.Atoi(os.Args[4])
	rate, _ := strconv.Atoi(os.Args[5])
	set := os.Args[2]
	for _, w := range workloads {
		if set != "all" && !strings.Contains(","+set+",", ","+w.name+",") {
			continue
		}
		fmt.Printf("%-15s c%d r%d", w.name, conns, rate)
		for _, t := range os.Args[6:] {
			f := strings.Split(t, "=")
			us, qps, p50, p99 := bench(w, f[1], f[2], sec, conns, rate)
			fmt.Printf(" | %s %.0fus %d/s p50 %.0f p99 %.0f", f[0], us, qps, p50, p99)
		}
		fmt.Println()
	}
}
