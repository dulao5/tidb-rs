// N6 step 3 (tidb-rs specs/exceptions/N6-hashagg/spec.md §6.3 P1): the Go reference for
// crates/executor/src/aggregate/tests.rs `hashagg_bench`, the same data shape. Copied into
// pkg/executor of the pinned v8.5.8 tree through `go test -overlay` by tools/bench/hashagg/p1.sh
// (the reference tree is read-only and not modified).
//
// 10^6 rows of (v DOUBLE, g) with g = i % NDV (BIGINT, or a 16-byte string utf8mb4_bin
// "key-%012d"), SUM(v) + FIRST_ROW(v) GROUP BY g, concurrency 1 (unparallel) and 5 (5 partial,
// 5 final). Prints the same line format as hashagg_bench: median [min,max] of process CPU
// (getrusage) and wall per run.

package executor

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/aggregate"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/executor/internal/testutil"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
)

func hashAggBenchList(name, def string) []string {
	v := os.Getenv(name)
	if v == "" {
		v = def
	}
	return strings.Split(v, ",")
}

func hashAggBenchCPU() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e6
}

func hashAggBenchMedian(v []float64) (float64, float64, float64) {
	sort.Float64s(v)
	return v[len(v)/2], v[0], v[len(v)-1]
}

func TestHashAggBench(t *testing.T) {
	if os.Getenv("HASHAGG_GO_BENCH") == "" {
		t.Skip("set HASHAGG_GO_BENCH=1")
	}
	const rows = 1000000
	runs, _ := strconv.Atoi(hashAggBenchList("HASHAGG_BENCH_RUNS", "7")[0])
	for _, key := range hashAggBenchList("HASHAGG_BENCH_KEYS", "int,str") {
		for _, ndvS := range hashAggBenchList("HASHAGG_BENCH_NDV", "10,1000,100000,1000000") {
			ndv, _ := strconv.Atoi(ndvS)
			for _, concS := range hashAggBenchList("HASHAGG_BENCH_CONC", "1,5") {
				conc, _ := strconv.Atoi(concS)
				ctx := mock.NewContext()
				ctx.GetSessionVars().InitChunkSize = variable.DefInitChunkSize
				ctx.GetSessionVars().MaxChunkSize = variable.DefMaxChunkSize
				for _, v := range []string{variable.TiDBHashAggFinalConcurrency, variable.TiDBHashAggPartialConcurrency} {
					if err := ctx.GetSessionVars().SetSystemVar(v, strconv.Itoa(conc)); err != nil {
						t.Fatal(err)
					}
				}
				keyTp := types.NewFieldType(mysql.TypeLonglong)
				if key == "str" {
					// VAR_STRING: the only string type the mock data source appends; the key's
					// encoding and collation are those of hashagg_bench's VARCHAR.
					keyTp = types.NewFieldType(mysql.TypeVarString)
					keyTp.SetFlen(16)
					keyTp.SetCharset("utf8mb4")
					keyTp.SetCollate("utf8mb4_bin")
				}
				cols := []*expression.Column{
					{Index: 0, RetType: types.NewFieldType(mysql.TypeDouble)},
					{Index: 1, RetType: keyTp},
				}
				vs := make([]any, rows)
				ks := make([]any, rows)
				for i := 0; i < rows; i++ {
					vs[i] = float64(i)
					if key == "str" {
						ks[i] = fmt.Sprintf("key-%012d", i%ndv)
					} else {
						ks[i] = int64(i % ndv)
					}
				}
				src := testutil.BuildMockDataSource(testutil.MockDataSourceParameters{
					DataSchema: expression.NewSchema(cols...),
					Ndvs:       []int{-2, -2}, // the rows as given
					Datums:     [][]any{vs, ks},
					Rows:       rows,
					Ctx:        ctx,
				})
				var walls, cpus []float64
				for r := 0; r < runs; r++ {
					sum, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{cols[0]}, false)
					if err != nil {
						t.Fatal(err)
					}
					first, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), ast.AggFuncFirstRow, []expression.Expression{cols[0]}, false)
					if err != nil {
						t.Fatal(err)
					}
					out := expression.NewSchema(
						&expression.Column{Index: 0, RetType: sum.RetTp},
						&expression.Column{Index: 1, RetType: first.RetTp},
					)
					e := buildHashAggExecutor(ctx, src, out, []*aggregation.AggFuncDesc{sum, first}, []expression.Expression{cols[1]})
					if conc == 1 {
						if !e.(*aggregate.HashAggExec).IsUnparallelExec {
							t.Fatal("concurrency 1 must be unparallel")
						}
					}
					src.PrepareChunks()
					chk := exec.NewFirstChunk(e)
					bg := context.Background()
					c0 := hashAggBenchCPU()
					t0 := time.Now()
					if err := e.Open(bg); err != nil {
						t.Fatal(err)
					}
					groups := 0
					for {
						if err := e.Next(bg, chk); err != nil {
							t.Fatal(err)
						}
						if chk.NumRows() == 0 {
							break
						}
						groups += chk.NumRows()
					}
					walls = append(walls, float64(time.Since(t0).Nanoseconds())/1e6)
					cpus = append(cpus, hashAggBenchCPU()-c0)
					if err := e.Close(); err != nil {
						t.Fatal(err)
					}
					if groups != ndv {
						t.Fatalf("groups %d != ndv %d", groups, ndv)
					}
				}
				c, cmin, cmax := hashAggBenchMedian(cpus)
				w, wmin, wmax := hashAggBenchMedian(walls)
				fmt.Printf("hashagg_bench key=%s ndv=%7d conc=%d kernel=go cpu=%9.2fms [%.2f,%.2f] wall=%9.2fms [%.2f,%.2f] runs=%d\n",
					key, ndv, conc, c, cmin, cmax, w, wmin, wmax, runs)
			}
		}
	}
}
