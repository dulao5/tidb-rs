// Go baseline for crates/parser/examples/bench.rs: TiDB's own parser (lex + parse + full AST)
// over the same corpus. Run through bench.sh, which builds it against a TiDB checkout.
// `restore` mode (restore.sh) records TiDB's Restore() text for a list of statements, `tables`
// mode the table names in their AST.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
)

type Case struct {
	Func   string `json:"func"`
	Line   int    `json:"line"`
	Src    string `json:"src"`
	Ok     bool   `json:"ok"`
	Window bool   `json:"window"`
	Mode   string `json:"mode"`
}

func load(path string) []Case {
	f, _ := os.Open(path)
	defer f.Close()
	var cs []Case
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		var c Case
		if json.Unmarshal(sc.Bytes(), &c) == nil && c.Mode != "" { // skips the provenance line
			cs = append(cs, c)
		}
	}
	return cs
}

// restore prints, for every non-empty line of path that does not start with '#', a JSON
// record {"src", "restore"} with TiDB's Restore() text of the statements (joined by "; ", as
// parser_test.go does), or {"src", "error"} when the line does not parse.
func restore(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	p := parser.New()
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		rec := map[string]string{"src": line}
		stmts, _, err := p.Parse(line, "", "")
		if err != nil {
			rec["error"] = err.Error()
		} else {
			var parts []string
			for _, st := range stmts {
				var sb strings.Builder
				if err := st.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)); err != nil {
					panic(err)
				}
				parts = append(parts, sb.String())
			}
			rec["restore"] = strings.Join(parts, "; ")
		}
		if err := enc.Encode(rec); err != nil {
			panic(err)
		}
	}
}

// tableNames visits a statement as visibleChecker (pkg/executor/show.go) and tableNameCollector
// (pkg/bindinfo/binding_match.go) do.
type tableNames struct{ names []string }

func (v *tableNames) Enter(in ast.Node) (ast.Node, bool) {
	if x, ok := in.(*ast.TableName); ok {
		v.names = append(v.names, x.Schema.L+"."+x.Name.L)
		return in, true
	}
	return in, false
}

func (*tableNames) Leave(in ast.Node) (ast.Node, bool) { return in, true }

// tables prints, for every statement line of path (as restore), a JSON record {"src", "tables"}
// with the sorted "schema.table" names of its AST. Lines that do not parse are left out.
func tables(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	p := parser.New()
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		st, err := p.ParseOneStmt(line, "", "")
		if err != nil {
			continue
		}
		v := &tableNames{names: []string{}}
		st.Accept(v)
		sort.Strings(v.names)
		if err := enc.Encode(map[string]any{"src": line, "tables": v.names}); err != nil {
			panic(err)
		}
	}
}

func main() {
	if os.Args[1] == "tables" {
		tables(os.Args[2])
		return
	}
	if os.Args[1] == "restore" {
		restore(os.Args[2])
		return
	}
	cases := load(os.Args[2])
	p := parser.New()
	switch os.Args[1] {
	case "errors": // print TiDB's error for given line numbers (from stdin)
		want := map[int]bool{}
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			var n int
			fmt.Sscan(sc.Text(), &n)
			want[n] = true
		}
		for _, c := range cases {
			if !want[c.Line] {
				continue
			}
			p.EnableWindowFunc(c.Window)
			_, _, err := p.Parse(c.Src, "", "")
			msg := "<nil>"
			if err != nil {
				msg = strings.ReplaceAll(err.Error(), "\n", " ")
			}
			fmt.Printf("%d\t%s\n", c.Line, msg)
		}
	case "bench":
		var sel []Case
		bytes := 0
		for _, c := range cases {
			if c.Mode == "default" && c.Ok {
				p.EnableWindowFunc(c.Window)
				if _, _, err := p.Parse(c.Src, "", ""); err == nil {
					sel = append(sel, c)
					bytes += len(c.Src)
				}
			}
		}
		t0 := time.Now()
		n := 0
		for time.Since(t0) < 3*time.Second {
			for _, c := range sel {
				p.EnableWindowFunc(c.Window)
				p.Parse(c.Src, "", "")
			}
			n++
		}
		dt := time.Since(t0).Seconds()
		fmt.Printf("go tidb parser (lex+parse+AST): %d stmts, %.0f stmts/s, %.1f MB/s\n", len(sel), float64(n*len(sel))/dt, float64(n*bytes)/dt/1e6)
	}
}
