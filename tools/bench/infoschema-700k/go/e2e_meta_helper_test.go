package driver_test

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/store/driver"
	"github.com/pingcap/tidb/pkg/structure"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const ddlGlobalSchemaVersionKey = "/tidb/ddl/global_schema_version"

func envStr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			panic(fmt.Sprintf("invalid %s=%q: %v", k, v, err))
		}
		return n
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			panic(fmt.Sprintf("invalid %s=%q: %v", k, v, err))
		}
		return f
	}
	return def
}

func openTiKV(t *testing.T, pdAddr string) kv.Storage {
	t.Helper()
	var d driver.TiKVDriver
	store, err := d.Open("tikv://" + pdAddr)
	if err != nil {
		t.Fatalf("open tikv://%s: %v", pdAddr, err)
	}
	return store
}

// updateEtcdGlobalSchemaVersionWithClient performs a monotonic CAS update on
// `/tidb/ddl/global_schema_version` using an existing etcd client so it never downgrades
// a concurrent DDL version.
func updateEtcdGlobalSchemaVersionWithClient(cli *clientv3.Client, newVer int64) error {
	newVal := strconv.FormatInt(newVer, 10)
	for attempt := 0; attempt < 16; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := cli.Get(ctx, ddlGlobalSchemaVersionKey)
		cancel()
		if err != nil {
			return fmt.Errorf("etcd get %s: %w", ddlGlobalSchemaVersionKey, err)
		}
		if len(resp.Kvs) == 0 {
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			txnResp, err := cli.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(ddlGlobalSchemaVersionKey), "=", 0)).
				Then(clientv3.OpPut(ddlGlobalSchemaVersionKey, newVal)).
				Commit()
			cancel()
			if err != nil {
				return fmt.Errorf("etcd create %s: %w", ddlGlobalSchemaVersionKey, err)
			}
			if txnResp.Succeeded {
				return nil
			}
			continue
		}
		kvItem := resp.Kvs[0]
		curVer, _ := strconv.ParseInt(string(kvItem.Value), 10, 64)
		if curVer >= newVer {
			return nil
		}
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		txnResp, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(ddlGlobalSchemaVersionKey), "=", kvItem.ModRevision)).
			Then(clientv3.OpPut(ddlGlobalSchemaVersionKey, newVal)).
			Commit()
		cancel()
		if err != nil {
			return fmt.Errorf("etcd cas %s: %w", ddlGlobalSchemaVersionKey, err)
		}
		if txnResp.Succeeded {
			return nil
		}
	}
	return fmt.Errorf("etcd cas %s failed after retries", ddlGlobalSchemaVersionKey)
}

func commitFullReloadDiffWithClient(ctx context.Context, store kv.Storage, cli *clientv3.Client) (int64, error) {
	var schemaVer int64
	err := kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		ver, err := m.GenSchemaVersion()
		if err != nil {
			return err
		}
		diff := &model.SchemaDiff{
			Version:             ver,
			Type:                model.ActionCreateTable,
			RegenerateSchemaMap: true,
		}
		if err := m.SetSchemaDiff(diff); err != nil {
			return err
		}
		schemaVer = ver
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("commit full-reload diff: %w", err)
	}
	if err := updateEtcdGlobalSchemaVersionWithClient(cli, schemaVer); err != nil {
		return schemaVer, err
	}
	return schemaVer, nil
}

func commitFullReloadDiff(ctx context.Context, store kv.Storage, pdAddr string) (int64, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(pdAddr, ","),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return 0, fmt.Errorf("etcd dial %s: %w", pdAddr, err)
	}
	defer func() { _ = cli.Close() }()
	return commitFullReloadDiffWithClient(ctx, store, cli)
}

func loadTemplates(ctx context.Context, store kv.Storage, tplDBName string) (*model.TableInfo, *model.TableInfo, error) {
	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return nil, nil, err
	}
	snap := store.GetSnapshot(ver)
	r := meta.NewReader(snap)
	dbs, err := r.ListDatabases()
	if err != nil {
		return nil, nil, err
	}
	var tplDB *model.DBInfo
	for _, db := range dbs {
		if strings.EqualFold(db.Name.L, tplDBName) {
			tplDB = db
			break
		}
	}
	if tplDB == nil {
		return nil, nil, fmt.Errorf("template database %q not found", tplDBName)
	}
	tables, err := r.ListTables(ctx, tplDB.ID)
	if err != nil {
		return nil, nil, err
	}
	var regularTpl, partTpl *model.TableInfo
	for _, tbl := range tables {
		switch tbl.Name.L {
		case "tpl_regular":
			regularTpl = tbl
		case "tpl_part":
			partTpl = tbl
		}
	}
	if regularTpl == nil {
		return nil, nil, fmt.Errorf("template table %s.tpl_regular not found", tplDBName)
	}
	if partTpl == nil {
		return nil, nil, fmt.Errorf("template table %s.tpl_part not found", tplDBName)
	}
	return regularTpl, partTpl, nil
}

func countExistingSeeded(ctx context.Context, store kv.Storage, dbPrefix string) (int, int, error) {
	ver, err := store.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return 0, 0, err
	}
	snap := store.GetSnapshot(ver)
	r := meta.NewReader(snap)
	dbs, err := r.ListDatabases()
	if err != nil {
		return 0, 0, err
	}
	matchedDBs := 0
	var sampleDBID int64
	for _, db := range dbs {
		if strings.HasPrefix(db.Name.L, dbPrefix) {
			matchedDBs++
			if sampleDBID == 0 {
				sampleDBID = db.ID
			}
		}
	}
	if matchedDBs == 0 {
		return 0, 0, nil
	}
	sampleTables, err := r.ListSimpleTables(sampleDBID)
	if err != nil {
		return matchedDBs, 0, err
	}
	return matchedDBs, len(sampleTables), nil
}

func runSeed(t *testing.T, pdAddr string) {
	t.Helper()
	numTables := envInt("IS_E2E_TABLES", 1000)
	numDBs := envInt("IS_E2E_DBS", 10)
	batchSize := envInt("IS_E2E_BATCH", 250)
	workers := envInt("IS_E2E_WORKERS", 16)
	tplDBName := envStr("IS_E2E_TPL_DB", "e2e_tpl")
	dbPrefix := envStr("IS_E2E_DB_PREFIX", "e2e_db_")

	if numDBs <= 0 || numTables <= 0 {
		t.Fatalf("invalid tables=%d dbs=%d", numTables, numDBs)
	}
	if batchSize <= 0 {
		batchSize = 250
	}
	if workers <= 0 {
		workers = 8
	}

	ctx := context.Background()
	store := openTiKV(t, pdAddr)
	defer func() { _ = store.Close() }()

	t0 := time.Now()
	existingDBs, sampleCnt, err := countExistingSeeded(ctx, store, dbPrefix)
	if err != nil {
		t.Fatalf("check existing seeded: %v", err)
	}
	expectedPerDB := numTables / numDBs
	if existingDBs >= numDBs && sampleCnt >= expectedPerDB {
		out := map[string]any{
			"cmd":            "seed",
			"already_seeded": true,
			"dbs":            existingDBs,
			"sample_tables":  sampleCnt,
			"elapsed_s":      time.Since(t0).Seconds(),
		}
		b, _ := json.Marshal(out)
		fmt.Printf("E2E_META_JSON %s\n", b)
		return
	}

	regularTpl, partTpl, err := loadTemplates(ctx, store, tplDBName)
	if err != nil {
		t.Fatalf("load templates: %v", err)
	}
	partCount := 0
	if partTpl.Partition != nil {
		partCount = len(partTpl.Partition.Definitions)
	}

	// Count total global IDs needed: DBs + tables + partition definitions for 1% partitioned tables.
	numPartTables := 0
	for i := 0; i < numTables; i++ {
		if i%100 == 0 && partCount > 0 {
			numPartTables++
		}
	}
	totalIDs := numDBs + numTables + numPartTables*partCount

	var allIDs []int64
	err = kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		ids, err := m.GenGlobalIDs(totalIDs)
		if err != nil {
			return err
		}
		allIDs = ids
		return nil
	})
	if err != nil {
		t.Fatalf("allocate %d global IDs: %v", totalIDs, err)
	}

	idIdx := 0
	dbIDs := make([]int64, numDBs)
	for d := 0; d < numDBs; d++ {
		dbIDs[d] = allIDs[idIdx]
		idIdx++
	}

	// Create all databases in small transactions via official meta.Mutator.CreateDatabase.
	for start := 0; start < numDBs; start += 50 {
		end := start + 50
		if end > numDBs {
			end = numDBs
		}
		err := kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			for d := start; d < end; d++ {
				dbName := fmt.Sprintf("%s%03d", dbPrefix, d)
				dbInfo := &model.DBInfo{
					ID:      dbIDs[d],
					Name:    pmodel.NewCIStr(dbName),
					Charset: "utf8mb4",
					Collate: "utf8mb4_bin",
					State:   model.StatePublic,
				}
				if err := m.CreateDatabase(dbInfo); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("create databases [%d:%d]: %v", start, end, err)
		}
	}

	type tableTask struct {
		dbID    int64
		tableID int64
		partIDs []int64
		name    string
		isPart  bool
	}
	type batchJob struct {
		dbID  int64
		tasks []tableTask
	}

	// Build deterministic table assignments matching S1: 10% mixed-case, 1% partitioned.
	perDB := make([][]tableTask, numDBs)
	for i := 0; i < numTables; i++ {
		d := i % numDBs
		tid := allIDs[idIdx]
		idIdx++
		isPart := (i%100 == 0) && partCount > 0
		var pids []int64
		if isPart {
			pids = allIDs[idIdx : idIdx+partCount]
			idIdx += partCount
		}
		var name string
		if i%10 == 0 {
			name = fmt.Sprintf("Tbl_%06d", i)
		} else {
			name = fmt.Sprintf("tbl_%06d", i)
		}
		perDB[d] = append(perDB[d], tableTask{
			dbID:    dbIDs[d],
			tableID: tid,
			partIDs: pids,
			name:    name,
			isPart:  isPart,
		})
	}

	jobCh := make(chan batchJob, workers*4)
	go func() {
		for d := 0; d < numDBs; d++ {
			list := perDB[d]
			for start := 0; start < len(list); start += batchSize {
				end := start + batchSize
				if end > len(list) {
					end = len(list)
				}
				jobCh <- batchJob{dbID: dbIDs[d], tasks: list[start:end]}
			}
		}
		close(jobCh)
	}()

	var written atomic.Int64
	var firstErr atomic.Value
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			regCopy := regularTpl.Clone()
			partCopy := partTpl.Clone()
			for job := range jobCh {
				if firstErr.Load() != nil {
					return
				}
				dbKey := meta.DBkey(job.dbID)
				type kvEntry struct {
					tableKey []byte
					val      []byte
				}
				entries := make([]kvEntry, 0, len(job.tasks))
				for _, task := range job.tasks {
					var tpl *model.TableInfo
					if task.isPart {
						tpl = partCopy
					} else {
						tpl = regCopy
					}
					tpl.ID = task.tableID
					tpl.DBID = task.dbID
					tpl.Name = pmodel.NewCIStr(task.name)
					if task.isPart && tpl.Partition != nil {
						for pi, pid := range task.partIDs {
							tpl.Partition.Definitions[pi].ID = pid
						}
					}
					data, err := json.Marshal(tpl)
					if err != nil {
						firstErr.CompareAndSwap(nil, fmt.Errorf("marshal table %d: %w", task.tableID, err))
						return
					}
					entries = append(entries, kvEntry{
						tableKey: meta.TableKey(task.tableID),
						val:      data,
					})
				}

				err := kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
					s := structure.NewStructure(txn, txn, []byte("m"))
					for _, e := range entries {
						dataKey, _ := s.EncodeHashAutoIDKeyValue(dbKey, e.tableKey, 0)
						if err := txn.Set(dataKey, e.val); err != nil {
							return err
						}
					}
					return nil
				})
				if err != nil {
					firstErr.CompareAndSwap(nil, fmt.Errorf("commit batch db=%d: %w", job.dbID, err))
					return
				}
				n := written.Add(int64(len(entries)))
				if n%50000 < int64(len(entries)) && n >= 50000 {
					fmt.Fprintf(os.Stderr, "[e2e-seed] seeded %d/%d tables (%.1fs)\n",
						n, numTables, time.Since(t0).Seconds())
				}
			}
		}()
	}
	wg.Wait()
	if v := firstErr.Load(); v != nil {
		t.Fatalf("seed failed: %v", v)
	}

	schemaVer, err := commitFullReloadDiff(ctx, store, pdAddr)
	if err != nil {
		t.Fatalf("publish final schema diff: %v", err)
	}

	out := map[string]any{
		"cmd":              "seed",
		"already_seeded":   false,
		"tables":           numTables,
		"dbs":              numDBs,
		"partition_tables": numPartTables,
		"schema_ver":       schemaVer,
		"elapsed_s":        time.Since(t0).Seconds(),
	}
	b, _ := json.Marshal(out)
	fmt.Printf("E2E_META_JSON %s\n", b)
}

func runTriggerReload(t *testing.T, pdAddr string) {
	t.Helper()
	ctx := context.Background()
	store := openTiKV(t, pdAddr)
	defer func() { _ = store.Close() }()

	t0 := time.Now()
	schemaVer, err := commitFullReloadDiff(ctx, store, pdAddr)
	if err != nil {
		t.Fatalf("trigger reload: %v", err)
	}
	out := map[string]any{
		"cmd":        "trigger-reload",
		"schema_ver": schemaVer,
		"elapsed_ms": float64(time.Since(t0).Microseconds()) / 1000.0,
	}
	b, _ := json.Marshal(out)
	fmt.Printf("E2E_META_JSON %s\n", b)
}

// runReloadDaemon keeps a single persistent TiKV + etcd client alive across all reload triggers,
// avoiding per-reload process startup overhead and CPU contention on the benchmark host.
func runReloadDaemon(t *testing.T, pdAddr string) {
	t.Helper()
	ctx := context.Background()
	store := openTiKV(t, pdAddr)
	defer func() { _ = store.Close() }()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(pdAddr, ","),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("etcd dial %s: %v", pdAddr, err)
	}
	defer func() { _ = cli.Close() }()

	readyLine, _ := json.Marshal(map[string]any{"ready": true, "pid": os.Getpid()})
	fmt.Printf("E2E_DAEMON_JSON %s\n", readyLine)

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		cmd := strings.TrimSpace(scanner.Text())
		if cmd == "" {
			continue
		}
		if cmd == "QUIT" {
			break
		}
		if cmd == "TRIGGER" {
			t0 := time.Now()
			ver, err := commitFullReloadDiffWithClient(ctx, store, cli)
			resp := map[string]any{
				"ok":         err == nil,
				"schema_ver": ver,
				"elapsed_ms": float64(time.Since(t0).Microseconds()) / 1000.0,
			}
			if err != nil {
				resp["error"] = err.Error()
			}
			b, _ := json.Marshal(resp)
			fmt.Printf("E2E_DAEMON_JSON %s\n", b)
		}
	}
}

// ---------------------------------------------------------------------------
// Native Go database/sql load client (eliminates Python/pymysql client CPU floor)
// ---------------------------------------------------------------------------

type querySample struct {
	startNs int64
	endNs   int64
	kind    uint8 // 0=do1, 1=cold, 2=point, 3=range
}

type latSummary struct {
	Count  int      `json:"count"`
	P50Ms  *float64 `json:"p50_ms"`
	P95Ms  *float64 `json:"p95_ms"`
	P99Ms  *float64 `json:"p99_ms"`
	P999Ms *float64 `json:"p999_ms"`
	MaxMs  *float64 `json:"max_ms"`
}

func round4(v float64) float64 {
	return math.Round(v*10000) / 10000
}

func summarizeSamples(vals []float64) latSummary {
	if len(vals) == 0 {
		return latSummary{}
	}
	sort.Float64s(vals)
	pct := func(q float64) *float64 {
		idx := int(math.Ceil(q*float64(len(vals)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(vals) {
			idx = len(vals) - 1
		}
		v := round4(vals[idx])
		return &v
	}
	mx := round4(vals[len(vals)-1])
	return latSummary{
		Count:  len(vals),
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		P999Ms: pct(0.999),
		MaxMs:  &mx,
	}
}

func rusageCPUSecs() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	u := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
	s := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
	return u + s
}

func seededTableRef(idx, numDBs int) string {
	d := idx % numDBs
	if idx%10 == 0 {
		return fmt.Sprintf("e2e_db_%03d.Tbl_%06d", d, idx)
	}
	return fmt.Sprintf("e2e_db_%03d.tbl_%06d", d, idx)
}

// workerSeed derives a deterministic PRNG seed for a load-client worker.
// When seedSalt is non-empty (two-phase cold/stabilization/steady runs), a 64-bit
// domain-separated FNV-1a hash mixes (regime, seedSalt, wid, record) so no two
// phases, stabilization windows, or workers share or collide on a table sequence,
// while both engines receive the exact same sequence for the same salt.
func workerSeed(regime, seedSalt string, wid int, record bool) int64 {
	if seedSalt == "" {
		seed := int64(100000 + wid*997 + len(regime)*31)
		if !record {
			seed += 77777
		}
		return seed
	}
	h := fnv.New64a()
	mode := "rec"
	if !record {
		mode = "warm"
	}
	_, _ = fmt.Fprintf(h, "e2e-seed-v2\x00%s\x00%s\x00%d\x00%s", regime, seedSalt, wid, mode)
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

func readSelfCPUsAllowed() string {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "Cpus_allowed_list:") {
			return strings.TrimSpace(strings.TrimPrefix(line, "Cpus_allowed_list:"))
		}
	}
	return ""
}

// writeFileAtomic writes data to a temporary sibling file and atomically renames it into place
// so readers polling for path existence never observe an empty or half-written file.
func writeFileAtomic(path string, data []byte) error {
	tmp := fmt.Sprintf("%s.tmp.%d", path, os.Getpid())
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func runLoadClient(t *testing.T) {
	t.Helper()
	host := envStr("IS_E2E_HOST", "127.0.0.1")
	port := envInt("IS_E2E_PORT", 4000)
	regime := envStr("IS_E2E_REGIME", "steady_point")
	readers := envInt("IS_E2E_READERS", 8)
	durationS := envFloat("IS_E2E_DURATION_S", 10.0)
	warmupS := envFloat("IS_E2E_WARMUP_S", 0.0)
	tables := envInt("IS_E2E_TABLES", 1000)
	dbs := envInt("IS_E2E_DBS", 10)
	hotTables := envInt("IS_E2E_HOT_TABLES", 16)
	rowsPerTable := envInt("IS_E2E_ROWS_PER_TABLE", 2000)
	rangeWidth := envInt("IS_E2E_RANGE_WIDTH", 50)
	coldWarmupTables := envInt("IS_E2E_COLD_WARMUP_TABLES", 0)
	zipfS := envFloat("IS_E2E_ZIPF_S", 1.05)
	resultFile := envStr("IS_E2E_RESULT_FILE", "")
	readySignalFile := envStr("IS_E2E_READY_SIGNAL_FILE", "")
	goSignalFile := envStr("IS_E2E_GO_SIGNAL_FILE", "")
	startSignalFile := envStr("IS_E2E_START_SIGNAL_FILE", "")
	seedSalt := envStr("IS_E2E_SEED_SALT", "")

	dsn := fmt.Sprintf("root@tcp(%s:%d)/e2e_work?timeout=30s&readTimeout=60s&writeTimeout=30s&interpolateParams=true", host, port)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(readers + 4)
	db.SetMaxIdleConns(readers + 4)
	db.SetConnMaxLifetime(0)

	ctx := context.Background()
	conns := make([]*sql.Conn, readers)
	for i := 0; i < readers; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("open worker conn %d: %v", i, err)
		}
		conns[i] = c
		defer func(cn *sql.Conn) { _ = cn.Close() }(c)
	}

	// Optional cold-set warmup (explicitly documented; 0 = cold start).
	if coldWarmupTables > 0 && (regime == "cold_uniform" || regime == "cold_zipf") {
		limit := coldWarmupTables
		if limit > tables {
			limit = tables
		}
		var wwg sync.WaitGroup
		var nextIdx atomic.Int64
		for w := 0; w < readers; w++ {
			wwg.Add(1)
			go func(cn *sql.Conn) {
				defer wwg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= limit {
						return
					}
					q := "SELECT id FROM " + seededTableRef(idx, dbs) + " WHERE id = 1"
					rows, err := cn.QueryContext(ctx, q)
					if err == nil {
						for rows.Next() {
						}
						_ = rows.Close()
					}
				}
			}(conns[w])
		}
		wwg.Wait()
	}

	// Warm up hot tables for non-cold regimes so plan/table lookup path is hot.
	if regime != "baseline_do1" && regime != "cold_uniform" && regime != "cold_zipf" {
		for tIdx := 0; tIdx < hotTables; tIdx++ {
			q := fmt.Sprintf("SELECT id, k, c, pad FROM e2e_work.t_%d WHERE id = 1", tIdx)
			rows, err := conns[0].QueryContext(ctx, q)
			if err != nil {
				t.Fatalf("warm hot table %d: %v", tIdx, err)
			}
			for rows.Next() {
			}
			_ = rows.Close()
		}
	}

	maxRangeLo := rowsPerTable - rangeWidth
	if maxRangeLo < 1 {
		maxRangeLo = 1
	}

	runPhase := func(dur time.Duration, record bool) ([][]querySample, int64, string, float64, float64, time.Time) {
		perWorker := make([][]querySample, readers)
		var errCnt atomic.Int64
		var firstErr atomic.Value
		var startWG sync.WaitGroup
		var doneWG sync.WaitGroup
		startCh := make(chan struct{})
		var stopFlag atomic.Bool

		cpu0 := rusageCPUSecs()
		var t0 time.Time

		for w := 0; w < readers; w++ {
			startWG.Add(1)
			doneWG.Add(1)
			go func(wid int, cn *sql.Conn) {
				defer doneWG.Done()
				seed := workerSeed(regime, seedSalt, wid, record)
				rng := rand.New(rand.NewSource(seed))
				var zipf *rand.Zipf
				if tables > 1 {
					zipf = rand.NewZipf(rng, zipfS, 1.0, uint64(tables-1))
				}
				var samples []querySample
				if record {
					samples = make([]querySample, 0, 8192)
				}
				var (
					idVal      int64
					kVal       int64
					cVal       string
					padVal     string
				)
				startWG.Done()
				<-startCh
				for !stopFlag.Load() {
					var kind uint8
					var q string
					var expectRows int
					if !record && (regime == "cold_uniform" || regime == "cold_zipf") {
						// Warm up DB connections and scheduler without populating InfoSchema v2 cache.
						kind = 0
						q = "DO 1"
						expectRows = -1
					} else {
						switch regime {
						case "baseline_do1":
							kind = 0
							q = "DO 1"
							expectRows = -1
						case "cold_uniform":
							kind = 1
							idx := rng.Intn(tables)
							q = "SELECT id FROM " + seededTableRef(idx, dbs) + " WHERE id = 1"
							expectRows = 0
						case "cold_zipf":
							kind = 1
							var idx int
							if zipf != nil {
								idx = int(zipf.Uint64())
							}
							q = "SELECT id FROM " + seededTableRef(idx, dbs) + " WHERE id = 1"
							expectRows = 0
						case "steady_point":
							kind = 2
							tIdx := rng.Intn(hotTables)
							rid := rng.Intn(rowsPerTable) + 1
							q = fmt.Sprintf("SELECT id, k, c, pad FROM e2e_work.t_%d WHERE id = %d", tIdx, rid)
							expectRows = 1
						case "steady_range":
							kind = 3
							tIdx := rng.Intn(hotTables)
							lo := rng.Intn(maxRangeLo) + 1
							hi := lo + rangeWidth - 1
							q = fmt.Sprintf("SELECT id, k, c, pad FROM e2e_work.t_%d WHERE id BETWEEN %d AND %d ORDER BY id", tIdx, lo, hi)
							expectRows = rangeWidth
						default:
							// concurrent_ddl / concurrent_reload_ddl: 50/50 hot point + range
							tIdx := rng.Intn(hotTables)
							if rng.Intn(2) == 0 {
								kind = 2
								rid := rng.Intn(rowsPerTable) + 1
								q = fmt.Sprintf("SELECT id, k, c, pad FROM e2e_work.t_%d WHERE id = %d", tIdx, rid)
								expectRows = 1
							} else {
								kind = 3
								lo := rng.Intn(maxRangeLo) + 1
								hi := lo + rangeWidth - 1
								q = fmt.Sprintf("SELECT id, k, c, pad FROM e2e_work.t_%d WHERE id BETWEEN %d AND %d ORDER BY id", tIdx, lo, hi)
								expectRows = rangeWidth
							}
						}
					}

					sNs := time.Since(t0).Nanoseconds()
					var qErr error
					if expectRows < 0 {
						_, qErr = cn.ExecContext(ctx, q)
					} else {
						rows, err := cn.QueryContext(ctx, q)
						if err != nil {
							qErr = err
						} else {
							cnt := 0
							for rows.Next() {
								if expectRows == 0 {
									if err := rows.Scan(&idVal); err != nil {
										qErr = err
										break
									}
								} else {
									if err := rows.Scan(&idVal, &kVal, &cVal, &padVal); err != nil {
										qErr = err
										break
									}
								}
								cnt++
							}
							if qErr == nil {
								qErr = rows.Err()
							}
							_ = rows.Close()
							if qErr == nil && cnt != expectRows {
								qErr = fmt.Errorf("expected %d rows for %s, got %d", expectRows, q, cnt)
							}
						}
					}
					eNs := time.Since(t0).Nanoseconds()
					if qErr != nil {
						errCnt.Add(1)
						firstErr.CompareAndSwap(nil, qErr.Error())
						continue
					}
					if record {
						samples = append(samples, querySample{startNs: sNs, endNs: eNs, kind: kind})
					}
				}
				if record {
					perWorker[wid] = samples
				}
			}(w, conns[w])
		}

		startWG.Wait()
		if record && readySignalFile != "" {
			if err := writeFileAtomic(readySignalFile, []byte("ready\n")); err != nil {
				t.Fatalf("write ready signal file %s: %v", readySignalFile, err)
			}
			if goSignalFile != "" {
				for {
					if _, err := os.Stat(goSignalFile); err == nil {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
		}
		cpu0 = rusageCPUSecs()
		t0 = time.Now()
		if record && startSignalFile != "" {
			if err := writeFileAtomic(startSignalFile, []byte(fmt.Sprintf("%d\n", t0.UnixNano()))); err != nil {
				t.Fatalf("write start signal file %s: %v", startSignalFile, err)
			}
		}
		close(startCh)
		time.Sleep(dur)
		stopFlag.Store(true)
		doneWG.Wait()
		elapsedS := time.Since(t0).Seconds()
		cpuS := rusageCPUSecs() - cpu0

		var sampleErr string
		if v := firstErr.Load(); v != nil {
			sampleErr = v.(string)
		}
		return perWorker, errCnt.Load(), sampleErr, elapsedS, cpuS, t0
	}

	if warmupS > 0 {
		runPhase(time.Duration(warmupS*float64(time.Second)), false)
	}

	perWorker, totalErrors, sampleErr, elapsedS, cpuS, t0 := runPhase(time.Duration(durationS*float64(time.Second)), true)

	totalCount := 0
	for _, s := range perWorker {
		totalCount += len(s)
	}
	do1Ms := make([]float64, 0)
	coldMs := make([]float64, 0)
	pointMs := make([]float64, 0)
	rangeMs := make([]float64, 0)
	combMs := make([]float64, 0, totalCount)
	endTimes := make([]int64, 0, totalCount)

	numBuckets := int(math.Ceil(elapsedS*10.0)) + 1
	if numBuckets < 1 {
		numBuckets = 1
	}
	timeline100ms := make([]int, numBuckets)

	for _, ws := range perWorker {
		for _, sm := range ws {
			lat := float64(sm.endNs-sm.startNs) / 1e6
			combMs = append(combMs, lat)
			endTimes = append(endTimes, sm.endNs)
			switch sm.kind {
			case 0:
				do1Ms = append(do1Ms, lat)
			case 1:
				coldMs = append(coldMs, lat)
			case 2:
				pointMs = append(pointMs, lat)
			case 3:
				rangeMs = append(rangeMs, lat)
			}
			bIdx := int(sm.endNs / 100_000_000)
			if bIdx >= 0 && bIdx < len(timeline100ms) {
				timeline100ms[bIdx]++
			}
		}
	}

	// Global no-completion stall window across all readers.
	var globalMaxStallMs float64
	var globalMaxStallAtS float64
	durNs := int64(elapsedS * 1e9)
	if len(endTimes) == 0 {
		globalMaxStallMs = round4(elapsedS * 1000.0)
	} else {
		sort.Slice(endTimes, func(i, j int) bool { return endTimes[i] < endTimes[j] })
		maxGap := endTimes[0]
		maxAt := int64(0)
		for i := 1; i < len(endTimes); i++ {
			g := endTimes[i] - endTimes[i-1]
			if g > maxGap {
				maxGap = g
				maxAt = endTimes[i-1]
			}
		}
		tailGap := durNs - endTimes[len(endTimes)-1]
		if tailGap > maxGap {
			maxGap = tailGap
			maxAt = endTimes[len(endTimes)-1]
		}
		globalMaxStallMs = round4(float64(maxGap) / 1e6)
		globalMaxStallAtS = math.Round(float64(maxAt)/1e9*1000) / 1000
	}

	out := map[string]any{
		"cmd":                              "load-client",
		"regime":                           regime,
		"seed_salt":                        seedSalt,
		"pid":                              os.Getpid(),
		"cpus_allowed":                     readSelfCPUsAllowed(),
		"readers":                          readers,
		"start_unix_ns":                    t0.UnixNano(),
		"duration_s":                       math.Round(elapsedS*1000) / 1000,
		"total_queries":                    totalCount,
		"total_qps":                        math.Round(float64(totalCount)/elapsedS*100) / 100,
		"total_errors":                     totalErrors,
		"sample_error":                     sampleErr,
		"client_cpu_s":                     math.Round(cpuS*10000) / 10000,
		"coordinated_omission_corrected":   false,
		"cold_warmup_tables":               coldWarmupTables,
		"global_max_stall_ms":              globalMaxStallMs,
		"global_max_stall_at_s":            globalMaxStallAtS,
		"timeline_100ms":                   timeline100ms,
		"do1":                              summarizeSamples(do1Ms),
		"cold":                             summarizeSamples(coldMs),
		"point":                            summarizeSamples(pointMs),
		"range":                            summarizeSamples(rangeMs),
		"combined":                         summarizeSamples(combMs),
	}
	b, _ := json.Marshal(out)
	if resultFile != "" {
		if err := writeFileAtomic(resultFile, b); err != nil {
			t.Fatalf("write result file %s: %v", resultFile, err)
		}
	} else {
		fmt.Printf("E2E_LOAD_JSON %s\n", b)
	}
}

func TestInfoSchema700kE2EMetaHelper(t *testing.T) {
	cmd := envStr("IS_E2E_CMD", "")
	if cmd == "" {
		t.Skip("set IS_E2E_CMD=seed|trigger-reload|reload-daemon|load-client to run")
	}
	switch cmd {
	case "load-client":
		runLoadClient(t)
		return
	case "seed", "trigger-reload", "reload-daemon":
		pdAddr := envStr("IS_E2E_PD", "")
		if pdAddr == "" {
			t.Fatal("IS_E2E_PD is required")
		}
		switch cmd {
		case "seed":
			runSeed(t, pdAddr)
		case "trigger-reload":
			runTriggerReload(t, pdAddr)
		case "reload-daemon":
			runReloadDaemon(t, pdAddr)
		}
	default:
		t.Fatalf("unknown IS_E2E_CMD=%q", cmd)
	}
}

func TestWorkerSeedAndSequenceSeparation(t *testing.T) {
	salts := []string{
		"",
		"cold_uniform:cold",
		"cold_uniform:stab:1",
		"cold_uniform:stab:2",
		"cold_uniform:stab:3",
		"cold_uniform:stab:4",
		"cold_uniform:stab:5",
		"cold_uniform:steady",
		"cold_zipf:cold",
		"cold_zipf:stab:1",
		"cold_zipf:stab:2",
		"cold_zipf:steady",
	}

	// 1. All (regime, salt, wid, record) combinations must produce distinct seeds (no collision
	//    with wid*997, +77777 warmup offset, or across phases/windows).
	seen := make(map[int64]string)
	for _, regime := range []string{"cold_uniform", "cold_zipf"} {
		for _, salt := range salts {
			for wid := 0; wid < 16; wid++ {
				for _, record := range []bool{true, false} {
					s := workerSeed(regime, salt, wid, record)
					key := fmt.Sprintf("%s|%s|w=%d|rec=%v", regime, salt, wid, record)
					if prev, ok := seen[s]; ok {
						t.Fatalf("seed collision %d between %q and %q", s, prev, key)
					}
					seen[s] = key
				}
			}
		}
	}

	// 2. Same salt produces identical seeds and table sequences (Go vs Rust comparability).
	seqUniform := func(salt string, n int) []int {
		rng := rand.New(rand.NewSource(workerSeed("cold_uniform", salt, 0, true)))
		out := make([]int, n)
		for i := 0; i < n; i++ {
			out[i] = rng.Intn(700000)
		}
		return out
	}
	seqZipf := func(salt string, n int) []int {
		rng := rand.New(rand.NewSource(workerSeed("cold_zipf", salt, 0, true)))
		z := rand.NewZipf(rng, 1.05, 1.0, uint64(700000-1))
		out := make([]int, n)
		for i := 0; i < n; i++ {
			out[i] = int(z.Uint64())
		}
		return out
	}

	a1 := seqUniform("cold_uniform:steady", 20)
	a2 := seqUniform("cold_uniform:steady", 20)
	for i := range a1 {
		if a1[i] != a2[i] {
			t.Fatalf("same salt sequence diverged at %d: %d vs %d", i, a1[i], a2[i])
		}
	}

	// 3. Different phases/windows must produce different first-20 table sequences.
	phaseUniform := []string{"cold_uniform:cold", "cold_uniform:stab:1", "cold_uniform:stab:2", "cold_uniform:steady"}
	for i := 0; i < len(phaseUniform); i++ {
		for j := i + 1; j < len(phaseUniform); j++ {
			s1 := seqUniform(phaseUniform[i], 20)
			s2 := seqUniform(phaseUniform[j], 20)
			same := 0
			for k := range s1 {
				if s1[k] == s2[k] {
					same++
				}
			}
			if same == len(s1) {
				t.Fatalf("uniform sequences identical for %q and %q", phaseUniform[i], phaseUniform[j])
			}
		}
	}
	phaseZipf := []string{"cold_zipf:cold", "cold_zipf:stab:1", "cold_zipf:stab:2", "cold_zipf:steady"}
	for i := 0; i < len(phaseZipf); i++ {
		for j := i + 1; j < len(phaseZipf); j++ {
			s1 := seqZipf(phaseZipf[i], 20)
			s2 := seqZipf(phaseZipf[j], 20)
			same := 0
			for k := range s1 {
				if s1[k] == s2[k] {
					same++
				}
			}
			if same == len(s1) {
				t.Fatalf("zipf sequences identical for %q and %q", phaseZipf[i], phaseZipf[j])
			}
		}
	}
}
