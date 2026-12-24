package driver_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func openTiKV(t *testing.T, pdAddr string) kv.Storage {
	t.Helper()
	var d driver.TiKVDriver
	store, err := d.Open("tikv://" + pdAddr)
	if err != nil {
		t.Fatalf("open tikv://%s: %v", pdAddr, err)
	}
	return store
}

// updateEtcdGlobalSchemaVersion performs a monotonic CAS update on
// `/tidb/ddl/global_schema_version` so it never downgrades a concurrent DDL version.
func updateEtcdGlobalSchemaVersion(pdAddr string, newVer int64) error {
	endpoints := strings.Split(pdAddr, ",")
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("etcd dial %s: %w", pdAddr, err)
	}
	defer func() { _ = cli.Close() }()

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
			// A newer schema version is already published; touch with the same
			// higher value to still deliver a watch event if desired, or return.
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

func commitFullReloadDiff(ctx context.Context, store kv.Storage, pdAddr string) (int64, error) {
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
	if err := updateEtcdGlobalSchemaVersion(pdAddr, schemaVer); err != nil {
		return schemaVer, err
	}
	return schemaVer, nil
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
		dbID      int64
		tableID   int64
		partIDs   []int64
		name      string
		isPart    bool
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

func TestInfoSchema700kE2EMetaHelper(t *testing.T) {
	cmd := envStr("IS_E2E_CMD", "")
	if cmd == "" {
		t.Skip("set IS_E2E_CMD=seed|trigger-reload to run")
	}
	pdAddr := envStr("IS_E2E_PD", "")
	if pdAddr == "" {
		t.Fatal("IS_E2E_PD is required")
	}
	switch cmd {
	case "seed":
		runSeed(t, pdAddr)
	case "trigger-reload":
		runTriggerReload(t, pdAddr)
	default:
		t.Fatalf("unknown IS_E2E_CMD=%q", cmd)
	}
}
