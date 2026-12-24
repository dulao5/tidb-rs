// S1 Benchmark Harness (tidb-rs specs/D06.3-infoschema/part2-560-spec.md §4):
// Go TiDB v8.5.8 counterpart to crates/infoschema/examples/infoschema_700k_bench.rs.
// Compiled into pkg/infoschema of the pinned v8.5.8 reference tree via `go test -c -overlay`
// (the reference tree is read-only and never modified).
//
// Driven by environment variables:
//   IS_BENCH_RUN=1
//   IS_BENCH_TABLES=100000
//   IS_BENCH_DBS=100
//   IS_BENCH_COLS=10
//   IS_BENCH_IDXS=2
//   IS_BENCH_MIXED_CASE_PCT=10
//   IS_BENCH_MUST_LOAD_PCT=1
//   IS_BENCH_CACHE_MB=512         (0 = v1 unbounded; >0 = v2 with N MiB SIEVE)
//   IS_BENCH_MODE=all             (all|memory|load|ddl|concurrent|cliff|evict-churn|ddl-mem-curve)
//   IS_BENCH_READERS=1,4,8
//   IS_BENCH_DURATION_MS=1500
//   IS_BENCH_DDL_OPS=200
//   IS_BENCH_WARMUP_TABLES=0

package infoschema

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/structure"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
)

const (
	benchBaseTableID   = int64(1000)
	benchSentinelTID   = int64(987654321)
	benchSentinelNameO = "__BENCH_TBL_ORIG_NAME__"
	benchSentinelNameL = "__bench_tbl_orig_name__"
)

type benchConfig struct {
	tables       int
	dbs          int
	cols         int
	idxs         int
	mixedCasePct int
	mustLoadPct  int
	cacheMB      uint64
	mode         string
	readers      []int
	durationMS   int
	ddlOps       int
	warmupTables int
}

func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		panic(fmt.Sprintf("invalid %s=%q: %v", name, v, err))
	}
	return n
}

func envStr(name, def string) string {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	return v
}

func loadBenchConfig() benchConfig {
	readersStr := envStr("IS_BENCH_READERS", "1,4,8")
	var readers []int
	for _, part := range strings.Split(readersStr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			panic(err)
		}
		readers = append(readers, n)
	}
	return benchConfig{
		tables:       envInt("IS_BENCH_TABLES", 100000),
		dbs:          envInt("IS_BENCH_DBS", 100),
		cols:         envInt("IS_BENCH_COLS", 10),
		idxs:         envInt("IS_BENCH_IDXS", 2),
		mixedCasePct: envInt("IS_BENCH_MIXED_CASE_PCT", 10),
		mustLoadPct:  envInt("IS_BENCH_MUST_LOAD_PCT", 1),
		cacheMB:      uint64(envInt("IS_BENCH_CACHE_MB", 512)),
		mode:         envStr("IS_BENCH_MODE", "all"),
		readers:      readers,
		durationMS:   envInt("IS_BENCH_DURATION_MS", 1500),
		ddlOps:       envInt("IS_BENCH_DDL_OPS", 200),
		warmupTables: envInt("IS_BENCH_WARMUP_TABLES", 0),
	}
}

// -----------------------------------------------------------------------------
// Metrics helpers
// -----------------------------------------------------------------------------

type benchMem struct {
	VmRSSBytes   uint64  `json:"vm_rss_bytes"`
	VmHWMBytes   uint64  `json:"vm_hwm_bytes"`
	AllocBytes   uint64  `json:"alloc_bytes"`
	HeapInuse    uint64  `json:"heap_inuse_bytes"`
	HeapSys      uint64  `json:"heap_sys_bytes"`
	NumGC        uint32  `json:"num_gc"`
	PauseTotalMS float64 `json:"gc_pause_total_ms"`
	PauseMaxMS   float64 `json:"gc_pause_max_ms"`
	PauseP99MS   float64 `json:"gc_pause_p99_ms"`
}

func readBenchMem() benchMem {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	m := benchMem{
		AllocBytes:   ms.HeapAlloc,
		HeapInuse:    ms.HeapInuse,
		HeapSys:      ms.HeapSys,
		NumGC:        ms.NumGC,
		PauseTotalMS: float64(ms.PauseTotalNs) / 1e6,
	}
	count := int(ms.NumGC)
	if count > len(ms.PauseNs) {
		count = len(ms.PauseNs)
	}
	if count > 0 {
		pauses := make([]float64, 0, count)
		for i := 0; i < count; i++ {
			pauses = append(pauses, float64(ms.PauseNs[i])/1e6)
		}
		sort.Float64s(pauses)
		m.PauseMaxMS = pauses[len(pauses)-1]
		m.PauseP99MS = benchPct(pauses, 0.99)
	}
	if raw, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(strings.TrimPrefix(line, "VmRSS:"))
				if len(fields) > 0 {
					if kb, err := strconv.ParseUint(fields[0], 10, 64); err == nil {
						m.VmRSSBytes = kb * 1024
					}
				}
			} else if strings.HasPrefix(line, "VmHWM:") {
				fields := strings.Fields(strings.TrimPrefix(line, "VmHWM:"))
				if len(fields) > 0 {
					if kb, err := strconv.ParseUint(fields[0], 10, 64); err == nil {
						m.VmHWMBytes = kb * 1024
					}
				}
			}
		}
	}
	return m
}

func benchCPUMS() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e6
}

func benchPct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Round(float64(len(sorted)-1) * p))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

func emitBenchJSON(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	fmt.Printf("BENCH_JSON %s\n", string(b))
}

// -----------------------------------------------------------------------------
// Deterministic dataset & zero-RAM-overhead benchStore / benchSnapshot
// -----------------------------------------------------------------------------

func benchDBName(dbIdx int) string {
	return fmt.Sprintf("db_%03d", dbIdx)
}

func benchTableID(dbIdx, localIdx, tablesPerDB int) int64 {
	return benchBaseTableID + int64(dbIdx*tablesPerDB+localIdx)
}

func benchTableName(tid int64, mixedCasePct int) string {
	if mixedCasePct > 0 && int(tid)%100 < mixedCasePct {
		return fmt.Sprintf("Ord_Item_2026_%07d", tid)
	}
	return fmt.Sprintf("ord_item_2026_%07d", tid)
}

func benchIsMustLoad(tid int64, mustLoadPct int) bool {
	return mustLoadPct > 0 && int(tid)%100 < mustLoadPct
}

func benchBuildDBInfo(dbIdx int) *model.DBInfo {
	return &model.DBInfo{
		ID:      int64(dbIdx + 1),
		Name:    pmodel.NewCIStr(benchDBName(dbIdx)),
		Charset: "utf8mb4",
		Collate: "utf8mb4_bin",
		State:   model.StatePublic,
	}
}

func benchBuildTableInfo(dbID, tableID int64, name string, ncols, nidx int, partitioned bool) *model.TableInfo {
	cols := make([]*model.ColumnInfo, 0, ncols)
	for i := 0; i < ncols; i++ {
		var ft *types.FieldType
		switch i % 4 {
		case 0:
			ft = types.NewFieldType(mysql.TypeLonglong)
		case 1:
			ft = types.NewFieldType(mysql.TypeVarchar)
			ft.SetFlen(64)
			ft.SetCharset("utf8mb4")
			ft.SetCollate("utf8mb4_bin")
		case 2:
			ft = types.NewFieldType(mysql.TypeLong)
		default:
			ft = types.NewFieldType(mysql.TypeDatetime)
			ft.SetFlen(19)
		}
		if i == 0 {
			ft.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
		}
		cols = append(cols, &model.ColumnInfo{
			ID:        int64(i + 1),
			Name:      pmodel.NewCIStr(fmt.Sprintf("col_%02d", i)),
			Offset:    i,
			FieldType: *ft,
			State:     model.StatePublic,
			Version:   2,
		})
	}
	idxs := make([]*model.IndexInfo, 0, nidx)
	for i := 0; i < nidx; i++ {
		c0 := (1 + i*2) % ncols
		c1 := (c0 + 1) % ncols
		idxs = append(idxs, &model.IndexInfo{
			ID:    int64(i + 1),
			Name:  pmodel.NewCIStr(fmt.Sprintf("idx_%02d", i)),
			Table: pmodel.NewCIStr(name),
			Columns: []*model.IndexColumn{
				{Name: cols[c0].Name, Offset: c0, Length: -1},
				{Name: cols[c1].Name, Offset: c1, Length: -1},
			},
			State: model.StatePublic,
		})
	}
	var part *model.PartitionInfo
	if partitioned {
		p0 := int64(100000000) + tableID*2
		p1 := p0 + 1
		part = &model.PartitionInfo{
			Enable: true,
			Definitions: []model.PartitionDefinition{
				{ID: p0, Name: pmodel.NewCIStr("p0"), LessThan: []string{"1000"}},
				{ID: p1, Name: pmodel.NewCIStr("p1"), LessThan: []string{"MAXVALUE"}},
			},
		}
	}
	return &model.TableInfo{
		ID:          tableID,
		DBID:        dbID,
		Name:        pmodel.NewCIStr(name),
		Charset:     "utf8mb4",
		Collate:     "utf8mb4_bin",
		Columns:     cols,
		Indices:     idxs,
		Partition:   part,
		State:       model.StatePublic,
		Version:     model.TableInfoVersion5,
		MaxColumnID: int64(ncols),
		MaxIndexID:  int64(nidx),
	}
}

type benchTableTemplate struct {
	raw         []byte
	partitioned bool
	sentTID     []byte
	sentNameO   []byte
	sentNameL   []byte
	sentP0      []byte
	sentP1      []byte
}

func newBenchTableTemplate(ncols, nidx int, partitioned bool) benchTableTemplate {
	ti := benchBuildTableInfo(1, benchSentinelTID, benchSentinelNameO, ncols, nidx, partitioned)
	raw, err := json.Marshal(ti)
	if err != nil {
		panic(err)
	}
	return benchTableTemplate{
		raw:         raw,
		partitioned: partitioned,
		sentTID:     []byte(strconv.FormatInt(benchSentinelTID, 10)),
		sentNameO:   []byte(benchSentinelNameO),
		sentNameL:   []byte(benchSentinelNameL),
		sentP0:      []byte(strconv.FormatInt(100000000+benchSentinelTID*2, 10)),
		sentP1:      []byte(strconv.FormatInt(100000000+benchSentinelTID*2+1, 10)),
	}
}

func (t *benchTableTemplate) render(tid int64, name string) []byte {
	out := bytes.ReplaceAll(t.raw, t.sentTID, []byte(strconv.FormatInt(tid, 10)))
	out = bytes.ReplaceAll(out, t.sentNameO, []byte(name))
	out = bytes.ReplaceAll(out, t.sentNameL, []byte(strings.ToLower(name)))
	if t.partitioned {
		p0 := 100000000 + tid*2
		out = bytes.ReplaceAll(out, t.sentP0, []byte(strconv.FormatInt(p0, 10)))
		out = bytes.ReplaceAll(out, t.sentP1, []byte(strconv.FormatInt(p0+1, 10)))
	}
	return out
}

func encodeBenchHashKey(key, field []byte) []byte {
	ek := make([]byte, 0, 1+len(key)+len(field)+24)
	ek = append(ek, 'm')
	ek = codec.EncodeBytes(ek, key)
	ek = codec.EncodeUint(ek, uint64(structure.HashData))
	ek = codec.EncodeBytes(ek, field)
	return ek
}

func decodeBenchHashKey(ek []byte) (key, field []byte, ok bool) {
	if len(ek) == 0 || ek[0] != 'm' {
		return nil, nil, false
	}
	rest, k, err := codec.DecodeBytes(ek[1:], nil)
	if err != nil {
		return nil, nil, false
	}
	rest, tp, err := codec.DecodeUint(rest)
	if err != nil || tp != uint64(structure.HashData) {
		return nil, nil, false
	}
	_, f, err := codec.DecodeBytes(rest, nil)
	if err != nil {
		return nil, nil, false
	}
	return k, f, true
}

func decodeBenchHashPrefixKey(ek []byte) ([]byte, bool) {
	if len(ek) == 0 || ek[0] != 'm' {
		return nil, false
	}
	rest, k, err := codec.DecodeBytes(ek[1:], nil)
	if err != nil {
		return nil, false
	}
	_, tp, err := codec.DecodeUint(rest)
	if err != nil || tp != uint64(structure.HashData) {
		return nil, false
	}
	return k, true
}

type benchOverlayKey struct {
	dbID    int64
	tableID int64
}

type benchStore struct {
	kv.Storage
	dbs          int
	tablesPerDB  int
	mixedCasePct int
	mustLoadPct  int
	normalTmpl   benchTableTemplate
	partTmpl     benchTableTemplate
	dbJSONs      [][]byte

	mu      sync.RWMutex
	overlay map[benchOverlayKey][]byte // nil value means dropped
}

func newBenchStore(cfg benchConfig) *benchStore {
	dbJSONs := make([][]byte, cfg.dbs)
	for i := 0; i < cfg.dbs; i++ {
		b, err := json.Marshal(benchBuildDBInfo(i))
		if err != nil {
			panic(err)
		}
		dbJSONs[i] = b
	}
	return &benchStore{
		dbs:          cfg.dbs,
		tablesPerDB:  cfg.tables / cfg.dbs,
		mixedCasePct: cfg.mixedCasePct,
		mustLoadPct:  cfg.mustLoadPct,
		normalTmpl:   newBenchTableTemplate(cfg.cols, cfg.idxs, false),
		partTmpl:     newBenchTableTemplate(cfg.cols, cfg.idxs, true),
		dbJSONs:      dbJSONs,
		overlay:      make(map[benchOverlayKey][]byte),
	}
}

func (s *benchStore) putOverlay(dbID, tableID int64, val []byte) {
	s.mu.Lock()
	s.overlay[benchOverlayKey{dbID: dbID, tableID: tableID}] = val
	s.mu.Unlock()
}

func (s *benchStore) clearOverlay() {
	s.mu.Lock()
	clear(s.overlay)
	s.mu.Unlock()
}

func (s *benchStore) getTableBytes(dbID, tableID int64) ([]byte, bool) {
	s.mu.RLock()
	if val, ok := s.overlay[benchOverlayKey{dbID: dbID, tableID: tableID}]; ok {
		s.mu.RUnlock()
		if val == nil {
			return nil, false
		}
		return val, true
	}
	s.mu.RUnlock()
	if dbID < 1 || int(dbID) > s.dbs {
		return nil, false
	}
	dbIdx := int(dbID - 1)
	start := benchBaseTableID + int64(dbIdx*s.tablesPerDB)
	end := start + int64(s.tablesPerDB)
	if tableID < start || tableID >= end {
		return nil, false
	}
	name := benchTableName(tableID, s.mixedCasePct)
	if benchIsMustLoad(tableID, s.mustLoadPct) {
		return s.partTmpl.render(tableID, name), true
	}
	return s.normalTmpl.render(tableID, name), true
}

func (s *benchStore) GetSnapshot(_ kv.Version) kv.Snapshot {
	return &benchSnapshot{store: s}
}

func (s *benchStore) Close() error { return nil }

func (s *benchStore) CurrentVersion(_ string) (kv.Version, error) {
	return kv.Version{Ver: 1}, nil
}

type benchReq struct {
	store kv.Storage
}

func (r *benchReq) Store() kv.Storage                    { return r.store }
func (r *benchReq) AutoIDClient() *autoid.ClientDiscover { return nil }

type benchSnapshot struct {
	store *benchStore
}

func parseDBID(b []byte) (int64, bool) {
	if !bytes.HasPrefix(b, []byte("DB:")) {
		return 0, false
	}
	id, err := strconv.ParseInt(string(b[3:]), 10, 64)
	return id, err == nil
}

func parseTableID(b []byte) (int64, bool) {
	if !bytes.HasPrefix(b, []byte("Table:")) {
		return 0, false
	}
	id, err := strconv.ParseInt(string(b[6:]), 10, 64)
	return id, err == nil
}

func (snap *benchSnapshot) Get(_ context.Context, k kv.Key, _ ...kv.GetOption) (kv.ValueEntry, error) {
	key, field, ok := decodeBenchHashKey(k)
	if !ok {
		return kv.ValueEntry{}, kv.ErrNotExist
	}
	if bytes.Equal(key, []byte("DBs")) {
		if dbID, ok := parseDBID(field); ok && dbID >= 1 && int(dbID) <= snap.store.dbs {
			return kv.NewValueEntry(snap.store.dbJSONs[dbID-1], 0), nil
		}
		return kv.ValueEntry{}, kv.ErrNotExist
	}
	if dbID, ok := parseDBID(key); ok {
		if tid, ok := parseTableID(field); ok {
			if val, exists := snap.store.getTableBytes(dbID, tid); exists {
				return kv.NewValueEntry(val, 0), nil
			}
		}
	}
	return kv.ValueEntry{}, kv.ErrNotExist
}

func (snap *benchSnapshot) BatchGet(_ context.Context, _ []kv.Key, _ ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	return map[string]kv.ValueEntry{}, nil
}

func (snap *benchSnapshot) SetOption(_ int, _ any) {}

func (snap *benchSnapshot) Iter(k kv.Key, upperBound kv.Key) (kv.Iterator, error) {
	it := &benchIter{
		store: snap.store,
		upper: upperBound,
	}
	key, ok := decodeBenchHashPrefixKey(k)
	if !ok {
		return it, nil
	}
	if bytes.Equal(key, []byte("DBs")) {
		it.mode = 1
		it.advance()
		return it, nil
	}
	if dbID, ok := parseDBID(key); ok && dbID >= 1 && int(dbID) <= snap.store.dbs {
		dbIdx := int(dbID - 1)
		baseStart := benchBaseTableID + int64(dbIdx*snap.store.tablesPerDB)
		baseEnd := baseStart + int64(snap.store.tablesPerDB)
		snap.store.mu.RLock()
		var extras []int64
		for okKey, val := range snap.store.overlay {
			if okKey.dbID == dbID && val != nil && (okKey.tableID < baseStart || okKey.tableID >= baseEnd) {
				extras = append(extras, okKey.tableID)
			}
		}
		snap.store.mu.RUnlock()
		sort.Slice(extras, func(i, j int) bool { return extras[i] < extras[j] })
		it.mode = 2
		it.dbID = dbID
		it.dbKey = key
		it.curTID = baseStart
		it.baseEnd = baseEnd
		it.extras = extras
		it.advance()
	}
	return it, nil
}

func (snap *benchSnapshot) IterReverse(_ kv.Key, _ kv.Key) (kv.Iterator, error) {
	return &benchIter{store: snap.store}, nil
}

type benchIter struct {
	store    *benchStore
	mode     int // 0=empty, 1=DBs, 2=DBTables
	upper    kv.Key
	nextIdx  int
	dbID     int64
	dbKey    []byte
	curTID   int64
	baseEnd  int64
	extras   []int64
	extraIdx int
	curKey   kv.Key
	curVal   []byte
	valid    bool
}

func (it *benchIter) advance() {
	it.valid = false
	switch it.mode {
	case 1:
		for it.nextIdx < it.store.dbs {
			i := it.nextIdx
			it.nextIdx++
			field := []byte(fmt.Sprintf("DB:%d", i+1))
			ek := encodeBenchHashKey([]byte("DBs"), field)
			if len(it.upper) > 0 && bytes.Compare(ek, it.upper) >= 0 {
				return
			}
			it.curKey = ek
			it.curVal = it.store.dbJSONs[i]
			it.valid = true
			return
		}
	case 2:
		for it.curTID < it.baseEnd {
			tid := it.curTID
			it.curTID++
			if val, ok := it.store.getTableBytes(it.dbID, tid); ok {
				field := []byte(fmt.Sprintf("Table:%d", tid))
				ek := encodeBenchHashKey(it.dbKey, field)
				if len(it.upper) > 0 && bytes.Compare(ek, it.upper) >= 0 {
					return
				}
				it.curKey = ek
				it.curVal = val
				it.valid = true
				return
			}
		}
		for it.extraIdx < len(it.extras) {
			tid := it.extras[it.extraIdx]
			it.extraIdx++
			if val, ok := it.store.getTableBytes(it.dbID, tid); ok {
				field := []byte(fmt.Sprintf("Table:%d", tid))
				ek := encodeBenchHashKey(it.dbKey, field)
				if len(it.upper) > 0 && bytes.Compare(ek, it.upper) >= 0 {
					return
				}
				it.curKey = ek
				it.curVal = val
				it.valid = true
				return
			}
		}
	}
}

func (it *benchIter) Valid() bool   { return it.valid }
func (it *benchIter) Key() kv.Key   { return it.curKey }
func (it *benchIter) Value() []byte { return it.curVal }
func (it *benchIter) Next() error {
	it.advance()
	return nil
}
func (it *benchIter) Close() {}

// -----------------------------------------------------------------------------
// Benchmark execution phases
// -----------------------------------------------------------------------------

func goScanDBInfos(store *benchStore, useV2 bool) ([]*model.DBInfo, float64, float64) {
	snap := store.GetSnapshot(kv.MaxVersion)
	m := meta.NewReader(snap)

	scanWallT0 := time.Now()
	scanCPUT0 := benchCPUMS()
	dbs, err := m.ListDatabases()
	if err != nil {
		panic(err)
	}
	for _, db := range dbs {
		if useV2 {
			name2id, mustLoad, err := m.GetAllNameToIDAndTheMustLoadedTableInfo(db.ID)
			if err != nil {
				panic(err)
			}
			db.TableName2ID = name2id
			db.Deprecated.Tables = mustLoad
		} else {
			tables, err := m.ListTables(context.Background(), db.ID)
			if err != nil {
				panic(err)
			}
			db.Deprecated.Tables = tables
		}
	}
	scanWallMS := float64(time.Since(scanWallT0).Nanoseconds()) / 1e6
	scanCPUMS := benchCPUMS() - scanCPUT0
	return dbs, scanWallMS, scanCPUMS
}

func cloneBenchDBInfos(src []*model.DBInfo) []*model.DBInfo {
	out := make([]*model.DBInfo, len(src))
	for i, db := range src {
		cp := db.Clone()
		if db.TableName2ID != nil {
			m := make(map[string]int64, len(db.TableName2ID))
			for k, v := range db.TableName2ID {
				m[k] = v
			}
			cp.TableName2ID = m
		}
		out[i] = cp
	}
	return out
}

func goBuildFromDBInfos(store *benchStore, data *Data, dbs []*model.DBInfo, schemaVersion int64, cacheBytes uint64) (InfoSchema, float64, float64) {
	useV2 := cacheBytes > 0
	variable.SchemaCacheSize.Store(cacheBytes)
	if useV2 {
		data.SetCacheCapacity(cacheBytes)
	}

	buildWallT0 := time.Now()
	buildCPUT0 := benchCPUMS()
	req := &benchReq{store: store}
	b := NewBuilder(req, nil, data, useV2).WithStore(store)
	if err := b.InitWithDBInfos(dbs, nil, nil, schemaVersion); err != nil {
		panic(err)
	}
	is := b.Build(uint64(schemaVersion) * 100)
	buildWallMS := float64(time.Since(buildWallT0).Nanoseconds()) / 1e6
	buildCPUMS := benchCPUMS() - buildCPUT0
	return is, buildWallMS, buildCPUMS
}

func goFullLoad(store *benchStore, data *Data, schemaVersion int64, cacheBytes uint64) (InfoSchema, float64, float64, float64, float64) {
	dbs, scanWallMS, scanCPUMS := goScanDBInfos(store, cacheBytes > 0)
	is, buildWallMS, buildCPUMS := goBuildFromDBInfos(store, data, dbs, schemaVersion, cacheBytes)
	return is, scanWallMS, scanCPUMS, buildWallMS, buildCPUMS
}

func goWarmup(cfg benchConfig, is InfoSchema, count int) float64 {
	tablesPerDB := cfg.tables / cfg.dbs
	n := count
	if n > cfg.tables {
		n = cfg.tables
	}
	ctx := context.Background()
	t0 := time.Now()
	for idx := 0; idx < n; idx++ {
		dbIdx := idx % cfg.dbs
		localIdx := (idx / cfg.dbs) % tablesPerDB
		tid := benchTableID(dbIdx, localIdx, tablesPerDB)
		_, _ = is.TableByName(ctx, pmodel.NewCIStr(benchDBName(dbIdx)), pmodel.NewCIStr(benchTableName(tid, cfg.mixedCasePct)))
	}
	return float64(time.Since(t0).Nanoseconds()) / 1e6
}

func goRunDDLBench(cfg benchConfig, store *benchStore, data *Data, baseIS InfoSchema, useV2 bool) (InfoSchema, int64) {
	curIS := baseIS
	ver := curIS.SchemaMetaVersion()
	latUS := make([]float64, 0, cfg.ddlOps)
	nextTID := benchBaseTableID + int64(cfg.tables) + 10000
	type pair struct{ db, tid int64 }
	var created []pair
	req := &benchReq{store: store}

	for opI := 0; opI < cfg.ddlOps; opI++ {
		ver++
		dbID := int64(opI%cfg.dbs) + 1
		var diff *model.SchemaDiff
		switch opI % 4 {
		case 0:
			tid := nextTID
			nextTID++
			name := fmt.Sprintf("ddl_tbl_%d", tid)
			store.putOverlay(dbID, tid, store.normalTmpl.render(tid, name))
			created = append(created, pair{dbID, tid})
			diff = &model.SchemaDiff{Version: ver, Type: model.ActionCreateTable, SchemaID: dbID, TableID: tid}
		case 1:
			tid := benchTableID(opI%cfg.dbs, (opI/4)%(cfg.tables/cfg.dbs), cfg.tables/cfg.dbs)
			name := benchTableName(tid, cfg.mixedCasePct)
			ti := benchBuildTableInfo(dbID, tid, name, cfg.cols, cfg.idxs, false)
			ti.UpdateTS = uint64(ver)
			raw, _ := json.Marshal(ti)
			store.putOverlay(dbID, tid, raw)
			diff = &model.SchemaDiff{Version: ver, Type: model.ActionModifyColumn, SchemaID: dbID, TableID: tid}
		case 2:
			if len(created) > 0 {
				p := created[len(created)-1]
				newName := fmt.Sprintf("ddl_renamed_%d_%d", p.tid, ver)
				store.putOverlay(p.db, p.tid, store.normalTmpl.render(p.tid, newName))
				diff = &model.SchemaDiff{Version: ver, Type: model.ActionRenameTable, SchemaID: p.db, TableID: p.tid, OldSchemaID: p.db, OldTableID: p.tid}
			} else {
				tid := benchTableID(0, 0, cfg.tables/cfg.dbs)
				diff = &model.SchemaDiff{Version: ver, Type: model.ActionModifyColumn, SchemaID: 1, TableID: tid}
			}
		default:
			if len(created) > 0 {
				p := created[len(created)-1]
				created = created[:len(created)-1]
				store.putOverlay(p.db, p.tid, nil)
				diff = &model.SchemaDiff{Version: ver, Type: model.ActionDropTable, SchemaID: p.db, TableID: p.tid}
			} else {
				tid := benchTableID(0, 1, cfg.tables/cfg.dbs)
				diff = &model.SchemaDiff{Version: ver, Type: model.ActionModifyColumn, SchemaID: 1, TableID: tid}
			}
		}

		snap := store.GetSnapshot(kv.MaxVersion)
		m := meta.NewReader(snap)
		b := NewBuilder(req, nil, data, useV2).WithStore(store)
		if err := b.InitWithOldInfoSchema(curIS); err != nil {
			panic(err)
		}
		t0 := time.Now()
		if _, err := b.ApplyDiff(m, diff); err != nil {
			panic(err)
		}
		curIS = b.Build(uint64(ver) * 100)
		latUS = append(latUS, float64(time.Since(t0).Nanoseconds())/1e3)
	}

	sort.Float64s(latUS)
	emitBenchJSON(map[string]any{
		"engine":   "go",
		"phase":    "ddl_apply_diff",
		"tables":   cfg.tables,
		"cache_mb": cfg.cacheMB,
		"ops":      cfg.ddlOps,
		"p50_us":   benchPct(latUS, 0.50),
		"p99_us":   benchPct(latUS, 0.99),
		"max_us":   latUS[len(latUS)-1],
	})
	return curIS, ver
}

type benchSieveCounters struct {
	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
}

func (c *benchSieveCounters) snapshot() (uint64, uint64, uint64) {
	return c.hits.Load(), c.misses.Load(), c.evictions.Load()
}

type benchCountingSieveHook struct {
	inner    sieveStatusHook
	counters *benchSieveCounters
}

func (h *benchCountingSieveHook) onHit() {
	h.counters.hits.Add(1)
	h.inner.onHit()
}
func (h *benchCountingSieveHook) onMiss() {
	h.counters.misses.Add(1)
	h.inner.onMiss()
}
func (h *benchCountingSieveHook) onEvict() {
	h.counters.evictions.Add(1)
	h.inner.onEvict()
}
func (h *benchCountingSieveHook) onUpdateSize(size uint64)   { h.inner.onUpdateSize(size) }
func (h *benchCountingSieveHook) onUpdateLimit(limit uint64) { h.inner.onUpdateLimit(limit) }

func goRunReaderWorkload(phase string, cfg benchConfig, is InfoSchema, readers, hotSet int, dur time.Duration, bgStop *atomic.Bool) {
	goRunReaderWorkloadWithCache(phase, cfg, is, readers, hotSet, dur, bgStop, nil, nil)
}

func goRunReaderWorkloadWithCache(phase string, cfg benchConfig, is InfoSchema, readers, hotSet int, dur time.Duration, bgStop *atomic.Bool, counters *benchSieveCounters, data *Data) {
	tablesPerDB := cfg.tables / cfg.dbs
	hot := hotSet
	if hot > cfg.tables {
		hot = cfg.tables
	}
	if hot < 1 {
		hot = 1
	}
	var h0, m0, e0 uint64
	if counters != nil {
		h0, m0, e0 = counters.snapshot()
	}
	var stop atomic.Bool
	var totalPts atomic.Uint64
	var totalLst atomic.Uint64
	ptSlices := make([][]float64, readers)
	lstSlices := make([][]float64, readers)
	maxPts := make([]float64, readers)
	maxLsts := make([]float64, readers)

	var wg sync.WaitGroup
	wg.Add(readers)
	for rID := 0; rID < readers; rID++ {
		go func(id int) {
			defer wg.Done()
			const sampleCap = 100000
			const listCap = 10000
			ctx := context.Background()
			pts := make([]float64, 0, 8192)
			lst := make([]float64, 0, 512)
			var maxPtUS, maxLstUS float64
			x := uint64(id+1) * 0x9e3779b97f4a7c15
			var iter, listIter uint64
			for !stop.Load() {
				x = x*6364136223846793005 + 1
				idx := int(x % uint64(hot))
				dbIdx := idx % cfg.dbs
				localIdx := (idx / cfg.dbs) % tablesPerDB
				tid := benchTableID(dbIdx, localIdx, tablesPerDB)
				dbCI := pmodel.NewCIStr(benchDBName(dbIdx))
				tblCI := pmodel.NewCIStr(benchTableName(tid, cfg.mixedCasePct))

				t0 := time.Now()
				if iter%2 == 0 {
					_, _ = is.TableByName(ctx, dbCI, tblCI)
				} else {
					_, _ = is.TableByID(ctx, tid)
				}
				us := float64(time.Since(t0).Nanoseconds()) / 1e3
				if us > maxPtUS {
					maxPtUS = us
				}
				if len(pts) < sampleCap {
					pts = append(pts, us)
				} else if slot := int(x % (iter + 1)); slot < sampleCap {
					pts[slot] = us
				}
				totalPts.Add(1)

				if iter%200 == 0 {
					lt0 := time.Now()
					_, _ = is.SchemaSimpleTableInfos(ctx, dbCI)
					lus := float64(time.Since(lt0).Nanoseconds()) / 1e3
					if lus > maxLstUS {
						maxLstUS = lus
					}
					if len(lst) < listCap {
						lst = append(lst, lus)
					} else if slot := int(x % (listIter + 1)); slot < listCap {
						lst[slot] = lus
					}
					listIter++
					totalLst.Add(1)
				}
				iter++
			}
			ptSlices[id] = pts
			lstSlices[id] = lst
			maxPts[id] = maxPtUS
			maxLsts[id] = maxLstUS
		}(rID)
	}

	t0 := time.Now()
	time.Sleep(dur)
	stop.Store(true)
	if bgStop != nil {
		bgStop.Store(true)
	}
	wg.Wait()
	elapsedS := time.Since(t0).Seconds()

	var allPts, allLst []float64
	var maxPtUS, maxLstUS float64
	for i := 0; i < readers; i++ {
		allPts = append(allPts, ptSlices[i]...)
		allLst = append(allLst, lstSlices[i]...)
		if maxPts[i] > maxPtUS {
			maxPtUS = maxPts[i]
		}
		if maxLsts[i] > maxLstUS {
			maxLstUS = maxLsts[i]
		}
	}
	sort.Float64s(allPts)
	sort.Float64s(allLst)
	maxPtMS := maxPtUS / 1000.0
	maxLstMS := maxLstUS / 1000.0

	if counters != nil && data != nil {
		// Force GC after readers stop (outside timed window) so HeapAlloc reflects true live
		// bytes comparable to Rust jemalloc stats::allocated (M1).
		runtime.GC()
	}
	payload := map[string]any{
		"engine":             "go",
		"phase":              phase,
		"tables":             cfg.tables,
		"cache_mb":           cfg.cacheMB,
		"readers":            readers,
		"hot_set":            hot,
		"point_ops":          totalPts.Load(),
		"point_ops_per_sec":  float64(totalPts.Load()) / math.Max(elapsedS, 0.001),
		"point_p50_us":       benchPct(allPts, 0.50),
		"point_p99_us":       benchPct(allPts, 0.99),
		"point_p999_us":      benchPct(allPts, 0.999),
		"point_max_stall_ms": maxPtMS,
		"list_ops":           totalLst.Load(),
		"list_p50_us":        benchPct(allLst, 0.50),
		"list_p99_us":        benchPct(allLst, 0.99),
		"list_max_stall_ms":  maxLstMS,
		"mem_after":          readBenchMem(),
	}
	if counters != nil && data != nil {
		h1, m1, e1 := counters.snapshot()
		dh := h1 - h0
		dm := m1 - m0
		de := e1 - e0
		var hitRatio float64
		if dh+dm > 0 {
			hitRatio = float64(dh) / float64(dh+dm)
		}
		payload["cache_hits"] = dh
		payload["cache_misses"] = dm
		payload["cache_evictions"] = de
		payload["cache_hit_ratio"] = hitRatio
		payload["cache_entries"] = data.tableCache.Len()
		payload["cache_size_bytes"] = data.tableCache.Size()
	}
	emitBenchJSON(payload)
}

func emitGoDDLMemCurvePoint(
	cfg benchConfig,
	step string,
	schemaVersion int64,
	elapsedMS float64,
	opsOrRemoved int,
	p50US, p99US, maxMS float64,
	gcRounds int,
	data *Data,
	memBefore, memNow benchMem,
) {
	var rssDelta, allocDelta float64
	if memNow.VmRSSBytes > memBefore.VmRSSBytes {
		rssDelta = float64(memNow.VmRSSBytes-memBefore.VmRSSBytes) / float64(cfg.tables)
	}
	if memNow.AllocBytes > memBefore.AllocBytes {
		allocDelta = float64(memNow.AllocBytes-memBefore.AllocBytes) / float64(cfg.tables)
	}
	emitBenchJSON(map[string]any{
		"engine":                      "go",
		"phase":                       "ddl_mem_curve",
		"step":                        step,
		"tables":                      cfg.tables,
		"cache_mb":                    cfg.cacheMB,
		"schema_version":              schemaVersion,
		"elapsed_ms":                  elapsedMS,
		"ops_or_removed":              opsOrRemoved,
		"p50_us":                      p50US,
		"p99_us":                      p99US,
		"max_ms":                      maxMS,
		"gc_rounds":                   gcRounds,
		"by_name_entries":             data.byName.Load().Len(),
		"table_info_resident_entries": data.tableInfoResident.Load().Len(),
		"pid2tid_entries":             data.pid2tid.Load().Len(),
		"cache_entries":               data.tableCache.Len(),
		"cache_size_bytes":            data.tableCache.Size(),
		"mem_after":                   memNow,
		"rss_delta_bytes_per_table":   rssDelta,
		"alloc_delta_bytes_per_table": allocDelta,
	})
}

func goDrainGCOldVersion(data *Data, cutoff int64) (rounds, totalRemoved int, totalMS, p50US, p99US, maxMS float64) {
	const maxRounds = 20000
	latUS := make([]float64, 0, 128)
	t0 := time.Now()
	for rounds < maxRounds {
		rt0 := time.Now()
		rem, _ := data.GCOldVersion(cutoff)
		latUS = append(latUS, float64(time.Since(rt0).Nanoseconds())/1e3)
		rounds++
		totalRemoved += rem
		if rem == 0 {
			break
		}
	}
	totalMS = float64(time.Since(t0).Nanoseconds()) / 1e6
	sort.Float64s(latUS)
	p50US = benchPct(latUS, 0.50)
	p99US = benchPct(latUS, 0.99)
	if len(latUS) > 0 {
		maxMS = latUS[len(latUS)-1] / 1000.0
	}
	return
}

func goRunDDLMemCurve(
	cfg benchConfig,
	store *benchStore,
	data *Data,
	baseIS InfoSchema,
	memBefore, memCold benchMem,
	coldWallMS float64,
	cacheBytes uint64,
	useV2 bool,
) {
	curIS := baseIS
	ver := curIS.SchemaMetaVersion()

	emitGoDDLMemCurvePoint(cfg, "00_cold_load", ver, coldWallMS, cfg.tables, 0, 0, 0, 0, data, memBefore, memCold)

	hot := 10000
	if hot > cfg.tables {
		hot = cfg.tables
	}
	warmMS := goWarmup(cfg, curIS, hot)
	runtime.GC()
	emitGoDDLMemCurvePoint(cfg, "01_warmup_10k", ver, warmMS, hot, 0, 0, 0, 0, data, memBefore, readBenchMem())

	waves := 5
	if cfg.ddlOps < 5 {
		waves = 1
	}
	baseWave := cfg.ddlOps / waves
	remWave := cfg.ddlOps % waves
	nextTID := benchBaseTableID + int64(cfg.tables) + 10000
	type pair struct{ db, tid int64 }
	var created []pair
	req := &benchReq{store: store}
	opGlobal := 0

	for w := 0; w < waves; w++ {
		waveOps := baseWave
		if w < remWave {
			waveOps++
		}
		latUS := make([]float64, 0, waveOps)
		wt0 := time.Now()
		for i := 0; i < waveOps; i++ {
			opI := opGlobal
			opGlobal++
			ver++
			dbID := int64(opI%cfg.dbs) + 1
			var diff *model.SchemaDiff
			switch opI % 4 {
			case 0:
				tid := nextTID
				nextTID++
				name := fmt.Sprintf("ddl_tbl_%d", tid)
				store.putOverlay(dbID, tid, store.normalTmpl.render(tid, name))
				created = append(created, pair{dbID, tid})
				diff = &model.SchemaDiff{Version: ver, Type: model.ActionCreateTable, SchemaID: dbID, TableID: tid}
			case 1:
				tid := benchTableID(opI%cfg.dbs, (opI/4)%(cfg.tables/cfg.dbs), cfg.tables/cfg.dbs)
				name := benchTableName(tid, cfg.mixedCasePct)
				ti := benchBuildTableInfo(dbID, tid, name, cfg.cols, cfg.idxs, false)
				ti.UpdateTS = uint64(ver)
				raw, _ := json.Marshal(ti)
				store.putOverlay(dbID, tid, raw)
				diff = &model.SchemaDiff{Version: ver, Type: model.ActionModifyColumn, SchemaID: dbID, TableID: tid}
			case 2:
				if len(created) > 0 {
					p := created[len(created)-1]
					newName := fmt.Sprintf("ddl_renamed_%d_%d", p.tid, ver)
					store.putOverlay(p.db, p.tid, store.normalTmpl.render(p.tid, newName))
					diff = &model.SchemaDiff{Version: ver, Type: model.ActionRenameTable, SchemaID: p.db, TableID: p.tid, OldSchemaID: p.db, OldTableID: p.tid}
				} else {
					tid := benchTableID(0, 0, cfg.tables/cfg.dbs)
					diff = &model.SchemaDiff{Version: ver, Type: model.ActionModifyColumn, SchemaID: 1, TableID: tid}
				}
			default:
				if len(created) > 0 {
					p := created[len(created)-1]
					created = created[:len(created)-1]
					store.putOverlay(p.db, p.tid, nil)
					diff = &model.SchemaDiff{Version: ver, Type: model.ActionDropTable, SchemaID: p.db, TableID: p.tid}
				} else {
					tid := benchTableID(0, 1, cfg.tables/cfg.dbs)
					diff = &model.SchemaDiff{Version: ver, Type: model.ActionModifyColumn, SchemaID: 1, TableID: tid}
				}
			}
			snap := store.GetSnapshot(kv.MaxVersion)
			m := meta.NewReader(snap)
			b := NewBuilder(req, nil, data, useV2).WithStore(store)
			if err := b.InitWithOldInfoSchema(curIS); err != nil {
				panic(err)
			}
			t0 := time.Now()
			if _, err := b.ApplyDiff(m, diff); err != nil {
				panic(err)
			}
			curIS = b.Build(uint64(ver) * 100)
			latUS = append(latUS, float64(time.Since(t0).Nanoseconds())/1e3)
		}
		waveMS := float64(time.Since(wt0).Nanoseconds()) / 1e6
		sort.Float64s(latUS)
		var maxMS float64
		if len(latUS) > 0 {
			maxMS = latUS[len(latUS)-1] / 1000.0
		}
		runtime.GC()
		step := fmt.Sprintf("%02d_ddl_wave_%d", w+2, w+1)
		emitGoDDLMemCurvePoint(cfg, step, ver, waveMS, waveOps, benchPct(latUS, 0.50), benchPct(latUS, 0.99), maxMS, 0, data, memBefore, readBenchMem())
	}

	if useV2 {
		rounds, removed, gcMS, gcP50, gcP99, gcMax := goDrainGCOldVersion(data, ver)
		runtime.GC()
		emitGoDDLMemCurvePoint(cfg, "07_ddl_gc_drain", ver, gcMS, removed, gcP50, gcP99, gcMax, rounds, data, memBefore, readBenchMem())
	}

	for c := 1; c <= 4; c++ {
		ver++
		reloadedIS, scanW, _, buildW, _ := goFullLoad(store, data, ver, cacheBytes)
		curIS = reloadedIS
		runtime.GC()
		reloadStep := fmt.Sprintf("%02d_cycle_%d_reload", 6+c*2, c)
		emitGoDDLMemCurvePoint(cfg, reloadStep, ver, scanW+buildW, cfg.tables, 0, 0, 0, 0, data, memBefore, readBenchMem())

		if useV2 {
			rounds, removed, gcMS, gcP50, gcP99, gcMax := goDrainGCOldVersion(data, ver)
			runtime.GC()
			drainStep := fmt.Sprintf("%02d_cycle_%d_gc_drain", 7+c*2, c)
			emitGoDDLMemCurvePoint(cfg, drainStep, ver, gcMS, removed, gcP50, gcP99, gcMax, rounds, data, memBefore, readBenchMem())
		}
	}

	warm2MS := goWarmup(cfg, curIS, hot)
	runtime.GC()
	emitGoDDLMemCurvePoint(cfg, "16_post_gc_warmup_10k", ver, warm2MS, hot, 0, 0, 0, 0, data, memBefore, readBenchMem())
	store.clearOverlay()
}

func TestInfoSchema700kBench(t *testing.T) {
	if os.Getenv("IS_BENCH_RUN") == "" {
		t.Skip("set IS_BENCH_RUN=1")
	}
	cfg := loadBenchConfig()
	store := newBenchStore(cfg)
	data := NewData()
	counters := &benchSieveCounters{}
	if cfg.mode == "evict-churn" {
		data.tableCache.SetStatusHook(&benchCountingSieveHook{
			inner:    newSieveStatusHookImpl(),
			counters: counters,
		})
	}
	cacheBytes := cfg.cacheMB * 1024 * 1024
	useV2 := cacheBytes > 0

	runtime.GC()
	memBefore := readBenchMem()
	is, scanW, scanC, buildW, buildC := goFullLoad(store, data, 1, cacheBytes)
	runtime.GC()
	memCold := readBenchMem()

	var rssDelta, allocDelta float64
	if memCold.VmRSSBytes > memBefore.VmRSSBytes {
		rssDelta = float64(memCold.VmRSSBytes-memBefore.VmRSSBytes) / float64(cfg.tables)
	}
	if memCold.AllocBytes > memBefore.AllocBytes {
		allocDelta = float64(memCold.AllocBytes-memBefore.AllocBytes) / float64(cfg.tables)
	}
	emitBenchJSON(map[string]any{
		"engine":                      "go",
		"phase":                       "cold_load",
		"tables":                      cfg.tables,
		"dbs":                         cfg.dbs,
		"cache_mb":                    cfg.cacheMB,
		"use_v2":                      useV2,
		"scan_wall_ms":                scanW,
		"scan_cpu_ms":                 scanC,
		"build_wall_ms":               buildW,
		"build_cpu_ms":                buildC,
		"total_wall_ms":               scanW + buildW,
		"total_cpu_ms":                scanC + buildC,
		"mem_before":                  memBefore,
		"mem_after":                   memCold,
		"rss_delta_bytes_per_table":   rssDelta,
		"alloc_delta_bytes_per_table": allocDelta,
	})

	if cfg.mode == "evict-churn" {
		hot := cfg.warmupTables
		if hot <= 0 {
			hot = 50000
		}
		if hot > cfg.tables {
			hot = cfg.tables
		}
		h0, m0, e0 := counters.snapshot()
		warmMS := goWarmup(cfg, is, hot)
		h1, m1, e1 := counters.snapshot()
		runtime.GC()
		emitBenchJSON(map[string]any{
			"engine":           "go",
			"phase":            "evict_churn_warmup",
			"tables":           cfg.tables,
			"cache_mb":         cfg.cacheMB,
			"warmed_tables":    hot,
			"warm_ms":          warmMS,
			"cache_entries":    data.tableCache.Len(),
			"cache_size_bytes": data.tableCache.Size(),
			"cache_hits":       h1 - h0,
			"cache_misses":     m1 - m0,
			"cache_evictions":  e1 - e0,
			"mem_after":        readBenchMem(),
		})
		for _, r := range cfg.readers {
			goRunReaderWorkloadWithCache("evict_churn", cfg, is, r, hot, time.Duration(cfg.durationMS)*time.Millisecond, nil, counters, data)
		}
		return
	}

	if cfg.mode == "ddl-mem-curve" {
		goRunDDLMemCurve(cfg, store, data, is, memBefore, memCold, scanW+buildW, cacheBytes, useV2)
		return
	}

	if cfg.mode == "cliff" {
		target := cfg.warmupTables
		if target <= 0 || target > cfg.tables {
			target = cfg.tables
		}
		warmMS := goWarmup(cfg, is, target)
		runtime.GC()
		emitBenchJSON(map[string]any{
			"engine":        "go",
			"phase":         "cliff_warmup",
			"tables":        cfg.tables,
			"cache_mb":      cfg.cacheMB,
			"warmed_tables": target,
			"warm_ms":       warmMS,
			"mem_after":     readBenchMem(),
		})
		for _, r := range cfg.readers {
			goRunReaderWorkload("cliff_steady_read", cfg, is, r, target, time.Duration(cfg.durationMS)*time.Millisecond, nil)
		}
		return
	}

	if cfg.mode == "all" || cfg.mode == "memory" {
		for _, hot := range []int{10000, 50000} {
			if hot <= cfg.tables {
				warmMS := goWarmup(cfg, is, hot)
				runtime.GC()
				emitBenchJSON(map[string]any{
					"engine":    "go",
					"phase":     fmt.Sprintf("warmup_%d", hot),
					"tables":    cfg.tables,
					"cache_mb":  cfg.cacheMB,
					"hot_set":   hot,
					"warm_ms":   warmMS,
					"mem_after": readBenchMem(),
				})
			}
		}
	}
	if cfg.mode == "memory" {
		return
	}

	latestIS := is
	if cfg.mode == "all" || cfg.mode == "load" {
		reloadedIS, rScanW, rScanC, rBuildW, rBuildC := goFullLoad(store, data, 2, cacheBytes)
		latestIS = reloadedIS
		runtime.GC()
		emitBenchJSON(map[string]any{
			"engine":        "go",
			"phase":         "second_reload",
			"tables":        cfg.tables,
			"cache_mb":      cfg.cacheMB,
			"scan_wall_ms":  rScanW,
			"scan_cpu_ms":   rScanC,
			"build_wall_ms": rBuildW,
			"build_cpu_ms":  rBuildC,
			"total_wall_ms": rScanW + rBuildW,
			"total_cpu_ms":  rScanC + rBuildC,
			"mem_after":     readBenchMem(),
		})
		if cfg.mode == "load" {
			return
		}
	}

	curIS := latestIS
	curVer := latestIS.SchemaMetaVersion()
	if cfg.mode == "all" || cfg.mode == "ddl" || cfg.mode == "concurrent" {
		curIS, curVer = goRunDDLBench(cfg, store, data, latestIS, useV2)
	}
	if cfg.mode == "ddl" {
		return
	}

	dur := time.Duration(cfg.durationMS) * time.Millisecond
	hot := 10000
	if hot > cfg.tables {
		hot = cfg.tables
	}
	_ = goWarmup(cfg, curIS, hot)

	for _, r := range cfg.readers {
		goRunReaderWorkload("concurrent_steady_read", cfg, curIS, r, hot, dur, nil)
	}

	// (b) Concurrent full reload — pre-scan dbInfos so the concurrent window genuinely
	// overlaps resetBeforeFullLoad + InitWithDBInfos write-lock contention!
	{
		prescannedDBs, _, _ := goScanDBInfos(store, useV2)
		var bgStop atomic.Bool
		var bgWG sync.WaitGroup
		bgWG.Add(1)
		v := curVer + 1
		go func() {
			defer bgWG.Done()
			for !bgStop.Load() {
				_, _, _ = goBuildFromDBInfos(store, data, cloneBenchDBInfos(prescannedDBs), v, cacheBytes)
				v++
			}
		}()
		goRunReaderWorkload("concurrent_reload", cfg, curIS, 4, hot, dur, &bgStop)
		bgWG.Wait()
		curVer = v
	}

	// (c) Concurrent ApplyDiff DDL churn
	{
		var bgStop atomic.Bool
		var bgWG sync.WaitGroup
		bgWG.Add(1)
		bgIS := curIS
		v := curVer
		go func() {
			defer bgWG.Done()
			req := &benchReq{store: store}
			op := 0
			for !bgStop.Load() {
				v++
				dbIdx := op % cfg.dbs
				dbID := int64(dbIdx + 1)
				tid := benchTableID(dbIdx, op%(cfg.tables/cfg.dbs), cfg.tables/cfg.dbs)
				name := benchTableName(tid, cfg.mixedCasePct)
				ti := benchBuildTableInfo(dbID, tid, name, cfg.cols, cfg.idxs, false)
				ti.UpdateTS = uint64(v)
				raw, _ := json.Marshal(ti)
				store.putOverlay(dbID, tid, raw)
				diff := &model.SchemaDiff{Version: v, Type: model.ActionModifyColumn, SchemaID: dbID, TableID: tid}
				snap := store.GetSnapshot(kv.MaxVersion)
				m := meta.NewReader(snap)
				b := NewBuilder(req, nil, data, useV2).WithStore(store)
				if err := b.InitWithOldInfoSchema(bgIS); err != nil {
					panic(err)
				}
				if _, err := b.ApplyDiff(m, diff); err != nil {
					panic(err)
				}
				bgIS = b.Build(uint64(v) * 100)
				op++
			}
		}()
		goRunReaderWorkload("concurrent_ddl", cfg, curIS, 4, hot, dur, &bgStop)
		bgWG.Wait()
		curIS = bgIS
		curVer = v
	}

	// (d) Concurrent GCOldVersion (v2 only)
	if useV2 {
		var bgStop atomic.Bool
		var bgWG sync.WaitGroup
		var gcCalls, gcRemoved int
		var gcLatUS []float64
		bgWG.Add(1)
		cutoff := curVer
		go func() {
			defer bgWG.Done()
			for !bgStop.Load() {
				t0 := time.Now()
				rem, _ := data.GCOldVersion(cutoff)
				gcLatUS = append(gcLatUS, float64(time.Since(t0).Nanoseconds())/1e3)
				gcCalls++
				gcRemoved += rem
				time.Sleep(20 * time.Millisecond)
			}
		}()
		goRunReaderWorkload("concurrent_gc", cfg, curIS, 4, hot, dur, &bgStop)
		bgWG.Wait()
		sort.Float64s(gcLatUS)
		var maxMS float64
		if len(gcLatUS) > 0 {
			maxMS = gcLatUS[len(gcLatUS)-1] / 1000.0
		}
		emitBenchJSON(map[string]any{
			"engine":   "go",
			"phase":    "gc_old_version_stats",
			"tables":   cfg.tables,
			"cache_mb": cfg.cacheMB,
			"calls":    gcCalls,
			"removed":  gcRemoved,
			"p50_us":   benchPct(gcLatUS, 0.50),
			"p99_us":   benchPct(gcLatUS, 0.99),
			"max_ms":   maxMS,
		})
	}

	store.clearOverlay()
}
