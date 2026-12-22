//! S1 Benchmark Harness (`specs/D06.3-infoschema/part2-560-spec.md` §4):
//! Reproducible `tidb-rs` InfoSchema v2 benchmark at 100k / 300k / 700k tables,
//! matching `tools/bench/infoschema-700k/go/infoschema_700k_bench_test.go` on
//! identical synthetic schema data, cache budgets, and JSON output schema.
//!
//! Run via:
//! ```bash
//! cargo run --release -p tidb-infoschema --example infoschema_700k_bench -- \
//!     --tables 100000 --dbs 100 --cache-mb 512 --mode all
//! ```
#![allow(clippy::disallowed_methods, clippy::too_many_arguments)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use regex::bytes::Regex;
use tidb_base::Error;
use tidb_base::mysql;
use tidb_codec::{decode_bytes, decode_uint, encode_bytes, encode_uint};
use tidb_infoschema::autoid::Requirement;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::meta::{self, is_table_info_must_load};
use tidb_infoschema::{Data, InfoSchemaV2, new_builder, new_data};
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::Version;
use tidb_model::{
    ActionCreateTable, ActionDropTable, ActionModifyColumn, ActionRenameTable, ChangeStateInfo,
    ColumnInfo, ConstraintInfo, DBInfo, ExchangePartitionInfo, FKInfo, IndexColumn, IndexInfo,
    PartitionDefinition, PartitionInfo, PartitionState, PolicyRefInfo, SchemaDiff, SequenceInfo,
    SessionInfo, SoftdeleteInfo, StatePublic, StatsOptions, TTLInfo, TableAffinityInfo, TableInfo,
    TableLockInfo, TiFlashReplicaInfo, UpdateIndexInfo, VectorIndexInfo, ViewInfo,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// -----------------------------------------------------------------------------
// CLI configuration
// -----------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Config {
    tables: usize,
    dbs: usize,
    cols: usize,
    idxs: usize,
    mixed_case_pct: usize,
    must_load_pct: usize,
    cache_mb: u64,
    mode: String,
    readers: Vec<usize>,
    duration_ms: u64,
    ddl_ops: usize,
    warmup_tables: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            tables: 100_000,
            dbs: 100,
            cols: 10,
            idxs: 2,
            mixed_case_pct: 10,
            must_load_pct: 1,
            cache_mb: 512,
            mode: "all".to_owned(),
            readers: vec![1, 4, 8],
            duration_ms: 1500,
            ddl_ops: 200,
            warmup_tables: 0,
        }
    }
}

fn parse_args() -> Config {
    let mut cfg = Config::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut val = || {
            args.next()
                .unwrap_or_else(|| panic!("missing value for {arg}"))
        };
        match arg.as_str() {
            "--tables" => cfg.tables = val().parse().expect("--tables"),
            "--dbs" => cfg.dbs = val().parse().expect("--dbs"),
            "--cols" => cfg.cols = val().parse().expect("--cols"),
            "--idxs" => cfg.idxs = val().parse().expect("--idxs"),
            "--mixed-case-pct" => cfg.mixed_case_pct = val().parse().expect("--mixed-case-pct"),
            "--must-load-pct" => cfg.must_load_pct = val().parse().expect("--must-load-pct"),
            "--cache-mb" => cfg.cache_mb = val().parse().expect("--cache-mb"),
            "--mode" => cfg.mode = val(),
            "--readers" => {
                cfg.readers = val()
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| s.parse().expect("--readers"))
                    .collect();
            }
            "--duration-ms" => cfg.duration_ms = val().parse().expect("--duration-ms"),
            "--ddl-ops" => cfg.ddl_ops = val().parse().expect("--ddl-ops"),
            "--warmup-tables" => cfg.warmup_tables = val().parse().expect("--warmup-tables"),
            other => panic!("unknown argument: {other}"),
        }
    }
    assert!(cfg.dbs > 0 && cfg.tables >= cfg.dbs);
    cfg
}

// -----------------------------------------------------------------------------
// System metrics: /proc/self/status RSS/HWM, jemalloc stats, CPU ms
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
struct MemSample {
    vm_rss_bytes: u64,
    vm_hwm_bytes: u64,
    jemalloc_allocated: u64,
    jemalloc_active: u64,
    jemalloc_resident: u64,
}

fn read_mem() -> MemSample {
    let _ = tikv_jemalloc_ctl::epoch::advance();
    let jemalloc_allocated = tikv_jemalloc_ctl::stats::allocated::read().unwrap_or(0) as u64;
    let jemalloc_active = tikv_jemalloc_ctl::stats::active::read().unwrap_or(0) as u64;
    let jemalloc_resident = tikv_jemalloc_ctl::stats::resident::read().unwrap_or(0) as u64;
    let mut vm_rss_bytes = 0u64;
    let mut vm_hwm_bytes = 0u64;
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:")
                && let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
            {
                vm_rss_bytes = kb * 1024;
            } else if let Some(rest) = line.strip_prefix("VmHWM:")
                && let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
            {
                vm_hwm_bytes = kb * 1024;
            }
        }
    }
    MemSample {
        vm_rss_bytes,
        vm_hwm_bytes,
        jemalloc_allocated,
        jemalloc_active,
        jemalloc_resident,
    }
}

/// Process CPU time (user + system) in milliseconds from `/proc/self/stat`.
fn process_cpu_ms() -> f64 {
    let Ok(stat) = std::fs::read_to_string("/proc/self/stat") else {
        return 0.0;
    };
    let Some(pos) = stat.rfind(')') else {
        return 0.0;
    };
    let fields: Vec<&str> = stat[pos + 2..].split_whitespace().collect();
    if fields.len() < 13 {
        return 0.0;
    }
    // After ')': index 0 is state (field 3), so utime (field 14) is 11, stime (field 15) is 12.
    let utime: u64 = fields[11].parse().unwrap_or(0);
    let stime: u64 = fields[12].parse().unwrap_or(0);
    // Linux USER_HZ is 100 ticks/sec => 10 ms/tick.
    (utime + stime) as f64 * 10.0
}

fn emit_json(val: &serde_json::Value) {
    println!("BENCH_JSON {val}");
}

fn mem_json(m: MemSample) -> serde_json::Value {
    serde_json::json!({
        "vm_rss_bytes": m.vm_rss_bytes,
        "vm_hwm_bytes": m.vm_hwm_bytes,
        "alloc_bytes": m.jemalloc_allocated,
        "active_bytes": m.jemalloc_active,
        "resident_bytes": m.jemalloc_resident,
    })
}

fn pct_us(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_us.len() - 1) as f64 * p).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)]
}

// -----------------------------------------------------------------------------
// Deterministic dataset & zero-RAM-overhead BenchStore
// -----------------------------------------------------------------------------

const BASE_TABLE_ID: i64 = 1000;

fn db_name(db_idx: usize) -> String {
    format!("db_{db_idx:03}")
}

fn table_id_for(db_idx: usize, local_idx: usize, tables_per_db: usize) -> i64 {
    BASE_TABLE_ID + (db_idx * tables_per_db + local_idx) as i64
}

fn table_name_for(table_id: i64, mixed_case_pct: usize) -> String {
    if mixed_case_pct > 0 && (table_id as usize) % 100 < mixed_case_pct {
        format!("Ord_Item_2026_{table_id:07}")
    } else {
        format!("ord_item_2026_{table_id:07}")
    }
}

fn is_must_load_table(table_id: i64, must_load_pct: usize) -> bool {
    must_load_pct > 0 && (table_id as usize) % 100 < must_load_pct
}

fn build_db_info(db_idx: usize) -> DBInfo {
    DBInfo {
        id: (db_idx + 1) as i64,
        name: CIStr::new(&db_name(db_idx)),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        state: StatePublic,
        ..Default::default()
    }
}

fn build_table_info(
    db_id: i64,
    table_id: i64,
    name: &str,
    ncols: usize,
    nidx: usize,
    partitioned: bool,
) -> TableInfo {
    let mut columns = Vec::with_capacity(ncols);
    for i in 0..ncols {
        let mut ft = match i % 4 {
            0 => FieldType::new(mysql::TypeLonglong),
            1 => {
                let mut f = FieldType::new(mysql::TypeVarchar);
                f.set_flen(64);
                f.set_charset("utf8mb4");
                f.set_collate("utf8mb4_bin");
                f
            }
            2 => FieldType::new(mysql::TypeLong),
            _ => {
                let mut f = FieldType::new(mysql::TypeDatetime);
                f.set_flen(19);
                f
            }
        };
        if i == 0 {
            ft.set_flag(mysql::PriKeyFlag | mysql::NotNullFlag);
        }
        columns.push(Arc::new(ColumnInfo {
            id: (i + 1) as i64,
            name: CIStr::new(&format!("col_{i:02}")),
            offset: i as isize,
            field_type: ft,
            state: StatePublic,
            version: 2,
            ..Default::default()
        }));
    }
    let mut indices = Vec::with_capacity(nidx);
    for i in 0..nidx {
        let c0 = (1 + i * 2) % ncols;
        let c1 = (c0 + 1) % ncols;
        let cols = vec![
            IndexColumn {
                name: columns[c0].name.clone(),
                offset: c0 as isize,
                length: -1,
                ..Default::default()
            },
            IndexColumn {
                name: columns[c1].name.clone(),
                offset: c1 as isize,
                length: -1,
                ..Default::default()
            },
        ];
        indices.push(Arc::new(IndexInfo {
            id: (i + 1) as i64,
            name: CIStr::new(&format!("idx_{i:02}")),
            table: CIStr::new(name),
            columns: Some(cols),
            state: StatePublic,
            ..Default::default()
        }));
    }
    let partition = if partitioned {
        let p0 = 100_000_000 + table_id * 2;
        let p1 = p0 + 1;
        Some(Box::new(PartitionInfo {
            enable: true,
            definitions: Some(vec![
                PartitionDefinition {
                    id: p0,
                    name: CIStr::new("p0"),
                    less_than: Some(vec!["1000".to_owned()]),
                    ..Default::default()
                },
                PartitionDefinition {
                    id: p1,
                    name: CIStr::new("p1"),
                    less_than: Some(vec!["MAXVALUE".to_owned()]),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        }))
    } else {
        None
    };

    TableInfo {
        id: table_id,
        dbid: db_id,
        name: CIStr::new(name),
        charset: "utf8mb4".into(),
        collate: "utf8mb4_bin".into(),
        columns: Some(columns),
        indices: Some(indices),
        partition,
        state: StatePublic,
        version: 5,
        max_column_id: ncols as i64,
        max_index_id: nidx as i64,
        ..Default::default()
    }
}

/// Template-based fast serializer producing valid `TableInfo::marshal_json` output
/// for arbitrary `(db_id, table_id, name)` without holding 700k JSON copies in RAM.
struct TableJsonTemplate {
    /// Template JSON with fixed unique sentinel tokens for id, O-name, L-name, and partition IDs.
    raw: String,
    partitioned: bool,
}

const SENTINEL_TID: i64 = 987_654_321;
const SENTINEL_NAME_O: &str = "__BENCH_TBL_ORIG_NAME__";
const SENTINEL_NAME_L: &str = "__bench_tbl_orig_name__";

impl TableJsonTemplate {
    fn new(ncols: usize, nidx: usize, partitioned: bool) -> Self {
        let ti = build_table_info(1, SENTINEL_TID, SENTINEL_NAME_O, ncols, nidx, partitioned);
        let raw = ti.marshal_json().expect("marshal template");
        assert!(raw.contains(&SENTINEL_TID.to_string()));
        assert!(raw.contains(SENTINEL_NAME_O));
        assert!(raw.contains(SENTINEL_NAME_L));
        Self { raw, partitioned }
    }

    fn render(&self, table_id: i64, name: &str) -> Vec<u8> {
        let lower = name.to_ascii_lowercase();
        let tid_str = table_id.to_string();
        let mut s = self
            .raw
            .replace(&SENTINEL_TID.to_string(), &tid_str)
            .replace(SENTINEL_NAME_O, name)
            .replace(SENTINEL_NAME_L, &lower);
        if self.partitioned {
            let sp0 = (100_000_000 + SENTINEL_TID * 2).to_string();
            let sp1 = (100_000_000 + SENTINEL_TID * 2 + 1).to_string();
            let p0 = (100_000_000 + table_id * 2).to_string();
            let p1 = (100_000_000 + table_id * 2 + 1).to_string();
            s = s.replace(&sp0, &p0).replace(&sp1, &p1);
        }
        s.into_bytes()
    }
}

fn encode_meta_hash_key(key: &[u8], field: &[u8]) -> Vec<u8> {
    let mut ek = Vec::with_capacity(1 + key.len() + field.len() + 24);
    ek.push(b'm');
    encode_bytes(&mut ek, key);
    encode_uint(&mut ek, u64::from(b'h'));
    encode_bytes(&mut ek, field);
    ek
}

fn decode_meta_hash_key(ek: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let rest = ek.strip_prefix(b"m")?;
    let (rest, key) = decode_bytes(rest, None).ok()?;
    let (rest, tp) = decode_uint(rest).ok()?;
    if tp != u64::from(b'h') {
        return None;
    }
    let (_, field) = decode_bytes(rest, None).ok()?;
    Some((key, field))
}

fn decode_meta_hash_prefix_key(ek: &[u8]) -> Option<Vec<u8>> {
    let rest = ek.strip_prefix(b"m")?;
    let (rest, key) = decode_bytes(rest, None).ok()?;
    let (_, tp) = decode_uint(rest).ok()?;
    if tp != u64::from(b'h') {
        return None;
    }
    Some(key)
}

type OverlayMap = HashMap<(i64, i64), Option<Vec<u8>>>;

struct BenchStore {
    dbs: usize,
    tables_per_db: usize,
    mixed_case_pct: usize,
    must_load_pct: usize,
    normal_tmpl: TableJsonTemplate,
    part_tmpl: TableJsonTemplate,
    db_jsons: Vec<Vec<u8>>,
    /// DDL mutations overlay: `(db_id, table_id) -> Some(json)` (create/modify/rename) or `None` (drop).
    overlay: RwLock<OverlayMap>,
}

impl BenchStore {
    fn new(cfg: &Config) -> Arc<Self> {
        let tables_per_db = cfg.tables / cfg.dbs;
        let normal_tmpl = TableJsonTemplate::new(cfg.cols, cfg.idxs, false);
        let part_tmpl = TableJsonTemplate::new(cfg.cols, cfg.idxs, true);
        let db_jsons = (0..cfg.dbs)
            .map(|i| build_db_info(i).marshal_json().unwrap().into_bytes())
            .collect();
        Arc::new(Self {
            dbs: cfg.dbs,
            tables_per_db,
            mixed_case_pct: cfg.mixed_case_pct,
            must_load_pct: cfg.must_load_pct,
            normal_tmpl,
            part_tmpl,
            db_jsons,
            overlay: RwLock::new(HashMap::new()),
        })
    }

    fn base_table_json(&self, db_id: i64, table_id: i64) -> Option<Vec<u8>> {
        if db_id < 1 || db_id as usize > self.dbs {
            return None;
        }
        let db_idx = (db_id - 1) as usize;
        let start = BASE_TABLE_ID + (db_idx * self.tables_per_db) as i64;
        let end = start + self.tables_per_db as i64;
        if table_id < start || table_id >= end {
            return None;
        }
        let name = table_name_for(table_id, self.mixed_case_pct);
        if is_must_load_table(table_id, self.must_load_pct) {
            Some(self.part_tmpl.render(table_id, &name))
        } else {
            Some(self.normal_tmpl.render(table_id, &name))
        }
    }

    fn get_table_bytes(&self, db_id: i64, table_id: i64) -> Option<Vec<u8>> {
        if let Some(entry) = self.overlay.read().get(&(db_id, table_id)) {
            return entry.clone();
        }
        self.base_table_json(db_id, table_id)
    }

    fn put_overlay(&self, db_id: i64, table_id: i64, json: Option<Vec<u8>>) {
        self.overlay.write().insert((db_id, table_id), json);
    }

    fn clear_overlay(&self) {
        self.overlay.write().clear();
    }
}

struct BenchSnapshot {
    store: Arc<BenchStore>,
}

impl Getter for BenchSnapshot {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let res = (|| -> Result<ValueEntry, Error> {
            let Some((key, field)) = decode_meta_hash_key(&k.0) else {
                return Err(ErrNotExist.clone());
            };
            if key == b"DBs" {
                let (db_id, err) = meta::parse_db_key(&field);
                if err.is_ok() && db_id >= 1 && (db_id as usize) <= self.store.dbs {
                    return Ok(new_value_entry(
                        self.store.db_jsons[(db_id - 1) as usize].clone(),
                        0,
                    ));
                }
                return Err(ErrNotExist.clone());
            }
            let (db_id, err) = meta::parse_db_key(&key);
            if err.is_ok() {
                let (tid, terr) = meta::parse_table_key(&field);
                if terr.is_ok()
                    && let Some(bytes) = self.store.get_table_bytes(db_id, tid)
                {
                    return Ok(new_value_entry(bytes, 0));
                }
            }
            Err(ErrNotExist.clone())
        })();
        Box::pin(async move { res })
    }
}

/// Streaming zero-allocation-per-db iterator over either `DBs` or a single `DB:<id>` hash.
struct BenchIter {
    store: Arc<BenchStore>,
    kind: BenchIterKind,
    upper: Vec<u8>,
    cur_key: Key,
    cur_val: Vec<u8>,
    valid: bool,
}

enum BenchIterKind {
    Empty,
    Dbs {
        next_idx: usize,
    },
    DbTables {
        db_id: i64,
        db_key: Vec<u8>,
        base_end: i64,
        cur_tid: i64,
        extra_tids: Vec<i64>,
        extra_idx: usize,
    },
}

impl BenchIter {
    fn advance(&mut self) {
        self.valid = false;
        match &mut self.kind {
            BenchIterKind::Empty => {}
            BenchIterKind::Dbs { next_idx } => {
                if *next_idx < self.store.dbs {
                    let i = *next_idx;
                    *next_idx += 1;
                    let field = meta::db_key_of((i + 1) as i64);
                    let ek = encode_meta_hash_key(b"DBs", &field);
                    if !self.upper.is_empty() && ek >= self.upper {
                        return;
                    }
                    self.cur_key = Key(ek);
                    self.cur_val = self.store.db_jsons[i].clone();
                    self.valid = true;
                }
            }
            BenchIterKind::DbTables {
                db_id,
                db_key,
                base_end,
                cur_tid,
                extra_tids,
                extra_idx,
                ..
            } => {
                while *cur_tid < *base_end {
                    let tid = *cur_tid;
                    *cur_tid += 1;
                    if let Some(bytes) = self.store.get_table_bytes(*db_id, tid) {
                        let field = meta::table_key_of(tid);
                        let ek = encode_meta_hash_key(db_key, &field);
                        if !self.upper.is_empty() && ek >= self.upper {
                            return;
                        }
                        self.cur_key = Key(ek);
                        self.cur_val = bytes;
                        self.valid = true;
                        return;
                    }
                }
                while *extra_idx < extra_tids.len() {
                    let tid = extra_tids[*extra_idx];
                    *extra_idx += 1;
                    if let Some(bytes) = self.store.get_table_bytes(*db_id, tid) {
                        let field = meta::table_key_of(tid);
                        let ek = encode_meta_hash_key(db_key, &field);
                        if !self.upper.is_empty() && ek >= self.upper {
                            return;
                        }
                        self.cur_key = Key(ek);
                        self.cur_val = bytes;
                        self.valid = true;
                        return;
                    }
                }
            }
        }
    }
}

impl KvIterator for BenchIter {
    fn valid(&self) -> bool {
        self.valid
    }
    fn key(&self) -> &Key {
        &self.cur_key
    }
    fn value(&self) -> &[u8] {
        &self.cur_val
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.advance();
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {}
}

impl Retriever for BenchSnapshot {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let kind = match decode_meta_hash_prefix_key(&k.0) {
            Some(ref key) if key == b"DBs" => BenchIterKind::Dbs { next_idx: 0 },
            Some(key) => {
                let (db_id, err) = meta::parse_db_key(&key);
                if err.is_ok() && db_id >= 1 && (db_id as usize) <= self.store.dbs {
                    let db_idx = (db_id - 1) as usize;
                    let base_start = BASE_TABLE_ID + (db_idx * self.store.tables_per_db) as i64;
                    let base_end = base_start + self.store.tables_per_db as i64;
                    let mut extra_tids: Vec<i64> = self
                        .store
                        .overlay
                        .read()
                        .iter()
                        .filter_map(|(&(d, t), v)| {
                            if d == db_id && v.is_some() && (t < base_start || t >= base_end) {
                                Some(t)
                            } else {
                                None
                            }
                        })
                        .collect();
                    extra_tids.sort_unstable();
                    BenchIterKind::DbTables {
                        db_id,
                        db_key: key,
                        base_end,
                        cur_tid: base_start,
                        extra_tids,
                        extra_idx: 0,
                    }
                } else {
                    BenchIterKind::Empty
                }
            }
            None => BenchIterKind::Empty,
        };
        let mut it = BenchIter {
            store: Arc::clone(&self.store),
            kind,
            upper: upper.0.clone(),
            cur_key: Key(Vec::new()),
            cur_val: Vec::new(),
            valid: false,
        };
        it.advance();
        Box::pin(async move { Ok(Box::new(it) as Box<dyn KvIterator + 'a>) })
    }

    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let it = BenchIter {
            store: Arc::clone(&self.store),
            kind: BenchIterKind::Empty,
            upper: Vec::new(),
            cur_key: Key(Vec::new()),
            cur_val: Vec::new(),
            valid: false,
        };
        Box::pin(async move { Ok(Box::new(it) as Box<dyn KvIterator + 'a>) })
    }
}

impl BatchGetter for BenchSnapshot {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        _: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async { Ok(HashMap::new()) })
    }
}

impl Snapshot for BenchSnapshot {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct BenchTxn {
    snap: Arc<dyn Snapshot>,
    opts: HashMap<isize, OptionValue>,
}

impl Getter for BenchTxn {
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        opts: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        self.snap.get(ctx, k, opts)
    }
}

impl Retriever for BenchTxn {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter(k, upper)
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        self.snap.iter_reverse(k, lower)
    }
}

impl BatchGetter for BenchTxn {
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        opts: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        self.snap.batch_get(ctx, keys, opts)
    }
}

impl Transaction for BenchTxn {
    fn size(&self) -> isize {
        0
    }
    fn len(&self) -> isize {
        0
    }
    fn commit<'a>(&'a mut self, _: &'a Context) -> KvFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn rollback(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn string(&self) -> String {
        String::new()
    }
    fn set_option(&mut self, opt: isize, val: OptionValue) {
        self.opts.insert(opt, val);
    }
    fn get_option(&self, opt: isize) -> Option<&(dyn std::any::Any + Send + Sync)> {
        self.opts.get(&opt).map(|v| &**v)
    }
    fn is_read_only(&self) -> bool {
        true
    }
    fn start_ts(&self) -> u64 {
        1
    }
    fn valid(&self) -> bool {
        true
    }
    fn get_snapshot(&self) -> Arc<dyn Snapshot> {
        Arc::clone(&self.snap)
    }
    fn is_pessimistic(&self) -> bool {
        false
    }
}

struct BenchStorageWrapper(Arc<BenchStore>);

impl Storage for BenchStorageWrapper {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        let snap = self.get_snapshot(tidb_kv::version::MaxVersion);
        Box::pin(async move {
            Ok(Box::new(BenchTxn {
                snap,
                opts: HashMap::new(),
            }) as Box<dyn Transaction>)
        })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(BenchSnapshot {
            store: Arc::clone(&self.0),
        })
    }
    fn get_client(&self) -> Arc<dyn Client> {
        unimplemented!()
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        String::new()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async { Ok(Version { ver: 1 }) })
    }
    fn name(&self) -> String {
        "bench".to_owned()
    }
    fn describe(&self) -> String {
        "bench".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct BenchReq(Arc<BenchStorageWrapper>);

impl Requirement for BenchReq {
    fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.0) as Arc<dyn Storage>
    }
}

// -----------------------------------------------------------------------------
// Prototype Stage-1 zero-AST streaming JSON key validator (§7.2 Option (b))
// S1 timing prototype to bound key-validation CPU/wall cost at 100k/300k/700k before S5.
// Production S5 will implement complete per-field scalar type/width checks, full nested
// rule coverage, and the differential fuzz oracle against `TableInfo::unmarshal_json_strict`.
// -----------------------------------------------------------------------------

const USER_IDENTITY_FIELDS: &[&str] = &[
    "Username",
    "Hostname",
    "CurrentUser",
    "AuthUsername",
    "AuthHostname",
    "AuthPlugin",
];

#[derive(Clone, Copy)]
enum SchemaKind {
    TableInfo,
    ColumnInfo,
    ChangeStateInfo,
    IndexInfo,
    IndexColumn,
    VectorIndexInfo,
    ConstraintInfo,
    FkInfo,
    PartitionInfo,
    PartitionDef,
    PartitionState,
    UpdateIndexInfo,
    ViewInfo,
    UserIdentity,
    SequenceInfo,
    TableLockInfo,
    SessionInfo,
    TiFlashReplicaInfo,
    PolicyRefInfo,
    StatsOptions,
    ExchangePartitionInfo,
    TtlInfo,
    TableAffinityInfo,
    SoftdeleteInfo,
    FieldType,
}

impl SchemaKind {
    fn fields(self) -> &'static [&'static str] {
        match self {
            Self::TableInfo => TableInfo::JSON_FIELDS,
            Self::ColumnInfo => ColumnInfo::JSON_FIELDS,
            Self::ChangeStateInfo => ChangeStateInfo::JSON_FIELDS,
            Self::IndexInfo => IndexInfo::JSON_FIELDS,
            Self::IndexColumn => IndexColumn::JSON_FIELDS,
            Self::VectorIndexInfo => VectorIndexInfo::JSON_FIELDS,
            Self::ConstraintInfo => ConstraintInfo::JSON_FIELDS,
            Self::FkInfo => FKInfo::JSON_FIELDS,
            Self::PartitionInfo => PartitionInfo::JSON_FIELDS,
            Self::PartitionDef => PartitionDefinition::JSON_FIELDS,
            Self::PartitionState => PartitionState::JSON_FIELDS,
            Self::UpdateIndexInfo => UpdateIndexInfo::JSON_FIELDS,
            Self::ViewInfo => ViewInfo::JSON_FIELDS,
            Self::UserIdentity => USER_IDENTITY_FIELDS,
            Self::SequenceInfo => SequenceInfo::JSON_FIELDS,
            Self::TableLockInfo => TableLockInfo::JSON_FIELDS,
            Self::SessionInfo => SessionInfo::JSON_FIELDS,
            Self::TiFlashReplicaInfo => TiFlashReplicaInfo::JSON_FIELDS,
            Self::PolicyRefInfo => PolicyRefInfo::JSON_FIELDS,
            Self::StatsOptions => StatsOptions::JSON_FIELDS,
            Self::ExchangePartitionInfo => ExchangePartitionInfo::JSON_FIELDS,
            Self::TtlInfo => TTLInfo::JSON_FIELDS,
            Self::TableAffinityInfo => TableAffinityInfo::JSON_FIELDS,
            Self::SoftdeleteInfo => SoftdeleteInfo::JSON_FIELDS,
            Self::FieldType => &FieldType::JSON_NAMES,
        }
    }
}

#[derive(Clone, Copy)]
enum FieldRule {
    Scalar,
    AnyValue,
    DependencesMap,
    DdlChangedIndexMap,
    NullOnlyFallback,
    CiStr,
    Obj(SchemaKind),
    ArrayOf(SchemaKind),
    ArrayOfScalar,
    ArrayOfCiStr,
}

fn match_field(fields: &'static [&'static str], key: &str) -> Option<&'static str> {
    // Exact match first, then ASCII fold (matches `gostd/json.rs:find_field` for ASCII keys).
    fields.iter().copied().find(|&f| f == key).or_else(|| {
        fields
            .iter()
            .copied()
            .find(|&f| f.eq_ignore_ascii_case(key))
    })
}

fn field_rule(parent: SchemaKind, canonical: &str) -> FieldRule {
    match parent {
        SchemaKind::TableInfo => match canonical {
            "name" | "revision_name" => FieldRule::CiStr,
            "cols" => FieldRule::ArrayOf(SchemaKind::ColumnInfo),
            "index_info" => FieldRule::ArrayOf(SchemaKind::IndexInfo),
            "constraint_info" => FieldRule::ArrayOf(SchemaKind::ConstraintInfo),
            "fk_info" => FieldRule::ArrayOf(SchemaKind::FkInfo),
            "partition" => FieldRule::Obj(SchemaKind::PartitionInfo),
            "view" => FieldRule::Obj(SchemaKind::ViewInfo),
            "sequence" => FieldRule::Obj(SchemaKind::SequenceInfo),
            "Lock" => FieldRule::Obj(SchemaKind::TableLockInfo),
            "tiflash_replica" => FieldRule::Obj(SchemaKind::TiFlashReplicaInfo),
            "policy_ref_info" => FieldRule::Obj(SchemaKind::PolicyRefInfo),
            "stats_options" => FieldRule::Obj(SchemaKind::StatsOptions),
            "exchange_partition_info" => FieldRule::Obj(SchemaKind::ExchangePartitionInfo),
            "ttl_info" => FieldRule::Obj(SchemaKind::TtlInfo),
            "affinity" => FieldRule::Obj(SchemaKind::TableAffinityInfo),
            "softdelete_info" => FieldRule::Obj(SchemaKind::SoftdeleteInfo),
            _ => FieldRule::Scalar,
        },
        SchemaKind::ColumnInfo => match canonical {
            "name" => FieldRule::CiStr,
            "type" => FieldRule::Obj(SchemaKind::FieldType),
            "origin_default" | "default" => FieldRule::AnyValue,
            "origin_default_bit" | "default_bit" => FieldRule::NullOnlyFallback,
            "dependences" => FieldRule::DependencesMap,
            "change_state_info" => FieldRule::Obj(SchemaKind::ChangeStateInfo),
            _ => FieldRule::Scalar,
        },
        SchemaKind::IndexInfo => match canonical {
            "idx_name" | "tbl_name" => FieldRule::CiStr,
            "idx_cols" => FieldRule::ArrayOf(SchemaKind::IndexColumn),
            "affect_column" => FieldRule::ArrayOf(SchemaKind::IndexColumn),
            "vector_info" => FieldRule::Obj(SchemaKind::VectorIndexInfo),
            _ => FieldRule::Scalar,
        },
        SchemaKind::IndexColumn => match canonical {
            "name" => FieldRule::CiStr,
            _ => FieldRule::Scalar,
        },
        SchemaKind::ConstraintInfo => match canonical {
            "name" | "table" => FieldRule::CiStr,
            "constraint_cols" => FieldRule::ArrayOfCiStr,
            _ => FieldRule::Scalar,
        },
        SchemaKind::FkInfo => match canonical {
            "name" | "ref_schema" | "ref_table" => FieldRule::CiStr,
            "cols" | "ref_cols" => FieldRule::ArrayOfCiStr,
            _ => FieldRule::Scalar,
        },
        SchemaKind::PartitionInfo => match canonical {
            "columns" => FieldRule::ArrayOfCiStr,
            "definitions" | "adding_definitions" | "dropping_definitions" => {
                FieldRule::ArrayOf(SchemaKind::PartitionDef)
            }
            "new_table_id" | "ddl_state" | "ddl_type" | "ddl_action" => FieldRule::Scalar,
            "ddl_changed_index" => FieldRule::DdlChangedIndexMap,
            "states" => FieldRule::ArrayOf(SchemaKind::PartitionState),
            "update_index_info" => FieldRule::ArrayOf(SchemaKind::UpdateIndexInfo),
            _ => FieldRule::Scalar,
        },
        SchemaKind::PartitionDef => match canonical {
            "name" => FieldRule::CiStr,
            "less_than" => FieldRule::ArrayOfScalar,
            _ => FieldRule::Scalar,
        },
        SchemaKind::UpdateIndexInfo => match canonical {
            "index_name" => FieldRule::CiStr,
            _ => FieldRule::Scalar,
        },
        SchemaKind::ViewInfo => match canonical {
            "view_definer" => FieldRule::Obj(SchemaKind::UserIdentity),
            "view_cols" => FieldRule::ArrayOfCiStr,
            _ => FieldRule::Scalar,
        },
        SchemaKind::TableLockInfo => match canonical {
            "Sessions" => FieldRule::ArrayOf(SchemaKind::SessionInfo),
            _ => FieldRule::Scalar,
        },
        SchemaKind::TiFlashReplicaInfo => match canonical {
            "LocationLabels" => FieldRule::ArrayOfScalar,
            _ => FieldRule::Scalar,
        },
        SchemaKind::StatsOptions => match canonical {
            "window_start" | "window_end" => FieldRule::NullOnlyFallback,
            _ => FieldRule::Scalar,
        },
        SchemaKind::TtlInfo => match canonical {
            "ColumnName" => FieldRule::CiStr,
            _ => FieldRule::Scalar,
        },
        SchemaKind::FieldType => match canonical {
            "Elems" | "ElemsIsBinaryLit" => FieldRule::ArrayOfScalar,
            _ => FieldRule::Scalar,
        },
        _ => FieldRule::Scalar,
    }
}

struct ZeroAstResult {
    id: i64,
    name_o: String,
    version: u16,
    must_load: bool,
}

struct JsonScanner<'a> {
    b: &'a [u8],
    i: usize,
    depth: usize,
}

impl<'a> JsonScanner<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, i: 0, depth: 0 }
    }

    #[inline]
    fn skip_ws(&mut self) {
        while self.i < self.b.len() {
            match self.b[self.i] {
                b' ' | b'\t' | b'\r' | b'\n' => self.i += 1,
                _ => break,
            }
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.b.get(self.i).copied()
    }

    /// Reads a JSON string key; rejects any escape or non-ASCII byte (forces Stage 2 fallback).
    #[inline]
    fn read_ascii_key(&mut self) -> Option<&'a str> {
        if self.peek() != Some(b'"') {
            return None;
        }
        self.i += 1;
        let start = self.i;
        while self.i < self.b.len() {
            let c = self.b[self.i];
            if c == b'"' {
                let slice = &self.b[start..self.i];
                self.i += 1;
                return std::str::from_utf8(slice).ok();
            }
            if c == b'\\' || !(0x20..0x80).contains(&c) {
                return None;
            }
            self.i += 1;
        }
        None
    }

    fn skip_string(&mut self) -> Option<&'a [u8]> {
        if self.peek() != Some(b'"') {
            return None;
        }
        self.i += 1;
        let start = self.i;
        while self.i < self.b.len() {
            let c = self.b[self.i];
            if c == b'"' {
                let slice = &self.b[start..self.i];
                self.i += 1;
                return Some(slice);
            }
            if c < 0x20 {
                return None;
            }
            if c == b'\\' {
                self.i += 1;
                let esc = *self.b.get(self.i)?;
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.i += 1,
                    b'u' => {
                        if self.i + 4 >= self.b.len() {
                            return None;
                        }
                        for &h in &self.b[self.i + 1..self.i + 5] {
                            if !h.is_ascii_hexdigit() {
                                return None;
                            }
                        }
                        self.i += 5;
                    }
                    _ => return None,
                }
            } else {
                self.i += 1;
            }
        }
        None
    }

    fn skip_number(&mut self, check_finite_f64: bool) -> Option<&'a [u8]> {
        let start = self.i;
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        match self.peek()? {
            b'0' => self.i += 1,
            b'1'..=b'9' => {
                self.i += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.i += 1;
                }
            }
            _ => return None,
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.i += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return None;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.i += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return None;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
        }
        let raw = &self.b[start..self.i];
        if check_finite_f64 && (is_float || raw.len() > 15) {
            let s = std::str::from_utf8(raw).ok()?;
            let v: f64 = s.parse().ok()?;
            if !v.is_finite() {
                return None;
            }
        }
        Some(raw)
    }

    fn skip_literal(&mut self, lit: &[u8]) -> Option<()> {
        if self.b[self.i..].starts_with(lit) {
            self.i += lit.len();
            Some(())
        } else {
            None
        }
    }

    fn skip_any_value(&mut self) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'"' => {
                self.skip_string()?;
                Some(())
            }
            b't' => self.skip_literal(b"true"),
            b'f' => self.skip_literal(b"false"),
            b'n' => self.skip_literal(b"null"),
            b'-' | b'0'..=b'9' => {
                self.skip_number(true)?;
                Some(())
            }
            b'[' => {
                self.depth += 1;
                if self.depth > 10_000 {
                    return None;
                }
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                loop {
                    self.skip_any_value()?;
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b']' => {
                            self.i += 1;
                            self.depth -= 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            b'{' => {
                self.depth += 1;
                if self.depth > 10_000 {
                    return None;
                }
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                loop {
                    self.skip_ws();
                    self.skip_string()?;
                    self.skip_ws();
                    if self.peek() != Some(b':') {
                        return None;
                    }
                    self.i += 1;
                    self.skip_any_value()?;
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b'}' => {
                            self.i += 1;
                            self.depth -= 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            _ => None,
        }
    }

    fn skip_scalar(&mut self) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'"' => {
                self.skip_string()?;
                Some(())
            }
            b't' => self.skip_literal(b"true"),
            b'f' => self.skip_literal(b"false"),
            b'n' => self.skip_literal(b"null"),
            b'-' | b'0'..=b'9' => {
                self.skip_number(true)?;
                Some(())
            }
            _ => None,
        }
    }

    fn skip_cistr(&mut self, capture_o: Option<&mut String>) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'n' => self.skip_literal(b"null"),
            b'"' => {
                let raw = self.skip_string()?;
                if let Some(out) = capture_o {
                    if raw.contains(&b'\\') {
                        return None;
                    }
                    *out = std::str::from_utf8(raw).ok()?.to_owned();
                }
                Some(())
            }
            b'{' => {
                self.depth += 1;
                if self.depth > 10_000 {
                    return None;
                }
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                let mut seen_o = false;
                let mut seen_l = false;
                let mut out_o = capture_o;
                loop {
                    self.skip_ws();
                    let k = self.read_ascii_key()?;
                    let canon = match_field(CIStr::JSON_FIELDS, k)?;
                    if canon == "O" {
                        if seen_o {
                            return None;
                        }
                        seen_o = true;
                    } else {
                        if seen_l {
                            return None;
                        }
                        seen_l = true;
                    }
                    self.skip_ws();
                    if self.peek() != Some(b':') {
                        return None;
                    }
                    self.i += 1;
                    self.skip_ws();
                    if self.peek() == Some(b'n') {
                        self.skip_literal(b"null")?;
                    } else {
                        let raw = self.skip_string()?;
                        if canon == "O"
                            && let Some(out) = out_o.as_deref_mut()
                        {
                            if raw.contains(&b'\\') {
                                return None;
                            }
                            *out = std::str::from_utf8(raw).ok()?.to_owned();
                        }
                    }
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b'}' => {
                            self.i += 1;
                            self.depth -= 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            _ => None,
        }
    }

    fn validate_array(&mut self, elem: FieldRule) -> Option<()> {
        self.skip_ws();
        if self.peek() == Some(b'n') {
            return self.skip_literal(b"null");
        }
        if self.peek() != Some(b'[') {
            return None;
        }
        self.depth += 1;
        if self.depth > 10_000 {
            return None;
        }
        self.i += 1;
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.i += 1;
            self.depth -= 1;
            return Some(());
        }
        loop {
            match elem {
                FieldRule::Scalar => self.skip_scalar()?,
                FieldRule::CiStr => self.skip_cistr(None)?,
                FieldRule::Obj(kind) => self.validate_object(kind, None, None, None)?,
                _ => return None,
            }
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b']' => {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    fn validate_dependences(&mut self) -> Option<()> {
        self.skip_ws();
        if self.peek() == Some(b'n') {
            return self.skip_literal(b"null");
        }
        if self.peek() != Some(b'{') {
            return None;
        }
        self.i += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            return Some(());
        }
        loop {
            self.skip_ws();
            self.skip_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return None;
            }
            self.i += 1;
            self.skip_ws();
            match self.peek()? {
                b'n' => self.skip_literal(b"null")?,
                b'{' => {
                    self.i += 1;
                    self.skip_ws();
                    if self.peek() != Some(b'}') {
                        return None;
                    }
                    self.i += 1;
                }
                _ => return None,
            }
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    fn validate_object(
        &mut self,
        kind: SchemaKind,
        mut out_id: Option<&mut i64>,
        mut out_name_o: Option<&mut String>,
        mut out_version: Option<&mut u16>,
    ) -> Option<()> {
        self.skip_ws();
        if self.peek() == Some(b'n') {
            return self.skip_literal(b"null");
        }
        if self.peek() != Some(b'{') {
            return None;
        }
        self.depth += 1;
        if self.depth > 10_000 {
            return None;
        }
        self.i += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            self.depth -= 1;
            return Some(());
        }
        let fields = kind.fields();
        // Compact 128-bit duplicate-key bitset (TableInfo has < 100 fields).
        let mut seen_mask: u128 = 0;
        loop {
            self.skip_ws();
            let key = self.read_ascii_key()?;
            let mut idx_opt = None;
            for (idx, &f) in fields.iter().enumerate() {
                if f == key {
                    idx_opt = Some(idx);
                    break;
                }
            }
            if idx_opt.is_none() {
                for (idx, &f) in fields.iter().enumerate() {
                    if f.eq_ignore_ascii_case(key) {
                        idx_opt = Some(idx);
                        break;
                    }
                }
            }
            let fidx = idx_opt?;
            if fidx >= 128 || (seen_mask & (1u128 << fidx)) != 0 {
                return None;
            }
            seen_mask |= 1u128 << fidx;
            let canon = fields[fidx];

            self.skip_ws();
            if self.peek() != Some(b':') {
                return None;
            }
            self.i += 1;

            if matches!(kind, SchemaKind::TableInfo) {
                if canon == "id" {
                    self.skip_ws();
                    let raw = self.skip_number(false)?;
                    let v: i64 = std::str::from_utf8(raw).ok()?.parse().ok()?;
                    if let Some(id_ref) = out_id.as_deref_mut() {
                        *id_ref = v;
                    }
                } else if canon == "version" {
                    self.skip_ws();
                    let raw = self.skip_number(false)?;
                    let v: u16 = std::str::from_utf8(raw).ok()?.parse().ok()?;
                    if let Some(ver_ref) = out_version.as_deref_mut() {
                        *ver_ref = v;
                    }
                } else if canon == "name" {
                    self.skip_cistr(out_name_o.as_deref_mut())?;
                } else {
                    self.validate_field_value(field_rule(kind, canon))?;
                }
            } else {
                self.validate_field_value(field_rule(kind, canon))?;
            }

            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    fn validate_field_value(&mut self, rule: FieldRule) -> Option<()> {
        match rule {
            FieldRule::Scalar => self.skip_scalar(),
            FieldRule::AnyValue => self.skip_any_value(),
            FieldRule::DependencesMap => self.validate_dependences(),
            FieldRule::DdlChangedIndexMap | FieldRule::NullOnlyFallback => {
                self.skip_ws();
                self.skip_literal(b"null")
            }
            FieldRule::CiStr => self.skip_cistr(None),
            FieldRule::Obj(child) => self.validate_object(child, None, None, None),
            FieldRule::ArrayOf(child) => self.validate_array(FieldRule::Obj(child)),
            FieldRule::ArrayOfScalar => self.validate_array(FieldRule::Scalar),
            FieldRule::ArrayOfCiStr => self.validate_array(FieldRule::CiStr),
        }
    }
}

fn validate_table_info_json_zero_ast(value: &[u8]) -> Option<ZeroAstResult> {
    let mut sc = JsonScanner::new(value);
    let mut id = 0i64;
    let mut name_o = String::new();
    let mut version = 0u16;
    sc.validate_object(
        SchemaKind::TableInfo,
        Some(&mut id),
        Some(&mut name_o),
        Some(&mut version),
    )?;
    sc.skip_ws();
    if sc.i != value.len() {
        return None;
    }
    if version > tidb_model::TableInfoVersion5 {
        return None;
    }
    let must_load = is_table_info_must_load(value);
    if must_load {
        return None;
    }
    Some(ZeroAstResult {
        id,
        name_o,
        version,
        must_load,
    })
}

// -----------------------------------------------------------------------------
// Benchmark runners
// -----------------------------------------------------------------------------

/// Scans DB metadata from storage once, returning `(db_infos, scan_wall_ms, scan_cpu_ms)`.
async fn scan_db_infos_strict(
    storage: &Arc<BenchStorageWrapper>,
    unbounded_all_tables: bool,
) -> (Vec<DBInfo>, f64, f64) {
    let snap = storage.get_snapshot(tidb_kv::version::MaxVersion);
    let m = meta::new_reader(snap).with_strict_meta_decode(true);

    let scan_wall_t0 = Instant::now();
    let scan_cpu_t0 = process_cpu_ms();
    let dbs = m.list_databases().await.expect("list_databases");
    let mut db_infos = Vec::with_capacity(dbs.len());
    for mut db in dbs {
        if unbounded_all_tables {
            let scan = m
                .scan_db_tables_strict(db.id, &db.name.o, true)
                .await
                .expect("scan_db_tables_strict all");
            db.deprecated.tables = Some(
                scan.extra_checked_tables
                    .into_iter()
                    .map(Arc::new)
                    .collect(),
            );
        } else {
            let scan = m
                .scan_db_tables_strict(db.id, &db.name.o, false)
                .await
                .expect("scan_db_tables_strict");
            let mut map = BTreeMap::new();
            for (name_bytes, id) in scan.name2_id {
                map.insert(String::from_utf8_lossy(&name_bytes).into_owned(), id);
            }
            db.table_name2_id = Some(map);
            db.deprecated.tables = Some(scan.must_load_tables.into_iter().map(Arc::new).collect());
        }
        db_infos.push(db);
    }
    let scan_wall_ms = scan_wall_t0.elapsed().as_secs_f64() * 1000.0;
    let scan_cpu_ms = process_cpu_ms() - scan_cpu_t0;
    (db_infos, scan_wall_ms, scan_cpu_ms)
}

async fn build_from_db_infos(
    storage: &Arc<BenchStorageWrapper>,
    data: &Arc<Data>,
    db_infos: Vec<DBInfo>,
    schema_version: i64,
    cache_bytes: u64,
) -> (InfoSchemaV2, f64, f64) {
    tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.store(cache_bytes, Ordering::SeqCst);
    data.set_cache_capacity(cache_bytes);

    let build_wall_t0 = Instant::now();
    let build_cpu_t0 = process_cpu_ms();
    let req: Arc<dyn Requirement> = Arc::new(BenchReq(Arc::clone(storage)));
    let mut builder =
        new_builder(Some(req), None, Arc::clone(data)).with_store(Arc::clone(storage) as _);
    builder
        .init_with_db_infos(db_infos, Vec::new(), Vec::new(), schema_version)
        .await
        .expect("init_with_db_infos");
    let is = builder.build(schema_version as u64 * 100).await;
    let build_wall_ms = build_wall_t0.elapsed().as_secs_f64() * 1000.0;
    let build_cpu_ms = process_cpu_ms() - build_cpu_t0;
    (is, build_wall_ms, build_cpu_ms)
}

async fn full_load_strict(
    storage: &Arc<BenchStorageWrapper>,
    data: &Arc<Data>,
    schema_version: i64,
    cache_bytes: u64,
    unbounded_all_tables: bool,
) -> (InfoSchemaV2, f64, f64, f64, f64) {
    let (db_infos, scan_wall_ms, scan_cpu_ms) =
        scan_db_infos_strict(storage, unbounded_all_tables).await;
    let (is, build_wall_ms, build_cpu_ms) =
        build_from_db_infos(storage, data, db_infos, schema_version, cache_bytes).await;
    (is, scan_wall_ms, scan_cpu_ms, build_wall_ms, build_cpu_ms)
}

fn run_scan_3way(cfg: &Config) {
    let pool_size = cfg.tables.min(2_000);
    let normal_tmpl = TableJsonTemplate::new(cfg.cols, cfg.idxs, false);
    let part_tmpl = TableJsonTemplate::new(cfg.cols, cfg.idxs, true);
    let mut pool: Vec<Vec<u8>> = Vec::with_capacity(pool_size);
    for i in 0..pool_size {
        let tid = BASE_TABLE_ID + i as i64;
        let name = table_name_for(tid, cfg.mixed_case_pct);
        let bytes = if is_must_load_table(tid, cfg.must_load_pct) {
            part_tmpl.render(tid, &name)
        } else {
            normal_tmpl.render(tid, &name)
        };
        pool.push(bytes);
    }

    // Sanity check: every Stage-1 accepted entry matches unmarshal_json_strict + is_table_info_must_load.
    let mut stage1_accepted = 0usize;
    let mut stage2_fallback = 0usize;
    for bytes in &pool {
        let mut ti = TableInfo::default();
        let warns = ti.unmarshal_json_strict(bytes).expect("pool valid strict");
        assert!(warns.is_empty());
        let expected_must_load = is_table_info_must_load(bytes);
        if let Some(res) = validate_table_info_json_zero_ast(bytes) {
            assert_eq!(res.id, ti.id);
            assert_eq!(res.name_o, ti.name.o);
            assert_eq!(res.version, ti.version);
            assert_eq!(res.must_load, expected_must_load);
            assert!(!expected_must_load);
            stage1_accepted += 1;
        } else {
            stage2_fallback += 1;
        }
    }

    let id_re = Regex::new(r#""id":(\d+)"#).unwrap();
    let name_re = Regex::new(r#""name":\{"O":"([^"]+)""#).unwrap();

    // (i) Current strict AST (`unmarshal_json_strict` + version > 5 + must_load)
    let t0 = Instant::now();
    let c0 = process_cpu_ms();
    let mut strict_sum = 0i64;
    for i in 0..cfg.tables {
        let bytes = &pool[i % pool_size];
        let mut ti = TableInfo::default();
        let _ = std::hint::black_box(ti.unmarshal_json_strict(bytes).unwrap());
        let _ = std::hint::black_box(ti.version > tidb_model::TableInfoVersion5);
        let _ = std::hint::black_box(is_table_info_must_load(bytes));
        strict_sum = strict_sum.wrapping_add(std::hint::black_box(ti.id));
    }
    let strict_wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let strict_cpu_ms = process_cpu_ms() - c0;

    // (ii) Locked Option (b): Mode B zero-AST key validator + Stage 2 fallback for must_load
    let t0 = Instant::now();
    let c0 = process_cpu_ms();
    let mut mode_b_sum = 0i64;
    let mut mode_b_fallbacks = 0usize;
    for i in 0..cfg.tables {
        let bytes = &pool[i % pool_size];
        if let Some(res) = validate_table_info_json_zero_ast(bytes) {
            mode_b_sum = mode_b_sum.wrapping_add(res.id);
        } else {
            mode_b_fallbacks += 1;
            let mut ti = TableInfo::default();
            let _ = ti.unmarshal_json_strict(bytes).unwrap();
            mode_b_sum = mode_b_sum.wrapping_add(ti.id);
        }
    }
    let mode_b_wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mode_b_cpu_ms = process_cpu_ms() - c0;
    assert_eq!(strict_sum, mode_b_sum);

    // (iii) Lower-bound reference: regex id/name + is_table_info_must_load (+ strict on must_load only)
    let t0 = Instant::now();
    let c0 = process_cpu_ms();
    let mut raw_sum = 0i64;
    for i in 0..cfg.tables {
        let bytes = &pool[i % pool_size];
        if is_table_info_must_load(bytes) {
            let mut ti = TableInfo::default();
            let _ = ti.unmarshal_json_strict(bytes).unwrap();
            raw_sum = raw_sum.wrapping_add(ti.id);
        } else {
            let id: i64 = id_re
                .captures(bytes)
                .and_then(|c| c.get(1))
                .and_then(|m| std::str::from_utf8(m.as_bytes()).ok())
                .and_then(|s| s.parse().ok())
                .unwrap();
            let _name = name_re
                .captures(bytes)
                .and_then(|c| c.get(1))
                .unwrap()
                .as_bytes();
            raw_sum = raw_sum.wrapping_add(id);
        }
    }
    let raw_wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let raw_cpu_ms = process_cpu_ms() - c0;
    assert_eq!(strict_sum, raw_sum);

    emit_json(&serde_json::json!({
        "engine": "rust",
        "phase": "scan3way",
        "tables": cfg.tables,
        "pool_size": pool_size,
        "avg_json_bytes": pool.iter().map(Vec::len).sum::<usize>() / pool_size,
        "stage1_accepted_in_pool": stage1_accepted,
        "stage2_fallback_in_pool": stage2_fallback,
        "mode_b_fallbacks": mode_b_fallbacks,
        "strict_ast_wall_ms": strict_wall_ms,
        "strict_ast_cpu_ms": strict_cpu_ms,
        "mode_b_zero_ast_wall_ms": mode_b_wall_ms,
        "mode_b_zero_ast_cpu_ms": mode_b_cpu_ms,
        "raw_fast_wall_ms": raw_wall_ms,
        "raw_fast_cpu_ms": raw_cpu_ms,
        "mode_b_vs_strict_speedup": strict_wall_ms / mode_b_wall_ms.max(0.001),
        "mode_b_vs_raw_ratio": mode_b_wall_ms / raw_wall_ms.max(0.001),
    }));
}

async fn run_ddl_bench(
    cfg: &Config,
    store: &Arc<BenchStore>,
    storage: &Arc<BenchStorageWrapper>,
    data: &Arc<Data>,
    base_is: &InfoSchemaV2,
) -> (InfoSchemaV2, i64) {
    let mut cur_is = base_is.clone_and_update_ts(1000);
    let mut ver = cur_is.schema_meta_version();
    let mut lat_us = Vec::with_capacity(cfg.ddl_ops);
    let mut next_tid = BASE_TABLE_ID + cfg.tables as i64 + 10_000;
    let mut created: Vec<(i64, i64)> = Vec::new();
    let req: Arc<dyn Requirement> = Arc::new(BenchReq(Arc::clone(storage)));

    for op_i in 0..cfg.ddl_ops {
        ver += 1;
        let db_id = (op_i % cfg.dbs) as i64 + 1;
        let kind = op_i % 4;
        let diff = match kind {
            0 => {
                // CREATE TABLE
                let tid = next_tid;
                next_tid += 1;
                let name = format!("ddl_tbl_{tid}");
                let bytes = store.normal_tmpl.render(tid, &name);
                store.put_overlay(db_id, tid, Some(bytes));
                created.push((db_id, tid));
                SchemaDiff {
                    version: ver,
                    type_: ActionCreateTable,
                    schema_id: db_id,
                    table_id: tid,
                    ..Default::default()
                }
            }
            1 => {
                // ALTER TABLE (modify existing)
                let tid = table_id_for(
                    op_i % cfg.dbs,
                    (op_i / 4) % (cfg.tables / cfg.dbs),
                    cfg.tables / cfg.dbs,
                );
                let name = table_name_for(tid, cfg.mixed_case_pct);
                let mut ti = build_table_info(db_id, tid, &name, cfg.cols, cfg.idxs, false);
                ti.update_ts = ver as u64;
                store.put_overlay(db_id, tid, Some(ti.marshal_json().unwrap().into_bytes()));
                SchemaDiff {
                    version: ver,
                    type_: ActionModifyColumn,
                    schema_id: db_id,
                    table_id: tid,
                    ..Default::default()
                }
            }
            2 => {
                // RENAME TABLE (rename a previously created table, else modify)
                if let Some(&(cd, ct)) = created.last() {
                    let new_name = format!("ddl_renamed_{ct}_{ver}");
                    let bytes = store.normal_tmpl.render(ct, &new_name);
                    store.put_overlay(cd, ct, Some(bytes));
                    SchemaDiff {
                        version: ver,
                        type_: ActionRenameTable,
                        schema_id: cd,
                        table_id: ct,
                        old_schema_id: cd,
                        old_table_id: ct,
                        ..Default::default()
                    }
                } else {
                    let tid = table_id_for(0, 0, cfg.tables / cfg.dbs);
                    SchemaDiff {
                        version: ver,
                        type_: ActionModifyColumn,
                        schema_id: 1,
                        table_id: tid,
                        ..Default::default()
                    }
                }
            }
            _ => {
                // DROP TABLE
                if let Some((cd, ct)) = created.pop() {
                    store.put_overlay(cd, ct, None);
                    SchemaDiff {
                        version: ver,
                        type_: ActionDropTable,
                        schema_id: cd,
                        table_id: ct,
                        ..Default::default()
                    }
                } else {
                    let tid = table_id_for(0, 1, cfg.tables / cfg.dbs);
                    SchemaDiff {
                        version: ver,
                        type_: ActionModifyColumn,
                        schema_id: 1,
                        table_id: tid,
                        ..Default::default()
                    }
                }
            }
        };

        let snap = storage.get_snapshot(tidb_kv::version::MaxVersion);
        let m = meta::new_reader(snap).with_strict_meta_decode(true);
        let mut b = new_builder(Some(Arc::clone(&req)), None, Arc::clone(data))
            .with_store(Arc::clone(storage) as _);
        b.init_with_old_info_schema(&cur_is).unwrap();

        let t0 = Instant::now();
        b.apply_diff(&m, &diff).await.expect("apply_diff");
        cur_is = b.build(ver as u64 * 100).await;
        lat_us.push(t0.elapsed().as_secs_f64() * 1e6);
    }

    lat_us.sort_by(|a, b| a.total_cmp(b));
    emit_json(&serde_json::json!({
        "engine": "rust",
        "phase": "ddl_apply_diff",
        "tables": cfg.tables,
        "cache_mb": cfg.cache_mb,
        "ops": cfg.ddl_ops,
        "p50_us": pct_us(&lat_us, 0.50),
        "p99_us": pct_us(&lat_us, 0.99),
        "max_us": lat_us.last().copied().unwrap_or(0.0),
    }));

    (cur_is, ver)
}

fn run_reader_workload(
    phase: &str,
    cfg: &Config,
    is: Arc<InfoSchemaV2>,
    readers: usize,
    hot_set: usize,
    duration: Duration,
    bg_stop: Option<Arc<AtomicBool>>,
) {
    let tables_per_db = cfg.tables / cfg.dbs;
    let hot = hot_set.min(cfg.tables).max(1);
    let stop = Arc::new(AtomicBool::new(false));
    let total_point_ops = Arc::new(AtomicU64::new(0));
    let total_list_ops = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(std::sync::Barrier::new(readers + 1));

    let mut handles = Vec::with_capacity(readers);
    for r_id in 0..readers {
        let is_c = Arc::clone(&is);
        let stop_c = Arc::clone(&stop);
        let pts_c = Arc::clone(&total_point_ops);
        let lst_c = Arc::clone(&total_list_ops);
        let bar_c = Arc::clone(&barrier);
        let dbs = cfg.dbs;
        let mixed = cfg.mixed_case_pct;
        handles.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            bar_c.wait();
            rt.block_on(async move {
                const SAMPLE_CAP: usize = 100_000;
                const LIST_CAP: usize = 10_000;
                let mut point_lat_us = Vec::with_capacity(8192);
                let mut list_lat_us = Vec::with_capacity(512);
                let mut max_point_us = 0.0f64;
                let mut max_list_us = 0.0f64;
                let mut x: u64 = (r_id as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let mut iter = 0u64;
                let mut list_iter = 0u64;
                while !stop_c.load(Ordering::Relaxed) {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let idx = (x as usize) % hot;
                    let db_idx = idx % dbs;
                    let local_idx = (idx / dbs) % tables_per_db;
                    let tid = table_id_for(db_idx, local_idx, tables_per_db);
                    let db_ci = CIStr::new(&db_name(db_idx));
                    let tbl_ci = CIStr::new(&table_name_for(tid, mixed));

                    let t0 = Instant::now();
                    if iter.is_multiple_of(2) {
                        let _ = is_c.table_by_name(Ctx::background(), &db_ci, &tbl_ci).await;
                    } else {
                        let _ = is_c.table_by_id(Ctx::background(), tid).await;
                    }
                    let us = t0.elapsed().as_secs_f64() * 1e6;
                    if us > max_point_us {
                        max_point_us = us;
                    }
                    if point_lat_us.len() < SAMPLE_CAP {
                        point_lat_us.push(us);
                    } else {
                        let slot = (x as usize) % ((iter as usize) + 1);
                        if slot < SAMPLE_CAP {
                            point_lat_us[slot] = us;
                        }
                    }
                    pts_c.fetch_add(1, Ordering::Relaxed);

                    if iter.is_multiple_of(200) {
                        let lt0 = Instant::now();
                        let _ = is_c.schema_simple_table_infos(&db_ci);
                        let lus = lt0.elapsed().as_secs_f64() * 1e6;
                        if lus > max_list_us {
                            max_list_us = lus;
                        }
                        if list_lat_us.len() < LIST_CAP {
                            list_lat_us.push(lus);
                        } else {
                            let slot = (x as usize) % ((list_iter as usize) + 1);
                            if slot < LIST_CAP {
                                list_lat_us[slot] = lus;
                            }
                        }
                        list_iter += 1;
                        lst_c.fetch_add(1, Ordering::Relaxed);
                    }
                    iter += 1;
                }
                (point_lat_us, list_lat_us, max_point_us, max_list_us)
            })
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    std::thread::sleep(duration);
    stop.store(true, Ordering::Relaxed);
    if let Some(bg) = bg_stop {
        bg.store(true, Ordering::Relaxed);
    }

    let mut all_point = Vec::new();
    let mut all_list = Vec::new();
    let mut max_point_us = 0.0f64;
    let mut max_list_us = 0.0f64;
    for h in handles {
        let (mut p, mut l, mp, ml) = h.join().unwrap();
        all_point.append(&mut p);
        all_list.append(&mut l);
        if mp > max_point_us {
            max_point_us = mp;
        }
        if ml > max_list_us {
            max_list_us = ml;
        }
    }
    let elapsed_s = t0.elapsed().as_secs_f64();
    all_point.sort_by(|a, b| a.total_cmp(b));
    all_list.sort_by(|a, b| a.total_cmp(b));
    let pts = total_point_ops.load(Ordering::Relaxed);
    let lst = total_list_ops.load(Ordering::Relaxed);

    emit_json(&serde_json::json!({
        "engine": "rust",
        "phase": phase,
        "tables": cfg.tables,
        "cache_mb": cfg.cache_mb,
        "readers": readers,
        "hot_set": hot,
        "point_ops": pts,
        "point_ops_per_sec": pts as f64 / elapsed_s.max(0.001),
        "point_p50_us": pct_us(&all_point, 0.50),
        "point_p99_us": pct_us(&all_point, 0.99),
        "point_p999_us": pct_us(&all_point, 0.999),
        "point_max_stall_ms": max_point_us / 1000.0,
        "list_ops": lst,
        "list_p50_us": pct_us(&all_list, 0.50),
        "list_p99_us": pct_us(&all_list, 0.99),
        "list_max_stall_ms": max_list_us / 1000.0,
    }));
}

async fn warmup_hot_set(cfg: &Config, is: &InfoSchemaV2, count: usize) -> f64 {
    let tables_per_db = cfg.tables / cfg.dbs;
    let n = count.min(cfg.tables);
    let t0 = Instant::now();
    for idx in 0..n {
        let db_idx = idx % cfg.dbs;
        let local_idx = (idx / cfg.dbs) % tables_per_db;
        let tid = table_id_for(db_idx, local_idx, tables_per_db);
        let db_ci = CIStr::new(&db_name(db_idx));
        let tbl_ci = CIStr::new(&table_name_for(tid, cfg.mixed_case_pct));
        let _ = is.table_by_name(Ctx::background(), &db_ci, &tbl_ci).await;
    }
    t0.elapsed().as_secs_f64() * 1000.0
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cfg = parse_args();

    if cfg.mode == "scan3way" {
        run_scan_3way(&cfg);
        return;
    }

    let store = BenchStore::new(&cfg);
    let storage = Arc::new(BenchStorageWrapper(Arc::clone(&store)));
    let data = new_data();
    let cache_bytes = cfg.cache_mb * 1024 * 1024;
    let unbounded_all = cfg.cache_mb == 0;

    let mem_before = read_mem();
    let (is, scan_wall_ms, scan_cpu_ms, build_wall_ms, build_cpu_ms) =
        full_load_strict(&storage, &data, 1, cache_bytes, unbounded_all).await;
    let mem_cold = read_mem();

    emit_json(&serde_json::json!({
        "engine": "rust",
        "phase": "cold_load",
        "tables": cfg.tables,
        "dbs": cfg.dbs,
        "cache_mb": cfg.cache_mb,
        "scan_wall_ms": scan_wall_ms,
        "scan_cpu_ms": scan_cpu_ms,
        "build_wall_ms": build_wall_ms,
        "build_cpu_ms": build_cpu_ms,
        "total_wall_ms": scan_wall_ms + build_wall_ms,
        "total_cpu_ms": scan_cpu_ms + build_cpu_ms,
        "mem_before": mem_json(mem_before),
        "mem_after": mem_json(mem_cold),
        "rss_delta_bytes_per_table": (mem_cold.vm_rss_bytes.saturating_sub(mem_before.vm_rss_bytes)) as f64 / cfg.tables as f64,
        "alloc_delta_bytes_per_table": (mem_cold.jemalloc_allocated.saturating_sub(mem_before.jemalloc_allocated)) as f64 / cfg.tables as f64,
    }));

    if cfg.mode == "cliff" {
        let target = if cfg.warmup_tables > 0 {
            cfg.warmup_tables
        } else {
            cfg.tables
        };
        let warm_ms = warmup_hot_set(&cfg, &is, target).await;
        let mem_warm = read_mem();
        emit_json(&serde_json::json!({
            "engine": "rust",
            "phase": "cliff_warmup",
            "tables": cfg.tables,
            "cache_mb": cfg.cache_mb,
            "warmed_tables": target.min(cfg.tables),
            "warm_ms": warm_ms,
            "mem_after": mem_json(mem_warm),
        }));
        let is_arc = Arc::new(is);
        for &r in &cfg.readers {
            run_reader_workload(
                "cliff_steady_read",
                &cfg,
                Arc::clone(&is_arc),
                r,
                target.min(cfg.tables),
                Duration::from_millis(cfg.duration_ms),
                None,
            );
        }
        return;
    }

    if cfg.mode == "all" || cfg.mode == "memory" {
        for &hot in &[10_000usize, 50_000usize] {
            if hot <= cfg.tables {
                let warm_ms = warmup_hot_set(&cfg, &is, hot).await;
                let mem_warm = read_mem();
                emit_json(&serde_json::json!({
                    "engine": "rust",
                    "phase": format!("warmup_{hot}"),
                    "tables": cfg.tables,
                    "cache_mb": cfg.cache_mb,
                    "hot_set": hot,
                    "warm_ms": warm_ms,
                    "mem_after": mem_json(mem_warm),
                }));
            }
        }
    }

    if cfg.mode == "memory" {
        return;
    }

    let mut latest_is = is;
    if cfg.mode == "all" || cfg.mode == "load" {
        let (reloaded_is, r_scan_w, r_scan_c, r_build_w, r_build_c) =
            full_load_strict(&storage, &data, 2, cache_bytes, unbounded_all).await;
        latest_is = reloaded_is;
        let mem_reload = read_mem();
        emit_json(&serde_json::json!({
            "engine": "rust",
            "phase": "second_reload",
            "tables": cfg.tables,
            "cache_mb": cfg.cache_mb,
            "scan_wall_ms": r_scan_w,
            "scan_cpu_ms": r_scan_c,
            "build_wall_ms": r_build_w,
            "build_cpu_ms": r_build_c,
            "total_wall_ms": r_scan_w + r_build_w,
            "total_cpu_ms": r_scan_c + r_build_c,
            "mem_after": mem_json(mem_reload),
        }));
        if cfg.mode == "load" {
            return;
        }
    }

    if cfg.mode == "all" {
        run_scan_3way(&cfg);
    }

    let (mut cur_is, mut cur_ver) =
        if cfg.mode == "all" || cfg.mode == "ddl" || cfg.mode == "concurrent" {
            run_ddl_bench(&cfg, &store, &storage, &data, &latest_is).await
        } else {
            let v = latest_is.schema_meta_version();
            (latest_is, v)
        };
    if cfg.mode == "ddl" {
        return;
    }

    // Concurrent query regimes: (a) steady read, (b) reload write-lock overlap, (c) DDL churn, (d) GC.
    let dur = Duration::from_millis(cfg.duration_ms);
    let hot_set = 10_000.min(cfg.tables);
    let _ = warmup_hot_set(&cfg, &cur_is, hot_set).await;
    let is_arc = Arc::new(cur_is.clone_and_update_ts(cur_ver as u64 * 100));

    // (a) Steady-state reads (1, 4, 8 readers)
    for &r in &cfg.readers {
        run_reader_workload(
            "concurrent_steady_read",
            &cfg,
            Arc::clone(&is_arc),
            r,
            hot_set,
            dur,
            None,
        );
    }

    // (b) Concurrent background full reload (4 readers) — pre-scan db_infos so the concurrent
    // window genuinely overlaps `reset_before_full_load` + `init_with_db_infos` write locks!
    {
        let (prescanned_dbs, _, _) = scan_db_infos_strict(&storage, unbounded_all).await;
        let bg_stop = Arc::new(AtomicBool::new(false));
        let bg_stop_c = Arc::clone(&bg_stop);
        let storage_c = Arc::clone(&storage);
        let data_c = Arc::clone(&data);
        let next_ver = cur_ver + 1;
        let bg = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let mut v = next_ver;
                while !bg_stop_c.load(Ordering::Relaxed) {
                    let _ = build_from_db_infos(
                        &storage_c,
                        &data_c,
                        prescanned_dbs.clone(),
                        v,
                        cache_bytes,
                    )
                    .await;
                    v += 1;
                }
                v
            })
        });
        run_reader_workload(
            "concurrent_reload",
            &cfg,
            Arc::clone(&is_arc),
            4,
            hot_set,
            dur,
            Some(bg_stop),
        );
        cur_ver = bg.join().unwrap();
    }

    // (c) Concurrent background ApplyDiff DDL churn (4 readers)
    {
        let bg_stop = Arc::new(AtomicBool::new(false));
        let bg_stop_c = Arc::clone(&bg_stop);
        let store_c = Arc::clone(&store);
        let storage_c = Arc::clone(&storage);
        let data_c = Arc::clone(&data);
        let cfg_c = cfg.clone();
        let mut bg_is = cur_is.clone_and_update_ts(cur_ver as u64 * 100);
        let mut v = cur_ver;
        let bg = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let req: Arc<dyn Requirement> = Arc::new(BenchReq(Arc::clone(&storage_c)));
                let mut op = 0usize;
                while !bg_stop_c.load(Ordering::Relaxed) {
                    v += 1;
                    let db_idx = op % cfg_c.dbs;
                    let db_id = (db_idx + 1) as i64;
                    let tid = table_id_for(
                        db_idx,
                        op % (cfg_c.tables / cfg_c.dbs),
                        cfg_c.tables / cfg_c.dbs,
                    );
                    let name = table_name_for(tid, cfg_c.mixed_case_pct);
                    let mut ti = build_table_info(db_id, tid, &name, cfg_c.cols, cfg_c.idxs, false);
                    ti.update_ts = v as u64;
                    store_c.put_overlay(db_id, tid, Some(ti.marshal_json().unwrap().into_bytes()));
                    let diff = SchemaDiff {
                        version: v,
                        type_: ActionModifyColumn,
                        schema_id: db_id,
                        table_id: tid,
                        ..Default::default()
                    };
                    let snap = storage_c.get_snapshot(tidb_kv::version::MaxVersion);
                    let m = meta::new_reader(snap).with_strict_meta_decode(true);
                    let mut b = new_builder(Some(Arc::clone(&req)), None, Arc::clone(&data_c))
                        .with_store(Arc::clone(&storage_c) as _);
                    b.init_with_old_info_schema(&bg_is).unwrap();
                    b.apply_diff(&m, &diff).await.expect("bg apply_diff");
                    bg_is = b.build(v as u64 * 100).await;
                    op += 1;
                }
                (bg_is, v)
            })
        });
        run_reader_workload(
            "concurrent_ddl",
            &cfg,
            Arc::clone(&is_arc),
            4,
            hot_set,
            dur,
            Some(bg_stop),
        );
        let (next_is, next_v) = bg.join().unwrap();
        cur_is = next_is;
        cur_ver = next_v;
    }

    // (d) Concurrent background GCOldVersion (4 readers)
    {
        let bg_stop = Arc::new(AtomicBool::new(false));
        let bg_stop_c = Arc::clone(&bg_stop);
        let data_c = Arc::clone(&data);
        let cutoff = cur_ver;
        let bg = std::thread::spawn(move || {
            let mut gc_calls = 0usize;
            let mut gc_removed = 0usize;
            let mut gc_lat_us = Vec::new();
            while !bg_stop_c.load(Ordering::Relaxed) {
                let t0 = Instant::now();
                let (removed, _) = data_c.gc_old_version(cutoff);
                gc_lat_us.push(t0.elapsed().as_secs_f64() * 1e6);
                gc_calls += 1;
                gc_removed += removed;
                std::thread::sleep(Duration::from_millis(20));
            }
            (gc_calls, gc_removed, gc_lat_us)
        });
        let latest_arc = Arc::new(cur_is.clone_and_update_ts(cur_ver as u64 * 100));
        run_reader_workload(
            "concurrent_gc",
            &cfg,
            latest_arc,
            4,
            hot_set,
            dur,
            Some(bg_stop),
        );
        let (gc_calls, gc_removed, mut gc_lat_us) = bg.join().unwrap();
        gc_lat_us.sort_by(|a, b| a.total_cmp(b));
        emit_json(&serde_json::json!({
            "engine": "rust",
            "phase": "gc_old_version_stats",
            "tables": cfg.tables,
            "cache_mb": cfg.cache_mb,
            "calls": gc_calls,
            "removed": gc_removed,
            "p50_us": pct_us(&gc_lat_us, 0.50),
            "p99_us": pct_us(&gc_lat_us, 0.99),
            "max_ms": gc_lat_us.last().copied().unwrap_or(0.0) / 1000.0,
        }));
    }

    store.clear_overlay();
}
