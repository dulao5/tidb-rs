//! S5 Equivalence & List-Consistency Tests (`specs/D06.3-infoschema/part2-560-spec.md` §7.2, §7.3, §8.2):
//!
//! 1. `scan_db_tables_fast_with_strict_keys` produces the exact same `name2_id`,
//!    `must_load_tables`, and `incompatible` isolation set as `scan_db_tables_strict(..., false)`
//!    across normal tables, mixed-case tables, must-load tables, reordered/empty-container
//!    attributes (`"ttl_info":{}` / `"partition":{}` / `"fk_info":{}` / `"fk_info":[]`),
//!    `version > 5` tables, unknown zero-value fields, and nested unknown non-zero fields.
//! 2. Before/after first-access list consistency for `version <= 5` tables with unknown non-zero
//!    JSON fields (both present at startup and mutated in KV after full load before first access).
//! 3. Non-starving async `reset_before_full_load_async` + `add_name_only_batch_async` preserve
//!    old snapshot visibility while loading new versions across multiple 256-entry chunks.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use parking_lot::RwLock;
use tidb_base::Error;
use tidb_base::incompatible_metadata::is_incompatible_metadata;
use tidb_base::mysql;
use tidb_codec::{encode_bytes, encode_uint};
use tidb_infoschema::autoid::Requirement;
use tidb_infoschema::infoschema_v2::{Ctx, IncompatibleTableEntry};
use tidb_infoschema::meta::{self, is_table_info_must_load};
use tidb_infoschema::{new_builder, new_data};
use tidb_kv::Context;
use tidb_kv::error::ErrNotExist;
use tidb_kv::key::Key;
use tidb_kv::kv::{
    BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator, KvFuture,
    OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption, ValueEntry, new_value_entry,
};
use tidb_kv::version::Version;
use tidb_model::{
    ColumnInfo, DBInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo,
    TableInfoVersion5,
};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;

fn encode_meta_hash_key(key: &[u8], field: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(key.len() + field.len() + 24);
    buf.push(b'm');
    encode_bytes(&mut buf, key);
    encode_uint(&mut buf, u64::from(b'h'));
    encode_bytes(&mut buf, field);
    buf
}

#[derive(Default)]
struct MemKv {
    entries: RwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl MemKv {
    fn put_hash(&self, key: &[u8], field: &[u8], val: Vec<u8>) {
        self.entries
            .write()
            .insert(encode_meta_hash_key(key, field), val);
    }
}

struct MemSnap(Arc<MemKv>);

impl Getter for MemSnap {
    fn get<'a>(
        &'a self,
        _: &'a Context,
        k: &'a Key,
        _: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        let res = self
            .0
            .entries
            .read()
            .get(&k.0)
            .cloned()
            .map(|v| new_value_entry(v, 0))
            .ok_or_else(|| ErrNotExist.clone());
        Box::pin(async move { res })
    }
}

struct MemKeyIter {
    items: Vec<(Key, Vec<u8>)>,
    pos: usize,
}

impl KvIterator for MemKeyIter {
    fn valid(&self) -> bool {
        self.pos < self.items.len()
    }
    fn key(&self) -> &Key {
        &self.items[self.pos].0
    }
    fn value(&self) -> &[u8] {
        &self.items[self.pos].1
    }
    fn next(&mut self) -> KvFuture<'_, ()> {
        self.pos += 1;
        Box::pin(async { Ok(()) })
    }
    fn close(&mut self) {
        self.pos = self.items.len();
    }
}

impl Retriever for MemSnap {
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        let items: Vec<(Key, Vec<u8>)> = self
            .0
            .entries
            .read()
            .range(k.0.clone()..)
            .take_while(|(key, _)| upper.0.is_empty() || key.as_slice() < upper.0.as_slice())
            .map(|(k, v)| (Key(k.clone()), v.clone()))
            .collect();
        Box::pin(
            async move { Ok(Box::new(MemKeyIter { items, pos: 0 }) as Box<dyn KvIterator + 'a>) },
        )
    }
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        _: &'f Key,
        _: &'f Key,
    ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
        Box::pin(async move {
            Ok(Box::new(MemKeyIter {
                items: Vec::new(),
                pos: 0,
            }) as Box<dyn KvIterator + 'a>)
        })
    }
}

impl BatchGetter for MemSnap {
    fn batch_get<'a>(
        &'a self,
        _: &'a Context,
        keys: &'a [Key],
        _: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        let mut out = HashMap::new();
        let map = self.0.entries.read();
        for k in keys {
            if let Some(v) = map.get(&k.0) {
                out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
            }
        }
        Box::pin(async move { Ok(out) })
    }
}

impl Snapshot for MemSnap {
    fn set_option(&self, _: isize, _: OptionValue) {}
}

struct MemStorage(Arc<MemKv>);

impl Storage for MemStorage {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async { Err(tidb_base::errors::new("unsupported")) })
    }
    fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
        Arc::new(MemSnap(Arc::clone(&self.0)))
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
        "s5-mem-storage".to_owned()
    }
    fn describe(&self) -> String {
        "s5-mem-storage".to_owned()
    }
    fn get_min_safe_ts(&self, _: &str) -> u64 {
        0
    }
}

struct MemReq(Arc<dyn Storage>);

impl Requirement for MemReq {
    fn store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.0)
    }
}

fn make_table(id: i64, name: &str) -> TableInfo {
    let mut ft = FieldType::new(mysql::TypeLonglong);
    ft.set_flen(20);
    ft.set_charset("binary");
    ft.set_collate("binary");
    TableInfo {
        id,
        name: CIStr::new(name),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        columns: Some(vec![Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: ft,
            state: StatePublic,
            ..Default::default()
        })]),
        state: StatePublic,
        pk_is_handle: true,
        max_column_id: 1,
        version: TableInfoVersion5,
        ..Default::default()
    }
}

fn inject_after(base: &str, anchor: &str, kv: &str) -> Vec<u8> {
    let pos = base.find(anchor).expect("anchor present") + anchor.len();
    format!("{}{kv},{}", &base[..pos], &base[pos..]).into_bytes()
}

#[tokio::test]
async fn fast_scan_matches_strict_scan_across_normal_must_load_empty_containers_and_incompatible() {
    let kv = Arc::new(MemKv::default());
    let db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    kv.put_hash(b"DBs", b"DB:1", db.marshal_json().unwrap().into_bytes());

    // 1. Normal lowercase & mixed-case cold tables (Stage-1 accepted).
    let t_norm = make_table(101, "normal_tbl");
    let t_mixed = make_table(102, "MixedTbl");
    kv.put_hash(
        b"DB:1",
        b"Table:101",
        t_norm.marshal_json().unwrap().into_bytes(),
    );
    kv.put_hash(
        b"DB:1",
        b"Table:102",
        t_mixed.marshal_json().unwrap().into_bytes(),
    );

    // 2. Normal table with `"fk_info":[]` (not must-load per `checkForeignKeyAttributesZero`),
    //    plus non-canonical top-level `name` spacing/missing-comma cases (must fall back to Stage 2
    //    so `nameLRegex` matches `scan_db_tables_strict` byte-for-byte).
    let t_fk_empty = make_table(103, "fk_empty_arr")
        .marshal_json()
        .unwrap()
        .replace("\"fk_info\":null", "\"fk_info\":[]");
    assert!(!is_table_info_must_load(t_fk_empty.as_bytes()));
    kv.put_hash(b"DB:1", b"Table:103", t_fk_empty.into_bytes());

    let t_ws_comma = make_table(105, "ws_comma_tbl")
        .marshal_json()
        .unwrap()
        .replace(
            "\"name\":{\"O\":\"ws_comma_tbl\",\"L\":\"ws_comma_tbl\"}",
            "\"name\":{\"O\":\"ws_comma_tbl\" ,\"L\":\"ws_comma_tbl\"}",
        );
    kv.put_hash(b"DB:1", b"Table:105", t_ws_comma.into_bytes());

    let t_no_l = make_table(106, "no_l_tbl").marshal_json().unwrap().replace(
        "\"name\":{\"O\":\"no_l_tbl\",\"L\":\"no_l_tbl\"}",
        "\"name\":{\"O\":\"no_l_tbl\"}",
    );
    kv.put_hash(b"DB:1", b"Table:106", t_no_l.into_bytes());

    // 3. Must-load partitioned table.
    let mut t_part = make_table(104, "part_tbl");
    t_part.partition = Some(Box::new(PartitionInfo {
        enable: true,
        definitions: Some(vec![PartitionDefinition {
            id: 1004,
            name: CIStr::new("p0"),
            less_than: Some(vec!["10".to_owned()]),
            ..Default::default()
        }]),
        ..Default::default()
    }));
    let part_json = t_part.marshal_json().unwrap();
    assert!(is_table_info_must_load(part_json.as_bytes()));
    kv.put_hash(b"DB:1", b"Table:104", part_json.into_bytes());

    // 4. Empty `{}` container attributes (`ttl_info`, `partition`, `Lock`, `tiflash_replica`,
    //    `policy_ref_info`, `affinity`, `fk_info`) -> `must_load == true`, Stage-2 fallback.
    for (offset, (attr, repl)) in [
        ("\"ttl_info\":null", "\"ttl_info\":{}"),
        ("\"partition\":null", "\"partition\":{}"),
        ("\"Lock\":null", "\"Lock\":{}"),
        ("\"tiflash_replica\":null", "\"tiflash_replica\":{}"),
        ("\"policy_ref_info\":null", "\"policy_ref_info\":{}"),
        ("\"ttl_info\":null,", "\"ttl_info\":null,\"affinity\":{},"),
        ("\"fk_info\":null", "\"fk_info\":{}"),
    ]
    .into_iter()
    .enumerate()
    {
        let tid = 110 + offset as i64;
        let base = make_table(tid, &format!("empty_attr_{offset}"))
            .marshal_json()
            .unwrap();
        let mutated = base.replace(attr, repl);
        assert_ne!(mutated, base, "anchor {attr} must exist in base JSON");
        assert!(
            is_table_info_must_load(mutated.as_bytes()),
            "{repl} must trigger must_load"
        );
        kv.put_hash(
            b"DB:1",
            format!("Table:{tid}").as_bytes(),
            mutated.into_bytes(),
        );
    }

    // 5. `version > 5` incompatible table.
    let mut t_v6 = make_table(201, "v6_tbl");
    t_v6.version = TableInfoVersion5 + 1;
    kv.put_hash(
        b"DB:1",
        b"Table:201",
        t_v6.marshal_json().unwrap().into_bytes(),
    );

    // 6. `version <= 5` with unknown ZERO-value field (allowed with warning, present in `name2_id`).
    let t_unk_zero = inject_after(
        &make_table(202, "unk_zero_tbl").marshal_json().unwrap(),
        "{",
        "\"future_zero_flag\":false",
    );
    kv.put_hash(b"DB:1", b"Table:202", t_unk_zero);

    // 7. `version <= 5` with unknown NON-ZERO fields at top-level, cols[], FieldType, and CIStr.
    let t_unk_top = inject_after(
        &make_table(203, "unk_top_tbl").marshal_json().unwrap(),
        "{",
        "\"future_top\":42",
    );
    let t_unk_col = inject_after(
        &make_table(204, "unk_col_tbl").marshal_json().unwrap(),
        "\"cols\":[{",
        "\"future_col\":\"v\"",
    );
    let t_unk_ft = inject_after(
        &make_table(205, "unk_ft_tbl").marshal_json().unwrap(),
        "\"type\":{",
        "\"FutureFT\":1",
    );
    let t_unk_cistr = inject_after(
        &make_table(206, "unk_cistr_tbl").marshal_json().unwrap(),
        "\"name\":{",
        "\"FutureCI\":\"x\"",
    );
    kv.put_hash(b"DB:1", b"Table:203", t_unk_top);
    kv.put_hash(b"DB:1", b"Table:204", t_unk_col);
    kv.put_hash(b"DB:1", b"Table:205", t_unk_ft);
    kv.put_hash(b"DB:1", b"Table:206", t_unk_cistr);

    let store: Arc<dyn Storage> = Arc::new(MemStorage(Arc::clone(&kv)));
    let m = meta::new_reader(store.get_snapshot(tidb_kv::version::MaxVersion))
        .with_strict_meta_decode(true);

    let strict = m.scan_db_tables_strict(1, "test", false).await.unwrap();
    let fast = m
        .scan_db_tables_fast_with_strict_keys(1, "test")
        .await
        .unwrap();

    assert_eq!(fast.name2_id, strict.name2_id);
    assert_eq!(fast.must_load_tables.len(), strict.must_load_tables.len());
    for (a, b) in fast.must_load_tables.iter().zip(&strict.must_load_tables) {
        assert_eq!(a.id, b.id);
        assert_eq!(a.name, b.name);
        assert_eq!(a.marshal_json().unwrap(), b.marshal_json().unwrap());
    }
    let incompat_sig = |s: &meta::StrictDbTablesScan| -> Vec<(i64, String, String)> {
        s.incompatible
            .iter()
            .map(|e| (e.table_id, e.table_name.o.clone(), e.error.to_string()))
            .collect()
    };
    assert_eq!(incompat_sig(&fast), incompat_sig(&strict));
    // Verify the 6 bad tables (116 fk_info:{}, 201, 203..=206) are isolated and absent from
    // name2_id, while 202 (unknown zero value) is present.
    assert_eq!(fast.incompatible.len(), 6);
    assert!(fast.name2_id.contains_key(b"unk_zero_tbl".as_slice()));
    for bad in [
        "v6_tbl",
        "unk_top_tbl",
        "unk_col_tbl",
        "unk_ft_tbl",
        "unk_cistr_tbl",
    ] {
        assert!(!fast.name2_id.contains_key(bad.as_bytes()));
    }
}

#[tokio::test]
async fn s5_mode_b_list_consistency_before_and_after_first_access() {
    let kv = Arc::new(MemKv::default());
    let db = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    kv.put_hash(b"DBs", b"DB:1", db.marshal_json().unwrap().into_bytes());

    // Table 301: clean cold table.
    kv.put_hash(
        b"DB:1",
        b"Table:301",
        make_table(301, "clean_tbl")
            .marshal_json()
            .unwrap()
            .into_bytes(),
    );
    // Table 302: already incompatible at startup (version <= 5 + nested unknown non-zero field).
    kv.put_hash(
        b"DB:1",
        b"Table:302",
        inject_after(
            &make_table(302, "bad_at_start").marshal_json().unwrap(),
            "\"cols\":[{",
            "\"future_col_flag\":true",
        ),
    );
    // Table 303: clean at startup, then overwritten in KV after full load before first access.
    kv.put_hash(
        b"DB:1",
        b"Table:303",
        make_table(303, "turns_bad_later")
            .marshal_json()
            .unwrap()
            .into_bytes(),
    );

    let store: Arc<dyn Storage> = Arc::new(MemStorage(Arc::clone(&kv)));
    let m = meta::new_reader(store.get_snapshot(tidb_kv::version::MaxVersion))
        .with_strict_meta_decode(true);
    let scan = m
        .scan_db_tables_fast_with_strict_keys(1, "test")
        .await
        .unwrap();

    let mut db_loaded = db.clone();
    db_loaded.table_name2_id = Some(
        scan.name2_id
            .into_iter()
            .map(|(k, v)| (String::from_utf8(k).unwrap(), v))
            .collect(),
    );
    db_loaded.deprecated.tables = Some(scan.must_load_tables.into_iter().map(Arc::new).collect());

    let data = new_data();
    let req: Arc<dyn Requirement> = Arc::new(MemReq(Arc::clone(&store)));
    let mut b = new_builder(Some(req), None, Arc::clone(&data)).with_store(Arc::clone(&store));
    b.init_with_db_infos(vec![db_loaded], Vec::new(), Vec::new(), 10)
        .await
        .unwrap();
    let is = b.build(1000).await;
    data.replace_incompatible_tables(
        scan.incompatible
            .into_iter()
            .map(|e| IncompatibleTableEntry {
                table_id: e.table_id,
                db_name: "test".to_owned(),
                table_name: e.table_name.o,
                version: e.table_info.version,
                error: e.error.to_string(),
            })
            .collect(),
    );

    let list_simple = || -> Vec<String> {
        let mut v: Vec<String> = is
            .schema_simple_table_infos(&CIStr::new("test"))
            .unwrap()
            .into_iter()
            .map(|t| t.name.o)
            .collect();
        v.sort();
        v
    };
    let list_iter = || -> Vec<String> {
        let mut v = Vec::new();
        is.iterate_all_table_items(|item| {
            if item.db_name.l == "test" {
                v.push(item.table_name.o);
            }
            true
        });
        v.sort();
        v
    };

    // Before first access: `bad_at_start` (302) is ALREADY excluded from both listing fast paths;
    // `clean_tbl` (301) and `turns_bad_later` (303) are visible.
    assert_eq!(list_simple(), vec!["clean_tbl", "turns_bad_later"]);
    assert_eq!(list_iter(), vec!["clean_tbl", "turns_bad_later"]);
    // Direct access to 302 returns 1105 (never 1146).
    assert!(is_incompatible_metadata(
        &is.table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("bad_at_start")
        )
        .await
        .err()
        .expect("expected 1105")
    ));
    assert!(is_incompatible_metadata(
        &is.table_by_id_checked(Ctx::background(), 302)
            .await
            .err()
            .expect("expected 1105")
    ));

    // Now simulate a newer TiDB node overwriting table 303 in KV with an unknown non-zero field
    // before first lazy load.
    kv.put_hash(
        b"DB:1",
        b"Table:303",
        inject_after(
            &make_table(303, "turns_bad_later").marshal_json().unwrap(),
            "{",
            "\"future_runtime_feat\":99",
        ),
    );
    // First direct access triggers lazy strict decode -> returns 1105 and records incompatibility.
    assert!(is_incompatible_metadata(
        &is.table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("turns_bad_later")
        )
        .await
        .err()
        .expect("expected 1105")
    ));
    // Immediately after first access: 303 is hidden from both listing fast paths, while direct
    // lookups continue returning 1105 (not 1146).
    assert_eq!(list_simple(), vec!["clean_tbl"]);
    assert_eq!(list_iter(), vec!["clean_tbl"]);
    assert!(is_incompatible_metadata(
        &is.table_by_id_checked(Ctx::background(), 303)
            .await
            .err()
            .expect("expected 1105")
    ));
    // Clean table 301 still loads cleanly.
    assert_eq!(
        is.table_by_name(
            Ctx::background(),
            &CIStr::new("test"),
            &CIStr::new("clean_tbl")
        )
        .await
        .unwrap()
        .meta()
        .id,
        301
    );
}

#[tokio::test]
async fn s5_async_batched_reload_preserves_older_snapshot_across_chunks() {
    let data = new_data();
    let mut name2_id = BTreeMap::new();
    for i in 0..600i64 {
        name2_id.insert(format!("tbl_{i:04}"), 5000 + i);
    }
    let db_v1 = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        table_name2_id: Some(name2_id.clone()),
        ..Default::default()
    };
    let mut b1 = new_builder(None, None, Arc::clone(&data));
    b1.init_with_db_infos(vec![db_v1], Vec::new(), Vec::new(), 1)
        .await
        .unwrap();
    let is_v1 = b1.build(100).await;
    assert_eq!(
        is_v1
            .schema_simple_table_infos(&CIStr::new("test"))
            .unwrap()
            .len(),
        600
    );

    // Reload v2 with only the first 300 tables; v1 must still see all 600, v2 sees 300.
    let mut name2_id_v2 = BTreeMap::new();
    for i in 0..300i64 {
        name2_id_v2.insert(format!("tbl_{i:04}"), 5000 + i);
    }
    let db_v2 = DBInfo {
        id: 1,
        name: CIStr::new("test"),
        state: StatePublic,
        table_name2_id: Some(name2_id_v2),
        ..Default::default()
    };
    let mut b2 = new_builder(None, None, Arc::clone(&data));
    b2.init_with_db_infos(vec![db_v2], Vec::new(), Vec::new(), 2)
        .await
        .unwrap();
    let is_v2 = b2.build(200).await;

    assert_eq!(
        is_v1
            .schema_simple_table_infos(&CIStr::new("test"))
            .unwrap()
            .len(),
        600
    );
    assert_eq!(
        is_v2
            .schema_simple_table_infos(&CIStr::new("test"))
            .unwrap()
            .len(),
        300
    );
    assert!(is_v1.table_item_by_id(5599).is_some());
    assert!(is_v2.table_item_by_id(5599).is_none());
}
