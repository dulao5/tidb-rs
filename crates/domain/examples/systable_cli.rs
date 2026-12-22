//! The SET GLOBAL writer against a live cluster (D05.2 spec §6.6 mixed-cluster test,
//! `scripts/systable-mixed.sh`):
//!
//!     systable_cli <pd> set-global <name> <value>     # replaceGlobalVariablesTableValue + etcd notify
//!     systable_cli <pd> set-tidb <name> <value> <c>   # SetTiDBTableValue (mysql.tidb)
//!     systable_cli <pd> get <table> <name>            # getTableValue
//!     systable_cli <pd> loop <n> <name> <prefix>      # n writes of <prefix><i> (concurrency tests)
//!
//! NO_ETCD=1 skips the etcd notification.
#![expect(
    clippy::disallowed_methods,
    reason = "standalone CLI example driving synchronous SysTableStore traits on a plain thread"
)]

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_infoschema::meta;
use tidb_infoschema::structure::new_structure;
use tidb_kv::version::new_version;
use tidb_model::TableInfo;
use tidb_store::driver::{TiKVDriver, TikvStore};
use tidb_systable::autoid::IdAccessor;
use tidb_systable::memdb::{MemBuffer, Snapshot};
use tidb_systable::session_io::{
    CommitError, MYSQL_DB_ID, Notifier, SysTableStore, SysTableTxn, SysTables,
};
use tikv_client::TransactionClient;
use tokio::runtime::Handle;

const META_TXN_RETRIES: usize = 100;

fn err(e: impl std::fmt::Display) -> Error {
    tidb_base::errors::new(e.to_string())
}

fn is_write_conflict(e: &tikv_client::Error) -> bool {
    let s = e.to_string();
    s.contains("WriteConflict") || s.contains("write conflict")
}

struct TikvSysTables {
    store: Arc<TikvStore>,
    rt: Handle,
    ids: Mutex<HashMap<String, i64>>,
}

impl TikvSysTables {
    fn new(store: Arc<TikvStore>, rt: Handle) -> Self {
        Self {
            store,
            rt,
            ids: Mutex::new(HashMap::new()),
        }
    }

    fn client(&self) -> &Arc<TransactionClient> {
        self.store.client()
    }

    fn encode_meta_hash_key(&self, db_id: i64, field: &[u8]) -> Vec<u8> {
        let snap = self.store.get_snapshot(new_version(u64::MAX));
        let tx = new_structure(snap, b"m");
        tx.encode_hash_data_key(&meta::db_key_of(db_id), field)
    }

    fn table_meta_key(&self, name: &str) -> Result<Vec<u8>, Error> {
        if let Some(&id) = self.ids.lock().get(name) {
            return Ok(self.encode_meta_hash_key(MYSQL_DB_ID, &meta::table_key_of(id)));
        }
        let tables = self.rt.block_on(async {
            let ver = self
                .store
                .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
                .await?;
            let snap = self.store.get_snapshot(ver);
            meta::new_reader(snap).list_tables(MYSQL_DB_ID).await
        })?;
        let mut ids = self.ids.lock();
        for t in tables {
            ids.insert(t.name.l.clone(), t.id);
        }
        match ids.get(name).copied() {
            Some(id) => Ok(self.encode_meta_hash_key(MYSQL_DB_ID, &meta::table_key_of(id))),
            None => Err(err(format!("mysql.{name} not found in meta"))),
        }
    }
}

struct TikvTxn {
    store: Arc<TikvSysTables>,
    txn: Option<Mutex<tikv_client::Transaction>>,
    seen: HashMap<String, Vec<u8>>,
}

impl Drop for TikvTxn {
    fn drop(&mut self) {
        if let Some(txn) = self.txn.take() {
            let mut txn = txn.into_inner();
            let _ = self.store.rt.block_on(txn.rollback());
        }
    }
}

impl Snapshot for TikvTxn {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut t = self.txn.as_ref().expect("active txn").lock();
        self.store.rt.block_on(t.get(key.to_vec())).map_err(err)
    }
}

impl SysTableTxn for TikvTxn {
    fn table_info(&mut self, name: &str) -> Result<Arc<TableInfo>, Error> {
        let key = self.store.table_meta_key(name)?;
        let Some(raw) = self.get(&key)? else {
            return Err(err(format!("mysql.{name}: no TableInfo at the start ts")));
        };
        let mut t = TableInfo::default();
        t.unmarshal_json(&raw)?;
        self.seen.insert(name.to_owned(), raw);
        Ok(Arc::new(t))
    }

    fn commit(
        mut self: Box<Self>,
        mb: &MemBuffer,
        tables: &[Arc<TableInfo>],
    ) -> Result<(), CommitError> {
        let store = Arc::clone(&self.store);
        let mut txn = self.txn.take().expect("active txn").into_inner();
        let seen = std::mem::take(&mut self.seen);
        let rt = store.rt.clone();
        rt.block_on(async {
            let ver = store
                .store
                .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
                .await
                .map_err(CommitError::Fatal)?;
            let snap = store.store.get_snapshot(ver);
            let ctx = tidb_kv::Context::background();
            for t in tables {
                let key = store
                    .table_meta_key(&t.name.l)
                    .map_err(CommitError::Fatal)?;
                let now = match snap.get(&ctx, &tidb_kv::Key(key), &[]).await {
                    Ok(v) => Some(v.value),
                    Err(e) if tidb_kv::error::is_err_not_found(&e) => None,
                    Err(e) => return Err(CommitError::Fatal(e)),
                };
                if now.as_deref() != seen.get(&t.name.l).map(Vec::as_slice) {
                    let _ = txn.rollback().await;
                    return Err(CommitError::Retryable(err(format!(
                        "mysql.{} changed during SET GLOBAL",
                        t.name.l
                    ))));
                }
            }
            for (k, e) in mb.entries() {
                let r = if e.value.is_empty() {
                    txn.delete(k.clone()).await
                } else if e.flags.presume_not_exists {
                    txn.insert(k.clone(), e.value.clone()).await
                } else {
                    txn.put(k.clone(), e.value.clone()).await
                };
                r.map_err(|e| CommitError::Fatal(err(e)))?;
            }
            match txn.commit().await {
                Ok(_) => Ok(()),
                Err(e) if is_write_conflict(&e) => Err(CommitError::Retryable(err(e))),
                Err(e) => Err(CommitError::Fatal(err(e))),
            }
        })
    }
}

struct TikvSysTableStore(Arc<TikvSysTables>);

impl SysTableStore for TikvSysTableStore {
    fn begin(&self) -> Result<Box<dyn SysTableTxn>, Error> {
        let txn = self
            .0
            .rt
            .block_on(self.0.client().begin_optimistic())
            .map_err(err)?;
        Ok(Box::new(TikvTxn {
            store: Arc::clone(&self.0),
            txn: Some(Mutex::new(txn)),
            seen: HashMap::new(),
        }))
    }

    fn run_meta_txn(
        &self,
        db_id: i64,
        table_id: i64,
        f: &mut dyn FnMut(&mut dyn IdAccessor) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let key = self
            .0
            .encode_meta_hash_key(db_id, &meta::auto_table_id_key(table_id));
        let s = &self.0;
        let mut last = None;
        for _ in 0..META_TXN_RETRIES {
            let r: Result<Result<(), Error>, tikv_client::Error> = s.rt.block_on(async {
                let mut txn = s.client().begin_optimistic().await?;
                let old = txn.get(key.clone()).await?;
                let mut val = match &old {
                    Some(v) => match std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()) {
                        Some(n) => n,
                        None => return Ok(Err(err("bad row-ID counter"))),
                    },
                    None => 0,
                };
                struct Acc<'a>(&'a mut i64);
                impl IdAccessor for Acc<'_> {
                    fn get(&mut self) -> Result<i64, Error> {
                        Ok(*self.0)
                    }
                    fn inc(&mut self, step: i64) -> Result<i64, Error> {
                        *self.0 += step;
                        Ok(*self.0)
                    }
                }
                if let Err(e) = f(&mut Acc(&mut val)) {
                    let _ = txn.rollback().await;
                    return Ok(Err(e));
                }
                let new = val.to_string().into_bytes();
                if old.as_deref() != Some(new.as_slice()) {
                    txn.put(key.clone(), new).await?;
                }
                txn.commit().await?;
                Ok(Ok(()))
            });
            match r {
                Ok(inner) => return inner,
                Err(e) if is_write_conflict(&e) => last = Some(e),
                Err(e) => return Err(err(e)),
            }
        }
        Err(err(last.map(|e| e.to_string()).unwrap_or_default()))
    }
}

struct EtcdNotifier {
    etcd: Option<etcd_client::Client>,
    rt: Handle,
}

impl Notifier for EtcdNotifier {
    fn etcd_put(&self, key: &str) -> Option<Result<(), Error>> {
        let mut c = self.etcd.clone()?;
        Some(
            self.rt
                .block_on(c.put(key, "", None))
                .map(|_| ())
                .map_err(err),
        )
    }
    fn global_config_put(&self, name: &str, _value: &str) -> Result<(), Error> {
        Err(err(format!(
            "PD GlobalConfig is not supported by tidb-rs yet ({name})"
        )))
    }
    fn warn(&self, msg: &str, e: &Error) {
        tidb_base::log_warn!(msg, "error" => e);
    }
    fn error(&self, msg: &str, e: &Error) {
        tidb_base::log_error!(msg, "error" => e);
    }
}

fn main() {
    let log_cfg = tidb_base::config::LogConfig {
        level: "error".to_owned(),
        ..Default::default()
    };
    let _ = tidb_log::init_logger(&log_cfg, "");
    let args: Vec<String> = std::env::args().collect();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let pd = args[1].clone();
    let storage = rt
        .block_on(TiKVDriver::new().open(&format!("tikv://{pd}")))
        .unwrap();
    let tikv_store = storage
        .into_any_arc()
        .and_then(|a| a.downcast::<TikvStore>().ok())
        .expect("TiKVDriver must return TikvStore");
    let etcd = if std::env::var("NO_ETCD").is_ok() {
        None
    } else {
        rt.block_on(etcd_client::Client::connect([format!("http://{pd}")], None))
            .ok()
    };
    let store = Arc::new(TikvSysTables::new(tikv_store, rt.handle().clone()));
    let w = SysTables::new(Arc::new(TikvSysTableStore(Arc::clone(&store))));
    if args[2] == "raw" {
        use tidb_tablecodec::tablecodec as tc;
        let mut txn = TikvSysTableStore(store).begin().unwrap();
        let tbl = txn.table_info(&args[3]).unwrap();
        let idx = &tbl.indices.as_ref().unwrap()[0];
        let col = &tbl.columns.as_ref().unwrap()[0];
        let mut vals = vec![tidb_types::datum::new_collation_string_datum(
            args[4].as_bytes().to_vec(),
            col.field_type.get_collate().to_owned(),
        )];
        let loc = tidb_base::gostd::time::utc();
        let (k, _) = tc::gen_index_key(&loc, &tbl, idx, tbl.id, &mut vals, None, None).unwrap();
        let iv = txn.get(&k).unwrap().unwrap();
        let h = tc::decode_handle_in_index_value(&iv).unwrap().unwrap();
        let rv = txn
            .get(&tc::encode_row_key_with_handle(tbl.id, &h))
            .unwrap()
            .unwrap();
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let hb = h.int_value().to_be_bytes();
        let hh = hex(&[(hb[0] ^ 0x80)][..]) + &hex(&hb[1..]);
        println!("index  {}", hex(&iv).replace(&hh, "<handle>"));
        println!("record {}", hex(&rv));
        return;
    }
    let n = EtcdNotifier {
        etcd,
        rt: rt.handle().clone(),
    };
    let msg = |e: Error| String::from_utf8_lossy(&e.error()).into_owned();
    let r = match args[2].as_str() {
        "set-global" => w
            .replace_global_variables_table_value(&args[3], &args[4], false, &n, &mut || Ok(()))
            .map(|()| String::new()),
        "set-tidb" => w
            .set_tidb_table_value(&args[3], &args[4], &args[5])
            .map(|()| String::new()),
        "get" => w.get_table_value(&args[3], &args[4]),
        "loop" => {
            let count: usize = args[3].parse().unwrap();
            let mut res = Ok(String::new());
            for i in 0..count {
                if let Err(e) = w.replace_global_variables_table_value(
                    &args[4],
                    &format!("{}{i}", args[5]),
                    false,
                    &n,
                    &mut || Ok(()),
                ) {
                    res = Err(e);
                    break;
                }
            }
            res
        }
        c => panic!("unknown command {c}"),
    };
    match r {
        Ok(s) => println!("{s}"),
        Err(e) => {
            eprintln!("error: {}", msg(e));
            std::process::exit(1);
        }
    }
}
