//! Mixed-cluster check of block D06.2 (`scripts/meta-mixed.sh`): reads the meta data a real
//! Go TiDB v8.5.8 wrote to TiKV with `tidb-infoschema`'s `meta::Reader` via `tidb-store` and
//! prints it in a form the script compares with Go's SQL view.
//!
//!   meta_cli <pd> dbs         # "<db id>\t<db name>" per database (tab-separated output)
//!   meta_cli <pd> tables      # "<db name>\t<table id>\t<table name>" per table (ListTables)
//!   meta_cli <pd> nametoid    # "<db name>\t<table name>\t<table id>" (GetAllNameToID...)
//!   meta_cli <pd> jobs <n>    # "<job id>\t<schema>\t<table>\t<type>" of the last n history jobs
//!   meta_cli <pd> misc        # schema version (raw / non-empty diff), bootstrap version, MDL, ...

use tidb_infoschema::meta;
use tidb_kv::version::new_version;
use tidb_store::driver::TiKVDriver;

fn main() {
    let log_cfg = tidb_base::config::LogConfig {
        level: "error".to_owned(),
        ..Default::default()
    };
    let _ = tidb_log::init_logger(&log_cfg, "");
    let args: Vec<String> = std::env::args().collect();
    let pd = args[1].clone();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let store = rt
        .block_on(TiKVDriver::new().open(&format!("tikv://{pd}")))
        .unwrap();
    let snap = store.get_snapshot(new_version(u64::MAX));
    let m = meta::new_reader(snap);
    rt.block_on(async {
        let dbs = m.list_databases().await.unwrap();
        match args[2].as_str() {
            "dbs" => {
                for db in &dbs {
                    println!("{}\t{}", db.id, db.name.o);
                }
            }
            "tables" => {
                for db in &dbs {
                    for t in m.list_tables(db.id).await.unwrap() {
                        assert_eq!(t.dbid, db.id);
                        println!("{}\t{}\t{}", db.name.l, t.id, t.name.o);
                    }
                }
            }
            "nametoid" => {
                for db in &dbs {
                    let (names, _, err) = m
                        .get_all_name_to_id_and_the_must_loaded_table_info(db.id)
                        .await;
                    err.unwrap();
                    for (n, id) in names {
                        println!("{}\t{}\t{}", db.name.l, String::from_utf8_lossy(&n), id);
                    }
                }
            }
            "jobs" => {
                let n: usize = args[3].parse().unwrap();
                let mut it = m.get_last_history_ddl_jobs_iterator().await.unwrap();
                for j in it.get_last_jobs(n).await.unwrap() {
                    println!(
                        "{}\t{}\t{}\t{}",
                        j.id, j.schema_name, j.table_name, j.type_.0
                    );
                }
            }
            "misc" => {
                let (v, e) = m.get_schema_version().await;
                e.unwrap();
                println!("schema_version {v}");
                println!(
                    "schema_version_non_empty {}",
                    m.get_schema_version_with_non_empty_diff().await.unwrap()
                );
                let (b, e) = m.get_bootstrap_version().await;
                e.unwrap();
                println!("bootstrap_version {b}");
                let (en, null, e) = m.get_metadata_lock().await;
                e.unwrap();
                println!("mdl {en} {null}");
                println!("system_db_id {}", m.get_system_db_id().await.unwrap());
                let (ver, e) = m.check_ddl_table_version().await;
                e.unwrap();
                println!("ddl_table_version {ver}");
                let (n, e) = m.get_history_ddl_count().await;
                e.unwrap();
                println!("history_ddl_count {n}");
                println!(
                    "resource_groups {}",
                    m.list_resource_groups().await.unwrap().len()
                );
                println!("policies {}", m.list_policies().await.unwrap().len());
            }
            o => panic!("unknown command {o}"),
        }
    });
}
