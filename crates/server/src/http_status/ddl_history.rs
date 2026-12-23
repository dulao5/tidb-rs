//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! HTTP `GET /ddl/history` handler (`DDLHistoryJobHandler`, block `D03.2` S1b).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gostd::strconv::atoi;
use tidb_infoschema::meta;
use tidb_kv::kv::Storage;
use tidb_kv::txn_scope_var::GlobalTxnScope;
use tidb_model::Job;

use super::util::{
    HttpRequest, HttpResponse, form_get, parse_form_values, write_data_compact_json, write_error,
};

/// Go `ddl.DefNumGetDDLHistoryJobs` (`pkg/ddl/ddl_history.go:43`).
pub const DEF_NUM_GET_DDL_HISTORY_JOBS: usize = 2048;
/// Query parameter name for pagination anchor job ID (`pkg/server/handler/util.go:64`).
const JOB_ID_PARAM: &str = "start_job_id";
/// Query parameter name for page size (`pkg/server/handler/util.go:63`).
const LIMIT_PARAM: &str = "limit";

// glue: Go strconv.Atoi wrapper returning error string
fn atoi_go(s: &str) -> Result<i64, String> {
    let (v, res) = atoi(s.as_bytes());
    match res {
        Ok(()) => Ok(v),
        Err(err_bytes) => Err(String::from_utf8_lossy(&err_bytes).into_owned()),
    }
}

/// Go `tikvhandler.DDLHistoryJobHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:146-153, 1086-1136`).
#[derive(Clone)]
pub struct DDLHistoryJobHandler {
    store: Option<Arc<dyn Storage>>,
}

/// Go `tikvhandler.NewDDLHistoryJobHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:151-153`).
// go: NewDDLHistoryJobHandler L2 (takes Storage instead of Go TikvHandlerTool)
pub fn new_ddl_history_job_handler(store: Option<Arc<dyn Storage>>) -> DDLHistoryJobHandler {
    DDLHistoryJobHandler { store }
}

impl DDLHistoryJobHandler {
    /// Go `DDLHistoryJobHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:1086-1122`).
    // go: DDLHistoryJobHandler.ServeHTTP L1
    pub async fn serve_http(&self, req: &HttpRequest<'_>) -> HttpResponse {
        let form = parse_form_values(req.query, req.content_type, req.body);
        let mut job_id: i64 = 0;
        let mut limit_id: i64 = 0;

        let job_value = form_get(&form, JOB_ID_PARAM);
        if !job_value.is_empty() {
            job_id = match atoi_go(job_value) {
                Ok(v) => v,
                Err(err) => return write_error(&err),
            };
            if job_id < 1 {
                return write_error("ddl history start_job_id must be greater than 0");
            }
        }

        let limit_value = form_get(&form, LIMIT_PARAM);
        if !limit_value.is_empty() {
            limit_id = match atoi_go(limit_value) {
                Ok(v) => v,
                Err(err) => return write_error(&err),
            };
            if limit_id < 1 || limit_id > DEF_NUM_GET_DDL_HISTORY_JOBS as i64 {
                return write_error(&format!(
                    "ddl history limit must be greater than 0 and less than or equal to {DEF_NUM_GET_DDL_HISTORY_JOBS}"
                ));
            }
        }

        match self.get_history_ddl(job_id, limit_id as usize).await {
            Ok(jobs) => match marshal_jobs_compact(&jobs) {
                Ok(compact) => write_data_compact_json(&compact),
                Err(err) => write_error(&err.to_string()),
            },
            Err(err) => write_error(&err.to_string()),
        }
    }

    /// Go `DDLHistoryJobHandler.getHistoryDDL` (`pkg/server/handler/tikvhandler/tikv_handler.go:1124-1136`),
    /// implementing Go `ddl.ScanHistoryDDLJobs` (`pkg/ddl/ddl_history.go:154-184`) over a fresh
    /// read-only KV snapshot and `tidb_infoschema::meta::new_reader`.
    // go: DDLHistoryJobHandler.getHistoryDDL L2 (read-only snapshot + meta::new_reader instead of Go meta.NewMutator(txn))
    pub async fn get_history_ddl(&self, job_id: i64, mut limit: usize) -> Result<Vec<Job>, Error> {
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| errors::new("storage unavailable"))?;
        let ver = store.current_version(GlobalTxnScope).await?;
        let snap = store.get_snapshot(ver);
        let reader = meta::new_reader(snap);

        let mut iter = if job_id == 0 {
            if limit == 0 {
                limit = DEF_NUM_GET_DDL_HISTORY_JOBS;
            }
            reader.get_last_history_ddl_jobs_iterator().await?
        } else {
            if limit == 0 {
                return Err(errors::new(
                    "when 'start_job_id' is specified, it must work with a 'limit'",
                ));
            }
            reader.get_history_ddl_jobs_iterator(job_id).await?
        };

        iter.get_last_jobs(limit).await
    }
}

// glue: serializes DDL Job slice via Go-compatible marshal_json
fn marshal_jobs_compact(jobs: &[Job]) -> Result<String, Error> {
    let mut out = String::from("[");
    for (idx, job) in jobs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&job.marshal_json()?);
    }
    out.push(']');
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap};
    use tidb_kv::context::Context;
    use tidb_kv::key::Key;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator, KvFuture, OptionValue,
        Oracle, Retriever, Snapshot, Transaction, TxnOption, ValueEntry, new_value_entry,
    };
    use tidb_kv::version::Version;

    const DDL_JOB_HISTORY_KEY: &[u8] = b"DDLJobHistory";

    struct MapSnapshot(BTreeMap<Vec<u8>, Vec<u8>>);

    struct MapIter {
        entries: Vec<(Key, Vec<u8>)>,
        pos: usize,
    }

    static EMPTY_KEY: Key = Key(Vec::new());

    impl Iterator for MapIter {
        fn valid(&self) -> bool {
            self.pos < self.entries.len()
        }
        fn key(&self) -> &Key {
            self.entries
                .get(self.pos)
                .map(|(k, _)| k)
                .unwrap_or(&EMPTY_KEY)
        }
        fn value(&self) -> &[u8] {
            self.entries
                .get(self.pos)
                .map(|(_, v)| v.as_slice())
                .unwrap_or(&[])
        }
        fn next(&mut self) -> KvFuture<'_, ()> {
            self.pos += 1;
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {}
    }

    impl Getter for MapSnapshot {
        fn get<'a>(
            &'a self,
            _ctx: &'a Context,
            k: &'a Key,
            _options: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            let val = self.0.get(&k.0).cloned();
            Box::pin(async move {
                val.map(|v| new_value_entry(v, 0))
                    .ok_or_else(|| tidb_kv::error::ErrNotExist.clone())
            })
        }
    }

    impl BatchGetter for MapSnapshot {
        fn batch_get<'a>(
            &'a self,
            _ctx: &'a Context,
            keys: &'a [Key],
            _options: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            let mut out = HashMap::new();
            for k in keys {
                if let Some(v) = self.0.get(&k.0) {
                    out.insert(k.0.clone(), new_value_entry(v.clone(), 0));
                }
            }
            Box::pin(async move { Ok(out) })
        }
    }

    impl Retriever for MapSnapshot {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn Iterator + 'a>> {
            let entries = self
                .0
                .iter()
                .filter(|(ek, _)| {
                    ek.as_slice() >= k.0.as_slice()
                        && (upper_bound.0.is_empty() || ek.as_slice() < upper_bound.0.as_slice())
                })
                .map(|(ek, ev)| (Key(ek.clone()), ev.clone()))
                .collect();
            Box::pin(async move { Ok(Box::new(MapIter { entries, pos: 0 }) as Box<dyn Iterator>) })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            lower_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn Iterator + 'a>> {
            let entries = self
                .0
                .iter()
                .rev()
                .filter(|(ek, _)| {
                    (k.0.is_empty() || ek.as_slice() < k.0.as_slice())
                        && ek.as_slice() >= lower_bound.0.as_slice()
                })
                .map(|(ek, ev)| (Key(ek.clone()), ev.clone()))
                .collect();
            Box::pin(async move { Ok(Box::new(MapIter { entries, pos: 0 }) as Box<dyn Iterator>) })
        }
    }

    impl Snapshot for MapSnapshot {
        fn set_option(&self, _opt: isize, _val: OptionValue) {}
    }

    struct MockHistoryStorage(Arc<MapSnapshot>);

    impl Storage for MockHistoryStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(errors::new("read-only")) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            Arc::clone(&self.0) as Arc<dyn Snapshot>
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mock".to_owned()
        }
        fn current_version(&self, _: &str) -> KvFuture<'_, Version> {
            Box::pin(async { Ok(Version { ver: 1 }) })
        }
        fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
            None
        }
        fn name(&self) -> String {
            "mock".to_owned()
        }
        fn describe(&self) -> String {
            "mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    fn req<'a>(query: Option<&'a str>) -> HttpRequest<'a> {
        HttpRequest {
            method: "GET",
            path: "/ddl/history",
            query,
            content_type: None,
            body: b"",
        }
    }

    #[tokio::test]
    async fn ddl_history_handler_validates_bounds_and_paginates_descending() {
        let mut kv_map = BTreeMap::new();
        let tx_struct =
            tidb_infoschema::structure::new_structure(Arc::new(MapSnapshot(BTreeMap::new())), b"m");
        for id in [10i64, 20, 30] {
            let job = Job {
                id,
                schema_name: "test".to_owned(),
                table_name: format!("t{id}"),
                ..Default::default()
            };
            let key =
                tx_struct.encode_hash_data_key(DDL_JOB_HISTORY_KEY, &(id as u64).to_be_bytes());
            kv_map.insert(key, job.marshal_json().unwrap().into_bytes());
        }
        let store: Arc<dyn Storage> = Arc::new(MockHistoryStorage(Arc::new(MapSnapshot(kv_map))));
        let h = new_ddl_history_job_handler(Some(store));

        // 1. Default returns descending [30, 20, 10]
        let all = h.serve_http(&req(None)).await;
        assert_eq!(all.status, 200, "{}", all.body_str());
        let arr: serde_json::Value = serde_json::from_slice(&all.body).unwrap();
        let ids: Vec<i64> = arr
            .as_array()
            .unwrap()
            .iter()
            .map(|j| j["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, vec![30, 20, 10]);

        // 2. Paginate from start_job_id=20&limit=1 -> [20]
        let page = h.serve_http(&req(Some("start_job_id=20&limit=1"))).await;
        assert_eq!(page.status, 200, "{}", page.body_str());
        let page_arr: serde_json::Value = serde_json::from_slice(&page.body).unwrap();
        assert_eq!(page_arr.as_array().unwrap().len(), 1);
        assert_eq!(page_arr[0]["id"], 20);

        // 3. Boundary validation errors match Go wording verbatim.
        let r_zero_job = h.serve_http(&req(Some("start_job_id=0"))).await;
        assert_eq!(r_zero_job.status, 400);
        assert_eq!(
            r_zero_job.body_str(),
            "ddl history start_job_id must be greater than 0"
        );

        let r_bad_limit = h.serve_http(&req(Some("limit=2049"))).await;
        assert_eq!(r_bad_limit.status, 400);
        assert_eq!(
            r_bad_limit.body_str(),
            "ddl history limit must be greater than 0 and less than or equal to 2048"
        );

        let r_job_no_limit = h.serve_http(&req(Some("start_job_id=20"))).await;
        assert_eq!(r_job_no_limit.status, 400);
        assert_eq!(
            r_job_no_limit.body_str(),
            "when 'start_job_id' is specified, it must work with a 'limit'"
        );

        // 4. Malformed sibling query param does not drop valid `start_job_id`/`limit`.
        let page_bad_sibling = h
            .serve_http(&req(Some("start_job_id=20&limit=1&x=%zz")))
            .await;
        assert_eq!(
            page_bad_sibling.status,
            200,
            "{}",
            page_bad_sibling.body_str()
        );
        let page_bad_arr: serde_json::Value =
            serde_json::from_slice(&page_bad_sibling.body).unwrap();
        assert_eq!(page_bad_arr.as_array().unwrap().len(), 1);
        assert_eq!(page_bad_arr[0]["id"], 20);
    }
}
