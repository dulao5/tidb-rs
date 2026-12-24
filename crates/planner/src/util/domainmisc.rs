//! go-file: pkg/planner/util/domainmisc/info.go
//!
//! Synchronous helper for checking index states in the domain's latest InfoSchema
//! (`domainmisc.GetLatestIndexInfo`), bridged via [`tidb_sessionctx::context::DomainAccessor`]
//! (`N0` interface inversion) with a SIEVE-miss sentinel error for bounded async warm-up retry
//! in `tidb-session`.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use tidb_base::errno;
use tidb_base::errors::{self, Error};
use tidb_base::gofmt::Arg;
use tidb_model::IndexInfo;
use tidb_sessionctx::context::{DomainAccessor, LatestTableLookup};

/// Internal RFC code identifying a synchronous SIEVE table-cache miss in [`get_latest_index_info`]
/// or MDL fallback.
const ERR_LATEST_TABLE_NOT_RESIDENT_RFC: &str = "internal:domainmisc:LatestTableNotResident";

/// Typed sentinel error prototype returned when a table exists in the domain's latest
/// InfoSchema v2 metadata but is not currently resident in the SIEVE table cache.
#[allow(non_upper_case_globals)]
static ErrLatestTableNotResident: LazyLock<Error> = LazyLock::new(|| {
    errors::normalize(
        "latest table not resident in infoschema cache: table_id=%d schema_version=%d",
        [
            errors::rfc_code_text(ERR_LATEST_TABLE_NOT_RESIDENT_RFC),
            errors::mysql_error_code(errno::ErrInfoSchemaChanged as isize),
        ],
    )
});

/// Constructs the SIEVE-miss sentinel error for `table_id` at `schema_version`.
// glue: typed SIEVE cache miss sentinel for synchronous GetLatestIndexInfo and MDL fallback
pub fn latest_table_not_resident_error(table_id: i64, schema_version: i64) -> Error {
    ErrLatestTableNotResident.gen_with_stack_by_args(vec![
        Arg::Int(table_id, "int64"),
        Arg::Int(schema_version, "int64"),
    ])
}

/// Extracts the missing `table_id` if `err` (or any cause in its `cause()` chain) is the typed
/// SIEVE-miss sentinel from [`get_latest_index_info`] or MDL fallback.
// glue: typed SIEVE cache miss sentinel detector for async session retry
pub fn is_latest_table_not_resident(mut err: &Error) -> Option<i64> {
    loop {
        if err.equal(&ErrLatestTableNotResident)
            && let Some(Arg::Int(table_id, _)) = err.args().first()
        {
            return Some(*table_id);
        }
        err = err.cause()?;
    }
}

/// Map of index ID to latest [`IndexInfo`] returned by [`get_latest_index_info`].
pub type LatestIndexes = HashMap<i64, Arc<IndexInfo>>;

/// GetLatestIndexInfo gets the index info of latest schema version from given table id;
/// it returns `(None, false)` if the schema version is not changed.
// go: GetLatestIndexInfo L2 (synchronous resident lookup via DomainAccessor; SIEVE miss returns sentinel error for async session warm-up)
pub fn get_latest_index_info(
    domain: Option<&dyn DomainAccessor>,
    id: i64,
    start_ver: i64,
) -> Result<(Option<LatestIndexes>, bool), Error> {
    let Some(dom) = domain else {
        return Err(tidb_base::errors::new("domain not found for ctx"));
    };
    let Some(ver) = dom.latest_schema_version() else {
        return Err(tidb_base::errors::new("domain not found for ctx"));
    };
    if ver == start_ver {
        return Ok((None, false));
    }
    let mut latest_indexes = HashMap::new();
    match dom.latest_table_by_id_resident(id) {
        LatestTableLookup::Found(latest_tbl_info) => {
            for index in latest_tbl_info.indices.iter().flatten() {
                latest_indexes.insert(index.id, Arc::clone(index));
            }
            Ok((Some(latest_indexes), true))
        }
        LatestTableLookup::NotFound => {
            if let Some(err) = dom.incompatible_table_error_by_id(id) {
                return Err(err);
            }
            Ok((Some(latest_indexes), true))
        }
        LatestTableLookup::NotResident {
            table_id,
            schema_version,
        } => Err(latest_table_not_resident_error(table_id, schema_version)),
        LatestTableLookup::Incompatible(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tidb_model::{IndexInfo, StateDeleteOnly, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    struct DummyGlobals;
    impl GlobalVarAccessor for DummyGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    struct MockDomain {
        ver: Option<i64>,
        lookup: LatestTableLookup,
    }

    impl DomainAccessor for MockDomain {
        fn latest_schema_version(&self) -> Option<i64> {
            self.ver
        }
        fn latest_table_by_id_resident(&self, _table_id: i64) -> LatestTableLookup {
            self.lookup.clone()
        }
        fn latest_table_by_name_resident(
            &self,
            _schema: &CIStr,
            _table: &CIStr,
        ) -> LatestTableByNameLookup {
            LatestTableByNameLookup::NotFound
        }
    }

    fn make_table(id: i64, indices: Vec<IndexInfo>) -> Arc<TableInfo> {
        Arc::new(TableInfo {
            id,
            name: CIStr::new("t"),
            state: StatePublic,
            indices: Some(indices.into_iter().map(Arc::new).collect()),
            ..Default::default()
        })
    }

    #[test]
    fn get_latest_index_info_same_version_returns_none_and_false() {
        let dom = MockDomain {
            ver: Some(7),
            lookup: LatestTableLookup::NotFound,
        };
        let (indexes, check) = get_latest_index_info(Some(&dom), 10, 7).unwrap();
        assert!(indexes.is_none());
        assert!(!check);
    }

    #[test]
    fn get_latest_index_info_public_non_public_and_dropped_indexes() {
        let latest_tbl = make_table(
            10,
            vec![
                IndexInfo {
                    id: 1,
                    name: CIStr::new("idx_pub"),
                    state: StatePublic,
                    ..Default::default()
                },
                IndexInfo {
                    id: 2,
                    name: CIStr::new("idx_dropping"),
                    state: StateDeleteOnly,
                    ..Default::default()
                },
            ],
        );
        let dom = MockDomain {
            ver: Some(8),
            lookup: LatestTableLookup::Found(latest_tbl),
        };
        let (indexes, check) = get_latest_index_info(Some(&dom), 10, 0).unwrap();
        assert!(check);
        let map = indexes.unwrap();
        assert_eq!(map.get(&1).unwrap().state, StatePublic);
        assert_eq!(map.get(&2).unwrap().state, StateDeleteOnly);
        assert!(!map.contains_key(&3));

        // get_possible_access_paths skips non-public and dropped indexes when check=true.
        let old_tbl = make_table(
            10,
            vec![
                IndexInfo {
                    id: 1,
                    name: CIStr::new("idx_pub"),
                    state: StatePublic,
                    ..Default::default()
                },
                IndexInfo {
                    id: 2,
                    name: CIStr::new("idx_dropping"),
                    state: StatePublic,
                    ..Default::default()
                },
                IndexInfo {
                    id: 3,
                    name: CIStr::new("idx_dropped"),
                    state: StatePublic,
                    ..Default::default()
                },
            ],
        );
        let mut vars = SessionVars::new(Box::new(DummyGlobals));
        vars.connection_id = 1;
        let paths = crate::core::planbuilder::get_possible_access_paths(
            &mut vars,
            None,
            &[],
            &old_tbl,
            &CIStr::new("test"),
            &old_tbl.name,
            true,
            false,
            Some(&dom),
        )
        .unwrap();
        let idx_ids: Vec<i64> = paths
            .iter()
            .filter_map(|p| p.index.as_ref().map(|i| i.id))
            .collect();
        assert_eq!(idx_ids, vec![1]);
    }

    /// Go `getPossibleAccessPaths` (planbuilder.go): under EXPLAIN, a hypothetical TiFlash
    /// replica of the session (`HypoTiFlashReplicas`, db -> tables, lower-case names) adds the
    /// TiFlash path of a real replica; another table, or a statement that is not EXPLAIN, does
    /// not get one.
    #[test]
    fn hypo_tiflash_replica_adds_a_tiflash_path_only_under_explain() {
        let tbl = make_table(10, vec![]);
        let tiflash_paths = |vars: &mut SessionVars, db: &str| {
            crate::core::planbuilder::get_possible_access_paths(
                vars,
                None,
                &[],
                &tbl,
                &CIStr::new(db),
                &tbl.name,
                false,
                false,
                None,
            )
            .unwrap()
            .iter()
            .filter(|p| p.store_type == tidb_base::kv::TiFlash)
            .count()
        };
        let mut vars = SessionVars::new(Box::new(DummyGlobals));
        vars.hypo_tiflash_replicas = Some(HashMap::from([(
            "test".to_owned(),
            std::collections::HashSet::from(["t".to_owned()]),
        )]));
        // Not EXPLAIN: the hypothetical replica is ignored.
        assert_eq!(tiflash_paths(&mut vars, "test"), 0);
        vars.stmt_ctx_mut().in_explain_stmt = true;
        assert_eq!(tiflash_paths(&mut vars, "Test"), 1);
        // Another database has no hypothetical replica of `t`.
        assert_eq!(tiflash_paths(&mut vars, "other"), 0);
        vars.hypo_tiflash_replicas = Some(HashMap::new());
        assert_eq!(tiflash_paths(&mut vars, "test"), 0);
    }

    #[test]
    fn get_latest_index_info_not_resident_returns_typed_sentinel_and_survives_wrapping() {
        let dom = MockDomain {
            ver: Some(9),
            lookup: LatestTableLookup::NotResident {
                table_id: 42,
                schema_version: 9,
            },
        };
        let err = get_latest_index_info(Some(&dom), 42, 0).unwrap_err();
        assert_eq!(is_latest_table_not_resident(&err), Some(42));
        // Must survive errors::trace, errors::annotate, and Error::wrap.
        assert_eq!(
            is_latest_table_not_resident(&errors::trace(err.clone())),
            Some(42)
        );
        assert_eq!(
            is_latest_table_not_resident(&errors::annotate(err.clone(), "outer ctx")),
            Some(42)
        );
        assert_eq!(
            is_latest_table_not_resident(&errors::new("outer wrapper").wrap(err)),
            Some(42)
        );
        // Plain text errors (even with the formatted message) must NOT match.
        assert_eq!(
            is_latest_table_not_resident(&errors::new(
                "latest table not resident in infoschema cache: table_id=42 schema_version=9"
            )),
            None
        );
        assert_eq!(
            is_latest_table_not_resident(&errors::new("other error")),
            None
        );
    }

    #[test]
    fn check_not_in_repair_returns_ok() {
        crate::core::preprocess::check_not_in_repair().unwrap();
    }
}
