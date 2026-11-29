//! go-file: pkg/planner/util/domainmisc/info.go
//!
//! Synchronous helper for checking index states in the domain's latest InfoSchema
//! (`domainmisc.GetLatestIndexInfo`), bridged via [`tidb_sessionctx::context::DomainAccessor`]
//! (`N0` interface inversion) with a SIEVE-miss sentinel error for bounded async warm-up retry
//! in `tidb-session`.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_model::IndexInfo;
use tidb_sessionctx::context::{DomainAccessor, LatestTableLookup};

/// Sentinel prefix carried in the error returned when a table exists in the domain's latest
/// InfoSchema v2 metadata but is not currently resident in the SIEVE table cache.
const LATEST_TABLE_NOT_RESIDENT_PREFIX: &str = "latest table not resident in infoschema cache: ";

/// Constructs the SIEVE-miss sentinel error for `table_id` at `schema_version`.
// glue: SIEVE cache miss sentinel for synchronous GetLatestIndexInfo and MDL fallback
pub fn latest_table_not_resident_error(table_id: i64, schema_version: i64) -> Error {
    tidb_base::errors::new(format!(
        "{LATEST_TABLE_NOT_RESIDENT_PREFIX}table_id={table_id} schema_version={schema_version}"
    ))
}

/// Extracts the missing `table_id` if `err` is a SIEVE-miss sentinel from
/// [`get_latest_index_info`] or MDL fallback.
// glue: SIEVE cache miss sentinel parser for async session retry
pub fn is_latest_table_not_resident(err: &Error) -> Option<i64> {
    let msg = err.to_string();
    let rest = msg.strip_prefix(LATEST_TABLE_NOT_RESIDENT_PREFIX)?;
    let tid_part = rest.strip_prefix("table_id=")?;
    let tid_str = tid_part.split_whitespace().next()?;
    tid_str.parse::<i64>().ok()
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
        LatestTableLookup::NotFound => Ok((Some(latest_indexes), true)),
        LatestTableLookup::NotResident {
            table_id,
            schema_version,
        } => Err(latest_table_not_resident_error(table_id, schema_version)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::any::Any;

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
        fn get_tidb_table_value(&self, _name: &str) -> Result<String, Error> {
            Err(tidb_base::errors::new("empty result"))
        }
        fn as_any(&self) -> &dyn Any {
            self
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
            &[],
            &old_tbl,
            &CIStr::new("test"),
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

    #[test]
    fn get_latest_index_info_not_resident_returns_parseable_sentinel() {
        let dom = MockDomain {
            ver: Some(9),
            lookup: LatestTableLookup::NotResident {
                table_id: 42,
                schema_version: 9,
            },
        };
        let err = get_latest_index_info(Some(&dom), 42, 0).unwrap_err();
        assert_eq!(is_latest_table_not_resident(&err), Some(42));
        assert_eq!(
            is_latest_table_not_resident(&tidb_base::errors::new("other error")),
            None
        );
    }

    #[test]
    fn check_not_in_repair_returns_ok() {
        crate::core::preprocess::check_not_in_repair().unwrap();
    }
}
