# Real TiDB v8.5.8 `TableInfo` Fixtures

These 23 JSON fixtures were dumped directly from an official local TiDB **v8.5.8** (`8b857efa2`) unistore instance (`/home/admin/.tiup/components/tidb/v8.5.8/tidb-server --store=unistore`) via the status HTTP `/schema/<db>/<table>` endpoint:

- **Core Layer 4 `mysql.*` system tables (all 11):** `mysql_global_variables.json`, `mysql_tidb.json`, `mysql_user.json`, `mysql_db.json`, `mysql_tables_priv.json`, `mysql_columns_priv.json`, `mysql_global_priv.json`, `mysql_role_edges.json`, `mysql_default_roles.json`, `mysql_global_grants.json`, `mysql_tidb_mdl_info.json`.
- **Full-feature user/schema tables (12):** `v858_test_s_full.json` (sequence), `v858_test_t_autorand.json` (auto_random + shard_row_id_bits), `v858_test_t_cache.json` (cached table), `v858_test_t_check.json` (column + table CHECK constraints), `v858_test_t_full.json` (rich column types, generated columns, TTL, partitioning, full indexes), `v858_test_t_global_idx.json` (partitioned table with `GLOBAL` unique index), `v858_test_t_global_tmp.json` (global temporary table), `v858_test_t_parent.json` (foreign key parent), `v858_test_t_part.json` (range partitioning), `v858_test_t_placement.json` (table-level + per-partition `policy_ref_info`), `v858_test_t_vector.json` (`VECTOR(3)` column), `v858_test_v_full.json` (view).

Notes on v8.5.8 unistore coverage:
- Unistore runs with `0` TiFlash stores, so DDL requiring TiFlash nodes (`SET TIFLASH REPLICA`, `VECTOR INDEX ... USING HNSW`) is rejected by TiDB v8.5.8; `VECTOR(3)` column metadata is still exercised via `v858_test_t_vector.json`.
- `TableInfo.stats_options` is serialized as `null` in stock v8.5.8 DDL (`ALTER TABLE ... STATS_OPTIONS` returns `Unsupported/unknown ALTER TABLE specification`); populated `stats_options` strict-JSON coverage is tested in unit tests.
