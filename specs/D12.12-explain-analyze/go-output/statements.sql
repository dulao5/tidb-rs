-- Statement list for EXPLAIN ANALYZE comparison (spec section 4.4). Default database: tpch.
-- Tables: tpch SF1 (lineitem spans many regions -> many cop tasks; nation/region/orders/customer
-- one region each) and explain_analyze.sbtest1 (setup.sql: 100000 rows, record range split into
-- 8 regions, index k_1 into 4).
-- name: table_reader_one_task
select * from tpch.nation;
-- name: stream_agg_many_tasks
select /*+ STREAM_AGG() */ count(*) from tpch.lineitem;
-- name: hash_agg_many_tasks
select count(*) from tpch.lineitem;
-- name: selection_many_tasks
select count(*) from tpch.lineitem where l_quantity > 49;
-- name: hash_agg_group_by_many_tasks
select l_returnflag, l_linestatus, sum(l_quantity), count(*) from tpch.lineitem where l_shipdate < '1993-01-01' group by l_returnflag, l_linestatus;
-- name: top_n_many_tasks
select l_orderkey, l_linenumber, l_extendedprice from tpch.lineitem order by l_extendedprice desc, l_orderkey, l_linenumber limit 5;
-- name: limit_one_task
select * from tpch.orders limit 10;
-- name: point_get
select * from explain_analyze.sbtest1 where id = 5;
-- name: batch_point_get
select * from explain_analyze.sbtest1 where id in (1, 2, 3);
-- name: index_reader_one_task
select k from explain_analyze.sbtest1 where k between 100 and 200;
-- name: index_reader_many_tasks
select count(k) from explain_analyze.sbtest1 where k > 0;
-- name: index_lookup
select * from explain_analyze.sbtest1 where k between 1000 and 1100;
-- name: sort_table_range
select c from explain_analyze.sbtest1 where id between 1 and 100 order by c;
-- name: table_range_many_tasks
select sum(k) from explain_analyze.sbtest1 where id between 1 and 60000;
-- name: projection
select n_nationkey + 1, upper(n_name) from tpch.nation;
-- name: hash_join
select n_name, r_name from tpch.nation join tpch.region on n_regionkey = r_regionkey;
-- name: merge_join_with_sort
select /*+ MERGE_JOIN(nation, region) */ n_name, r_name from tpch.nation join tpch.region on n_regionkey = r_regionkey;
-- name: merge_join_ranges
select c_custkey, o_orderkey from tpch.customer join tpch.orders on c_custkey = o_orderkey where c_custkey < 100;
-- name: index_join
select /*+ INL_JOIN(l) */ o_orderkey, l_linenumber from tpch.orders o join tpch.lineitem l on o_orderkey = l_orderkey where o_orderdate = '1995-01-01';
-- name: index_hash_join
select /*+ INL_HASH_JOIN(l) */ o_orderkey, l_linenumber from tpch.orders o join tpch.lineitem l on o_orderkey = l_orderkey where o_orderdate = '1995-01-01';
