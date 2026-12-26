# Index joins (IndexLookUpJoin, IndexNestedLoopHashJoin) from one outer row to several batches of
# them: small ones run in the caller's task, larger ones on the pool. Own database (setup section,
# writes on A only), like sample.sql. No ANALYZE, see rollup.sql.
-- ab:setup
DROP DATABASE IF EXISTS ab_index_join;
CREATE DATABASE ab_index_join;
USE ab_index_join;
CREATE TABLE o (id INT PRIMARY KEY, k INT, v INT NOT NULL, KEY kk (k));
CREATE TABLE i (id INT PRIMARY KEY, k INT, w INT NOT NULL, s VARCHAR(20), KEY kk (k), KEY kw (k, w));
# Ten thousand rows from four digits, see rollup.sql.
INSERT INTO o WITH RECURSIVE d(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM d WHERE n < 9),
    s(n) AS (SELECT a.n*1000 + b.n*100 + c.n*10 + e.n + 1 FROM d a, d b, d c, d e)
    SELECT n, IF(n % 11 = 0, NULL, n % 3000), n % 97 FROM s;
INSERT INTO i WITH RECURSIVE d(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM d WHERE n < 9),
    s(n) AS (SELECT a.n*1000 + b.n*100 + c.n*10 + e.n + 1 FROM d a, d b, d c, d e)
    SELECT n, IF(n % 13 = 0, NULL, n % 4000), n % 89, CONCAT('s', n % 71) FROM s;
-- ab:test
select /*+ inl_join(i) */ o.id, i.id, i.s from o join i on o.k = i.k where o.id = 5;
select /*+ inl_hash_join(i) */ o.id, i.id, i.s from o join i on o.k = i.k where o.id = 5;
select /*+ inl_join(i) */ o.id, i.id, i.s from o join i on o.k = i.k where o.id between 10 and 19;
select /*+ inl_hash_join(i) */ o.id, i.id, i.s from o join i on o.k = i.k where o.id between 10 and 19;
select /*+ inl_join(i) */ o.id, i.id from o join i on o.v = i.id where o.id between 100 and 200 order by o.id, i.id;
select /*+ inl_hash_join(i) */ o.id, i.id from o join i on o.v = i.id where o.id between 100 and 200 order by o.id, i.id;
select /*+ inl_join(i) */ o.id, i.id from o left join i on o.k = i.k and i.w > 40 where o.id between 10 and 60;
select /*+ inl_hash_join(i) */ o.id, i.id from o left join i on o.k = i.k and i.w > 40 where o.id between 10 and 60;
select /*+ inl_join(i) */ o.id, i.w from o left join i on o.k = i.k and i.w > o.v where o.id < 300;
select /*+ inl_hash_join(i) */ o.id, i.w from o left join i on o.k = i.k and i.w > o.v where o.id < 300;
select /*+ inl_join(i@sel_2) */ o.id from o where o.id < 100 and exists (select 1 from i where i.k = o.k and i.w > o.v);
select /*+ inl_hash_join(i@sel_2) */ o.id from o where o.id < 100 and not exists (select 1 from i where i.k = o.k and i.w > o.v);
select /*+ inl_join(i) */ o.id, i.id from o join i on o.k = i.k where o.id < 0;
select /*+ inl_hash_join(i) */ o.id, i.id from o join i on o.k = i.k where o.id < 0;
# Several batches of outer rows, and more than one result chunk.
select /*+ inl_join(i) */ o.id, i.id, i.s from o join i on o.k = i.k;
select /*+ inl_hash_join(i) */ o.id, i.id, i.s from o join i on o.k = i.k;
select /*+ inl_join(i) */ o.id, i.id from o left join i on o.k = i.k order by o.id, i.id;
select /*+ inl_hash_join(i) */ o.id, i.id from o left join i on o.k = i.k order by o.id, i.id;
select /*+ inl_join(i) */ count(*), sum(o.v), sum(i.w), max(i.s) from o join i on o.k = i.k;
select /*+ inl_hash_join(i) */ count(*), sum(o.v), sum(i.w), max(i.s) from o join i on o.k = i.k;
select /*+ inl_join(i) */ o.k, count(*), sum(i.w) from o join i on o.k = i.k where o.id < 3000 group by o.k;
# Ends before the workers are done.
select /*+ inl_join(i) */ o.id, i.id from o join i on o.k = i.k order by o.id, i.id limit 3;
select /*+ inl_hash_join(i) */ o.id, i.id from o join i on o.k = i.k order by o.id, i.id limit 3;
select /*+ inl_join(i) */ o.id, i.id from o join i on o.k = i.k limit 2000;
select /*+ inl_hash_join(i) */ o.id, i.id from o join i on o.k = i.k limit 2000;
# One join over another, and a join that is opened again for each row of an Apply.
select /*+ inl_join(i, p) */ o.id, i.id, p.id from o join i on o.k = i.k join i p on p.id = i.w where o.id between 1 and 40;
select /*+ inl_hash_join(i, p) */ o.id, i.id, p.id from o join i on o.k = i.k join i p on p.id = i.w where o.id between 1 and 40;
select x.id, (select /*+ no_decorrelate() inl_join(i) */ sum(i.w) from o join i on o.k = i.k where o.id between x.id and x.id + 3) from o x where x.id < 30;
select x.id, (select /*+ no_decorrelate() inl_hash_join(i) */ sum(i.w) from o join i on o.k = i.k where o.id between x.id and x.id + 3) from o x where x.id < 30;
# A join of one row that fails, and a large one that does.
select /*+ inl_join(i) */ o.id, exp(i.w * 100 + 710) from o join i on o.k = i.k where o.id = 5;
select /*+ inl_hash_join(i) */ o.id, exp(i.w * 100 + 710) from o join i on o.k = i.k;
