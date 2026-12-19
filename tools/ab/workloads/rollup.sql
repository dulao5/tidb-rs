# GROUP BY ... WITH ROLLUP and GROUPING() (the Expand operator): rows, column metadata, errors
# against Go TiDB (the file workload skips EXPLAIN). Own database (setup section, writes on A only), like sample.sql.
-- ab:setup
DROP DATABASE IF EXISTS ab_rollup;
CREATE DATABASE ab_rollup;
USE ab_rollup;
CREATE TABLE t (a INT, b INT, c VARCHAR(10), d INT NOT NULL, PRIMARY KEY (d), KEY ia (a));
INSERT INTO t VALUES (1,10,'x',1),(1,20,'y',2),(2,30,'x',3),(2,NULL,'z',4),(NULL,50,'x',5),(3,60,NULL,6),(3,60,'y',7);
CREATE TABLE t2 (a INT, b INT);
INSERT INTO t2 VALUES (1,1),(2,2),(5,5);
CREATE TABLE big (id INT PRIMARY KEY, g1 INT, g2 VARCHAR(8), v DECIMAL(10,2), u BIGINT UNSIGNED NOT NULL);
# 5000 rows from four digits: a 5000-deep recursive CTE exceeds cte_max_recursion_depth (1000).
INSERT INTO big WITH RECURSIVE d(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM d WHERE n < 9),
    s(n) AS (SELECT a.n*1000 + b.n*100 + c.n*10 + e.n + 1 FROM d a, d b, d c, d e)
    SELECT n, n % 7, CONCAT('k', n % 5), n * 1.25, n FROM s WHERE n <= 5000;
# No ANALYZE: the setup runs on Go only, and the strict tidb-rs compared right after it has not
# loaded those stats yet (stats lease, fresh table ids), so Go would plan with real stats and
# tidb-rs with pseudo ones: every slow log Plan / Binary_plan and three plan digests differed
# (nightly 50391950141). Without it both plan with pseudo stats, like sample.sql.
-- ab:test
select a, sum(b) from t group by a with rollup;
select a, sum(b) from t group by a with rollup order by a;
select a, c, sum(b), count(*) from t group by a, c with rollup;
select a, c, grouping(a), grouping(c), grouping(a,c), sum(b) from t group by a, c with rollup;
select a, grouping(a) from t group by a with rollup having grouping(a) = 1;
select a, sum(b) from t group by a with rollup having a is null;
select a+1, sum(b) from t group by a+1 with rollup;
select a+1, grouping(a+1) from t group by a+1 with rollup;
select a, b, count(*) from t group by a, a, b with rollup;
# grouping(a) is not a result column, so the comparison is exact: sum(d) breaks the tie between
# the c IS NULL row and the subtotal row, whose order otherwise follows the parallel HashAgg.
select a, c, sum(d) from t group by a, c with rollup order by grouping(a), a, c, sum(d);
select count(distinct b), a from t group by a with rollup;
select a, max(c), min(b) from t group by a with rollup;
select 1 from t group by a with rollup;
select a, sum(b) from t where d > 2 group by a with rollup;
select grouping(a) from t group by b with rollup;
select a, grouping(b) from t group by a with rollup;
select grouping(a) from t;
select a, b, sum(d) from t group by a, b with rollup having grouping(b) = 1 order by a;
select * from (select a, sum(b) s from t group by a with rollup) x where s > 20;
select t2.b, (select count(*) from t where t.a = t2.a) from t2 group by t2.b with rollup;
select a, sum(b) from t group by a with rollup limit 2;
select g1, g2, sum(v), count(*), avg(v) from big group by g1, g2 with rollup;
select g1, grouping(g1), sum(u) from big group by g1 with rollup;
select g2, g1, max(v), min(u) from big where id between 100 and 3000 group by g2, g1 with rollup;
select t.a, t2.b, count(*) from t join t2 on t.a = t2.a group by t.a, t2.b with rollup;
select a, sum(b), rank() over (order by sum(b)) from t group by a with rollup;
select a, c, sum(b) from t group by a, c with rollup union all select 1, 'q', 2;
select a, sum(b) from t group by a with rollup union select a, b from t;
select g1 % 2 as m, sum(v) from big group by m with rollup;
select g1, g2, grouping(g1, g2) from big group by g1, g2 with rollup having grouping(g1, g2) > 0;
select distinct a from t group by a, b with rollup;
select a, count(*) from t group by a with rollup order by a desc limit 3;
select a from t group by a with rollup having sum(b) > 30;
select a, sum(b) from t group by a with rollup having grouping(a) = 0 and a > 1;
select a, c from t group by a, c with rollup order by a, c;
select (select max(b) from t2 where t2.a = x.a) from t x group by a with rollup;
select a, sum(b) over () from t group by a, b with rollup;
