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
INSERT INTO big WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < 5000) SELECT n, n % 7, CONCAT('k', n % 5), n * 1.25, n FROM s;
ANALYZE TABLE t;
ANALYZE TABLE t2;
ANALYZE TABLE big;
# w: 65 GROUP BY columns, so ROLLUP has 66 distinct grouping sets (> 64): the numeric-set
# grouping mode (ruling R98).
CREATE TABLE w (id INT PRIMARY KEY, c1 INT, c2 INT, c3 INT, c4 INT, c5 INT, c6 INT, c7 INT, c8 INT, c9 INT, c10 INT, c11 INT, c12 INT, c13 INT, c14 INT, c15 INT, c16 INT, c17 INT, c18 INT, c19 INT, c20 INT, c21 INT, c22 INT, c23 INT, c24 INT, c25 INT, c26 INT, c27 INT, c28 INT, c29 INT, c30 INT, c31 INT, c32 INT, c33 INT, c34 INT, c35 INT, c36 INT, c37 INT, c38 INT, c39 INT, c40 INT, c41 INT, c42 INT, c43 INT, c44 INT, c45 INT, c46 INT, c47 INT, c48 INT, c49 INT, c50 INT, c51 INT, c52 INT, c53 INT, c54 INT, c55 INT, c56 INT, c57 INT, c58 INT, c59 INT, c60 INT, c61 INT, c62 INT, c63 INT, c64 INT, c65 INT);
INSERT INTO w (id, c1, c2, c64, c65) VALUES (1, 1, 1, 1, 1), (2, 1, 2, NULL, 2), (3, 2, 2, 3, 3);
ANALYZE TABLE w;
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
# The numeric-set grouping mode.
select count(*), count(distinct gc1), sum(gc65), sum(g165) from (select grouping(c1) gc1, grouping(c65) gc65, grouping(c1, c65) g165 from w group by c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40, c41, c42, c43, c44, c45, c46, c47, c48, c49, c50, c51, c52, c53, c54, c55, c56, c57, c58, c59, c60, c61, c62, c63, c64, c65 with rollup) x;
select c1, c2, grouping(c1), grouping(c2), grouping(c1, c2), grouping(c2, c64, c65), count(*) from w group by c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40, c41, c42, c43, c44, c45, c46, c47, c48, c49, c50, c51, c52, c53, c54, c55, c56, c57, c58, c59, c60, c61, c62, c63, c64, c65 with rollup having grouping(c3) = 1;
# More than 64 GROUPING() arguments: error 3601.
select grouping(c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40, c41, c42, c43, c44, c45, c46, c47, c48, c49, c50, c51, c52, c53, c54, c55, c56, c57, c58, c59, c60, c61, c62, c63, c64, c65) from w group by c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40, c41, c42, c43, c44, c45, c46, c47, c48, c49, c50, c51, c52, c53, c54, c55, c56, c57, c58, c59, c60, c61, c62, c63, c64, c65 with rollup;
# ONLY_FULL_GROUP_BY (on by default) with ROLLUP: error 3602, not 1055.
select a, b from t group by a with rollup;
