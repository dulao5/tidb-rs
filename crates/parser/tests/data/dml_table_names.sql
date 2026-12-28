# INSERT / REPLACE / UPDATE / DELETE whose table names must be the ones in TiDB's AST
# (tests/dml_table_names.rs). First written by hand, then the DML of parser_test.go
# (all_cases.jsonl). Recorded with TiDB v8.5.8 in dml_table_names.jsonl by
#   tools/parser-port/go-baseline/restore.sh "$(scripts/tidb-reference.sh)" \
#     crates/parser/tests/data/dml_table_names.sql tables > crates/parser/tests/data/dml_table_names.jsonl
delete a, d2.b from t1 as a join d2.b join t3 where a.x in (select x from d4.t4)
delete t1.*, d2.t2.* from t1, d2.t2
delete from a, b using t1 as a inner join d3.t3 as b on a.id = (select max(id) from t5)
with c as (select * from d9.t9) delete t1 from t1 join c on t1.a = c.a
with c as (select * from d9.t9) delete from t1 where a in (select a from c)
delete /*+ use_index(t1, k) */ low_priority quick ignore from d1.t1 partition (p0) as x use index (k) where a = 1 order by (select b from t7 limit 1) desc limit 10
delete from t1 where exists (select 1 from t2 union all select 1 from d3.t3) limit 1
update /*+ hash_join(t1, t2) */ low_priority ignore t1, d2.t2 set t1.a = (select max(b) from d3.t3), t2.c = default where t1.a = t2.a
update d1.t1 as x set a = 1, b = (select 1 from t2), c = (select 2 from t3) where a in (select a from t4) order by (select 1 from t5) limit 5
update t1 join (select * from d2.t2) y on t1.a = y.a left join t3 using (a) set t1.b = 1
with recursive c as (select 1 as n union all select n + 1 from c) update t1, c set t1.a = c.n where t1.b = c.n
insert into d1.t1 (a, b) values (1, (select max(a) from t2)), ((select 1 from d3.t3), default), (3, 4) on duplicate key update a = (select 1 from t4), b = values(b)
insert into t1 set a = (select 1 from t2), b = 2, c = (select 3 from d3.t3)
insert into t1 partition (p0, p1) (a) with c as (select * from t2) select * from c join d3.t3
insert ignore into t1 (a) (select a from t2)
insert high_priority into t1 (select a from t2 union select a from d3.t3)
insert into t1 (a) select a from t2 except select a from t3 order by a limit 3
insert into t1 table d2.t2
insert into t1 values ()
insert into t1 values row(1, (select 1 from t9))
replace low_priority into d1.t1 (a) select a from d2.t2 where b in (select b from t3)
replace into t1 values (1, (select 1 from t2)), (2, 3)
replace into t1 set a = (select 1 from t2)
explain delete from t1 where a in (select a from d2.t2)
explain format = 'brief' insert into t1 select * from t2
explain analyze update t1 set a = 1 where b = (select 1 from t3)
delete from t1 where a in (select a from t2 for update of t2)
update t1 set a = sum((select 1 from t2)) over (partition by (select 1 from t3))
INSERT INTO foo VALUES (1234)
INSERT INTO foo VALUES (1234, 5678)
INSERT INTO t1 (SELECT * FROM t2)
INSERT INTO t partition (p0) values(1234)
REPLACE INTO t partition (p0) values(1234)
INSERT INTO t partition (p0, p1, p2) values(1234)
REPLACE INTO t partition (p0, p1, p2) values(1234)
INSERT INTO foo VALUES (1 || 2)
INSERT INTO foo VALUES (1 | 2)
INSERT INTO foo VALUES (false || true)
INSERT INTO foo VALUES (bar(5678))
INSERT INTO foo VALUES ()
INSERT INTO foo (a) VALUES (42)
INSERT INTO foo (a,b) VALUES (42,314)
INSERT INTO foo () VALUES ()
INSERT INTO foo VALUE ()
INSERT INTO tt VALUES (01000001783);
INSERT INTO tt VALUES (default);
REPLACE INTO foo VALUES (1 || 2)
REPLACE INTO foo VALUES (1 | 2)
REPLACE INTO foo VALUES (false || true)
REPLACE INTO foo VALUES (bar(5678))
REPLACE INTO foo VALUES ()
REPLACE INTO foo (a,b) VALUES (42,314)
REPLACE INTO foo () VALUES ()
REPLACE INTO foo VALUE ()
INSERT INTO ta TABLE tb
INSERT INTO t.a TABLE t.b
REPLACE INTO ta TABLE tb
REPLACE INTO t.a TABLE t.b
DELETE from t1
DELETE LOW_priORITY from t1
DELETE quick from t1
DELETE ignore from t1
DELETE low_priority quick ignore from t1
DELETE FROM t1 WHERE t1.a > 0 ORDER BY t1.a
delete from t1 where a=26
DELETE from t1 where a=1 limit 1
DELETE FROM t1 WHERE t1.a > 0 ORDER BY t1.a LIMIT 1
DELETE FROM x.y z WHERE z.a > 0
DELETE FROM t1 AS w WHERE a > 0
DELETE from t1 partition (p0,p1)
delete low_priority t1, t2 from t1, t2
delete quick t1, t2 from t1, t2
delete ignore t1, t2 from t1, t2
delete ignore t1, t2 from t1 partition (p0,p1), t2
delete low_priority quick ignore t1, t2 from t1, t2 where t1.a > 5
delete t1, t2 from t1, t2
delete t1, t2 from t1, t2 where t1.a = 1 and t2.b <> 1
delete t1 from t1, t2
delete t2 from t1, t2
delete t1 from t1
delete t1,t2,t3 from t1, t2, t3
delete t1,t2,t3 from t1, t2, t3 where t3.c < 5 and t1.a = 3
delete t1 from t1, t1 as t2 where t1.b = t2.b and t1.a > t2.a
delete t1.*,t2 from t1, t2
delete t.t1.*,t2 from t1, t2
delete t1.*, t2.* from t1, t2
delete t11.*, t12.* from t11, t12 where t11.a = t12.a and t11.b <> 1
DELETE quick FROM t1,t2 USING t1,t2
DELETE low_priority ignore FROM t1,t2 USING t1,t2
DELETE low_priority quick ignore FROM t1,t2 USING t1,t2
DELETE FROM t1 USING t1 WHERE post='1'
DELETE FROM t1,t2 USING t1,t2
DELETE FROM t1,t2,t3 USING t1,t2,t3 where t3.a = 1
DELETE FROM t2,t3 USING t1,t2,t3 where t1.a = 1
DELETE FROM t2.*,t3.* USING t1,t2,t3 where t1.a = 1
DELETE FROM t1,t2.*,t3.* USING t1,t2,t3 where t1.a = 1
DELETE t1, t2 FROM t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id;
DELETE FROM t1, t2 USING t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id;
DELETE /*+ TiDB_INLJ(t1, t2) */ t1, t2 from t1, t2 where t1.id=t2.id;
DELETE /*+ TiDB_HJ(t1, t2) */ t1, t2 from t1, t2 where t1.id=t2.id
DELETE /*+ TiDB_SMJ(t1, t2) */ t1, t2 from t1, t2 where t1.id=t2.id
DELETE FROM t1 USE INDEX(idx_a) WHERE t1.id=1;
DELETE t1, t2 FROM t1 USE INDEX(idx_a) JOIN t2 WHERE t1.id=t2.id;
DELETE t1, t2 FROM t1 USE INDEX(idx_a) JOIN t2 USE INDEX(idx_a) WHERE t1.id=t2.id;
INSERT INTO t (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=VALUES(a)+VALUES(b);
INSERT INTO t (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c:=VALUES(a)+VALUES(b);
INSERT IGNORE INTO t (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c=VALUES(a)+VALUES(b);
INSERT IGNORE INTO t (a,b,c) VALUES (1,2,3),(4,5,6) ON DUPLICATE KEY UPDATE c:=VALUES(a)+VALUES(b);
INSERT INTO t SET a=1,b=2
UPDATE LOW_PRIORITY IGNORE t SET id = id + 1 ORDER BY id DESC;
UPDATE t SET id = id + 1 ORDER BY id DESC;
UPDATE t SET id = id + 1 ORDER BY id DESC limit 3 ;
UPDATE t SET id = id + 1, name = 'jojo';
UPDATE items,month SET items.price=month.price WHERE items.id=month.id;
UPDATE user T0 LEFT OUTER JOIN user_profile T1 ON T1.id = T0.profile_id SET T0.profile_id = 1 WHERE T0.profile_id IN (1);
UPDATE t1, t2 set t1.profile_id = 1, t2.profile_id = 1 where ta.a=t.ba
UPDATE /*+ TiDB_INLJ(t1, t2) */ t1, t2 set t1.profile_id = 1, t2.profile_id = 1 where ta.a=t.ba
UPDATE /*+ TiDB_SMJ(t1, t2) */ t1, t2 set t1.profile_id = 1, t2.profile_id = 1 where ta.a=t.ba
UPDATE /*+ TiDB_HJ(t1, t2) */ t1, t2 set t1.profile_id = 1, t2.profile_id = 1 where ta.a=t.ba
UPDATE t1 USE INDEX(idx_a) SET t1.price=3.25 WHERE t1.id=1;
UPDATE t1 USE INDEX(idx_a) JOIN t2 SET t1.price=t2.price WHERE t1.id=t2.id;
UPDATE t1 USE INDEX(idx_a) JOIN t2 USE INDEX(idx_a) SET t1.price=t2.price WHERE t1.id=t2.id;
replace /*+ SET_VAR(sql_mode='ALLOW_INVALID_DATES') */ into t values ('2004-04-31');
insert float_test values(.67, 'string');
insert into t set a = default
insert into t set a := default
replace t set a = default
update t set a = default
insert into t set a = default on duplicate key update a = default
insert into t select c1 from t1 union select c2 from t2
insert into t (c) select c1 from t1 union select c2 from t2
insert into t select c1 from t1 except select c2 from t2
insert into t (c) select c1 from t1 except select c2 from t2
insert into t select c1 from t1 intersect select c2 from t2
insert into t (c) select c1 from t1 intersect select c2 from t2
insert high_priority into t values (1)
insert LOW_PRIORITY into t values (1)
insert delayed into t values (1)
update low_priority t set a = 2
update high_priority t set a = 2
update delayed t set a = 2
delete low_priority from t where a = 2
delete high_priority from t where a = 2
delete delayed from t where a = 2
replace high_priority into t values (1)
replace LOW_PRIORITY into t values (1)
replace delayed into t values (1)
with cte(a) as (select 1) update t, cte set t.a=1  where t.a=cte.a;
with cte(a) as (select 1) delete t from t, cte where t.a=cte.a;
INSERT INTO `employees` (SELECT * FROM `employees` AS OF TIMESTAMP (DATE_SUB(NOW(), INTERVAL _UTF8MB4'60' MINUTE)) NOT IN (SELECT * FROM `employees`))
