-- Extra table for the statement list (run once through Go TiDB; tidb-rs is read-only).
create database if not exists explain_analyze;
use explain_analyze;
drop table if exists sbtest1;
create table sbtest1 (id int not null, k int not null default 0, c char(120) not null default '', pad char(60) not null default '', primary key (id), key k_1 (k));
set session cte_max_recursion_depth = 200000;
insert into sbtest1 with recursive s(n) as (select 1 union all select n+1 from s where n < 100000) select n, (n*7919) % 100000 + 1, concat('c-', lpad(n, 10, '0'), '-', repeat('x', 100)), concat('pad-', n) from s;
split table sbtest1 between (1) and (100001) regions 8;
split table sbtest1 index k_1 between (1) and (100001) regions 4;
analyze table sbtest1;
