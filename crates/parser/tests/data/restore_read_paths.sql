# Restore paths that parser_test.go does not pin: SET tidb_cloud_storage_uri (RedactURL),
# SELECT ... INTO OUTFILE with hex / bit / DEFINED NULL BY terminators, the LOCK / ALGORITHM
# options of index DDL and their errors, and locking reads with TABLESAMPLE. tests/restore_read_paths.rs
# requires our Restore() text (or error code and message) to match TiDB's, recorded in
# restore_read_paths.jsonl by
#   tools/parser-port/go-baseline/restore.sh <tidb-checkout> crates/parser/tests/data/restore_read_paths.sql \
#     > crates/parser/tests/data/restore_read_paths.jsonl
# One statement (list) per line.

# SET tidb_cloud_storage_uri: the value is written through RedactURL, without quotes
set @@tidb_cloud_storage_uri = 's3://bucket/prefix?access-key=aaaaa&secret-access-key=bbbbb'
set global tidb_cloud_storage_uri = 's3://bucket/prefix?secret-access-key=bbbbb&region=us-west-2&access-key=aaaaa'
set session tidb_cloud_storage_uri = 'gcs://bucket/prefix?credentials-file=/a/b'
set tidb_cloud_storage_uri = ''
set tidb_cloud_storage_uri = 'local/path/x'
set @@session.tidb_cloud_storage_uri = 'azure://bucket/prefix?sas-token=abc&account-name=n'
set @tidb_cloud_storage_uri = 's3://bucket/p?access-key=a'
set TiDB_Cloud_Storage_URI = 's3://bucket/p?access-key=a'
set tidb_cloud_storage_uri = 1
set tidb_cloud_storage_uri = 0x7333
set tidb_cloud_storage_uri = 's3://bucket/p?access-key=a', tidb_cloud_storage_uri = 'x'
set tidb_cloud_storage_uri = ?
set tidb_cloud_storage_uri = null
set tidb_cloud_storage_uri = true
set tidb_cloud_storage_uri = 1.5
set tidb_cloud_storage_uri = _binary's3://b/p?access-key=k'
set tidb_cloud_storage_uri = N'x'

# SELECT ... INTO OUTFILE
select 1 into outfile '/tmp/1.csv' columns terminated by 0x2c
select 1 into outfile '/tmp/1.csv' fields terminated by b'00101100' enclosed by 0x22 escaped by '\\'
select 1 into outfile '/tmp/1.csv' fields escaped by '' defined null by 'NULL'
select 1 into outfile '/tmp/1.csv' fields defined null by 'N' optionally enclosed lines starting by 'a'
select 1 into outfile '/tmp/1.csv' fields defined null by x'4e' terminated by ';' terminated by '|'
select 1 into outfile '/tmp/1.csv' fields optionally enclosed by '"' enclosed by ''''
select 1 into outfile '/tmp/1.csv' fields enclosed by 'ab'
select 1 into outfile '/tmp/1.csv' fields escaped by '\\'
select 1 into outfile '/tmp/1.csv' fields optionally enclosed by 'xy'
select 1 into outfile '/tmp/1.csv' fields escaped by 0x4142
select 1 into outfile '/tmp/1.csv' lines terminated by ''
select 1 into outfile 'a''b.csv' lines starting by 'x' terminated by 'y'
select 1 into outfile '/tmp/1.csv' fields terminated by ''
table t into outfile '/tmp/t.csv' fields terminated by ',' lines terminated by ';'
values row(1) into outfile '/tmp/v.csv' columns enclosed by '"'
select * from t tablesample system (10 percent) repeatable (5) for update into outfile '/tmp/s.csv'

# LOCK / ALGORITHM of CREATE INDEX / DROP INDEX
create index i on t (a) lock = default
create index i on t (a) algorithm = default
create index i on t (a) lock none
create index i on t (a) lock = Shared algorithm = instant
create index i on t (a) algorithm = copy lock = exclusive
create index i on t (a) ALGORITHM inplace LOCK DEFAULT
create index i on t (a) lock = foo
create index i on t (a) algorithm = foo
create index i on t (a) ALGORITHM = foo
drop index i on t lock = default algorithm = default
drop index i on t algorithm instant lock = none
drop index i on t lock = 'shared'
alter table t lock = foo
alter table t algorithm = bar

# Locking reads (SelectLockType.String for FOR UPDATE / FOR SHARE)
select * from t for update of t, s skip locked
select * from t for share of t nowait
select * from t tablesample regions() for update
select * from t as a tablesample bernoulli (5 rows) for share of a
