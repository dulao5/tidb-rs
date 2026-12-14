//! The vector-index checks of the `CreateIndexStmt` and `ConstraintVectorIndex` actions
//! (`pkg/parser/parser.y:4282-4295`, `12525-12542` of Go TiDB v8.5.8): HNSW only with a VECTOR
//! index, and a vector index has exactly one key part, an expression. A failed check is
//! `yylex.AppendError(ErrSyntax); return 1`: error 1149, which reaches the client unchanged.
//!
//! Every expected outcome below was taken from the Go v8.5.8 parser (`parser.New().Parse`).
use tidb_parser::{Diagnostic, ParseError, ParseOptions, parse};

const ERR_SYNTAX_MSG: &str = "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use";

fn assert_err_syntax(sql: &str) {
    match parse(sql, &ParseOptions::default()) {
        Err(ParseError::Semantic(Diagnostic {
            code: 1149,
            ref msg,
            scan: None,
            ..
        })) if msg == ERR_SYNTAX_MSG => {}
        other => panic!("{sql}: expected ErrSyntax (1149), got {other:?}"),
    }
}

fn assert_accepted(sql: &str) {
    if let Err(e) = parse(sql, &ParseOptions::default()) {
        panic!("{sql}: expected to parse, got {e}");
    }
}

/// The invalid statements of v8.5.8's `parser_test.go` (`TestDDL`) that these checks reject
/// (14 distinct statements; line 3477 repeats line 3475).
#[test]
fn rejects_the_invalid_vector_index_cases_of_the_go_corpus() {
    for sql in [
        // parser_test.go:3292-3293, ALTER TABLE ... ADD VECTOR INDEX (ConstraintVectorIndex)
        "ALTER TABLE t ADD VECTOR INDEX (a, (VEC_COSINE_DISTANCE(a))) USING HNSW COMMENT 'a'",
        "ALTER TABLE t ADD VECTOR INDEX ((VEC_COSINE_DISTANCE(a))) USING HYPO COMMENT 'a'",
        // parser_test.go:3469-3485, CREATE INDEX (CreateIndexStmt)
        "CREATE VECTOR INDEX idx ON t (a) USING HNSW ",
        "CREATE VECTOR INDEX idx ON t (a, b) USING HNSW ",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a))) TYPE BTREE",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a)), a) USING HNSW",
        "CREATE VECTOR INDEX idx ON t (a, (VEC_COSINE_DISTANCE(a))) USING HNSW",
        "CREATE VECTOR INDEX ident ON d_n.t_n ( ident , ident ASC ) TYPE HNSW",
        "CREATE UNIQUE INDEX ident USING HNSW ON d_n.t_n ( ident , ident ASC )",
        // parser_test.go:3943-3948, CREATE TABLE with a vector index (ConstraintVectorIndex)
        "create table t(a int, b vector(3), vector index(b) USING HNSW);",
        "create table t(a int, b vector(3), vector index(a, b) USING HNSW);",
        "create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HASH);",
        "create table t(a int, b vector(3), vector index(a, (VEC_COSINE_DISTANCE(b))) USING HNSW);",
        "create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b)), a) USING HNSW);",
    ] {
        assert_err_syntax(sql);
    }
}

/// `CreateIndexStmt`: the type of the option list wins over the one before `ON`; the last
/// `USING`/`TYPE` of the list wins; no type on a VECTOR index means HNSW; HNSW on any other
/// key type is rejected.
#[test]
fn create_index_index_type() {
    for sql in [
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a))) USING HNSW",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a)))",
        "CREATE VECTOR INDEX idx USING HNSW ON t ((VEC_COSINE_DISTANCE(a)))",
        "CREATE VECTOR INDEX idx USING BTREE ON t ((VEC_COSINE_DISTANCE(a))) USING HNSW",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a))) USING BTREE COMMENT 'c' USING HNSW",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a))) COMMENT 'c' INVISIBLE",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a)) DESC) USING HNSW",
        "CREATE INDEX idx USING HNSW ON t (a) USING BTREE",
        "CREATE INDEX idx ON t (a) USING BTREE",
        "CREATE INDEX idx ON t ((a + 1), b) USING HASH",
    ] {
        assert_accepted(sql);
    }
    for sql in [
        "CREATE VECTOR INDEX idx USING BTREE ON t ((VEC_COSINE_DISTANCE(a)))",
        "CREATE VECTOR INDEX idx USING HNSW ON t ((VEC_COSINE_DISTANCE(a))) USING BTREE",
        "CREATE VECTOR INDEX idx ON t ((VEC_COSINE_DISTANCE(a))) USING HNSW COMMENT 'c' USING BTREE",
        "CREATE INDEX idx ON t (a) USING HNSW",
        "CREATE INDEX idx USING HNSW ON t (a)",
        "CREATE FULLTEXT INDEX idx ON t (a) USING HNSW",
        "CREATE SPATIAL INDEX idx ON t (a) TYPE HNSW",
    ] {
        assert_err_syntax(sql);
    }
}

/// `ConstraintVectorIndex` (ALTER TABLE ... ADD VECTOR INDEX, and in CREATE TABLE): the type
/// given with the index name replaces the one of the option list; no type means HNSW; the key
/// must be one expression. A plain index with HNSW is not checked here (as in Go).
#[test]
fn vector_index_constraint_index_type_and_key() {
    for sql in [
        "ALTER TABLE t ADD VECTOR INDEX ((VEC_COSINE_DISTANCE(a))) USING HNSW COMMENT 'a'",
        "ALTER TABLE t ADD VECTOR INDEX ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX idx ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX USING HNSW ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX USING HNSW ((VEC_COSINE_DISTANCE(a))) USING BTREE",
        "ALTER TABLE t ADD VECTOR INDEX idx USING HNSW ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX idx TYPE HNSW ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX idx USING HNSW ((VEC_COSINE_DISTANCE(a))) USING BTREE",
        "ALTER TABLE t ADD VECTOR INDEX ((VEC_COSINE_DISTANCE(a))) USING BTREE COMMENT 'c' USING HNSW",
        "ALTER TABLE t ADD VECTOR INDEX IF NOT EXISTS ((VEC_COSINE_DISTANCE(a))) INVISIBLE",
        "ALTER TABLE t ADD INDEX (a) USING HNSW",
        "create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW);",
        "create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))));",
        "create table t(a int, b vector(3), vector index idx using hnsw ((VEC_COSINE_DISTANCE(b))));",
        "create table t(a int, b vector(3), index (a) using hnsw);",
        "create table t(a int, b vector(3), key idx using hnsw (a));",
    ] {
        assert_accepted(sql);
    }
    for sql in [
        "ALTER TABLE t ADD VECTOR INDEX USING BTREE ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX USING BTREE ((VEC_COSINE_DISTANCE(a))) USING HNSW",
        "ALTER TABLE t ADD VECTOR INDEX idx USING BTREE ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX idx TYPE HASH ((VEC_COSINE_DISTANCE(a)))",
        "ALTER TABLE t ADD VECTOR INDEX idx USING BTREE ((VEC_COSINE_DISTANCE(a))) USING HNSW",
        "ALTER TABLE t ADD VECTOR INDEX ((VEC_COSINE_DISTANCE(a))) USING HNSW COMMENT 'c' USING RTREE",
        "ALTER TABLE t ADD VECTOR INDEX (a)",
        "create table t(a int, b vector(3), vector index idx type btree ((VEC_COSINE_DISTANCE(b))));",
        "create table t(a int, b vector(3), vector index((VEC_COSINE_DISTANCE(b))) USING HNSW, vector index(a));",
    ] {
        assert_err_syntax(sql);
    }
}
