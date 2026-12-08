//! Unit tests for #582 Slice 1: raw-byte lexing, per-token `character_set_client` conversion,
//! lazy strict `1300` error ordering, parse-error warning discard, Go per-byte `U+FFFD`
//! replacement, and raw-byte grammar productions.
//!
//! All expected results are verified directly against Go TiDB v8.5.8 (`specs/D03.1-server/raw-query-charset-spec.md` §2.4).

use tidb_base::mysql::{ModeANSIQuotes, ModeNoBackslashEscapes, ModeStrictTransTables, SQLMode};
use tidb_parser::ast::{Datum, Expr, Stmt};
use tidb_parser::{
    ParseError, ParseOptions, format_parse_error_parts_bytes, go_utf8_replace_per_byte,
    normalize_bytes, normalize_keep_hint_bytes, parse_bytes,
};

fn opts(
    client: &'static str,
    conn: &'static str,
    coll: &'static str,
    mode: SQLMode,
) -> ParseOptions {
    ParseOptions {
        window_functions: true,
        sql_mode: mode,
        charset_client: client,
        charset_connection: conn,
        collation_connection: coll,
    }
}

fn strict() -> SQLMode {
    ModeStrictTransTables
}

fn first_select_field(stmt: &Stmt) -> &tidb_parser::ast::SelectField {
    match stmt {
        Stmt::Select(s) => &s.fields.fields[0],
        other => panic!("expected Select, got {other:?}"),
    }
}

fn first_select_arg_datum(stmt: &Stmt) -> &Datum {
    let field = first_select_field(stmt);
    match field.expr.as_ref().expect("expr") {
        Expr::FuncCall(fc) => match &fc.args[0] {
            Expr::Value(v) => &v.datum,
            other => panic!("expected Value arg, got {other:?}"),
        },
        Expr::Value(v) => &v.datum,
        other => panic!("expected FuncCall or Value, got {other:?}"),
    }
}

#[test]
fn go_utf8_replace_per_byte_matches_go_decode_rune() {
    assert_eq!(go_utf8_replace_per_byte(b"hello"), "hello");
    assert_eq!(go_utf8_replace_per_byte("中文".as_bytes()), "中文");
    // Single invalid byte -> 1 U+FFFD.
    assert_eq!(go_utf8_replace_per_byte(b"d\xe9"), "d\u{FFFD}");
    // Truncated 2-byte prefix of 3-byte UTF-8: Go produces TWO U+FFFD (Rust from_utf8_lossy gives 1).
    assert_eq!(go_utf8_replace_per_byte(b"d\xe9\x80"), "d\u{FFFD}\u{FFFD}");
    assert_eq!(
        go_utf8_replace_per_byte(b"d\xe9\x80").as_bytes(),
        b"d\xef\xbf\xbd\xef\xbf\xbd"
    );
    // Truncated 3-byte prefix of 4-byte UTF-8: Go produces THREE U+FFFD.
    assert_eq!(
        go_utf8_replace_per_byte(b"\xf0\x90\x80"),
        "\u{FFFD}\u{FFFD}\u{FFFD}"
    );
    // Truncated prefix followed by valid ASCII.
    assert_eq!(go_utf8_replace_per_byte(b"\xe4\xb8a"), "\u{FFFD}\u{FFFD}a");
}

#[test]
fn utf8mb4_raw_bytes_literals_and_identifier_warning() {
    let o = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());

    // #1: SELECT HEX('\xff\xfe') -> RawBytes([0xff, 0xfe]), 0 warnings
    let out = parse_bytes(b"SELECT HEX('\xff\xfe')", &o).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::RawBytes(vec![0xff, 0xfe])
    );

    // #2: SELECT HEX(_binary '\xff\xfe') -> RawBytes([0xff, 0xfe]), charset="binary", 0 warnings
    let out = parse_bytes(b"SELECT HEX(_binary '\xff\xfe')", &o).unwrap();
    assert!(out.warnings.is_empty());
    if let Expr::FuncCall(fc) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        if let Expr::Value(v) = &fc.args[0] {
            assert_eq!(v.datum, Datum::RawBytes(vec![0xff, 0xfe]));
            assert_eq!(v.charset, "binary");
        } else {
            panic!("expected Value");
        }
    }

    // #3, #4: bare literal and _utf8mb4 introducer
    for sql in [
        b"SELECT '\xff\xfe'".as_slice(),
        b"SELECT _utf8mb4 '\xff\xfe'".as_slice(),
    ] {
        let out = parse_bytes(sql, &o).unwrap();
        assert!(out.warnings.is_empty());
        assert_eq!(
            first_select_arg_datum(&out.stmts[0]),
            &Datum::RawBytes(vec![0xff, 0xfe])
        );
    }

    // #8: SELECT 1 AS `a\xffb` -> convert2System runs even for utf8mb4 -> "a?b" + warning 1300
    let out = parse_bytes(b"SELECT 1 AS `a\xffb`", &o).unwrap();
    assert_eq!(first_select_field(&out.stmts[0]).as_name.o, "a?b");
    assert_eq!(out.warnings.len(), 1);
    assert_eq!(out.warnings[0].code, 1300);
    assert_eq!(
        out.warnings[0].msg,
        "Invalid utf8mb4 character string: 'FF'"
    );

    // #9: _latin1 '\xe9' and _ascii '\x80' under utf8mb4 client fast path -> raw bytes, 0 warnings
    let out = parse_bytes(b"SELECT HEX(_latin1 '\xe9')", &o).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::RawBytes(vec![0xe9])
    );
    let out = parse_bytes(b"SELECT HEX(_ascii '\x80')", &o).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::RawBytes(vec![0x80])
    );
}

#[test]
fn gbk_valid_trail_bytes_introducers_and_cross_charset() {
    let gbk_strict = opts("gbk", "gbk", "gbk_chinese_ci", strict());

    // #10: valid GBK Chinese
    let out = parse_bytes(b"SELECT HEX('\xd6\xd0\xce\xc4')", &gbk_strict).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("中文".into())
    );

    // #11: GBK trail byte 0x5c ('\') protected by skip_rune
    let out = parse_bytes(b"SELECT HEX('\x81\\')", &gbk_strict).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("乗".into())
    );

    // #12: NO_BACKSLASH_ESCAPES + GBK trail byte 0x5c
    let gbk_nbe = opts("gbk", "gbk", "gbk_chinese_ci", ModeNoBackslashEscapes);
    let out = parse_bytes(b"SELECT HEX('\x81\\a')", &gbk_nbe).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("乗a".into())
    );

    // #13: GBK trail byte 0x60 ('`') in backtick identifier protected by skip_rune
    let out = parse_bytes(b"SELECT 1 AS `\x81\x60`", &gbk_strict).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(first_select_field(&out.stmts[0]).as_name.o, "乣");

    // #14: _binary '\xd6\xd0\xce\xc4' converts to UTF-8 BEFORE _binary retags it
    let out = parse_bytes(b"SELECT HEX(_binary '\xd6\xd0\xce\xc4')", &gbk_strict).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("中文".into())
    );

    // #15: N'\xd6\xd0\xce\xc4'
    let out = parse_bytes(b"SELECT HEX(N'\xd6\xd0\xce\xc4')", &gbk_strict).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("中文".into())
    );

    // #16: _gbk 'a' -> 1115 Unsupported character introducer
    let err = parse_bytes(b"SELECT _gbk 'a'", &gbk_strict).unwrap_err();
    match err {
        ParseError::Semantic(d) => {
            assert_eq!(d.code, 1115);
            assert_eq!(d.msg, "Unsupported character introducer: 'gbk'");
        }
        other => panic!("expected 1115 semantic error, got {other:?}"),
    }

    // #19: gbk -> utf8mb4 valid Chinese
    let gbk_to_utf8 = opts("gbk", "utf8mb4", "utf8mb4_bin", strict());
    let out = parse_bytes(b"SELECT HEX('\xd6\xd0\xce\xc4')", &gbk_to_utf8).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("中文".into())
    );

    // #20: gbk -> ascii silently replaces unrepresentable chars with '?' and 0 warnings
    let gbk_to_ascii = opts("gbk", "ascii", "ascii_bin", strict());
    let out = parse_bytes(b"SELECT HEX('\xd6\xd0\xce\xc4')", &gbk_to_ascii).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("??".into())
    );
}

#[test]
fn gbk_1300_strict_nonstrict_lazy_ordering_and_warning_discard() {
    let gbk_strict = opts("gbk", "gbk", "gbk_chinese_ci", strict());

    // #17: strict gbk/gbk invalid literal -> 1300 '8061'
    let err = parse_bytes(b"SELECT HEX('\x80a')", &gbk_strict).unwrap_err();
    match err {
        ParseError::Semantic(d) => {
            assert_eq!(d.code, 1300);
            assert_eq!(d.msg, "Invalid gbk character string: '8061'");
        }
        other => panic!("expected 1300, got {other:?}"),
    }

    // #17b (Lucky M1): strict gbk/gbk with prior ident warning + strict literal 1300 ->
    // fails with 1300 '8062' and discards all lexer warnings (no ParseOutput returned).
    let err = parse_bytes(b"SELECT 1 AS `\x80a`, HEX('\x80b')", &gbk_strict).unwrap_err();
    match err {
        ParseError::Semantic(d) => {
            assert_eq!(d.code, 1300);
            assert_eq!(d.msg, "Invalid gbk character string: '8062'");
        }
        other => panic!("expected 1300 '8062', got {other:?}"),
    }

    // Lazy t.invalid ordering: syntax error BEFORE invalid GBK token -> 1064, NOT 1300!
    let err = parse_bytes(b"SELECT FROM '\x80a'", &gbk_strict).unwrap_err();
    assert!(
        matches!(err, ParseError::Syntax { .. }),
        "expected 1064 Syntax before invalid token, got {err:?}"
    );

    // #17c: non-strict gbk/gbk retains BOTH warnings ('8061' and '8062')
    let gbk_nonstrict = opts("gbk", "gbk", "gbk_chinese_ci", SQLMode(0));
    let out = parse_bytes(b"SELECT 1 AS `\x80a`, HEX('\x80b')", &gbk_nonstrict).unwrap();
    assert_eq!(first_select_field(&out.stmts[0]).as_name.o, "?");
    assert_eq!(out.warnings.len(), 2);
    assert_eq!(out.warnings[0].code, 1300);
    assert_eq!(out.warnings[0].msg, "Invalid gbk character string: '8061'");
    assert_eq!(out.warnings[1].code, 1300);
    assert_eq!(out.warnings[1].msg, "Invalid gbk character string: '8062'");

    // #18: client != conn (gbk -> utf8mb4) under STRICT -> warning 1300, NOT error
    let gbk_to_utf8 = opts("gbk", "utf8mb4", "utf8mb4_bin", strict());
    let out = parse_bytes(b"SELECT HEX('\x80a')", &gbk_to_utf8).unwrap();
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("?".into())
    );
    assert_eq!(out.warnings.len(), 1);
    assert_eq!(out.warnings[0].code, 1300);

    // #22: STRICT + ANSI_QUOTES double-quoted identifier -> convert2System warning, NOT error
    let gbk_ansi = opts(
        "gbk",
        "gbk",
        "gbk_chinese_ci",
        ModeStrictTransTables | ModeANSIQuotes,
    );
    let out = parse_bytes(b"SELECT 1 AS \"\x80a\"", &gbk_ansi).unwrap();
    assert_eq!(first_select_field(&out.stmts[0]).as_name.o, "?");
    assert_eq!(out.warnings.len(), 1);
    assert_eq!(out.warnings[0].code, 1300);

    // #23: STRICT backtick identifier -> convert2System warning, NOT error
    let out = parse_bytes(b"SELECT 1 AS `\x80a`", &gbk_strict).unwrap();
    assert_eq!(first_select_field(&out.stmts[0]).as_name.o, "?");
    assert_eq!(out.warnings.len(), 1);
    assert_eq!(out.warnings[0].code, 1300);
}

#[test]
fn latin1_binary_ascii_multi_stmt_and_raw_1064() {
    // #24: multi-statement parsed upfront under utf8mb4
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());
    let out = parse_bytes(b"SET NAMES gbk; SELECT HEX('\xd6\xd0\xce\xc4')", &u).unwrap();
    assert_eq!(out.stmts.len(), 2);
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[1]),
        &Datum::RawBytes(vec![0xd6, 0xd0, 0xce, 0xc4])
    );

    // #28, #28b, #28c: latin1 literals, backtick alias, and schema identifiers
    let l = opts("latin1", "latin1", "latin1_bin", strict());
    let out = parse_bytes(b"SELECT HEX('\xe9\xff')", &l).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::RawBytes(vec![0xe9, 0xff])
    );

    let out = parse_bytes(b"SELECT 1 AS `a\xe9\x80b`", &l).unwrap();
    assert!(out.warnings.is_empty());
    let f = first_select_field(&out.stmts[0]);
    assert_eq!(f.as_name.o, "a\u{FFFD}\u{FFFD}b");
    assert_eq!(f.as_name_raw.as_deref(), Some(b"a\xe9\x80b".as_slice()));

    let out = parse_bytes(b"SELECT * FROM `d\xe9\x80`.`t\xe9\x80`", &l).unwrap();
    assert!(out.warnings.is_empty());
    if let Stmt::Select(sel) = &out.stmts[0] {
        let join = &sel.from.as_ref().unwrap().table_refs;
        if let Some(tidb_parser::ast::ResultSetNode::TableSource(ts)) = &join.left {
            if let tidb_parser::ast::ResultSetNode::TableName(tn) = &ts.source {
                assert_eq!(tn.schema.o, "d\u{FFFD}\u{FFFD}");
                assert_eq!(tn.name.o, "t\u{FFFD}\u{FFFD}");
            } else {
                panic!("expected TableName");
            }
        } else {
            panic!("expected TableSource");
        }
    }

    // #29: binary
    let b_opts = opts("binary", "binary", "binary", strict());
    let out = parse_bytes(b"SELECT HEX('\xff\xfe')", &b_opts).unwrap();
    assert!(out.warnings.is_empty());
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::RawBytes(vec![0xff, 0xfe])
    );

    // #30: ascii strict client==conn vs client!=conn
    let a_strict = opts("ascii", "ascii", "ascii_bin", strict());
    let err = parse_bytes(b"SELECT HEX('\x80')", &a_strict).unwrap_err();
    assert!(matches!(err, ParseError::Semantic(d) if d.code == 1300));
    let a_to_utf8 = opts("ascii", "utf8mb4", "utf8mb4_bin", strict());
    let out = parse_bytes(b"SELECT HEX('\x80')", &a_to_utf8).unwrap();
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("?".into())
    );
    assert_eq!(out.warnings.len(), 1);
    assert_eq!(out.warnings[0].code, 1300);

    // #31: 1064 near preserves raw non-UTF-8 bytes verbatim
    let raw_sql = b"SELECT FROM '\xff\xfe'";
    let err = parse_bytes(raw_sql, &u).unwrap_err();
    let (code, msg_bytes) = format_parse_error_parts_bytes(raw_sql, &err);
    assert_eq!(code, 1064);
    assert!(
        msg_bytes.ends_with(b"near \"FROM '\xff\xfe'\" "),
        "unexpected 1064 msg: {msg_bytes:?}"
    );
    let gbk_sql = b"SELECT FROM '\xd6\xd0\xce\xc4'";
    let gbk_opts = opts("gbk", "gbk", "gbk_chinese_ci", strict());
    let err = parse_bytes(gbk_sql, &gbk_opts).unwrap_err();
    let (code, msg_bytes) = format_parse_error_parts_bytes(gbk_sql, &err);
    assert_eq!(code, 1064);
    assert!(msg_bytes.ends_with(b"near \"FROM '\xd6\xd0\xce\xc4'\" "));
}

#[test]
fn grammar_raw_bytes_edge_cases_from_clause_comments_concat_and_digester() {
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());
    let g = opts("gbk", "gbk", "gbk_chinese_ci", strict());

    // B3: SelectStmtFromTable (`tidb_typed.y:3134`) with trailing whitespace over raw non-UTF-8 bytes
    let raw_from = b"SELECT HEX('\xff\xfe')   FROM t";
    let out = parse_bytes(raw_from, &u).unwrap();
    let sp = first_select_field(&out.stmts[0]).text.unwrap();
    assert_eq!(&raw_from[sp.start()..sp.end()], b"HEX('\xff\xfe')");

    let gbk_from = b"SELECT HEX('\xd6\xd0\xce\xc4')  FROM t";
    let out = parse_bytes(gbk_from, &g).unwrap();
    let sp = first_select_field(&out.stmts[0]).text.unwrap();
    assert_eq!(&gbk_from[sp.start()..sp.end()], b"HEX('\xd6\xd0\xce\xc4')");

    // B3: multi-token $span numbers with non-UTF-8 comments (no &str slice panic)
    let out = parse_bytes(b"KILL /* \xff\xfe */ 12345", &u).unwrap();
    assert!(matches!(&out.stmts[0], Stmt::Kill(k) if k.connection_id == 12345));

    let out = parse_bytes(b"SELECT 1 FROM t FOR UPDATE WAIT /* \xff */ 7", &u).unwrap();
    if let Stmt::Select(sel) = &out.stmts[0] {
        assert_eq!(sel.lock_info.as_ref().unwrap().wait_sec, 7);
    }

    // B3: lexer prev_dot after earlier raw non-UTF-8 token (no self.src[..start] panic)
    let out = parse_bytes(b"SELECT '\xff\xfe' FROM t WHERE t.select = 1", &u).unwrap();
    assert_eq!(out.stmts.len(), 1);

    // B3: GROUP_CONCAT SEPARATOR '\xff' preserves Datum::RawBytes
    let out = parse_bytes(b"SELECT GROUP_CONCAT(x SEPARATOR '\xff')", &u).unwrap();
    if let Expr::Aggregate(agg) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        let sep = agg.args.last().unwrap();
        assert!(matches!(sep, Expr::Value(v) if v.datum == Datum::RawBytes(vec![0xff])));
    } else {
        panic!("expected Aggregate");
    }

    // B3: JSON -> under GBK converts path via convert2_connection
    let out = parse_bytes(b"SELECT j->'$.\xd6\xd0\xce\xc4' FROM t", &g).unwrap();
    if let Expr::FuncCall(fc) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert!(matches!(&fc.args[1], Expr::Value(v) if v.datum == Datum::Str("$.中文".into())));
    } else {
        panic!("expected FuncCall");
    }

    // B3: adjacent string concat preserves first literal's raw byte length in projection_offset
    let out = parse_bytes(b"SELECT '\xff' 'a'", &u).unwrap();
    if let Expr::Value(v) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert_eq!(v.datum, Datum::RawBytes(vec![0xff, b'a']));
        assert_eq!(v.projection_offset, 1);
    } else {
        panic!("expected Value");
    }

    // B3: stringLit column alias carries raw_name
    let out = parse_bytes(b"SELECT 1 AS 'a\xffb'", &u).unwrap();
    let f = first_select_field(&out.stmts[0]);
    assert_eq!(f.as_name.o, "a\u{FFFD}b");
    assert_eq!(f.as_name_raw.as_deref(), Some(b"a\xffb".as_slice()));

    // B3: @ variables with non-UTF-8 / GBK quoted names do not panic
    assert!(parse_bytes(b"SELECT @'\xff\xfe'", &u).is_ok());
    assert!(parse_bytes(b"SELECT @`\x81\x60`", &g).is_ok());

    // Digester normalize_bytes / normalize_keep_hint_bytes on non-UTF-8 SQL and unclosed comments
    // (Go startWithSlash returns (0, start, "") on unterminated comments, leaving a trailing space).
    assert_eq!(normalize_bytes(b"SELECT '\xff\xfe'", "ON"), "select ?");
    assert_eq!(normalize_bytes(b"SELECT /* unclosed", "ON"), "select ");
    assert_eq!(
        normalize_keep_hint_bytes(b"SELECT /*+ USE_INDEX(t, k) */ '\xff\xfe'"),
        "select /*+ use_index(t, k) */ ?"
    );
    assert_eq!(normalize_keep_hint_bytes(b"SELECT /*+ unclosed"), "select ");

    // Charset name normalization ("UTF8MB3" -> "utf8", "GBK" -> "gbk")
    let upper_gbk = opts("GBK", "UTF8MB3", "", strict());
    let out = parse_bytes(b"SELECT '\xd6\xd0\xce\xc4'", &upper_gbk).unwrap();
    assert_eq!(
        first_select_arg_datum(&out.stmts[0]),
        &Datum::Str("中文".into())
    );
    if let Expr::Value(v) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert_eq!(v.charset, "utf8");
        // Empty collation_connection unconditionally falls back to "utf8mb4_bin" (Go yy_parser.go:470-477).
        assert_eq!(v.collate, "utf8mb4_bin");
    }
}

#[test]
fn like_escape_preserves_single_non_utf8_byte() {
    // B1: 1-byte non-UTF-8 ESCAPE under utf8mb4 fast path and latin1 must not expand via U+FFFD
    // to 3 bytes (which would falsely fail `spec.escape.len() > 1`) and must preserve the byte.
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());
    let out = parse_bytes(
        b"SELECT _binary '\xffa' LIKE _binary '\xff%' ESCAPE '\xff'",
        &u,
    )
    .expect("1-byte non-UTF-8 ESCAPE under utf8mb4 must succeed");
    if let Expr::PatternLike(pl) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert_eq!(pl.escape, 0xff);
        assert!(pl.escape_explicit);
    } else {
        panic!("expected PatternLike");
    }

    let l = opts("latin1", "latin1", "latin1_bin", strict());
    let out = parse_bytes(b"SELECT a LIKE b ESCAPE '\xe9'", &l)
        .expect("1-byte non-UTF-8 ESCAPE under latin1 must succeed");
    if let Expr::PatternLike(pl) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert_eq!(pl.escape, 0xe9);
        assert!(pl.escape_explicit);
    } else {
        panic!("expected PatternLike");
    }

    // 2-byte ESCAPE still fails with "Incorrect arguments to ESCAPE".
    let err = parse_bytes(b"SELECT a LIKE b ESCAPE '\xe9\x80'", &l).unwrap_err();
    assert!(
        matches!(err, ParseError::Semantic(ref d) if d.code == 1210 && d.msg == "Incorrect arguments to ESCAPE"),
        "expected ESCAPE error, got {err:?}"
    );
}

#[test]
fn deferred_lex_error_preserves_earlier_1300_and_syntax_error_order() {
    // S1 (Lucky): in strict mode, an earlier invalid-charset 1300 token must beat a later
    // unterminated string/ident lex error, matching Go's pull-based Scanner.Lex().
    let g = opts("gbk", "gbk", "gbk_chinese_ci", strict());
    let err = parse_bytes(b"SELECT 'a\x81'b' AS c", &g).unwrap_err();
    assert!(
        matches!(err, ParseError::Semantic(ref d) if d.code == 1300),
        "expected 1300 before later lex error, got {err:?}"
    );

    let a = opts("ascii", "ascii", "ascii_bin", strict());
    // Unterminated backtick after invalid ascii literal: 1300 must beat later lex error.
    let err = parse_bytes(b"SELECT _binary'\x81`' AS `\x81", &a).unwrap_err();
    assert!(
        matches!(err, ParseError::Semantic(ref d) if d.code == 1300),
        "expected 1300 before later lex error, got {err:?}"
    );

    // P3 (Lucky): an earlier syntax error must beat a later unterminated string literal.
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());
    let err = parse_bytes(b"SELECT ,'abc", &u).unwrap_err();
    assert!(
        matches!(err, ParseError::Syntax { pos: 7, ref near, .. } if near == ","),
        "expected Syntax at ',' (pos 7), got {err:?}"
    );

    // When no earlier error occurs, the deferred LexError still surfaces as ParseError::Lex.
    let err = parse_bytes(b"SELECT 'unterminated", &u).unwrap_err();
    assert!(
        matches!(err, ParseError::Lex { .. }),
        "expected Lex error, got {err:?}"
    );
}

#[test]
fn parse_options_collation_canonicalization_and_with_charsets() {
    // M1: empty collation_connection -> "utf8mb4_bin" unconditionally (even under latin1),
    // and uppercase / utf8mb3_* collations canonicalize to lowercase &'static str.
    let latin1_empty_coll = opts("latin1", "latin1", "", strict());
    let out = parse_bytes(b"SELECT 'a'", &latin1_empty_coll).unwrap();
    if let Expr::Value(v) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert_eq!(v.charset, "latin1");
        assert_eq!(v.collate, "utf8mb4_bin");
    } else {
        panic!("expected Value");
    }

    let upper_coll = opts("utf8mb4", "UTF8MB3", "UTF8MB3_BIN", strict());
    let out = parse_bytes(b"SELECT 'a'", &upper_coll).unwrap();
    if let Expr::Value(v) = first_select_field(&out.stmts[0]).expr.as_ref().unwrap() {
        assert_eq!(v.charset, "utf8");
        assert_eq!(v.collate, "utf8_bin");
    } else {
        panic!("expected Value");
    }

    let built = ParseOptions::default().with_charsets("GBK", "UTF8MB3", "UTF8MB4_GENERAL_CI");
    assert_eq!(built.charset_client, "gbk");
    assert_eq!(built.charset_connection, "utf8");
    assert_eq!(built.collation_connection, "utf8mb4_general_ci");
    assert_eq!(
        tidb_parser::normalize_collation_name("UTF8MB3_UNICODE_CI"),
        "utf8_unicode_ci"
    );
}

#[test]
fn issue_670_unterminated_literal_near_trailing_comment_field_text_and_unterminated_comment() {
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());

    // P1: unterminated literals preserve token-start `near` text while keeping EOF `line`/`col`.
    let p1_cases: &[(&[u8], &[u8])] = &[
        (
            b"SELECT 'abc",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near \"'abc\" ",
        ),
        (
            b"SELECT \"abc",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near \"\"abc\" ",
        ),
        (
            b"SELECT `abc",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near \"`abc\" ",
        ),
        (
            b"SELECT x'12",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near \"x'12\" ",
        ),
        (
            b"SELECT b'01",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near \"b'01\" ",
        ),
        (
            b"SELECT @'abc",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 12 near \"@'abc\" ",
        ),
        (
            b"SELECT 'abc\\",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 12 near \"'abc\\\" ",
        ),
        (
            b"SELECT\n'abc",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 2 column 5 near \"'abc\" ",
        ),
        (
            b"SELECT x'zz'",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 9 near \"x'zz'\" ",
        ),
        (
            b"SELECT '\xff\xfe",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 10 near \"'\xff\xfe\" ",
        ),
    ];
    for (sql, expected) in p1_cases {
        let err = parse_bytes(sql, &u).unwrap_err();
        let (code, msg) = format_parse_error_parts_bytes(sql, &err);
        assert_eq!(code, 1064);
        assert_eq!(msg.as_slice(), *expected, "P1 mismatch for {sql:?}");
    }

    // P2: unaliased SelectField text preserves trailing comments up to next token (trimmed of ws).
    let p2_cases: &[(&[u8], &[&[u8]])] = &[
        (b"SELECT 1 -- x\n", &[b"1 -- x"]),
        (b"SELECT 1 -- x", &[b"1 -- x"]),
        (b"SELECT 1 # x\n", &[b"1 # x"]),
        (b"SELECT 1 /* x */", &[b"1 /* x */"]),
        (b"SELECT 1 + 2 -- x\n", &[b"1 + 2 -- x"]),
        (b"SELECT 1 -- x\n, 2 /* y */", &[b"1 -- x", b"2 /* y */"]),
        (b"SELECT 1\n-- x\n, 2", &[b"1\n-- x", b"2"]),
        (b"SELECT 1 -- x\n FROM (SELECT 1) t", &[b"1 -- x"]),
    ];
    for (sql, expected_fields) in p2_cases {
        let out = parse_bytes(sql, &u).unwrap();
        let Stmt::Select(sel) = &out.stmts[0] else {
            panic!("expected Select");
        };
        let actual: Vec<&[u8]> = sel
            .fields
            .fields
            .iter()
            .map(|f| {
                let sp = f.text.expect("field text span");
                &sql[sp.start()..sp.end()]
            })
            .collect();
        assert_eq!(
            actual.as_slice(),
            *expected_fields,
            "P2 mismatch for {sql:?}"
        );
    }

    // P5: unterminated block comment uses Go `mysql.ErrParse` format (`near '<up to 80B>' at line N`).
    let mut long_comment = b"SELECT /* ".to_vec();
    long_comment.extend(std::iter::repeat_n(b'a', 100));
    let mut expected_long =
        b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/* "
            .to_vec();
    expected_long.extend(std::iter::repeat_n(b'a', 77));
    expected_long.extend_from_slice(b"' at line 1");
    let p5_cases: &[(&[u8], &[u8])] = &[
        (
            b"SELECT /*",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/*' at line 1",
        ),
        (
            b"SELECT /* hello",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/* hello' at line 1",
        ),
        (
            b"SELECT /*+ HASH_JOIN(t)",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/*+ HASH_JOIN(t)' at line 1",
        ),
        (
            b"SELECT 1\n/* hello",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/* hello' at line 2",
        ),
        (
            b"SELECT /* a\nb",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/* a\nb' at line 2",
        ),
        (
            b"SELECT /* \xff\xfe",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use near '/* \xff\xfe' at line 1",
        ),
        (&long_comment, &expected_long),
    ];
    for (sql, expected) in p5_cases {
        let err = parse_bytes(sql, &u).unwrap_err();
        let (code, msg) = format_parse_error_parts_bytes(sql, &err);
        assert_eq!(code, 1064);
        assert_eq!(msg.as_slice(), *expected, "P5 mismatch for {sql:?}");
    }
}

#[test]
fn r45_bare_double_at_rejected_with_1064() {
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());

    // R45 (Constitution Art. 9.3, #673, go-bug-fixed): malformed bare `@@` (and scope-only
    // `@@global.` / `@@session.` / `@@local.`) is rejected with 1064 (matching MySQL 8.0) instead
    // of Go TiDB v8.5.8's `startWithAt` fallthrough bug that returns `int(s.r.peek())` without
    // consuming it (turning `SELECT 1@@-2` into `3`, `SELECT 1@@` into `1`, and splitting
    // `SELECT 1@@; SELECT 2` into two result sets).
    for sql in [
        b"SELECT 1@@-2".as_slice(),
        b"SELECT 1@@+2",
        b"SELECT 1@@",
        b"SELECT 1@@global.",
        b"SELECT 1@@session.",
        b"SELECT 1@@local.",
        b"SELECT 1@@; SELECT 2",
        b"SELECT a@@",
        b"SELECT --1@@",
        b"SELECT @@",
    ] {
        let err = parse_bytes(sql, &u).unwrap_err();
        let (code, _) = format_parse_error_parts_bytes(sql, &err);
        assert_eq!(code, 1064, "R45 must reject bare @@ for {sql:?}");
    }
}

#[test]
fn issue_680_short_version_comments_and_unicode_whitespace_field_text() {
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());

    // P6: `/*!` consumes version digits ONLY when all 5 digits are present (Go
    // `Scanner.scanVersionDigits(5, 5)`). Fewer than 5 digits rewind and are scanned as SQL tokens.
    let p6_err_cases: &[(&[u8], &[u8])] = &[
        (
            b"SELECT a /*!1 */",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 13 near \"1 */\" ",
        ),
        (
            b"SELECT 1 /*!1234 */",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 16 near \"1234 */\" ",
        ),
        (
            b"SELECT 1 /*!123456 */",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 18 near \"6 */\" ",
        ),
        (
            b"SELECT /*!12345*/",
            b"You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 17 near \"\" ",
        ),
    ];
    for (sql, expected) in p6_err_cases {
        let err = parse_bytes(sql, &u).unwrap_err();
        let (code, msg) = format_parse_error_parts_bytes(sql, &err);
        assert_eq!(code, 1064);
        assert_eq!(msg.as_slice(), *expected, "P6 error mismatch for {sql:?}");
    }

    let p6_ok_cases: &[(&[u8], &[u8])] = &[
        (b"SELECT /*!1*/", b"1*/"),
        (b"SELECT /*!1 */", b"1 */"),
        (b"SELECT /*!1234*/", b"1234*/"),
        (b"SELECT /*!12345*/ 1", b"1"),
        (b"SELECT /*!123456*/", b"6*/"),
        (b"SELECT /*!00000 1*/", b"1*/"),
        (b"SELECT /*!99999 1*/", b"1*/"),
        (b"SELECT /*! 1*/", b"1*/"),
        (b"SELECT /*!1", b"1"),
        (b"SELECT /*!12345 1", b"1"),
        (b"SELECT 1 /*!12345 */", b"1 /*!12345 */"),
        (b"SELECT /*T!1 */", b"1 */"),
        (b"SELECT /*T!00001 */", b"00001 */"),
    ];
    for (sql, expected_text) in p6_ok_cases {
        let out = parse_bytes(sql, &u).unwrap_or_else(|e| panic!("P6 failed for {sql:?}: {e:?}"));
        let Stmt::Select(sel) = &out.stmts[0] else {
            panic!("expected Select for {sql:?}");
        };
        assert_eq!(sel.fields.fields.len(), 1);
        let sp = sel.fields.fields[0].text.expect("field text span");
        assert_eq!(
            &sql[sp.start()..sp.end()],
            *expected_text,
            "P6 field text mismatch for {sql:?}"
        );
    }

    // Unicode whitespace trimming in unaliased SelectField text (Go `strings.TrimSpace` in
    // `FieldList`, matching all 25 `unicode.IsSpace` code points at BOTH ends and stopping at
    // 4-byte runes or invalid UTF-8). Note: the last field before `FROM` uses `SelectStmtFromTable`
    // (`src[last.offset..from_start]`), which preserves untrimmed leading `last.offset`.
    let ws_cases: &[(&[u8], &[&[u8]])] = &[
        // Trailing ASCII (including \x0b vertical tab and \x0c form feed) and Unicode whitespace.
        (b"SELECT 1\x0b", &[b"1"]),
        (b"SELECT 1\x0c", &[b"1"]),
        (b"SELECT 1 -- x\x0b", &[b"1 -- x"]),
        (b"SELECT 1 -- x\x0c", &[b"1 -- x"]),
        (b"SELECT 1 -- x\xc2\xa0", &[b"1 -- x"]),
        (b"SELECT 1 -- x\xe3\x80\x80", &[b"1 -- x"]),
        (b"SELECT 1 -- x\xc2\x85", &[b"1 -- x"]),
        (b"SELECT 1 -- x\xe2\x80\x83\n", &[b"1 -- x"]),
        (
            b"SELECT 1 -- x\xc2\xa0\n, 2 -- y\xe3\x80\x80",
            &[b"1 -- x", b"2 -- y"],
        ),
        (b"SELECT 1 -- \xff\xc2\xa0", &[b"1 -- \xff"]),
        (b"SELECT 1 -- \xc2\xa0\xff", &[b"1 -- \xc2\xa0\xff"]),
        (b"SELECT 1 -- \xc3\xa9\xc2\xa0", &[b"1 -- \xc3\xa9"]),
        // 4-byte UTF-8 rune (U+1F600) stops trimming cleanly.
        (
            b"SELECT 1 -- \xf0\x9f\x98\x80\xc2\xa0",
            &[b"1 -- \xf0\x9f\x98\x80"],
        ),
        // Leading Unicode whitespace in FieldList is trimmed (Go lexes >= 0x80 as identifier bytes).
        (b"SELECT \xe3\x80\x80b*2, 1 FROM t", &[b"b*2", b"1"]),
        (b"SELECT \xc2\xa0a+1, 1 FROM t", &[b"a+1", b"1"]),
        (b"SELECT 1, \xc2\xa0a+1, 2 FROM t", &[b"1", b"a+1", b"2"]),
        (b"SELECT \xc2\xa0a+1", &[b"a+1"]),
        (b"SELECT \xc2\xa0", &[b""]),
        (
            b"SELECT \xf0\x9f\x98\x80a+1, 1 FROM t",
            &[b"\xf0\x9f\x98\x80a+1", b"1"],
        ),
        (b"SELECT \xffa+1, 1 FROM t", &[b"\xffa+1", b"1"]),
        // Last field before FROM keeps untrimmed leading `last.offset` (`SelectStmtFromTable`).
        (b"SELECT \xc2\xa0a+1 FROM t", &[b"\xc2\xa0a+1"]),
        (
            b"SELECT 1, \xe3\x80\x80b*2 FROM t",
            &[b"1", b"\xe3\x80\x80b*2"],
        ),
    ];
    for (sql, expected_fields) in ws_cases {
        let out = parse_bytes(sql, &u).unwrap();
        let Stmt::Select(sel) = &out.stmts[0] else {
            panic!("expected Select");
        };
        let actual: Vec<&[u8]> = sel
            .fields
            .fields
            .iter()
            .map(|f| {
                let sp = f.text.expect("field text span");
                &sql[sp.start()..sp.end()]
            })
            .collect();
        assert_eq!(
            actual.as_slice(),
            *expected_fields,
            "Unicode TrimSpace mismatch for {sql:?}"
        );
    }
}

#[test]
fn r50_select_from_table_trailing_unicode_space_trimmed_cleanly() {
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());
    let cases: &[(&[u8], &[u8])] = &[
        // 2-byte Go unicode.IsSpace (U+00A0 NBSP, U+0085 NEL): Go endOffset strips only the
        // trailing 0xA0 / 0x85 byte leaving an orphan 0xC2 byte; R50 trims the full code point.
        (b"SELECT a+1 -- c\xc2\xa0\nFROM t", b"a+1 -- c"),
        (b"SELECT a+1 -- c\xc2\x85\nFROM t", b"a+1 -- c"),
        (b"SELECT a+1 # c\xc2\xa0\r\nFROM t", b"a+1 # c"),
        (b"SELECT a+1 -- \xc2\x85\xc2\xa0\t\nFROM t", b"a+1 --"),
        // 3-byte Go unicode.IsSpace (U+2000 EN QUAD, U+3000 IDEOGRAPHIC SPACE) before FROM.
        (b"SELECT a+1 -- c\xe2\x80\x80\nFROM t", b"a+1 -- c"),
        (b"SELECT a+1 -- c\xe3\x80\x80\nFROM t", b"a+1 -- c"),
        // Non-UTF-8 tails and 4-byte runes stop trimming safely without panicking or corrupting bytes.
        (b"SELECT a+1 -- \xff\xc2\xa0\nFROM t", b"a+1 -- \xff"),
        (
            b"SELECT a+1 -- \xc2\xa0\xff\nFROM t",
            b"a+1 -- \xc2\xa0\xff",
        ),
        (
            b"SELECT a+1 -- \xf0\x9f\x98\x80\xc2\xa0\nFROM t",
            b"a+1 -- \xf0\x9f\x98\x80",
        ),
        // Leading `last.offset` stays untrimmed in SelectStmtFromTable while trailing Unicode space trims.
        (
            b"SELECT \xc2\xa0a+1 -- c\xc2\xa0\nFROM t",
            b"\xc2\xa0a+1 -- c",
        ),
    ];
    for (sql, expected) in cases {
        let out = parse_bytes(sql, &u).unwrap();
        let Stmt::Select(sel) = &out.stmts[0] else {
            panic!("expected Select for {sql:?}");
        };
        let sp = sel.fields.fields.last().unwrap().text.expect("field text");
        assert_eq!(
            &sql[sp.start()..sp.end()],
            *expected,
            "R50 SelectStmtFromTable text mismatch for {sql:?}"
        );
    }
}

#[test]
fn aliased_select_field_original_text_matches_go_trim_space() {
    type AliasedField<'a> = (&'a str, &'a [u8]);
    let u = opts("utf8mb4", "utf8mb4", "utf8mb4_bin", strict());
    let cases: &[(&[u8], &[AliasedField<'_>])] = &[
        // Unicode-space identifier alias (`#682` Item 2): Go `strings.TrimSpace` trims trailing
        // `\u{2000}` / `\u{00a0}` from OriginalText() while keeping `as_name`.
        (b"SELECT a \xe2\x80\x80 FROM t", &[("\u{2000}", b"a")]),
        (b"SELECT a AS \xc2\xa0 FROM t", &[("\u{00a0}", b"a AS")]),
        (
            b"SELECT \xe2\x80\x80 \xe2\x80\x80 FROM t",
            &[("\u{2000}", b"")],
        ),
        // Leading Unicode space + trailing comment with Unicode space on aliased SelectField.
        (
            b"SELECT \xe2\x80\x80a AS b -- c\xc2\xa0\n FROM t",
            &[("b", b"a AS b -- c")],
        ),
        // Multiple aliased fields and raw non-UTF-8 string alias.
        (
            b"SELECT a \xc2\xa0, \xe3\x80\x80b \xe2\x80\x80 FROM t",
            &[("\u{00a0}", b"a"), ("\u{2000}", b"b")],
        ),
        (
            b"SELECT 1 AS 'a\xffb'   FROM t",
            &[("a\u{FFFD}b", b"1 AS 'a\xffb'")],
        ),
    ];
    for (sql, expected) in cases {
        let out = parse_bytes(sql, &u).unwrap();
        let Stmt::Select(sel) = &out.stmts[0] else {
            panic!("expected Select for {sql:?}");
        };
        assert_eq!(sel.fields.fields.len(), expected.len(), "for {sql:?}");
        for (f, (exp_alias, exp_text)) in sel.fields.fields.iter().zip(*expected) {
            assert_eq!(f.as_name.o, *exp_alias, "alias mismatch for {sql:?}");
            let sp = f.text.expect("field text");
            assert_eq!(
                &sql[sp.start()..sp.end()],
                *exp_text,
                "aliased text mismatch for {sql:?}"
            );
        }
    }
    // Untrimmed `offset` is preserved even when leading Unicode space is trimmed from `text`.
    let sql = b"SELECT \xe2\x80\x80a AS b FROM t";
    let out = parse_bytes(sql, &u).unwrap();
    let f = first_select_field(&out.stmts[0]);
    assert_eq!(f.offset, 7);
    let sp = f.text.unwrap();
    assert_eq!(&sql[sp.start()..sp.end()], b"a AS b");
}
