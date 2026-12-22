//! Differential Equivalence Oracle for `tidb_model::validate_table_info_json_zero_ast`
//! (`specs/D06.3-infoschema/part2-560-spec.md` §7.2 #4 & §8.2).
//!
//! Ground truth: [`TableInfo::unmarshal_json_strict`] and Go's `NameExtractRegexp`
//! (`pkg/meta/meta.go:1181,1214`: leftmost `"O":"([^"\\]*(?:\\.[^"\\]*)*)",` match).
//!
//! Soundness invariant asserted on every single corpus & mutated input:
//!   `validate_table_info_json_zero_ast(bytes) == Some(hdr)`
//!     => `ti.unmarshal_json_strict(bytes) == Ok(vec![])` (zero unknown fields, zero or non-zero)
//!        && `ti.version <= TableInfoVersion5`
//!        && `(hdr.id, hdr.name_o, hdr.version) == (ti.id, ti.name.o, ti.version)`
//!        && `go_name_regex(bytes) == Some(hdr.name_o.as_bytes())`

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_base::mysql;
use tidb_model::{
    AnyValue, ChangeStateInfo, ColumnInfo, ConstraintInfo, ExchangePartitionInfo, FKInfo,
    IndexColumn, IndexInfo, PartitionDefinition, PartitionInfo, PartitionState, PolicyRefInfo,
    SequenceInfo, SessionInfo, SoftdeleteInfo, StatePublic, StatsOptions, TTLInfo,
    TableAffinityInfo, TableInfo, TableInfoVersion5, TableLockInfo, TiFlashReplicaInfo,
    UpdateIndexInfo, VectorIndexInfo, ViewInfo, validate_table_info_json_zero_ast,
};
use tidb_parser::auth::UserIdentity;
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;

/// Exact matcher for Go's `NameExtractRegexp`: leftmost `"O":"([^"\\]*(?:\\.[^"\\]*)*)",` match
/// across the whole document (`pkg/meta/meta.go:1181,1214`).
fn go_name_regex(b: &[u8]) -> Option<Vec<u8>> {
    let pat = br#""O":""#;
    let mut s = 0;
    while s + pat.len() <= b.len() {
        if &b[s..s + pat.len()] == pat {
            let mut i = s + pat.len();
            let start = i;
            let mut ok = false;
            loop {
                match b.get(i) {
                    None => break,
                    Some(b'"') => {
                        ok = b.get(i + 1) == Some(&b',');
                        break;
                    }
                    Some(b'\\') => {
                        if i + 1 >= b.len() {
                            break;
                        }
                        i += 2;
                    }
                    Some(_) => i += 1,
                }
            }
            if ok {
                return Some(b[start..i].to_vec());
            }
        }
        s += 1;
    }
    None
}

fn assert_soundness(bytes: &[u8], label: &str) -> bool {
    let stage1 = validate_table_info_json_zero_ast(bytes);
    if let Some(hdr) = stage1 {
        let mut ti = TableInfo::default();
        let warns = ti.unmarshal_json_strict(bytes).unwrap_or_else(|e| {
            panic!(
                "SOUNDNESS VIOLATION [{label}]: Stage 1 accepted ({hdr:?}) but Stage 2 rejected: {e}\njson={}",
                String::from_utf8_lossy(bytes)
            )
        });
        assert!(
            warns.is_empty(),
            "SOUNDNESS VIOLATION [{label}]: Stage 1 accepted ({hdr:?}) but Stage 2 reported unknown zero-value field(s): {warns:?}\njson={}",
            String::from_utf8_lossy(bytes)
        );
        assert!(
            ti.version <= TableInfoVersion5,
            "SOUNDNESS VIOLATION [{label}]: Stage 1 accepted version {} > {}",
            ti.version,
            TableInfoVersion5
        );
        assert_eq!(
            (hdr.id, hdr.name_o.as_str(), hdr.version),
            (ti.id, ti.name.o.as_str(), ti.version),
            "SOUNDNESS VIOLATION [{label}]: extracted tuple mismatch\njson={}",
            String::from_utf8_lossy(bytes)
        );
        let rx = go_name_regex(bytes);
        assert_eq!(
            rx.as_deref(),
            Some(hdr.name_o.as_bytes()),
            "SOUNDNESS VIOLATION [{label}]: Go NameExtractRegexp mismatch (regex={:?}, hdr={:?})\njson={}",
            rx.as_ref().map(|v| String::from_utf8_lossy(v)),
            hdr.name_o,
            String::from_utf8_lossy(bytes)
        );
        true
    } else {
        false
    }
}

fn rich_normal_table() -> TableInfo {
    let mut ft1 = FieldType::new(mysql::TypeLonglong);
    ft1.set_flen(20);
    ft1.set_charset("binary");
    ft1.set_collate("binary");

    let mut ft2 = FieldType::new(mysql::TypeVarchar);
    ft2.set_flen(64);
    ft2.set_charset("utf8mb4");
    ft2.set_collate("utf8mb4_bin");
    ft2.set_elems(Some(vec![b"a".to_vec(), b"b".to_vec()]));
    ft2.set_elem_with_is_binary_lit(1, b"b".to_vec(), true);

    let mut dep = BTreeMap::new();
    dep.insert("c1".to_owned(), ());

    let col1 = ColumnInfo {
        id: 1,
        name: CIStr::new("Id"),
        offset: 0,
        origin_default_value: AnyValue::GoString(b"0".to_vec()),
        default_value: AnyValue::GoString(b"0".to_vec()),
        field_type: ft1.clone(),
        state: StatePublic,
        comment: "pk \"quoted\" \\ line\nend".to_owned(),
        change_state_info: Some(Box::new(ChangeStateInfo {
            dependency_column_offset: 0,
        })),
        version: 2,
        ..Default::default()
    };
    let col2 = ColumnInfo {
        id: 2,
        name: CIStr::new("val"),
        offset: 1,
        field_type: ft2.clone(),
        changing_field_type: Some(Box::new(ft1)),
        dependences: Some(Box::new(dep)),
        state: StatePublic,
        ..Default::default()
    };
    let idx = IndexInfo {
        id: 1,
        name: CIStr::new("idx_val"),
        table: CIStr::new("RichTable"),
        columns: Some(vec![IndexColumn {
            name: CIStr::new("val"),
            offset: 1,
            length: 32,
            use_changing_type: false,
        }]),
        affect_column: Some(vec![IndexColumn {
            name: CIStr::new("Id"),
            offset: 0,
            length: -1,
            use_changing_type: false,
        }]),
        vector_info: Some(Box::new(VectorIndexInfo {
            dimension: 128,
            ..Default::default()
        })),
        state: StatePublic,
        ..Default::default()
    };
    let constraint = ConstraintInfo {
        id: 1,
        name: CIStr::new("chk_1"),
        table: CIStr::new("RichTable"),
        constraint_cols: Some(vec![CIStr::new("Id")]),
        enforced: true,
        expr_string: "Id > 0".to_owned(),
        state: StatePublic,
        ..Default::default()
    };
    TableInfo {
        id: 42,
        name: CIStr::new("RichTable"),
        charset: "utf8mb4".to_owned(),
        collate: "utf8mb4_bin".to_owned(),
        columns: Some(vec![Arc::new(col1), Arc::new(col2)]),
        indices: Some(vec![Arc::new(idx)]),
        constraints: Some(vec![constraint]),
        state: StatePublic,
        pk_is_handle: true,
        max_column_id: 2,
        max_index_id: 1,
        max_constraint_id: 1,
        version: TableInfoVersion5,
        ..Default::default()
    }
}

fn rich_full_optional_table() -> TableInfo {
    let mut t = rich_normal_table();
    t.id = 99;
    t.name = CIStr::new("FullOpts");
    t.foreign_keys = Some(vec![FKInfo {
        id: 1,
        name: CIStr::new("fk_1"),
        ref_schema: CIStr::new("test"),
        ref_table: CIStr::new("parent"),
        ref_cols: Some(vec![CIStr::new("id")]),
        cols: Some(vec![CIStr::new("Id")]),
        state: StatePublic,
        version: 1,
        ..Default::default()
    }]);
    let mut changed = BTreeMap::new();
    changed.insert(1i64, true);
    changed.insert(-2i64, false);
    t.partition = Some(Box::new(PartitionInfo {
        expr: "`Id`".to_owned(),
        columns: Some(vec![CIStr::new("Id")]),
        enable: true,
        definitions: Some(vec![PartitionDefinition {
            id: 1001,
            name: CIStr::new("p0"),
            less_than: Some(vec!["100".to_owned()]),
            in_values: Some(vec![Some(vec!["1".to_owned(), "2".to_owned()])]),
            placement_policy_ref: Some(Box::new(PolicyRefInfo {
                id: 7,
                name: CIStr::new("pol_p0"),
            })),
            comment: "part".to_owned(),
        }]),
        adding_definitions: Some(vec![PartitionDefinition {
            id: 1002,
            name: CIStr::new("p1"),
            ..Default::default()
        }]),
        dropping_definitions: Some(vec![PartitionDefinition {
            id: 1003,
            name: CIStr::new("p2"),
            ..Default::default()
        }]),
        new_partition_ids: Some(vec![1002]),
        original_partition_ids_order: Some(vec![1001]),
        states: Some(vec![PartitionState {
            id: 1001,
            state: StatePublic,
        }]),
        num: 1,
        ddl_columns: Some(vec![CIStr::new("Id")]),
        ddl_update_indexes: Some(vec![UpdateIndexInfo {
            index_name: "idx_val".to_owned(),
            global: true,
        }]),
        ddl_changed_index: Some(changed),
        ..Default::default()
    }));
    t.view = Some(Box::new(ViewInfo {
        definer: Some(Box::new(UserIdentity {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            current_user: false,
            auth_username: "root".to_owned(),
            auth_hostname: "%".to_owned(),
            auth_plugin: "mysql_native_password".to_owned(),
        })),
        select_stmt: "select 1".to_owned(),
        cols: Some(vec![CIStr::new("c1")]),
        ..Default::default()
    }));
    t.sequence = Some(Box::new(SequenceInfo {
        start: 1,
        cache: true,
        cycle: false,
        min_value: 1,
        max_value: 1000,
        increment: 1,
        cache_value: 100,
        comment: "seq".to_owned(),
    }));
    t.lock = Some(Box::new(TableLockInfo {
        sessions: Some(vec![SessionInfo {
            server_id: "srv1".to_owned(),
            session_id: 77,
        }]),
        ts: 12345,
        ..Default::default()
    }));
    t.tiflash_replica = Some(Box::new(TiFlashReplicaInfo {
        count: 1,
        location_labels: Some(vec!["zone".to_owned()]),
        available: true,
        available_partition_ids: Some(vec![1001]),
    }));
    t.placement_policy_ref = Some(Box::new(PolicyRefInfo {
        id: 8,
        name: CIStr::new("pol_tbl"),
    }));
    t.stats_options = Some(Box::new(StatsOptions {
        auto_recalc: true,
        column_list: Some(vec![CIStr::new("Id")]),
        sample_num: 1000,
        sample_rate: 0.25,
        buckets: 256,
        top_n: 20,
        concurrency: 4,
        ..Default::default()
    }));
    t.exchange_partition_info = Some(Box::new(ExchangePartitionInfo {
        exchange_partition_table_id: 50,
        exchange_partition_def_id: 51,
        xxx_exchange_partition_flag: true,
    }));
    t.ttl_info = Some(Box::new(TTLInfo {
        column_name: CIStr::new("ts"),
        interval_expr_str: "1".to_owned(),
        interval_time_unit: 3,
        enable: true,
        job_interval: "1h".to_owned(),
    }));
    t.affinity = Some(Box::new(TableAffinityInfo {
        level: "table".to_owned(),
    }));
    t.softdelete_info = Some(Box::new(SoftdeleteInfo {
        retention: "1d".to_owned(),
        job_enable: true,
        job_interval: "1h".to_owned(),
    }));
    t
}

/// Injects `"<k>":<val>,` right after the first occurrence of `anchor` in `base`.
fn inject_after(base: &str, anchor: &str, kv: &str) -> String {
    let pos = base
        .find(anchor)
        .unwrap_or_else(|| panic!("anchor `{anchor}` not found in base JSON"));
    let split = pos + anchor.len();
    let mut out = String::with_capacity(base.len() + kv.len() + 1);
    out.push_str(&base[..split]);
    out.push_str(kv);
    out.push(',');
    out.push_str(&base[split..]);
    out
}

#[test]
fn valid_corpus_tables_are_accepted_and_match_strict() {
    for (name, tbl) in [
        ("rich_normal", rich_normal_table()),
        ("rich_full_optional", rich_full_optional_table()),
    ] {
        let json = tbl.marshal_json().unwrap();
        assert!(
            assert_soundness(json.as_bytes(), name),
            "expected valid table `{name}` to be accepted by Stage 1"
        );
    }
}

#[test]
fn unknown_keys_zero_and_nonzero_at_every_level_always_fallback() {
    let base = rich_full_optional_table().marshal_json().unwrap();
    let anchors = [
        ("top_level", "{"),
        ("top_name_cistr", "\"name\":{"),
        ("cols_elem", "\"cols\":[{"),
        ("cols_type", "\"type\":{"),
        ("cols_changing_type", "\"changing_type\":{"),
        ("cols_change_state_info", "\"change_state_info\":{"),
        ("index_info_elem", "\"index_info\":[{"),
        ("index_idx_cols_elem", "\"idx_cols\":[{"),
        ("index_affect_column_elem", "\"affect_column\":[{"),
        ("index_vector_index", "\"vector_index\":{"),
        ("constraint_info_elem", "\"constraint_info\":[{"),
        ("fk_info_elem", "\"fk_info\":[{"),
        ("partition", "\"partition\":{"),
        ("partition_defs_elem", "\"definitions\":[{"),
        ("partition_adding_elem", "\"adding_definitions\":[{"),
        ("partition_dropping_elem", "\"dropping_definitions\":[{"),
        ("partition_states_elem", "\"states\":[{"),
        ("partition_update_idx_elem", "\"ddl_update_indexes\":[{"),
        ("view", "\"view\":{"),
        ("view_definer", "\"view_definer\":{"),
        ("sequence", "\"sequence\":{"),
        ("lock", "\"Lock\":{"),
        ("lock_sessions_elem", "\"Sessions\":[{"),
        ("tiflash_replica", "\"tiflash_replica\":{"),
        ("policy_ref_info", "\"policy_ref_info\":{"),
        ("stats_options", "\"stats_options\":{"),
        ("exchange_partition_info", "\"exchange_partition_info\":{"),
        ("ttl_info", "\"ttl_info\":{"),
        ("affinity", "\"affinity\":{"),
        ("softdelete_info", "\"softdelete_info\":{"),
    ];
    let unknown_vals = [
        ("zero_null", "null"),
        ("zero_int", "0"),
        ("zero_float", "0.0"),
        ("zero_str", "\"\""),
        ("zero_bool", "false"),
        ("zero_arr", "[]"),
        ("zero_obj", "{}"),
        ("nonzero_int", "1"),
        ("nonzero_str", "\"future\""),
        ("nonzero_bool", "true"),
        ("nonzero_arr", "[1]"),
        ("nonzero_obj", "{\"k\":1}"),
    ];
    for (lvl, anchor) in anchors {
        for (vname, val) in unknown_vals {
            let mutated = inject_after(&base, anchor, &format!("\"future_unknown_field\":{val}"));
            let accepted = assert_soundness(mutated.as_bytes(), &format!("{lvl}/{vname}"));
            assert!(
                !accepted,
                "Stage 1 MUST NOT accept unknown key at {lvl}/{vname}"
            );
        }
    }
}

#[test]
fn case_folding_escapes_non_ascii_and_duplicate_keys() {
    let base = rich_normal_table().marshal_json().unwrap();

    // Case-folded known keys (excluding top-level `"name"`, which stays canonical for regex parity)
    let folded = base
        .replace("\"charset\":", "\"CHARSET\":")
        .replace("\"pk_is_handle\":", "\"Pk_Is_Handle\":")
        .replace("\"version\":", "\"VERSION\":")
        .replace("\"Tp\":", "\"tp\":");
    assert!(
        assert_soundness(folded.as_bytes(), "ascii_case_folded_keys"),
        "Stage 1 should accept unambiguous ASCII case-folded keys"
    );

    // Escaped key names (`\u0069d`, `\u004f`) must ALWAYS fall back.
    for (label, bad) in [
        ("escaped_id", base.replacen("\"id\":", "\"\\u0069d\":", 1)),
        (
            "escaped_cistr_o",
            base.replacen("\"O\":", "\"\\u004f\":", 1),
        ),
        (
            "non_ascii_kelvin",
            base.replacen("\"pk_is_handle\":", "\"p\u{212a}_is_handle\":", 1),
        ),
        (
            "non_ascii_long_s",
            base.replacen("\"state\":", "\"\u{017f}tate\":", 1),
        ),
    ] {
        assert!(
            !assert_soundness(bad.as_bytes(), label),
            "{label} must fall back to Stage 2"
        );
    }

    // Duplicate & case-colliding duplicate keys must ALWAYS fall back.
    for (label, bad) in [
        (
            "dup_version_exact",
            inject_after(&base, "{", "\"version\":6"),
        ),
        (
            "dup_version_folded",
            inject_after(&base, "{", "\"VERSION\":6"),
        ),
        (
            "dup_cistr_o",
            inject_after(&base, "\"name\":{", "\"o\":\"Evil\""),
        ),
        (
            "dup_col_id",
            inject_after(&base, "\"cols\":[{", "\"ID\":99"),
        ),
    ] {
        assert!(
            !assert_soundness(bad.as_bytes(), label),
            "{label} must fall back to Stage 2"
        );
    }

    // Reordered top-level keys where `cols` appears before `name` must fall back.
    let cols_before_name =
        r#"{"id":7,"cols":[{"id":1,"name":{"O":"c1","L":"c1"}}],"name":{"O":"t1","L":"t1"}}"#;
    assert!(!assert_soundness(
        cols_before_name.as_bytes(),
        "cols_before_name"
    ));

    // Version > 5 must fall back.
    let v6 = base.replace("\"version\":5", "\"version\":6");
    assert!(!assert_soundness(v6.as_bytes(), "version_6"));

    // Top-level null / id == 0 / empty name must fall back.
    for (label, sample) in [
        ("top_null", "null"),
        ("empty_obj", "{}"),
        ("id_zero", r#"{"id":0,"name":{"O":"t","L":"t"}}"#),
        ("empty_name_o", r#"{"id":1,"name":{"O":"","L":""}}"#),
        ("single_string_name", r#"{"id":1,"name":"t1"}"#),
        ("name_l_before_o", r#"{"id":1,"name":{"L":"t1","O":"T1"}}"#),
    ] {
        assert!(
            !assert_soundness(sample.as_bytes(), label),
            "{label} must fall back to Stage 2"
        );
    }
}

#[test]
fn scalar_type_width_and_special_field_mutations() {
    // Scalar width & type violations must ALWAYS fall back (and pass soundness).
    let cases = [
        (
            "u8_overflow_state",
            r#"{"id":1,"name":{"O":"t","L":"t"},"state":256}"#,
            false,
        ),
        (
            "u8_negative_state",
            r#"{"id":1,"name":{"O":"t","L":"t"},"state":-1}"#,
            false,
        ),
        (
            "u16_overflow_version",
            r#"{"id":1,"name":{"O":"t","L":"t"},"version":65536}"#,
            false,
        ),
        (
            "i64_overflow_id",
            r#"{"id":9223372036854775808,"name":{"O":"t","L":"t"}}"#,
            false,
        ),
        (
            "int_float_literal",
            r#"{"id":1,"name":{"O":"t","L":"t"},"max_col_id":1.0}"#,
            false,
        ),
        (
            "int_sci_literal",
            r#"{"id":1,"name":{"O":"t","L":"t"},"max_col_id":1e2}"#,
            false,
        ),
        (
            "int_leading_plus",
            r#"{"id":1,"name":{"O":"t","L":"t"},"max_col_id":+1}"#,
            false,
        ),
        (
            "int_leading_zero",
            r#"{"id":1,"name":{"O":"t","L":"t"},"max_col_id":01}"#,
            false,
        ),
        (
            "int_as_string",
            r#"{"id":1,"name":{"O":"t","L":"t"},"max_col_id":"1"}"#,
            false,
        ),
        (
            "bool_as_int",
            r#"{"id":1,"name":{"O":"t","L":"t"},"pk_is_handle":1}"#,
            false,
        ),
        (
            "str_as_int",
            r#"{"id":1,"name":{"O":"t","L":"t"},"charset":123}"#,
            false,
        ),
        (
            "f64_overflow_sample_rate",
            r#"{"id":1,"name":{"O":"t","L":"t"},"stats_options":{"sample_rate":1e309}}"#,
            false,
        ),
        // Free-form AnyValue (`default` / `origin_default`) with deep unknown nested keys: ACCEPT!
        (
            "any_nested_unknown_ok",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"default":{"arbitrary_nested":123,"arr":[true,null,"s",1.5]},"origin_default":{"x":{"y":2}}}]}"#,
            true,
        ),
        // Free-form AnyValue with `1e309` overflow: FALLBACK!
        (
            "any_overflow_1e309",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"default":1e309}]}"#,
            false,
        ),
        (
            "any_nested_overflow_1e309",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"origin_default":{"nested":[1e309]}}]}"#,
            false,
        ),
        // `dependences`: arbitrary keys with `{}` or `null` ACCEPT; non-empty `{ "k": 1 }` FALLBACK!
        (
            "dependences_valid",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"dependences":{"any_col":{},"other":null}}]}"#,
            true,
        ),
        (
            "dependences_nonempty_val",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"dependences":{"any_col":{"k":1}}}]}"#,
            false,
        ),
        (
            "dependences_bad_val_type",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"dependences":{"any_col":1}}]}"#,
            false,
        ),
        // `origin_default_bit` / `default_bit`: null accepts; any non-null falls back.
        (
            "default_bit_null",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"default_bit":null,"origin_default_bit":null}]}"#,
            true,
        ),
        (
            "default_bit_base64",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"default_bit":"AQID"}]}"#,
            false,
        ),
        (
            "default_bit_u8_arr",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"origin_default_bit":[1,2,3]}]}"#,
            false,
        ),
        (
            "default_bit_overflow_arr",
            r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"default_bit":[256]}]}"#,
            false,
        ),
        // `window_start` / `window_end`: null accepts; non-null falls back.
        (
            "stats_window_null",
            r#"{"id":1,"name":{"O":"t","L":"t"},"stats_options":{"window_start":null,"window_end":null}}"#,
            true,
        ),
        (
            "stats_window_rfc3339",
            r#"{"id":1,"name":{"O":"t","L":"t"},"stats_options":{"window_start":"2026-01-01T00:00:00Z"}}"#,
            false,
        ),
        // `ddl_changed_index`: valid i64 keys (with optional leading `+`/`-`) accept; invalid fall back.
        (
            "ddl_changed_index_valid",
            r#"{"id":1,"name":{"O":"t","L":"t"},"partition":{"ddl_changed_index":{"1":true,"-2":false,"+3":null}}}"#,
            true,
        ),
        (
            "ddl_changed_index_bad_key",
            r#"{"id":1,"name":{"O":"t","L":"t"},"partition":{"ddl_changed_index":{"abc":true}}}"#,
            false,
        ),
        (
            "ddl_changed_index_bad_val",
            r#"{"id":1,"name":{"O":"t","L":"t"},"partition":{"ddl_changed_index":{"1":1}}}"#,
            false,
        ),
        // Trailing garbage must fall back.
        (
            "trailing_garbage",
            r#"{"id":1,"name":{"O":"t","L":"t"}} trailing"#,
            false,
        ),
        // Non-canonical top-level `name` without immediate `,` after `"O":"..."` must fall back.
        (
            "name_no_comma_after_o",
            r#"{"id":1,"name":{"O":"t"}}"#,
            false,
        ),
        (
            "name_ws_before_comma_after_o",
            r#"{"id":1,"name":{"O":"t" ,"L":"t"}}"#,
            false,
        ),
        // Boundary integers (`i64::MIN`, `u64::MAX`, `-0`) and lone surrogate in string value.
        (
            "boundary_i64_min_u64_max_neg_zero",
            r#"{"id":1,"name":{"O":"t","L":"t"},"auto_inc_id":-9223372036854775808,"max_col_id":-0,"revision":18446744073709551615,"comment":"\uD800"}"#,
            true,
        ),
    ];

    for (label, json, expect_accept) in cases {
        let got = assert_soundness(json.as_bytes(), label);
        assert_eq!(
            got, expect_accept,
            "case `{label}`: expected stage1 accept={expect_accept}, got {got}"
        );
    }

    // Invalid UTF-8 bytes inside a string value (Go replaces each invalid byte with U+FFFD).
    let mut invalid_utf8_comment = br#"{"id":1,"name":{"O":"t","L":"t"},"comment":""#.to_vec();
    invalid_utf8_comment.extend_from_slice(&[0xFF, 0xFE]);
    invalid_utf8_comment.extend_from_slice(br#""}"#);
    assert!(assert_soundness(
        &invalid_utf8_comment,
        "invalid_utf8_comment"
    ));
}

#[test]
fn seeded_differential_fuzz_oracle_2000_mutations() {
    let bases = [
        rich_normal_table().marshal_json().unwrap().into_bytes(),
        rich_full_optional_table()
            .marshal_json()
            .unwrap()
            .into_bytes(),
        br#"{"id":1,"name":{"O":"T_0","L":"t_0"},"version":5,"fk_info":null,"partition":null}"#
            .to_vec(),
    ];

    // Deterministic xorshift64* PRNG for reproducible CI fuzzing.
    let mut rng = 0xD063_55F0_2026_1222u64;
    let mut next_u64 = || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };

    let interesting_tokens: &[&[u8]] = &[
        b"null",
        b"true",
        b"false",
        b"0",
        b"-1",
        b"256",
        b"65536",
        b"1e2",
        b"1e309",
        b"\"\"",
        b"\"x\"",
        b"[]",
        b"{}",
        b"{\"unk\":1}",
        b"{\"unk\":0}",
        b"\"\\u004f\"",
    ];

    let mut accepted_count = 0usize;
    for iter in 0..2_000 {
        let mut buf = bases[(next_u64() as usize) % bases.len()].clone();
        match (next_u64() as usize) % 7 {
            0 => {
                // Random byte flip
                if !buf.is_empty() {
                    let pos = (next_u64() as usize) % buf.len();
                    buf[pos] ^= (1 + (next_u64() % 255)) as u8;
                }
            }
            1 => {
                // Random truncation
                if buf.len() > 2 {
                    let cut = 1 + (next_u64() as usize) % (buf.len() - 1);
                    buf.truncate(cut);
                }
            }
            2 => {
                // Replace a `":` value token with an interesting token
                let colons: Vec<usize> = buf
                    .windows(2)
                    .enumerate()
                    .filter_map(|(i, w)| (w == b"\":").then_some(i + 2))
                    .collect();
                if !colons.is_empty() {
                    let start = colons[(next_u64() as usize) % colons.len()];
                    let mut end = start;
                    while end < buf.len() && !matches!(buf[end], b',' | b'}' | b']') {
                        end += 1;
                    }
                    let tok = interesting_tokens[(next_u64() as usize) % interesting_tokens.len()];
                    let mut out = Vec::with_capacity(buf.len() + tok.len());
                    out.extend_from_slice(&buf[..start]);
                    out.extend_from_slice(tok);
                    out.extend_from_slice(&buf[end..]);
                    buf = out;
                }
            }
            3 => {
                // Inject a random field after some `{`
                let braces: Vec<usize> = buf
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &b)| (b == b'{').then_some(i + 1))
                    .collect();
                if !braces.is_empty() {
                    let pos = braces[(next_u64() as usize) % braces.len()];
                    let tok = interesting_tokens[(next_u64() as usize) % interesting_tokens.len()];
                    let mut out = Vec::with_capacity(buf.len() + 24);
                    out.extend_from_slice(&buf[..pos]);
                    out.extend_from_slice(b"\"fuzz_k\":");
                    out.extend_from_slice(tok);
                    if buf.get(pos) != Some(&b'}') {
                        out.push(b',');
                    }
                    out.extend_from_slice(&buf[pos..]);
                    buf = out;
                }
            }
            4 => {
                // Toggle ASCII case of a random letter inside a key
                let quotes: Vec<usize> = buf
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &b)| (b == b'"').then_some(i))
                    .collect();
                if quotes.len() >= 2 {
                    let q = (next_u64() as usize) % (quotes.len() - 1);
                    let a = quotes[q] + 1;
                    let b = quotes[q + 1];
                    if a < b {
                        let p = a + (next_u64() as usize) % (b - a);
                        if buf[p].is_ascii_alphabetic() {
                            buf[p] ^= 0x20;
                        }
                    }
                }
            }
            5 => {
                // Deeply nested `default` array (testing recursion cap > 256)
                let depth = 260 + ((next_u64() as usize) % 40);
                let mut s = String::from(
                    r#"{"id":1,"name":{"O":"t","L":"t"},"cols":[{"id":1,"name":{"O":"c","L":"c"},"default":"#,
                );
                for _ in 0..depth {
                    s.push('[');
                }
                s.push('1');
                for _ in 0..depth {
                    s.push(']');
                }
                s.push_str("}]}");
                buf = s.into_bytes();
            }
            _ => {
                // Append whitespace or trailing junk
                let extra = if next_u64() & 1 == 0 {
                    b" \n\t ".as_slice()
                } else {
                    b" {}".as_slice()
                };
                buf.extend_from_slice(extra);
            }
        }
        if assert_soundness(&buf, &format!("fuzz_{iter}")) {
            accepted_count += 1;
        }
    }
    // Sanity check: fuzz corpus exercises both accepts (e.g. trailing whitespace / case toggle)
    // and fallbacks.
    assert!(accepted_count > 0 && accepted_count < 2_000);
}

/// Stacked-mutation fuzz harness (from `#1444` review) exercising full `scan_db_tables_strict`
/// equivalence — strict decode, `version <= 5`, `(id, name_o, version)` match, AND Go's
/// `NameExtractRegexp` leftmost capture — with 1..=3 stacked mutations and feedback corpus growth.
#[test]
fn stacked_mutation_regex_equivalence_fuzz() {
    let mut bases: Vec<Vec<u8>> = vec![
        rich_normal_table().marshal_json().unwrap().into_bytes(),
        rich_full_optional_table()
            .marshal_json()
            .unwrap()
            .into_bytes(),
        br#"{"id":1,"name":{"O":"T_0","L":"t_0"},"version":5,"fk_info":null,"partition":null}"#
            .to_vec(),
        br#"{"id":7,"name":{"O":"Ab","L":"ab"},"charset":"utf8mb4","comment":"x","cols":[{"id":1,"name":{"O":"O","L":"o"},"default":{"O":"evil","L":"e"},"origin_default":"\"O\":\"z\","}],"version":5}"#
            .to_vec(),
    ];
    for base in &bases {
        assert!(
            assert_soundness(base, "stacked_base"),
            "base unexpectedly rejected: {}",
            String::from_utf8_lossy(base)
        );
    }

    let toks: &[&[u8]] = &[
        b"null",
        b"true",
        b"false",
        b"0",
        b"-0",
        b"1",
        b"-1",
        b"255",
        b"256",
        b"65535",
        b"65536",
        b"9223372036854775807",
        b"9223372036854775808",
        b"-9223372036854775808",
        b"-9223372036854775809",
        b"18446744073709551615",
        b"18446744073709551616",
        b"1.0",
        b"1e2",
        b"1E2",
        b"1e309",
        b"-1e309",
        b"0.5",
        b"01",
        b"\"\"",
        b"\"x\"",
        b"\"O\"",
        b"\"\\u0000\"",
        b"\"\\ud800\"",
        b"\"\xff\"",
        b"\"\xc3\xa9\"",
        b"[]",
        b"[null]",
        b"[1]",
        b"[\"a\"]",
        b"[[]]",
        b"{}",
        b"{\"O\":\"q\",\"L\":\"q\"}",
        b"{\"O\":\"q\"}",
        b"{\"o\":\"q\",\"l\":\"q\"}",
        b"{\"unk\":1}",
        b"{\"unk\":0}",
        b"{\"1\":true}",
        b"{\"x\":{}}",
        b"{\"x\":null}",
        b"\"2024-01-01T00:00:00Z\"",
    ];
    let keys: &[&[u8]] = &[
        b"id",
        b"ID",
        b"Id",
        b"name",
        b"NAME",
        b"version",
        b"Version",
        b"cols",
        b"comment",
        b"O",
        b"L",
        b"o",
        b"Tp",
        b"tp",
        b"default",
        b"Default",
        b"dependences",
        b"state",
        b"partition",
        b"view",
        b"x",
        b"",
        b"charset",
        b"auto_inc_id",
        b"is_columnar",
        b"mode",
        b"revision",
        b"Lock",
        b"lock",
    ];

    let mut rng: u64 = std::env::var("STRICT_FAST_FUZZ_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x1444_1444_dead_beef);
    let iters: usize = std::env::var("STRICT_FAST_FUZZ_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20_000);
    let mut next = || -> u64 {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };

    let mut accepted = 0usize;
    for it in 0..iters {
        let bi = (next() as usize) % bases.len();
        let mut buf = bases[bi].clone();
        let nm = 1 + (next() as usize) % 3;
        for _ in 0..nm {
            let pick = |v: &[u8], c: u8| -> Vec<usize> {
                v.iter()
                    .enumerate()
                    .filter_map(|(i, &b)| (b == c).then_some(i))
                    .collect()
            };
            match (next() as usize) % 10 {
                0 => {
                    // Replace a JSON value after `":`
                    let cs: Vec<usize> = buf
                        .windows(2)
                        .enumerate()
                        .filter_map(|(i, w)| (w == b"\":").then_some(i + 2))
                        .collect();
                    if cs.is_empty() {
                        continue;
                    }
                    let s = cs[(next() as usize) % cs.len()];
                    let mut e = s;
                    let mut depth = 0i32;
                    let mut in_str = false;
                    while e < buf.len() {
                        let c = buf[e];
                        if in_str {
                            if c == b'\\' {
                                e += 1;
                            } else if c == b'"' {
                                in_str = false;
                            }
                        } else {
                            match c {
                                b'"' => in_str = true,
                                b'{' | b'[' => depth += 1,
                                b'}' | b']' => {
                                    if depth == 0 {
                                        break;
                                    }
                                    depth -= 1;
                                }
                                b',' if depth == 0 => break,
                                _ => {}
                            }
                        }
                        e += 1;
                    }
                    let t = toks[(next() as usize) % toks.len()];
                    let mut out = buf[..s].to_vec();
                    out.extend_from_slice(t);
                    out.extend_from_slice(&buf[e.min(buf.len())..]);
                    buf = out;
                }
                1 => {
                    // Rename a key
                    let qs = pick(&buf, b'"');
                    if qs.len() < 2 {
                        continue;
                    }
                    let q = (next() as usize) % (qs.len() - 1);
                    let (a, b) = (qs[q] + 1, qs[q + 1]);
                    if buf.get(b + 1) != Some(&b':') {
                        continue;
                    }
                    let k = keys[(next() as usize) % keys.len()];
                    let mut out = buf[..a].to_vec();
                    out.extend_from_slice(k);
                    out.extend_from_slice(&buf[b..]);
                    buf = out;
                }
                2 => {
                    // Insert `"k":tok,` after `{`
                    let bs = pick(&buf, b'{');
                    if bs.is_empty() {
                        continue;
                    }
                    let p = bs[(next() as usize) % bs.len()] + 1;
                    let k = keys[(next() as usize) % keys.len()];
                    let t = toks[(next() as usize) % toks.len()];
                    let mut out = buf[..p].to_vec();
                    out.push(b'"');
                    out.extend_from_slice(k);
                    out.extend_from_slice(b"\":");
                    out.extend_from_slice(t);
                    if buf.get(p) != Some(&b'}') {
                        out.push(b',');
                    }
                    out.extend_from_slice(&buf[p..]);
                    buf = out;
                }
                3 => {
                    // Insert ASCII/control whitespace anywhere
                    let p = (next() as usize) % (buf.len() + 1);
                    let w = [b' ', b'\t', b'\n', b'\r', 0x0b, 0x0c][(next() as usize) % 6];
                    buf.insert(p, w);
                }
                4 => {
                    // Flip a random bit
                    let p = (next() as usize) % buf.len();
                    buf[p] ^= 1 << (next() % 8);
                }
                5 => {
                    // Delete a random byte
                    let p = (next() as usize) % buf.len();
                    buf.remove(p);
                }
                6 => {
                    // Duplicate a byte range
                    let a = (next() as usize) % buf.len();
                    let len = 1 + (next() as usize) % 24;
                    let b = (a + len).min(buf.len());
                    let seg = buf[a..b].to_vec();
                    let p = (next() as usize) % (buf.len() + 1);
                    let mut out = buf[..p].to_vec();
                    out.extend_from_slice(&seg);
                    out.extend_from_slice(&buf[p..]);
                    buf = out;
                }
                7 => {
                    // Escape an ASCII alphanumeric char as `\u00XX`
                    let p = (next() as usize) % buf.len();
                    if buf[p].is_ascii_alphanumeric() {
                        let esc = format!("\\u{:04x}", buf[p]);
                        let mut out = buf[..p].to_vec();
                        out.extend_from_slice(esc.as_bytes());
                        out.extend_from_slice(&buf[p + 1..]);
                        buf = out;
                    }
                }
                8 => {
                    // Toggle ASCII case
                    let p = (next() as usize) % buf.len();
                    if buf[p].is_ascii_alphabetic() {
                        buf[p] ^= 0x20;
                    }
                }
                _ => {
                    // Splice a boundary token anywhere
                    let t = toks[(next() as usize) % toks.len()];
                    let p = (next() as usize) % (buf.len() + 1);
                    let mut out = buf[..p].to_vec();
                    out.extend_from_slice(t);
                    out.extend_from_slice(&buf[p..]);
                    buf = out;
                }
            }
            if buf.is_empty() {
                buf.push(b'{');
            }
        }
        if assert_soundness(&buf, &format!("stacked_{it}")) {
            accepted += 1;
            if bases.len() < 64 && buf.len() < 20_000 {
                bases.push(buf);
            }
        }
    }
    assert!(
        accepted > 0 && accepted < iters,
        "stacked fuzz must exercise both accepts and fallbacks (accepted={accepted}/{iters})"
    );
}
