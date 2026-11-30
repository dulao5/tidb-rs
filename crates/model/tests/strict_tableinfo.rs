//! Baseline and adversarial tests for `TableInfo::unmarshal_json_strict` (D06.5 Part 2d, `D7 = (a1)`).

use std::path::Path;

use tidb_base::incompatible_metadata::is_strict_json_metadata_error;
use tidb_base::terror;
use tidb_model::TableInfo;

#[test]
fn real_v858_tableinfo_fixtures_pass_strict_decode_with_zero_warnings() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/v8.5.8/real_tableinfo");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read v8.5.8 real_tableinfo fixture dir")
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    files.sort();
    assert_eq!(
        files.len(),
        23,
        "expected 23 real TiDB v8.5.8 JSON fixtures (11 core systables + 12 full-feature tables)"
    );

    for path in files {
        let bytes = std::fs::read(&path).unwrap();
        let mut t = TableInfo::default();
        let warns = t.unmarshal_json_strict(&bytes).unwrap_or_else(|e| {
            panic!("strict decode failed for {}: {e}", path.display());
        });
        assert!(
            warns.is_empty(),
            "expected 0 false-positive warnings for real TiDB v8.5.8 fixture {}, got {warns:?}",
            path.display()
        );
        assert!(
            t.id > 0,
            "fixture {} missing valid table id",
            path.display()
        );
    }
}

#[test]
fn strict_decode_allows_zero_values_and_rejects_nonzero_unknown_fields() {
    let base: serde_json::Value = serde_json::from_slice(include_bytes!(
        "vectors/v8.5.8/real_tableinfo/v858_test_t_full.json"
    ))
    .unwrap();

    // 1. Unknown zero values at top-level and inside nested structs pass with deduplicated warns.
    let mut zero_case = base.clone();
    {
        let obj = zero_case.as_object_mut().unwrap();
        obj.insert("future_null".into(), serde_json::Value::Null);
        obj.insert("future_int".into(), serde_json::json!(0));
        obj.insert("future_float".into(), serde_json::json!(0.0));
        obj.insert("future_str".into(), serde_json::json!(""));
        obj.insert("future_bool".into(), serde_json::json!(false));
        obj.insert("future_arr".into(), serde_json::json!([]));
        obj.insert("future_obj".into(), serde_json::json!({}));
        let cols = obj.get_mut("cols").unwrap().as_array_mut().unwrap();
        for col in cols.iter_mut().take(2) {
            col.as_object_mut()
                .unwrap()
                .insert("future_col_flag".into(), serde_json::json!(false));
            col["type"]
                .as_object_mut()
                .unwrap()
                .insert("FutureTypeExt".into(), serde_json::json!(0));
        }
    }
    let bytes = serde_json::to_vec(&zero_case).unwrap();
    let mut tbl = TableInfo::default();
    let warns = tbl.unmarshal_json_strict(&bytes).unwrap();
    assert_eq!(tbl.name.l, "t_full");
    assert_eq!(
        warns
            .iter()
            .filter(|w| w.as_str() == "cols.future_col_flag")
            .count(),
        1,
        "repeated unknown zero field across cols must be deduplicated: {warns:?}"
    );
    assert!(warns.contains(&"cols.type.FutureTypeExt".to_owned()));
    assert!(warns.contains(&"future_obj".to_owned()));

    type JsonMutation<'a> = (&'a str, Box<dyn FnOnce(&mut serde_json::Value)>);

    // 2. Unknown non-zero fields fail at top level AND inside nested objects (cols, FieldType,
    // CIStr, index_info, partition, constraint_info, fk_info, ttl_info, view, dependences).
    let nonzero_mutations: Vec<JsonMutation<'_>> = vec![
        (
            "v9_feature_flag",
            Box::new(|v| {
                v.as_object_mut()
                    .unwrap()
                    .insert("v9_feature_flag".into(), serde_json::json!(true));
            }),
        ),
        (
            "v9_nonzero_arr",
            Box::new(|v| {
                v.as_object_mut()
                    .unwrap()
                    .insert("v9_nonzero_arr".into(), serde_json::json!([0]));
            }),
        ),
        (
            "v9_nonzero_obj",
            Box::new(|v| {
                v.as_object_mut()
                    .unwrap()
                    .insert("v9_nonzero_obj".into(), serde_json::json!({"k": false}));
            }),
        ),
        (
            "col_extra",
            Box::new(|v| {
                v["cols"][0]
                    .as_object_mut()
                    .unwrap()
                    .insert("col_extra".into(), serde_json::json!(1));
            }),
        ),
        (
            "FtExtra",
            Box::new(|v| {
                v["cols"][0]["type"]
                    .as_object_mut()
                    .unwrap()
                    .insert("FtExtra".into(), serde_json::json!("x"));
            }),
        ),
        (
            "CistrExtra",
            Box::new(|v| {
                v["name"]
                    .as_object_mut()
                    .unwrap()
                    .insert("CistrExtra".into(), serde_json::json!(42));
            }),
        ),
        (
            "idx_extra",
            Box::new(|v| {
                v["index_info"][0]
                    .as_object_mut()
                    .unwrap()
                    .insert("idx_extra".into(), serde_json::json!(true));
            }),
        ),
        (
            "ttl_extra",
            Box::new(|v| {
                v["ttl_info"]
                    .as_object_mut()
                    .unwrap()
                    .insert("ttl_extra".into(), serde_json::json!(10));
            }),
        ),
        (
            "dep_extra",
            Box::new(|v| {
                // In t_full, generated columns have non-null dependences map
                for col in v["cols"].as_array_mut().unwrap() {
                    if let Some(deps) = col.get_mut("dependences").and_then(|d| d.as_object_mut())
                        && let Some((_, entry)) = deps.iter_mut().next()
                    {
                        entry
                            .as_object_mut()
                            .unwrap()
                            .insert("dep_extra".into(), serde_json::json!(1));
                        return;
                    }
                }
                panic!("expected at least one column with dependences in t_full fixture");
            }),
        ),
    ];

    for (field_name, mutate) in nonzero_mutations {
        let mut mutated = base.clone();
        mutate(&mut mutated);
        let bytes = serde_json::to_vec(&mutated).unwrap();

        // Lenient path continues ignoring unknown fields.
        let mut lenient = TableInfo::default();
        lenient
            .unmarshal_json(&bytes)
            .unwrap_or_else(|e| panic!("lenient decode should ignore {field_name}: {e}"));

        // Strict path rejects non-zero unknown field and still preserves base identity fields.
        let mut strict = TableInfo::default();
        let err = strict
            .unmarshal_json_strict(&bytes)
            .expect_err("strict decode must reject non-zero unknown field");
        assert!(is_strict_json_metadata_error(&err), "{err}");
        assert_eq!(terror::to_sql_error(&err).code, 1105);
        assert!(
            err.to_string().contains(field_name),
            "error should name '{field_name}': {err}"
        );
        assert_eq!(strict.id, 117);
        assert_eq!(strict.name.l, "t_full");
    }
}

#[test]
fn strict_decode_rejects_nonzero_unknown_fields_in_partition_and_view() {
    let mut part: serde_json::Value = serde_json::from_slice(include_bytes!(
        "vectors/v8.5.8/real_tableinfo/v858_test_t_part.json"
    ))
    .unwrap();
    part["partition"]
        .as_object_mut()
        .unwrap()
        .insert("part_ext".into(), serde_json::json!("v9"));
    let mut t = TableInfo::default();
    let err = t
        .unmarshal_json_strict(&serde_json::to_vec(&part).unwrap())
        .unwrap_err();
    assert!(err.to_string().contains("part_ext"), "{err}");

    let mut view: serde_json::Value = serde_json::from_slice(include_bytes!(
        "vectors/v8.5.8/real_tableinfo/v858_test_v_full.json"
    ))
    .unwrap();
    view["view"]["view_definer"]
        .as_object_mut()
        .unwrap()
        .insert("NewDefinerAttr".into(), serde_json::json!(true));
    let mut tv = TableInfo::default();
    let err = tv
        .unmarshal_json_strict(&serde_json::to_vec(&view).unwrap())
        .unwrap_err();
    assert!(err.to_string().contains("NewDefinerAttr"), "{err}");

    // Negative strict-JSON tests for PolicyRefInfo.name (table-level AND partition.definitions[]).
    let placement_base: serde_json::Value = serde_json::from_slice(include_bytes!(
        "vectors/v8.5.8/real_tableinfo/v858_test_t_placement.json"
    ))
    .unwrap();

    let mut tbl_policy = placement_base.clone();
    tbl_policy["policy_ref_info"]["name"]
        .as_object_mut()
        .unwrap()
        .insert("TablePolicyExt".into(), serde_json::json!(1));
    let mut tp = TableInfo::default();
    let err = tp
        .unmarshal_json_strict(&serde_json::to_vec(&tbl_policy).unwrap())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("policy_ref_info.name.TablePolicyExt"),
        "{err}"
    );

    let mut part_policy = placement_base;
    part_policy["partition"]["definitions"][0]["policy_ref_info"]["name"]
        .as_object_mut()
        .unwrap()
        .insert("PartPolicyExt".into(), serde_json::json!("v9"));
    let mut pp = TableInfo::default();
    let err = pp
        .unmarshal_json_strict(&serde_json::to_vec(&part_policy).unwrap())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("partition.definitions.policy_ref_info.name.PartPolicyExt"),
        "{err}"
    );
}

#[test]
fn strict_decode_checks_stats_options_column_list_leaf_cistr() {
    let mut t = TableInfo {
        id: 201,
        name: tidb_parser::model::CIStr::new("t_stats"),
        version: 5,
        stats_options: Some(Box::new(tidb_model::StatsOptions {
            column_list: Some(vec![tidb_parser::model::CIStr::new("a")]),
            ..Default::default()
        })),
        ..Default::default()
    };
    let mut v: serde_json::Value = serde_json::from_str(&t.marshal_json().unwrap()).unwrap();
    v["stats_options"]["column_list"][0]
        .as_object_mut()
        .unwrap()
        .insert("StatsColExt".into(), serde_json::json!(true));
    let err = t
        .unmarshal_json_strict(&serde_json::to_vec(&v).unwrap())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("stats_options.column_list.StatsColExt"),
        "{err}"
    );
}
