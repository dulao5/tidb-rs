//! go-file: pkg/util/plancodec/binary_plan_decode.go
//!
//! Binary plan decoder (`DecodeBinaryPlan`) used by `TIDB_DECODE_BINARY_PLAN()` (D08.9 MISC5b-2).

use protobuf::error::WireError;
use protobuf::wire_format::WireType;
use protobuf::{Message as _, ProtobufError};
use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gostd::strconv::format_float;
use tidb_base::texttree::{indent4_child, pretty_identifier};
use tidb_memory::tracker::format_bytes;
use tipb::{
    AccessObject, AccessObject_oneof_access_object, DynamicPartitionAccessObject, ExplainData,
    ExplainOperator, OperatorLabel, StoreType, TaskType,
};

use super::codec::{decompress, planDiscardedDecoded};

const NO_RUNTIME_STATS_TITLE_FIELDS: &[&str] = &[
    "id",
    "estRows",
    "estCost",
    "task",
    "access object",
    "operator info",
];

const FULL_TITLE_FIELDS: &[&str] = &[
    "id",
    "estRows",
    "estCost",
    "actRows",
    "task",
    "access object",
    "execution info",
    "operator info",
    "memory",
    "disk",
];

/// The text of the error that Go's generated `ExplainData.Unmarshal` returns for the same bytes.
/// Go names the message and the field in some errors (a wrong wire type for a known field, a tag
/// with field number 0 or an end group in a nested message), and checks the length of a nested message before it
/// reads the message; the Rust library does neither, so those texts differ.
// glue: Go gets the text from the generated code of tipb (explain.pb.go)
fn unmarshal_error_text(e: &ProtobufError) -> String {
    let end_group = || "proto: ExplainData: wiretype end group for non-group".to_owned();
    match e {
        // Go checks for an end group before it checks the field number.
        ProtobufError::WireError(WireError::IncorrectTag(tag)) if tag & 7 == 4 => end_group(),
        ProtobufError::WireError(WireError::UnexpectedWireType(WireType::WireTypeEndGroup)) => {
            end_group()
        }
        ProtobufError::WireError(WireError::IncorrectTag(tag)) => {
            let wire_type = tag & 7;
            if tag >> 3 == 0 {
                format!("proto: ExplainData: illegal tag 0 (wire type {wire_type})")
            } else {
                format!("proto: illegal wireType {wire_type}")
            }
        }
        ProtobufError::WireError(WireError::UnexpectedEof | WireError::TruncatedMessage) => {
            "unexpected EOF".to_owned()
        }
        ProtobufError::WireError(WireError::IncorrectVarint) => {
            "proto: integer overflow".to_owned()
        }
        _ => e.to_string(),
    }
}

/// DecodeBinaryPlan decodes the binary plan and displays it similar to EXPLAIN ANALYZE statement.
// go: DecodeBinaryPlan L2 (guards nil pb.Main instead of panicking; see #1177)
pub fn decode_binary_plan(binary_plan: &str) -> Result<String, Error> {
    let proto_bytes = decompress(binary_plan)?;
    let mut pb = ExplainData::new();
    pb.merge_from_bytes(&proto_bytes)
        .map_err(|e| errors::new(unmarshal_error_text(&e)))?;
    if pb.get_discarded_due_to_too_long() {
        return Ok(planDiscardedDecoded.to_owned());
    }
    // 1. decode the protobuf into strings
    let has_runtime_stats = pb.get_with_runtime_stats();
    let mut rows = Vec::new();
    // Guard empty ExplainData (nil pb.Main): Go panics on nil deref; return "" cleanly (#1177).
    if let Some(main) = pb.main.as_ref() {
        rows = decode_binary_operator(main, "", true, has_runtime_stats, rows);
    }
    for cte in pb.get_ctes() {
        rows = decode_binary_operator(cte, "", true, has_runtime_stats, rows);
    }
    if rows.is_empty() {
        return Ok(String::new());
    }

    // 2. calculate the max length of each column and the total length
    // Because the text tree part of the "id" column contains characters that consist of multiple bytes, we need the
    // lengths calculated in bytes and runes both. Length in bytes is for preallocating memory. Length in runes is
    // for padding space to align the content.
    let (rune_max_lens, byte_max_lens) = calculate_max_field_lens(&rows, has_runtime_stats);
    let mut single_row_len = 0usize;
    for field_len in &byte_max_lens {
        single_row_len += *field_len;
        // every field begins with "| " and ends with " "
        single_row_len += 3;
    }
    // every row ends with " |\n"
    single_row_len += 3;
    // length for a row * (row count + 1(for title row))
    let total_bytes = single_row_len * (rows.len() + 1) + 1;

    // 3. format the strings and get the final result
    let mut b = String::with_capacity(total_bytes);
    let title_fields = if has_runtime_stats {
        FULL_TITLE_FIELDS
    } else {
        NO_RUNTIME_STATS_TITLE_FIELDS
    };
    b.push('\n');
    for (i, str_val) in title_fields.iter().enumerate() {
        b.push_str("| ");
        b.push_str(str_val);
        let rune_len = str_val.chars().count();
        if rune_len < rune_max_lens[i] {
            for _ in 0..(rune_max_lens[i] - rune_len) {
                b.push(' ');
            }
        }
        b.push(' ');
        if i == title_fields.len() - 1 {
            b.push_str(" |\n");
        }
    }
    for row in &rows {
        for (i, str_val) in row.iter().enumerate() {
            b.push_str("| ");
            b.push_str(str_val);
            let rune_len = str_val.chars().count();
            if rune_len < rune_max_lens[i] {
                for _ in 0..(rune_max_lens[i] - rune_len) {
                    b.push(' ');
                }
            }
            b.push(' ');
            if i == title_fields.len() - 1 {
                b.push_str(" |\n");
            }
        }
    }
    Ok(b)
}

// go: calculateMaxFieldLens L1
fn calculate_max_field_lens(
    rows: &[Vec<String>],
    has_runtime_stats: bool,
) -> (Vec<usize>, Vec<usize>) {
    let cols = rows[0].len();
    let mut rune_lens = vec![0usize; cols];
    let mut byte_lens = vec![0usize; cols];
    for row in rows {
        for (i, field) in row.iter().enumerate() {
            let rlen = field.chars().count();
            if rune_lens[i] < rlen {
                rune_lens[i] = rlen;
            }
            if byte_lens[i] < field.len() {
                byte_lens[i] = field.len();
            }
        }
    }
    let title_fields = if has_runtime_stats {
        FULL_TITLE_FIELDS
    } else {
        NO_RUNTIME_STATS_TITLE_FIELDS
    };
    for i in 0..byte_lens.len() {
        let rlen = title_fields[i].chars().count();
        if rune_lens[i] < rlen {
            rune_lens[i] = rlen;
        }
        if byte_lens[i] < title_fields[i].len() {
            byte_lens[i] = title_fields[i].len();
        }
    }
    (rune_lens, byte_lens)
}

// glue: Go tipb.TaskType.String() (explain.pb.go TaskType_name)
fn task_type_string(t: TaskType) -> &'static str {
    match t {
        TaskType::Unknown => "unknown",
        TaskType::Root => "root",
        TaskType::Cop => "cop",
        TaskType::BatchCop => "batchCop",
        TaskType::Mpp => "mpp",
    }
}

// glue: Go tipb.StoreType.String() (explain.pb.go StoreType_name)
fn store_type_string(s: StoreType) -> &'static str {
    match s {
        StoreType::Unspecified => "unspecified",
        StoreType::Tidb => "tidb",
        StoreType::Tikv => "tikv",
        StoreType::Tiflash => "tiflash",
    }
}

// go: decodeBinaryOperator L1
fn decode_binary_operator(
    op: &ExplainOperator,
    indent: &str,
    is_last_child: bool,
    has_runtime_stats: bool,
    mut out: Vec<Vec<String>>,
) -> Vec<Vec<String>> {
    let mut row = Vec::with_capacity(10);

    // 1. extract the information and turn them into strings for display
    let mut name_with_side = String::from(op.get_name());
    name_with_side.push_str(&print_driver_side(op.get_labels()));
    let explain_id = pretty_identifier(&name_with_side, indent, is_last_child);
    let est_rows = format_float(op.get_est_rows(), b'f', 2, 64);
    let cost = format_float(op.get_cost(), b'f', 2, 64);
    let mut act_rows = String::new();
    let mut exec_info = String::new();
    let mut mem_info = String::new();
    let mut disk_info = String::new();
    if has_runtime_stats {
        act_rows = (op.get_act_rows() as i64).to_string();
        exec_info.push_str(op.get_root_basic_exec_info());
        let group_exec_info = op.get_root_group_exec_info().join(", ");
        if !group_exec_info.is_empty() {
            if !exec_info.is_empty() {
                exec_info.push_str(", ");
            }
            exec_info.push_str(&group_exec_info);
        }
        if !op.get_cop_exec_info().is_empty() {
            if !exec_info.is_empty() {
                exec_info.push_str(", ");
            }
            exec_info.push_str(op.get_cop_exec_info());
        }
        if op.get_memory_bytes() < 0 {
            mem_info.push_str("N/A");
        } else {
            mem_info = format_bytes(op.get_memory_bytes());
        }
        if op.get_disk_bytes() < 0 {
            disk_info.push_str("N/A");
        } else {
            disk_info = format_bytes(op.get_disk_bytes());
        }
    }
    let task_type = op.get_task_type();
    let task = if task_type != TaskType::Unknown && task_type != TaskType::Root {
        format!(
            "{}[{}]",
            task_type_string(task_type),
            store_type_string(op.get_store_type())
        )
    } else {
        task_type_string(task_type).to_owned()
    };
    let access_object = print_access_object(op.get_access_objects());

    // 2. append the strings to the slice
    row.push(explain_id);
    row.push(est_rows);
    row.push(cost);
    if has_runtime_stats {
        row.push(act_rows);
    }
    row.push(task);
    row.push(access_object);
    if has_runtime_stats {
        row.push(exec_info);
    }
    row.push(op.get_operator_info().to_owned());
    if has_runtime_stats {
        row.push(mem_info);
        row.push(disk_info);
    }
    out.push(row);

    // 3. recursively process the children
    let mut children: Vec<&ExplainOperator> = op.get_children().iter().collect();
    if children.len() == 2
        && children[0].get_labels().first() == Some(&OperatorLabel::ProbeSide)
        && children[1].get_labels().first() == Some(&OperatorLabel::BuildSide)
    {
        children.swap(0, 1);
    }
    let child_indent = indent4_child(indent, is_last_child);
    let last_idx = children.len().saturating_sub(1);
    for (i, child) in children.into_iter().enumerate() {
        out = decode_binary_operator(child, &child_indent, i == last_idx, has_runtime_stats, out);
    }
    out
}

// go: printDriverSide L1
fn print_driver_side(labels: &[OperatorLabel]) -> String {
    let mut out = String::new();
    for label in labels {
        match label {
            OperatorLabel::Empty => {}
            OperatorLabel::BuildSide => out.push_str("(Build)"),
            OperatorLabel::ProbeSide => out.push_str("(Probe)"),
            OperatorLabel::SeedPart => out.push_str("(Seed Part)"),
            OperatorLabel::RecursivePart => out.push_str("(Recursive Part)"),
        }
    }
    out
}

// go: printDynamicPartitionObject L1
fn print_dynamic_partition_object(ao: &DynamicPartitionAccessObject) -> String {
    if ao.get_all_partitions() {
        return "partition:all".to_owned();
    } else if ao.get_partitions().is_empty() {
        return "partition:dual".to_owned();
    }
    format!("partition:{}", ao.get_partitions().join(","))
}

// go: printAccessObject L1
fn print_access_object(pb_access_objs: &[AccessObject]) -> String {
    let mut strs = Vec::with_capacity(pb_access_objs.len());
    for pb_access_obj in pb_access_objs {
        match pb_access_obj.access_object.as_ref() {
            Some(AccessObject_oneof_access_object::DynamicPartitionObjects(dpo)) => {
                let aos = dpo.get_objects();
                if aos.is_empty() {
                    return String::new();
                }
                // If it only involves one table, just print the partitions.
                if aos.len() == 1 {
                    return print_dynamic_partition_object(&aos[0]);
                }
                let mut b = String::new();
                // If it involves multiple tables, we also need to print the table name.
                for (i, access) in aos.iter().enumerate() {
                    if i != 0 {
                        b.push_str(", ");
                    }
                    b.push_str(&print_dynamic_partition_object(access));
                    b.push_str(" of ");
                    b.push_str(access.get_table());
                }
                strs.push(b);
            }
            Some(AccessObject_oneof_access_object::ScanObject(scan_ao)) => {
                let mut b = String::new();
                if !scan_ao.get_table().is_empty() {
                    b.push_str("table:");
                    b.push_str(scan_ao.get_table());
                }
                if !scan_ao.get_partitions().is_empty() {
                    b.push_str(", partition:");
                    b.push_str(&scan_ao.get_partitions().join(","));
                }
                for index in scan_ao.get_indexes() {
                    if index.get_is_clustered_index() {
                        b.push_str(", clustered index:");
                    } else {
                        b.push_str(", index:");
                    }
                    b.push_str(index.get_name());
                    b.push('(');
                    b.push_str(&index.get_cols().join(", "));
                    b.push(')');
                }
                strs.push(b);
            }
            Some(AccessObject_oneof_access_object::OtherObject(other)) => {
                strs.push(other.clone());
            }
            None => {}
        }
    }
    strs.concat()
}

#[cfg(test)]
mod tests {
    use protobuf::RepeatedField;
    use tipb::{DynamicPartitionAccessObjects, IndexAccess, ScanAccessObject};

    use super::*;
    use crate::plancodec::codec::{BinaryPlanDiscardedEncoded, compress};
    use crate::tipb_explain::marshal_explain_data;

    /// The texts are the output of Go's `tipb.ExplainData.Unmarshal` (the version TiDB v8.5.8
    /// uses) for the same bytes.
    #[test]
    fn invalid_protobuf_bytes_give_the_error_text_of_go() {
        for (bytes, want) in [
            (&b"some random bytes"[..], "proto: illegal wireType 7"),
            (&[0x07], "proto: ExplainData: illegal tag 0 (wire type 7)"),
            (
                &[0x04],
                "proto: ExplainData: wiretype end group for non-group",
            ),
            (
                &[0x0c],
                "proto: ExplainData: wiretype end group for non-group",
            ),
            (
                &[0x7c],
                "proto: ExplainData: wiretype end group for non-group",
            ),
            (&[0x00], "proto: ExplainData: illegal tag 0 (wire type 0)"),
            (&[0x01], "proto: ExplainData: illegal tag 0 (wire type 1)"),
            (&[0x0a, 0x02, 0x0a, 0x05], "unexpected EOF"),
            (&[0x0a], "unexpected EOF"),
            (&[0x18], "unexpected EOF"),
            (&[0x7a, 0x05, 0x01], "unexpected EOF"),
            (&[0x79, 0x01], "unexpected EOF"),
            (&[0x80; 11], "proto: integer overflow"),
        ] {
            let err = decode_binary_plan(&compress(bytes)).unwrap_err();
            assert_eq!(err.to_string(), want, "{bytes:x?}");
        }
    }

    #[test]
    fn decode_binary_plan_discarded_and_errors() {
        assert_eq!(
            decode_binary_plan(&BinaryPlanDiscardedEncoded).unwrap(),
            "(plan discarded because too long)"
        );
        // R91 (#1177): empty tipb.ExplainData (nil pb.Main) returns "" instead of panicking.
        assert_eq!(decode_binary_plan("AA==").unwrap(), "");
        assert!(decode_binary_plan("not-valid-base64!").is_err());
        assert!(decode_binary_plan("").is_err());
    }

    #[test]
    fn decode_binary_plan_roundtrip_with_labels_stats_and_access_objects() {
        let mut probe = ExplainOperator::new();
        probe.set_name("TableReader_10".to_owned());
        probe.set_labels(vec![OperatorLabel::ProbeSide]);
        probe.set_est_rows(10.0);
        probe.set_cost(12.5);
        probe.set_act_rows(8);
        probe.set_task_type(TaskType::Root);
        probe.set_memory_bytes(-1);
        probe.set_disk_bytes(2048);
        let mut dpo_item = DynamicPartitionAccessObject::new();
        dpo_item.set_table("t1".to_owned());
        dpo_item.set_partitions(RepeatedField::from_vec(vec![
            "p0".to_owned(),
            "p1".to_owned(),
        ]));
        let mut dpo = DynamicPartitionAccessObjects::new();
        dpo.set_objects(RepeatedField::from_vec(vec![dpo_item]));
        let mut ao_probe = AccessObject::new();
        ao_probe.set_dynamic_partition_objects(dpo);
        probe.set_access_objects(RepeatedField::from_vec(vec![ao_probe]));
        probe.set_root_basic_exec_info("time:1ms".to_owned());
        probe.set_root_group_exec_info(RepeatedField::from_vec(vec!["loops:2".to_owned()]));
        probe.set_cop_exec_info("cop_task: {num: 1}".to_owned());

        let mut build = ExplainOperator::new();
        build.set_name("IndexRangeScan_11".to_owned());
        build.set_labels(vec![OperatorLabel::BuildSide]);
        build.set_est_rows(5.0);
        build.set_cost(3.25);
        build.set_act_rows(5);
        build.set_task_type(TaskType::Cop);
        build.set_store_type(StoreType::Tikv);
        build.set_memory_bytes(512);
        build.set_disk_bytes(-1);
        let mut idx = IndexAccess::new();
        idx.set_name("idx_a".to_owned());
        idx.set_cols(RepeatedField::from_vec(vec![
            "a".to_owned(),
            "b".to_owned(),
        ]));
        idx.set_is_clustered_index(false);
        let mut scan = ScanAccessObject::new();
        scan.set_table("t2".to_owned());
        scan.set_indexes(RepeatedField::from_vec(vec![idx]));
        let mut ao_build = AccessObject::new();
        ao_build.set_scan_object(scan);
        build.set_access_objects(RepeatedField::from_vec(vec![ao_build]));
        build.set_operator_info("range:[1,5]".to_owned());

        let mut root = ExplainOperator::new();
        root.set_name("HashJoin_8".to_owned());
        root.set_est_rows(5.0);
        root.set_cost(20.0);
        root.set_act_rows(4);
        root.set_task_type(TaskType::Root);
        root.set_memory_bytes(4096);
        root.set_disk_bytes(0);
        // Place ProbeSide first to verify BuildSide is swapped ahead of ProbeSide like Go.
        root.set_children(RepeatedField::from_vec(vec![probe, build]));

        let mut data = ExplainData::new();
        data.set_main(root);
        data.set_with_runtime_stats(true);

        // Marshal using Go-compatible packed labels encoder, then compress and decode.
        let bytes = marshal_explain_data(&data).unwrap();
        let encoded = compress(&bytes);
        let decoded = decode_binary_plan(&encoded).unwrap();
        // Assert exact column alignment (multi-byte tree prefixes ├─ / └─ must be padded by
        // rune count, not byte length) and "N/A" formatting for both negative memory and disk.
        let expected = concat!(
            "\n",
            "| id                         | estRows | estCost | actRows | task      | access object               | execution info                        | operator info | memory    | disk     |\n",
            "| HashJoin_8                 | 5.00    | 20.00   | 4       | root      |                             |                                       |               | 4 KB      | 0 Bytes  |\n",
            "| ├─IndexRangeScan_11(Build) | 5.00    | 3.25    | 5       | cop[tikv] | table:t2, index:idx_a(a, b) |                                       | range:[1,5]   | 512 Bytes | N/A      |\n",
            "| └─TableReader_10(Probe)    | 10.00   | 12.50   | 8       | root      | partition:p0,p1             | time:1ms, loops:2, cop_task: {num: 1} |               | N/A       | 2 KB     |\n",
        );
        assert_eq!(decoded, expected);
    }

    #[test]
    fn decode_binary_plan_no_runtime_stats_ctes_and_all_access_object_variants() {
        let mut seed = ExplainOperator::new();
        seed.set_name("TableFullScan_1".to_owned());
        seed.set_labels(vec![OperatorLabel::SeedPart]);
        seed.set_task_type(TaskType::BatchCop);
        seed.set_store_type(StoreType::Tiflash);
        let mut dpo_all = DynamicPartitionAccessObject::new();
        dpo_all.set_table("tp_all".to_owned());
        dpo_all.set_all_partitions(true);
        let mut dpo_dual = DynamicPartitionAccessObject::new();
        dpo_dual.set_table("tp_dual".to_owned());
        let mut dpo_multi = DynamicPartitionAccessObjects::new();
        dpo_multi.set_objects(RepeatedField::from_vec(vec![dpo_all, dpo_dual]));
        let mut ao_multi = AccessObject::new();
        ao_multi.set_dynamic_partition_objects(dpo_multi);
        seed.set_access_objects(RepeatedField::from_vec(vec![ao_multi]));

        let mut rec = ExplainOperator::new();
        rec.set_name("ExchangeSender_2".to_owned());
        rec.set_labels(vec![OperatorLabel::RecursivePart]);
        rec.set_task_type(TaskType::Mpp);
        rec.set_store_type(StoreType::Tiflash);
        let mut ao_other = AccessObject::new();
        ao_other.set_other_object("CTE:cte1".to_owned());
        rec.set_access_objects(RepeatedField::from_vec(vec![ao_other]));

        let mut main = ExplainOperator::new();
        main.set_name("CTE_0".to_owned());
        main.set_task_type(TaskType::Root);
        main.set_children(RepeatedField::from_vec(vec![seed, rec]));

        let mut cte = ExplainOperator::new();
        cte.set_name("CTEFullScan_3".to_owned());
        cte.set_task_type(TaskType::Root);
        let mut idx = IndexAccess::new();
        idx.set_name("PRIMARY".to_owned());
        idx.set_cols(RepeatedField::from_vec(vec!["id".to_owned()]));
        idx.set_is_clustered_index(true);
        let mut scan = ScanAccessObject::new();
        scan.set_table("t_c".to_owned());
        scan.set_partitions(RepeatedField::from_vec(vec!["p0".to_owned()]));
        scan.set_indexes(RepeatedField::from_vec(vec![idx]));
        let mut ao_scan = AccessObject::new();
        ao_scan.set_scan_object(scan);
        cte.set_access_objects(RepeatedField::from_vec(vec![ao_scan]));

        let mut data = ExplainData::new();
        data.set_main(main);
        data.set_ctes(RepeatedField::from_vec(vec![cte]));
        data.set_with_runtime_stats(false);

        let encoded = compress(&marshal_explain_data(&data).unwrap());
        let decoded = decode_binary_plan(&encoded).unwrap();
        assert!(!decoded.contains("actRows"));
        assert!(decoded.contains("TableFullScan_1(Seed Part)"));
        assert!(decoded.contains("batchCop[tiflash]"));
        assert!(decoded.contains("partition:all of tp_all, partition:dual of tp_dual"));
        assert!(decoded.contains("ExchangeSender_2(Recursive Part)"));
        assert!(decoded.contains("mpp[tiflash]"));
        assert!(decoded.contains("CTE:cte1"));
        assert!(decoded.contains("table:t_c, partition:p0, clustered index:PRIMARY(id)"));
    }
}
