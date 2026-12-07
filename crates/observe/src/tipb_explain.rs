//! go-dep-file: github.com/pingcap/tipb/go-tipb@v0.0.0-20260605083900-f9f651ef5fbc explain.pb.go
//!
//! The serialization of the binary plan (`tipb.ExplainData.Marshal`) as Go TiDB v8.5.8 links
//! it (gogoproto). The Rust `tipb` crate (rust-protobuf) writes the repeated enum
//! `ExplainOperator.labels` unpacked (one tag per value), while gogoproto writes it packed
//! (proto3's default): the bytes differ for every operator with a label, so the messages
//! `ExplainData` and `ExplainOperator` are written here field by field as Go writes them.
//! The access objects (`AccessObject` and the messages under it, which have no packed field)
//! are written by rust-protobuf; the govec `binary_plan` records pin the whole bytes.
//!
//! The Rust `tipb` crate is a newer revision: `ExplainData.subqueries` and
//! `ExplainOperator.brief_name` / `brief_operator_info` do not exist in Go's revision and
//! are never written (the binary plan does not set them).
//!
//! Go computes each message's `Size()` and then writes forward into a buffer of that size;
//! here each nested message is written into its own buffer first and copied after its
//! length (L2, the same bytes).

use protobuf::Message as _;
use tipb::{ExplainData, ExplainOperator};

/// `Marshal`: the serialized `ExplainData`. An error is rust-protobuf's for an access object
/// (Go's `MarshalTo` error; the writers of this file do not fail).
// go-dep: github.com/pingcap/tipb/go-tipb@v0.0.0-20260605083900-f9f651ef5fbc.ExplainData.Marshal L2 (no Size pass: nested messages are written to their own buffers)
pub fn marshal_explain_data(m: &ExplainData) -> Result<Vec<u8>, protobuf::ProtobufError> {
    let mut d_ata = Vec::new();
    explain_data_marshal_to(m, &mut d_ata)?;
    Ok(d_ata)
}

// go-dep: github.com/pingcap/tipb/go-tipb@v0.0.0-20260605083900-f9f651ef5fbc.ExplainData.MarshalTo L2 (appends to a Vec; nested messages are written to their own buffers)
fn explain_data_marshal_to(
    m: &ExplainData,
    d_ata: &mut Vec<u8>,
) -> Result<(), protobuf::ProtobufError> {
    if m.has_main() {
        d_ata.push(0xa);
        let mut msg = Vec::new();
        explain_operator_marshal_to(m.get_main(), &mut msg)?;
        encode_varint_explain(d_ata, msg.len() as u64);
        d_ata.extend_from_slice(&msg);
    }
    for cte in m.get_ctes() {
        d_ata.push(0x12);
        let mut msg = Vec::new();
        explain_operator_marshal_to(cte, &mut msg)?;
        encode_varint_explain(d_ata, msg.len() as u64);
        d_ata.extend_from_slice(&msg);
    }
    if m.get_with_runtime_stats() {
        d_ata.push(0x18);
        d_ata.push(1);
    }
    if m.get_discarded_due_to_too_long() {
        d_ata.push(0x20);
        d_ata.push(1);
    }
    Ok(())
}

// go-dep: github.com/pingcap/tipb/go-tipb@v0.0.0-20260605083900-f9f651ef5fbc.ExplainOperator.MarshalTo L2 (appends to a Vec; nested messages are written to their own buffers, access objects by rust-protobuf)
fn explain_operator_marshal_to(
    m: &ExplainOperator,
    d_ata: &mut Vec<u8>,
) -> Result<(), protobuf::ProtobufError> {
    if !m.get_name().is_empty() {
        d_ata.push(0xa);
        encode_varint_explain(d_ata, m.get_name().len() as u64);
        d_ata.extend_from_slice(m.get_name().as_bytes());
    }
    for msg in m.get_children() {
        d_ata.push(0x12);
        let mut child = Vec::new();
        explain_operator_marshal_to(msg, &mut child)?;
        encode_varint_explain(d_ata, child.len() as u64);
        d_ata.extend_from_slice(&child);
    }
    if !m.get_labels().is_empty() {
        let mut d_ata3 = Vec::with_capacity(m.get_labels().len() * 10);
        for label in m.get_labels() {
            // The enum value as Go's int32 widened to uint64 (a negative value takes ten bytes).
            let mut num = i64::from(protobuf::ProtobufEnum::value(label)) as u64;
            while num >= 1 << 7 {
                d_ata3.push((num & 0x7f | 0x80) as u8);
                num >>= 7;
            }
            d_ata3.push(num as u8);
        }
        d_ata.push(0x1a);
        encode_varint_explain(d_ata, d_ata3.len() as u64);
        d_ata.extend_from_slice(&d_ata3);
    }
    if m.get_cost() != 0.0 {
        d_ata.push(0x21);
        d_ata.extend_from_slice(&m.get_cost().to_bits().to_le_bytes());
    }
    if m.get_est_rows() != 0.0 {
        d_ata.push(0x29);
        d_ata.extend_from_slice(&m.get_est_rows().to_bits().to_le_bytes());
    }
    if m.get_act_rows() != 0 {
        d_ata.push(0x30);
        encode_varint_explain(d_ata, m.get_act_rows());
    }
    let task_type = protobuf::ProtobufEnum::value(&m.get_task_type());
    if task_type != 0 {
        d_ata.push(0x38);
        encode_varint_explain(d_ata, i64::from(task_type) as u64);
    }
    let store_type = protobuf::ProtobufEnum::value(&m.get_store_type());
    if store_type != 0 {
        d_ata.push(0x40);
        encode_varint_explain(d_ata, i64::from(store_type) as u64);
    }
    for msg in m.get_access_objects() {
        d_ata.push(0x4a);
        let bytes = msg.write_to_bytes()?;
        encode_varint_explain(d_ata, bytes.len() as u64);
        d_ata.extend_from_slice(&bytes);
    }
    if !m.get_operator_info().is_empty() {
        d_ata.push(0x52);
        encode_varint_explain(d_ata, m.get_operator_info().len() as u64);
        d_ata.extend_from_slice(m.get_operator_info().as_bytes());
    }
    if !m.get_root_basic_exec_info().is_empty() {
        d_ata.push(0x5a);
        encode_varint_explain(d_ata, m.get_root_basic_exec_info().len() as u64);
        d_ata.extend_from_slice(m.get_root_basic_exec_info().as_bytes());
    }
    for s in m.get_root_group_exec_info() {
        d_ata.push(0x62);
        encode_varint_explain(d_ata, s.len() as u64);
        d_ata.extend_from_slice(s.as_bytes());
    }
    if !m.get_cop_exec_info().is_empty() {
        d_ata.push(0x6a);
        encode_varint_explain(d_ata, m.get_cop_exec_info().len() as u64);
        d_ata.extend_from_slice(m.get_cop_exec_info().as_bytes());
    }
    if m.get_memory_bytes() != 0 {
        d_ata.push(0x70);
        encode_varint_explain(d_ata, m.get_memory_bytes() as u64);
    }
    if m.get_disk_bytes() != 0 {
        d_ata.push(0x78);
        encode_varint_explain(d_ata, m.get_disk_bytes() as u64);
    }
    Ok(())
}

// go-dep: github.com/pingcap/tipb/go-tipb@v0.0.0-20260605083900-f9f651ef5fbc.encodeVarintExplain L2 (appends instead of writing at an offset)
fn encode_varint_explain(d_ata: &mut Vec<u8>, mut v: u64) {
    while v >= 1 << 7 {
        d_ata.push((v & 0x7f | 0x80) as u8);
        v >>= 7;
    }
    d_ata.push(v as u8);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A label is written packed (tag 3, wire type 2), as gogoproto writes it; rust-protobuf
    /// writes it unpacked. Memory / disk of -1 take ten bytes (Go's uint64 of an int64).
    #[test]
    fn labels_are_packed_as_go_writes_them() {
        let mut op = ExplainOperator::default();
        op.set_name("A_1".to_owned());
        op.set_labels(vec![tipb::OperatorLabel::BuildSide]);
        op.set_memory_bytes(-1);
        let mut data = ExplainData::default();
        data.set_main(op);
        let got = marshal_explain_data(&data).unwrap();
        let mut want = vec![0x0a, 19, 0x0a, 3, b'A', b'_', b'1', 0x1a, 1, 1, 0x70];
        want.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01]);
        assert_eq!(got, want);
        assert_ne!(got, data.write_to_bytes().unwrap());
    }
}
