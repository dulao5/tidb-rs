//! go-file: pkg/util/plancodec/codec.go
//!
//! The normalized plan node of the plan digest (`NormalizePlanNode`,
//! `EncodeTaskTypeForNormalize`). The plan encoding and decoding of the slow log and the
//! statements summary (`EncodePlanNode`, `DecodePlan`, `Compress`, ...) come with the slow log
//! part of this block (tidb-rs issue 855).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use tidb_base::kv::{self, StoreType};

use super::id::type_string_to_physical_id;

const rootTaskType: &str = "0";
const copTaskType: &str = "1";

const idSeparator: &str = "_";
const lineBreaker: char = '\n';
const separator: char = '\t';

/// NormalizePlanNode is used to normalize the plan to a string.
///
/// `buf` is Go's `*bytes.Buffer`.
// go: NormalizePlanNode L1 [M-INT]
pub fn normalize_plan_node(
    depth: isize,
    plan_type: &str,
    task_type_info: &str,
    explain_info: &str,
    buf: &mut String,
) {
    buf.push_str(&depth.to_string());
    buf.push(separator);
    let plan_id = type_string_to_physical_id(plan_type);
    buf.push_str(&plan_id.to_string());
    buf.push(separator);
    buf.push_str(task_type_info);
    buf.push(separator);
    buf.push_str(explain_info);
    buf.push(lineBreaker);
}

/// EncodeTaskTypeForNormalize is used to encode task type to a string. Only use for normalize plan.
// go: EncodeTaskTypeForNormalize L1
pub fn encode_task_type_for_normalize(is_root: bool, store_type: StoreType) -> String {
    if is_root {
        return rootTaskType.to_owned();
    } else if store_type == kv::TiKV {
        return copTaskType.to_owned();
    }
    format!("{copTaskType}{idSeparator}{}", store_type.0 as isize)
}
