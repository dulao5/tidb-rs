//! go-file: pkg/util/plancodec/codec.go
//!
//! The normalized plan node of the plan digest (`NormalizePlanNode`,
//! `EncodeTaskTypeForNormalize`), and the encoded plan of the slow log and the statements
//! summary (specs/D14.2-stmtsummary spec §5): `EncodePlanNode`, `EncodeTaskType`,
//! `Compress`, and the decoder the statements summary's `PLAN` column reads with
//! (`DecodePlan`).
//!
//! `BinaryPlanDiscardedEncoded` marks a binary plan the statements summary discards.
//!
//! `DecodeBinaryPlan` lives in [`super::binary_plan_decode`].
//! The pooled `planDecoder` is not kept (M-POOL): each `DecodePlan` / `DecodeNormalizedPlan` call owns its decoder.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::LazyLock;

use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gostd::json::{base64_std_decode, base64_std_encode};
use tidb_base::gostd::strconv::{atoi, format_float};
use tidb_base::kv::{self, StoreType};
use tidb_base::panic_guard::{catch_unwind_capture, panic_payload_log_value};
use tidb_base::texttree::{TREE_BODY, TREE_LAST_NODE, TREE_MIDDLE_NODE, TREE_NODE_IDENTIFIER};

use super::id::{physical_id_to_type_string, type_string_to_physical_id};
use crate::snappy;
use crate::tipb_explain::marshal_explain_data;

const rootTaskType: &str = "0";
const copTaskType: &str = "1";

const idSeparator: &str = "_";
const lineBreaker: char = '\n';
const separator: char = '\t';

/// PlanDiscardedEncoded indicates the discard plan because it is too long
pub const PlanDiscardedEncoded: &str = "[discard]";
pub(super) const planDiscardedDecoded: &str = "(plan discarded because too long)";

/// BinaryPlanDiscardedEncoded is a special binary plan that represents it's discarded because of too long.
pub static BinaryPlanDiscardedEncoded: LazyLock<String> = LazyLock::new(|| {
    let mut binary = tipb::ExplainData::default();
    binary.set_discarded_due_to_too_long(true);
    let proto = match marshal_explain_data(&binary) {
        Ok(proto) => proto,
        Err(_) => return String::new(),
    };
    compress(&proto)
});

/// DecodePlan use to decode the string to plan tree.
///
/// Go recovers a panic of the decoder (an encoded plan it cannot lay out) into an error;
/// the bytes of the result are a Go string.
// go: DecodePlan L1 [M-POOL, M-PANIC]
pub fn decode_plan(plan_string: &str) -> Result<Vec<u8>, Error> {
    if plan_string.is_empty() {
        return Ok(Vec::new());
    }
    let mut pd = PlanDecoder {
        add_header: true,
        ..PlanDecoder::default()
    };
    match catch_unwind_capture(AssertUnwindSafe(|| pd.decode(plan_string))) {
        Ok(res) => res,
        Err((payload, bt)) => {
            let stack = bt.unwrap_or_default();
            tidb_base::log_error!(
                "DecodePlan panic",
                "stack" => stack.as_str(),
                "recover" => panic_payload_log_value(payload.as_ref())
            );
            Err(errors::new("DecodePlan panicked"))
        }
    }
}

/// `DecodeNormalizedPlan` decodes a normalized plan string (uncompressed, tab-separated lines)
/// into a formatted plan tree without the header row.
// go: DecodeNormalizedPlan L1 [M-POOL]
pub fn decode_normalized_plan(plan_string: &str) -> Result<Vec<u8>, Error> {
    if plan_string.is_empty() {
        return Ok(Vec::new());
    }
    let mut pd = PlanDecoder {
        add_header: false,
        ..PlanDecoder::default()
    };
    pd.build_plan_tree(plan_string.as_bytes())
}

/// `planDecoder`. The fields of a plan are Go strings (bytes).
#[derive(Default)]
struct PlanDecoder {
    buf: Vec<u8>,
    depths: Vec<isize>,
    indents: Vec<Vec<char>>,
    plan_infos: Vec<PlanInfo>,
    add_header: bool,
    cache_parent_ident: HashMap<isize, usize>,
}

/// `planInfo`.
struct PlanInfo {
    depth: isize,
    fields: Vec<Vec<u8>>,
}

impl PlanDecoder {
    // go: planDecoder.decode L1
    fn decode(&mut self, plan_string: &str) -> Result<Vec<u8>, Error> {
        let b = match decompress(plan_string) {
            Ok(b) => b,
            Err(err) => {
                if plan_string == PlanDiscardedEncoded {
                    return Ok(planDiscardedDecoded.as_bytes().to_vec());
                }
                return Err(err);
            }
        };
        self.build_plan_tree(&b)
    }

    // go: planDecoder.buildPlanTree L1 [M-POOL]
    fn build_plan_tree(&mut self, plan_string: &[u8]) -> Result<Vec<u8>, Error> {
        let nodes: Vec<&[u8]> = plan_string.split(|&c| c == lineBreaker as u8).collect();
        self.depths = Vec::with_capacity(nodes.len());
        self.plan_infos = Vec::with_capacity(nodes.len());
        for node in nodes {
            let Some(p) = decode_plan_info(node)? else {
                continue;
            };
            self.depths.push(p.depth);
            self.plan_infos.push(p);
        }

        if self.add_header {
            self.add_plan_header();
        }

        // Calculated indentation of plans.
        self.init_plan_tree_indents();
        self.cache_parent_ident = HashMap::new();
        for i in 1..self.depths.len() {
            let parent_index = self.find_parent_index(i);
            self.fill_indent(parent_index, i);
        }

        // Align the value of plan fields.
        self.align_fields();

        for (i, p) in self.plan_infos.iter().enumerate() {
            if i > 0 {
                self.buf.push(lineBreaker as u8);
            }
            // This is for alignment.
            self.buf.push(separator as u8);
            let indent: String = self.indents[i].iter().collect();
            self.buf.extend_from_slice(indent.as_bytes());
            for (j, field) in p.fields.iter().enumerate() {
                if j > 0 {
                    self.buf.push(separator as u8);
                }
                self.buf.extend_from_slice(field);
            }
        }
        Ok(std::mem::take(&mut self.buf))
    }

    // go: planDecoder.addPlanHeader L1
    fn add_plan_header(&mut self) {
        if self.plan_infos.is_empty() {
            return;
        }
        let mut header = PlanInfo {
            depth: 0,
            fields: [
                "id",
                "task",
                "estRows",
                "operator info",
                "actRows",
                "execution info",
                "memory",
                "disk",
            ]
            .iter()
            .map(|f| f.as_bytes().to_vec())
            .collect(),
        };
        if self.plan_infos[0].fields.len() < header.fields.len() {
            // plan without runtime information.
            header.fields.truncate(self.plan_infos[0].fields.len());
        }
        self.depths.insert(0, header.depth);
        self.plan_infos.insert(0, header);
    }

    /// Go's `make([]rune, 2*depth)` panics on a negative depth (recovered by `DecodePlan`).
    // go: planDecoder.initPlanTreeIndents L1
    fn init_plan_tree_indents(&mut self) {
        self.indents.clear();
        for &depth in &self.depths {
            assert!(depth >= 0, "runtime error: makeslice: len out of range");
            let mut indent = vec!['\0'; 2 * depth as usize];
            if !indent.is_empty() {
                let n = indent.len();
                for c in &mut indent[..n - 2] {
                    *c = ' ';
                }
                indent[n - 2] = TREE_LAST_NODE;
                indent[n - 1] = TREE_NODE_IDENTIFIER;
            }
            self.indents.push(indent);
        }
    }

    // go: planDecoder.findParentIndex L1
    fn find_parent_index(&mut self, child_index: usize) -> usize {
        self.cache_parent_ident
            .insert(self.depths[child_index], child_index);
        let parent_depth = self.depths[child_index] - 1;
        if let Some(&parent_idx) = self.cache_parent_ident.get(&parent_depth) {
            return parent_idx;
        }
        for i in (1..child_index).rev() {
            if self.depths[i] == parent_depth {
                self.cache_parent_ident.insert(self.depths[i], i);
                return i;
            }
        }
        0
    }

    // go: planDecoder.fillIndent L1
    fn fill_indent(&mut self, parent_index: usize, child_index: usize) {
        let depth = self.depths[child_index];
        if depth == 0 {
            return;
        }
        let idx = (depth * 2 - 2) as usize;
        for i in (parent_index + 1..child_index).rev() {
            if self.indents[i][idx] == TREE_LAST_NODE {
                self.indents[i][idx] = TREE_MIDDLE_NODE;
                break;
            }
            self.indents[i][idx] = TREE_BODY;
        }
    }

    // go: planDecoder.alignFields L1
    fn align_fields(&mut self) {
        if self.plan_infos.is_empty() {
            return;
        }
        // Align fields length. Some plan may doesn't have runtime info, need append `` to align with other plan fields.
        let max_len = self
            .plan_infos
            .iter()
            .map(|p| p.fields.len())
            .max()
            .unwrap_or(0);
        for p in &mut self.plan_infos {
            while p.fields.len() < max_len {
                p.fields.push(Vec::new());
            }
        }

        let mut fields_len = self.plan_infos[0].fields.len() as isize;
        // Last field no need to align.
        fields_len -= 1;
        for col_idx in 0..fields_len.max(0) as usize {
            let max_field_len = self.get_max_field_length(col_idx);
            for row_idx in 0..self.plan_infos.len() {
                let fill_len = max_field_len
                    - self.get_plan_field_len(row_idx, col_idx, &self.plan_infos[row_idx]);
                // Go's `buf[:fillLen]` with fillLen < 0 panics (recovered by DecodePlan).
                assert!(fill_len >= 0, "runtime error: slice bounds out of range");
                self.plan_infos[row_idx].fields[col_idx]
                    .extend(std::iter::repeat_n(b' ', fill_len as usize));
            }
        }
    }

    // go: planDecoder.getMaxFieldLength L1
    fn get_max_field_length(&self, idx: usize) -> isize {
        let mut max_length = -1;
        for (row_idx, p) in self.plan_infos.iter().enumerate() {
            let l = self.get_plan_field_len(row_idx, idx, p);
            if l > max_length {
                max_length = l;
            }
        }
        max_length
    }

    /// Go's `len` of a field is its byte length, of an indent its rune count.
    // go: planDecoder.getPlanFieldLen L1
    fn get_plan_field_len(&self, row_idx: usize, col_idx: usize, p: &PlanInfo) -> isize {
        if col_idx == 0 {
            return (p.fields[0].len() + self.indents[row_idx].len()) as isize;
        }
        p.fields[col_idx].len() as isize
    }
}

// glue: Go `%v` of a string in the decode errors (Go strings are bytes)
fn lossy(b: &[u8]) -> std::borrow::Cow<'_, str> {
    String::from_utf8_lossy(b)
}

// go: decodePlanInfo L1
fn decode_plan_info(str: &[u8]) -> Result<Option<PlanInfo>, Error> {
    let values: Vec<&[u8]> = str.split(|&c| c == separator as u8).collect();
    if values.len() < 2 {
        return Ok(None);
    }

    let mut p = PlanInfo {
        depth: 0,
        fields: Vec::with_capacity(values.len() - 1),
    };
    for (i, v) in values.iter().enumerate() {
        match i {
            // depth
            0 => {
                let (depth, err) = atoi(v);
                if let Err(err) = err {
                    return Err(errors::new(format!(
                        "decode plan: {}, depth: {}, error: {}",
                        lossy(str),
                        lossy(v),
                        lossy(&err)
                    )));
                }
                p.depth = depth as isize;
            }
            // plan ID
            1 => {
                let ids: Vec<&[u8]> = v.split(|&c| c == idSeparator.as_bytes()[0]).collect();
                if ids.len() != 1 && ids.len() != 2 {
                    return Err(errors::new(format!(
                        "decode plan: {} error, invalid plan id: {}",
                        lossy(str),
                        lossy(v)
                    )));
                }
                let (plan_id, err) = atoi(ids[0]);
                if let Err(err) = err {
                    return Err(errors::new(format!(
                        "decode plan: {}, plan id: {}, error: {}",
                        lossy(str),
                        lossy(v),
                        lossy(&err)
                    )));
                }
                let tp = physical_id_to_type_string(plan_id as isize);
                if ids.len() == 1 {
                    p.fields.push(tp.into_bytes());
                } else {
                    let mut f = tp.into_bytes();
                    f.extend_from_slice(idSeparator.as_bytes());
                    f.extend_from_slice(ids[1]);
                    p.fields.push(f);
                }
            }
            // task type
            2 => {
                let task = match decode_task_type(v) {
                    Ok(t) => t,
                    Err(err) => {
                        return Err(errors::new(format!(
                            "decode plan: {}, task type: {}, error: {}",
                            lossy(str),
                            lossy(v),
                            lossy(&err)
                        )));
                    }
                };
                p.fields.push(task.into_bytes());
            }
            _ => p.fields.push(v.to_vec()),
        }
    }
    Ok(Some(p))
}

/// EncodePlanNode is used to encode the plan to a string.
///
/// `buf` is Go's `*bytes.Buffer`.
// go: EncodePlanNode L1
#[allow(clippy::too_many_arguments)]
pub fn encode_plan_node(
    depth: isize,
    pid: &str,
    plan_type: &str,
    row_count: f64,
    task_type_info: &str,
    explain_info: &str,
    act_rows: &str,
    analyze_info: &str,
    memory_info: &str,
    disk_info: &str,
    buf: &mut String,
) {
    let explain_info = escape_string(explain_info);
    buf.push_str(&depth.to_string());
    buf.push(separator);
    buf.push_str(&encode_id(plan_type, pid));
    buf.push(separator);
    buf.push_str(task_type_info);
    buf.push(separator);
    if row_count.round() == row_count {
        buf.push_str(&format_float(row_count, b'f', 0, 64));
    } else {
        buf.push_str(&format_float(row_count, b'f', 2, 64));
    }
    buf.push(separator);
    buf.push_str(&explain_info);
    // Check whether has runtime info.
    if !act_rows.is_empty()
        || !analyze_info.is_empty()
        || !memory_info.is_empty()
        || !disk_info.is_empty()
    {
        buf.push(separator);
        buf.push_str(act_rows);
        buf.push(separator);
        buf.push_str(analyze_info);
        buf.push(separator);
        buf.push_str(memory_info);
        buf.push(separator);
        buf.push_str(disk_info);
    }
    buf.push(lineBreaker);
}

// go: escapeString L1
fn escape_string(s: &str) -> String {
    let s = s.replace(separator, "\\t");
    s.replace(lineBreaker, "\\n")
}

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

// go: encodeID L1 [M-INT]
fn encode_id(plan_type: &str, id: &str) -> String {
    let plan_id = type_string_to_physical_id(plan_type);
    format!("{plan_id}{idSeparator}{id}")
}

/// EncodeTaskType is used to encode task type to a string.
// go: EncodeTaskType L1
pub fn encode_task_type(is_root: bool, store_type: StoreType) -> String {
    if is_root {
        return rootTaskType.to_owned();
    }
    format!("{copTaskType}{idSeparator}{}", store_type.0 as isize)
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

/// The error is the `strconv.NumError` text of a bad store type.
// go: decodeTaskType L1
fn decode_task_type(str: &[u8]) -> Result<String, Vec<u8>> {
    let segs: Vec<&[u8]> = str.split(|&c| c == idSeparator.as_bytes()[0]).collect();
    if segs[0] == rootTaskType.as_bytes() {
        return Ok("root".to_owned());
    }
    if segs.len() == 1 {
        // be compatible to `NormalizePlanNode`, which doesn't encode storeType in task field.
        return Ok("cop".to_owned());
    }
    let (store_type, err) = atoi(segs[1]);
    err?;
    Ok(format!("cop[{}]", StoreType(store_type as u8).name()))
}

/// Compress compresses the input with snappy then encodes it with base64.
// go: Compress L1
pub fn compress(input: &[u8]) -> String {
    let compress_bytes = snappy::encode(input);
    base64_std_encode(&compress_bytes)
}

/// The errors are the texts of Go's `base64.CorruptInputError` and the snappy errors.
// go: decompress L1
pub(super) fn decompress(str: &str) -> Result<Vec<u8>, Error> {
    let decode_bytes = base64_std_decode(str.as_bytes())
        .map_err(|pos| errors::new(format!("illegal base64 data at input byte {pos}")))?;
    snappy::decode(&decode_bytes).map_err(errors::new)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The encoded plan of four nodes (with and without runtime info, an escaped operator
    /// info, a TiFlash cop task) and Go's results, printed by Go v8.5.8 `plancodec`:
    /// `EncodePlanNode`, `Compress` and `DecodePlan`.
    pub(crate) const GO_PLAN_TEXT: &str = "0\t6_5\t0\t1\tfuncs:count(Column#6)->Column#4\t1\ttime:1.2ms, loops:2\t5.48 KB\tN/A\n1\t31_6\t0\t3.50\tdata:HashAgg_6\\tx\\ny\t3\t\tN/A\tN/A\n2\t43_7\t1_0\t10000\ttable:t, keep order:false, stats:pseudo\n1\t1_8\t1_1\t0.25\tgt(test.t.a, 1)\t0\t\t\t\n";
    pub(crate) const GO_ENCODED: &str = "1wGAMAk2XzUJMAkxCWZ1bmNzOmNvdW50KENvbHVtbiM2KS0+DQvwTDQJMQl0aW1lOjEuMm1zLCBsb29wczoyCTUuNDggS0IJTi9BCjEJMzFfNgkwCTMuNTAJZGF0YTpIYXNoQWdnXzZcdHhcbnkJMwkJTi9BBS7wXDIJNDNfNwkxXzAJMTAwMDAJdGFibGU6dCwga2VlcCBvcmRlcjpmYWxzZSwgc3RhdHM6cHNldWRvCjEJMV84CTFfMQkwLjI1CWd0KHRlc3QudC5hLCAxKQkwCQkJCg==";
    pub(crate) const GO_DECODED: &str = "\tid                 \ttask        \testRows\toperator info                          \tactRows\texecution info     \tmemory \tdisk\n\tHashAgg_5          \troot        \t1      \tfuncs:count(Column#6)->Column#4        \t1      \ttime:1.2ms, loops:2\t5.48 KB\tN/A\n\t├─TableReader_6    \troot        \t3.50   \tdata:HashAgg_6\\tx\\ny                   \t3      \t                   \tN/A    \tN/A\n\t│ └─TableFullScan_7\tcop[tikv]   \t10000  \ttable:t, keep order:false, stats:pseudo\t       \t                   \t       \t\n\t└─Selection_8      \tcop[tiflash]\t0.25   \tgt(test.t.a, 1)                        \t0      \t                   \t       \t";

    #[test]
    fn encode_compress_decode_match_go() {
        let mut buf = String::new();
        encode_plan_node(
            0,
            "5",
            super::super::id::TypeHashAgg,
            1.0,
            &encode_task_type(true, kv::TiKV),
            "funcs:count(Column#6)->Column#4",
            "1",
            "time:1.2ms, loops:2",
            "5.48 KB",
            "N/A",
            &mut buf,
        );
        encode_plan_node(
            1,
            "6",
            super::super::id::TypeTableReader,
            3.5,
            &encode_task_type(true, kv::TiKV),
            "data:HashAgg_6\tx\ny",
            "3",
            "",
            "N/A",
            "N/A",
            &mut buf,
        );
        encode_plan_node(
            2,
            "7",
            super::super::id::TypeTableFullScan,
            10000.0,
            &encode_task_type(false, kv::TiKV),
            "table:t, keep order:false, stats:pseudo",
            "",
            "",
            "",
            "",
            &mut buf,
        );
        encode_plan_node(
            1,
            "8",
            super::super::id::TypeSel,
            0.25,
            &encode_task_type(false, kv::TiFlash),
            "gt(test.t.a, 1)",
            "0",
            "",
            "",
            "",
            &mut buf,
        );
        assert_eq!(buf, GO_PLAN_TEXT);
        let enc = compress(buf.as_bytes());
        assert_eq!(enc, GO_ENCODED);
        assert_eq!(decode_plan(&enc).unwrap(), GO_DECODED.as_bytes());
    }

    #[test]
    fn decode_plan_special_inputs() {
        assert_eq!(decode_plan("").unwrap(), b"");
        assert_eq!(
            decode_plan(PlanDiscardedEncoded).unwrap(),
            b"(plan discarded because too long)"
        );
        assert_eq!(
            decode_plan("!!!").unwrap_err().to_string(),
            "illegal base64 data at input byte 0"
        );
    }

    #[test]
    fn decode_normalized_plan_matches_go() {
        assert_eq!(decode_normalized_plan("").unwrap(), b"");
        let mut buf = String::new();
        normalize_plan_node(
            0,
            super::super::id::TypeTableReader,
            &encode_task_type_for_normalize(true, kv::TiKV),
            "data:TableFullScan",
            &mut buf,
        );
        normalize_plan_node(
            1,
            super::super::id::TypeTableFullScan,
            &encode_task_type_for_normalize(false, kv::TiKV),
            "table:t, keep order:false",
            &mut buf,
        );
        let decoded = String::from_utf8(decode_normalized_plan(&buf).unwrap()).unwrap();
        // No header row (addHeader = false); root + child tree indentation matches Go.
        assert_eq!(
            decoded,
            "\tTableReader    \troot\tdata:TableFullScan\n\t└─TableFullScan\tcop \ttable:t, keep order:false"
        );
    }
}
