//! go-file: pkg/ddl/partition.go
//!
//! `SHOW CREATE TABLE` partition clause formatters (`AppendPartitionInfo`,
//! `AppendPartitionDefs`, `writeColumnListToBuffer`, `hexIfNonPrint`; `D12.12`,
//! `specs/D12.12-show/spec.md`).

use std::fmt::Write as _;

use tidb_base::gostd;
use tidb_base::mysql::SQLMode;
use tidb_model::PartitionInfo;
use tidb_parser::model::{
    PartitionTypeHash, PartitionTypeKey, PartitionTypeList, PartitionTypeRange,
};
use tidb_parser::types::output_format;
use tidb_types::stringutil;

// glue: pkg/types/parser_driver/value_expr.go UnwrapFromSingleQuotes
fn unwrap_from_single_quotes(in_str: &str) -> String {
    let bytes = in_str.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'\'' || bytes[bytes.len() - 1] != b'\'' {
        return in_str.to_owned();
    }
    let s = in_str[1..in_str.len() - 1].replace("\\\\", "\\");
    s.replace("''", "'")
}

// glue: String wrapper around stringutil::escape
fn escape_ident(ident: &str, sql_mode: SQLMode) -> String {
    String::from_utf8_lossy(&stringutil::escape(ident.as_bytes(), sql_mode)).into_owned()
}

/// hexIfNonPrint checks if printable UTF-8 characters from a single quoted string;
/// if so, just returns the string, else escapes simple MySQL escapes or returns a hex string
/// of the unwrapped bytes.
// go: hexIfNonPrint L1
pub fn hex_if_non_print(s: &str) -> String {
    let mut is_print = true;
    for r in s.chars() {
        if !gostd::is_print(r) {
            is_print = false;
            break;
        }
    }
    if is_print {
        return s.to_owned();
    }
    // To avoid 'simple' MySQL accepted escape characters being shown as hex, escape them:
    // \0 \b \n \r \t \Z. Note Go checks case 7 ('\a' Bell) -> `\b` at pkg/ddl/partition.go:5048.
    is_print = true;
    let mut res = String::new();
    for r in s.chars() {
        match r as u32 {
            0 => res.push_str(r"\0"),
            7 => res.push_str(r"\b"),
            9 => res.push_str(r"\t"),
            10 => res.push_str(r"\n"),
            13 => res.push_str(r"\r"),
            26 => res.push_str(r"\Z"),
            _ => {
                if !gostd::is_print(r) {
                    is_print = false;
                    break;
                }
                res.push(r);
            }
        }
    }
    if is_print {
        return res;
    }
    let unwrapped = unwrap_from_single_quotes(s);
    let mut out = String::with_capacity(2 + unwrapped.len() * 2);
    out.push_str("0x");
    for b in unwrapped.as_bytes() {
        let _ = write!(out, "{b:02x}");
    }
    out
}

// go: writeColumnListToBuffer L1
fn write_column_list_to_buffer(
    partition_info: &PartitionInfo,
    sql_mode: SQLMode,
    buf: &mut String,
) {
    if partition_info.is_empty_columns {
        return;
    }
    let Some(cols) = partition_info.columns.as_deref() else {
        return;
    };
    for (i, col) in cols.iter().enumerate() {
        buf.push_str(&escape_ident(&col.o, sql_mode));
        if i + 1 < cols.len() {
            buf.push(',');
        }
    }
}

/// AppendPartitionInfo formats the `PARTITION BY ...` clause for `SHOW CREATE TABLE`.
// go: AppendPartitionInfo L1
pub fn append_partition_info(
    partition_info: Option<&PartitionInfo>,
    buf: &mut String,
    sql_mode: SQLMode,
) {
    let Some(partition_info) = partition_info else {
        return;
    };
    let defs = partition_info.definitions.as_deref().unwrap_or(&[]);
    let cols = partition_info.columns.as_deref().unwrap_or(&[]);

    let mut default_partition_definitions = true;
    if partition_info.type_ == PartitionTypeHash || partition_info.type_ == PartitionTypeKey {
        for (i, def) in defs.iter().enumerate() {
            if def.name.o != format!("p{i}") {
                default_partition_definitions = false;
                break;
            }
            if !def.comment.is_empty() || def.placement_policy_ref.is_some() {
                default_partition_definitions = false;
                break;
            }
        }

        if default_partition_definitions {
            if partition_info.type_ == PartitionTypeHash {
                let _ = write!(
                    buf,
                    "\nPARTITION BY HASH ({}) PARTITIONS {}",
                    partition_info.expr, partition_info.num
                );
            } else {
                buf.push_str("\nPARTITION BY KEY (");
                write_column_list_to_buffer(partition_info, sql_mode, buf);
                buf.push(')');
                let _ = write!(buf, " PARTITIONS {}", partition_info.num);
            }
            return;
        }
    }

    if !cols.is_empty() {
        if partition_info.type_ == PartitionTypeKey {
            let _ = write!(buf, "\nPARTITION BY {} (", partition_info.type_.to_string());
        } else {
            let _ = write!(
                buf,
                "\nPARTITION BY {} COLUMNS(",
                partition_info.type_.to_string()
            );
        }
        write_column_list_to_buffer(partition_info, sql_mode, buf);
        buf.push_str(")\n(");
    } else {
        let _ = write!(
            buf,
            "\nPARTITION BY {} ({})\n(",
            partition_info.type_.to_string(),
            partition_info.expr
        );
    }

    append_partition_defs(partition_info, buf, sql_mode);
    buf.push(')');
}

/// AppendPartitionDefs formats the partition definition list for `SHOW CREATE TABLE`.
// go: AppendPartitionDefs L1
pub fn append_partition_defs(partition_info: &PartitionInfo, buf: &mut String, sql_mode: SQLMode) {
    let defs = partition_info.definitions.as_deref().unwrap_or(&[]);
    for (i, def) in defs.iter().enumerate() {
        if i > 0 {
            buf.push_str(",\n ");
        }
        let _ = write!(buf, "PARTITION {}", escape_ident(&def.name.o, sql_mode));
        if partition_info.type_ == PartitionTypeRange {
            let less_than = def.less_than.as_deref().unwrap_or(&[]);
            let less_thans: Vec<String> = less_than.iter().map(|v| hex_if_non_print(v)).collect();
            let _ = write!(buf, " VALUES LESS THAN ({})", less_thans.join(","));
        } else if partition_info.type_ == PartitionTypeList {
            let in_values_outer = def.in_values.as_deref().unwrap_or(&[]);
            if in_values_outer.is_empty()
                || (in_values_outer.len() == 1
                    && in_values_outer[0].as_deref().is_some_and(|inner| {
                        inner.len() == 1 && gostd::equal_fold(&inner[0], "DEFAULT")
                    }))
            {
                buf.push_str(" DEFAULT");
            } else {
                let mut values = String::new();
                for (j, in_values_opt) in in_values_outer.iter().enumerate() {
                    if j > 0 {
                        values.push(',');
                    }
                    let in_values = in_values_opt.as_deref().unwrap_or(&[]);
                    if in_values.len() > 1 {
                        values.push('(');
                        let tmp_vals: Vec<String> =
                            in_values.iter().map(|v| hex_if_non_print(v)).collect();
                        values.push_str(&tmp_vals.join(","));
                        values.push(')');
                    } else if in_values.len() == 1 {
                        values.push_str(&hex_if_non_print(&in_values[0]));
                    }
                }
                let _ = write!(buf, " VALUES IN ({values})");
            }
        }
        if !def.comment.is_empty() {
            let _ = write!(buf, " COMMENT '{}'", output_format(def.comment.as_bytes()));
        }
        if let Some(ref policy) = def.placement_policy_ref {
            let _ = write!(
                buf,
                " /*T![placement] PLACEMENT POLICY={} */",
                escape_ident(&policy.name.o, sql_mode)
            );
        }
    }
}
