//! Single-pass zero-AST strict JSON key & scalar validator for [`TableInfo`] (D06.3 S5,
//! `specs/D06.3-infoschema/part2-560-spec.md` §7.2).
//!
//! **Soundness Invariant**: whenever [`validate_table_info_json_zero_ast`] returns `Some(hdr)`,
//! [`TableInfo::unmarshal_json_strict`] is guaranteed to accept the same bytes with **zero**
//! unknown fields (neither zero-valued nor non-zero-valued), `version <= TableInfoVersion5`,
//! and matching `(id, name.O, version)`. Any uncertain or edge case (unknown key, key escapes,
//! non-ASCII keys, duplicate keys, `version > 5`, non-null byte slices / RFC 3339 timestamps,
//! excessive nesting, reordered nested keys before `name`, or type/range mismatch) returns `None`
//! so the caller safely falls back to Stage 2 full `TableInfo::unmarshal_json_strict`.
//!
//! All field whitelists are borrowed directly from the authoritative `JSON_FIELDS` / `JSON_NAMES`
//! / `USER_IDENTITY_FIELDS` constants in `types_gen.rs` and `tidb-parser`.

use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;

use crate::{
    ChangeStateInfo, ColumnInfo, ConstraintInfo, ExchangePartitionInfo, FKInfo, IndexColumn,
    IndexInfo, PartitionDefinition, PartitionInfo, PartitionState, PolicyRefInfo, SequenceInfo,
    SessionInfo, SoftdeleteInfo, StatsOptions, TTLInfo, TableAffinityInfo, TableInfo,
    TableInfoVersion5, TableLockInfo, TiFlashReplicaInfo, USER_IDENTITY_FIELDS, UpdateIndexInfo,
    VectorIndexInfo, ViewInfo,
};

/// Metadata header extracted by [`validate_table_info_json_zero_ast`] on a Stage-1 accept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableInfoZeroAstHeader {
    pub id: i64,
    pub name_o: String,
    pub version: u16,
}

/// Conservative recursion cap for the recursive Stage-1 validator; deeper valid documents
/// (up to Go's 10,000 limit) safely fall back to Stage 2's iterative decoder.
const MAX_STAGE1_DEPTH: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SchemaKind {
    TableInfo,
    ColumnInfo,
    ChangeStateInfo,
    IndexInfo,
    IndexColumn,
    VectorIndexInfo,
    ConstraintInfo,
    FKInfo,
    PartitionInfo,
    PartitionDefinition,
    PartitionState,
    UpdateIndexInfo,
    ViewInfo,
    UserIdentity,
    SequenceInfo,
    TableLockInfo,
    SessionInfo,
    TiFlashReplicaInfo,
    PolicyRefInfo,
    StatsOptions,
    ExchangePartitionInfo,
    TTLInfo,
    TableAffinityInfo,
    SoftdeleteInfo,
    FieldType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FieldRule {
    I64,
    Isize,
    U8,
    U16,
    U64,
    Usize,
    F64,
    Bool,
    Str,
    AnyValue,
    CiStr,
    Obj(SchemaKind),
    ArrayOf(SchemaKind),
    ArrayOfCiStr,
    ArrayOfStr,
    ArrayOfArrayOfStr,
    ArrayOfI64,
    ArrayOfBool,
    DependencesMap,
    DdlChangedIndexMap,
    NullOnlyFallback,
}

struct SchemaSpec {
    fields: &'static [&'static str],
    rules: &'static [FieldRule],
}

const TABLE_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,                                    // 0: id
    FieldRule::CiStr,                                  // 1: name
    FieldRule::Str,                                    // 2: charset
    FieldRule::Str,                                    // 3: collate
    FieldRule::ArrayOf(SchemaKind::ColumnInfo),        // 4: cols
    FieldRule::ArrayOf(SchemaKind::IndexInfo),         // 5: index_info
    FieldRule::ArrayOf(SchemaKind::ConstraintInfo),    // 6: constraint_info
    FieldRule::ArrayOf(SchemaKind::FKInfo),            // 7: fk_info
    FieldRule::U8,                                     // 8: state
    FieldRule::Bool,                                   // 9: pk_is_handle
    FieldRule::Bool,                                   // 10: is_common_handle
    FieldRule::U16,                                    // 11: common_handle_version
    FieldRule::Str,                                    // 12: comment
    FieldRule::I64,                                    // 13: auto_inc_id
    FieldRule::I64,                                    // 14: auto_inc_id_extra
    FieldRule::I64,                                    // 15: auto_id_cache
    FieldRule::I64,                                    // 16: auto_rand_id
    FieldRule::I64,                                    // 17: max_col_id
    FieldRule::I64,                                    // 18: max_idx_id
    FieldRule::I64,                                    // 19: max_fk_id
    FieldRule::I64,                                    // 20: max_cst_id
    FieldRule::U64,                                    // 21: update_timestamp
    FieldRule::I64,                                    // 22: old_schema_id
    FieldRule::U64,                                    // 23: ShardRowIDBits
    FieldRule::U64,                                    // 24: max_shard_row_id_bits
    FieldRule::U64,                                    // 25: auto_random_bits
    FieldRule::U64,                                    // 26: auto_random_range_bits
    FieldRule::U64,                                    // 27: pre_split_regions
    FieldRule::Obj(SchemaKind::PartitionInfo),         // 28: partition
    FieldRule::Str,                                    // 29: compression
    FieldRule::Obj(SchemaKind::ViewInfo),              // 30: view
    FieldRule::Obj(SchemaKind::SequenceInfo),          // 31: sequence
    FieldRule::Obj(SchemaKind::TableLockInfo),         // 32: Lock
    FieldRule::U16,                                    // 33: version
    FieldRule::Obj(SchemaKind::TiFlashReplicaInfo),    // 34: tiflash_replica
    FieldRule::Bool,                                   // 35: is_columnar
    FieldRule::U8,                                     // 36: temp_table_type
    FieldRule::Isize,                                  // 37: cache_table_status
    FieldRule::Obj(SchemaKind::PolicyRefInfo),         // 38: policy_ref_info
    FieldRule::Obj(SchemaKind::StatsOptions),          // 39: stats_options
    FieldRule::Obj(SchemaKind::ExchangePartitionInfo), // 40: exchange_partition_info
    FieldRule::Obj(SchemaKind::TTLInfo),               // 41: ttl_info
    FieldRule::Obj(SchemaKind::TableAffinityInfo),     // 42: affinity
    FieldRule::Bool,                                   // 43: is_active_active
    FieldRule::Obj(SchemaKind::SoftdeleteInfo),        // 44: softdelete_info
    FieldRule::U64,                                    // 45: revision
    FieldRule::U8,                                     // 46: mode
];

const COLUMN_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,                              // 0: id
    FieldRule::CiStr,                            // 1: name
    FieldRule::Isize,                            // 2: offset
    FieldRule::AnyValue,                         // 3: origin_default
    FieldRule::NullOnlyFallback,                 // 4: origin_default_bit
    FieldRule::AnyValue,                         // 5: default
    FieldRule::NullOnlyFallback,                 // 6: default_bit
    FieldRule::Bool,                             // 7: default_is_expr
    FieldRule::Str,                              // 8: generated_expr_string
    FieldRule::Bool,                             // 9: generated_stored
    FieldRule::DependencesMap,                   // 10: dependences
    FieldRule::Obj(SchemaKind::FieldType),       // 11: type
    FieldRule::Obj(SchemaKind::FieldType),       // 12: changing_type
    FieldRule::U8,                               // 13: state
    FieldRule::Str,                              // 14: comment
    FieldRule::Bool,                             // 15: hidden
    FieldRule::Obj(SchemaKind::ChangeStateInfo), // 16: change_state_info
    FieldRule::U64,                              // 17: version
];

const CHANGE_STATE_INFO_RULES: &[FieldRule] = &[
    FieldRule::Isize, // 0: relative_col_offset
];

const INDEX_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,                              // 0: id
    FieldRule::CiStr,                            // 1: idx_name
    FieldRule::CiStr,                            // 2: tbl_name
    FieldRule::ArrayOf(SchemaKind::IndexColumn), // 3: idx_cols
    FieldRule::U8,                               // 4: state
    FieldRule::U8,                               // 5: backfill_state
    FieldRule::Str,                              // 6: comment
    FieldRule::Isize,                            // 7: index_type
    FieldRule::Bool,                             // 8: is_unique
    FieldRule::Bool,                             // 9: is_primary
    FieldRule::Bool,                             // 10: is_invisible
    FieldRule::Bool,                             // 11: is_global
    FieldRule::Bool,                             // 12: mv_index
    FieldRule::Obj(SchemaKind::VectorIndexInfo), // 13: vector_index
    FieldRule::Str,                              // 14: partial_condition_expr_string
    FieldRule::ArrayOf(SchemaKind::IndexColumn), // 15: affect_column
    FieldRule::U8,                               // 16: global_index_version
];

const INDEX_COLUMN_RULES: &[FieldRule] = &[
    FieldRule::CiStr, // 0: name
    FieldRule::Isize, // 1: offset
    FieldRule::Isize, // 2: length
    FieldRule::Bool,  // 3: using_changing_type
];

const VECTOR_INDEX_INFO_RULES: &[FieldRule] = &[
    FieldRule::U64, // 0: dimension
    FieldRule::Str, // 1: distance_metric
];

const CONSTRAINT_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,          // 0: id
    FieldRule::CiStr,        // 1: constraint_name
    FieldRule::CiStr,        // 2: tbl_name
    FieldRule::ArrayOfCiStr, // 3: constraint_cols
    FieldRule::Bool,         // 4: enforced
    FieldRule::Bool,         // 5: in_column
    FieldRule::Str,          // 6: expr_string
    FieldRule::U8,           // 7: state
];

const FK_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,          // 0: id
    FieldRule::CiStr,        // 1: fk_name
    FieldRule::CiStr,        // 2: ref_schema
    FieldRule::CiStr,        // 3: ref_table
    FieldRule::ArrayOfCiStr, // 4: ref_cols
    FieldRule::ArrayOfCiStr, // 5: cols
    FieldRule::Isize,        // 6: on_delete
    FieldRule::Isize,        // 7: on_update
    FieldRule::U8,           // 8: state
    FieldRule::Isize,        // 9: version
];

const PARTITION_INFO_RULES: &[FieldRule] = &[
    FieldRule::Isize,                                    // 0: type
    FieldRule::Str,                                      // 1: expr
    FieldRule::ArrayOfCiStr,                             // 2: columns
    FieldRule::Bool,                                     // 3: enable
    FieldRule::Bool,                                     // 4: is_empty_columns
    FieldRule::ArrayOf(SchemaKind::PartitionDefinition), // 5: definitions
    FieldRule::ArrayOf(SchemaKind::PartitionDefinition), // 6: adding_definitions
    FieldRule::ArrayOf(SchemaKind::PartitionDefinition), // 7: dropping_definitions
    FieldRule::ArrayOfI64,                               // 8: new_partition_ids
    FieldRule::ArrayOfI64,                               // 9: original_partition_ids_order
    FieldRule::ArrayOf(SchemaKind::PartitionState),      // 10: states
    FieldRule::U64,                                      // 11: num
    FieldRule::U8,                                       // 12: ddl_action
    FieldRule::U8,                                       // 13: ddl_state
    FieldRule::I64,                                      // 14: new_table_id
    FieldRule::Isize,                                    // 15: ddl_type
    FieldRule::Str,                                      // 16: ddl_expr
    FieldRule::ArrayOfCiStr,                             // 17: ddl_columns
    FieldRule::ArrayOf(SchemaKind::UpdateIndexInfo),     // 18: ddl_update_indexes
    FieldRule::DdlChangedIndexMap,                       // 19: ddl_changed_index
];

const PARTITION_DEFINITION_RULES: &[FieldRule] = &[
    FieldRule::I64,                            // 0: id
    FieldRule::CiStr,                          // 1: name
    FieldRule::ArrayOfStr,                     // 2: less_than
    FieldRule::ArrayOfArrayOfStr,              // 3: in_values
    FieldRule::Obj(SchemaKind::PolicyRefInfo), // 4: policy_ref_info
    FieldRule::Str,                            // 5: comment
];

const PARTITION_STATE_RULES: &[FieldRule] = &[
    FieldRule::I64, // 0: id
    FieldRule::U8,  // 1: state
];

const UPDATE_INDEX_INFO_RULES: &[FieldRule] = &[
    FieldRule::Str,  // 0: index_name
    FieldRule::Bool, // 1: global
];

const VIEW_INFO_RULES: &[FieldRule] = &[
    FieldRule::Isize,                         // 0: view_algorithm
    FieldRule::Obj(SchemaKind::UserIdentity), // 1: view_definer
    FieldRule::Isize,                         // 2: view_security
    FieldRule::Str,                           // 3: view_select
    FieldRule::Isize,                         // 4: view_checkoption
    FieldRule::ArrayOfCiStr,                  // 5: view_cols
];

const USER_IDENTITY_RULES: &[FieldRule] = &[
    FieldRule::Str,  // 0: Username
    FieldRule::Str,  // 1: Hostname
    FieldRule::Bool, // 2: CurrentUser
    FieldRule::Str,  // 3: AuthUsername
    FieldRule::Str,  // 4: AuthHostname
    FieldRule::Str,  // 5: AuthPlugin
];

const SEQUENCE_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,  // 0: sequence_start
    FieldRule::Bool, // 1: sequence_cache
    FieldRule::Bool, // 2: sequence_cycle
    FieldRule::I64,  // 3: sequence_min_value
    FieldRule::I64,  // 4: sequence_max_value
    FieldRule::I64,  // 5: sequence_increment
    FieldRule::I64,  // 6: sequence_cache_value
    FieldRule::Str,  // 7: sequence_comment
];

const TABLE_LOCK_INFO_RULES: &[FieldRule] = &[
    FieldRule::U8,                               // 0: Tp
    FieldRule::ArrayOf(SchemaKind::SessionInfo), // 1: Sessions
    FieldRule::U8,                               // 2: State
    FieldRule::U64,                              // 3: TS
];

const SESSION_INFO_RULES: &[FieldRule] = &[
    FieldRule::Str, // 0: ServerID
    FieldRule::U64, // 1: SessionID
];

const TIFLASH_REPLICA_INFO_RULES: &[FieldRule] = &[
    FieldRule::U64,        // 0: Count
    FieldRule::ArrayOfStr, // 1: LocationLabels
    FieldRule::Bool,       // 2: Available
    FieldRule::ArrayOfI64, // 3: AvailablePartitionIDs
];

const POLICY_REF_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,   // 0: id
    FieldRule::CiStr, // 1: name
];

const STATS_OPTIONS_RULES: &[FieldRule] = &[
    FieldRule::NullOnlyFallback, // 0: window_start
    FieldRule::NullOnlyFallback, // 1: window_end
    FieldRule::U8,               // 2: repeat_type
    FieldRule::Usize,            // 3: repeat_interval
    FieldRule::Bool,             // 4: auto_recalc
    FieldRule::U8,               // 5: column_choice
    FieldRule::ArrayOfCiStr,     // 6: column_list
    FieldRule::U64,              // 7: sample_num
    FieldRule::F64,              // 8: sample_rate
    FieldRule::U64,              // 9: buckets
    FieldRule::U64,              // 10: topn
    FieldRule::Usize,            // 11: concurrency
];

const EXCHANGE_PARTITION_INFO_RULES: &[FieldRule] = &[
    FieldRule::I64,  // 0: exchange_partition_id
    FieldRule::I64,  // 1: exchange_partition_def_id
    FieldRule::Bool, // 2: exchange_partition_flag
];

const TTL_INFO_RULES: &[FieldRule] = &[
    FieldRule::CiStr, // 0: column
    FieldRule::Str,   // 1: interval_expr
    FieldRule::Isize, // 2: interval_time_unit
    FieldRule::Bool,  // 3: enable
    FieldRule::Str,   // 4: job_interval
];

const TABLE_AFFINITY_INFO_RULES: &[FieldRule] = &[
    FieldRule::Str, // 0: level
];

const SOFTDELETE_INFO_RULES: &[FieldRule] = &[
    FieldRule::Str,  // 0: retention
    FieldRule::Bool, // 1: job_enable
    FieldRule::Str,  // 2: job_interval
];

const FIELD_TYPE_RULES: &[FieldRule] = &[
    FieldRule::U8,          // 0: Tp
    FieldRule::Usize,       // 1: Flag
    FieldRule::Isize,       // 2: Flen
    FieldRule::Isize,       // 3: Decimal
    FieldRule::Str,         // 4: Charset
    FieldRule::Str,         // 5: Collate
    FieldRule::ArrayOfStr,  // 6: Elems
    FieldRule::ArrayOfBool, // 7: ElemsIsBinaryLit
    FieldRule::Bool,        // 8: Array
];

#[inline]
const fn schema_spec(kind: SchemaKind) -> SchemaSpec {
    match kind {
        SchemaKind::TableInfo => SchemaSpec {
            fields: TableInfo::JSON_FIELDS,
            rules: TABLE_INFO_RULES,
        },
        SchemaKind::ColumnInfo => SchemaSpec {
            fields: ColumnInfo::JSON_FIELDS,
            rules: COLUMN_INFO_RULES,
        },
        SchemaKind::ChangeStateInfo => SchemaSpec {
            fields: ChangeStateInfo::JSON_FIELDS,
            rules: CHANGE_STATE_INFO_RULES,
        },
        SchemaKind::IndexInfo => SchemaSpec {
            fields: IndexInfo::JSON_FIELDS,
            rules: INDEX_INFO_RULES,
        },
        SchemaKind::IndexColumn => SchemaSpec {
            fields: IndexColumn::JSON_FIELDS,
            rules: INDEX_COLUMN_RULES,
        },
        SchemaKind::VectorIndexInfo => SchemaSpec {
            fields: VectorIndexInfo::JSON_FIELDS,
            rules: VECTOR_INDEX_INFO_RULES,
        },
        SchemaKind::ConstraintInfo => SchemaSpec {
            fields: ConstraintInfo::JSON_FIELDS,
            rules: CONSTRAINT_INFO_RULES,
        },
        SchemaKind::FKInfo => SchemaSpec {
            fields: FKInfo::JSON_FIELDS,
            rules: FK_INFO_RULES,
        },
        SchemaKind::PartitionInfo => SchemaSpec {
            fields: PartitionInfo::JSON_FIELDS,
            rules: PARTITION_INFO_RULES,
        },
        SchemaKind::PartitionDefinition => SchemaSpec {
            fields: PartitionDefinition::JSON_FIELDS,
            rules: PARTITION_DEFINITION_RULES,
        },
        SchemaKind::PartitionState => SchemaSpec {
            fields: PartitionState::JSON_FIELDS,
            rules: PARTITION_STATE_RULES,
        },
        SchemaKind::UpdateIndexInfo => SchemaSpec {
            fields: UpdateIndexInfo::JSON_FIELDS,
            rules: UPDATE_INDEX_INFO_RULES,
        },
        SchemaKind::ViewInfo => SchemaSpec {
            fields: ViewInfo::JSON_FIELDS,
            rules: VIEW_INFO_RULES,
        },
        SchemaKind::UserIdentity => SchemaSpec {
            fields: USER_IDENTITY_FIELDS,
            rules: USER_IDENTITY_RULES,
        },
        SchemaKind::SequenceInfo => SchemaSpec {
            fields: SequenceInfo::JSON_FIELDS,
            rules: SEQUENCE_INFO_RULES,
        },
        SchemaKind::TableLockInfo => SchemaSpec {
            fields: TableLockInfo::JSON_FIELDS,
            rules: TABLE_LOCK_INFO_RULES,
        },
        SchemaKind::SessionInfo => SchemaSpec {
            fields: SessionInfo::JSON_FIELDS,
            rules: SESSION_INFO_RULES,
        },
        SchemaKind::TiFlashReplicaInfo => SchemaSpec {
            fields: TiFlashReplicaInfo::JSON_FIELDS,
            rules: TIFLASH_REPLICA_INFO_RULES,
        },
        SchemaKind::PolicyRefInfo => SchemaSpec {
            fields: PolicyRefInfo::JSON_FIELDS,
            rules: POLICY_REF_INFO_RULES,
        },
        SchemaKind::StatsOptions => SchemaSpec {
            fields: StatsOptions::JSON_FIELDS,
            rules: STATS_OPTIONS_RULES,
        },
        SchemaKind::ExchangePartitionInfo => SchemaSpec {
            fields: ExchangePartitionInfo::JSON_FIELDS,
            rules: EXCHANGE_PARTITION_INFO_RULES,
        },
        SchemaKind::TTLInfo => SchemaSpec {
            fields: TTLInfo::JSON_FIELDS,
            rules: TTL_INFO_RULES,
        },
        SchemaKind::TableAffinityInfo => SchemaSpec {
            fields: TableAffinityInfo::JSON_FIELDS,
            rules: TABLE_AFFINITY_INFO_RULES,
        },
        SchemaKind::SoftdeleteInfo => SchemaSpec {
            fields: SoftdeleteInfo::JSON_FIELDS,
            rules: SOFTDELETE_INFO_RULES,
        },
        SchemaKind::FieldType => SchemaSpec {
            fields: &FieldType::JSON_NAMES,
            rules: FIELD_TYPE_RULES,
        },
    }
}

/// Cursor-hinted field lookup matching `gostd::json::find_field` (exact match first, then ASCII
/// case-insensitive fold). In canonical TiDB JSON, keys appear in `JSON_FIELDS` declaration order,
/// so the fast path hits on the very first byte comparison (`O(1)`).
#[inline]
fn find_field_hinted(
    fields: &'static [&'static str],
    key: &[u8],
    hint: &mut usize,
) -> Option<usize> {
    let h = *hint;
    if h < fields.len() && fields[h].as_bytes() == key {
        *hint = h + 1;
        return Some(h);
    }
    for (idx, f) in fields.iter().enumerate().skip(h) {
        if f.as_bytes() == key {
            *hint = idx + 1;
            return Some(idx);
        }
    }
    for (idx, f) in fields.iter().enumerate().take(h) {
        if f.as_bytes() == key {
            return Some(idx);
        }
    }
    // Exact match failed; try ASCII case-insensitive match (matching Go's `find_field`).
    for (idx, f) in fields.iter().enumerate() {
        if f.as_bytes().eq_ignore_ascii_case(key) {
            return Some(idx);
        }
    }
    None
}

struct ZeroAstScanner<'a> {
    b: &'a [u8],
    i: usize,
    depth: usize,
}

impl<'a> ZeroAstScanner<'a> {
    #[inline]
    fn new(b: &'a [u8]) -> Self {
        Self { b, i: 0, depth: 0 }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.b.get(self.i).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        while let Some(&c) = self.b.get(self.i) {
            if matches!(c, b' ' | b'\t' | b'\r' | b'\n') {
                self.i += 1;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn expect_byte(&mut self, want: u8) -> Option<()> {
        if self.b.get(self.i) == Some(&want) {
            self.i += 1;
            Some(())
        } else {
            None
        }
    }

    #[inline]
    fn skip_literal(&mut self, lit: &[u8]) -> Option<()> {
        if self.b[self.i..].starts_with(lit) {
            self.i += lit.len();
            Some(())
        } else {
            None
        }
    }

    #[inline]
    fn try_skip_null(&mut self) -> Option<bool> {
        self.skip_ws();
        if self.peek() == Some(b'n') {
            self.skip_literal(b"null")?;
            Some(true)
        } else {
            Some(false)
        }
    }

    /// Reads an unescaped printable-ASCII JSON object key (`0x20..0x80`, no `\` or `"`).
    /// Any key with escapes or non-ASCII bytes returns `None` to trigger Stage-2 fallback.
    #[inline]
    fn read_plain_ascii_key(&mut self) -> Option<&'a [u8]> {
        self.skip_ws();
        self.expect_byte(b'"')?;
        let start = self.i;
        let b = self.b;
        while self.i < b.len() {
            let c = b[self.i];
            if c == b'"' {
                let slice = &b[start..self.i];
                self.i += 1;
                return Some(slice);
            }
            if c == b'\\' || !(0x20..0x80).contains(&c) {
                return None;
            }
            self.i += 1;
        }
        None
    }

    /// Reads a plain unescaped valid UTF-8 JSON string (no `\`, no control bytes `< 0x20`).
    #[inline]
    fn read_plain_utf8_str(&mut self) -> Option<&'a str> {
        self.skip_ws();
        self.expect_byte(b'"')?;
        let start = self.i;
        let b = self.b;
        while self.i < b.len() {
            let c = b[self.i];
            if c == b'"' {
                let slice = &b[start..self.i];
                self.i += 1;
                return std::str::from_utf8(slice).ok();
            }
            if c == b'\\' || c < 0x20 {
                return None;
            }
            self.i += 1;
        }
        None
    }

    /// Validates and skips any syntactically valid JSON string (including valid escapes).
    #[inline]
    fn skip_string(&mut self) -> Option<()> {
        self.skip_ws();
        self.expect_byte(b'"')?;
        let b = self.b;
        while self.i < b.len() {
            let c = b[self.i];
            if c == b'"' {
                self.i += 1;
                return Some(());
            }
            if c < 0x20 {
                return None;
            }
            if c == b'\\' {
                self.i += 1;
                let esc = *b.get(self.i)?;
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.i += 1,
                    b'u' => {
                        let hex = b.get(self.i + 1..self.i + 5)?;
                        if !hex.iter().all(u8::is_ascii_hexdigit) {
                            return None;
                        }
                        self.i += 5;
                    }
                    _ => return None,
                }
            } else {
                self.i += 1;
            }
        }
        None
    }

    #[inline]
    fn skip_str_or_null(&mut self) -> Option<()> {
        if self.try_skip_null()? {
            return Some(());
        }
        self.skip_string()
    }

    #[inline]
    fn skip_bool_or_null(&mut self) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'n' => self.skip_literal(b"null"),
            b't' => self.skip_literal(b"true"),
            b'f' => self.skip_literal(b"false"),
            _ => None,
        }
    }

    /// Parses a JSON integer token (no decimal, no exponent, no leading `+`) in `0..=max`, or
    /// `null` (returning `Ok(None)`). Matches `gostd::json::Decoder::uint`.
    #[inline]
    fn parse_uint_or_null(&mut self, max: u64) -> Option<Option<u64>> {
        if self.try_skip_null()? {
            return Some(None);
        }
        let b = self.b;
        let first = *b.get(self.i)?;
        let val = match first {
            b'0' => {
                self.i += 1;
                0u64
            }
            b'1'..=b'9' => {
                let mut acc = u64::from(first - b'0');
                self.i += 1;
                while let Some(&c) = b.get(self.i) {
                    if c.is_ascii_digit() {
                        acc = acc.checked_mul(10)?.checked_add(u64::from(c - b'0'))?;
                        if acc > max {
                            return None;
                        }
                        self.i += 1;
                    } else {
                        break;
                    }
                }
                acc
            }
            _ => return None,
        };
        if val > max {
            return None;
        }
        // Reject trailing fraction/exponent/extra digits (e.g. `01`, `1.0`, `1e2`).
        if matches!(self.peek(), Some(b'0'..=b'9' | b'.' | b'e' | b'E')) {
            return None;
        }
        Some(Some(val))
    }

    /// Parses a JSON signed integer token (no decimal, no exponent, no leading `+`) in
    /// `min..=max`, or `null` (returning `Ok(None)`). Matches `gostd::json::Decoder::int`.
    #[inline]
    fn parse_int_or_null(&mut self, min: i64, max: i64) -> Option<Option<i64>> {
        if self.try_skip_null()? {
            return Some(None);
        }
        let b = self.b;
        let neg = if b.get(self.i) == Some(&b'-') {
            self.i += 1;
            true
        } else {
            false
        };
        let first = *b.get(self.i)?;
        let mag = match first {
            b'0' => {
                self.i += 1;
                0u64
            }
            b'1'..=b'9' => {
                let mut acc = u64::from(first - b'0');
                self.i += 1;
                while let Some(&c) = b.get(self.i) {
                    if c.is_ascii_digit() {
                        acc = acc.checked_mul(10)?.checked_add(u64::from(c - b'0'))?;
                        self.i += 1;
                    } else {
                        break;
                    }
                }
                acc
            }
            _ => return None,
        };
        if matches!(self.peek(), Some(b'0'..=b'9' | b'.' | b'e' | b'E')) {
            return None;
        }
        let val = if neg {
            if mag == 0 {
                0i64
            } else if mag == (i64::MAX as u64) + 1 {
                i64::MIN
            } else if mag <= i64::MAX as u64 {
                -(mag as i64)
            } else {
                return None;
            }
        } else if mag <= i64::MAX as u64 {
            mag as i64
        } else {
            return None;
        };
        if val < min || val > max {
            return None;
        }
        Some(Some(val))
    }

    /// Validates a JSON number token and ensures it parses as a finite `f64` (matching
    /// `Decoder::float64` and `Decoder::any_opt`).
    #[inline]
    fn skip_finite_number(&mut self) -> Option<()> {
        let start = self.i;
        let b = self.b;
        if b.get(self.i) == Some(&b'-') {
            self.i += 1;
        }
        match *b.get(self.i)? {
            b'0' => self.i += 1,
            b'1'..=b'9' => {
                self.i += 1;
                while b.get(self.i).is_some_and(u8::is_ascii_digit) {
                    self.i += 1;
                }
            }
            _ => return None,
        }
        let mut has_exp = false;
        if b.get(self.i) == Some(&b'.') {
            self.i += 1;
            if !b.get(self.i).is_some_and(u8::is_ascii_digit) {
                return None;
            }
            while b.get(self.i).is_some_and(u8::is_ascii_digit) {
                self.i += 1;
            }
        }
        if matches!(b.get(self.i), Some(b'e' | b'E')) {
            has_exp = true;
            self.i += 1;
            if matches!(b.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !b.get(self.i).is_some_and(u8::is_ascii_digit) {
                return None;
            }
            while b.get(self.i).is_some_and(u8::is_ascii_digit) {
                self.i += 1;
            }
        }
        let raw = &b[start..self.i];
        // Any decimal without exponent and <= 200 bytes is guaranteed finite in f64 (max ~1.8e308);
        // parse via f64 whenever exponent is present or the literal is very long.
        if has_exp || raw.len() > 200 {
            let s = std::str::from_utf8(raw).ok()?;
            let v: f64 = s.parse().ok()?;
            if !v.is_finite() {
                return None;
            }
        }
        Some(())
    }

    #[inline]
    fn skip_f64_or_null(&mut self) -> Option<()> {
        if self.try_skip_null()? {
            return Some(());
        }
        self.skip_finite_number()
    }

    /// Validates an arbitrary JSON value for `AnyValue` (`ColumnInfo.default` / `origin_default`),
    /// enforcing finite `f64` numbers and bounded depth (falling back to Stage 2 past
    /// `MAX_STAGE1_DEPTH`).
    fn skip_any_value(&mut self) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'"' => self.skip_string(),
            b't' => self.skip_literal(b"true"),
            b'f' => self.skip_literal(b"false"),
            b'n' => self.skip_literal(b"null"),
            b'-' | b'0'..=b'9' => self.skip_finite_number(),
            b'[' => {
                self.depth += 1;
                if self.depth > MAX_STAGE1_DEPTH {
                    return None;
                }
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                loop {
                    self.skip_any_value()?;
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b']' => {
                            self.i += 1;
                            self.depth -= 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            b'{' => {
                self.depth += 1;
                if self.depth > MAX_STAGE1_DEPTH {
                    return None;
                }
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                loop {
                    self.skip_string()?;
                    self.skip_ws();
                    self.expect_byte(b':')?;
                    self.skip_any_value()?;
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b'}' => {
                            self.i += 1;
                            self.depth -= 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            _ => None,
        }
    }

    /// Validates a `CIStr` value (`null`, single string, or `{"O": str|null, "L": str|null}`).
    /// When `extract_top_o` is `Some`, requires an object with a non-empty unescaped UTF-8 `"O"`
    /// so Stage 1's extracted table name matches Stage 2 and `nameLRegex` 100%.
    fn validate_cistr(&mut self, extract_top_o: Option<&mut Option<String>>) -> Option<()> {
        self.skip_ws();
        match self.peek()? {
            b'n' => {
                if extract_top_o.is_some() {
                    return None;
                }
                self.skip_literal(b"null")
            }
            b'"' => {
                if extract_top_o.is_some() {
                    return None;
                }
                self.skip_string()
            }
            b'{' => {
                self.depth += 1;
                if self.depth > MAX_STAGE1_DEPTH {
                    return None;
                }
                self.i += 1;
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    self.depth -= 1;
                    return if extract_top_o.is_some() {
                        None
                    } else {
                        Some(())
                    };
                }
                let mut seen: u8 = 0;
                let mut hint = 0usize;
                let mut out_o = extract_top_o;
                loop {
                    let key = self.read_plain_ascii_key()?;
                    let idx = find_field_hinted(CIStr::JSON_FIELDS, key, &mut hint)?;
                    let bit = 1u8 << idx;
                    if (seen & bit) != 0 {
                        return None;
                    }
                    seen |= bit;
                    self.skip_ws();
                    self.expect_byte(b':')?;
                    if idx == 0
                        && let Some(slot) = out_o.as_deref_mut()
                    {
                        let s = self.read_plain_utf8_str()?;
                        // Require an immediate `,` after `"O":"..."` (matching `NameExtractRegexp`
                        // `"O":"...",`) so Stage 1 and `scan_db_tables_strict` agree even if a
                        // nested `cols[].name` follows.
                        if s.is_empty() || self.peek() != Some(b',') {
                            return None;
                        }
                        *slot = Some(s.to_owned());
                    } else {
                        self.skip_str_or_null()?;
                    }
                    self.skip_ws();
                    match self.peek()? {
                        b',' => self.i += 1,
                        b'}' => {
                            self.i += 1;
                            self.depth -= 1;
                            return Some(());
                        }
                        _ => return None,
                    }
                }
            }
            _ => None,
        }
    }

    /// Validates `ColumnInfo.dependences` (`map[string]struct{}`): `null`, `{}`, or an object
    /// whose keys are valid JSON strings and whose values are `null` or empty `{}`.
    fn validate_dependences(&mut self) -> Option<()> {
        if self.try_skip_null()? {
            return Some(());
        }
        self.expect_byte(b'{')?;
        self.depth += 1;
        if self.depth > MAX_STAGE1_DEPTH {
            return None;
        }
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            self.depth -= 1;
            return Some(());
        }
        loop {
            self.skip_string()?;
            self.skip_ws();
            self.expect_byte(b':')?;
            self.skip_ws();
            match self.peek()? {
                b'n' => self.skip_literal(b"null")?,
                b'{' => {
                    self.i += 1;
                    self.skip_ws();
                    self.expect_byte(b'}')?;
                }
                _ => return None,
            }
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    /// Validates `PartitionInfo.ddl_changed_index` (`map[int64]bool`): `null` or an object with
    /// valid `i64` keys (matching `Decoder::int_key`) and `bool | null` values.
    fn validate_ddl_changed_index(&mut self) -> Option<()> {
        if self.try_skip_null()? {
            return Some(());
        }
        self.expect_byte(b'{')?;
        self.depth += 1;
        if self.depth > MAX_STAGE1_DEPTH {
            return None;
        }
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            self.depth -= 1;
            return Some(());
        }
        loop {
            let key = self.read_plain_ascii_key()?;
            let key_str = std::str::from_utf8(key).ok()?;
            key_str.parse::<i64>().ok()?;
            self.skip_ws();
            self.expect_byte(b':')?;
            self.skip_bool_or_null()?;
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    fn validate_array(&mut self, elem_rule: FieldRule) -> Option<()> {
        if self.try_skip_null()? {
            return Some(());
        }
        self.expect_byte(b'[')?;
        self.depth += 1;
        if self.depth > MAX_STAGE1_DEPTH {
            return None;
        }
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.i += 1;
            self.depth -= 1;
            return Some(());
        }
        loop {
            self.validate_field_value(elem_rule)?;
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b']' => {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    #[inline]
    fn validate_field_value(&mut self, rule: FieldRule) -> Option<()> {
        match rule {
            FieldRule::I64 => self.parse_int_or_null(i64::MIN, i64::MAX).map(|_| ()),
            FieldRule::Isize => self
                .parse_int_or_null(isize::MIN as i64, isize::MAX as i64)
                .map(|_| ()),
            FieldRule::U8 => self.parse_uint_or_null(u64::from(u8::MAX)).map(|_| ()),
            FieldRule::U16 => self.parse_uint_or_null(u64::from(u16::MAX)).map(|_| ()),
            FieldRule::U64 => self.parse_uint_or_null(u64::MAX).map(|_| ()),
            FieldRule::Usize => self.parse_uint_or_null(usize::MAX as u64).map(|_| ()),
            FieldRule::F64 => self.skip_f64_or_null(),
            FieldRule::Bool => self.skip_bool_or_null(),
            FieldRule::Str => self.skip_str_or_null(),
            FieldRule::AnyValue => self.skip_any_value(),
            FieldRule::CiStr => self.validate_cistr(None),
            FieldRule::Obj(child) => self.validate_object(child),
            FieldRule::ArrayOf(child) => self.validate_array(FieldRule::Obj(child)),
            FieldRule::ArrayOfCiStr => self.validate_array(FieldRule::CiStr),
            FieldRule::ArrayOfStr => self.validate_array(FieldRule::Str),
            FieldRule::ArrayOfArrayOfStr => self.validate_array(FieldRule::ArrayOfStr),
            FieldRule::ArrayOfI64 => self.validate_array(FieldRule::I64),
            FieldRule::ArrayOfBool => self.validate_array(FieldRule::Bool),
            FieldRule::DependencesMap => self.validate_dependences(),
            FieldRule::DdlChangedIndexMap => self.validate_ddl_changed_index(),
            FieldRule::NullOnlyFallback => {
                if self.try_skip_null()? {
                    Some(())
                } else {
                    None
                }
            }
        }
    }

    fn validate_object(&mut self, kind: SchemaKind) -> Option<()> {
        if self.try_skip_null()? {
            return Some(());
        }
        self.expect_byte(b'{')?;
        self.depth += 1;
        if self.depth > MAX_STAGE1_DEPTH {
            return None;
        }
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.i += 1;
            self.depth -= 1;
            return Some(());
        }
        let spec = schema_spec(kind);
        let mut seen: u64 = 0;
        let mut hint = 0usize;
        loop {
            let key = self.read_plain_ascii_key()?;
            let idx = find_field_hinted(spec.fields, key, &mut hint)?;
            let bit = 1u64 << idx;
            if (seen & bit) != 0 {
                return None;
            }
            seen |= bit;
            self.skip_ws();
            self.expect_byte(b':')?;
            self.validate_field_value(spec.rules[idx])?;
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    self.depth -= 1;
                    return Some(());
                }
                _ => return None,
            }
        }
    }

    fn validate_top_level_table_info(&mut self) -> Option<TableInfoZeroAstHeader> {
        self.skip_ws();
        self.expect_byte(b'{')?;
        self.depth += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            return None;
        }
        let spec = schema_spec(SchemaKind::TableInfo);
        let mut seen: u64 = 0;
        let mut hint = 0usize;
        let mut out_id: Option<i64> = None;
        let mut out_name_o: Option<String> = None;
        let mut out_version: u16 = 0;
        let mut saw_nested_before_name = false;
        loop {
            let key = self.read_plain_ascii_key()?;
            let idx = find_field_hinted(spec.fields, key, &mut hint)?;
            let bit = 1u64 << idx;
            if (seen & bit) != 0 {
                return None;
            }
            seen |= bit;
            self.skip_ws();
            self.expect_byte(b':')?;
            match idx {
                0 => {
                    // `id`: must be positive so Stage 2's `tb_info.id == 0` fallback cannot differ.
                    let id = self.parse_int_or_null(i64::MIN, i64::MAX)??;
                    if id <= 0 {
                        return None;
                    }
                    out_id = Some(id);
                }
                1 => {
                    // `name`: require exact canonical `"name":{"O":"...` before any nested object
                    // so Stage-1's extracted `name_o` matches both `TableInfo.name.o` and
                    // `scan_db_tables_strict`'s `nameLRegex` even on adversarial reordered inputs.
                    if saw_nested_before_name
                        || key != b"name"
                        || !self.b[self.i..].starts_with(b"{\"O\":\"")
                    {
                        return None;
                    }
                    self.validate_cistr(Some(&mut out_name_o))?;
                }
                33 => {
                    // `version`: reject `> TableInfoVersion5` into Stage 2 for structured 1105 isolation.
                    let v = self.parse_uint_or_null(u64::from(u16::MAX))?;
                    if let Some(ver) = v {
                        let ver = ver as u16;
                        if ver > TableInfoVersion5 {
                            return None;
                        }
                        out_version = ver;
                    }
                }
                _ => {
                    if out_name_o.is_none()
                        && matches!(spec.rules[idx], FieldRule::Obj(_) | FieldRule::ArrayOf(_))
                    {
                        saw_nested_before_name = true;
                    }
                    self.validate_field_value(spec.rules[idx])?;
                }
            }
            self.skip_ws();
            match self.peek()? {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    self.depth -= 1;
                    break;
                }
                _ => return None,
            }
        }
        self.skip_ws();
        if self.i != self.b.len() {
            return None;
        }
        let id = out_id?;
        let name_o = out_name_o?;
        Some(TableInfoZeroAstHeader {
            id,
            name_o,
            version: out_version,
        })
    }
}

/// Validates raw [`TableInfo`] JSON bytes in a single zero-AST streaming pass and extracts
/// `(id, name.O, version)`.
///
/// Returns `Some(header)` ONLY when [`TableInfo::unmarshal_json_strict`] is guaranteed to succeed
/// with zero unknown fields (neither zero-valued nor non-zero-valued), `version <= TableInfoVersion5`,
/// and matching `(id, name.O, version)`. Any other input returns `None` to trigger Stage-2 fallback.
pub fn validate_table_info_json_zero_ast(data: &[u8]) -> Option<TableInfoZeroAstHeader> {
    let mut scanner = ZeroAstScanner::new(data);
    scanner.validate_top_level_table_info()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_schema_specs_match_authoritative_field_counts() {
        let all = [
            SchemaKind::TableInfo,
            SchemaKind::ColumnInfo,
            SchemaKind::ChangeStateInfo,
            SchemaKind::IndexInfo,
            SchemaKind::IndexColumn,
            SchemaKind::VectorIndexInfo,
            SchemaKind::ConstraintInfo,
            SchemaKind::FKInfo,
            SchemaKind::PartitionInfo,
            SchemaKind::PartitionDefinition,
            SchemaKind::PartitionState,
            SchemaKind::UpdateIndexInfo,
            SchemaKind::ViewInfo,
            SchemaKind::UserIdentity,
            SchemaKind::SequenceInfo,
            SchemaKind::TableLockInfo,
            SchemaKind::SessionInfo,
            SchemaKind::TiFlashReplicaInfo,
            SchemaKind::PolicyRefInfo,
            SchemaKind::StatsOptions,
            SchemaKind::ExchangePartitionInfo,
            SchemaKind::TTLInfo,
            SchemaKind::TableAffinityInfo,
            SchemaKind::SoftdeleteInfo,
            SchemaKind::FieldType,
        ];
        for kind in all {
            let spec = schema_spec(kind);
            assert_eq!(
                spec.fields.len(),
                spec.rules.len(),
                "rule count mismatch for {kind:?}"
            );
            assert!(
                spec.fields.len() <= 64,
                "{kind:?} exceeds u64 seen-bitmask capacity"
            );
        }
        // Verify special index hooks in `validate_top_level_table_info`.
        assert_eq!(TableInfo::JSON_FIELDS[0], "id");
        assert_eq!(TableInfo::JSON_FIELDS[1], "name");
        assert_eq!(TableInfo::JSON_FIELDS[33], "version");
    }
}
