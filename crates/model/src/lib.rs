//! Port of Go TiDB v8.5.8 `pkg/meta/model` (block D06.1): the schema structs that Go TiDB
//! stores in TiKV as JSON, their `encoding/json` form, and their methods.
//!
//! The structs, constants and JSON encoders/decoders are generated from Go reflection by the
//! tracker's `govec/cmd/rsgen -model` (`*_gen.rs`); the Go methods are ported by hand in the
//! modules named after the Go files. See `specs/D06.1-model/`.

#![forbid(unsafe_code)]
// N13 rule 5 (M-SHARE): a clone of an `Arc` is written `Arc::clone(&x)`, so a bare `.clone()`
// is always a value clone (Go `Clone`).
#![warn(clippy::clone_on_ref_ptr)]

mod any;
mod bdr;
mod col_infos;
mod column;
mod consts_gen;
mod db;
mod gocopy;
pub use gocopy::{GoCopy, make_mut};
mod gotime;
mod index;
mod job;
mod placement;
mod reorg;
mod resource_group;
mod strict_fast;
mod table;
mod types_etc;
mod types_gen;

pub use any::AnyValue;
pub use bdr::*;
pub use col_infos::ColInfos;
pub use column::{
    DefaultValueRef, find_column_info, find_column_info_by_id, gen_removing_obj_name,
    gen_unique_changing_column_name, new_extra_handle_col_info, new_extra_phys_tbl_id_col_info,
};
pub use consts_gen::*;
pub use db::*;
pub use index::*;
pub use job::*;
pub use resource_group::*;
pub use strict_fast::{TableInfoZeroAstHeader, validate_table_info_json_zero_ast};
pub use table::*;
pub use types_etc::*;
pub use types_gen::*;
