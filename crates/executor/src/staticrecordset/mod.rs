//! Detached static and cursor-tracked record sets (`pkg/executor/staticrecordset`).

pub mod cursorrecordset;
pub mod recordset;

pub use cursorrecordset::{CursorRecordSet, wrap_record_set_with_cursor};
pub use recordset::{StaticRecordSet, new};
