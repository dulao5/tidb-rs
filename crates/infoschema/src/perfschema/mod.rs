//! `pkg/infoschema/perfschema`: predefined `PERFORMANCE_SCHEMA` virtual tables (block D06.6).

pub(crate) mod const_tables;
pub mod init;
pub mod tables;

pub use init::init;
pub use tables::is_predefined_table;
