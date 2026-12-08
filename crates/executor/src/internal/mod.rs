//! `pkg/executor/internal`: the executor interface and base executor (`exec`), the apply
//! cache (`applycache`), the DAG request builders (`builder`), and the vectorized group
//! checker (`vecgroupchecker`).

pub mod applycache;
pub mod builder;
pub mod exec;
pub mod util;
pub mod vecgroupchecker;
