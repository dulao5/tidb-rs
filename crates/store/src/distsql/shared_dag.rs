//! The DAG request of a reader, shared by the requests and executors that send it, and by the
//! executions of a cached plan.
//!
//! Go shares one `*tipb.DAGRequest` pointer per execution and marshals it for every request.
//! Here a DAG request is immutable while shared, so its marshalled form is kept next to it.

use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use protobuf::Message;
use tidb_base::Error;

use super::request_builder::normalize_dag_request_for_marshal;

struct Inner {
    dag: tipb::DagRequest,
    encoded: OnceLock<Vec<u8>>,
}

/// A DAG request and, once a request was built from it, its marshalled form. A clone shares
/// both; [`Self::update`] gives the caller its own copy first.
///
/// The non-nullable fields are always set ([`normalize_dag_request_for_marshal`]).
#[derive(Clone)]
pub struct SharedDag(Arc<Inner>);

impl SharedDag {
    /// Changes the DAG request. Other clones keep the old one.
    pub fn update<R>(&mut self, f: impl FnOnce(&mut tipb::DagRequest) -> R) -> R {
        if let Some(inner) = Arc::get_mut(&mut self.0) {
            inner.encoded.take();
            let r = f(&mut inner.dag);
            normalize_dag_request_for_marshal(&mut inner.dag);
            return r;
        }
        let mut dag = self.0.dag.clone();
        let r = f(&mut dag);
        *self = Self::from(dag);
        r
    }

    /// Asks TiKV for the execution summaries.
    pub fn collect_execution_summaries(&mut self) {
        if !self.get_collect_execution_summaries() {
            self.update(|dag| dag.set_collect_execution_summaries(true));
        }
    }

    /// The marshalled DAG request.
    pub fn encoded(&self) -> Result<&[u8], Error> {
        if let Some(data) = self.0.encoded.get() {
            return Ok(data);
        }
        let data = self
            .0
            .dag
            .write_to_bytes()
            .map_err(|e| Error::plain(e.to_string()))?;
        Ok(self.0.encoded.get_or_init(|| data))
    }

    /// Whether both share one DAG request.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl From<tipb::DagRequest> for SharedDag {
    fn from(mut dag: tipb::DagRequest) -> Self {
        normalize_dag_request_for_marshal(&mut dag);
        Self(Arc::new(Inner {
            dag,
            encoded: OnceLock::new(),
        }))
    }
}

impl Default for SharedDag {
    fn default() -> Self {
        Self::from(tipb::DagRequest::default())
    }
}

impl Deref for SharedDag {
    type Target = tipb::DagRequest;

    fn deref(&self) -> &tipb::DagRequest {
        &self.0.dag
    }
}

impl std::fmt::Debug for SharedDag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.dag.fmt(f)
    }
}

/// The place in a reader plan for the DAG request its first execution built.
///
/// A copy of the plan starts empty, because the copier may change the pushed-down plans. Only a
/// copy that differs in nothing but the scan ranges may keep the content ([`Self::share`]).
#[derive(Default)]
pub struct DagSlot(Arc<OnceLock<SharedDag>>);

impl DagSlot {
    /// The same place, for a copy of the plan that differs only in the scan ranges.
    pub fn share(&self) -> Self {
        Self(Arc::clone(&self.0))
    }

    /// The stored DAG request.
    pub fn get(&self) -> Option<&SharedDag> {
        self.0.get()
    }

    /// Stores `dag` unless there is one already.
    pub fn fill(&self, dag: &SharedDag) {
        let _ = self.0.set(dag.clone());
    }
}

impl Clone for DagSlot {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for DagSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DagSlot")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(flags: u64) -> SharedDag {
        let mut dag = tipb::DagRequest::default();
        dag.set_flags(flags);
        SharedDag::from(dag)
    }

    #[test]
    fn an_update_leaves_the_other_clones_alone_and_encodes_anew() {
        let first = dag(1);
        let before = first.encoded().unwrap().to_vec();
        let mut second = first.clone();
        assert!(first.ptr_eq(&second));
        assert_eq!(
            first.encoded().unwrap().as_ptr(),
            second.encoded().unwrap().as_ptr()
        );

        second.update(|dag| dag.set_flags(2));
        assert_eq!(first.get_flags(), 1);
        assert_eq!(first.encoded().unwrap(), before);
        assert_eq!(second.encoded().unwrap(), dag(2).encoded().unwrap());

        // The only owner changes it in place; the old encoding must be gone.
        second.update(|dag| dag.set_flags(3));
        assert_eq!(second.encoded().unwrap(), dag(3).encoded().unwrap());
    }

    #[test]
    fn a_plan_copy_starts_with_an_empty_slot_unless_shared() {
        let slot = DagSlot::default();
        slot.fill(&dag(1));
        slot.fill(&dag(2));
        assert_eq!(slot.get().unwrap().get_flags(), 1);
        assert!(slot.clone().get().is_none());
        assert_eq!(slot.share().get().unwrap().get_flags(), 1);

        // A slot shared before the first execution sees what that execution stored.
        let early = DagSlot::default();
        let copy = early.share();
        copy.fill(&dag(4));
        assert_eq!(early.get().unwrap().get_flags(), 4);
    }
}
