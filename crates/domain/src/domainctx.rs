//! go-file: pkg/domain/domainctx.go
//!
//! Context accessor for extracting [`Domain`] from a [`ValueStoreContext`].

use std::sync::Arc;

use tidb_base::contextutil::ValueStoreContext;

use crate::domain::Domain;

/// GetDomain gets domain from context.
// go: GetDomain L1
pub fn get_domain(ctx: &dyn ValueStoreContext) -> Option<Arc<Domain>> {
    ctx.get_domain()?.downcast::<Domain>().ok()
}
