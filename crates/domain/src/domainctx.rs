//! go-file: pkg/domain/domainctx.go
//!
//! Context accessor for retrieving the [`Domain`] attached to a [`ValueStoreContext`].

use std::sync::Arc;

use tidb_base::contextutil::ValueStoreContext;

use crate::Domain;

/// GetDomain gets domain from context (`pkg/domain/domainctx.go:22-28`).
// go: GetDomain L1
pub fn get_domain(ctx: &dyn ValueStoreContext) -> Option<Arc<Domain>> {
    ctx.get_domain()?.downcast::<Domain>().ok()
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use tidb_base::contextutil::ValueStoreContext;

    use super::get_domain;
    use crate::domain::tests::mock_test_domain;

    struct FakeCtx {
        domain: Option<Arc<dyn Any + Send + Sync>>,
    }

    impl ValueStoreContext for FakeCtx {
        fn set_value(&self, _key: &'static str, _value: Arc<dyn Any + Send + Sync>) {}
        fn value(&self, _key: &'static str) -> Option<Arc<dyn Any + Send + Sync>> {
            None
        }
        fn clear_value(&self, _key: &'static str) {}
        fn get_domain(&self) -> Option<Arc<dyn Any + Send + Sync>> {
            self.domain.as_ref().map(Arc::clone)
        }
    }

    #[test]
    fn get_domain_downcasts_domain_or_returns_none() {
        let empty = FakeCtx { domain: None };
        assert!(get_domain(&empty).is_none());

        let wrong_type = FakeCtx {
            domain: Some(Arc::new(42u64)),
        };
        assert!(get_domain(&wrong_type).is_none());

        let dom = mock_test_domain();
        let with_dom = FakeCtx {
            domain: Some(Arc::clone(&dom) as Arc<dyn Any + Send + Sync>),
        };
        let got = get_domain(&with_dom).expect("domain downcast succeeds");
        assert!(Arc::ptr_eq(&got, &dom));
    }
}
