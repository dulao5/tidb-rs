//! `PlanCacheTracker` answers reads from a packed copy of its state: it must agree with the
//! state behind the lock after every way to change it.

use tidb_base::contextutil::{
    DefaultNoCache, PlanCacheState, PlanCacheTracker, SessionNonPrepared, SessionPrepared,
    new_plan_cache_tracker,
};

fn check(t: &PlanCacheTracker, want: &PlanCacheState) {
    assert_eq!(&t.save(), want);
    assert_eq!(t.use_cache(), want.use_cache);
    assert_eq!(t.plan_cache_unqualified(), want.plan_cache_unqualified);
}

#[test]
fn reads_agree_with_the_locked_state() {
    let t = new_plan_cache_tracker(None);
    let mut want = PlanCacheState::default();
    check(&t, &want);
    // Every setter twice: the second call changes nothing.
    for _ in 0..2 {
        t.enable_plan_cache();
        want.use_cache = true;
        check(&t, &want);
        t.set_cache_type(SessionPrepared);
        want.cache_type = SessionPrepared;
        check(&t, &want);
        t.set_force_plan_cache(true);
        want.force_plan_cache = true;
        check(&t, &want);
        t.set_always_warn_skip_cache(true);
        want.always_warn_skip_cache = true;
        check(&t, &want);
    }
    let saved = t.save();
    t.set_force_plan_cache(false);
    want.force_plan_cache = false;
    t.set_always_warn_skip_cache(false);
    want.always_warn_skip_cache = false;
    t.set_cache_type(DefaultNoCache);
    want.cache_type = DefaultNoCache;
    check(&t, &want);
    t.restore(saved.clone());
    check(&t, &saved);
    t.reset_state();
    check(&t, &PlanCacheState::default());
    // A state that differs from the default only in its cache type is reset too.
    t.set_cache_type(SessionNonPrepared);
    t.reset_state();
    check(&t, &PlanCacheState::default());
}

#[test]
fn a_skip_reason_turns_the_cache_off_until_the_reset() {
    let t = new_plan_cache_tracker(None);
    t.set_cache_type(SessionNonPrepared);
    t.enable_plan_cache();
    t.set_skip_plan_cache("reason");
    assert!(!t.use_cache());
    assert_eq!(t.plan_cache_unqualified(), t.save().plan_cache_unqualified);
    assert!(!t.plan_cache_unqualified().is_empty());
    t.reset_state();
    assert!(t.plan_cache_unqualified().is_empty() && !t.use_cache());
}
