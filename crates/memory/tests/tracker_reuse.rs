//! Reuse of trackers from one statement to the next: assignments that change nothing write
//! nothing, and everything else must still take effect.

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use tidb_memory::action::{ActionRef, LogOnExceed};
use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
use tidb_memory::tracker::{Tracker, new_global_tracker, new_tracker};

fn is_killer(t: &Tracker, k: &Arc<SqlKiller>) -> bool {
    t.killer().is_some_and(|cur| Arc::ptr_eq(&cur, k))
}

#[test]
fn ensure_killer_follows_every_other_way_to_change_the_killer() {
    let (a, b) = (
        Arc::new(SqlKiller::default()),
        Arc::new(SqlKiller::default()),
    );
    let mut t = new_tracker(1, -1);
    t.ensure_killer(&a);
    assert!(is_killer(&t, &a));
    // The same killer again takes no reference.
    let refs = Arc::strong_count(&a);
    t.ensure_killer(&a);
    assert_eq!(Arc::strong_count(&a), refs);
    t.ensure_killer(&b);
    assert!(is_killer(&t, &b));
    t.set_killer(None);
    t.ensure_killer(&b);
    assert!(is_killer(&t, &b));
    t.set_killer(Some(Arc::clone(&a)));
    t.ensure_killer(&b);
    assert!(is_killer(&t, &b));
    Arc::get_mut(&mut t).unwrap().reset_for_reuse();
    assert!(t.killer().is_none());
    t.ensure_killer(&b);
    assert!(is_killer(&t, &b));
}

#[test]
fn unbind_removes_actions_set_in_any_way() {
    let action = || LogOnExceed::new(1) as ActionRef;
    let mut t = new_tracker(1, 100);
    for _ in 0..2 {
        t.set_action_on_exceed(Some(action()));
        t.fallback_old_and_set_new_action_for_soft_limit(Some(action()));
        assert!(t.get_fallback_for_test(false).is_some());
        t.unbind_actions();
        assert!(t.get_fallback_for_test(false).is_none());
    }
    Arc::get_mut(&mut t).unwrap().reinit(1, 100, Some(action()));
    assert!(t.get_fallback_for_test(false).is_some());
    t.unbind_actions();
    assert!(t.get_fallback_for_test(false).is_none());
}

#[test]
fn reinit_leaves_nothing_of_the_last_statement() {
    let parent = new_tracker(9, -1);
    let mut t = new_tracker(1, 100);
    t.set_killer(Some(Arc::new(SqlKiller::default())));
    t.session_id.store(7, SeqCst);
    t.attach_to(&parent).unwrap();
    t.consume(10).unwrap();
    assert!(t.is_child_of(&parent));
    t.detach_without_resetting_killer().unwrap();
    assert!(!t.is_child_of(&parent));
    assert_eq!(parent.bytes_consumed(), 0);

    Arc::get_mut(&mut t).unwrap().reinit(3, 50, None);
    assert_eq!((t.label(), t.get_bytes_limit()), (3, 50));
    assert_eq!((t.bytes_consumed(), t.max_consumed()), (0, 0));
    assert_eq!(t.session_id.load(SeqCst), 0);
    assert!(t.killer().is_none() && t.get_parent().is_none());
    assert!(t.get_fallback_for_test(false).is_none());
}

#[test]
fn is_child_of_tells_parents_apart() {
    let (a, b) = (new_tracker(1, -1), new_tracker(2, -1));
    let global = new_global_tracker(3, -1);
    let t = new_tracker(4, -1);
    assert!(!t.is_child_of(&a));
    t.attach_to(&a).unwrap();
    assert!(t.is_child_of(&a) && !t.is_child_of(&b));
    t.attach_to(&b).unwrap();
    assert!(t.is_child_of(&b) && !t.is_child_of(&a));
    t.detach().unwrap();
    t.attach_to(&global).unwrap();
    assert!(t.is_child_of(&global));
    t.detach().unwrap();
    assert!(!t.is_child_of(&global));
}

#[test]
fn reset_clears_a_signal_and_always_starts_a_new_epoch() {
    let k = SqlKiller::default();
    k.reset();
    assert_eq!(k.get_kill_signal(), 0);
    k.send_kill_signal(QueryInterrupted);
    assert_eq!(k.get_kill_signal(), QueryInterrupted);
    k.reset();
    assert_eq!(k.get_kill_signal(), 0);
    k.send_kill_signal(QueryInterrupted);
    assert_eq!(k.get_kill_signal(), QueryInterrupted);
}
