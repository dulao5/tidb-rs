//! go-file: pkg/session/cursor/tracker.go
//!
//! Per-session server-side cursor tracker (`cursor.Tracker`, `cursor.Handle`, `cursor.State`),
//! used by `execStmtResult.TryDetach` and `ProcessInfo` (`ReportMinStartTS`).

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::RwLock;

/// State of an active server-side cursor (`pkg/session/cursor/state.go:18`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct State {
    pub start_ts: u64,
}

/// Handle is used to read the state of or close a tracked cursor.
pub trait Handle: Send + Sync + fmt::Debug {
    fn id(&self) -> isize;
    fn get_state(&self) -> State;
    fn close(&self);
}

/// Tracker tracks the state of active detached cursors inside a session.
pub trait Tracker: Send + Sync + fmt::Debug {
    fn new_cursor(&self, state: State) -> Arc<dyn Handle>;
    fn get_cursor(&self, id: isize) -> Option<Arc<dyn Handle>>;
    fn range_cursor(&self, f: &mut dyn FnMut(&dyn Handle) -> bool);
}

/// Concrete [`Tracker`] implementation (`pkg/session/cursor/tracker.go:31`).
pub struct CursorTracker {
    cursors: RwLock<HashMap<isize, Arc<CursorHandle>>>,
    id_alloc: AtomicI64,
}

impl fmt::Debug for CursorTracker {
    // glue: Debug impl for ProcessInfo
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CursorTracker")
            .field("len", &self.cursors.read().len())
            .finish()
    }
}

/// NewTracker creates a new cursor tracker.
// go: NewTracker L1
pub fn new_tracker() -> Arc<CursorTracker> {
    Arc::new(CursorTracker {
        cursors: RwLock::new(HashMap::new()),
        id_alloc: AtomicI64::new(0),
    })
}

impl CursorTracker {
    // go: cursorTracker.remove L1
    fn remove(&self, id: isize) {
        self.cursors.write().remove(&id);
    }

    /// Creates a tracked cursor handle bound to `self` (`Arc<CursorTracker>`).
    // go: cursorTracker.NewCursor L1
    pub fn new_cursor_arc(self: &Arc<Self>, state: State) -> Arc<CursorHandle> {
        let id = self.id_alloc.fetch_add(1, Ordering::AcqRel) as isize + 1;
        let cursor = Arc::new(CursorHandle {
            id,
            state,
            tracker: Arc::downgrade(self),
        });
        self.cursors.write().insert(id, Arc::clone(&cursor));
        cursor
    }
}

impl Tracker for Arc<CursorTracker> {
    // glue: trait delegation to CursorTracker::new_cursor_arc
    fn new_cursor(&self, state: State) -> Arc<dyn Handle> {
        CursorTracker::new_cursor_arc(self, state)
    }

    // go: cursorTracker.GetCursor L1
    fn get_cursor(&self, id: isize) -> Option<Arc<dyn Handle>> {
        self.cursors
            .read()
            .get(&id)
            .map(|c| Arc::clone(c) as Arc<dyn Handle>)
    }

    // go: cursorTracker.RangeCursor L1
    fn range_cursor(&self, f: &mut dyn FnMut(&dyn Handle) -> bool) {
        let snapshot: Vec<Arc<CursorHandle>> = self.cursors.read().values().cloned().collect();
        for c in snapshot {
            if !f(c.as_ref()) {
                break;
            }
        }
    }
}

/// Concrete [`Handle`] implementation (`pkg/session/cursor/tracker.go:75`).
pub struct CursorHandle {
    id: isize,
    state: State,
    tracker: Weak<CursorTracker>,
}

impl fmt::Debug for CursorHandle {
    // glue: Debug impl for Handle trait bound
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CursorHandle")
            .field("id", &self.id)
            .field("state", &self.state)
            .finish()
    }
}

impl Handle for CursorHandle {
    // go: cursorHandle.ID L1
    fn id(&self) -> isize {
        self.id
    }

    // go: cursorHandle.GetState L1
    fn get_state(&self) -> State {
        self.state
    }

    // go: cursorHandle.Close L1
    fn close(&self) {
        if let Some(tracker) = self.tracker.upgrade() {
            tracker.remove(self.id);
        }
    }
}

impl Drop for CursorHandle {
    // glue: guarantee cursor deregistration on unwind/drop
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_tracker_create_get_range_close() {
        let tracker: Arc<dyn Tracker> = Arc::new(new_tracker());
        let h1 = tracker.new_cursor(State { start_ts: 100 });
        let h2 = tracker.new_cursor(State { start_ts: 200 });
        assert_ne!(h1.id(), h2.id());
        assert_eq!(
            tracker.get_cursor(h1.id()).unwrap().get_state().start_ts,
            100
        );
        assert_eq!(
            tracker.get_cursor(h2.id()).unwrap().get_state().start_ts,
            200
        );

        let mut seen = Vec::new();
        tracker.range_cursor(&mut |h| {
            seen.push(h.get_state().start_ts);
            true
        });
        seen.sort_unstable();
        assert_eq!(seen, vec![100, 200]);

        h1.close();
        assert!(tracker.get_cursor(h1.id()).is_none());
        assert!(tracker.get_cursor(h2.id()).is_some());

        // Range callback can safely close handles without deadlocking.
        tracker.range_cursor(&mut |h| {
            h.close();
            true
        });
        assert!(tracker.get_cursor(h2.id()).is_none());
    }
}
