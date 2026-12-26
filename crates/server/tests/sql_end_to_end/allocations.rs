//! How often a cached prepared SELECT allocates, from the packet of `COM_STMT_EXECUTE` to its
//! answer.
//!
//! The limits are about 12% above what was measured. When one fails, look for the new allocation
//! on the path of every statement first; raise the limit only for a reason that the PR gives.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use tidb_base::mysql;
use tidb_parser::auth::UserIdentity;
use tidb_privilege::cache::{Handle, MySQLPrivilege, UserRecord};
use tidb_privilege::privileges::UserPrivileges;

use crate::client::{Client, Param, Setup};

thread_local! {
    /// The allocations of this thread: a `#[tokio::test]` runs the client and the server on one.
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

struct Counting;

// SAFETY: every call goes to `System` unchanged; the counter does not allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.set(ALLOCATIONS.get() + 1);
        // SAFETY: the caller's contract is that of `System`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.set(ALLOCATIONS.get() + 1);
        // SAFETY: as above.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: as above.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[tokio::test]
async fn a_cached_prepared_select() {
    // The privileges are checked at every execution, as in the server.
    let mut privileges = MySQLPrivilege::new();
    privileges.add_user(UserRecord::new("%", "root", mysql::SelectPriv));
    let handle = Arc::new(Handle::new(privileges));
    let mut c = Client::connect(Setup {
        user: UserIdentity {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            ..Default::default()
        },
        session: Box::new(|s| {
            let user = UserPrivileges::new("root", "%", handle);
            s.set_privilege_manager(Some(Arc::new(user)));
        }),
        ..Default::default()
    })
    .await;
    // Measured: 170 and 550.
    const EXECUTIONS: u32 = 200;
    for (sql, plan, limit) in [
        ("SELECT c FROM e2e WHERE id = ?", "Point_Get", 190),
        ("SELECT c FROM e2e WHERE id > ?", "TableReader", 620),
    ] {
        let explained = c.rows(&format!("EXPLAIN {}", sql.replace('?', "1"))).await;
        assert!(
            explained.iter().any(|r| r[0].contains(plan)),
            "{explained:?}"
        );
        let p = c.prepare(sql).await.unwrap();
        for id in 0..5 {
            c.execute(p.id, &[Param::Int(id)]).await.unwrap();
        }
        assert_eq!(c.rows("SELECT @@last_plan_from_cache").await, [["1"]]);
        let before = ALLOCATIONS.get();
        for id in 0..EXECUTIONS {
            c.execute(p.id, &[Param::Int(id.into())]).await.unwrap();
        }
        let each = (ALLOCATIONS.get() - before) / u64::from(EXECUTIONS);
        println!("{plan}: {each} allocations");
        assert!(each <= limit, "{plan}: {each} allocations, limit {limit}");
        // Only this thread's allocations are counted: far fewer means that the statement runs in
        // another thread now and the limit checks nothing.
        assert!(each >= limit / 2, "{plan}: only {each} allocations");
    }
}
