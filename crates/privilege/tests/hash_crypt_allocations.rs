//! Allocation budget of `caching_sha2_password` / `tidb_sm3_password` verification
//! (Go `pkg/parser/auth/caching_sha2_test.go` `TestHashCryptAllocations`, upstream fix `73240`).
//!
//! Go v8.5.8 `hashCrypt` builds a `len(password)^2` buffer for digest DP (steps 13-15), and
//! full authentication runs it before the password is known to be right: a client sending a
//! ~200 KB password made the server allocate ~40 GB. The fix hashes the repeated password
//! incrementally. This test counts the bytes this thread allocates while verifying passwords
//! of growing length through the production entry point `check_hashing_password`, and keeps
//! the budget linear in the password length (the old code allocates 4 MiB for 2048 bytes).
//! Go measures one round of `hashCrypt`; a stored digest has at least 1000 rounds, so the
//! per-round allocations that do not depend on the password (the one-shot SM3 hash allocates
//! its padding block each round, as in Go) are measured with an empty password and subtracted.
//!
//! It is its own test binary because it installs a counting global allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use tidb_base::mysql;
use tidb_privilege::auth_crypto::check_hashing_password;

struct CountingAlloc;

static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static COUNT_THIS_THREAD: Cell<bool> = const { Cell::new(false) };
}

#[inline]
fn count(bytes: usize) {
    if COUNT_THIS_THREAD.try_with(Cell::get).unwrap_or(false) {
        ALLOC_BYTES.fetch_add(bytes, Ordering::Relaxed);
    }
}

// SAFETY: forwards every call to `System` unchanged; only counts the requested sizes.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        // SAFETY: same contract as the caller's.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: same contract as the caller's.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        // SAFETY: same contract as the caller's.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(new_size);
        // SAFETY: same contract as the caller's.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

/// Bytes allocated on this thread while running `f`.
fn allocated_by<F: FnOnce()>(f: F) -> usize {
    ALLOC_BYTES.store(0, Ordering::Relaxed);
    COUNT_THIS_THREAD.with(|c| c.set(true));
    f();
    COUNT_THIS_THREAD.with(|c| c.set(false));
    ALLOC_BYTES.load(Ordering::Relaxed)
}

#[test]
fn hash_crypt_allocations_are_linear_in_password_length() {
    // A well-formed `$A$001$` digest (salt 01234567890123456789, 1000 rounds) that no tested
    // password matches: verification runs the whole algorithm, as for a wrong password.
    let digest = b"$A$001$01234567890123456789DNqfbUS3KF2i3eAp7mzNRoCNpPERpdYQN3rQulIHZjA";
    let verify = |plugin: &str, password: &str| {
        let mut result = None;
        let allocated = allocated_by(|| {
            result = Some(check_hashing_password(digest, password, plugin));
        });
        let matched = result.unwrap().expect("well-formed digest");
        (matched, allocated)
    };
    for plugin in [mysql::AuthCachingSha2Password, mysql::AuthTiDBSM3Password] {
        let (_, baseline) = verify(plugin, "");
        eprintln!("{plugin}/empty password: {baseline} bytes allocated (baseline)");
        for length in [128usize, 512, 2048] {
            let (matched, allocated) = verify(plugin, &"p".repeat(length));
            assert!(!matched, "{plugin}/{length}: must not match");
            eprintln!("{plugin}/{length}-byte password: {allocated} bytes allocated");
            // Same budget as Go: linear, well below the old quadratic allocation.
            let budget = baseline + 64 * 1024 + 64 * length;
            assert!(
                allocated < budget,
                "{plugin}/{length}-byte password allocated {allocated} bytes, budget {budget}"
            );
        }
    }
}
