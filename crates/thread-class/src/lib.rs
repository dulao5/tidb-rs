//! The kernel's idle scheduling class (Linux `SCHED_IDLE`) for the calling thread. No Go
//! counterpart: the Go runtime does not set the class of its threads.
//!
//! A crate of its own so that `tidb-runtime`, which uses it, can forbid unsafe code.

use std::io;

/// Puts the calling thread in the idle class: it gets the CPU time that threads of the normal
/// class leave, and next to nothing while they use all of it.
///
/// There is no way back without extra privileges, and a thread it starts is in the same class
/// (`SCHED_RESET_ON_FORK` changes only real-time classes).
///
/// Fails where the system has no such class (`Unsupported`) or does not allow the call, as some
/// container sandboxes do.
#[cfg(target_os = "linux")]
// glue: sched_setscheduler(2)
pub fn enter_idle() -> io::Result<()> {
    let param = libc::sched_param { sched_priority: 0 };
    // SAFETY: thread 0 is the calling one, and the kernel only reads `param`, which outlives
    // the call. The system call itself because musl's wrapper only returns ENOSYS.
    #[allow(unsafe_code)]
    let r = unsafe {
        libc::syscall(
            libc::SYS_sched_setscheduler,
            0,
            libc::SCHED_IDLE,
            &raw const param,
        )
    };
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// See the Linux version.
#[cfg(not(target_os = "linux"))]
// glue: no such class
pub fn enter_idle() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "the idle scheduling class exists only on Linux",
    ))
}

/// Whether the calling thread is in the idle class.
// glue: sched_getscheduler(2)
pub fn is_idle() -> bool {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: takes no pointers; thread 0 is the calling one.
        #[allow(unsafe_code)]
        let policy = unsafe { libc::syscall(libc::SYS_sched_getscheduler, 0) };
        policy == i64::from(libc::SCHED_IDLE)
    }
    #[cfg(not(target_os = "linux"))]
    false
}
