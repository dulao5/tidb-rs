//! `get_global_config` keeps the config a thread saw last: a new config must be visible to
//! every thread at its next read, and a reference taken before keeps the old one.

use std::sync::{Arc, Barrier};

use tidb_base::config::{get_global_config, get_global_config_arc, store_global_config};

#[test]
fn every_thread_sees_a_stored_config_at_its_next_read() {
    let old = get_global_config();
    let old_port = old.port;
    let start = Arc::new(Barrier::new(5));
    let stored = Arc::new(Barrier::new(5));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (start, stored) = (Arc::clone(&start), Arc::clone(&stored));
            std::thread::spawn(move || {
                assert_eq!(get_global_config().port, old_port);
                start.wait();
                stored.wait();
                get_global_config().port
            })
        })
        .collect();
    start.wait();
    let mut new = (*get_global_config_arc()).clone();
    new.port = old_port + 1;
    store_global_config(Arc::new(new));
    stored.wait();
    for r in readers {
        assert_eq!(r.join().unwrap(), old_port + 1);
    }
    assert_eq!(get_global_config().port, old_port + 1);
    assert_eq!(old.port, old_port);
}
