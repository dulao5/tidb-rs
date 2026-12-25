//! `HeldLocation`: `time.Local` and `time.UTC` are held by reference, other zones by count.

use std::sync::Arc;

use tidb_base::gostd::time::{self, HeldLocation};

#[test]
fn local_and_utc_are_held_without_a_reference_count() {
    assert!(matches!(time::local().into(), HeldLocation::Static(l) if time::is_local(l)));
    assert!(matches!(time::utc().into(), HeldLocation::Static(l) if time::is_utc(l)));

    let zone = time::fixed_zone("UTC+9", 9 * 3600);
    let held = HeldLocation::from(Arc::clone(&zone));
    assert!(matches!(&held, HeldLocation::Shared(l) if Arc::ptr_eq(l, &zone)));
    assert_eq!(Arc::strong_count(&zone), 2);
}

#[test]
fn time_keeps_the_identity_of_its_location() {
    let now = time::now();
    assert!(time::is_local(&now.location()));
    assert!(time::is_local(&now.clone().location()));
    assert!(time::is_utc(&now.in_loc(&time::utc()).location()));
    let zone = time::fixed_zone("UTC+9", 9 * 3600);
    assert!(Arc::ptr_eq(&now.in_loc(&zone).location(), &zone));
}
