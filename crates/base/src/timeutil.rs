//! go-file: pkg/util/timeutil/time_zone.go
//!
//! Timezone helper for DAG request construction (D00.3, carried with D12.1 Part 2A).

use std::collections::HashMap;
use std::sync::{Arc, Once, OnceLock, RwLock};

use crate::Error;
use crate::gostd::time::{self, Location};

static LOC_CACHE: OnceLock<RwLock<HashMap<String, Arc<Location>>>> = OnceLock::new();

/// LoadLocation loads time.Location by IANA timezone name, mapping `"System"` to the local
/// system location and caching resolved locations (matching Go `timeutil.LoadLocation` /
/// `locCache.getLoc`).
// go: LoadLocation L1
pub fn load_location(name: &str) -> Result<Arc<Location>, Error> {
    if name == "System" {
        return Ok(time::local());
    }
    let cache = LOC_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Some(loc) = cache.read().unwrap_or_else(|e| e.into_inner()).get(name) {
        return Ok(Arc::clone(loc));
    }
    if let Ok(loc) = time::load_location(name) {
        cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_owned(), Arc::clone(&loc));
        return Ok(loc);
    }
    Err(Error::plain(format!("invalid name for timezone {name}")))
}

/// ConstructTimeZone constructs timezone by name first. When the timezone name
/// is set, the daylight saving problem must be considered. Otherwise the
/// timezone offset in seconds east of UTC is used to construct the timezone.
// go: ConstructTimeZone L1
pub fn construct_time_zone(name: &str, offset: i32) -> Result<Arc<Location>, Error> {
    if !name.is_empty() {
        return load_location(name);
    }
    Ok(time::fixed_zone("", offset))
}

/// Zone returns the current timezone name and timezone offset in seconds.
/// In compatible with MySQL, we change `SystemLocation` to `System`.
// go: Zone L1
pub fn zone(loc: &Arc<Location>) -> (String, i64) {
    let (_, offset) = time::now().in_loc(loc).zone();
    let mut name = loc.string().to_owned();
    // when we found name is "System", we have no choice but push down
    // "System" to TiKV side.
    if name == "Local" {
        name = "System".to_owned();
    }

    (name, i64::from(offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zone_utc_fixed_and_local() {
        assert_eq!(zone(&time::utc()), ("UTC".to_owned(), 0));
        let fixed = time::fixed_zone("", 8 * 3600);
        assert_eq!(zone(&fixed), (String::new(), 8 * 3600));
        let named = time::fixed_zone("Asia/Shanghai", 8 * 3600);
        assert_eq!(zone(&named), ("Asia/Shanghai".to_owned(), 8 * 3600));
        let local_loc = time::local();
        let (local_name, local_offset) = zone(&local_loc);
        let (_, expected_offset) = time::now().in_loc(&local_loc).zone();
        assert_eq!(local_offset, i64::from(expected_offset));
        if local_loc.string() == "Local" {
            assert_eq!(local_name, "System");
        } else {
            assert_eq!(local_name, local_loc.string());
        }
        assert_eq!(construct_time_zone("UTC", 0).unwrap().string(), "UTC");
        let fixed_tz = construct_time_zone("", 8 * 3600).unwrap();
        assert_eq!(zone(&fixed_tz).1, 8 * 3600);
        assert_eq!(
            construct_time_zone("System", 0).unwrap().string(),
            time::local().string()
        );
        assert_eq!(
            construct_time_zone("Local", 0).unwrap().string(),
            time::local().string()
        );
        let err = construct_time_zone("NoSuch/Zone_XYZ", 0).unwrap_err();
        assert_eq!(err.to_string(), "invalid name for timezone NoSuch/Zone_XYZ");
        assert!(construct_time_zone("system", 0).is_err());
    }
}

/// systemTZ is current TiDB's system timezone name. Go's `init` stores "System" while it is
/// still empty: an empty value reads as "System" here ([`system_tz_load`]).
static SYSTEM_TZ: RwLock<String> = RwLock::new(String::new());

/// `systemTZ.Load()`, with the "System" Go's `init` stores.
// glue: systemTZ.Load() after the systemTZ part of time_zone.go's init
fn system_tz_load() -> String {
    let tz = SYSTEM_TZ.read().unwrap_or_else(|e| e.into_inner());
    if tz.is_empty() {
        "System".to_owned()
    } else {
        tz.clone()
    }
}

static SET_SYS_TZ_ONCE: Once = Once::new();

/// SetSystemTZ sets systemTZ by the value loaded from mysql.tidb.
// go: SetSystemTZ L1
pub fn set_system_tz(name: &str) {
    SET_SYS_TZ_ONCE.call_once(|| {
        *SYSTEM_TZ.write().unwrap_or_else(|e| e.into_inner()) = name.to_owned();
    });
}

/// GetSystemTZ gets the value of systemTZ, an error is returned if systemTZ is not properly set.
// go: GetSystemTZ L1
pub fn get_system_tz() -> Result<String, String> {
    let system_tz = system_tz_load();
    if system_tz == "System" || system_tz.is_empty() {
        return Err("variable `systemTZ` is not properly set".to_owned());
    }
    Ok(system_tz)
}

#[cfg(test)]
mod system_tz_tests {
    use super::*;

    #[test]
    fn set_once_then_get() {
        assert_eq!(
            get_system_tz(),
            Err("variable `systemTZ` is not properly set".to_owned())
        );
        set_system_tz("Asia/Tokyo");
        set_system_tz("UTC");
        assert_eq!(get_system_tz(), Ok("Asia/Tokyo".to_owned()));
    }
}
