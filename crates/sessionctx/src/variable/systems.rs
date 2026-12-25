//! The storage of Go's `SessionVars.systems` (`map[string]string`).

use std::collections::HashMap;

use super::names::{
    CharacterSetClient, CharacterSetConnection, CharacterSetResults, CollationConnection,
    Timestamp, TxnIsolation,
};
use super::tidb_defs::DefaultWeekFormat;

/// The variables that every statement reads. Their values are stored in the struct instead of
/// the map.
const HOT: [&str; 9] = [
    CharacterSetConnection,
    CollationConnection,
    CharacterSetClient,
    CharacterSetResults,
    "wait_timeout",
    TxnIsolation,
    Timestamp,
    DefaultWeekFormat,
    "block_encryption_mode",
];

#[inline]
fn hot_slot(name: &str) -> Option<usize> {
    HOT.iter().position(|hot| *hot == name)
}

/// The session values of the system variables, by name.
///
/// A session stores several hundred of them, so one lookup in the map misses the CPU caches
/// more than once, and a statement makes about fifteen. Nearly all of those are for the few
/// names in [`HOT`]. This is not a Go port: Go reads one map.
#[derive(Debug, Default, Clone)]
pub struct Systems {
    hot: [Option<String>; HOT.len()],
    rest: HashMap<String, String>,
}

impl Systems {
    #[inline]
    pub fn get(&self, name: &str) -> Option<&String> {
        match hot_slot(name) {
            Some(slot) => self.hot[slot].as_ref(),
            None => self.rest.get(name),
        }
    }

    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    pub fn insert(&mut self, name: String, value: String) -> Option<String> {
        match hot_slot(&name) {
            Some(slot) => self.hot[slot].replace(value),
            None => self.rest.insert(name, value),
        }
    }

    /// All names and values, in no particular order (as a Go map).
    pub fn iter(&self) -> impl Iterator<Item = (&str, &String)> {
        let hot = HOT.iter().zip(&self.hot);
        hot.filter_map(|(name, value)| Some((*name, value.as_ref()?)))
            .chain(self.rest.iter().map(|(name, value)| (name.as_str(), value)))
    }
}

impl<const N: usize> From<[(String, String); N]> for Systems {
    fn from(values: [(String, String); N]) -> Self {
        let mut systems = Systems::default();
        for (name, value) in values {
            systems.insert(name, value);
        }
        systems
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads and writes give the same answers as one map, for the names stored apart and others.
    #[test]
    fn behaves_like_one_map() {
        let mut systems = Systems::default();
        let mut map = HashMap::<String, String>::new();
        let names = || {
            HOT.into_iter()
                .chain(["sql_mode", "wait_timeout2", "", "Timestamp"])
        };
        for round in 0..2 {
            for (i, name) in names().enumerate() {
                assert_eq!(systems.get(name), map.get(name), "{name}");
                assert_eq!(systems.contains_key(name), map.contains_key(name), "{name}");
                let value = format!("{round}-{i}");
                assert_eq!(
                    systems.insert(name.to_owned(), value.clone()),
                    map.insert(name.to_owned(), value),
                    "{name}"
                );
            }
        }
        let mut all: Vec<_> = systems.iter().collect();
        let mut expected: Vec<_> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
        all.sort();
        expected.sort();
        assert_eq!(all, expected);
        assert_eq!(all.len(), names().count());
    }
}
