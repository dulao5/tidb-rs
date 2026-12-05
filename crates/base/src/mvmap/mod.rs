//! go-file: pkg/util/mvmap/mvmap.go
//!
//! `MVMap`, a map of multiple values per key with minimum GC overhead (util block D00.3),
//! ported with its first user, the index lookup join (D12.7): the inner rows of a task are
//! found by their encoded join key.
//!
//! The entries and the key / value bytes are stored in slices addressed by
//! `(sliceIdx, offset)`, as in Go; the zero entry address is the null address (the first
//! entry is an empty one).

// Go names for package-level constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::HashMap;

pub mod fnv;

use fnv::fnv_hash64;

#[derive(Clone, Copy, Debug, Default)]
struct Entry {
    addr: DataAddr,
    key_len: u32,
    val_len: u32,
    next: EntryAddr,
}

#[derive(Debug, Default)]
struct EntryStore {
    slices: Vec<Vec<Entry>>,
    slice_idx: u32,
    slice_len: u32,
}

#[derive(Debug, Default)]
struct DataStore {
    slices: Vec<Vec<u8>>,
    slice_idx: u32,
    slice_len: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct EntryAddr {
    slice_idx: u32,
    offset: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DataAddr {
    slice_idx: u32,
    offset: u32,
}

const maxDataSliceLen: usize = 64 * 1024;
const maxEntrySliceLen: u32 = 8 * 1024;

impl DataStore {
    // go: dataStore.put L1
    fn put(&mut self, key: &[u8], value: &[u8]) -> DataAddr {
        let data_len = (key.len() + value.len()) as u32;
        if self.slice_len != 0 && (self.slice_len + data_len) as usize > maxDataSliceLen {
            self.slices
                .push(Vec::with_capacity(maxDataSliceLen.max(data_len as usize)));
            self.slice_len = 0;
            self.slice_idx += 1;
        }
        let addr = DataAddr {
            slice_idx: self.slice_idx,
            offset: self.slice_len,
        };
        let slice = &mut self.slices[self.slice_idx as usize];
        slice.extend_from_slice(key);
        slice.extend_from_slice(value);
        self.slice_len += data_len;
        addr
    }

    /// The value of `e` when its key is `key`; `None` is Go's nil.
    // go: dataStore.get L1
    fn get(&self, e: Entry, key: &[u8]) -> Option<&[u8]> {
        let slice = &self.slices[e.addr.slice_idx as usize];
        let val_offset = (e.addr.offset + e.key_len) as usize;
        if key != &slice[e.addr.offset as usize..val_offset] {
            return None;
        }
        Some(&slice[val_offset..val_offset + e.val_len as usize])
    }

    // go: dataStore.getEntryData L1
    fn get_entry_data(&self, e: Entry) -> (&[u8], &[u8]) {
        let slice = &self.slices[e.addr.slice_idx as usize];
        let key_offset = e.addr.offset as usize;
        let key = &slice[key_offset..key_offset + e.key_len as usize];
        let val_offset = (e.addr.offset + e.key_len) as usize;
        let value = &slice[val_offset..val_offset + e.val_len as usize];
        (key, value)
    }
}

/// `nullEntryAddr`.
const nullEntryAddr: EntryAddr = EntryAddr {
    slice_idx: 0,
    offset: 0,
};

impl EntryStore {
    // go: entryStore.put L1
    fn put(&mut self, e: Entry) -> EntryAddr {
        if self.slice_len == maxEntrySliceLen {
            self.slices
                .push(Vec::with_capacity(maxEntrySliceLen as usize));
            self.slice_len = 0;
            self.slice_idx += 1;
        }
        let addr = EntryAddr {
            slice_idx: self.slice_idx,
            offset: self.slice_len,
        };
        self.slices[self.slice_idx as usize].push(e);
        self.slice_len += 1;
        addr
    }

    // go: entryStore.get L1
    fn get(&self, addr: EntryAddr) -> Entry {
        self.slices[addr.slice_idx as usize][addr.offset as usize]
    }
}

/// MVMap stores multiple value for a given key with minimum GC overhead.
/// A given key can store multiple values.
/// It is not thread-safe, should only be used in one goroutine.
#[derive(Debug)]
pub struct MVMap {
    hash_table: HashMap<u64, EntryAddr>,
    entry_store: EntryStore,
    data_store: DataStore,
    length: usize,
}

/// NewMVMap creates a new multi-value map.
// go: NewMVMap L1
pub fn new_mv_map() -> MVMap {
    let mut m = MVMap {
        hash_table: HashMap::new(),
        entry_store: EntryStore {
            slices: vec![Vec::with_capacity(64)],
            ..EntryStore::default()
        },
        data_store: DataStore {
            slices: vec![Vec::with_capacity(1024)],
            ..DataStore::default()
        },
        length: 0,
    };
    // Append the first empty entry, so the zero entryAddr can represent null.
    m.entry_store.put(Entry::default());
    m
}

impl Default for MVMap {
    // glue: NewMVMap as Default
    fn default() -> Self {
        new_mv_map()
    }
}

impl MVMap {
    /// Put puts the key/value pairs to the MVMap, if the key already exists, old value will not be overwritten,
    /// values are stored in a list.
    // go: MVMap.Put L1
    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        let hash_key = fnv_hash64(key);
        let old_entry_addr = self.hash_table.get(&hash_key).copied().unwrap_or_default();
        let data_addr = self.data_store.put(key, value);
        let e = Entry {
            addr: data_addr,
            key_len: key.len() as u32,
            val_len: value.len() as u32,
            next: old_entry_addr,
        };
        let new_entry_addr = self.entry_store.put(e);
        self.hash_table.insert(hash_key, new_entry_addr);
        self.length += 1;
    }

    /// Get gets the values of the "key" and appends them to "values".
    ///
    /// Go appends sub-slices of the data store; here the values borrow the map.
    // go: MVMap.Get L1
    pub fn get<'a>(&'a self, key: &[u8], mut values: Vec<&'a [u8]>) -> Vec<&'a [u8]> {
        let hash_key = fnv_hash64(key);
        let mut entry_addr = self.hash_table.get(&hash_key).copied().unwrap_or_default();
        while entry_addr != nullEntryAddr {
            let e = self.entry_store.get(entry_addr);
            entry_addr = e.next;
            let Some(val) = self.data_store.get(e, key) else {
                continue;
            };
            values.push(val);
        }
        // Keep the order of input.
        let n = values.len();
        for i in 0..n / 2 {
            let j = n - 1 - i;
            values.swap(i, j);
        }
        values
    }

    /// Len returns the number of values in th mv map, the number of keys may be less than Len
    /// if the same key is put more than once.
    // go: MVMap.Len L1
    pub fn len(&self) -> usize {
        self.length
    }

    /// Whether the map has no value.
    // glue: Rust is_empty convention
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// NewIterator creates a iterator for the MVMap.
    // go: MVMap.NewIterator L1
    pub fn new_iterator(&self) -> Iterator<'_> {
        // The first entry is empty, so init entryCur to 1.
        Iterator {
            m: self,
            slice_cur: 0,
            entry_cur: 1,
        }
    }
}

/// Iterator is used to iterate the MVMap.
#[derive(Debug)]
pub struct Iterator<'a> {
    m: &'a MVMap,
    slice_cur: usize,
    entry_cur: usize,
}

impl<'a> Iterator<'a> {
    /// Next returns the next key/value pair of the MVMap.
    /// It returns (nil, nil) when there is no more entries to iterate.
    // go: Iterator.Next L1
    #[allow(clippy::should_implement_trait)] // Go's method name; returns Go's (nil, nil) at the end
    pub fn next(&mut self) -> Option<(&'a [u8], &'a [u8])> {
        loop {
            if self.slice_cur >= self.m.entry_store.slices.len() {
                return None;
            }
            let entry_slice = &self.m.entry_store.slices[self.slice_cur];
            if self.entry_cur >= entry_slice.len() {
                self.slice_cur += 1;
                self.entry_cur = 0;
                continue;
            }
            let entry = entry_slice[self.entry_cur];
            let kv = self.m.data_store.get_entry_data(entry);
            self.entry_cur += 1;
            return Some(kv);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Port of `TestMVMap` (`pkg/util/mvmap/mvmap_test.go`).
    #[test]
    fn put_get_len_and_iterate() {
        let mut m = new_mv_map();
        m.put(b"abc", b"abc1");
        m.put(b"abc", b"abc2");
        m.put(b"def", b"def1");
        m.put(b"def", b"def2");
        let v = m.get(b"abc", Vec::new());
        assert_eq!(v, vec![&b"abc1"[..], &b"abc2"[..]]);
        let v = m.get(b"def", Vec::new());
        assert_eq!(v, vec![&b"def1"[..], &b"def2"[..]]);
        assert_eq!(m.len(), 4);
        let mut results = Vec::new();
        let mut it = m.new_iterator();
        while let Some((k, v)) = it.next() {
            results.push(format!(
                "{},{}",
                String::from_utf8_lossy(k),
                String::from_utf8_lossy(v)
            ));
        }
        assert_eq!(results, ["abc,abc1", "abc,abc2", "def,def1", "def,def2"]);
        assert!(m.get(b"xyz", Vec::new()).is_empty());
    }

    /// Port of `TestFNVHash` (`pkg/util/mvmap/mvmap_test.go`): the same sum as Go's
    /// `hash/fnv` `New64` (FNV-1).
    #[test]
    fn fnv_hash_matches_go() {
        use std::hash::Hasher;
        let b = [0xcbu8, 0xf2, 0x9c, 0xe4, 0x84, 0x22, 0x23, 0x25];
        let sum1 = fnv_hash64(&b);
        let mut hash = crate::gostd::fnv::new64();
        hash.reset();
        hash.write(&b);
        assert_eq!(sum1, hash.sum64());
        assert_eq!(fnv_hash64(b""), 0xcbf29ce484222325);
    }

    /// Many entries and large values: the entry slices (8 Ki entries) and the data slices
    /// (64 KiB) both roll over, and every value is still found and iterated in order.
    #[test]
    fn slices_roll_over() {
        let mut m = new_mv_map();
        let big = vec![7u8; 70 * 1024];
        m.put(b"big", &big);
        for i in 0..20_000u32 {
            m.put(&i.to_le_bytes(), &(i * 3).to_le_bytes());
        }
        assert_eq!(m.get(b"big", Vec::new()), vec![&big[..]]);
        for i in [0u32, 8190, 8191, 8192, 19_999] {
            assert_eq!(
                m.get(&i.to_le_bytes(), Vec::new()),
                vec![&(i * 3).to_le_bytes()[..]]
            );
        }
        let mut it = m.new_iterator();
        let mut n = 0;
        while it.next().is_some() {
            n += 1;
        }
        assert_eq!(n, 20_001);
        assert_eq!(m.len(), 20_001);
    }
}
