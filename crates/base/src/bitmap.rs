//! go-file: pkg/util/bitmap/concurrent.go
//!
//! `ConcurrentBitmap` (util block D00.3), ported with its first user, hash join v1 (D12.6):
//! the matched flags of the outer rows when the hash table is built on the outer side.
//!
//! Go stores the segments as `[]uint32` and sets bits with a CAS loop on `*uint32`; here
//! they are `AtomicU32`s (the same CAS loop), so `Set` takes `&self`
//! and the bitmap can be shared between the probe tasks. The `Unsafe*` methods use relaxed
//! loads and stores, Go's plain reads and writes.

// Go names for package-level constants (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::atomic::{AtomicU32, Ordering};

const segmentWidth: usize = 32;
const segmentWidthPower: usize = 5;
const bitMask: u32 = 0x80000000;

/// `unsafe.Sizeof(ConcurrentBitmap{})`: a slice header and an int.
const bytesConcurrentBitmap: i64 = 32;

/// ConcurrentBitmap is a static-length bitmap which is thread-safe on setting.
/// It is implemented using CAS, as atomic bitwise operation is not supported by
/// golang yet. (See https://github.com/golang/go/issues/24244)
/// CAS operation is narrowed down to uint32 instead of longer types like uint64,
/// to reduce probability of racing.
#[derive(Debug, Default)]
pub struct ConcurrentBitmap {
    segments: Vec<AtomicU32>,
    bit_len: usize,
}

impl ConcurrentBitmap {
    /// Clone clones a new bitmap with the old bit set.
    // go: ConcurrentBitmap.Clone L1
    pub fn clone_bitmap(&self) -> ConcurrentBitmap {
        let cp = new_concurrent_bitmap(self.bit_len);
        let need_len = cp.segments.len();
        for i in 0..need_len {
            cp.segments[i].store(self.segments[i].load(Ordering::Relaxed), Ordering::Relaxed);
        }
        cp
    }

    /// Reset clean the bitmap if the length is suitable, otherwise renewing one.
    // go: ConcurrentBitmap.Reset L1
    pub fn reset(&mut self, bit_len: usize) {
        let segment_len = (bit_len + segmentWidth - 1) >> segmentWidthPower;
        if segment_len <= self.segments.len() {
            for s in &self.segments {
                s.store(0, Ordering::Relaxed);
            }
            self.bit_len = bit_len;
        } else {
            self.segments = (0..segment_len).map(|_| AtomicU32::new(0)).collect();
            self.bit_len = bit_len;
        }
    }

    /// BytesConsumed returns size of this bitmap in bytes.
    // go: ConcurrentBitmap.BytesConsumed L1
    pub fn bytes_consumed(&self) -> i64 {
        bytesConcurrentBitmap + (segmentWidth / 8 * self.segments.capacity()) as i64
    }

    /// Set sets the bit on bitIndex to be 1 (bitIndex starts from 0).
    /// isSetter indicates whether the function call this time triggers the bit from 0 to 1.
    /// bitIndex bigger than bitLen initialized will be ignored.
    // go: ConcurrentBitmap.Set L1
    pub fn set(&self, bit_index: isize) -> bool {
        if bit_index < 0 || bit_index as usize >= self.bit_len {
            return false;
        }
        let bit_index = bit_index as usize;
        let segment = &self.segments[bit_index >> segmentWidthPower];
        let mask = bitMask >> (bit_index % segmentWidth) as u32;
        // Repeatedly observe whether bit is already set, and try to set
        // it based on observation.
        loop {
            // Observe.
            let old_value = segment.load(Ordering::SeqCst);
            if (old_value & mask) != 0 {
                return false;
            }

            // Set.
            let new_value = old_value | mask;
            if segment
                .compare_exchange(old_value, new_value, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// UnsafeSet sets the bit on bitIndex to be 1 (bitIndex starts from 0).
    /// isSetter indicates whether the function call this time triggers the bit from 0 to 1.
    /// bitIndex bigger than bitLen initialized will be ignored.
    /// (this version is concurrent unsafe if the caller can make sure write is in single thread)
    // go: ConcurrentBitmap.UnsafeSet L1
    pub fn unsafe_set(&self, bit_index: isize) {
        if bit_index < 0 || bit_index as usize >= self.bit_len {
            return;
        }
        let bit_index = bit_index as usize;
        let mask = bitMask >> (bit_index % segmentWidth) as u32;
        let segment = &self.segments[bit_index >> segmentWidthPower];
        segment.store(segment.load(Ordering::Relaxed) | mask, Ordering::Relaxed);
    }

    /// UnsafeIsSet returns if a bit on bitIndex is set (bitIndex starts from 0).
    /// bitIndex bigger than bitLen initialized will return false.
    /// This method is not thread-safe as it does not use atomic load.
    // go: ConcurrentBitmap.UnsafeIsSet L1
    pub fn unsafe_is_set(&self, bit_index: isize) -> bool {
        if bit_index < 0 || bit_index as usize >= self.bit_len {
            return false;
        }
        let bit_index = bit_index as usize;
        let mask = bitMask >> (bit_index % segmentWidth) as u32;
        (self.segments[bit_index >> segmentWidthPower].load(Ordering::Relaxed) & mask) != 0
    }
}

/// NewConcurrentBitmap initializes a ConcurrentBitmap which can store
/// bitLen of bits.
// go: NewConcurrentBitmap L1
pub fn new_concurrent_bitmap(bit_len: usize) -> ConcurrentBitmap {
    let segment_len = (bit_len + segmentWidth - 1) >> segmentWidthPower;
    ConcurrentBitmap {
        segments: (0..segment_len).map(|_| AtomicU32::new(0)).collect(),
        bit_len,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// `TestConcurrentBitmapSet` (`concurrent_test.go`): concurrent setters, each bit set once.
    #[test]
    fn concurrent_set() {
        const loopCount: isize = 1000;
        const interval: isize = 2;
        let bm = Arc::new(new_concurrent_bitmap((loopCount * interval) as usize));
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let bm = Arc::clone(&bm);
                std::thread::spawn(move || {
                    let mut setters = 0;
                    for i in 0..loopCount {
                        if bm.set(i * interval) {
                            setters += 1;
                        }
                    }
                    setters
                })
            })
            .collect();
        let total: isize = handles.into_iter().map(|h| h.join().unwrap()).sum();
        assert_eq!(total, loopCount);
        for i in 0..loopCount * interval {
            assert_eq!(bm.unsafe_is_set(i), i % interval == 0, "{i}");
        }
    }

    /// `TestConcurrentBitmapUniqueSetter` shape: the second `Set` of a bit is not a setter;
    /// out-of-range indexes are ignored.
    #[test]
    fn set_reset_clone_and_bounds() {
        let mut bm = new_concurrent_bitmap(33);
        assert_eq!(bm.bytes_consumed(), 32 + 8);
        assert!(bm.set(32));
        assert!(!bm.set(32));
        assert!(!bm.set(33));
        assert!(!bm.set(-1));
        bm.unsafe_set(0);
        bm.unsafe_set(40);
        assert!(bm.unsafe_is_set(0));
        assert!(!bm.unsafe_is_set(40));
        let cp = bm.clone_bitmap();
        assert!(cp.unsafe_is_set(0) && cp.unsafe_is_set(32));
        bm.reset(10);
        assert!(!bm.unsafe_is_set(0));
        assert!(!bm.unsafe_is_set(32));
        assert_eq!(bm.segments.len(), 2);
        bm.reset(100);
        assert_eq!(bm.segments.len(), 4);
    }
}
