//! go-file: pkg/statistics/fmsketch.go
//!
//! Flajolet-Martin sketch read/decoding/NDV methods (D11.1 part 2).
//! `sync.Pool` is omitted per `M-POOL`; construction / ANALYZE insertion paths remain unported
//! (delegated to Go TiDB).

use std::collections::HashSet;

use protobuf::Message as _;
use tidb_base::Error;
use tidb_base::errors::trace;

/// MaxSketchSize is the maximum size of the hashset in the FM sketch.
pub const MaxSketchSize: usize = 10000;

/// FMSketch (Flajolet-Martin Sketch) is used to count the approximate number of distinct elements.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FMSketch {
    hashset: HashSet<u64>,
    mask: u64,
    max_size: usize,
}

/// NewFMSketch returns a new FM sketch.
// go: NewFMSketch L1 [M-POOL]
pub fn new_fm_sketch(max_size: usize) -> FMSketch {
    FMSketch {
        hashset: HashSet::with_capacity(128),
        mask: 0,
        max_size,
    }
}

impl FMSketch {
    /// Copy makes a copy for current FMSketch.
    // go: FMSketch.Copy L1 [M-POOL]
    pub fn copy(&self) -> FMSketch {
        FMSketch {
            hashset: self.hashset.clone(),
            mask: self.mask,
            max_size: self.max_size,
        }
    }

    /// NDV returns the estimated number of distinct values (NDV) in the sketch.
    // go: FMSketch.NDV L1
    pub fn ndv(&self) -> i64 {
        (self.mask.wrapping_add(1) as i64).wrapping_mul(self.hashset.len() as i64)
    }

    /// MemoryUsage returns the total memory usage of a FMSketch.
    // go: FMSketch.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        // As for the variables mask(uint64) and maxSize(int) each will consume 8 bytes. This is the origin of the constant 16.
        // And for the variables hashset(map[uint64]bool), each element in map will consume 9 bytes(8[uint64] + 1[bool]).
        16 + 9 * self.hashset.len() as i64
    }

    /// Returns the mask (for tests / proto).
    // glue: accessor for FMSketch.mask
    pub fn mask(&self) -> u64 {
        self.mask
    }

    /// Returns the hashset length.
    // glue: accessor for FMSketch.hashset.Count()
    pub fn len(&self) -> usize {
        self.hashset.len()
    }

    /// Whether the hashset is empty.
    // glue: clippy len_without_is_empty
    pub fn is_empty(&self) -> bool {
        self.hashset.is_empty()
    }
}

/// FMSketchToProto converts FMSketch to its protobuf representation.
// go: FMSketchToProto L1
pub fn fm_sketch_to_proto(s: Option<&FMSketch>) -> tipb::FmSketch {
    let mut proto_sketch = tipb::FmSketch::new();
    if let Some(s) = s {
        proto_sketch.set_mask(s.mask);
        let mut vals: Vec<u64> = s.hashset.iter().copied().collect();
        vals.sort_unstable();
        proto_sketch.set_hashset(vals);
    }
    proto_sketch
}

/// FMSketchFromProto converts FMSketch from its protobuf representation.
// go: FMSketchFromProto L1 [M-POOL]
pub fn fm_sketch_from_proto(proto_sketch: Option<&tipb::FmSketch>) -> Option<FMSketch> {
    let proto_sketch = proto_sketch?;
    let mut sketch = new_fm_sketch(0);
    sketch.mask = proto_sketch.get_mask();
    for &val in proto_sketch.get_hashset() {
        sketch.hashset.insert(val);
    }
    Some(sketch)
}

/// DecodeFMSketch decodes a FMSketch from the given byte slice.
// go: DecodeFMSketch L1
pub fn decode_fm_sketch(data: Option<&[u8]>) -> Result<Option<FMSketch>, Error> {
    let Some(data) = data else {
        return Ok(None);
    };
    let mut p = tipb::FmSketch::new();
    p.merge_from_bytes(data)
        .map_err(|e| trace(tidb_base::errors::new(e.to_string())))?;
    let mut fm = fm_sketch_from_proto(Some(&p)).expect("non-nil proto produces FMSketch");
    fm.max_size = MaxSketchSize;
    Ok(Some(fm))
}
