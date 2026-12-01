//! go-file: pkg/statistics/cmsketch_util.go
//!
//! Statement-local cache mapping encoded TopN bytes to decoded `Datum` values (D11.1 part 2).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_codec::codec::{decode_as_date_time, decode_as_float32, decode_one};
use tidb_types::datum::{Datum, new_bytes_datum};
use tidb_types::etc::{is_type_float, is_type_time};

use crate::cmsketch::TopNMeta;

/// DatumMapCache is used to store the mapping from the encoded byte slice to datum type.
/// The datum is used to find the value in the histogram.
#[derive(Debug, Default)]
pub struct DatumMapCache {
    datum_map: HashMap<Vec<u8>, Datum>,
}

/// NewDatumMapCache creates a new DatumMapCache.
// go: NewDatumMapCache L1
pub fn new_datum_map_cache() -> DatumMapCache {
    DatumMapCache {
        datum_map: HashMap::new(),
    }
}

impl DatumMapCache {
    /// Get gets the datum from the cache.
    // go: DatumMapCache.Get L1
    pub fn get(&self, key: &[u8]) -> Option<&Datum> {
        self.datum_map.get(key)
    }

    /// Put puts the datum into the cache.
    // go: DatumMapCache.Put L1
    pub fn put(
        &mut self,
        val: &TopNMeta,
        encoded_val: Vec<u8>,
        tp: u8,
        is_index: bool,
        loc: Option<&Arc<Location>>,
    ) -> Result<Datum, Error> {
        let dat = top_n_meta_to_datum(val, tp, is_index, loc)?;
        self.datum_map.insert(encoded_val, dat.clone());
        Ok(dat)
    }
}

// go: topNMetaToDatum L1
pub(crate) fn top_n_meta_to_datum(
    val: &TopNMeta,
    tp: u8,
    is_index: bool,
    loc: Option<&Arc<Location>>,
) -> Result<Datum, Error> {
    if is_index {
        return Ok(new_bytes_datum(val.encoded.clone()));
    }
    let (_, dat, err) = if is_type_time(tp) {
        // Handle date time values specially since they are encoded to int and we'll get int values if using DecodeOne.
        decode_as_date_time(&val.encoded, tp, loc)
    } else if is_type_float(tp) {
        decode_as_float32(&val.encoded, tp)
    } else {
        decode_one(&val.encoded)
    };
    err?;
    Ok(dat)
}
