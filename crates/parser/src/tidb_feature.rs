//! go-file: pkg/parser/tidb/features.go
//!
//! The feature IDs of TiDB-specific comments (`/*T![feature1,feature2] ... */`): the comment's
//! body is SQL only when the parser knows every feature it names.

/// featureIDs: the features the v8.5.8 parser can parse. `FeatureIDResourceGroup`
/// (`resource_group`) is declared in Go but not in this map, so a comment that names it stays
/// a comment.
// go: featureIDs L1
const FEATURE_IDS: [&str; 9] = [
    "auto_rand",       // FeatureIDAutoRandom
    "auto_id_cache",   // FeatureIDAutoIDCache
    "auto_rand_base",  // FeatureIDAutoRandomBase
    "clustered_index", // FeatureIDClusteredIndex
    "force_inc",       // FeatureIDForceAutoInc
    "placement",       // FeatureIDPlacement
    "ttl",             // FeatureIDTTL
    "global_index",    // FeatureIDGlobalIndex
    "affinity",        // FeatureIDAffinity
];

/// CanParseFeature is used to check if a feature can be parsed. No features (`/*T! ...`
/// without a list, or a list the scanner rejected) can be parsed.
// go: CanParseFeature L1
pub(crate) fn can_parse_feature(fs: &[Vec<u8>]) -> bool {
    fs.iter()
        .all(|f| FEATURE_IDS.iter().any(|id| id.as_bytes() == f.as_slice()))
}
