//! go-file: pkg/store/driver/options/options.go
//!
//! TiDB-to-client-go driver option conversions (`GetTiKVReplicaReadType`).

use crate::driver::tikv::StoreReplicaReadType;
use tidb_kv::option::{self, ReplicaReadType};

/// GetTiKVReplicaReadType maps kv.ReplicaReadType to tikv/kv.ReplicaReadType.
// go: GetTiKVReplicaReadType L1
pub fn get_tikv_replica_read_type(t: ReplicaReadType) -> StoreReplicaReadType {
    match t {
        option::ReplicaReadLeader => StoreReplicaReadType::Leader,
        option::ReplicaReadFollower => StoreReplicaReadType::Follower,
        option::ReplicaReadMixed
        | option::ReplicaReadClosest
        | option::ReplicaReadClosestAdaptive => StoreReplicaReadType::Mixed,
        option::ReplicaReadLearner => StoreReplicaReadType::Learner,
        option::ReplicaReadPreferLeader => StoreReplicaReadType::PreferLeader,
        _ => StoreReplicaReadType::Leader,
    }
}

/// Converts driver [`StoreReplicaReadType`] and `MatchStoreLabels` into `tikv_client::ReplicaRead`.
///
/// `Learner` is rejected with `1235` before reaching KV dispatch (`client-rust` omits learner
/// replica reads); as a pure conversion fallback, it maps to `ReplicaRead::leader()`.
// glue: maps StoreReplicaReadType + MatchStoreLabels to tikv_client::ReplicaRead
pub fn to_client_replica_read(
    kind: StoreReplicaReadType,
    match_store_labels: &[tikv_client::proto::metapb::StoreLabel],
) -> tikv_client::ReplicaRead {
    match kind {
        StoreReplicaReadType::Leader | StoreReplicaReadType::Learner => {
            tikv_client::ReplicaRead::leader()
        }
        StoreReplicaReadType::Follower => {
            tikv_client::ReplicaRead::follower().with_match_labels(match_store_labels.to_vec())
        }
        StoreReplicaReadType::Mixed => {
            tikv_client::ReplicaRead::mixed().with_match_labels(match_store_labels.to_vec())
        }
        StoreReplicaReadType::PreferLeader => {
            tikv_client::ReplicaRead::prefer_leader().with_match_labels(match_store_labels.to_vec())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_all_seven_replica_read_types_matching_go() {
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadLeader),
            StoreReplicaReadType::Leader
        );
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadFollower),
            StoreReplicaReadType::Follower
        );
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadMixed),
            StoreReplicaReadType::Mixed
        );
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadClosest),
            StoreReplicaReadType::Mixed
        );
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadClosestAdaptive),
            StoreReplicaReadType::Mixed
        );
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadLearner),
            StoreReplicaReadType::Learner
        );
        assert_eq!(
            get_tikv_replica_read_type(option::ReplicaReadPreferLeader),
            StoreReplicaReadType::PreferLeader
        );
        assert_eq!(
            get_tikv_replica_read_type(ReplicaReadType(255)),
            StoreReplicaReadType::Leader
        );
    }

    #[test]
    fn maps_store_replica_read_and_labels_to_client_rust() {
        use tikv_client::proto::metapb::StoreLabel;
        use tikv_client::{ReplicaRead, ReplicaReadType as ClientRR};

        let labels = vec![StoreLabel {
            key: "zone".to_owned(),
            value: "z1".to_owned(),
        }];
        assert_eq!(
            to_client_replica_read(StoreReplicaReadType::Leader, &labels),
            ReplicaRead::leader()
        );
        assert_eq!(
            to_client_replica_read(StoreReplicaReadType::Learner, &labels),
            ReplicaRead::leader()
        );
        assert_eq!(
            to_client_replica_read(StoreReplicaReadType::Follower, &[]),
            ReplicaRead::follower()
        );
        let mixed = to_client_replica_read(StoreReplicaReadType::Mixed, &labels);
        assert_eq!(mixed.kind, ClientRR::Mixed);
        assert_eq!(mixed.match_labels, labels);
        let prefer = to_client_replica_read(StoreReplicaReadType::PreferLeader, &labels);
        assert_eq!(prefer.kind, ClientRR::PreferLeader);
        assert_eq!(prefer.match_labels, labels);
    }
}
