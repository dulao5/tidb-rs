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
}
