//! go-file: pkg/kv/kv.go
//!
//! Coprocessor-shared KV types sunk from `tidb-store::copr` to `tidb-kv` (N0 §4 rule 1,
//! D07.3 spec §2.2 & §4.3):
//! - [`Variables`] (`tikv.Variables`) and [`RateLimit`] (`util.RateLimit`), held by
//!   `DistSQLContext` (rank 7) and `kv::Request` (rank 5);
//! - [`CopRuntimeStats`], returned through the default trait methods on
//!   [`crate::kv::ResultSubset`] and [`crate::kv::Response`];
//! - [`StoreLabel`] (`metapb.StoreLabel` value carrier for `Request.match_store_labels`);
//! - [`ResourceGroupTagBuilder`] (`pkg/kv/kv.go:836-900`, D07.0 T8 / #416).

use std::sync::Arc;
use std::sync::atomic::AtomicU32;

use tidb_base::Error;
use tidb_execdetails::clientgo::{AtomicExecDetails, AtomicRUDetails, RUDetails};
use tidb_runtime::KillCancel;

/// `rmpb.RunawayAction` mirror for `tidb-kv` / `tidb-store` / `tidb-domain` without pulling
/// kvproto into rank-5 `tidb-kv` (`pkg/resourcegroup/checker.go`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum RunawayAction {
    #[default]
    NoneAction = 0,
    DryRun = 1,
    CoolDown = 2,
    Kill = 3,
    SwitchGroup = 4,
}

impl RunawayAction {
    // glue: proto i32 -> RunawayAction
    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => Self::DryRun,
            2 => Self::CoolDown,
            3 => Self::Kill,
            4 => Self::SwitchGroup,
            _ => Self::NoneAction,
        }
    }

    /// Exact `rmpb.RunawayAction.String()` text.
    // glue: rmpb.RunawayAction.String
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoneAction => "NoneAction",
            Self::DryRun => "DryRun",
            Self::CoolDown => "CoolDown",
            Self::Kill => "Kill",
            Self::SwitchGroup => "SwitchGroup",
        }
    }
}

/// Mutable view of the outbound coprocessor request fields inspected/modified by
/// [`RunawayChecker::before_cop_request`] (`pkg/resourcegroup/runaway/checker.go:179-224`).
pub struct RunawayCopRequestMut<'a> {
    pub resource_group_name: &'a mut String,
    pub override_priority: &'a mut u64,
    pub max_execution_duration_ms: &'a mut u64,
}

/// Go `pkg/resourcegroup/checker.go:RunawayChecker` interface.
pub trait RunawayChecker: Send + Sync + std::fmt::Debug {
    /// Checks whether the query is in the watch list before executing and after compiling.
    /// Returns `Ok(switch_group_name)` (empty if unchanged) or `Err(8254)`.
    fn before_executor(&self) -> Result<String, Error>;

    /// Checks runaway state and modifies the outbound coprocessor request if needed.
    fn before_cop_request(&self, req: &mut RunawayCopRequestMut<'_>) -> Result<(), Error>;

    /// Checks TiKV response / error against configured runaway thresholds.
    ///
    /// Returns `Err(ErrResourceGroupQueryRunawayInterrupted)` when a runaway `KILL` threshold is
    /// exceeded, or `Ok(())` when no runaway interruption occurred (callers on the error path keep
    /// their original error).
    fn check_thresholds(
        &self,
        ru_detail: Option<&RUDetails>,
        process_keys: i64,
        err: Option<&Error>,
    ) -> Result<(), Error>;

    /// Resets accumulated processed keys after a coprocessor iterator completes.
    fn reset_total_processed_keys(&self);

    /// Returns the current runaway action triggered on this query (safe to call concurrently).
    fn check_action(&self) -> RunawayAction;

    /// Checks whether the query should be killed according to group runaway settings
    /// (called periodically by `expensive_query`).
    fn check_rule_kill_action(&self) -> (String, bool);
}

/// `tikv.Variables`: the per-session values the client reads.
#[derive(Clone, Debug)]
pub struct Variables {
    /// `BackoffWeight`: multiplies every backoff budget (`tidb_backoff_weight`, default 2).
    pub backoff_weight: i64,
    /// `Killed`: non-zero once the statement is killed.
    pub killed: Option<Arc<AtomicU32>>,
    /// Session-level wakeup handle paired with `killed`.
    pub kill_cancel: Option<KillCancel>,
    /// Per-statement client-go `util.ExecDetails` accumulator (`KV_total` / `PD_total` / `Backoff_total`).
    pub exec_details: Option<Arc<AtomicExecDetails>>,
    /// Per-statement client-go `util.RUDetails` accumulator (`RRU` / `WRU` / `WaitDuration`).
    pub ru_details: Option<Arc<AtomicRUDetails>>,
}

impl Default for Variables {
    // go-l3: ADR-0008 client-go kv NewVariables
    fn default() -> Self {
        Variables {
            backoff_weight: 2,
            killed: None,
            kill_cancel: None,
            exec_details: None,
            ru_details: None,
        }
    }
}

/// client-go `util.RateLimit`: a token bucket of fixed capacity.
pub struct RateLimit {
    sem: tokio::sync::Semaphore,
    capacity: usize,
}

impl RateLimit {
    // go-l3: ADR-0008 client-go util NewRateLimit
    pub fn new(n: usize) -> RateLimit {
        if n == 0 {
            panic!("invalid rate limit capacity");
        }
        RateLimit {
            sem: tokio::sync::Semaphore::new(n),
            capacity: n,
        }
    }

    /// `GetToken(done)`: waits for a token; `true` (exit) when `done` fires first.
    // go-l3: ADR-0008 client-go util RateLimit.GetToken
    pub async fn get_token(&self, done: &mut tokio::sync::watch::Receiver<bool>) -> bool {
        if *done.borrow() {
            return true;
        }
        tokio::select! {
            permit = self.sem.acquire() => {
                permit.expect("rate limit semaphore closed").forget();
                false
            }
            _ = done.wait_for(|d| *d) => true,
        }
    }

    // go-l3: ADR-0008 client-go util RateLimit.PutToken
    pub fn put_token(&self) {
        self.sem.add_permits(1);
    }

    // go-l3: ADR-0008 client-go util RateLimit.GetCapacity
    pub fn get_capacity(&self) -> usize {
        self.capacity
    }
}

/// CopRuntimeStats contains execution detail information.
#[derive(Clone, Debug, Default)]
pub struct CopRuntimeStats {
    pub cop_exec_details: tidb_execdetails::execdetails::CopExecDetails,
    /// The requests sent for this response (`ReqStats`).
    pub req_stats: Option<tidb_execdetails::clientgo::RegionRequestRuntimeStats>,
    pub copr_cache_hit: bool,
}

/// StoreLabel mirrors kvproto `metapb.StoreLabel` without pulling `tikv-client` into
/// `tidb-kv` (N0 rank 5).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreLabel {
    pub key: String,
    pub value: String,
}

/// Inline-small digest buffer avoiding per-statement heap allocations for 32-byte SHA-256 digests.
// glue: inline digest storage matching Go's zero-copy *parser.Digest reference in ResourceGroupTagBuilder
#[derive(Clone, Debug, PartialEq, Eq)]
enum DigestBytes {
    Inline { buf: [u8; 32], len: u8 },
    Heap(Vec<u8>),
}

impl DigestBytes {
    fn from_slice(bytes: &[u8]) -> Self {
        if bytes.len() <= 32 {
            let mut buf = [0u8; 32];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                buf,
                len: bytes.len() as u8,
            }
        } else {
            Self::Heap(bytes.to_vec())
        }
    }

    fn from_vec(bytes: Vec<u8>) -> Self {
        if bytes.len() <= 32 {
            Self::from_slice(&bytes)
        } else {
            Self::Heap(bytes)
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { buf, len } => &buf[..*len as usize],
            Self::Heap(v) => v.as_slice(),
        }
    }
}

/// ResourceGroupTagBuilder builds a `tipb.ResourceGroupTag` for KV / coprocessor requests
/// (Go `pkg/kv/kv.go:836-900`, D07.0 T8).
///
/// Go keeps `*parser.Digest` values; the builder keeps their bytes (`Digest.Bytes`), the only
/// part `EncodeTagWithKey` reads (`None` is Go's nil digest).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResourceGroupTagBuilder {
    sql_digest: Option<DigestBytes>,
    plan_digest: Option<DigestBytes>,
}

/// NewResourceGroupTagBuilder creates a new ResourceGroupTagBuilder.
// go: NewResourceGroupTagBuilder L1
pub fn new_resource_group_tag_builder() -> ResourceGroupTagBuilder {
    ResourceGroupTagBuilder::default()
}

impl ResourceGroupTagBuilder {
    /// SetSQLDigest sets the sql digest for the request.
    // go: ResourceGroupTagBuilder.SetSQLDigest L2 (the digest's bytes, see the type)
    pub fn set_sql_digest(&mut self, digest: Option<Vec<u8>>) -> &mut Self {
        self.sql_digest = digest.map(DigestBytes::from_vec);
        self
    }

    /// SetSQLDigest from a byte slice without heap allocation for standard 32-byte digests.
    // glue: zero-alloc slice setter for StatementContext::get_resource_group_tagger
    pub fn set_sql_digest_slice(&mut self, digest: Option<&[u8]>) -> &mut Self {
        self.sql_digest = digest.map(DigestBytes::from_slice);
        self
    }

    /// SetPlanDigest sets the plan digest for the request.
    // go: ResourceGroupTagBuilder.SetPlanDigest L2 (the digest's bytes, see the type)
    pub fn set_plan_digest(&mut self, digest: Option<Vec<u8>>) -> &mut Self {
        self.plan_digest = digest.map(DigestBytes::from_vec);
        self
    }

    /// SetPlanDigest from a byte slice without heap allocation for standard 32-byte digests.
    // glue: zero-alloc slice setter for StatementContext::get_resource_group_tagger
    pub fn set_plan_digest_slice(&mut self, digest: Option<&[u8]>) -> &mut Self {
        self.plan_digest = digest.map(DigestBytes::from_slice);
        self
    }

    /// Configured SQL digest bytes, if any.
    // glue: field accessor
    pub fn sql_digest(&self) -> Option<&[u8]> {
        self.sql_digest.as_ref().map(DigestBytes::as_slice)
    }

    /// Configured plan digest bytes, if any.
    // glue: field accessor
    pub fn plan_digest(&self) -> Option<&[u8]> {
        self.plan_digest.as_ref().map(DigestBytes::as_slice)
    }

    /// Encode `tipb::ResourceGroupTag` using key-derived `(table_id, label)` supplied by the
    /// caller (`tidb-tablecodec` sits at rank 6 > `tidb-kv` rank 5, so callers above rank 6
    /// decode the table ID and key kind and pass them in, avoiding Go's package-global
    /// `DecodeTableIDFunc` mutable callback).
    ///
    /// Matches Go gogoproto wire encoding: `table_id` has `(gogoproto.nullable) = false`, so
    /// field 4 is always written (even when 0); `label` is nullable and set only when `key` is
    /// non-empty.
    // go: ResourceGroupTagBuilder.EncodeTagWithKey L2 (table_id and label passed by caller instead of global DecodeTableIDFunc)
    pub fn encode_tag_with_key_parts(
        &self,
        key: &[u8],
        table_id: i64,
        label: tipb::ResourceGroupTagLabel,
    ) -> Vec<u8> {
        let mut tag = tipb::ResourceGroupTag::default();
        if let Some(d) = self.sql_digest()
            && !d.is_empty()
        {
            tag.set_sql_digest(d.to_vec());
        }
        if let Some(d) = self.plan_digest()
            && !d.is_empty()
        {
            tag.set_plan_digest(d.to_vec());
        }
        if !key.is_empty() {
            tag.set_table_id(table_id);
            tag.set_label(label);
        } else {
            // Go gogoproto `optional int64 table_id = 4 [(gogoproto.nullable) = false]`
            // always serializes field 4 even when 0.
            tag.set_table_id(0);
        }
        protobuf::Message::write_to_bytes(&tag).unwrap_or_default()
    }
}
