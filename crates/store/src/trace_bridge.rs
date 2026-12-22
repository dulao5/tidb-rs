//! Bridge between `tikv_client::RpcTraceObserver` (`client-rust#145`, Option K1) and
//! `tidb_execdetails::tracing::util` (`SpanHandle` / `record_tikv_spans_from_exec_details_v2`).
//!
//! Collects [`tikv_client::RpcTraceEvent`]s emitted during a KV or coprocessor request, groups
//! them explicitly by `send_seq` (matching `client-go`'s `RegionRequestSender.SendReqCtx`
//! lifetime across multi-region fan-out, in-loop retries, and outer re-splits), and flushes the
//! resulting `regionRequest.SendReqCtx` -> `rpcClient.SendRequest, region ID: <id>, type: <cmd>`
//! -> `tikv.RPC` span trees + `send`/`receive` log events on completion or drop.
//!
//! glue: D14.3 TR-4 Option K1 client-rust RpcTraceObserver -> tidb-execdetails span recorder bridge.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use tidb_execdetails::tracing::util::{
    SpanHandle, TikvExecDetailsV2, TikvScanDetailV2, TikvTimeDetailOld, TikvTimeDetailV2,
    TikvWriteDetail, record_tikv_spans_from_exec_details_v2,
};
use tikv_client::proto::kvrpcpb;
use tikv_client::{RpcTraceEvent, RpcTraceObserver};

/// Converts `kvrpcpb::ExecDetailsV2` into the proto-independent [`TikvExecDetailsV2`] input
/// accepted by [`record_tikv_spans_from_exec_details_v2`].
// glue: D14.3 kvrpcpb::ExecDetailsV2 -> TikvExecDetailsV2 conversion
pub(crate) fn exec_details_v2_to_tikv_input(ed: &kvrpcpb::ExecDetailsV2) -> TikvExecDetailsV2 {
    TikvExecDetailsV2 {
        time_detail_v2: ed.time_detail_v2.as_ref().map(|td| TikvTimeDetailV2 {
            total_rpc_wall_time_ns: td.total_rpc_wall_time_ns,
            wait_wall_time_ns: td.wait_wall_time_ns,
            process_wall_time_ns: td.process_wall_time_ns,
            process_suspend_wall_time_ns: td.process_suspend_wall_time_ns,
        }),
        time_detail: ed.time_detail.as_ref().map(|td| TikvTimeDetailOld {
            total_rpc_wall_time_ns: td.total_rpc_wall_time_ns,
            wait_wall_time_ms: td.wait_wall_time_ms,
            process_wall_time_ms: td.process_wall_time_ms,
        }),
        scan_detail_v2: ed.scan_detail_v2.as_ref().map(|sd| TikvScanDetailV2 {
            get_snapshot_nanos: sd.get_snapshot_nanos,
            rocksdb_block_read_nanos: sd.rocksdb_block_read_nanos,
        }),
        write_detail: ed.write_detail.as_ref().map(|wd| TikvWriteDetail {
            store_batch_wait_nanos: wd.store_batch_wait_nanos,
            propose_send_wait_nanos: wd.propose_send_wait_nanos,
            persist_log_nanos: wd.persist_log_nanos,
            raft_db_write_leader_wait_nanos: wd.raft_db_write_leader_wait_nanos,
            raft_db_sync_log_nanos: wd.raft_db_sync_log_nanos,
            raft_db_write_memtable_nanos: wd.raft_db_write_memtable_nanos,
            commit_log_nanos: wd.commit_log_nanos,
            apply_batch_wait_nanos: wd.apply_batch_wait_nanos,
            apply_log_nanos: wd.apply_log_nanos,
            apply_mutex_lock_nanos: wd.apply_mutex_lock_nanos,
            apply_write_leader_wait_nanos: wd.apply_write_leader_wait_nanos,
            apply_write_wal_nanos: wd.apply_write_wal_nanos,
            apply_write_memtable_nanos: wd.apply_write_memtable_nanos,
        }),
    }
}

/// Collects [`RpcTraceEvent`]s for one scoped store call (or streaming scanner) and flushes them
/// as Go-aligned `regionRequest.SendReqCtx` / `rpcClient.SendRequest` / `tikv.*` span subtrees
/// under `parent_span` when dropped (or explicitly flushed).
pub(crate) struct RpcTraceSpanCollector {
    parent_span: SpanHandle,
    events: Arc<Mutex<Vec<RpcTraceEvent>>>,
}

impl RpcTraceSpanCollector {
    /// Creates a new collector attached to `parent_span`.
    // glue: D14.3 RpcTraceSpanCollector constructor
    pub(crate) fn new(parent_span: SpanHandle) -> Self {
        Self {
            parent_span,
            events: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Returns an [`RpcTraceObserver`] callback that records events into this collector.
    // glue: D14.3 RpcTraceObserver callback factory
    pub(crate) fn observer(&self) -> RpcTraceObserver {
        let events = Arc::clone(&self.events);
        RpcTraceObserver::new(move |ev| {
            if let Ok(mut guard) = events.lock() {
                guard.push(ev.clone());
            }
        })
    }

    /// Drains all buffered [`RpcTraceEvent`]s, groups them by `send_seq`, and emits
    /// `regionRequest.SendReqCtx` -> `rpcClient.SendRequest` -> `tikv.*` spans + `send`/`receive`
    /// log events into `self.parent_span`.
    // glue: D14.3 group RpcTraceEvents by send_seq/attempt and emit client-go span hierarchy
    pub(crate) fn flush(&self) {
        let drained = {
            let Ok(mut guard) = self.events.lock() else {
                return;
            };
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };

        let mut groups: BTreeMap<u64, Vec<RpcTraceEvent>> = BTreeMap::new();
        for ev in drained {
            groups.entry(ev.send_seq).or_default().push(ev);
        }

        let mut ordered_groups: Vec<Vec<RpcTraceEvent>> = groups
            .into_values()
            .map(|mut attempts| {
                attempts.sort_by_key(|e| (e.attempt, e.start));
                attempts
            })
            .collect();
        ordered_groups.sort_by_key(|attempts| attempts[0].start);

        for attempts in ordered_groups {
            let group_start = attempts
                .iter()
                .map(|e| e.start)
                .min()
                .unwrap_or(SystemTime::UNIX_EPOCH);
            let group_end = attempts
                .iter()
                .map(|e| add_duration(e.start, e.duration))
                .max()
                .unwrap_or(group_start);

            let send_span = self
                .parent_span
                .start_child_at("regionRequest.SendReqCtx", group_start);

            for ev in &attempts {
                let ev_end = add_duration(ev.start, ev.duration);
                // client-go internal/locate/region_request.go:986
                send_span.event_at(
                    format!(
                        "send {} request to region {} at {}",
                        ev.cmd_type, ev.region_id, ev.store_addr
                    ),
                    ev.start,
                );
                // client-go internal/client/client.go:577
                let rpc_span = send_span.start_child_at(
                    format!(
                        "rpcClient.SendRequest, region ID: {}, type: {}",
                        ev.region_id, ev.cmd_type
                    ),
                    ev.start,
                );
                if let Some((resp_type, batch_len)) = ev.batch_receive {
                    // client-go internal/client/client_batch.go:1084
                    rpc_span.event_at(
                        format!(
                            "receive {resp_type} response with other {batch_len} batched requests from {}",
                            ev.store_addr
                        ),
                        ev_end,
                    );
                }
                if let Some(ed) = &ev.exec_details_v2 {
                    let input = exec_details_v2_to_tikv_input(ed);
                    record_tikv_spans_from_exec_details_v2(&rpc_span, ev.start, &input);
                }
                rpc_span.finish_at(ev_end);
            }

            send_span.finish_at(group_end);
        }
    }
}

impl Drop for RpcTraceSpanCollector {
    // glue: D14.3 ensure all buffered RPC trace events are flushed on completion, error, or cancel
    fn drop(&mut self) {
        self.flush();
    }
}

// glue: saturating SystemTime + Duration helper for synthetic RPC span end timestamps
fn add_duration(start: SystemTime, dur: Duration) -> SystemTime {
    start.checked_add(dur).unwrap_or(start)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;
    use tidb_execdetails::tracing::util::{SpanRecorder, build_log_rows, build_row_tree};

    #[test]
    fn test_rpc_trace_collector_groups_by_send_seq_and_attempt() {
        let rec = SpanRecorder::with_trace_id(1);
        let t0 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let root = rec.start_root_at("tikvTxn.BatchGet", t0);

        {
            let collector = RpcTraceSpanCollector::new(root.clone());
            let obs = collector.observer();

            // Group 10: two attempts (in-loop retry on region 100)
            obs.observe(&RpcTraceEvent {
                send_seq: 10,
                attempt: 0,
                region_id: 100,
                store_addr: "127.0.0.1:20160".to_owned(),
                cmd_type: "BatchGet",
                start: t0 + Duration::from_millis(1),
                duration: Duration::from_millis(2),
                exec_details_v2: None,
                batch_receive: None,
            });
            obs.observe(&RpcTraceEvent {
                send_seq: 10,
                attempt: 1,
                region_id: 100,
                store_addr: "127.0.0.1:20161".to_owned(),
                cmd_type: "BatchGet",
                start: t0 + Duration::from_millis(4),
                duration: Duration::from_millis(3),
                exec_details_v2: Some(kvrpcpb::ExecDetailsV2 {
                    time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                        total_rpc_wall_time_ns: 2_000_000,
                        wait_wall_time_ns: 500_000,
                        process_wall_time_ns: 1_000_000,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                batch_receive: Some(("*tikvpb.BatchCommandsResponse_Response_BatchGet", 2)),
            });

            // Group 11: distinct send_seq on SAME region 100 (outer re-split)
            obs.observe(&RpcTraceEvent {
                send_seq: 11,
                attempt: 0,
                region_id: 100,
                store_addr: "127.0.0.1:20161".to_owned(),
                cmd_type: "BatchGet",
                start: t0 + Duration::from_millis(10),
                duration: Duration::from_millis(2),
                exec_details_v2: None,
                batch_receive: None,
            });
        }
        root.finish_at(t0 + Duration::from_millis(15));

        let spans = rec.take_spans();
        let rows = build_row_tree(&spans);
        let ops: Vec<&str> = rows.iter().map(|r| r.operation.as_str()).collect();
        assert_eq!(
            ops,
            vec![
                "tikvTxn.BatchGet",
                "  ├─regionRequest.SendReqCtx",
                "  │ ├─rpcClient.SendRequest, region ID: 100, type: BatchGet",
                "  │ └─rpcClient.SendRequest, region ID: 100, type: BatchGet",
                "  │   └─tikv.RPC",
                "  │     ├─tikv.Wait",
                "  │     └─tikv.Process",
                "  └─regionRequest.SendReqCtx",
                "    └─rpcClient.SendRequest, region ID: 100, type: BatchGet",
            ]
        );

        let log_rows = build_log_rows(&spans);
        assert!(log_rows.iter().any(|r| {
            r.span_name == "regionRequest.SendReqCtx"
                && r.event == "send BatchGet request to region 100 at 127.0.0.1:20160"
        }));
        assert!(log_rows.iter().any(|r| {
            r.span_name == "rpcClient.SendRequest, region ID: 100, type: BatchGet"
                && r.event
                    == "receive *tikvpb.BatchCommandsResponse_Response_BatchGet response with other 2 batched requests from 127.0.0.1:20161"
        }));
    }
}
