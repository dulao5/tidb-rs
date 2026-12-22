//! Test-only E2E helper that places a single 2PC `PrewriteRequest` lock (long TTL, no commit)
//! on a TiDB table record key (`t_<table_id>_r_<handle>`), prints a JSON status line to stdout,
//! waits until stdin closes (or `--max-hold-secs` elapses), and cleans up via `BatchRollback`.
//!
//! Strictly test tooling for `#1264` `INFORMATION_SCHEMA.DATA_LOCK_WAITS` `resolving_locks`
//! verification; never part of `client-rust` or `tidb-store` public library API.

use std::io::{Read, Write};
use std::time::Duration;

use tidb_codec::encode_int;
use tidb_tablecodec::encode_row_key;
use tikv_client::proto::{kvrpcpb, tikvpb};
use tikv_client::{TimestampExt, TransactionClient};

// glue: test-only CLI arg parsing for #1264 E2E prewrite lock helper
fn parse_args() -> Result<(String, i64, i64, u64, u64, bool), String> {
    let mut pd = None;
    let mut table_id = None;
    let mut handle = None;
    let mut ttl_ms: u64 = 60_000;
    let mut max_hold_secs: u64 = 60;
    let mut async_commit = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let next = |flag: &str, it: &mut std::iter::Skip<std::env::Args>| {
            it.next().ok_or_else(|| format!("missing value for {flag}"))
        };
        match arg.as_str() {
            "--pd" => pd = Some(next("--pd", &mut args)?),
            "--table-id" => {
                table_id = Some(
                    next("--table-id", &mut args)?
                        .parse::<i64>()
                        .map_err(|e| format!("invalid --table-id: {e}"))?,
                );
            }
            "--handle" => {
                handle = Some(
                    next("--handle", &mut args)?
                        .parse::<i64>()
                        .map_err(|e| format!("invalid --handle: {e}"))?,
                );
            }
            "--ttl-ms" => {
                ttl_ms = next("--ttl-ms", &mut args)?
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --ttl-ms: {e}"))?;
            }
            "--max-hold-secs" => {
                max_hold_secs = next("--max-hold-secs", &mut args)?
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --max-hold-secs: {e}"))?;
            }
            "--async-commit" => async_commit = true,
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    let pd = pd.ok_or_else(|| "missing --pd".to_owned())?;
    let table_id = table_id.ok_or_else(|| "missing --table-id".to_owned())?;
    let handle = handle.ok_or_else(|| "missing --handle".to_owned())?;
    Ok((pd, table_id, handle, ttl_ms, max_hold_secs, async_commit))
}

// glue: test-only 2PC prewrite + rollback entrypoint for #1264 E2E verification
#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("hold_prewrite_lock error: {err}");
        std::process::exit(1);
    }
}

// glue: test-only 2PC prewrite lock holder implementation (#1264)
async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let (pd_addr, table_id, handle, ttl_ms, max_hold_secs, async_commit) = parse_args()?;
    let client = TransactionClient::new(vec![pd_addr]).await?;
    let start_ts = client.current_timestamp().await?.version();

    let mut enc_handle = Vec::new();
    encode_int(&mut enc_handle, handle);
    let key: Vec<u8> = encode_row_key(table_id, &enc_handle).to_vec();
    let key_hex: String = key.iter().map(|b| format!("{b:02X}")).collect();

    let diag = client.diag_client();
    let regions = diag.load_regions_in_key_range(&key, &[], 5_000).await?;
    let region = regions
        .into_iter()
        .find(|r| r.contains_bytes(&key))
        .ok_or("region containing record key not found")?;
    let leader = region
        .leader
        .clone()
        .ok_or("region leader missing for record key")?;
    let store = diag.get_store(leader.store_id).await?;
    let ch = diag.connect_grpc(&store.address).await?;
    let mut tikv = tikvpb::tikv_client::TikvClient::new(ch);

    let ctx = kvrpcpb::Context {
        region_id: region.region.id,
        region_epoch: region.region.region_epoch.clone(),
        peer: Some(leader),
        ..Default::default()
    };

    // Place a 2PC Put prewrite lock (uncommitted) with `ttl_ms`.
    // When `--async-commit` is set, TiKV's `CheckTxnStatus` returns `TxnStatus::uncommitted(lock, false)`
    // even for autocommit `PointGet` (`caller_start_ts == u64::MAX`), blocking `get_at_max_ts` too.
    let (min_commit_ts, max_commit_ts) = if async_commit {
        (start_ts + 1, start_ts.saturating_add(ttl_ms << 18))
    } else {
        (0, 0)
    };
    let prewrite_req = kvrpcpb::PrewriteRequest {
        context: Some(ctx.clone()),
        mutations: vec![kvrpcpb::Mutation {
            op: kvrpcpb::Op::Put as i32,
            key: key.clone(),
            value: vec![0x80, 0x00],
            ..Default::default()
        }],
        primary_lock: key.clone(),
        start_version: start_ts,
        lock_ttl: ttl_ms,
        txn_size: 1,
        min_commit_ts,
        use_async_commit: async_commit,
        max_commit_ts,
        ..Default::default()
    };
    let prewrite_resp = tikv.kv_prewrite(prewrite_req).await?.into_inner();
    if let Some(re) = prewrite_resp.region_error {
        return Err(format!("Prewrite region_error: {re:?}").into());
    }
    if !prewrite_resp.errors.is_empty() {
        return Err(format!("Prewrite key_errors: {:?}", prewrite_resp.errors).into());
    }

    println!(
        "{{\"status\":\"locked\",\"start_ts\":{start_ts},\"key_hex\":\"{key_hex}\",\"region_id\":{},\"store_addr\":\"{}\"}}",
        region.region.id, store.address
    );
    std::io::stdout().flush()?;

    // Hold lock until parent closes stdin or max_hold_secs elapses.
    let stdin_wait = tokio::task::spawn_blocking(|| {
        let mut buf = Vec::new();
        let _ = std::io::stdin().read_to_end(&mut buf);
    });
    let _ = tokio::time::timeout(Duration::from_secs(max_hold_secs), stdin_wait).await;

    // Clean up lock immediately via BatchRollback.
    let rollback_req = kvrpcpb::BatchRollbackRequest {
        context: Some(ctx),
        start_version: start_ts,
        keys: vec![key],
        ..Default::default()
    };
    let _ = tikv.kv_batch_rollback(rollback_req).await;
    Ok(())
}
