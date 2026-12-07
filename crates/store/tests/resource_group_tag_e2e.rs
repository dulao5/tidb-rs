//! Live playground E2E comparison of `kvrpcpb::Context.resource_group_tag` bytes received by
//! patched TiKV from Go TiDB v8.5.8 vs `tidb-rs --new-stack=strict` across PointGet (PK + unique
//! index), BatchPointGet (PK + unique index), and Coprocessor range queries.
//!
//! Subscribes directly to TiKV's `ResourceMeteringPubSub::Subscribe` gRPC stream so the test
//! observes the exact raw tag bytes that arrive at TiKV.
//!
//! Usage (against an isolated patched-TiKV playground):
//! ```sh
//! TIDB_RS_E2E_TIKV_ADDR=http://127.0.0.1:20160 \
//! TIDB_RS_E2E_GO_PORT=4000 \
//! TIDB_RS_E2E_RS_PORT=4001 \
//! cargo test --locked -p tidb-store --test resource_group_tag_e2e -- --ignored --nocapture
//! ```

use std::collections::BTreeSet;
use std::process::Command;
use std::time::{Duration, Instant};

use protobuf::Message as _;
use tikv_client::proto::resource_usage_agent::resource_metering_pub_sub_client::ResourceMeteringPubSubClient;
use tikv_client::proto::resource_usage_agent::{ResourceMeteringRequest, resource_usage_record};

fn run_mysql(port: u16, sql: &str) -> String {
    let out = Command::new("mysql")
        .args([
            "-h",
            "127.0.0.1",
            "-P",
            &port.to_string(),
            "-u",
            "root",
            "-N",
            "-B",
            "-e",
            sql,
        ])
        .output()
        .expect("spawn mysql client");
    assert!(
        out.status.success(),
        "mysql -P {port} failed for `{sql}`:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn decode_tag(bytes: &[u8]) -> tipb::ResourceGroupTag {
    let mut tag = tipb::ResourceGroupTag::default();
    tag.merge_from_bytes(bytes)
        .expect("valid tipb::ResourceGroupTag");
    tag
}

fn format_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

async fn collect_tags_for_table(
    stream: &mut tonic::Streaming<tikv_client::proto::resource_usage_agent::ResourceUsageRecord>,
    table_id: i64,
    expected_count: usize,
    timeout: Duration,
) -> BTreeSet<Vec<u8>> {
    let mut found = BTreeSet::new();
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, stream.message()).await {
            Ok(Ok(Some(rec))) => {
                if let Some(resource_usage_record::RecordOneof::Record(group_rec)) =
                    rec.record_oneof
                    && !group_rec.resource_group_tag.is_empty()
                {
                    let mut tag = tipb::ResourceGroupTag::default();
                    if tag.merge_from_bytes(&group_rec.resource_group_tag).is_ok()
                        && tag.get_table_id() == table_id
                        && !tag.get_sql_digest().is_empty()
                        && !tag.get_plan_digest().is_empty()
                    {
                        found.insert(group_rec.resource_group_tag);
                        if found.len() >= expected_count {
                            break;
                        }
                    }
                }
            }
            Ok(Ok(None)) => panic!("TiKV ResourceMeteringPubSub stream closed unexpectedly"),
            Ok(Err(e)) => panic!("TiKV ResourceMeteringPubSub stream error: {e}"),
            Err(_) => break,
        }
    }
    found
}

#[tokio::test]
#[ignore = "requires a live patched-TiKV playground; set TIDB_RS_E2E_TIKV_ADDR, TIDB_RS_E2E_GO_PORT, TIDB_RS_E2E_RS_PORT"]
async fn live_playground_resource_group_tag_matches_go_byte_for_byte() {
    let tikv_addr = std::env::var("TIDB_RS_E2E_TIKV_ADDR")
        .expect("set TIDB_RS_E2E_TIKV_ADDR (e.g. http://127.0.0.1:20160)");
    let go_port: u16 = std::env::var("TIDB_RS_E2E_GO_PORT")
        .expect("set TIDB_RS_E2E_GO_PORT")
        .parse()
        .expect("valid u16 Go TiDB port");
    let rs_port: u16 = std::env::var("TIDB_RS_E2E_RS_PORT")
        .expect("set TIDB_RS_E2E_RS_PORT")
        .parse()
        .expect("valid u16 tidb-rs port");

    // 1. Seed schema and data through Go TiDB.
    run_mysql(
        go_port,
        "CREATE DATABASE IF NOT EXISTS rg_tag_e2e; \
         DROP TABLE IF EXISTS rg_tag_e2e.t_rg; \
         CREATE TABLE rg_tag_e2e.t_rg (id BIGINT PRIMARY KEY, c VARCHAR(32), u BIGINT UNIQUE KEY); \
         INSERT INTO rg_tag_e2e.t_rg VALUES (1, 'alpha', 10), (2, 'beta', 20), (3, 'gamma', 30); \
         ANALYZE TABLE rg_tag_e2e.t_rg;",
    );
    let table_id: i64 = run_mysql(
        go_port,
        "SELECT TIDB_TABLE_ID FROM information_schema.tables \
         WHERE table_schema = 'rg_tag_e2e' AND table_name = 't_rg';",
    )
    .parse()
    .expect("valid table_id");
    eprintln!("[rg_tag_e2e] seeded rg_tag_e2e.t_rg table_id={table_id}");

    // Wait briefly so tidb-rs refreshes metadata / schema cache.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // 2. Subscribe to TiKV ResourceMeteringPubSub.
    let mut client = ResourceMeteringPubSubClient::connect(tikv_addr.clone())
        .await
        .expect("connect to TiKV ResourceMeteringPubSub");
    let mut stream = client
        .subscribe(ResourceMeteringRequest {})
        .await
        .expect("subscribe to ResourceMeteringPubSub")
        .into_inner();
    // Allow TiKV's SummaryRecorder to flip enabled = true before running queries.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let workload_sql = "USE rg_tag_e2e; \
        SELECT c FROM t_rg WHERE id = 1; \
        SELECT c FROM t_rg WHERE u = 10; \
        BEGIN; SELECT id, c FROM t_rg WHERE u = 20; COMMIT; \
        SELECT c FROM t_rg WHERE id IN (1, 2); \
        SELECT c FROM t_rg WHERE u IN (10, 20); \
        SELECT c FROM t_rg WHERE id BETWEEN 1 AND 3 ORDER BY id;";

    // Expected distinct tags for table_id:
    // 1) PointGet PK (LabelRow)
    // 2) PointGet unique index, autocommit MaxTS (LabelIndex + LabelRow = 2)
    // 3) PointGet unique index, explicit txn non-MaxTS (LabelIndex + LabelRow = 2)
    // 4) BatchPointGet PK (LabelRow)
    // 5) BatchPointGet unique index (LabelIndex + LabelRow = 2)
    // 6) Coprocessor range scan (LabelRow)
    // Total = 9 distinct raw tags.
    let expected_distinct_tags = 9usize;

    // 3. Run workload on Go TiDB and collect tags from TiKV.
    let go_out = run_mysql(go_port, workload_sql);
    let go_tags = collect_tags_for_table(
        &mut stream,
        table_id,
        expected_distinct_tags,
        Duration::from_secs(12),
    )
    .await;
    eprintln!(
        "[rg_tag_e2e] Go TiDB produced {} distinct tags on TiKV:",
        go_tags.len()
    );
    for raw in &go_tags {
        let t = decode_tag(raw);
        eprintln!(
            "  GO  label={:?} table_id={} sql={} plan={} raw={}",
            t.get_label(),
            t.get_table_id(),
            format_hex(t.get_sql_digest()),
            format_hex(t.get_plan_digest()),
            format_hex(raw)
        );
    }
    assert_eq!(
        go_tags.len(),
        expected_distinct_tags,
        "expected {expected_distinct_tags} distinct tags from Go TiDB on TiKV"
    );

    // Drain one reporting interval so Go's records don't bleed into tidb-rs's window.
    tokio::time::sleep(Duration::from_secs(3)).await;
    while tokio::time::timeout(Duration::from_millis(200), stream.message())
        .await
        .is_ok()
    {}

    // 4. Run the exact same workload on tidb-rs (--new-stack=strict) and collect tags from TiKV.
    let rs_out = run_mysql(rs_port, workload_sql);
    assert_eq!(rs_out, go_out, "query results must match Go TiDB");
    let rs_tags = collect_tags_for_table(
        &mut stream,
        table_id,
        expected_distinct_tags,
        Duration::from_secs(12),
    )
    .await;
    eprintln!(
        "[rg_tag_e2e] tidb-rs produced {} distinct tags on TiKV:",
        rs_tags.len()
    );
    for raw in &rs_tags {
        let t = decode_tag(raw);
        eprintln!(
            "  RS  label={:?} table_id={} sql={} plan={} raw={}",
            t.get_label(),
            t.get_table_id(),
            format_hex(t.get_sql_digest()),
            format_hex(t.get_plan_digest()),
            format_hex(raw)
        );
    }
    assert_eq!(
        rs_tags, go_tags,
        "raw resource_group_tag bytes received by TiKV from tidb-rs must equal Go TiDB byte for byte"
    );
}
