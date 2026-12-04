//! TPC-C read workload for `tools/ab` (dulao5/tidb-rs#626, C5).
//!
//! Covers all pure read-only templates (Order-Status, Stock-Level) and `FOR UPDATE`-stripped
//! read parts of write transactions (New-Order, Payment, Delivery) captured verbatim from
//! `go-tpc` v1.12.0 (`tiup bench tpcc`). Every case runs via both the text protocol and
//! server-side prepared statements (including `--plan-cache`).

use crate::exec::{Outcome, Side};
use crate::rng::Rng;
use crate::sql::Kind;
use crate::workload::{Case, Param};

/// Fixed-SQL TPC-C templates (19 templates; 4 additional batched-IN templates construct their
/// placeholder lists dynamically to match `go-tpc` batching).
pub const SQL_OS_CUSTOMER_BY_ID: &str = "SELECT c_balance, c_first, c_middle, c_last FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
pub const SQL_OS_CUSTOMER_COUNT_BY_LAST: &str =
    "SELECT count(c_id) namecnt FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ?";
pub const SQL_OS_CUSTOMER_LIST_BY_LAST: &str = "SELECT c_balance, c_first, c_middle, c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ? ORDER BY c_first ASC";
pub const SQL_OS_LATEST_ORDER: &str = "SELECT o_id, o_carrier_id, o_entry_d FROM orders WHERE o_w_id = ? AND o_d_id = ? AND o_c_id = ? ORDER BY o_id DESC LIMIT 1";
pub const SQL_OS_ORDER_LINES: &str = "SELECT ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_delivery_d FROM order_line WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?";

pub const SQL_SL_DISTRICT_NEXT_OID: &str =
    "SELECT d_next_o_id FROM district WHERE d_w_id = ? AND d_id = ?";
pub const SQL_SL_STOCK_COUNT_HINT: &str = "SELECT /*+ TIDB_INLJ(order_line,stock) */ COUNT(DISTINCT (s_i_id)) stock_count FROM order_line, stock WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id < ? AND ol_o_id >= ? - 20 AND s_w_id = ? AND s_i_id = ol_i_id AND s_quantity < ?";
pub const SQL_SL_STOCK_COUNT_NOHINT: &str = "SELECT COUNT(DISTINCT (s_i_id)) stock_count FROM order_line, stock WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id < ? AND ol_o_id >= ? - 20 AND s_w_id = ? AND s_i_id = ol_i_id AND s_quantity < ?";

pub const SQL_NO_CUSTOMER_WAREHOUSE: &str = "SELECT c_discount, c_last, c_credit, w_tax FROM customer, warehouse WHERE w_id = ? AND c_w_id = w_id AND c_d_id = ? AND c_id = ?";
pub const SQL_NO_DISTRICT: &str =
    "SELECT d_next_o_id, d_tax FROM district WHERE d_id = ? AND d_w_id = ?";
pub const SQL_NO_ITEM_POINT: &str = "SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id = ?";
pub const SQL_NO_STOCK_POINT: &str = "SELECT s_i_id, s_quantity, s_data, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10 FROM stock WHERE s_w_id = ? AND s_i_id = ?";

pub const SQL_PAY_WAREHOUSE: &str =
    "SELECT w_street_1, w_street_2, w_city, w_state, w_zip, w_name FROM warehouse WHERE w_id = ?";
pub const SQL_PAY_DISTRICT: &str = "SELECT d_street_1, d_street_2, d_city, d_state, d_zip, d_name FROM district WHERE d_w_id = ? AND d_id = ?";
pub const SQL_PAY_CUSTOMER_BY_ID: &str = "SELECT c_first, c_middle, c_last, c_street_1, c_street_2, c_city, c_state, c_zip, c_phone, c_credit, c_credit_lim, c_discount, c_balance, c_since FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
pub const SQL_PAY_CUSTOMER_DATA: &str =
    "SELECT c_data FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";

pub const SQL_DEL_MIN_NEW_ORDER: &str =
    "SELECT no_o_id FROM new_order WHERE no_w_id = ? AND no_d_id = ? ORDER BY no_o_id ASC LIMIT 1";
pub const SQL_DEL_ORDER_POINT: &str =
    "SELECT o_d_id, o_c_id FROM orders WHERE o_w_id = ? AND o_d_id = ? AND o_id = ?";
pub const SQL_DEL_ORDER_LINE_SUM_POINT: &str =
    "SELECT SUM(ol_amount) FROM order_line WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?";

/// All 23 TPC-C template names in deterministic execution order.
#[cfg(test)]
pub const TPCC_TEMPLATE_NAMES: &[&str] = &[
    "os_customer_by_id",
    "os_customer_count_by_last",
    "os_customer_list_by_last",
    "os_latest_order",
    "os_order_lines",
    "sl_district_next_oid",
    "sl_stock_count_hint",
    "sl_stock_count_nohint",
    "no_customer_warehouse",
    "no_district",
    "no_item_point",
    "no_item_batch",
    "no_stock_point",
    "no_stock_batch",
    "pay_warehouse",
    "pay_district",
    "pay_customer_by_id",
    "pay_customer_data",
    "del_min_new_order",
    "del_order_point",
    "del_orders_batch",
    "del_order_line_sum_point",
    "del_order_line_sum_batch",
];

/// The TPC-C transaction a template's statement comes from (its name's prefix), the group
/// `ab tpcc` reports latency by (#722).
pub fn transaction_type(template: &str) -> &'static str {
    match template.split('_').next() {
        Some("os") => "order_status",
        Some("sl") => "stock_level",
        Some("no") => "new_order",
        Some("pay") => "payment",
        Some("del") => "delivery",
        _ => "other",
    }
}

const DISTRICTS_PER_WAREHOUSE: i64 = 10;
const CUSTOMERS_PER_DISTRICT: i64 = 3000;
const ITEMS: i64 = 100_000;
const INITIAL_ORDERS_PER_DISTRICT: i64 = 3000;

/// Live dataset summary sampled from Go TiDB (A) before generating cases.
#[derive(Debug, Clone)]
pub struct TpccSpec {
    pub warehouses: i64,
    /// Random cases per template (edge cases come on top).
    pub per_template: usize,
    pub edge_cases: bool,
    /// Live `c_last` values sampled from `customer` (sorted for determinism).
    pub c_lasts: Vec<String>,
    /// Live `(d_w_id, d_id, d_next_o_id)` rows from `district`.
    pub districts: Vec<(i64, i64, i64)>,
    /// Live `(o_w_id, o_d_id, o_c_id, o_id)` rows with `o_carrier_id IS NULL`.
    pub orders_null_carrier: Vec<(i64, i64, i64, i64)>,
    /// Live `(o_w_id, o_d_id, o_c_id, o_id)` rows with `o_carrier_id IS NOT NULL`.
    pub orders_with_carrier: Vec<(i64, i64, i64, i64)>,
    /// Live `(no_w_id, no_d_id, min_o_id, max_o_id)` bounds from `new_order`.
    pub new_order_bounds: Vec<(i64, i64, i64, i64)>,
    /// Region boundary keys from `information_schema.tikv_region_status`.
    pub customer_boundaries: Vec<(i64, i64, i64)>,
    pub stock_boundaries: Vec<(i64, i64)>,
    pub order_line_boundaries: Vec<(i64, i64, i64)>,
}

fn unquote_cell(cell: &str) -> String {
    serde_json::from_str::<String>(cell).unwrap_or_else(|_| cell.trim_matches('"').to_string())
}

fn parse_i64_cell(cell: &str) -> Option<i64> {
    unquote_cell(cell).parse::<i64>().ok()
}

/// Samples live TPC-C data and region boundaries from Go TiDB (A).
pub async fn sample_spec(
    a: &mut Side,
    warehouses_override: Option<i64>,
    per_template: usize,
    edge_cases: bool,
) -> Result<TpccSpec, String> {
    let warehouses = match warehouses_override {
        Some(w) if w >= 1 => w,
        Some(w) => return Err(format!("--warehouses must be >= 1, got {w}")),
        None => match a.query("SELECT MAX(w_id) FROM warehouse").await {
            Outcome::Rows { rows, .. } => rows
                .first()
                .and_then(|r| r.first())
                .and_then(|v| parse_i64_cell(v))
                .filter(|&w| w >= 1)
                .ok_or_else(|| "warehouse table is empty".to_string())?,
            other => {
                return Err(format!(
                    "cannot read MAX(w_id) of warehouse on A: {other:?}"
                ));
            }
        },
    };

    let c_lasts = match a
        .query("SELECT DISTINCT c_last FROM customer WHERE c_last IS NOT NULL ORDER BY c_last LIMIT 200")
        .await
    {
        Outcome::Rows { rows, .. } => rows
            .iter()
            .filter_map(|r| r.first().map(|v| unquote_cell(v)))
            .collect(),
        other => return Err(format!("cannot sample c_last from customer on A: {other:?}")),
    };

    let districts = match a
        .query("SELECT d_w_id, d_id, d_next_o_id FROM district ORDER BY d_w_id, d_id")
        .await
    {
        Outcome::Rows { rows, .. } => rows
            .iter()
            .filter_map(|r| {
                Some((
                    parse_i64_cell(r.first()?)?,
                    parse_i64_cell(r.get(1)?)?,
                    parse_i64_cell(r.get(2)?)?,
                ))
            })
            .collect(),
        other => return Err(format!("cannot sample district on A: {other:?}")),
    };

    let orders_null_carrier = query_order_quads(
        a,
        "SELECT o_w_id, o_d_id, o_c_id, o_id FROM orders WHERE o_carrier_id IS NULL ORDER BY o_w_id, o_d_id, o_id LIMIT 100",
    )
    .await?;
    let orders_with_carrier = query_order_quads(
        a,
        "SELECT o_w_id, o_d_id, o_c_id, o_id FROM orders WHERE o_carrier_id IS NOT NULL ORDER BY o_w_id, o_d_id, o_id LIMIT 100",
    )
    .await?;

    let new_order_bounds = match a
        .query(
            "SELECT no_w_id, no_d_id, MIN(no_o_id), MAX(no_o_id) FROM new_order GROUP BY no_w_id, no_d_id ORDER BY no_w_id, no_d_id",
        )
        .await
    {
        Outcome::Rows { rows, .. } => rows
            .iter()
            .filter_map(|r| {
                Some((
                    parse_i64_cell(r.first()?)?,
                    parse_i64_cell(r.get(1)?)?,
                    parse_i64_cell(r.get(2)?)?,
                    parse_i64_cell(r.get(3)?)?,
                ))
            })
            .collect(),
        other => return Err(format!("cannot sample new_order bounds on A: {other:?}")),
    };

    let (customer_boundaries, stock_boundaries, order_line_boundaries) =
        sample_region_boundaries(a).await;

    Ok(TpccSpec {
        warehouses,
        per_template,
        edge_cases,
        c_lasts,
        districts,
        orders_null_carrier,
        orders_with_carrier,
        new_order_bounds,
        customer_boundaries,
        stock_boundaries,
        order_line_boundaries,
    })
}

async fn query_order_quads(a: &mut Side, sql: &str) -> Result<Vec<(i64, i64, i64, i64)>, String> {
    match a.query(sql).await {
        Outcome::Rows { rows, .. } => Ok(rows
            .iter()
            .filter_map(|r| {
                Some((
                    parse_i64_cell(r.first()?)?,
                    parse_i64_cell(r.get(1)?)?,
                    parse_i64_cell(r.get(2)?)?,
                    parse_i64_cell(r.get(3)?)?,
                ))
            })
            .collect()),
        other => Err(format!("cannot sample orders on A: {other:?}")),
    }
}

/// Decodes `information_schema.tikv_region_status` start keys for `customer`, `stock`, and
/// `order_line` (supporting both `TIDB_DECODE_KEY` JSON handles from `SPLIT TABLE ... BY` and raw
/// memcomparable hex keys from `SPLIT TABLE ... BETWEEN ... REGIONS`).
async fn sample_region_boundaries(
    a: &mut Side,
) -> (Vec<(i64, i64, i64)>, Vec<(i64, i64)>, Vec<(i64, i64, i64)>) {
    let mut cust = Vec::new();
    let mut stock = Vec::new();
    let mut ol = Vec::new();
    let Outcome::Rows { rows, .. } = a
        .query(
            "SELECT TABLE_NAME, START_KEY, TIDB_DECODE_KEY(START_KEY) \
             FROM information_schema.tikv_region_status \
             WHERE DB_NAME = DATABASE() \
               AND TABLE_NAME IN ('customer', 'stock', 'order_line') \
               AND IS_INDEX = 0 \
             ORDER BY TABLE_NAME, START_KEY",
        )
        .await
    else {
        return (cust, stock, ol);
    };
    for r in rows {
        let Some(table) = r.first().map(|s| unquote_cell(s).to_ascii_lowercase()) else {
            continue;
        };
        let raw_hex = r.get(1).map(|s| unquote_cell(s)).unwrap_or_default();
        let decoded = r.get(2).map(|s| unquote_cell(s)).unwrap_or_default();
        match table.as_str() {
            "customer" => {
                if let Some(t) = parse_boundary_3(&decoded, &raw_hex, ("c_w_id", "c_d_id", "c_id"))
                {
                    cust.push(t);
                }
            }
            "stock" => {
                if let Some(t) = parse_boundary_2(&decoded, &raw_hex, ("s_w_id", "s_i_id")) {
                    stock.push(t);
                }
            }
            "order_line" => {
                if let Some(t) =
                    parse_boundary_3(&decoded, &raw_hex, ("ol_w_id", "ol_d_id", "ol_o_id"))
                {
                    ol.push(t);
                }
            }
            _ => {}
        }
    }
    cust.sort_unstable();
    cust.dedup();
    stock.sort_unstable();
    stock.dedup();
    ol.sort_unstable();
    ol.dedup();
    (cust, stock, ol)
}

fn parse_handle_field(handle: &serde_json::Value, key: &str) -> Option<i64> {
    let v = handle.get(key)?;
    v.as_i64().or_else(|| v.as_str()?.parse::<i64>().ok())
}

fn parse_boundary_2(decoded: &str, raw_hex: &str, keys: (&str, &str)) -> Option<(i64, i64)> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(decoded)
        && let Some(h) = v.get("handle")
        && let (Some(a), Some(b)) = (parse_handle_field(h, keys.0), parse_handle_field(h, keys.1))
    {
        return Some((a, b));
    }
    let ints = decode_memcomparable_record_ints(raw_hex);
    if ints.len() >= 2 {
        Some((ints[0], ints[1]))
    } else {
        None
    }
}

fn parse_boundary_3(
    decoded: &str,
    raw_hex: &str,
    keys: (&str, &str, &str),
) -> Option<(i64, i64, i64)> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(decoded)
        && let Some(h) = v.get("handle")
        && let (Some(a), Some(b), Some(c)) = (
            parse_handle_field(h, keys.0),
            parse_handle_field(h, keys.1),
            parse_handle_field(h, keys.2),
        )
    {
        return Some((a, b, c));
    }
    let ints = decode_memcomparable_record_ints(raw_hex);
    match ints.as_slice() {
        [a, b, c, ..] => Some((*a, *b, *c)),
        [a, b] => Some((*a, *b, 1)),
        _ => None,
    }
}

/// Decodes a hex-encoded TiKV memcomparable record key (`t<8B table_id>_r<datum-int>...`) into
/// its leading integer primary-key columns.
fn decode_memcomparable_record_ints(hex: &str) -> Vec<i64> {
    let bytes = match hex_decode(hex) {
        Some(b) => b,
        None => return Vec::new(),
    };
    let mut raw = Vec::with_capacity(bytes.len());
    for chunk in bytes.as_chunks::<9>().0 {
        let marker = chunk[8];
        if marker == 0xFF {
            raw.extend_from_slice(&chunk[..8]);
        } else if marker >= 0xF7 {
            let pad = (0xFF - marker) as usize;
            if pad > 8 {
                return Vec::new();
            }
            raw.extend_from_slice(&chunk[..8 - pad]);
            break;
        } else {
            return Vec::new();
        }
    }
    // Record prefix: 't' (1 byte) + table_id (8 bytes) + "_r" (2 bytes).
    if raw.len() < 11 || raw[0] != b't' || &raw[9..11] != b"_r" {
        return Vec::new();
    }
    let mut rest = &raw[11..];
    let mut out = Vec::new();
    // TiDB datum IntFlag = 0x03 followed by 8-byte sign-flipped big-endian i64.
    while rest.len() >= 9 && rest[0] == 0x03 {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&rest[1..9]);
        let u = u64::from_be_bytes(buf) ^ (1u64 << 63);
        out.push(u as i64);
        rest = &rest[9..];
    }
    out
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let b = s.as_bytes();
    if !b.len().is_multiple_of(2) {
        return None;
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    let mut out = Vec::with_capacity(b.len() / 2);
    for pair in b.as_chunks::<2>().0 {
        out.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Some(out)
}

fn sql_no_item_batch(n: usize) -> String {
    let qs = vec!["?"; n].join(", ");
    format!("SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id IN ({qs})")
}

fn sql_no_stock_batch(n: usize) -> String {
    let qs = vec!["(?, ?)"; n].join(", ");
    format!(
        "SELECT s_i_id, s_quantity, s_data, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10 FROM stock WHERE (s_w_id, s_i_id) IN ({qs})"
    )
}

fn sql_del_orders_batch(n: usize) -> String {
    let qs = vec!["(?, ?, ?)"; n].join(", ");
    format!("SELECT o_d_id, o_c_id FROM orders WHERE (o_w_id, o_d_id, o_id) IN ({qs})")
}

fn sql_del_order_line_sum_batch(n: usize) -> String {
    let qs = vec!["(?, ?, ?)"; n].join(", ");
    format!(
        "SELECT ol_d_id, SUM(ol_amount) FROM order_line WHERE (ol_w_id, ol_d_id, ol_o_id) IN ({qs}) GROUP BY ol_d_id"
    )
}

fn mk_case(template: &str, sql: impl Into<String>, params: Vec<Param>) -> Case {
    Case {
        template: template.to_string(),
        sql: sql.into(),
        params,
        sorted: false,
        kind: Kind::Read,
        source: None,
        text: true,
        prepared: true,
        setup: false,
        execute: 0,
    }
}

fn pick<'a, T>(items: &'a [T], rng: &mut Rng) -> Option<&'a T> {
    if items.is_empty() {
        None
    } else {
        let idx = rng.range(0, (items.len() - 1) as i64) as usize;
        items.get(idx)
    }
}

/// Deterministic random + edge-case TPC-C read workload across all 23 templates.
pub fn tpcc_cases(spec: &TpccSpec, rng: &mut Rng) -> Vec<Case> {
    let mut cases = Vec::new();
    let w_max = spec.warehouses.max(1);
    let n = spec.per_template;
    let fallback_lasts = ["BARBARBAR", "OUGHTABLEPRI", "ATIONESEANTI"];
    let all_orders: Vec<(i64, i64, i64, i64)> = spec
        .orders_null_carrier
        .iter()
        .chain(spec.orders_with_carrier.iter())
        .copied()
        .collect();

    let pick_c_last = |rng: &mut Rng| -> String {
        if let Some(s) = pick(&spec.c_lasts, rng) {
            s.clone()
        } else {
            let idx = rng.range(0, (fallback_lasts.len() - 1) as i64) as usize;
            fallback_lasts[idx].to_string()
        }
    };
    let pick_district = |rng: &mut Rng| -> (i64, i64, i64) {
        if let Some(&d) = pick(&spec.districts, rng) {
            d
        } else {
            (
                rng.range(1, w_max),
                rng.range(1, DISTRICTS_PER_WAREHOUSE),
                INITIAL_ORDERS_PER_DISTRICT + 1,
            )
        }
    };
    let pick_order = |rng: &mut Rng| -> (i64, i64, i64, i64) {
        if let Some(&o) = pick(&all_orders, rng) {
            o
        } else {
            (
                rng.range(1, w_max),
                rng.range(1, DISTRICTS_PER_WAREHOUSE),
                rng.range(1, CUSTOMERS_PER_DISTRICT),
                rng.range(1, INITIAL_ORDERS_PER_DISTRICT),
            )
        }
    };

    // 1. os_customer_by_id
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let d = rng.range(1, DISTRICTS_PER_WAREHOUSE);
        let c = rng.range(1, CUSTOMERS_PER_DISTRICT);
        cases.push(mk_case(
            "os_customer_by_id",
            SQL_OS_CUSTOMER_BY_ID,
            vec![Param::Int(w), Param::Int(d), Param::Int(c)],
        ));
    }
    if spec.edge_cases {
        for (w, d, c) in [
            (1, 1, 1),
            (w_max, DISTRICTS_PER_WAREHOUSE, CUSTOMERS_PER_DISTRICT),
            (1, 1, 0),
            (1, 1, -1),
            (1, 1, CUSTOMERS_PER_DISTRICT + 1),
            (w_max + 1, 1, 1),
        ] {
            cases.push(mk_case(
                "os_customer_by_id",
                SQL_OS_CUSTOMER_BY_ID,
                vec![Param::Int(w), Param::Int(d), Param::Int(c)],
            ));
        }
        for &(w, d, c) in &spec.customer_boundaries {
            for cid in [c - 1, c] {
                cases.push(mk_case(
                    "os_customer_by_id",
                    SQL_OS_CUSTOMER_BY_ID,
                    vec![Param::Int(w), Param::Int(d), Param::Int(cid)],
                ));
            }
        }
    }

    // 2. os_customer_count_by_last
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let d = rng.range(1, DISTRICTS_PER_WAREHOUSE);
        let last = pick_c_last(rng);
        cases.push(mk_case(
            "os_customer_count_by_last",
            SQL_OS_CUSTOMER_COUNT_BY_LAST,
            vec![Param::Int(w), Param::Int(d), Param::Str(last)],
        ));
    }
    if spec.edge_cases {
        for (w, d, last) in [
            (1, 1, "ZZZZZ_MISSING"),
            (1, 1, ""),
            (w_max + 1, 1, "BARBARBAR"),
        ] {
            cases.push(mk_case(
                "os_customer_count_by_last",
                SQL_OS_CUSTOMER_COUNT_BY_LAST,
                vec![Param::Int(w), Param::Int(d), Param::Str(last.to_string())],
            ));
        }
        if let Some(first) = spec.c_lasts.first() {
            cases.push(mk_case(
                "os_customer_count_by_last",
                SQL_OS_CUSTOMER_COUNT_BY_LAST,
                vec![Param::Int(1), Param::Int(1), Param::Str(first.clone())],
            ));
        }
    }

    // 3. os_customer_list_by_last
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let d = rng.range(1, DISTRICTS_PER_WAREHOUSE);
        let last = pick_c_last(rng);
        cases.push(mk_case(
            "os_customer_list_by_last",
            SQL_OS_CUSTOMER_LIST_BY_LAST,
            vec![Param::Int(w), Param::Int(d), Param::Str(last)],
        ));
    }
    if spec.edge_cases {
        for (w, d, last) in [(1, 1, "ZZZZZ_MISSING"), (1, 1, "")] {
            cases.push(mk_case(
                "os_customer_list_by_last",
                SQL_OS_CUSTOMER_LIST_BY_LAST,
                vec![Param::Int(w), Param::Int(d), Param::Str(last.to_string())],
            ));
        }
        if let Some(last) = spec.c_lasts.last() {
            cases.push(mk_case(
                "os_customer_list_by_last",
                SQL_OS_CUSTOMER_LIST_BY_LAST,
                vec![Param::Int(1), Param::Int(1), Param::Str(last.clone())],
            ));
        }
    }

    // 4. os_latest_order
    for _ in 0..n {
        let (w, d, c, _) = pick_order(rng);
        cases.push(mk_case(
            "os_latest_order",
            SQL_OS_LATEST_ORDER,
            vec![Param::Int(w), Param::Int(d), Param::Int(c)],
        ));
    }
    if spec.edge_cases {
        // Explicit NULL and non-NULL o_carrier_id orders, plus 0-row customer.
        for &(w, d, c, _) in spec
            .orders_null_carrier
            .iter()
            .take(3)
            .chain(spec.orders_with_carrier.iter().take(3))
        {
            cases.push(mk_case(
                "os_latest_order",
                SQL_OS_LATEST_ORDER,
                vec![Param::Int(w), Param::Int(d), Param::Int(c)],
            ));
        }
        for (w, d, c) in [(1, 1, 0), (1, 1, CUSTOMERS_PER_DISTRICT + 1)] {
            cases.push(mk_case(
                "os_latest_order",
                SQL_OS_LATEST_ORDER,
                vec![Param::Int(w), Param::Int(d), Param::Int(c)],
            ));
        }
    }

    // 5. os_order_lines
    for _ in 0..n {
        let (w, d, _, oid) = pick_order(rng);
        cases.push(mk_case(
            "os_order_lines",
            SQL_OS_ORDER_LINES,
            vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
        ));
    }
    if spec.edge_cases {
        // NULL ol_delivery_d (undelivered) vs non-NULL ol_delivery_d (delivered) + missing order.
        for &(w, d, _, oid) in spec
            .orders_null_carrier
            .iter()
            .take(3)
            .chain(spec.orders_with_carrier.iter().take(3))
        {
            cases.push(mk_case(
                "os_order_lines",
                SQL_OS_ORDER_LINES,
                vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
            ));
        }
        for (w, d, oid) in [(1, 1, 0), (1, 1, 999_999)] {
            cases.push(mk_case(
                "os_order_lines",
                SQL_OS_ORDER_LINES,
                vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
            ));
        }
        // Region boundaries on order_line (prefix scan crossing region split).
        for &(w, d, oid) in &spec.order_line_boundaries {
            for o in [oid - 1, oid] {
                cases.push(mk_case(
                    "os_order_lines",
                    SQL_OS_ORDER_LINES,
                    vec![Param::Int(w), Param::Int(d), Param::Int(o)],
                ));
            }
        }
    }

    // 6. sl_district_next_oid
    for _ in 0..n {
        let (w, d, _) = pick_district(rng);
        cases.push(mk_case(
            "sl_district_next_oid",
            SQL_SL_DISTRICT_NEXT_OID,
            vec![Param::Int(w), Param::Int(d)],
        ));
    }
    if spec.edge_cases {
        for (w, d) in [(1, 1), (w_max, DISTRICTS_PER_WAREHOUSE), (1, 0), (1, 11)] {
            cases.push(mk_case(
                "sl_district_next_oid",
                SQL_SL_DISTRICT_NEXT_OID,
                vec![Param::Int(w), Param::Int(d)],
            ));
        }
    }

    // 7 & 8. sl_stock_count_hint & sl_stock_count_nohint
    for (tpl, sql) in [
        ("sl_stock_count_hint", SQL_SL_STOCK_COUNT_HINT),
        ("sl_stock_count_nohint", SQL_SL_STOCK_COUNT_NOHINT),
    ] {
        for _ in 0..n {
            let (w, d, next_oid) = pick_district(rng);
            let threshold = rng.range(10, 20);
            cases.push(mk_case(
                tpl,
                sql,
                vec![
                    Param::Int(w),
                    Param::Int(d),
                    Param::Int(next_oid),
                    Param::Int(next_oid),
                    Param::Int(w),
                    Param::Int(threshold),
                ],
            ));
        }
        if spec.edge_cases {
            // ol_o_id < 20 boundary (0, 15, 20, 21), extreme thresholds, and region boundaries.
            for (w, d, next_oid, threshold) in [
                (1, 1, 0, 20),
                (1, 1, 15, 20),
                (1, 1, 20, 20),
                (1, 1, 21, 20),
                (1, 1, INITIAL_ORDERS_PER_DISTRICT + 1, 0),
                (1, 1, INITIAL_ORDERS_PER_DISTRICT + 1, 100),
            ] {
                cases.push(mk_case(
                    tpl,
                    sql,
                    vec![
                        Param::Int(w),
                        Param::Int(d),
                        Param::Int(next_oid),
                        Param::Int(next_oid),
                        Param::Int(w),
                        Param::Int(threshold),
                    ],
                ));
            }
            for &(w, d, oid) in &spec.order_line_boundaries {
                let next_oid = oid + 10;
                cases.push(mk_case(
                    tpl,
                    sql,
                    vec![
                        Param::Int(w),
                        Param::Int(d),
                        Param::Int(next_oid),
                        Param::Int(next_oid),
                        Param::Int(w),
                        Param::Int(20),
                    ],
                ));
            }
        }
    }

    // 9. no_customer_warehouse
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let d = rng.range(1, DISTRICTS_PER_WAREHOUSE);
        let c = rng.range(1, CUSTOMERS_PER_DISTRICT);
        cases.push(mk_case(
            "no_customer_warehouse",
            SQL_NO_CUSTOMER_WAREHOUSE,
            vec![Param::Int(w), Param::Int(d), Param::Int(c)],
        ));
    }
    if spec.edge_cases {
        for (w, d, c) in [(1, 1, 1), (1, 1, 0), (w_max + 1, 1, 1)] {
            cases.push(mk_case(
                "no_customer_warehouse",
                SQL_NO_CUSTOMER_WAREHOUSE,
                vec![Param::Int(w), Param::Int(d), Param::Int(c)],
            ));
        }
    }

    // 10. no_district (note parameter order: d_id first, d_w_id second, matching go-tpc)
    for _ in 0..n {
        let (w, d, _) = pick_district(rng);
        cases.push(mk_case(
            "no_district",
            SQL_NO_DISTRICT,
            vec![Param::Int(d), Param::Int(w)],
        ));
    }
    if spec.edge_cases {
        for (d, w) in [(1, 1), (DISTRICTS_PER_WAREHOUSE, w_max), (0, 1), (11, 1)] {
            cases.push(mk_case(
                "no_district",
                SQL_NO_DISTRICT,
                vec![Param::Int(d), Param::Int(w)],
            ));
        }
    }

    // 11. no_item_point
    for _ in 0..n {
        let item = rng.range(1, ITEMS);
        cases.push(mk_case(
            "no_item_point",
            SQL_NO_ITEM_POINT,
            vec![Param::Int(item)],
        ));
    }
    if spec.edge_cases {
        for item in [1, ITEMS, 0, -1, ITEMS + 1] {
            cases.push(mk_case(
                "no_item_point",
                SQL_NO_ITEM_POINT,
                vec![Param::Int(item)],
            ));
        }
    }

    // 12. no_item_batch (5..=15 items, cycling arities so repeated SQL hits plan cache)
    for i in 0..n {
        let cnt = 5 + (i % 11);
        let params: Vec<Param> = (0..cnt).map(|_| Param::Int(rng.range(1, ITEMS))).collect();
        cases.push(mk_case("no_item_batch", sql_no_item_batch(cnt), params));
    }
    if spec.edge_cases {
        // Unsorted + duplicate IDs, mix of valid & missing IDs, all-missing IDs.
        for ids in [
            vec![500, 1, 500, 100_000, 42],
            vec![0, -1, 100_001, 1, 100_000, 1],
            vec![0, -1, 100_001, 100_002, 100_003],
        ] {
            let sql = sql_no_item_batch(ids.len());
            cases.push(mk_case(
                "no_item_batch",
                sql,
                ids.into_iter().map(Param::Int).collect(),
            ));
        }
    }

    // 13. no_stock_point
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let item = rng.range(1, ITEMS);
        cases.push(mk_case(
            "no_stock_point",
            SQL_NO_STOCK_POINT,
            vec![Param::Int(w), Param::Int(item)],
        ));
    }
    if spec.edge_cases {
        for (w, item) in [
            (1, 1),
            (w_max, ITEMS),
            (1, 0),
            (1, ITEMS + 1),
            (w_max + 1, 1),
        ] {
            cases.push(mk_case(
                "no_stock_point",
                SQL_NO_STOCK_POINT,
                vec![Param::Int(w), Param::Int(item)],
            ));
        }
        for &(w, item) in &spec.stock_boundaries {
            for i in [item - 1, item] {
                cases.push(mk_case(
                    "no_stock_point",
                    SQL_NO_STOCK_POINT,
                    vec![Param::Int(w), Param::Int(i)],
                ));
            }
        }
    }

    // 14. no_stock_batch (5..=15 tuples)
    for i in 0..n {
        let cnt = 5 + (i % 11);
        let mut params = Vec::with_capacity(cnt * 2);
        for _ in 0..cnt {
            params.push(Param::Int(rng.range(1, w_max)));
            params.push(Param::Int(rng.range(1, ITEMS)));
        }
        cases.push(mk_case("no_stock_batch", sql_no_stock_batch(cnt), params));
    }
    if spec.edge_cases {
        // Unsorted + duplicate tuples, region boundary straddling, missing tuples.
        let mut boundary_batch = vec![(1, 50_000), (1, 1), (1, 50_000), (1, ITEMS), (1, 0)];
        for &(w, item) in spec.stock_boundaries.iter().take(2) {
            boundary_batch.push((w, item - 1));
            boundary_batch.push((w, item));
        }
        for tuples in [
            boundary_batch,
            vec![
                (1, 0),
                (1, -1),
                (1, ITEMS + 1),
                (w_max + 1, 1),
                (1, ITEMS + 2),
            ],
        ] {
            let sql = sql_no_stock_batch(tuples.len());
            let mut params = Vec::with_capacity(tuples.len() * 2);
            for (w, item) in tuples {
                params.push(Param::Int(w));
                params.push(Param::Int(item));
            }
            cases.push(mk_case("no_stock_batch", sql, params));
        }
    }

    // 15. pay_warehouse
    for _ in 0..n {
        let w = rng.range(1, w_max);
        cases.push(mk_case(
            "pay_warehouse",
            SQL_PAY_WAREHOUSE,
            vec![Param::Int(w)],
        ));
    }
    if spec.edge_cases {
        for w in [1, w_max, 0, -1, w_max + 1] {
            cases.push(mk_case(
                "pay_warehouse",
                SQL_PAY_WAREHOUSE,
                vec![Param::Int(w)],
            ));
        }
    }

    // 16. pay_district
    for _ in 0..n {
        let (w, d, _) = pick_district(rng);
        cases.push(mk_case(
            "pay_district",
            SQL_PAY_DISTRICT,
            vec![Param::Int(w), Param::Int(d)],
        ));
    }
    if spec.edge_cases {
        for (w, d) in [(1, 1), (w_max, DISTRICTS_PER_WAREHOUSE), (1, 0), (1, 11)] {
            cases.push(mk_case(
                "pay_district",
                SQL_PAY_DISTRICT,
                vec![Param::Int(w), Param::Int(d)],
            ));
        }
    }

    // 17. pay_customer_by_id
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let d = rng.range(1, DISTRICTS_PER_WAREHOUSE);
        let c = rng.range(1, CUSTOMERS_PER_DISTRICT);
        cases.push(mk_case(
            "pay_customer_by_id",
            SQL_PAY_CUSTOMER_BY_ID,
            vec![Param::Int(w), Param::Int(d), Param::Int(c)],
        ));
    }
    if spec.edge_cases {
        for (w, d, c) in [(1, 1, 1), (1, 1, 0), (1, 1, CUSTOMERS_PER_DISTRICT + 1)] {
            cases.push(mk_case(
                "pay_customer_by_id",
                SQL_PAY_CUSTOMER_BY_ID,
                vec![Param::Int(w), Param::Int(d), Param::Int(c)],
            ));
        }
    }

    // 18. pay_customer_data
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let d = rng.range(1, DISTRICTS_PER_WAREHOUSE);
        let c = rng.range(1, CUSTOMERS_PER_DISTRICT);
        cases.push(mk_case(
            "pay_customer_data",
            SQL_PAY_CUSTOMER_DATA,
            vec![Param::Int(w), Param::Int(d), Param::Int(c)],
        ));
    }
    if spec.edge_cases {
        for (w, d, c) in [(1, 1, 1), (1, 1, 0), (1, 1, CUSTOMERS_PER_DISTRICT + 1)] {
            cases.push(mk_case(
                "pay_customer_data",
                SQL_PAY_CUSTOMER_DATA,
                vec![Param::Int(w), Param::Int(d), Param::Int(c)],
            ));
        }
    }

    // 19. del_min_new_order
    for _ in 0..n {
        let (w, d, _) = pick_district(rng);
        cases.push(mk_case(
            "del_min_new_order",
            SQL_DEL_MIN_NEW_ORDER,
            vec![Param::Int(w), Param::Int(d)],
        ));
    }
    if spec.edge_cases {
        for &(w, d, _, _) in spec.new_order_bounds.iter().take(4) {
            cases.push(mk_case(
                "del_min_new_order",
                SQL_DEL_MIN_NEW_ORDER,
                vec![Param::Int(w), Param::Int(d)],
            ));
        }
        for (w, d) in [(1, 0), (1, 99), (w_max + 1, 1)] {
            cases.push(mk_case(
                "del_min_new_order",
                SQL_DEL_MIN_NEW_ORDER,
                vec![Param::Int(w), Param::Int(d)],
            ));
        }
    }

    // 20. del_order_point
    for _ in 0..n {
        let (w, d, _, oid) = pick_order(rng);
        cases.push(mk_case(
            "del_order_point",
            SQL_DEL_ORDER_POINT,
            vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
        ));
    }
    if spec.edge_cases {
        for &(w, d, min_o, max_o) in spec.new_order_bounds.iter().take(2) {
            for oid in [min_o, max_o] {
                cases.push(mk_case(
                    "del_order_point",
                    SQL_DEL_ORDER_POINT,
                    vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
                ));
            }
        }
        for (w, d, oid) in [(1, 1, 0), (1, 1, 999_999)] {
            cases.push(mk_case(
                "del_order_point",
                SQL_DEL_ORDER_POINT,
                vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
            ));
        }
    }

    // 21. del_orders_batch (10 districts, matching go-tpc Delivery batching)
    let del_orders_sql_10 = sql_del_orders_batch(DISTRICTS_PER_WAREHOUSE as usize);
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let mut params = Vec::with_capacity(DISTRICTS_PER_WAREHOUSE as usize * 3);
        for d in 1..=DISTRICTS_PER_WAREHOUSE {
            let oid = rng.range(1, INITIAL_ORDERS_PER_DISTRICT);
            params.push(Param::Int(w));
            params.push(Param::Int(d));
            params.push(Param::Int(oid));
        }
        cases.push(mk_case("del_orders_batch", &del_orders_sql_10, params));
    }
    if spec.edge_cases {
        // Unsorted + duplicate tuples, new_order min/max mix, and missing orders.
        let mut mix = Vec::new();
        for &(w, d, min_o, max_o) in spec.new_order_bounds.iter().take(3) {
            mix.push((w, d, max_o));
            mix.push((w, d, min_o));
        }
        mix.push((1, 1, 1));
        mix.push((1, 1, 1)); // duplicate
        mix.push((1, 1, 0)); // missing
        mix.push((1, 10, 999_999)); // missing
        let sql = sql_del_orders_batch(mix.len());
        let mut params = Vec::with_capacity(mix.len() * 3);
        for (w, d, oid) in mix {
            params.push(Param::Int(w));
            params.push(Param::Int(d));
            params.push(Param::Int(oid));
        }
        cases.push(mk_case("del_orders_batch", sql, params));
    }

    // 22. del_order_line_sum_point
    for _ in 0..n {
        let (w, d, _, oid) = pick_order(rng);
        cases.push(mk_case(
            "del_order_line_sum_point",
            SQL_DEL_ORDER_LINE_SUM_POINT,
            vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
        ));
    }
    if spec.edge_cases {
        for &(w, d, oid) in &spec.order_line_boundaries {
            cases.push(mk_case(
                "del_order_line_sum_point",
                SQL_DEL_ORDER_LINE_SUM_POINT,
                vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
            ));
        }
        // Empty SUM -> NULL row.
        for (w, d, oid) in [(1, 1, 0), (1, 1, 999_999)] {
            cases.push(mk_case(
                "del_order_line_sum_point",
                SQL_DEL_ORDER_LINE_SUM_POINT,
                vec![Param::Int(w), Param::Int(d), Param::Int(oid)],
            ));
        }
    }

    // 23. del_order_line_sum_batch (10 districts, GROUP BY ol_d_id)
    let del_ol_sum_sql_10 = sql_del_order_line_sum_batch(DISTRICTS_PER_WAREHOUSE as usize);
    for _ in 0..n {
        let w = rng.range(1, w_max);
        let mut params = Vec::with_capacity(DISTRICTS_PER_WAREHOUSE as usize * 3);
        for d in 1..=DISTRICTS_PER_WAREHOUSE {
            let oid = rng.range(1, INITIAL_ORDERS_PER_DISTRICT);
            params.push(Param::Int(w));
            params.push(Param::Int(d));
            params.push(Param::Int(oid));
        }
        cases.push(mk_case(
            "del_order_line_sum_batch",
            &del_ol_sum_sql_10,
            params,
        ));
    }
    if spec.edge_cases {
        // Unsorted + duplicate tuples + missing orders + region boundary order.
        let mut tuples = vec![
            (1, 10, 2500),
            (1, 1, 2101),
            (1, 1, 2101), // duplicate
            (1, 5, 0),    // missing
            (1, 9, 999_999),
        ];
        if let Some(&b) = spec.order_line_boundaries.first() {
            tuples.push(b);
        }
        let sql = sql_del_order_line_sum_batch(tuples.len());
        let mut params = Vec::with_capacity(tuples.len() * 3);
        for (w, d, oid) in tuples {
            params.push(Param::Int(w));
            params.push(Param::Int(d));
            params.push(Param::Int(oid));
        }
        cases.push(mk_case("del_order_line_sum_batch", sql, params));
    }

    cases
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql;
    use std::collections::{BTreeMap, BTreeSet};

    fn sample() -> TpccSpec {
        TpccSpec {
            warehouses: 2,
            per_template: 6,
            edge_cases: true,
            c_lasts: vec!["BARBARBAR".into(), "OUGHTABLEPRI".into()],
            districts: vec![(1, 1, 3001), (1, 2, 3001), (2, 10, 3001)],
            orders_null_carrier: vec![(1, 1, 42, 2500), (1, 2, 77, 2900)],
            orders_with_carrier: vec![(1, 1, 11, 500), (2, 10, 88, 1200)],
            new_order_bounds: vec![(1, 1, 2101, 3000), (1, 2, 2101, 3000)],
            customer_boundaries: vec![(1, 3, 1500)],
            stock_boundaries: vec![(1, 25001), (1, 50001)],
            order_line_boundaries: vec![(1, 1, 2990)],
        }
    }

    #[test]
    fn tpcc_deterministic_and_covers_all_templates() {
        let a = tpcc_cases(&sample(), &mut Rng::new(7));
        let b = tpcc_cases(&sample(), &mut Rng::new(7));
        let c = tpcc_cases(&sample(), &mut Rng::new(8));
        let key = |v: &[Case]| v.iter().map(Case::text_sql).collect::<Vec<_>>();
        assert_eq!(key(&a), key(&b));
        assert_ne!(key(&a), key(&c));

        // Every template appears and every case is a prepared Read with exact placeholder match.
        let seen: BTreeSet<&str> = a.iter().map(|c| c.template.as_str()).collect();
        let want: BTreeSet<&str> = TPCC_TEMPLATE_NAMES.iter().copied().collect();
        assert_eq!(seen, want);
        for case in &a {
            assert!(case.prepared && case.kind == Kind::Read && !case.setup);
            assert!(!case.sorted);
            assert_eq!(
                sql::placeholders(&case.sql),
                case.params.len(),
                "placeholder count mismatch for {}: {}",
                case.template,
                case.sql
            );
            assert!(
                !case.sql.to_ascii_uppercase().contains("FOR UPDATE"),
                "FOR UPDATE must be stripped: {}",
                case.sql
            );
        }
    }

    #[test]
    fn every_template_has_a_transaction_type() {
        let mut per_type: BTreeMap<&str, usize> = BTreeMap::new();
        for t in TPCC_TEMPLATE_NAMES {
            *per_type.entry(transaction_type(t)).or_default() += 1;
        }
        let want: BTreeMap<&str, usize> = [
            ("delivery", 5),
            ("new_order", 6),
            ("order_status", 5),
            ("payment", 4),
            ("stock_level", 3),
        ]
        .into_iter()
        .collect();
        assert_eq!(per_type, want);
        assert_eq!(transaction_type("negative-control"), "other");
    }

    #[test]
    fn tpcc_edge_cases_cover_boundaries_and_missing_rows() {
        let cases = tpcc_cases(&sample(), &mut Rng::new(1));
        let sqls: Vec<String> = cases.iter().map(Case::text_sql).collect();
        // Missing c_last edge case
        assert!(sqls.iter().any(|s| s.contains("c_last = 'ZZZZZ_MISSING'")));
        // Stock-Level ol_o_id < 20 boundary
        assert!(
            sqls.iter()
                .any(|s| s.contains("ol_o_id < 15 AND ol_o_id >= 15 - 20"))
        );
        // Region boundaries on customer, stock, and order_line
        assert!(
            sqls.iter()
                .any(|s| s.contains("c_w_id = 1 AND c_d_id = 3 AND c_id = 1500"))
        );
        assert!(
            sqls.iter()
                .any(|s| s.contains("s_w_id = 1 AND s_i_id = 25001"))
        );
        assert!(
            sqls.iter()
                .any(|s| s.contains("ol_w_id = 1 AND ol_d_id = 1 AND ol_o_id = 2990"))
        );
        // Duplicate / unsorted IN list
        assert!(
            sqls.iter()
                .any(|s| s.contains("i_id IN (500, 1, 500, 100000, 42)"))
        );
    }

    #[test]
    fn tpcc_no_edge_cases_respects_per_template() {
        let mut s = sample();
        s.edge_cases = false;
        s.per_template = 4;
        let cases = tpcc_cases(&s, &mut Rng::new(1));
        assert_eq!(cases.len(), TPCC_TEMPLATE_NAMES.len() * 4);
    }

    #[test]
    fn decodes_json_and_memcomparable_boundaries() {
        // JSON handle from TIDB_DECODE_KEY(START_KEY) after SPLIT TABLE ... BY
        let j = r#"{"handle":{"ol_d_id":"1","ol_number":"5","ol_o_id":"2990","ol_w_id":"1"},"table_id":126}"#;
        assert_eq!(
            parse_boundary_3(j, "", ("ol_w_id", "ol_d_id", "ol_o_id")),
            Some((1, 1, 2990))
        );
        // Raw memcomparable hex from SPLIT TABLE stock BETWEEN (1, 1) AND (1, 100001) REGIONS 4
        // (s_w_id = 1, s_i_id = 0x61a9 = 25001)
        let raw_stock = "7480000000000000FF805F720380000000FF0000000103800000FF00000061A93FFFFFFFFFFF000000000000F9";
        assert_eq!(
            parse_boundary_2(raw_stock, raw_stock, ("s_w_id", "s_i_id")),
            Some((1, 25001))
        );
        // Table prefix without row handle returns None
        let tbl_only = "7480000000000000FF8000000000000000F8";
        assert_eq!(
            parse_boundary_2(r#"{"table_id":128}"#, tbl_only, ("s_w_id", "s_i_id")),
            None
        );
    }
}
