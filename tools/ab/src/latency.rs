//! Statement latency of the tpcc scenario (#722): each statement's round trip on A and on B,
//! per TPC-C transaction type, in sysbench 1.0's latency histogram, so that the weekly report
//! shows tpcc latency the way it shows sysbench latency.
//!
//! The histogram is sysbench's (`sb_histogram.c`, as `sysbench --histogram` prints it): 1024
//! slots on a logarithmic scale from 0.001 ms to 100000 ms, a value going to the nearest slot.
//! A percentile is the value of the first slot whose cumulative count reaches `q` of all
//! counts, the rule `tools/weekly/run.sh` applies to sysbench's printed histogram for the
//! sysbench p50 / p99, so both suites' numbers mean the same thing.
//!
//! Timing is a side record: it never touches a verdict or a count.
//!
//! A prepared execution whose round trip includes a PREPARE (the text's first use on the
//! connection, after a reconnect, or a fresh / stale re-prepare) is not timed either: it is
//! not an EXECUTE's latency, and with few timed statements per type it would move p99.

use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{Value as Json, json};

use crate::exec::Outcome;

/// sysbench 1.0's latency histogram: slots, lowest and highest value (ms).
const SLOTS: usize = 1024;
const MIN_MS: f64 = 0.001;
const MAX_MS: f64 = 100_000.0;
/// The percentiles recorded per transaction type and side.
pub const PERCENTILES: [(&str, f64); 3] = [("p50_ms", 0.50), ("p95_ms", 0.95), ("p99_ms", 0.99)];

/// One latency distribution in sysbench's histogram.
#[derive(Debug, Clone)]
pub struct Histogram {
    counts: Vec<u64>,
    total: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            counts: vec![0; SLOTS],
            total: 0,
        }
    }
}

fn deduct() -> f64 {
    MIN_MS.ln()
}

fn mult() -> f64 {
    (SLOTS - 1) as f64 / (MAX_MS.ln() - MIN_MS.ln())
}

/// The slot of a value: `floor((ln v - ln min) * mult + 0.5)`, clamped to the slots.
fn slot(ms: f64) -> usize {
    if ms.is_nan() || ms <= MIN_MS {
        return 0;
    }
    let s = ((ms.ln() - deduct()) * mult() + 0.5).floor();
    if s >= (SLOTS - 1) as f64 {
        SLOTS - 1
    } else {
        s as usize
    }
}

/// The value a slot stands for: `exp(slot / mult + ln min)`.
fn slot_value(i: usize) -> f64 {
    (i as f64 / mult() + deduct()).exp()
}

impl Histogram {
    pub fn record(&mut self, ms: f64) {
        self.counts[slot(ms)] += 1;
        self.total += 1;
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    /// The value of the first slot whose cumulative count reaches `q` of all counts.
    pub fn percentile(&self, q: f64) -> Option<f64> {
        let mut acc = 0u64;
        for (i, n) in self.counts.iter().enumerate() {
            acc += n;
            if self.total > 0 && acc as f64 >= q * self.total as f64 {
                return Some(slot_value(i));
            }
        }
        None
    }

    /// The non-empty slots, as (value ms, count), lowest first.
    pub fn buckets(&self) -> impl Iterator<Item = (f64, u64)> + '_ {
        self.counts
            .iter()
            .enumerate()
            .filter(|(_, n)| **n > 0)
            .map(|(i, n)| (slot_value(i), *n))
    }
}

/// Values in ms as `run.sh` writes sysbench's: three decimals, as text.
fn ms3(v: f64) -> String {
    format!("{v:.3}")
}

/// The latency of one run: a histogram per (group, side), and the statements left out.
#[derive(Debug)]
pub struct Latency {
    /// The group of a template (the TPC-C transaction type).
    group_of: fn(&str) -> &'static str,
    by: BTreeMap<(&'static str, &'static str), Histogram>,
    /// Statements not timed because A or B answered an error: their round trip is not the
    /// statement's latency, and timing only the pairs both sides answered keeps A's and B's
    /// histograms over the same statements.
    pub not_timed: u64,
    /// Prepared executions not timed because A or B sent a PREPARE in the same round trip
    /// (both sides answered). A statement that mysql_async evicted from its own statement
    /// cache and prepares again is not seen, so its execution is still timed.
    pub not_timed_prepare: u64,
}

fn answered(o: &Outcome) -> bool {
    matches!(o, Outcome::Rows { .. } | Outcome::Ok { .. })
}

impl Latency {
    pub fn new(group_of: fn(&str) -> &'static str) -> Self {
        Latency {
            group_of,
            by: BTreeMap::new(),
            not_timed: 0,
            not_timed_prepare: 0,
        }
    }

    /// One statement's round trip on both sides (`template`'s group), when both answered and
    /// neither round trip included a PREPARE (`prepare_sent`, on A or B).
    pub fn record(
        &mut self,
        template: &str,
        a: (&Outcome, Duration),
        b: (&Outcome, Duration),
        prepare_sent: bool,
    ) {
        if !answered(a.0) || !answered(b.0) {
            self.not_timed += 1;
            return;
        }
        if prepare_sent {
            self.not_timed_prepare += 1;
            return;
        }
        let g = (self.group_of)(template);
        for (side, d) in [("A", a.1), ("B", b.1)] {
            self.by
                .entry((g, side))
                .or_default()
                .record(d.as_secs_f64() * 1000.0);
        }
    }

    #[cfg(test)]
    pub fn histogram(&self, group: &str, side: &str) -> Option<&Histogram> {
        self.by
            .iter()
            .find(|((g, s), _)| *g == group && *s == side)
            .map(|(_, h)| h)
    }

    /// latency.json: per group and side the count, p50 / p95 / p99 and the non-empty slots.
    pub fn to_json(&self) -> Json {
        let mut groups = serde_json::Map::new();
        for ((g, side), h) in &self.by {
            let mut s = serde_json::Map::new();
            s.insert("count".into(), json!(h.total()));
            for (name, q) in PERCENTILES {
                if let Some(v) = h.percentile(q) {
                    s.insert(name.into(), json!(ms3(v)));
                }
            }
            s.insert(
                "buckets".into(),
                json!(
                    h.buckets()
                        .map(|(v, n)| json!([ms3(v), n]))
                        .collect::<Vec<_>>()
                ),
            );
            groups
                .entry(g.to_string())
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .expect("an object")
                .insert(side.to_string(), Json::Object(s));
        }
        json!({
            "unit": "ms",
            "histogram": "sysbench 1.0: 1024 logarithmic slots, 0.001 to 100000 ms",
            "timed": "each statement's round trip (text and prepared), when both sides answered and \
                      neither sent a PREPARE in it (a statement mysql_async evicts from its own \
                      cache and prepares again is not seen, and is still timed)",
            "not_timed": self.not_timed,
            "not_timed_prepare": self.not_timed_prepare,
            "groups": groups,
        })
    }

    /// The latency table on stdout.
    pub fn print(&self) {
        println!();
        println!(
            "{:<14} {:<4} {:>7} {:>10} {:>10} {:>10}   (statement latency, ms)",
            "transaction", "side", "count", "p50", "p95", "p99"
        );
        for ((g, side), h) in &self.by {
            let p = |q| h.percentile(q).map_or("-".to_string(), ms3);
            println!(
                "{:<14} {:<4} {:>7} {:>10} {:>10} {:>10}",
                g,
                side,
                h.total(),
                p(0.50),
                p(0.95),
                p(0.99)
            );
        }
        if self.not_timed > 0 {
            println!(
                "not timed: {} statement(s) where A or B answered an error",
                self.not_timed
            );
        }
        if self.not_timed_prepare > 0 {
            println!(
                "not timed: {} prepared execution(s) that included the PREPARE on A or B",
                self.not_timed_prepare
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots_follow_sysbench() {
        // The ends of the range, and values outside it, clamp to the first / last slot.
        assert_eq!(slot(MIN_MS), 0);
        assert_eq!(slot(0.0), 0);
        assert_eq!(slot(-1.0), 0);
        assert_eq!(slot(MAX_MS), SLOTS - 1);
        assert_eq!(slot(1e9), SLOTS - 1);
        assert!((slot_value(0) - MIN_MS).abs() < 1e-12);
        assert!((slot_value(SLOTS - 1) - MAX_MS).abs() / MAX_MS < 1e-9);
        // A slot's own value goes back to that slot; neighbours are about 1.8% apart.
        for i in [1, 100, 300, 511, 700, 1022] {
            assert_eq!(slot(slot_value(i)), i);
        }
        let step = slot_value(301) / slot_value(300);
        assert!((1.018..1.019).contains(&step), "{step}");
    }

    #[test]
    fn percentile_is_first_slot_reaching_q() {
        let mut h = Histogram::default();
        assert_eq!(h.percentile(0.5), None);
        for _ in 0..98 {
            h.record(1.0);
        }
        h.record(10.0);
        h.record(100.0);
        let v = |q| h.percentile(q).unwrap();
        // 1.0 ms falls in a slot whose value is within half a step of it.
        assert!((v(0.50) - 1.0).abs() < 0.01, "{}", v(0.50));
        assert_eq!(v(0.98), v(0.50));
        assert!((v(0.99) - 10.0).abs() < 0.1, "{}", v(0.99));
        assert!((v(1.0) - 100.0).abs() < 1.0, "{}", v(1.0));
        assert_eq!(h.total(), 100);
        assert_eq!(h.buckets().map(|(_, n)| n).sum::<u64>(), 100);
    }

    fn rows() -> Outcome {
        Outcome::Rows {
            columns: Vec::new(),
            rows: Vec::new(),
            warnings: 0,
        }
    }

    fn err() -> Outcome {
        Outcome::Error {
            code: 1235,
            state: "42000".into(),
            message: "not supported".into(),
        }
    }

    #[test]
    fn times_only_pairs_both_sides_answered() {
        let mut l = Latency::new(|t| {
            if t.starts_with("os_") {
                "order_status"
            } else {
                "other"
            }
        });
        let ms = Duration::from_millis;
        l.record("os_x", (&rows(), ms(2)), (&rows(), ms(4)), false);
        l.record("os_x", (&rows(), ms(2)), (&err(), ms(1)), false);
        l.record("sl_y", (&err(), ms(2)), (&rows(), ms(1)), true);
        assert_eq!(l.not_timed, 2);
        // An error with a PREPARE is counted as an error, as before.
        assert_eq!(l.not_timed_prepare, 0);
        assert_eq!(l.histogram("order_status", "A").unwrap().total(), 1);
        assert_eq!(l.histogram("order_status", "B").unwrap().total(), 1);
        assert!(l.histogram("other", "A").is_none());
        let j = l.to_json();
        assert_eq!(j["not_timed"], 2);
        let b = &j["groups"]["order_status"]["B"];
        assert_eq!(b["count"], 1);
        let p50: f64 = b["p50_ms"].as_str().unwrap().parse().unwrap();
        assert!((p50 - 4.0).abs() < 0.05, "{p50}");
        assert_eq!(b["buckets"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn executions_that_sent_a_prepare_are_not_timed() {
        let mut l = Latency::new(|_| "order_status");
        let ms = Duration::from_millis;
        l.record("os_x", (&rows(), ms(50)), (&rows(), ms(60)), true);
        l.record("os_x", (&rows(), ms(2)), (&rows(), ms(3)), false);
        assert_eq!((l.not_timed, l.not_timed_prepare), (0, 1));
        for side in ["A", "B"] {
            assert_eq!(l.histogram("order_status", side).unwrap().total(), 1);
        }
        let j = l.to_json();
        assert_eq!(j["not_timed"], 0);
        assert_eq!(j["not_timed_prepare"], 1);
        let p99: f64 = j["groups"]["order_status"]["A"]["p99_ms"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!((p99 - 2.0).abs() < 0.05, "{p99}");
    }
}
