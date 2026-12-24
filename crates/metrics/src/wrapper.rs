//! go-file: pkg/metrics/wrapper.go
//!
//! Wrapper constructors attaching global `const_labels` (Go `pkg/metrics/wrapper.go`) plus a
//! lock-free no-quantile `SummaryVec` collector matching Go's `prometheus.NewSummaryVec` when
//! `Objectives` is empty (emitting `_sum` and `_count` only, e.g. `ExecPhaseDuration`).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};

use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, Metric, MetricFamily, MetricType, Summary};
use prometheus::{
    Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    Opts,
};

static CONST_LABELS: LazyLock<RwLock<HashMap<String, String>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Sets constant labels attached to subsequently created metrics (`pkg/metrics/wrapper.go:27`).
// go: SetConstLabels L1
pub fn set_const_labels(kv: &[&str]) {
    assert!(
        kv.len().is_multiple_of(2),
        "got the odd number of inputs for const labels: {}",
        kv.len()
    );
    let mut labels = HashMap::with_capacity(kv.len() / 2);
    let (pairs, _) = kv.as_chunks::<2>();
    for pair in pairs {
        labels.insert(pair[0].to_ascii_lowercase(), pair[1].to_owned());
    }
    *CONST_LABELS.write().expect("const_labels lock poisoned") = labels;
}

/// Snapshot of global constant labels (internal helper).
// glue: read global constLabels snapshot
fn current_const_labels() -> HashMap<String, String> {
    CONST_LABELS
        .read()
        .expect("const_labels lock poisoned")
        .clone()
}

/// Wraps `IntCounter::with_opts`, applying global `const_labels`.
// go: NewCounter L1
pub fn new_counter(mut opts: Opts) -> IntCounter {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.const_labels.extend(cl);
    }
    IntCounter::with_opts(opts).expect("valid counter opts")
}

/// Wraps `IntCounterVec::new`, applying global `const_labels`.
// go: NewCounterVec L1
pub fn new_counter_vec(mut opts: Opts, label_names: &[&str]) -> IntCounterVec {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.const_labels.extend(cl);
    }
    IntCounterVec::new(opts, label_names).expect("valid counter vec opts")
}

/// Wraps `Gauge::with_opts`, applying global `const_labels`.
// go: NewGauge L1
pub fn new_gauge(mut opts: Opts) -> Gauge {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.const_labels.extend(cl);
    }
    Gauge::with_opts(opts).expect("valid gauge opts")
}

/// Wraps `IntGauge::with_opts`, applying global `const_labels`.
// glue: integer gauge wrapper matching NewGauge const-label injection
pub fn new_int_gauge(mut opts: Opts) -> IntGauge {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.const_labels.extend(cl);
    }
    IntGauge::with_opts(opts).expect("valid int gauge opts")
}

/// Wraps `GaugeVec::new`, applying global `const_labels`.
// go: NewGaugeVec L1
pub fn new_gauge_vec(mut opts: Opts, label_names: &[&str]) -> GaugeVec {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.const_labels.extend(cl);
    }
    GaugeVec::new(opts, label_names).expect("valid gauge vec opts")
}

/// Wraps `Histogram::with_opts`, applying global `const_labels`.
// go: NewHistogram L1
pub fn new_histogram(mut opts: HistogramOpts) -> Histogram {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.common_opts.const_labels.extend(cl);
    }
    Histogram::with_opts(opts).expect("valid histogram opts")
}

/// Wraps `HistogramVec::new`, applying global `const_labels`.
// go: NewHistogramVec L1
pub fn new_histogram_vec(mut opts: HistogramOpts, label_names: &[&str]) -> HistogramVec {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.common_opts.const_labels.extend(cl);
    }
    HistogramVec::new(opts, label_names).expect("valid histogram vec opts")
}

/// Lock-free child observer of a [`SummaryVec`] (`_sum` and `_count`, no quantiles).
#[derive(Clone, Debug)]
pub struct SummaryObserver {
    inner: Arc<SummaryChild>,
}

#[derive(Debug, Default)]
struct SummaryChild {
    count: AtomicU64,
    sum_bits: AtomicU64,
}

impl SummaryObserver {
    /// Records one observation (`prometheus.Observer.Observe`).
    // glue: lock-free SummaryChild observation
    pub fn observe(&self, v: f64) {
        self.inner.count.fetch_add(1, Ordering::Relaxed);
        let mut cur = self.inner.sum_bits.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(cur) + v).to_bits();
            match self.inner.sum_bits.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Returns the recorded sample count (tests / introspection).
    // glue: SummaryObserver sample count accessor
    pub fn get_sample_count(&self) -> u64 {
        self.inner.count.load(Ordering::Relaxed)
    }

    /// Returns the recorded sample sum (tests / introspection).
    // glue: SummaryObserver sample sum accessor
    pub fn get_sample_sum(&self) -> f64 {
        f64::from_bits(self.inner.sum_bits.load(Ordering::Relaxed))
    }
}

struct SummaryVecInner {
    desc: Desc,
    fq_name: String,
    help: String,
    label_names: Vec<String>,
    const_labels: Vec<(String, String)>,
    children: RwLock<BTreeMap<Vec<String>, Arc<SummaryChild>>>,
}

/// A labelled `MetricType::SUMMARY` collector with empty `Objectives` (emits `_sum` and `_count`,
/// matching Go's `prometheus.NewSummaryVec(prometheus.SummaryOpts{...}, labelNames)`).
#[derive(Clone)]
pub struct SummaryVec {
    inner: Arc<SummaryVecInner>,
}

impl SummaryVec {
    /// Returns (creating if absent) the child observer for `values`.
    // glue: SummaryVec.WithLabelValues
    pub fn with_label_values(&self, values: &[&str]) -> SummaryObserver {
        assert_eq!(
            values.len(),
            self.inner.label_names.len(),
            "SummaryVec {} expects {} labels, got {}",
            self.inner.fq_name,
            self.inner.label_names.len(),
            values.len()
        );
        let key: Vec<String> = values.iter().map(|s| (*s).to_owned()).collect();
        if let Some(child) = self
            .inner
            .children
            .read()
            .expect("summary vec lock poisoned")
            .get(&key)
        {
            return SummaryObserver {
                inner: Arc::clone(child),
            };
        }
        let mut map = self
            .inner
            .children
            .write()
            .expect("summary vec lock poisoned");
        let child = map
            .entry(key)
            .or_insert_with(|| Arc::new(SummaryChild::default()));
        SummaryObserver {
            inner: Arc::clone(child),
        }
    }
}

impl Collector for SummaryVec {
    // glue: prometheus Collector::desc for SummaryVec
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.inner.desc]
    }

    // glue: prometheus Collector::collect for SummaryVec
    fn collect(&self) -> Vec<MetricFamily> {
        let map = self
            .inner
            .children
            .read()
            .expect("summary vec lock poisoned");
        if map.is_empty() {
            return Vec::new();
        }
        let mut mf = MetricFamily::default();
        mf.set_name(self.inner.fq_name.clone());
        mf.set_help(self.inner.help.clone());
        mf.set_field_type(MetricType::SUMMARY);
        let mut metrics = Vec::with_capacity(map.len());
        for (vals, child) in map.iter() {
            let mut pairs: Vec<(String, String)> =
                Vec::with_capacity(self.inner.label_names.len() + self.inner.const_labels.len());
            for (k, v) in self.inner.label_names.iter().zip(vals.iter()) {
                pairs.push((k.clone(), v.clone()));
            }
            for (k, v) in &self.inner.const_labels {
                pairs.push((k.clone(), v.clone()));
            }
            pairs.sort_by(|a, b| a.0.cmp(&b.0));

            let mut m = Metric::default();
            let mut label_pairs = Vec::with_capacity(pairs.len());
            for (k, v) in pairs {
                let mut lp = LabelPair::default();
                lp.set_name(k);
                lp.set_value(v);
                label_pairs.push(lp);
            }
            m.set_label(label_pairs);
            let mut s = Summary::default();
            s.set_sample_count(child.count.load(Ordering::Relaxed));
            s.set_sample_sum(f64::from_bits(child.sum_bits.load(Ordering::Relaxed)));
            m.set_summary(s);
            metrics.push(m);
        }
        mf.set_metric(metrics);
        vec![mf]
    }
}

/// Wraps `SummaryVec` creation, applying global `const_labels`.
// go: NewSummaryVec L2 (no-quantile SummaryVec collector; prometheus 0.13 crate omits SummaryVec)
pub fn new_summary_vec(mut opts: Opts, label_names: &[&str]) -> SummaryVec {
    let cl = current_const_labels();
    if !cl.is_empty() {
        opts.const_labels.extend(cl);
    }
    let fq_name = opts.fq_name();
    let variable_labels: Vec<String> = label_names.iter().map(|s| (*s).to_owned()).collect();
    let desc = Desc::new(
        fq_name.clone(),
        opts.help.clone(),
        variable_labels.clone(),
        opts.const_labels.clone(),
    )
    .expect("valid summary vec desc");
    let mut const_labels: Vec<(String, String)> = opts.const_labels.into_iter().collect();
    const_labels.sort_by(|a, b| a.0.cmp(&b.0));
    SummaryVec {
        inner: Arc::new(SummaryVecInner {
            desc,
            fq_name,
            help: opts.help,
            label_names: variable_labels,
            const_labels,
            children: RwLock::new(BTreeMap::new()),
        }),
    }
}
