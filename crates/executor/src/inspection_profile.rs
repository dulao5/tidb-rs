//! go-file: pkg/executor/inspection_profile.go
//!
//! Metrics-based DOT profile builder backing HTTP `GET /metrics/profile` (block `D03.2` S4b,
//! transferred from `D12.15`, `specs/D03.2-http-status/spec.md` §5.4).
//!
//! Preserves Go v8.5.8's three non-fatal quirks verbatim (`go-bug-kept`, Decision D4):
//! 1. `n.unit` divisor is applied twice on `total_time` and `duration` quantile rows (once in
//!    `query_rows_by_label` and once in each callback), while `total_count` divides once.
//! 2. `format_value_by_tp` formats microsecond-range durations with `"%.2f ms"`.
//! 3. When `cnt == 0` for a quantile query, `total_value / 0.0` yields `NaN` and is converted
//!    through `f64_to_i64` (architecture-matched to Go `int64(f)` per `M-F2I`).

#![allow(clippy::needless_range_loop)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;

use tidb_base::Error;
use tidb_base::gostd::conv::f64_to_i64;
use tidb_base::gostd::time::{self as gotime, SECOND, duration_string};
use tidb_infoschema::metrics_schema::get_metric_table_def;
use tidb_sessionctx::expropt::{RestrictedSqlOptions, SQLExecutorRef};
use tidb_types::datum::Datum;

// glue: format gotime::Time matching Go time.DateTime ("2006-01-02 15:04:05")
fn format_go_datetime(t: &gotime::Time) -> String {
    let (year, month, day) = t.date();
    let (hour, min, sec) = t.clock();
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{min:02}:{sec:02}")
}

// glue: Go chunk.Row.GetFloat64 on RestrictedSqlResult Datum
fn datum_as_float64(d: &Datum) -> f64 {
    if d.is_null() { 0.0 } else { d.get_float64() }
}

// glue: Go chunk.Row.GetString on RestrictedSqlResult Datum
fn datum_as_string(d: &Datum) -> String {
    if d.is_null() {
        String::new()
    } else {
        String::from_utf8_lossy(d.get_bytes()).into_owned()
    }
}

/// Go `metricValueType` (`pkg/executor/inspection_profile.go:70-76`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MetricValueType {
    Sum = 1,
    Avg = 2,
    Cnt = 3,
}

impl MetricValueType {
    // go: metricValueType.String L1
    fn string(self) -> &'static str {
        match self {
            MetricValueType::Avg => "avg",
            MetricValueType::Cnt => "count",
            MetricValueType::Sum => "sum",
        }
    }
}

/// Go `metricValue` (`pkg/executor/inspection_profile.go:61-68`).
#[derive(Clone, Debug, Default)]
struct MetricValue {
    sum: f64,
    count: i64,
    avg_p99: f64,
    avg_p90: f64,
    avg_p80: f64,
    comment: String,
}

impl MetricValue {
    // go: metricValue.getValue L1
    fn get_value(&self, tp: MetricValueType) -> f64 {
        let time_value = match tp {
            MetricValueType::Cnt => return self.count as f64,
            MetricValueType::Sum => self.sum,
            MetricValueType::Avg => {
                if self.count == 0 {
                    return 0.0;
                }
                self.sum / (self.count as f64)
            }
        };
        if time_value.is_nan() {
            return 0.0;
        }
        time_value
    }

    // go: metricValue.getComment L1 [M-F2I]
    fn get_comment(&self) -> String {
        if self.count == 0 {
            return String::new();
        }
        let sec_f64 = SECOND as f64;
        let mut buf = String::with_capacity(64);
        buf.push_str(&self.comment);
        buf.push_str("\n\n");
        buf.push_str("total_time: ");
        buf.push_str(&duration_string(f64_to_i64(self.sum * sec_f64)));
        buf.push('\n');
        buf.push_str("total_count: ");
        let _ = write!(buf, "{}", self.count);
        buf.push('\n');
        buf.push_str("avg_time: ");
        buf.push_str(&duration_string(f64_to_i64(
            self.sum / (self.count as f64) * sec_f64,
        )));
        buf.push('\n');
        buf.push_str("avgP99: ");
        buf.push_str(&duration_string(f64_to_i64(self.avg_p99 * sec_f64)));
        buf.push('\n');
        buf.push_str("avgP90: ");
        buf.push_str(&duration_string(f64_to_i64(self.avg_p90 * sec_f64)));
        buf.push('\n');
        buf.push_str("avgP80: ");
        buf.push_str(&duration_string(f64_to_i64(self.avg_p80 * sec_f64)));
        buf
    }
}

/// Go `metricNode` (`pkg/executor/inspection_profile.go:47-59`), stored in a `ProfileBuilder`
/// arena so shared DAG nodes (such as `tidb_kv_request` under both `tidb_cop` and `tidb_txn_cmd`)
/// share initialization state cleanly across `.await` points without `Rc`/`RefCell`.
#[derive(Clone, Debug, Default)]
struct MetricNode {
    table: &'static str,
    name: &'static str,
    label: &'static [&'static str],
    condition: &'static str,
    label_value: BTreeMap<String, MetricValue>,
    value: MetricValue,
    unit: i64,
    children: Vec<usize>,
    is_part_of_parent: bool,
    initialized: bool,
}

impl MetricNode {
    // go: metricNode.getName L1
    fn get_name(&self, label: &str) -> String {
        let base = if !self.name.is_empty() {
            self.name
        } else {
            self.table
        };
        if !label.is_empty() {
            format!("{base}.{label}")
        } else {
            base.to_owned()
        }
    }

    // go: metricNode.getValue L2 (async arena lookup matching Go lazy pointer initialization)
    async fn get_value(
        nodes: &mut [MetricNode],
        idx: usize,
        exec: &SQLExecutorRef,
        start: &gotime::Time,
        end: &gotime::Time,
    ) -> Result<MetricValue, Error> {
        if !nodes[idx].initialized {
            nodes[idx].initialized = true;
            nodes[idx].initialize_metric_value(exec, start, end).await?;
        }
        Ok(nodes[idx].value.clone())
    }

    // go: metricNode.getLabelValue L1
    fn get_label_value(&mut self, label: &str) -> &mut MetricValue {
        self.label_value.entry(label.to_owned()).or_default()
    }

    // go: metricNode.queryRowsByLabel L2 (executes restricted SQL via async SQLExecutorRef)
    async fn query_rows_by_label<F>(
        &mut self,
        exec: &SQLExecutorRef,
        query: &str,
        mut handle_row_fn: F,
    ) -> Result<(), Error>
    where
        F: FnMut(&mut Self, &str, f64),
    {
        let opts = RestrictedSqlOptions {
            internal_request_source: Some(tidb_kv::option::InternalTxnOthers),
            ..RestrictedSqlOptions::default()
        };
        let res = exec.exec_restricted_sql_async(query, &[], opts).await?;
        if res.rows.is_empty() || res.rows[0].is_empty() {
            return Ok(());
        }

        for row in &res.rows {
            let mut v = datum_as_float64(&row[0]);
            if self.unit != 0 {
                v /= self.unit as f64;
            }
            let mut label = String::new();
            for i in 1..row.len() {
                if i > 1 {
                    label.push(',');
                }
                label.push_str(&datum_as_string(&row[i]));
            }
            if label.is_empty() && !self.label.is_empty() {
                continue;
            }
            handle_row_fn(self, &label, v);
        }
        Ok(())
    }

    // go: metricNode.initializeMetricValue L1 [M-F2I]
    async fn initialize_metric_value(
        &mut self,
        exec: &SQLExecutorRef,
        start: &gotime::Time,
        end: &gotime::Time,
    ) -> Result<(), Error> {
        self.label_value.clear();
        self.value = MetricValue::default();
        let mut query_condition = format!(
            "where time >= '{}' and time <= '{}' and value is not null and value>0",
            format_go_datetime(start),
            format_go_datetime(end),
        );
        if !self.condition.is_empty() {
            query_condition.push_str(" and ");
            query_condition.push_str(self.condition);
        }

        // 1. Get total count value.
        let query = if self.label.is_empty() {
            format!(
                "select sum(value), '' from `metrics_schema`.`{}_total_count` {query_condition}",
                self.table
            )
        } else {
            let labels = self.label.join("`,`");
            format!(
                "select sum(value), `{labels}` from `metrics_schema`.`{}_total_count` {query_condition} group by `{labels}` having sum(value) > 0",
                self.table
            )
        };

        let mut total_count = 0.0f64;
        self.query_rows_by_label(exec, &query, |node, label, v| {
            total_count += v;
            node.get_label_value(label).count = f64_to_i64(v);
        })
        .await?;
        // Return early if the metric doesn't have value.
        if f64_to_i64(total_count) == 0 {
            return Ok(());
        }
        self.value.count = f64_to_i64(total_count);

        // 2. Get total sum time.
        let query = if self.label.is_empty() {
            format!(
                "select sum(value), '' from `metrics_schema`.`{}_total_time` {query_condition}",
                self.table
            )
        } else {
            let labels = self.label.join("`,`");
            format!(
                "select sum(value), `{labels}` from `metrics_schema`.`{}_total_time` {query_condition} group by `{labels}` having sum(value) > 0",
                self.table
            )
        };
        let mut total_sum = 0.0f64;
        self.query_rows_by_label(exec, &query, |node, label, mut v| {
            // go-bug-kept (D4): Go divides by n.unit a second time here (after queryRowsByLabel).
            if node.unit != 0 {
                v /= node.unit as f64;
            }
            total_sum += v;
            node.get_label_value(label).sum = v;
        })
        .await?;
        self.value.sum = total_sum;

        // 3. Get quantile value.
        let set_quantile_value = |mv: &mut MetricValue, quantile: f64, value: f64| {
            if quantile == 0.99 {
                mv.avg_p99 = value;
            } else if quantile == 0.90 {
                mv.avg_p90 = value;
            } else if quantile == 0.80 {
                mv.avg_p80 = value;
            }
        };
        for quantile in [0.99f64, 0.90, 0.80] {
            let condition = format!("{query_condition} and quantile={quantile}");
            let query = if self.label.is_empty() {
                format!(
                    "select avg(value), '' from `metrics_schema`.`{}_duration` {condition}",
                    self.table
                )
            } else {
                let labels = self.label.join("`,`");
                format!(
                    "select avg(value), `{labels}` from `metrics_schema`.`{}_duration` {condition} group by `{labels}` having sum(value) > 0",
                    self.table
                )
            };

            let mut total_value = 0.0f64;
            let mut cnt = 0i64;
            self.query_rows_by_label(exec, &query, |node, label, mut v| {
                // go-bug-kept (D4): Go divides by n.unit a second time here as well.
                if node.unit != 0 {
                    v /= node.unit as f64;
                }
                total_value += v;
                cnt += 1;
                set_quantile_value(node.get_label_value(label), quantile, v);
            })
            .await?;
            // go-bug-kept (D4): cnt == 0 produces 0.0 / 0.0 = NaN, matching Go line 285.
            set_quantile_value(&mut self.value, quantile, total_value / (cnt as f64));
        }

        // 4. Add metric comment.
        let table_key = format!("{}_total_time", self.table);
        if let Ok(def) = get_metric_table_def(&table_key) {
            self.value.comment = def.comment.to_owned();
            let joined_labels = self.label.join(",");
            for (label, value) in &mut self.label_value {
                value.comment = format!(
                    "{}, the label of [{}] is [{}]",
                    def.comment, joined_labels, label
                );
            }
        }
        Ok(())
    }
}

/// Go `profileBuilder` (`pkg/executor/inspection_profile.go:35-45`).
pub struct ProfileBuilder {
    exec: SQLExecutorRef,
    id_map: HashMap<String, u64>,
    id_allocator: u64,
    total_value: f64,
    unique_map: HashSet<String>,
    buf: String,
    start: gotime::Time,
    end: gotime::Time,
    value_tp: MetricValueType,
    nodes: Vec<MetricNode>,
}

/// NewProfileBuilder returns a new [`ProfileBuilder`].
// go: NewProfileBuilder L2 (takes async SQLExecutorRef instead of full sessionctx.Context)
pub fn new_profile_builder(
    exec: SQLExecutorRef,
    start: gotime::Time,
    end: gotime::Time,
    tp: &str,
) -> Result<ProfileBuilder, Error> {
    let lower = tp.to_ascii_lowercase();
    let value_tp = if lower == MetricValueType::Sum.string() || lower.is_empty() {
        // Use type sum when type is unspecified for backwards compatibility.
        MetricValueType::Sum
    } else if lower == MetricValueType::Avg.string() {
        MetricValueType::Avg
    } else if lower == MetricValueType::Cnt.string() {
        MetricValueType::Cnt
    } else {
        return Err(tidb_base::errors::new(format!(
            "unknown metric profile type: {tp}, expect value should be one of 'sum', 'avg' or 'count'"
        )));
    };
    Ok(ProfileBuilder {
        exec,
        id_map: HashMap::new(),
        id_allocator: 1,
        total_value: 0.0,
        unique_map: HashSet::new(),
        buf: String::with_capacity(1024),
        start,
        end,
        value_tp,
        nodes: Vec::new(),
    })
}

impl ProfileBuilder {
    // glue: allocate a MetricNode in the arena and return its index
    fn push_node(&mut self, node: MetricNode) -> usize {
        let idx = self.nodes.len();
        self.nodes.push(node);
        idx
    }

    /// Collect collects the related metric information from `METRICS_SCHEMA.*`.
    // go: profileBuilder.Collect L1
    pub async fn collect(&mut self) -> Result<(), Error> {
        let tidb_query = self.gen_tidb_query_tree();
        self.init(Some(tidb_query), "tidb_query").await?;
        self.traversal(Some(tidb_query)).await?;
        let tidb_gc = self.gen_tidb_gc_tree();
        self.traversal(Some(tidb_gc)).await?;
        Ok(())
    }

    /// Build returns the metric profile DOT graph bytes.
    // go: profileBuilder.Build L1
    pub fn build(&mut self) -> Vec<u8> {
        self.buf.push('}');
        self.buf.as_bytes().to_vec()
    }

    // go: profileBuilder.getNameID L1
    fn get_name_id(&mut self, name: &str) -> u64 {
        if let Some(&id) = self.id_map.get(name) {
            return id;
        }
        let id = self.id_allocator;
        self.id_allocator += 1;
        self.id_map.insert(name.to_owned(), id);
        id
    }

    // go: profileBuilder.init L1
    async fn init(&mut self, total: Option<usize>, name: &str) -> Result<(), Error> {
        let Some(total_idx) = total else {
            return Ok(());
        };
        let tp = match self.value_tp {
            MetricValueType::Avg => "avg_time",
            MetricValueType::Cnt => "total_count",
            MetricValueType::Sum => "total_time",
        };
        let _ = writeln!(self.buf, r#"digraph "tidb_profile" {{"#);
        self.buf
            .push_str("node [style=filled fillcolor=\"#f8f8f8\"]\n");
        let subgraph = format!("{name}_{tp}");
        let _ = writeln!(
            self.buf,
            r#"subgraph {subgraph} {{ "{subgraph}" [shape=box fontsize=16 label="Type: {subgraph}\lTime: {}\lDuration: {}\l"] }}"#,
            self.start.string(),
            duration_string(self.end.sub(&self.start)),
        );
        let v = self.get_total_value(total_idx).await?;
        if v != 0.0 {
            self.total_value = v;
        } else {
            self.total_value = 1.0;
        }
        Ok(())
    }

    // go: profileBuilder.GetTotalValue L1
    async fn get_total_value(&mut self, root: usize) -> Result<f64, Error> {
        match self.value_tp {
            MetricValueType::Sum | MetricValueType::Cnt => {
                let value = MetricNode::get_value(
                    &mut self.nodes,
                    root,
                    &self.exec,
                    &self.start,
                    &self.end,
                )
                .await?;
                Ok(value.get_value(self.value_tp))
            }
            MetricValueType::Avg => self.get_max_node_value(Some(root)).await,
        }
    }

    // go: profileBuilder.GetMaxNodeValue L1
    fn get_max_node_value<'a>(
        &'a mut self,
        root: Option<usize>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<f64, Error>> + Send + 'a>> {
        Box::pin(async move {
            let Some(idx) = root else {
                return Ok(0.0);
            };
            let value =
                MetricNode::get_value(&mut self.nodes, idx, &self.exec, &self.start, &self.end)
                    .await?;
            let mut maxv = value.get_value(self.value_tp);
            for v in self.nodes[idx].label_value.values() {
                let lv = v.get_value(self.value_tp);
                if lv > maxv {
                    maxv = lv;
                }
            }
            let children = self.nodes[idx].children.clone();
            for child in children {
                let child_max = self.get_max_node_value(Some(child)).await?;
                if child_max > maxv {
                    maxv = child_max;
                }
                for v in self.nodes[idx].label_value.values() {
                    let lv = v.get_value(self.value_tp);
                    if lv > maxv {
                        maxv = lv;
                    }
                }
            }
            Ok(maxv)
        })
    }

    // go: profileBuilder.traversal L1
    fn traversal<'a>(
        &'a mut self,
        n: Option<usize>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let Some(idx) = n else {
                return Ok(());
            };
            let node_name = self.nodes[idx].get_name("");
            if !self.unique_map.insert(node_name) {
                return Ok(());
            }
            let node_value =
                MetricNode::get_value(&mut self.nodes, idx, &self.exec, &self.start, &self.end)
                    .await?;
            if self.ignore_fraction(&node_value, self.total_value) {
                return Ok(());
            }
            let mut total_children_value = 0.0f64;
            let children = self.nodes[idx].children.clone();
            for &child_idx in &children {
                let child_value = MetricNode::get_value(
                    &mut self.nodes,
                    child_idx,
                    &self.exec,
                    &self.start,
                    &self.end,
                )
                .await?;
                self.add_node_edge(idx, child_idx, &child_value);
                if !self.nodes[child_idx].is_part_of_parent {
                    total_children_value += child_value.get_value(self.value_tp);
                }
            }

            let self_value = node_value.get_value(self.value_tp);
            let self_cost = self_value - total_children_value;
            self.add_node(idx, self_cost, self_value)?;
            for child_idx in children {
                self.traversal(Some(child_idx)).await?;
            }
            Ok(())
        })
    }

    // go: profileBuilder.addNodeEdge L1
    fn add_node_edge(&mut self, parent_idx: usize, child_idx: usize, child_value: &MetricValue) {
        if self.ignore_fraction(child_value, self.total_value) {
            return;
        }
        let style = if self.nodes[child_idx].is_part_of_parent {
            "dotted"
        } else {
            ""
        };
        let child_is_part = self.nodes[child_idx].is_part_of_parent;
        let child_name = self.nodes[child_idx].get_name("");
        let child_val = child_value.get_value(self.value_tp);
        if self.nodes[parent_idx].label.is_empty() {
            let label = if !child_is_part {
                self.format_value_by_tp(child_val)
            } else {
                String::new()
            };
            let parent_name = self.nodes[parent_idx].get_name("");
            self.add_edge(&parent_name, &child_name, &label, style, child_val);
        } else {
            let entries: Vec<(String, MetricValue)> = self.nodes[parent_idx]
                .label_value
                .iter()
                .map(|(k, v)| (self.nodes[parent_idx].get_name(k), v.clone()))
                .collect();
            for (parent_label_name, value) in entries {
                if self.ignore_fraction(&value, self.total_value) {
                    continue;
                }
                self.add_edge(&parent_label_name, &child_name, "", style, child_val);
            }
        }
    }

    // go: profileBuilder.addNode L1
    fn add_node(&mut self, idx: usize, mut self_cost: f64, node_total: f64) -> Result<(), Error> {
        let name = self.nodes[idx].get_name("");
        let mut weight = self_cost;
        if !self.nodes[idx].label.is_empty() {
            let entries: Vec<(String, MetricValue)> = self.nodes[idx]
                .label_value
                .iter()
                .map(|(k, v)| (self.nodes[idx].get_name(k), v.clone()))
                .collect();
            for (label_node_name, value) in entries {
                if self.ignore_fraction(&value, self.total_value) {
                    continue;
                }
                let v = value.get_value(self.value_tp);
                let v_str = self.format_value_by_tp(v);
                let edge_label = format!(" {v_str}");
                self.add_edge(&name, &label_node_name, &edge_label, "", v);
                let node_label = format!(
                    "{label_node_name}\n {v_str} ({:.2}%)",
                    v * 100.0 / self.total_value
                );
                self.add_node_def(&label_node_name, &node_label, &value.get_comment(), v, v);
            }
            weight = self_cost / 2.0;
            // Since this node has labels, all cost was consumed on the children, so selfCost is 0.
            self_cost = 0.0;
        }

        let label = format!(
            "{name}\n {} ({:.2}%)\nof {} ({:.2}%)",
            self.format_value_by_tp(self_cost),
            self_cost * 100.0 / self.total_value,
            self.format_value_by_tp(node_total),
            node_total * 100.0 / self.total_value,
        );
        let comment = self.nodes[idx].value.get_comment();
        self.add_node_def(&name, &label, &comment, weight, self_cost);
        Ok(())
    }

    // go: profileBuilder.addNodeDef L1 [M-F2I]
    fn add_node_def(
        &mut self,
        name: &str,
        label_value: &str,
        comment: &str,
        font_weight: f64,
        color_weight: f64,
    ) {
        let (base_font_size, max_font_size, max_font_growth) = (5i64, 64i64, 18.0f64);
        let mut font_size = base_font_size;
        font_size +=
            f64_to_i64((max_font_growth * (font_weight.abs() / self.total_value).sqrt()).ceil());
        if font_size > max_font_size {
            font_size = max_font_size;
        }

        let id = self.get_name_id(name);
        let color = self.dot_color(color_weight / self.total_value, false);
        let fill_color = self.dot_color(color_weight / self.total_value, true);
        let _ = writeln!(
            self.buf,
            r#"N{id} [label="{label_value}" tooltip="{comment}" fontsize={font_size} shape=box color="{color}" fillcolor="{fill_color}"]"#
        );
    }

    // go: profileBuilder.addEdge L1 [M-F2I]
    fn add_edge(&mut self, from: &str, to: &str, label: &str, style: &str, value: f64) {
        let weight = 1 + f64_to_i64((value * 100.0 / self.total_value).min(100.0));
        let color = self.dot_color(value / self.total_value, false);
        let from_id = self.get_name_id(from);
        let to_id = self.get_name_id(to);
        let _ = write!(self.buf, "N{from_id} -> N{to_id} [");
        if !label.is_empty() {
            let _ = write!(self.buf, r#" label="{label}" "#);
        }
        if !style.is_empty() {
            let _ = write!(self.buf, r#" style="{style}" "#);
        }
        let _ = writeln!(self.buf, r#" weight={weight} color="{color}"]"#);
    }

    // go: profileBuilder.ignoreFraction L1
    fn ignore_fraction(&self, v: &MetricValue, total: f64) -> bool {
        let value = v.get_value(self.value_tp);
        value * 100.0 / total < 0.01
    }

    // go: profileBuilder.formatValueByTp L1 [M-F2I]
    fn format_value_by_tp(&self, value: f64) -> String {
        match self.value_tp {
            MetricValueType::Cnt => f64_to_i64(value).to_string(),
            MetricValueType::Sum | MetricValueType::Avg => {
                if value.is_nan() {
                    return String::new();
                }
                if value.abs() > 1.0 {
                    // second unit
                    return format!("{value:.2}s");
                } else if (value * 1000.0).abs() > 1.0 {
                    // millisecond unit
                    return format!("{:.2} ms", value * 1000.0);
                } else if (value * 1000.0 * 1000.0).abs() > 1.0 {
                    // microsecond unit
                    // go-bug-kept (D4): Go prints "%.2f ms" here instead of "us".
                    return format!("{:.2} ms", value * 1000.0 * 1000.0);
                }
                duration_string(f64_to_i64(value * (SECOND as f64)))
            }
        }
    }

    // go: profileBuilder.dotColor L1
    fn dot_color(&self, mut score: f64, is_background: bool) -> String {
        const SHIFT: f64 = 0.7;
        const BG_SATURATION: f64 = 0.1;
        const BG_VALUE: f64 = 0.93;
        const FG_SATURATION: f64 = 1.0;
        const FG_VALUE: f64 = 0.7;
        let (mut saturation, value) = if is_background {
            (BG_SATURATION, BG_VALUE)
        } else {
            (FG_SATURATION, FG_VALUE)
        };

        score = score.clamp(-1.0, 1.0);
        if score.abs() < 0.2 {
            saturation *= score.abs() / 0.2;
        }
        if score > 0.0 {
            score = score.powf(1.0 - SHIFT);
        }
        if score < 0.0 {
            score = -(-score).powf(1.0 - SHIFT);
        }

        let (r, g) = if score < 0.0 {
            (value * (1.0 + saturation * score), value)
        } else {
            (value, value * (1.0 - saturation * score))
        };
        let b = value * (1.0 - saturation);
        format!(
            "#{:02x}{:02x}{:02x}",
            (r * 255.0) as u8,
            (g * 255.0) as u8,
            (b * 255.0) as u8
        )
    }

    // go: profileBuilder.genTiDBGCTree L1
    fn gen_tidb_gc_tree(&mut self) -> usize {
        let kv_req = self.push_node(MetricNode {
            table: "tidb_kv_request",
            is_part_of_parent: true,
            ..MetricNode::default()
        });
        self.push_node(MetricNode {
            table: "tidb_gc",
            is_part_of_parent: true,
            label: &["stage"],
            children: vec![kv_req],
            ..MetricNode::default()
        })
    }

    // go: profileBuilder.genTiDBQueryTree L1
    fn gen_tidb_query_tree(&mut self) -> usize {
        let cop_wait = self.push_node(MetricNode {
            table: "tikv_cop_wait",
            label: &["type"],
            condition: "type != 'all'",
            ..MetricNode::default()
        });
        let cop_handle = self.push_node(MetricNode {
            table: "tikv_cop_handle",
            ..MetricNode::default()
        });
        let cop_req = self.push_node(MetricNode {
            table: "tikv_cop_request",
            children: vec![cop_wait, cop_handle],
            ..MetricNode::default()
        });

        let sched_latch = self.push_node(MetricNode {
            table: "tikv_scheduler_latch_wait",
            ..MetricNode::default()
        });
        let sched_read = self.push_node(MetricNode {
            table: "tikv_scheduler_processing_read",
            ..MetricNode::default()
        });
        let async_snap = self.push_node(MetricNode {
            table: "tikv_storage_async_request",
            name: "tikv_storage_async_request.snapshot",
            condition: "type='snapshot'",
            ..MetricNode::default()
        });
        let propose_wait = self.push_node(MetricNode {
            table: "tikv_raftstore_propose_wait",
            ..MetricNode::default()
        });
        let append_log = self.push_node(MetricNode {
            table: "tikv_raftstore_append_log",
            ..MetricNode::default()
        });
        let raft_process = self.push_node(MetricNode {
            table: "tikv_raftstore_process",
            children: vec![append_log],
            ..MetricNode::default()
        });
        let commit_log = self.push_node(MetricNode {
            table: "tikv_raftstore_commit_log",
            ..MetricNode::default()
        });
        let apply_wait = self.push_node(MetricNode {
            table: "tikv_raftstore_apply_wait",
            ..MetricNode::default()
        });
        let apply_log = self.push_node(MetricNode {
            table: "tikv_raftstore_apply_log",
            ..MetricNode::default()
        });
        let async_write = self.push_node(MetricNode {
            table: "tikv_storage_async_request",
            name: "tikv_storage_async_request.write",
            condition: "type='write'",
            children: vec![
                propose_wait,
                raft_process,
                commit_log,
                apply_wait,
                apply_log,
            ],
            ..MetricNode::default()
        });
        let async_req = self.push_node(MetricNode {
            table: "tikv_storage_async_request",
            children: vec![async_snap, async_write],
            ..MetricNode::default()
        });
        let sched_cmd = self.push_node(MetricNode {
            table: "tikv_scheduler_command",
            children: vec![sched_latch, sched_read, async_req],
            ..MetricNode::default()
        });
        let gc_tasks = self.push_node(MetricNode {
            table: "tikv_gc_tasks",
            label: &["task"],
            ..MetricNode::default()
        });
        let grpc_msg = self.push_node(MetricNode {
            table: "tikv_grpc_message",
            children: vec![cop_req, sched_cmd, gc_tasks],
            ..MetricNode::default()
        });

        let batch_wait = self.push_node(MetricNode {
            table: "tidb_batch_client_wait",
            unit: 1_000_000_000, // int64(10e8)
            ..MetricNode::default()
        });
        let batch_wait_conn = self.push_node(MetricNode {
            table: "tidb_batch_client_wait_conn",
            ..MetricNode::default()
        });
        let batch_unavail = self.push_node(MetricNode {
            table: "tidb_batch_client_unavailable",
            ..MetricNode::default()
        });
        let pd_cmd = self.push_node(MetricNode {
            table: "pd_client_cmd",
            condition: "type not in ('tso','wait','tso_async_wait')",
            ..MetricNode::default()
        });
        let tidb_kv_request = self.push_node(MetricNode {
            table: "tidb_kv_request",
            is_part_of_parent: true,
            label: &["type"],
            children: vec![batch_wait, batch_wait_conn, batch_unavail, pd_cmd, grpc_msg],
            ..MetricNode::default()
        });

        let ddl_batch_add = self.push_node(MetricNode {
            table: "tidb_ddl_batch_add_index",
            ..MetricNode::default()
        });
        let load_schema = self.push_node(MetricNode {
            table: "tidb_load_schema",
            ..MetricNode::default()
        });
        let ddl_self_ver = self.push_node(MetricNode {
            table: "tidb_ddl_update_self_version",
            ..MetricNode::default()
        });
        let owner_syncer = self.push_node(MetricNode {
            table: "tidb_owner_handle_syncer",
            ..MetricNode::default()
        });
        let meta_op = self.push_node(MetricNode {
            table: "tidb_meta_operation",
            ..MetricNode::default()
        });
        let ddl_worker = self.push_node(MetricNode {
            table: "tidb_ddl_worker",
            label: &["type"],
            children: vec![
                ddl_batch_add,
                load_schema,
                ddl_self_ver,
                owner_syncer,
                meta_op,
            ],
            ..MetricNode::default()
        });
        let ddl_time = self.push_node(MetricNode {
            table: "tidb_ddl",
            label: &["type"],
            children: vec![ddl_worker],
            ..MetricNode::default()
        });

        let start_tso = self.push_node(MetricNode {
            table: "pd_start_tso_wait",
            ..MetricNode::default()
        });
        let auto_id = self.push_node(MetricNode {
            table: "tidb_auto_id_request",
            ..MetricNode::default()
        });
        let cop_backoff = self.push_node(MetricNode {
            table: "tidb_kv_backoff",
            label: &["type"],
            is_part_of_parent: true,
            ..MetricNode::default()
        });
        let tidb_cop = self.push_node(MetricNode {
            table: "tidb_cop",
            is_part_of_parent: true,
            children: vec![cop_backoff, tidb_kv_request],
            ..MetricNode::default()
        });
        let txn_backoff = self.push_node(MetricNode {
            table: "tidb_kv_backoff",
            label: &["type"],
            is_part_of_parent: true,
            ..MetricNode::default()
        });
        let tidb_txn_cmd = self.push_node(MetricNode {
            table: "tidb_txn_cmd",
            label: &["type"],
            children: vec![txn_backoff, tidb_kv_request],
            ..MetricNode::default()
        });
        let tidb_execute = self.push_node(MetricNode {
            table: "tidb_execute",
            children: vec![start_tso, auto_id, tidb_cop, tidb_txn_cmd, ddl_time],
            ..MetricNode::default()
        });

        let get_token = self.push_node(MetricNode {
            table: "tidb_get_token",
            unit: 1_000_000, // int64(10e5)
            ..MetricNode::default()
        });
        let tidb_parse = self.push_node(MetricNode {
            table: "tidb_parse",
            ..MetricNode::default()
        });
        let tidb_compile = self.push_node(MetricNode {
            table: "tidb_compile",
            ..MetricNode::default()
        });
        self.push_node(MetricNode {
            table: "tidb_query",
            label: &["sql_type"],
            children: vec![get_token, tidb_parse, tidb_compile, tidb_execute],
            ..MetricNode::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use tidb_base::gostd::time::utc;
    use tidb_sessionctx::expropt::{RestrictedSqlArg, RestrictedSqlResult, SQLExecutor};
    use tidb_types::datum::{new_float64_datum, new_string_datum};

    use super::*;

    struct MockMetricsExec {
        queries: Mutex<Vec<String>>,
        fail_msg: Option<String>,
    }

    impl SQLExecutor for MockMetricsExec {
        fn exec_restricted_sql_async<'a>(
            &'a self,
            sql: &'a str,
            _args: &'a [RestrictedSqlArg<'a>],
            _opts: RestrictedSqlOptions,
        ) -> Pin<Box<dyn Future<Output = Result<RestrictedSqlResult, Error>> + Send + 'a>> {
            self.queries.lock().unwrap().push(sql.to_owned());
            if let Some(msg) = &self.fail_msg {
                let err = tidb_base::errors::new(msg.clone());
                return Box::pin(async move { Err(err) });
            }
            let rows = if sql.contains("`tidb_query_total_count`") {
                vec![vec![
                    new_float64_datum(10.0),
                    new_string_datum("Select".to_owned()),
                ]]
            } else if sql.contains("`tidb_query_total_time`") {
                vec![vec![
                    new_float64_datum(2.5),
                    new_string_datum("Select".to_owned()),
                ]]
            } else if sql.contains("`tidb_query_duration`") {
                vec![vec![
                    new_float64_datum(0.25),
                    new_string_datum("Select".to_owned()),
                ]]
            } else if sql.contains("`tidb_parse_total_count`") {
                vec![vec![
                    new_float64_datum(10.0),
                    new_string_datum(String::new()),
                ]]
            } else if sql.contains("`tidb_parse_total_time`") {
                vec![vec![
                    new_float64_datum(0.000_005), // 5 microseconds -> tests go-bug-kept "%.2f ms"
                    new_string_datum(String::new()),
                ]]
            } else if sql.contains("`tidb_get_token_total_count`") {
                // unit = 1e6 -> count = 2e6 / 1e6 = 2
                vec![vec![
                    new_float64_datum(2_000_000.0),
                    new_string_datum(String::new()),
                ]]
            } else if sql.contains("`tidb_get_token_total_time`") {
                // unit = 1e6 applied TWICE -> 1e12 / 1e6 / 1e6 = 1.0s
                vec![vec![
                    new_float64_datum(1_000_000_000_000.0),
                    new_string_datum(String::new()),
                ]]
            } else {
                Vec::new()
            };
            Box::pin(async move {
                Ok(RestrictedSqlResult {
                    columns: Vec::new(),
                    rows,
                    warnings: Vec::new(),
                })
            })
        }
    }

    #[tokio::test]
    async fn profile_builder_rejects_unknown_type_and_builds_go_compatible_dot() {
        let exec: SQLExecutorRef = Arc::new(MockMetricsExec {
            queries: Mutex::new(Vec::new()),
            fail_msg: None,
        });
        let start = gotime::date(2026, 12, 23, 0, 0, 0, 0, &utc());
        let end = gotime::date(2026, 12, 23, 0, 10, 0, 0, &utc());

        let err = new_profile_builder(Arc::clone(&exec), start.clone(), end.clone(), "bad")
            .err()
            .unwrap();
        assert_eq!(
            err.to_string(),
            "unknown metric profile type: bad, expect value should be one of 'sum', 'avg' or 'count'"
        );

        let mut pb =
            new_profile_builder(Arc::clone(&exec), start.clone(), end.clone(), "").unwrap();
        pb.collect().await.unwrap();
        let dot = String::from_utf8(pb.build()).unwrap();
        assert!(dot.starts_with("digraph \"tidb_profile\" {\n"));
        assert!(dot.contains("Type: tidb_query_total_time\\l"));
        assert!(dot.contains("Duration: 10m0s\\l"));
        assert!(dot.contains("tidb_query.Select"));
        assert!(dot.contains("tidb_get_token"));
        // Verify go-bug-kept double n.unit division: 1e12 / 1e6 / 1e6 = 1.0s -> 1000.00 ms
        assert!(dot.contains("total_time: 1s"));
        // Verify go-bug-kept microsecond format "%.2f ms"
        assert_eq!(pb.format_value_by_tp(0.000_005), "5.00 ms");
        assert!(dot.ends_with('}'));

        // Verify avg & count modes also build cleanly.
        for tp in ["avg", "count"] {
            let mut pb2 =
                new_profile_builder(Arc::clone(&exec), start.clone(), end.clone(), tp).unwrap();
            pb2.collect().await.unwrap();
            let dot2 = String::from_utf8(pb2.build()).unwrap();
            assert!(dot2.starts_with("digraph \"tidb_profile\" {\n"));
            assert!(dot2.ends_with('}'));
        }
    }

    #[tokio::test]
    async fn profile_builder_propagates_prometheus_9009_error() {
        let exec: SQLExecutorRef = Arc::new(MockMetricsExec {
            queries: Mutex::new(Vec::new()),
            fail_msg: Some("[domain:9009]Prometheus address is not set in PD and etcd".to_owned()),
        });
        let start = gotime::date(2026, 12, 23, 0, 0, 0, 0, &utc());
        let end = gotime::date(2026, 12, 23, 0, 10, 0, 0, &utc());
        let mut pb = new_profile_builder(exec, start, end, "sum").unwrap();
        let err = pb.collect().await.unwrap_err();
        assert!(err.to_string().contains("9009"));
    }
}
