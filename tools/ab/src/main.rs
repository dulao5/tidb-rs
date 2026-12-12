//! `ab`: run the same statements on Go TiDB (A) and tidb-rs (B) and compare rows, column
//! metadata and errors, via the text protocol and server-side prepared statements.
//! See tools/ab/README.md.

#![forbid(unsafe_code)]

mod census;
mod compare;
mod exec;
mod integration;
mod latency;
mod mysqltest;
mod rng;
mod rulings;
mod sql;
mod tpcc;
mod workload;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use serde_json::{Value as Json, json};

use crate::census::{Census, CensusPath, Control, Record, RouteProbe};
use crate::compare::{
    Observed, Verdict, charset_name, classify, compare, execute_metadata_diffs, flag_names,
    mismatch_kind, needs_warnings, prepare_diffs, strip_limit, type_name,
    without_optimizer_skip_warnings,
};
use crate::exec::{ColumnMeta, Outcome, PrepareMeta, Side, TlsMode};
use crate::rulings::Ledger;
use crate::sql::Kind;
use crate::workload::{Case, Param, SysbenchSpec};

#[derive(Debug, Parser)]
#[command(
    name = "ab",
    about = "Compare query results of Go TiDB (A) and tidb-rs (B) on the same cluster"
)]
struct Cli {
    /// Endpoint A (reference: Go TiDB), host:port.
    #[arg(long, short = 'a', global = true, default_value = "127.0.0.1:27000")]
    a: String,
    /// Endpoint B (under test: tidb-rs), host:port.
    #[arg(long, short = 'b', global = true, default_value = "127.0.0.1:4001")]
    b: String,
    #[arg(long, short = 'u', global = true, default_value = "root")]
    user: String,
    #[arg(long, short = 'p', global = true, default_value = "")]
    password: String,
    /// Initial database (default: `sbtest` for sysbench, `tpcc` for tpcc, none for files).
    #[arg(long, short = 'D', global = true)]
    db: Option<String>,
    /// TLS use (self-signed certificates are always accepted).
    #[arg(long, global = true, value_enum, default_value_t = TlsMode::Prefer)]
    tls: TlsMode,
    /// Seed for the random parameters.
    #[arg(long, global = true, default_value_t = 1)]
    seed: u64,
    /// Protocols to compare.
    #[arg(long, global = true, value_enum, default_value_t = Protocols::Both)]
    protocol: Protocols,
    /// Directory for mismatches.jsonl / unsupported.jsonl.
    #[arg(long, global = true, default_value = "target/ab")]
    out_dir: PathBuf,
    /// Per-statement timeout in seconds.
    #[arg(long, global = true, default_value_t = 30)]
    timeout: u64,
    /// Rows per side included in JSONL records (the diff always covers all rows).
    #[arg(long, global = true, default_value_t = 20)]
    report_rows: usize,
    /// Print every mismatch as it happens.
    #[arg(long, short = 'v', global = true)]
    verbose: bool,
    /// B's status address (host:port) for the coverage census: tidb-rs must run with
    /// `--route-trace`. Without it every statement B ran is census path `error`.
    #[arg(long, global = true)]
    b_status: Option<String>,
    /// Census layer name (integrationtest, workload, workload-strict, tpch, tpch-fallback,
    /// tpcc, tpcc-fallback, tpcc-strict, tiflash-fallback, tiflash-strict, imported-fallback;
    /// default by subcommand). Unknown names are refused.
    #[arg(long, global = true)]
    census_layer: Option<String>,
    /// Fault injection proving the gate goes red: drop-census-record, skip-negative-control,
    /// untampered-negative-control.
    #[arg(long, global = true, hide = true)]
    gate_fault: Vec<String>,
    /// The divergence ledger (default: docs/testing/rulings.toml as built into this binary).
    /// Mismatches an approved ruling covers are `ruled:<id>`; hit counts go to
    /// rulings-hits.tsv in --out-dir.
    #[arg(long, global = true)]
    rulings: Option<PathBuf>,
    /// After every prepared EXECUTE, read `@@last_plan_from_cache` on both sides (right
    /// after it, as Go resets it with the next statement) and compare it (the plan cache,
    /// A3). The `SHOW WARNINGS` of such a run follows that read, so the warning texts are
    /// those of the read: compare warnings in a run without this flag.
    #[arg(long, global = true)]
    plan_cache: bool,
    #[command(subcommand)]
    workload: Workload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Protocols {
    Both,
    Text,
    Ps,
}

#[derive(Debug, Subcommand)]
enum Workload {
    /// The five oltp_read_only statements with random and edge-case parameters.
    Sysbench {
        /// Number of sbtest tables.
        #[arg(long, default_value_t = 1)]
        tables: u32,
        /// Rows per table (default: MAX(id) of sbtest1, read from A).
        #[arg(long)]
        table_size: Option<i64>,
        /// sysbench --range_size.
        #[arg(long, default_value_t = 100)]
        range_size: i64,
        /// Random cases per template (edge cases come on top).
        #[arg(long, short = 'n', default_value_t = 100)]
        per_template: usize,
        /// Skip the edge cases (bounds, empty ranges, region boundaries...).
        #[arg(long)]
        no_edge_cases: bool,
    },
    /// TPC-C read workload (pure read-only + FOR UPDATE-stripped read templates from go-tpc).
    Tpcc {
        /// Number of warehouses (default: MAX(w_id) of warehouse, read from A).
        #[arg(long)]
        warehouses: Option<i64>,
        /// Random cases per template (edge cases come on top).
        #[arg(long, short = 'n', default_value_t = 50)]
        per_template: usize,
        /// Skip the edge cases (missing keys, NULL/non-NULL carrier, region boundaries...).
        #[arg(long)]
        no_edge_cases: bool,
    },
    /// Statements from a file (`;`-terminated, or one per line).
    File {
        path: PathBuf,
        /// Statements to run on A first (writes allowed; SET/USE also run on B).
        #[arg(long)]
        setup: Option<PathBuf>,
        /// Do not also run SELECTs as prepared statements.
        #[arg(long)]
        no_prepared: bool,
    },
    /// TiDB's integration tests (mysql-tester `.test` files) in hybrid mode: every statement
    /// on A, reads also on B and compared. Writes statements.tsv, files.tsv,
    /// mismatches.jsonl and results.jsonl to --out-dir.
    Integrationtest {
        /// `tests/integrationtest/t` of a TiDB checkout.
        #[arg(long)]
        dir: PathBuf,
        /// Tests to run (`executor/aggregate`, or a prefix ending in `/`); default all.
        tests: Vec<String>,
        /// Milliseconds to wait after each ANALYZE that succeeded on A before the next
        /// statement, so B (which loads new statistics once per stats lease) serves them:
        /// about two of B's stats leases (`[performance] stats-lease`). 0 (default) does not
        /// wait.
        #[arg(long, value_name = "MS", default_value_t = 0)]
        analyze_wait_ms: u64,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Counts {
    matched: u64,
    mismatch: u64,
    ruled: u64,
    unsupported: u64,
    both_error: u64,
}

impl Counts {
    fn add(&mut self, v: &Verdict) {
        match v {
            Verdict::Match => self.matched += 1,
            Verdict::BothError => self.both_error += 1,
            Verdict::Unsupported => self.unsupported += 1,
            Verdict::Mismatch(_) => self.mismatch += 1,
            Verdict::Ruled { .. } => self.ruled += 1,
        }
    }

    fn total(&self) -> u64 {
        self.matched + self.mismatch + self.ruled + self.unsupported + self.both_error
    }

    fn merge(&mut self, o: &Counts) {
        self.matched += o.matched;
        self.mismatch += o.mismatch;
        self.ruled += o.ruled;
        self.unsupported += o.unsupported;
        self.both_error += o.both_error;
    }
}

struct Report {
    /// `--plan-cache`: per template, (equal, A from cache, B from cache, compared).
    plan_cache: BTreeMap<String, [u64; 4]>,
    /// `--plan-cache`: the statements whose `@@last_plan_from_cache` differs.
    plan_cache_diffs: Vec<String>,
    counts: BTreeMap<(String, &'static str), Counts>,
    skipped: BTreeMap<String, u64>,
    mismatches: BufWriter<File>,
    unsupported: BufWriter<File>,
    /// Every compared statement and its verdict, without rows (for the weekly report's
    /// per-operator agreement, `tools/weekly`).
    results: BufWriter<File>,
    report_rows: usize,
    verbose: bool,
    ruling_layer: &'static str,
    ledger: Ledger,
    /// `tpcc`: each statement's round trip on A and B per transaction type (#722). A side
    /// record: `record` and the counts never read it.
    latency: Option<latency::Latency>,
}

fn column_json(c: &ColumnMeta) -> Json {
    json!({
        "name": c.name, "org_name": c.org_name, "schema": c.schema, "table": c.table,
        "org_table": c.org_table, "type": type_name(c.column_type), "length": c.length,
        "decimals": c.decimals, "flags": flag_names(c.flags), "charset": charset_name(c.charset),
    })
}

fn outcome_json(o: &Outcome, max_rows: usize) -> Json {
    match o {
        Outcome::Rows {
            columns,
            rows,
            warnings,
        } => json!({
            "columns": columns.iter().map(column_json).collect::<Vec<_>>(),
            "row_count": rows.len(),
            "rows": rows.iter().take(max_rows).collect::<Vec<_>>(),
            "warnings": warnings,
        }),
        Outcome::Ok {
            affected_rows,
            warnings,
        } => json!({"ok": {"affected_rows": affected_rows, "warnings": warnings}}),
        Outcome::Error {
            code,
            state,
            message,
        } => json!({"error": {"code": code, "state": state, "message": message}}),
        Outcome::Client(m) => json!({"client_error": m}),
    }
}

fn prepare_json(p: Option<&PrepareMeta>) -> Json {
    p.map_or(Json::Null, |p| {
        json!({
            "param_count": p.param_count,
            "columns": p.columns.iter().map(column_json).collect::<Vec<_>>(),
        })
    })
}

/// One side's result for the record.
struct SideResult<'a> {
    prepare: Option<&'a PrepareMeta>,
    outcome: &'a Outcome,
}

impl Report {
    /// The divergence ledger on a mismatch: an approved ruling makes it `ruled:<id>`; a
    /// pending one stays a mismatch with a diff line naming it.
    fn rule(&mut self, case: &Case, query: &str, a: &Outcome, b: &Outcome, v: Verdict) -> Verdict {
        let Verdict::Mismatch(mut diff) = v else {
            return v;
        };
        let kind = mismatch_kind(a, b, &diff);
        match self.ledger.rule(
            self.ruling_layer,
            &case.template,
            query,
            kind,
            &diff.join("; "),
        ) {
            Some(hit) if hit.approved => Verdict::Ruled { id: hit.id, diff },
            Some(hit) => {
                diff.push(hit.kind(kind));
                Verdict::Mismatch(diff)
            }
            None => Verdict::Mismatch(diff),
        }
    }

    fn record(
        &mut self,
        case: &Case,
        protocol: &'static str,
        query: &str,
        a: SideResult<'_>,
        b: SideResult<'_>,
        verdict: &Verdict,
    ) -> std::io::Result<()> {
        self.counts
            .entry((case.template.clone(), protocol))
            .or_default()
            .add(verdict);
        writeln!(
            self.results,
            "{}",
            match verdict {
                Verdict::Ruled { id, .. } => json!({
                    "template": case.template,
                    "protocol": protocol,
                    "verdict": verdict.name(),
                    "query": query,
                    "ruling": id,
                }),
                _ => json!({
                    "template": case.template,
                    "protocol": protocol,
                    "verdict": verdict.name(),
                    "query": query,
                }),
            }
        )?;
        let out = match verdict {
            Verdict::Mismatch(diff) | Verdict::Ruled { diff, .. } => {
                if self.verbose {
                    eprintln!("{} [{protocol}] {query}", verdict.name().to_uppercase());
                    for d in diff {
                        eprintln!("    {d}");
                    }
                }
                &mut self.mismatches
            }
            Verdict::Unsupported => &mut self.unsupported,
            _ => return Ok(()),
        };
        let mut rec = json!({
            "template": case.template,
            "protocol": protocol,
            "verdict": verdict.name(),
            "query": query,
            "a": outcome_json(a.outcome, self.report_rows),
            "b": outcome_json(b.outcome, self.report_rows),
        });
        match verdict {
            Verdict::Mismatch(diff) => rec["diff"] = json!(diff),
            Verdict::Ruled { id, diff } => {
                rec["diff"] = json!(diff);
                rec["ruling"] = json!(id);
            }
            _ => {}
        }
        if let Some(s) = &case.source {
            rec["source"] = json!(s);
        }
        if protocol == "ps" {
            rec["params"] = json!(case.params.iter().map(Param::to_json).collect::<Vec<_>>());
            if case.execute > 0 {
                rec["execute"] = json!(case.execute);
            }
            rec["a"]["prepare"] = prepare_json(a.prepare);
            rec["b"]["prepare"] = prepare_json(b.prepare);
        }
        writeln!(out, "{rec}")
    }

    /// One compared statement's round trip on A and on B, into the latency record (if any).
    /// `prepare_sent`: either side sent a PREPARE in that round trip (prepared protocol only).
    /// Called after `record`, with the same outcomes; it changes no verdict and no count.
    fn time(
        &mut self,
        case: &Case,
        a: (&Outcome, Duration),
        b: (&Outcome, Duration),
        prepare_sent: bool,
    ) {
        if let Some(l) = &mut self.latency {
            l.record(&case.template, a, b, prepare_sent);
        }
    }

    fn print_summary(&self) -> Counts {
        println!();
        println!(
            "{:<26} {:<5} {:>8} {:>8} {:>6} {:>11} {:>10} {:>7}",
            "template", "proto", "match", "mismatch", "ruled", "unsupported", "both_error", "total"
        );
        let mut all = Counts::default();
        for ((t, p), c) in &self.counts {
            println!(
                "{:<26} {:<5} {:>8} {:>8} {:>6} {:>11} {:>10} {:>7}",
                t,
                p,
                c.matched,
                c.mismatch,
                c.ruled,
                c.unsupported,
                c.both_error,
                c.total()
            );
            all.merge(c);
        }
        println!(
            "{:<26} {:<5} {:>8} {:>8} {:>6} {:>11} {:>10} {:>7}",
            "TOTAL",
            "",
            all.matched,
            all.mismatch,
            all.ruled,
            all.unsupported,
            all.both_error,
            all.total()
        );
        for (why, n) in &self.skipped {
            println!("skipped {n} statement(s): {why}");
        }
        if !self.plan_cache.is_empty() {
            println!();
            println!(
                "{:<26} {:>8} {:>8} {:>8} {:>8}   (@@last_plan_from_cache after EXECUTE)",
                "template", "equal", "A=1", "B=1", "compared"
            );
            for (t, c) in &self.plan_cache {
                println!("{:<26} {:>8} {:>8} {:>8} {:>8}", t, c[0], c[1], c[2], c[3]);
            }
            for d in &self.plan_cache_diffs {
                println!("last_plan_from_cache differs: {d}");
            }
        }
        all
    }
}

/// How to fetch A's result without the LIMIT (spec §2.4).
enum Rerun<'a> {
    Text,
    Prepared(&'a [mysql_async::Value]),
}

/// Compares through the comparator: fetches `SHOW WARNINGS` on both sides when either
/// reports warnings, and A's result without the LIMIT when the class asks for it.
/// `b_on_prototype`: B answered on the prototype (route trace engine `poc`), so tolerance T6
/// leaves out A's optimizer-time plan-cache skip warnings that B does not report.
#[allow(clippy::too_many_arguments)]
async fn judge(
    case: &Case,
    sql: &str,
    rerun: Rerun<'_>,
    a: &mut Side,
    b: &mut Side,
    oa: &Outcome,
    ob: &Outcome,
    b_on_prototype: bool,
) -> Verdict {
    let (wa, wb) = if needs_warnings(oa, ob) {
        (a.warnings().await, b.warnings().await)
    } else {
        (None, None)
    };
    let cols = match oa {
        Outcome::Rows { columns, .. } => columns.as_slice(),
        _ => &[],
    };
    let class = classify(sql, cols, case.sorted);
    let obs_b = Observed::new(ob, wb.as_deref());
    // T6: on the prototype path only.
    let tolerated = b_on_prototype
        .then(|| without_optimizer_skip_warnings(Observed::new(oa, wa.as_deref()), obs_b))
        .flatten();
    let obs_a = match &tolerated {
        Some((o, w)) => Observed::new(o, Some(w)),
        None => Observed::new(oa, wa.as_deref()),
    };
    let v = compare(&class, obs_a, obs_b, None);
    if !matches!(v, Verdict::Mismatch(_)) || !class.wants_full() {
        return v;
    }
    let Some(full_sql) = strip_limit(sql) else {
        return v;
    };
    let full = match rerun {
        Rerun::Text => a.query(&full_sql).await,
        Rerun::Prepared(params) => a.prepared(&full_sql, params, false).await.1,
    };
    match full {
        Outcome::Rows { rows, .. } => compare(&class, obs_a, obs_b, Some(&rows)),
        _ => v,
    }
}

/// The protocols a case runs with (the census expects one record per protocol).
fn case_protocols(case: &Case, cli: &Cli) -> Vec<&'static str> {
    if case.setup || matches!(case.kind, Kind::Other(_)) {
        return vec!["text"];
    }
    let mut v = Vec::new();
    if case.text && (cli.protocol != Protocols::Ps || !case.prepared) {
        v.push("text");
    }
    if cli.protocol != Protocols::Text && case.prepared {
        v.push("ps");
    }
    v
}

fn census_record(
    case: &Case,
    protocol: &'static str,
    path: (CensusPath, String),
    v: &str,
) -> Record {
    let (unit, line) = match case.source.as_deref().and_then(|s| s.rsplit_once(':')) {
        Some((f, l)) => (f.to_string(), l.parse().unwrap_or(0)),
        None => (case.template.clone(), 0),
    };
    Record {
        unit,
        line,
        protocol,
        path: path.0,
        reason: path.1,
        verdict: v.to_string(),
    }
}

/// The negative control (census): the control statement on both sides, B's answer falsified,
/// judged by the comparator like any statement.
async fn run_control(a: &mut Side, b: &mut Side, census: &mut Census) {
    if census.fault("skip-negative-control") {
        return;
    }
    let case = Case {
        template: "negative-control".into(),
        sql: census::CONTROL_SQL.into(),
        params: Vec::new(),
        sorted: false,
        kind: Kind::Read,
        source: None,
        text: true,
        prepared: false,
        setup: false,
        execute: 0,
    };
    let oa = a.query(&case.sql).await;
    let mut ob = b.query(&case.sql).await;
    census::tamper(&mut ob, census.fault("untampered-negative-control"));
    let v = judge(&case, &case.sql, Rerun::Text, a, b, &oa, &ob, false).await;
    census.control = Control::Judged(v.name().to_string());
}

/// Which of its protocols a case runs in one call of [`run_case`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// The text run, then the prepared run (each when the case has it).
    Both,
    /// Only the text run.
    Text,
    /// Only the prepared run.
    Ps,
    /// A text-only diagnostics reader run again in the prepared pass of its group, after the
    /// statement's prepared run: its census and report protocol is [`TEXT_AFTER_PS`].
    TextAfterPs,
}

/// The protocol of a text-only diagnostics reader's second run, after the prepared run of the
/// statement before it (see [`schedule`]).
const TEXT_AFTER_PS: &str = "text-after-ps";

/// The protocols one [`schedule`] entry runs, as the census and the report name them; `all`
/// is the case's [`case_protocols`].
fn phase_protocols(phase: Phase, all: Vec<&'static str>) -> Vec<&'static str> {
    match phase {
        Phase::Both => all,
        Phase::Text => all.into_iter().filter(|p| *p == "text").collect(),
        Phase::Ps => all.into_iter().filter(|p| *p == "ps").collect(),
        Phase::TextAfterPs => vec![TEXT_AFTER_PS],
    }
}

/// The order the cases run in, as (case index, phase).
///
/// Each case runs whole, in file order, except one that runs with both protocols and is
/// followed by statements that read the diagnostics area (`SHOW WARNINGS`, `SHOW ERRORS`,
/// `@@warning_count`, `@@error_count`; [`sql::reads_diagnostics`]). Its prepared run would
/// replace the diagnostics of its text run (Go's `COM_STMT_PREPARE` resets the statement
/// context, `PrepareExec.Next` → `ResetContextOfStmt`), so the readers would only see what the
/// prepared run left. The group then runs as two passes: the case's text run and the readers'
/// text runs, then the case's prepared run and the readers' prepared runs. Each reader reads
/// the diagnostics of the same protocol's run of the statement before it. A reader that has no
/// prepared run (`SHOW WARNINGS`, `SHOW ERRORS`) runs its text form again in the second pass
/// ([`Phase::TextAfterPs`]), so the warnings of the statement's EXECUTE are compared too.
///
/// `protocols` is [`case_protocols`]; setup and skipped cases neither join nor start a group.
fn schedule(cases: &[Case], protocols: impl Fn(&Case) -> Vec<&'static str>) -> Vec<(usize, Phase)> {
    let statement = |c: &Case| !c.setup && !matches!(c.kind, Kind::Other(_));
    let mut out = Vec::with_capacity(cases.len());
    let mut i = 0;
    while i < cases.len() {
        let both = statement(&cases[i]) && protocols(&cases[i]).len() == 2;
        let readers = if both {
            cases[i + 1..]
                .iter()
                .take_while(|c| statement(c) && sql::reads_diagnostics(&c.sql))
                .count()
        } else {
            0
        };
        if readers == 0 {
            out.push((i, Phase::Both));
            i += 1;
            continue;
        }
        let group = i..=i + readers;
        out.extend(group.clone().map(|j| (j, Phase::Text)));
        out.extend(group.map(|j| {
            if j == i || protocols(&cases[j]).contains(&"ps") {
                (j, Phase::Ps)
            } else {
                (j, Phase::TextAfterPs)
            }
        }));
        i += readers + 1;
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn run_case(
    case: &Case,
    phase: Phase,
    cli: &Cli,
    a: &mut Side,
    b: &mut Side,
    report: &mut Report,
    probe: &RouteProbe,
    census: &mut Census,
) {
    let text_sql = case.text_sql();
    let runs = phase_protocols(phase, case_protocols(case, cli));
    let text_protocol = runs.iter().copied().find(|p| *p != "ps");
    if let Some(text_protocol) = text_protocol {
        let t = Instant::now();
        let oa = a.query(&text_sql).await;
        let ta = t.elapsed();
        let mark = probe.mark(b).await;
        let t = Instant::now();
        let ob = b.query(&text_sql).await;
        let tb = t.elapsed();
        let route = probe.route(b, mark).await;
        if case.kind == Kind::Session {
            if !matches!(oa, Outcome::Error { .. } | Outcome::Client(_)) {
                a.log_session(&text_sql);
            }
            if !matches!(ob, Outcome::Error { .. } | Outcome::Client(_)) {
                b.log_session(&text_sql);
            }
        }
        let v = judge(
            case,
            &text_sql,
            Rerun::Text,
            a,
            b,
            &oa,
            &ob,
            route.on_prototype(),
        )
        .await;
        let v = report.rule(case, &text_sql, &oa, &ob, v);
        census.add(census_record(
            case,
            text_protocol,
            route.path(&ob),
            v.name(),
        ));
        let ra = SideResult {
            prepare: None,
            outcome: &oa,
        };
        let rb = SideResult {
            prepare: None,
            outcome: &ob,
        };
        if let Err(e) = report.record(case, text_protocol, &text_sql, ra, rb, &v) {
            eprintln!("cannot write report: {e}");
        }
        report.time(case, (&oa, ta), (&ob, tb), false);
    }
    if runs.contains(&"ps") {
        let params: Vec<_> = case.params.iter().map(Param::to_value).collect();
        let fresh = case.execute == 1;
        let t = Instant::now();
        let (pa, oa) = a.prepared(&case.sql, &params, fresh).await;
        let ta = t.elapsed();
        let prepare_sent_a = a.prepare_sent();
        let mark = probe.mark(b).await;
        let t = Instant::now();
        let (pb, ob) = b.prepared(&case.sql, &params, fresh).await;
        let tb = t.elapsed();
        let prepare_sent = prepare_sent_a || b.prepare_sent();
        let route = probe.route(b, mark).await;
        if cli.plan_cache {
            plan_cache_check(case, &params, a, b, report).await;
        }
        let mut v = judge(
            case,
            &case.sql,
            Rerun::Prepared(&params),
            a,
            b,
            &oa,
            &ob,
            route.on_prototype(),
        )
        .await;
        if let (Some(x), Some(y)) = (&pa, &pb) {
            let mut d = prepare_diffs(x, y);
            d.extend(execute_metadata_diffs((Some(x), &oa), (Some(y), &ob)));
            if !d.is_empty() && v != Verdict::Unsupported {
                v = match v {
                    Verdict::Mismatch(mut prev) => {
                        prev.splice(0..0, d);
                        Verdict::Mismatch(prev)
                    }
                    _ => Verdict::Mismatch(d),
                };
            }
        }
        let v = report.rule(case, &case.sql, &oa, &ob, v);
        census.add(census_record(case, "ps", route.path(&ob), v.name()));
        let ra = SideResult {
            prepare: pa.as_ref(),
            outcome: &oa,
        };
        let rb = SideResult {
            prepare: pb.as_ref(),
            outcome: &ob,
        };
        if let Err(e) = report.record(case, "ps", &case.sql, ra, rb, &v) {
            eprintln!("cannot write report: {e}");
        }
        report.time(case, (&oa, ta), (&ob, tb), prepare_sent);
    }
}

/// `--plan-cache`: `@@last_plan_from_cache` right after the EXECUTE, on both sides.
async fn plan_cache_check(
    case: &Case,
    params: &[mysql_async::Value],
    a: &mut Side,
    b: &mut Side,
    report: &mut Report,
) {
    const SQL: &str = "SELECT @@last_plan_from_cache";
    let value = |o: Outcome| match o {
        Outcome::Rows { rows, .. } => rows.first().and_then(|r| r.first()).cloned(),
        _ => None,
    };
    let (va, vb) = (value(a.query(SQL).await), value(b.query(SQL).await));
    let c = report.plan_cache.entry(case.template.clone()).or_default();
    c[3] += 1;
    let one = |v: &Option<String>| v.as_deref().is_some_and(|v| v.trim_matches('"') == "1");
    c[1] += u64::from(one(&va));
    c[2] += u64::from(one(&vb));
    if va == vb {
        c[0] += 1;
    } else {
        report
            .plan_cache_diffs
            .push(format!("{} {:?}: A {va:?}, B {vb:?}", case.sql, params));
    }
}

/// Runs a setup statement: on A always, on B too for session statements.
async fn run_setup(case: &Case, a: &mut Side, b: &mut Side) {
    let sql = case.text_sql();
    let oa = a.query(&sql).await;
    let src = case.source.as_deref().unwrap_or("setup");
    match &oa {
        Outcome::Error { code, message, .. } => {
            eprintln!("setup {src}: A error {code}: {message}")
        }
        Outcome::Client(m) => eprintln!("setup {src}: A client error: {m}"),
        _ if case.kind == Kind::Session => a.log_session(&sql),
        _ => {}
    }
    if case.kind == Kind::Session {
        let ob = b.query(&sql).await;
        match &ob {
            Outcome::Error { code, message, .. } => {
                eprintln!("setup {src}: B error {code}: {message}")
            }
            Outcome::Client(m) => eprintln!("setup {src}: B client error: {m}"),
            _ => b.log_session(&sql),
        }
    }
}

/// Row handles where sbtestN's record regions start (from A's SHOW TABLE ... REGIONS).
async fn region_boundaries(a: &mut Side, table: u32) -> Vec<i64> {
    let Outcome::Rows { columns, rows, .. } =
        a.query(&format!("SHOW TABLE sbtest{table} REGIONS")).await
    else {
        return Vec::new();
    };
    let Some(idx) = columns.iter().position(|c| c.name == "START_KEY") else {
        return Vec::new();
    };
    let mut v: Vec<i64> = rows
        .iter()
        .filter_map(|r| {
            let k = r.get(idx)?.trim_matches('"');
            k.rsplit_once("_r_")?.1.parse().ok()
        })
        .collect();
    v.sort_unstable();
    v.dedup();
    v
}

async fn table_size(a: &mut Side) -> Result<i64, String> {
    match a.query("SELECT MAX(id) FROM sbtest1").await {
        Outcome::Rows { rows, .. } => rows
            .first()
            .and_then(|r| r.first())
            .and_then(|v| v.trim_matches('"').parse().ok())
            .ok_or_else(|| "sbtest1 is empty".to_string()),
        other => Err(format!("cannot read MAX(id) of sbtest1 on A: {other:?}")),
    }
}

/// What a run found: no mismatches; the census and negative control passed.
struct RunResult {
    no_mismatch: bool,
    gate_ok: bool,
}

async fn run(cli: Cli) -> Result<RunResult, String> {
    let layer = cli.census_layer.clone().unwrap_or_else(|| {
        match cli.workload {
            Workload::Integrationtest { .. } => "integrationtest",
            Workload::Tpcc { .. } => "tpcc",
            _ => "workload",
        }
        .to_string()
    });
    let mut census = Census::new(&layer, &cli.gate_fault)?;
    let mut ledger = match &cli.rulings {
        Some(p) => Ledger::load(p)?,
        None => Ledger::parse(rulings::BUILT_IN)
            .map_err(|e| format!("{}: {e}", rulings::DEFAULT_PATH))?,
    };
    let probe = RouteProbe::new(cli.b_status.clone());
    probe
        .check()
        .await
        .map_err(|e| format!("route trace of B: {e}"))?;
    if let Workload::Integrationtest {
        dir,
        tests,
        analyze_wait_ms,
    } = &cli.workload
    {
        let ep = integration::Endpoints {
            a: cli.a.clone(),
            b: cli.b.clone(),
            user: cli.user.clone(),
            password: cli.password.clone(),
            tls: cli.tls,
            timeout: Duration::from_secs(cli.timeout),
        };
        let opts = integration::Options {
            dir: dir.clone(),
            only: tests.clone(),
            out_dir: cli.out_dir.clone(),
            report_rows: cli.report_rows,
            verbose: cli.verbose,
            analyze_wait: Duration::from_millis(*analyze_wait_ms),
        };
        let no_mismatch = integration::run(&ep, &opts, &probe, &mut census, &mut ledger).await?;
        ledger.write_hits(&cli.out_dir.join(rulings::HITS_FILE))?;
        let gate_ok = census.write(&cli.out_dir)?;
        return Ok(RunResult {
            no_mismatch,
            gate_ok,
        });
    }
    let default_db = match &cli.workload {
        Workload::Sysbench { .. } => Some("sbtest".to_string()),
        Workload::Tpcc { .. } => Some("tpcc".to_string()),
        Workload::File { .. } | Workload::Integrationtest { .. } => None,
    };
    let db = cli.db.clone().or(default_db);
    let timeout = Duration::from_secs(cli.timeout);
    let mk = |label, ep: &str| {
        Side::new(
            label,
            ep,
            &cli.user,
            &cli.password,
            db.as_deref(),
            cli.tls,
            timeout,
        )
    };
    let mut a = mk("A", &cli.a)?;
    let mut b = mk("B", &cli.b)?;
    for side in [&mut a, &mut b] {
        side.ensure_connected()
            .await
            .map_err(|e| format!("cannot connect to {}: {e}", side.label))?;
    }
    println!(
        "A = {} (tls: {}), B = {} (tls: {}), db = {}, seed = {}",
        cli.a,
        a.using_tls,
        cli.b,
        b.using_tls,
        db.as_deref().unwrap_or("-"),
        cli.seed
    );

    let mut rng = rng::Rng::new(cli.seed);
    let cases = match &cli.workload {
        Workload::Sysbench {
            tables,
            table_size: size,
            range_size,
            per_template,
            no_edge_cases,
        } => {
            let size = match size {
                Some(s) => *s,
                None => table_size(&mut a).await?,
            };
            let mut boundaries = Vec::new();
            for t in 1..=*tables {
                boundaries.push(region_boundaries(&mut a, t).await);
            }
            println!(
                "sysbench: {tables} table(s) x {size} rows, range {range_size}, \
                 {per_template} random cases/template, region boundaries {boundaries:?}"
            );
            workload::sysbench_cases(
                &SysbenchSpec {
                    tables: *tables,
                    table_size: size,
                    range_size: *range_size,
                    per_template: *per_template,
                    edge_cases: !no_edge_cases,
                    boundaries,
                },
                &mut rng,
            )
        }
        Workload::Tpcc {
            warehouses,
            per_template,
            no_edge_cases,
        } => {
            let spec =
                tpcc::sample_spec(&mut a, *warehouses, *per_template, !no_edge_cases).await?;
            println!(
                "tpcc: {} warehouse(s), {per_template} random cases/template, \
                 sampled c_last={}, districts={}, orders(null/non-null)={}/{}, \
                 region boundaries customer={} stock={} order_line={}",
                spec.warehouses,
                spec.c_lasts.len(),
                spec.districts.len(),
                spec.orders_null_carrier.len(),
                spec.orders_with_carrier.len(),
                spec.customer_boundaries.len(),
                spec.stock_boundaries.len(),
                spec.order_line_boundaries.len(),
            );
            tpcc::tpcc_cases(&spec, &mut rng)
        }
        Workload::File {
            path,
            setup,
            no_prepared,
        } => {
            let read = |p: &PathBuf| {
                std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display()))
            };
            let src = read(path)?;
            let setup_src = setup.as_ref().map(read).transpose()?;
            let setup_name = setup.as_ref().map(|p| p.display().to_string());
            let extra = setup_name.as_deref().zip(setup_src.as_deref());
            workload::file_cases(&path.display().to_string(), &src, extra, !no_prepared)?
        }
        Workload::Integrationtest { .. } => unreachable!("handled above"),
    };

    std::fs::create_dir_all(&cli.out_dir).map_err(|e| format!("{}: {e}", cli.out_dir.display()))?;
    let open = |name: &str| {
        let p = cli.out_dir.join(name);
        File::create(&p)
            .map(BufWriter::new)
            .map_err(|e| format!("{}: {e}", p.display()))
    };
    let mut report = Report {
        plan_cache: BTreeMap::new(),
        plan_cache_diffs: Vec::new(),
        counts: BTreeMap::new(),
        skipped: BTreeMap::new(),
        mismatches: open("mismatches.jsonl")?,
        unsupported: open("unsupported.jsonl")?,
        results: open("results.jsonl")?,
        report_rows: cli.report_rows,
        verbose: cli.verbose,
        ruling_layer: rulings::ruling_layer_for_census(&layer),
        ledger,
        // Only the tpcc scenario is timed; faults and locks are correctness scenarios (#722).
        latency: matches!(cli.workload, Workload::Tpcc { .. })
            .then(|| latency::Latency::new(tpcc::transaction_type)),
    };

    let started = Instant::now();
    let order = schedule(&cases, |c| case_protocols(c, &cli));
    census.expected = order
        .iter()
        .map(|&(i, phase)| phase_protocols(phase, case_protocols(&cases[i], &cli)).len() as u64)
        .sum();
    let no_protocol = cases
        .iter()
        .filter(|c| case_protocols(c, &cli).is_empty())
        .count();
    if no_protocol > 0 {
        // e.g. `--protocol text` drops the prepared-only explicit-txn cycles: say so, so a
        // text-only run does not look like full coverage.
        eprintln!(
            "note: {no_protocol} cases run under no protocol with --protocol {:?} \
             (prepared-only cases need ps); they are not run and not in the census",
            cli.protocol
        );
    }
    for (i, phase) in order {
        let case = &cases[i];
        if case.setup {
            run_setup(case, &mut a, &mut b).await;
            census.add(census_record(
                case,
                "text",
                (CensusPath::Skipped, "setup (A only)".into()),
                "setup",
            ));
            continue;
        }
        if let Kind::Other(why) = &case.kind {
            census.add(census_record(
                case,
                "text",
                (CensusPath::Skipped, why.clone()),
                "skipped",
            ));
            *report.skipped.entry(why.clone()).or_default() += 1;
            if cli.verbose {
                eprintln!(
                    "skip {}: {}",
                    case.source.as_deref().unwrap_or("-"),
                    case.sql
                );
            }
            continue;
        }
        run_case(
            case,
            phase,
            &cli,
            &mut a,
            &mut b,
            &mut report,
            &probe,
            &mut census,
        )
        .await;
    }
    run_control(&mut a, &mut b, &mut census).await;
    a.disconnect().await;
    b.disconnect().await;
    report
        .mismatches
        .flush()
        .and_then(|_| report.unsupported.flush())
        .and_then(|_| report.results.flush())
        .map_err(|e| e.to_string())?;

    let all = report.print_summary();
    if let Some(l) = &report.latency {
        l.print();
        let p = cli.out_dir.join("latency.json");
        // Not fatal: the latency file is a side record, and the exit status stays the
        // comparison's (the report then shows the latency as not recorded).
        if let Err(e) = std::fs::write(&p, format!("{:#}\n", l.to_json())) {
            eprintln!("cannot write {}: {e}", p.display());
        }
    }
    println!(
        "{} statement(s) in {:.1}s; mismatches: {}, unsupported: {}",
        cases.len(),
        started.elapsed().as_secs_f64(),
        cli.out_dir.join("mismatches.jsonl").display(),
        cli.out_dir.join("unsupported.jsonl").display()
    );
    report
        .ledger
        .write_hits(&cli.out_dir.join(rulings::HITS_FILE))?;
    let gate_ok = census.write(&cli.out_dir)?;
    Ok(RunResult {
        no_mismatch: all.mismatch == 0,
        gate_ok,
    })
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("ab: {e}");
            return ExitCode::from(2);
        }
    };
    match rt.block_on(run(cli)) {
        Ok(r) if !r.gate_ok => {
            if !r.no_mismatch {
                println!("RESULT: MISMATCH");
            }
            println!("RESULT: GATE FAILED (census / negative control)");
            ExitCode::from(census::EXIT_GATE)
        }
        Ok(r) if r.no_mismatch => ExitCode::SUCCESS,
        Ok(_) => {
            println!("RESULT: MISMATCH");
            ExitCode::from(1)
        }
        Err(e) => {
            eprintln!("ab: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn case(template: &str) -> Case {
        Case {
            template: template.into(),
            sql: format!("SELECT 1 /* {template} */"),
            params: Vec::new(),
            sorted: false,
            kind: Kind::Read,
            source: None,
            text: true,
            prepared: true,
            setup: false,
            execute: 0,
        }
    }

    /// The protocols of [`case_protocols`] with `--protocol both`.
    fn both_protocols(c: &Case) -> Vec<&'static str> {
        if c.setup || matches!(c.kind, Kind::Other(_)) {
            return vec!["text"];
        }
        let mut v = Vec::new();
        if c.text {
            v.push("text");
        }
        if c.prepared {
            v.push("ps");
        }
        v
    }

    fn stmt(sql: &str, prepared: bool) -> Case {
        Case {
            sql: sql.into(),
            prepared,
            ..case("t")
        }
    }

    /// The census / report protocols of each case over a whole schedule, in run order.
    fn runs(cases: &[Case]) -> Vec<(usize, &'static str)> {
        schedule(cases, both_protocols)
            .into_iter()
            .flat_map(|(i, phase)| {
                phase_protocols(phase, both_protocols(&cases[i]))
                    .into_iter()
                    .map(move |p| (i, p))
            })
            .collect()
    }

    /// #1055: a failing statement's prepared rerun used to run before the next `SHOW ERRORS`,
    /// whose result was then the diagnostics of the rerun's `COM_STMT_PREPARE` (empty on both
    /// sides). The readers now run right after the same protocol's run of the statement; the
    /// text-only ones run again after its prepared run.
    #[test]
    fn diagnostics_readers_follow_the_same_protocols_run() {
        let cases = vec![
            stmt("set @@sql_select_limit = 0", false),
            stmt("select no_such_col", true),
            stmt("show errors", false),
            stmt("select @@warning_count, @@error_count", true),
            stmt("show warnings", false),
            stmt("select 1", true),
        ];
        assert_eq!(
            schedule(&cases, both_protocols),
            vec![
                (0, Phase::Both),
                (1, Phase::Text),
                (2, Phase::Text),
                (3, Phase::Text),
                (4, Phase::Text),
                (1, Phase::Ps),
                (2, Phase::TextAfterPs),
                (3, Phase::Ps),
                (4, Phase::TextAfterPs),
                (5, Phase::Both),
            ]
        );
    }

    /// A statement that warns and succeeds (Lucky's live check), then `SHOW WARNINGS`: the
    /// text pass and the prepared pass each have their own `SHOW WARNINGS` row, the second
    /// reading the warnings of the statement's EXECUTE. Every run is one census record.
    #[test]
    fn show_warnings_runs_in_both_passes_of_a_warning_statement() {
        let cases = vec![
            stmt("select cast('1x' as signed)", true),
            stmt("show warnings", false),
            stmt("select 1", true),
        ];
        assert_eq!(
            runs(&cases),
            vec![
                (0, "text"),
                (1, "text"),
                (0, "ps"),
                (1, TEXT_AFTER_PS),
                (2, "text"),
                (2, "ps"),
            ]
        );
        // Without a statement run with both protocols, the reader runs once, as before.
        let cases = vec![
            stmt("select cast('1x' as signed)", false),
            stmt("show warnings", false),
        ];
        assert_eq!(runs(&cases), vec![(0, "text"), (1, "text")]);
    }

    /// Without a statement run with both protocols before them, or after a statement that is
    /// not sent to B, the readers run in file order.
    #[test]
    fn diagnostics_readers_without_a_two_protocol_statement_keep_file_order() {
        let mut skipped = stmt("select @@warning_count", true);
        skipped.kind = Kind::Other("not read-only".into());
        let mut setup = stmt("select 2", true);
        setup.setup = true;
        let cases = vec![
            stmt("select no_such_col", false),
            stmt("show errors", false),
            skipped,
            stmt("show warnings", false),
            setup,
            stmt("show warnings", false),
            stmt("select 3", true),
            stmt("select 4", true),
        ];
        let order: Vec<_> = (0..cases.len()).map(|i| (i, Phase::Both)).collect();
        assert_eq!(schedule(&cases, both_protocols), order);
        // `--protocol text` / `ps`: one protocol each, nothing to reorder.
        let cases = vec![stmt("select no_such_col", true), stmt("show errors", false)];
        assert_eq!(
            schedule(&cases, |_| vec!["text"]),
            vec![(0, Phase::Both), (1, Phase::Both)]
        );
    }

    fn rows(v: &str) -> Outcome {
        Outcome::Rows {
            columns: Vec::new(),
            rows: vec![vec![v.to_string()]],
            warnings: 0,
        }
    }

    fn error(code: u16) -> Outcome {
        Outcome::Error {
            code,
            state: "HY000".into(),
            message: format!("error {code}"),
        }
    }

    type Replayed = (
        BTreeMap<(String, &'static str), Counts>,
        [String; 3],
        Option<latency::Latency>,
    );

    /// The same statements, verdicts and round trips through a report with or without the
    /// latency record: the counts, [results, mismatches, unsupported].jsonl, and the latency.
    fn replay(dir: &std::path::Path, timed: bool) -> Replayed {
        std::fs::create_dir_all(dir).unwrap();
        let open = |name: &str| BufWriter::new(File::create(dir.join(name)).unwrap());
        let mut report = Report {
            plan_cache: BTreeMap::new(),
            plan_cache_diffs: Vec::new(),
            counts: BTreeMap::new(),
            skipped: BTreeMap::new(),
            mismatches: open("mismatches.jsonl"),
            unsupported: open("unsupported.jsonl"),
            results: open("results.jsonl"),
            report_rows: 20,
            verbose: false,
            ruling_layer: "workload",
            ledger: Ledger::parse("").unwrap(),
            latency: timed.then(|| latency::Latency::new(tpcc::transaction_type)),
        };
        let steps = [
            ("os_customer_by_id", rows("1"), rows("1"), Verdict::Match),
            (
                "os_customer_by_id",
                rows("1"),
                rows("2"),
                Verdict::Mismatch(vec!["row 1 differs".into()]),
            ),
            (
                "sl_district_next_oid",
                rows("3"),
                error(1235),
                Verdict::Unsupported,
            ),
            (
                "pay_warehouse",
                error(1146),
                error(1146),
                Verdict::BothError,
            ),
            (
                "del_order_point",
                rows("4"),
                rows("5"),
                Verdict::Ruled {
                    id: "R1".into(),
                    diff: vec!["row 1 differs".into()],
                },
            ),
            (
                "no_district",
                rows("6"),
                error(1105),
                Verdict::Mismatch(vec!["B failed".into()]),
            ),
        ];
        for (i, (tpl, oa, ob, v)) in steps.iter().enumerate() {
            let c = case(tpl);
            for protocol in ["text", "ps"] {
                let side = |o| SideResult {
                    prepare: None,
                    outcome: o,
                };
                report
                    .record(&c, protocol, &c.sql, side(oa), side(ob), v)
                    .unwrap();
                let ms = Duration::from_millis(1 + i as u64);
                report.time(&c, (oa, ms), (ob, ms * 3), false);
            }
        }
        report.mismatches.flush().unwrap();
        report.unsupported.flush().unwrap();
        report.results.flush().unwrap();
        let read = |n: &str| std::fs::read_to_string(dir.join(n)).unwrap();
        let files = [
            read("results.jsonl"),
            read("mismatches.jsonl"),
            read("unsupported.jsonl"),
        ];
        (report.counts, files, report.latency)
    }

    #[test]
    fn timing_does_not_change_mismatch_counting() {
        let base = std::env::temp_dir().join(format!("tidb-ab-timing-{}", std::process::id()));
        let (plain_counts, plain_files, none) = replay(&base.join("plain"), false);
        let (timed_counts, timed_files, latency) = replay(&base.join("timed"), true);
        std::fs::remove_dir_all(&base).ok();
        assert!(none.is_none());
        // The same counts per template and protocol, and the same records, byte for byte.
        assert_eq!(plain_counts, timed_counts);
        assert_eq!(plain_files, timed_files);
        let mut all = Counts::default();
        for c in timed_counts.values() {
            all.merge(c);
        }
        assert_eq!(
            (
                all.matched,
                all.mismatch,
                all.ruled,
                all.unsupported,
                all.both_error
            ),
            (2, 4, 2, 2, 2)
        );
        // Timed: the statements both sides answered, mismatches and rulings included; the
        // three where a side answered an error (x 2 protocols) are not.
        let l = latency.unwrap();
        assert_eq!(l.not_timed, 6);
        for (group, n) in [("order_status", 4), ("delivery", 2)] {
            for side in ["A", "B"] {
                assert_eq!(
                    l.histogram(group, side).map(|h| h.total()),
                    Some(n),
                    "{group} {side}"
                );
            }
        }
        assert!(l.histogram("stock_level", "A").is_none());
        assert!(l.histogram("payment", "A").is_none());
        assert!(l.histogram("new_order", "A").is_none());
    }

    #[test]
    fn first_prepared_use_is_not_timed_and_second_use_is() {
        let dir = std::env::temp_dir().join(format!("tidb-ab-prepare-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let open = |name: &str| BufWriter::new(File::create(dir.join(name)).unwrap());
        let mut report = Report {
            plan_cache: BTreeMap::new(),
            plan_cache_diffs: Vec::new(),
            counts: BTreeMap::new(),
            skipped: BTreeMap::new(),
            mismatches: open("mismatches.jsonl"),
            unsupported: open("unsupported.jsonl"),
            results: open("results.jsonl"),
            report_rows: 20,
            verbose: false,
            ruling_layer: "workload",
            ledger: Ledger::parse("").unwrap(),
            latency: Some(latency::Latency::new(tpcc::transaction_type)),
        };
        let c = case("os_customer_by_id");
        // Each side's texts prepared on its connection, as `Side::prepared` keeps them.
        let mut sides: [(HashSet<String>, HashSet<String>); 2] = Default::default();
        let (oa, ob) = (rows("1"), rows("1"));
        for (n, ms) in [(1, 40), (2, 2)] {
            let mut sent = false;
            for (prepared, stale) in &mut sides {
                let (_, s) = exec::plan_prepare(prepared, stale, &c.sql, c.execute == 1);
                prepared.insert(c.sql.clone());
                sent |= s;
            }
            assert_eq!(sent, n == 1, "use {n}");
            let side = |o| SideResult {
                prepare: None,
                outcome: o,
            };
            report
                .record(&c, "ps", &c.sql, side(&oa), side(&ob), &Verdict::Match)
                .unwrap();
            let d = Duration::from_millis(ms);
            report.time(&c, (&oa, d), (&ob, d), sent);
        }
        std::fs::remove_dir_all(&dir).ok();
        // Both uses are counted as matches; only the second one is timed.
        assert_eq!(
            report.counts[&("os_customer_by_id".to_string(), "ps")].matched,
            2
        );
        let l = report.latency.unwrap();
        assert_eq!((l.not_timed, l.not_timed_prepare), (0, 1));
        for side in ["A", "B"] {
            let h = l.histogram("order_status", side).unwrap();
            assert_eq!(h.total(), 1, "{side}");
            assert!((h.percentile(1.0).unwrap() - 2.0).abs() < 0.05, "{side}");
        }
    }
}
