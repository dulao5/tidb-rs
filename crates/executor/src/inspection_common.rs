//! go-file: pkg/executor/inspection_common.go
//!
//! `INFORMATION_SCHEMA.INSPECTION_RULES` retriever (`D12.15` Slice P4).

use tidb_base::Error;
use tidb_planner::core::memtable_predicate_extractor::InspectionRuleTableExtractor;
use tidb_types::datum::{Datum, new_string_datum};

use crate::inspection_result::InspectionFilter;
use crate::inspection_summary::INSPECTION_SUMMARY_RULES;

/// Ordered inspection rule names matching Go `inspectionRules`
/// (`pkg/executor/inspection_result.go:100-106`).
pub(crate) const INSPECTION_RULE_NAMES: &[&str] = &[
    "config",
    "version",
    "node-load",
    "critical-error",
    "threshold-check",
];

const INSPECTION_RULE_TYPE_INSPECTION: &str = "inspection";
const INSPECTION_RULE_TYPE_SUMMARY: &str = "summary";

/// `inspectionRuleRetriever` reads `INFORMATION_SCHEMA.INSPECTION_RULES`
/// (`pkg/executor/inspection_common.go:26-76`).
pub(crate) struct InspectionRuleRetriever {
    retrieved: bool,
    extractor: InspectionRuleTableExtractor,
}

impl InspectionRuleRetriever {
    /// Constructs an [`InspectionRuleRetriever`].
    // glue: InspectionRuleRetriever constructor
    pub(crate) fn new(extractor: InspectionRuleTableExtractor) -> Self {
        Self {
            retrieved: false,
            extractor,
        }
    }

    /// Returns the matching inspection and summary rule rows
    /// (`pkg/executor/inspection_common.go:37-76`).
    // go: inspectionRuleRetriever.retrieve L1
    pub(crate) fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved || self.extractor.skip_request {
            return Ok(Vec::new());
        }
        self.retrieved = true;

        let tps = InspectionFilter {
            set: self.extractor.types.clone(),
            ..Default::default()
        };
        let mut final_rows = Vec::new();

        // Select inspection rules
        if tps.enable(INSPECTION_RULE_TYPE_INSPECTION) {
            for &rule in INSPECTION_RULE_NAMES {
                final_rows.push(vec![
                    new_string_datum(rule.to_owned()),
                    new_string_datum(INSPECTION_RULE_TYPE_INSPECTION.to_owned()),
                    // TODO: add rule explanation
                    new_string_datum(String::new()),
                ]);
            }
        }

        // Select summary rules (`INSPECTION_SUMMARY_RULES` is already sorted by rule name,
        // matching Go `slices.Sort(summaryRules)`).
        if tps.enable(INSPECTION_RULE_TYPE_SUMMARY) {
            for &(rule, _) in INSPECTION_SUMMARY_RULES {
                final_rows.push(vec![
                    new_string_datum(rule.to_owned()),
                    new_string_datum(INSPECTION_RULE_TYPE_SUMMARY.to_owned()),
                    // TODO: add rule explanation
                    new_string_datum(String::new()),
                ]);
            }
        }

        Ok(final_rows)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn row_strings(row: &[Datum]) -> Vec<String> {
        row.iter()
            .map(|d| String::from_utf8_lossy(d.get_bytes()).into_owned())
            .collect()
    }

    #[test]
    fn inspection_rules_all_15_rows_match_go_order() {
        let mut r = InspectionRuleRetriever::new(InspectionRuleTableExtractor::default());
        let rows = r.retrieve().unwrap();
        let got: Vec<Vec<String>> = rows.iter().map(|row| row_strings(row)).collect();
        let expected: Vec<Vec<String>> = vec![
            vec!["config", "inspection", ""],
            vec!["version", "inspection", ""],
            vec!["node-load", "inspection", ""],
            vec!["critical-error", "inspection", ""],
            vec!["threshold-check", "inspection", ""],
            vec!["ddl", "summary", ""],
            vec!["gc", "summary", ""],
            vec!["pd", "summary", ""],
            vec!["query-summary", "summary", ""],
            vec!["raftstore", "summary", ""],
            vec!["read-link", "summary", ""],
            vec!["rocksdb", "summary", ""],
            vec!["stats", "summary", ""],
            vec!["wait-events", "summary", ""],
            vec!["write-link", "summary", ""],
        ]
        .into_iter()
        .map(|r| r.into_iter().map(str::to_owned).collect())
        .collect();
        assert_eq!(got, expected);
        // Second call returns EOF (empty).
        assert!(r.retrieve().unwrap().is_empty());
    }

    #[test]
    fn inspection_rules_type_filter_and_skip_request() {
        let mut ex = InspectionRuleTableExtractor::default();
        ex.types = BTreeSet::from(["inspection".to_owned()]);
        let rows = InspectionRuleRetriever::new(ex.clone()).retrieve().unwrap();
        assert_eq!(rows.len(), 5);
        assert!(rows.iter().all(|r| r[1].get_bytes() == b"inspection"));

        ex.types = BTreeSet::from(["summary".to_owned()]);
        let rows = InspectionRuleRetriever::new(ex.clone()).retrieve().unwrap();
        assert_eq!(rows.len(), 10);
        assert!(rows.iter().all(|r| r[1].get_bytes() == b"summary"));

        ex.skip_request = true;
        let rows = InspectionRuleRetriever::new(ex).retrieve().unwrap();
        assert!(rows.is_empty());
    }
}
