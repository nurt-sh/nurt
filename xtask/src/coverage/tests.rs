use super::{measured, summary};

fn export(lines: (u64, u64), branches: (u64, u64)) -> String {
    format!(
        r#"{{"type":"llvm.coverage.json.export","version":"2.0.1","data":[{{"totals":{{
            "lines":{{"count":{},"covered":{},"percent":0}},
            "branches":{{"count":{},"covered":{},"notcovered":0,"percent":0}}}}}}]}}"#,
        lines.0, lines.1, branches.0, branches.1
    )
}

#[test]
fn coverage_at_or_above_the_thresholds_passes() {
    let found = measured(&export((100, 90), (20, 17)), 90.0, 85.0).unwrap();
    assert!(found.iter().all(|metric| !metric.short()), "{found:?}");
}

#[test]
fn each_metric_below_its_threshold_is_reported() {
    let found = measured(&export((100, 89), (20, 16)), 90.0, 85.0).unwrap();
    let short: Vec<_> = found
        .iter()
        .filter(|metric| metric.short())
        .map(|metric| (metric.metric, metric.actual))
        .collect();
    assert_eq!(short, vec![("lines", 89.0), ("branches", 80.0)]);
}

#[test]
fn both_totals_are_printed_whether_they_pass_or_not() {
    let passing = measured(&export((100, 97), (20, 19)), 96.0, 93.0).unwrap();
    assert_eq!(
        summary(&passing),
        "lines coverage 97.00%, at least 96.00%\nbranches coverage 95.00%, at least 93.00%\n"
    );
    let short = measured(&export((100, 95), (20, 19)), 96.0, 93.0).unwrap();
    assert_eq!(
        summary(&short),
        "lines coverage 95.00%, at least 96.00%\nbranches coverage 95.00%, at least 93.00%\n\
         error: lines coverage 95.00% is below 96.00%\n"
    );
}

/// The metrics of `found` that fall short.
fn short(found: &[super::Measured]) -> Vec<&'static str> {
    found
        .iter()
        .filter(|metric| metric.short())
        .map(|metric| metric.metric)
        .collect()
}

#[test]
fn a_report_that_counts_no_lines_fails_naming_what_it_counted() {
    let found = measured(&export((0, 0), (0, 0)), 97.0, 94.0).unwrap();
    assert_eq!(short(&found), ["lines", "branches"]);
    assert_eq!(
        summary(&found),
        "lines coverage: none counted, at least 97.00%\n\
         branches coverage: none counted, at least 94.00%\n\
         error: the report counts 0 lines, so it measured no code: a filter may have left out \
         every file\n\
         error: the report counts 0 branches, where at least 94.00% of them must be covered\n"
    );
    // Lines are gated at any threshold: a report of none measured nothing.
    let ungated = measured(&export((0, 0), (0, 0)), 0.0, 0.0).unwrap();
    assert_eq!(short(&ungated), ["lines"]);
}

#[test]
fn code_without_branches_fails_only_where_branches_are_gated() {
    let gated = measured(&export((10, 10), (0, 0)), 90.0, 85.0).unwrap();
    assert_eq!(short(&gated), ["branches"]);
    let ungated = measured(&export((10, 10), (0, 0)), 90.0, 0.0).unwrap();
    assert_eq!(short(&ungated), Vec::<&str>::new(), "{ungated:?}");
}

#[test]
fn malformed_exports_are_errors() {
    assert!(measured("{}", 90.0, 85.0).is_err());
    assert!(measured(r#"{"data":[]}"#, 90.0, 85.0).is_err());
}
