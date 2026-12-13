use std::collections::BTreeMap;
use std::time::Duration;

use indicatif::HumanBytes;
use nurt::{Counters, PipelineId, Report, RunStatus, StreamReport};

use super::{Column, duration, installed, run_summary, table};
use crate::ui::Ui;

fn report(streams: &[(&str, u64)]) -> Report {
    Report {
        pipeline: PipelineId::parse("orders").expect("a pipeline's name"),
        status: RunStatus::Succeeded,
        attempts: Vec::new(),
        attempted: 1,
        elapsed: Duration::from_secs(2),
        rows: 7,
        bytes: 99_000_000,
        commits: 1,
        peak_memory: 0,
        counters: Counters::default(),
        streams: streams
            .iter()
            .map(|(name, bytes)| {
                let report = StreamReport {
                    rows: 1,
                    bytes: *bytes,
                    ..StreamReport::default()
                };
                ((*name).to_owned(), report)
            })
            .collect::<BTreeMap<_, _>>(),
    }
}

#[test]
fn a_summary_s_bytes_are_those_its_table_adds_up_to() {
    let text = run_summary(&report(&[("a", 1024), ("b", 2048)]), &Ui::for_tests());
    assert!(text.contains(&HumanBytes(3072).to_string()), "{text}");
    assert!(
        !text.contains(&HumanBytes(99_000_000).to_string()),
        "the receipts' measure is not the table's: {text}"
    );
}

#[test]
fn a_duration_reads_in_seconds_to_the_tenth_then_in_minutes_then_in_hours() {
    for (millis, shown) in [
        (0, "0s"),
        (49, "0s"),
        (50, "0.1s"),
        (794, "0.8s"),
        (2_000, "2s"),
        (2_049, "2s"),
        (2_050, "2.1s"),
        (59_900, "59.9s"),
        (59_949, "59.9s"),
        (59_950, "1m 0s"),
        (65_400, "1m 5s"),
        (65_500, "1m 6s"),
        (3_599_499, "59m 59s"),
        (3_599_500, "1h 0m 0s"),
        (3_725_000, "1h 2m 5s"),
        (90_061_000, "25h 1m 1s"),
    ] {
        assert_eq!(
            duration(Duration::from_millis(millis)),
            shown,
            "{millis} ms"
        );
    }
}

#[test]
fn a_table_names_its_rows_in_the_first_column_alone() {
    let columns = [
        Column {
            header: "A",
            cells: vec!["alpha".to_owned()],
        },
        Column {
            header: "B",
            cells: vec!["beta".to_owned()],
        },
    ];
    let text = table(
        &columns,
        &Ui::of_color_for_tests(crate::args::Color::Always),
    );
    assert!(text.contains("\u{1b}[36malpha"), "{text:?}");
    assert!(!text.contains("\u{1b}[36mbeta"), "{text:?}");
}

#[test]
fn an_install_says_where_the_binary_lies_and_its_digest() {
    let text = installed(
        std::path::Path::new("/c/nurt-connector-tickets"),
        "48c8",
        &Ui::for_tests(),
    );
    assert_eq!(
        text,
        "✓ Installed /c/nurt-connector-tickets\n  sha256 48c8\n"
    );
}
