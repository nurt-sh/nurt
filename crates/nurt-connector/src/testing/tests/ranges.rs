//! A table split by the bytes of its rows, as a source that plans ranges by a table's size
//! splits one: the smallest it splits in two, read in ranges of half its pages each.
//!
//! The rows are those of a table of an 8-byte key and 352 bytes of text, laid out as a database
//! lays them out in pages of 8 KiB: a row's header of 24 bytes, its key, its text and the text's
//! own header of 4 bytes, aligned to 8, and a pointer of 4 bytes to it, 396 bytes, 20 to a page.
//! Arrow holds a row in 364 bytes: its key, its text and the text's offset.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::super::{HELD_BYTES, Outcome, SourceOptions, certify_source, certify_source_with};
use crate::catalog::{Checkpointing, StreamSpec};
use crate::emitter::Emitter;
use crate::error::{ConnectorError, Result};
use crate::id::{PartitionId, StreamName};
use crate::source::{Partition, ReadStream, SourceConnector, Streams};
use crate::spec::ConnectContext;
use crate::state::StreamState;

/// Bytes of a page the table's rows are laid out in.
const PAGE_BYTES: u64 = 8 << 10;

/// Rows a page holds.
const PAGE_ROWS: u64 = 20;

/// Bytes of each row's text.
const TEXT_BYTES: usize = 352;

#[derive(Default, Deserialize, JsonSchema)]
#[serde(default)]
struct RangesConfig {
    /// The bytes of a table's pages the source reads a range of, at most: the table is one page
    /// larger, so it is read in two ranges of half its pages each.
    range_bytes: u64,
    /// The rows each range reads, in place of those `range_bytes` makes.
    rows: Option<u64>,
    /// Whether each row's text is empty, rather than of 352 bytes.
    narrow: bool,
    /// Rows a read pushes at a time, with a checkpoint after each push but a range's last: 1,000
    /// unless given.
    batch_rows: Option<u64>,
    /// Whether the first range's read sends no checkpoint, as a read of a range too small to
    /// does.
    first_unsplit: bool,
    /// How a plan from where the ranges stood breaks: `fails`, or `forgets` the first range.
    replanned: String,
    /// Seconds each read waits once it has pushed its first rows.
    delay_secs: u64,
}

/// A source of one table, `events`, split by its size into two ranges.
struct Ranges {
    /// The rows each range reads.
    rows: u64,
    /// The bytes of each row's text.
    text_bytes: usize,
    batch_rows: u64,
    first_unsplit: bool,
    replanned: String,
    delay: std::time::Duration,
}

impl SourceConnector for Ranges {
    const ID: &'static str = "io.test.ranges";
    const VERSION: &'static str = "0.0.1";
    type Config = RangesConfig;

    async fn connect(config: RangesConfig, _context: &ConnectContext) -> Result<Self> {
        let pages = config.range_bytes / PAGE_BYTES + 1;
        Ok(Self {
            rows: config.rows.unwrap_or(pages.div_ceil(2) * PAGE_ROWS),
            text_bytes: if config.narrow { 0 } else { TEXT_BYTES },
            batch_rows: config.batch_rows.unwrap_or(1000),
            first_unsplit: config.first_unsplit,
            replanned: config.replanned,
            delay: std::time::Duration::from_secs(config.delay_secs),
        })
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(Events)
    }
}

struct Events;

impl ReadStream<Ranges> for Events {
    type Cursor = u64;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(StreamName::new("events").expect("a valid stream name"))
            .with_checkpointing(Checkpointing::Natural)
    }

    async fn partitions(&self, source: &Ranges, state: &StreamState) -> Result<Vec<Partition>> {
        let range = |id: &str| Partition::new(PartitionId::parse(id).expect("a valid id"));
        match source.replanned.as_str() {
            "fails" if !state.partitions.is_empty() => {
                Err(ConnectorError::data("no plan from where the ranges stood"))
            }
            "forgets" if !state.partitions.is_empty() => Ok(vec![range("1")]),
            _ => Ok(vec![range("0"), range("1")]),
        }
    }

    async fn read(
        &self,
        source: &Ranges,
        partition: &Partition,
        cursor: u64,
        out: &mut Emitter<u64>,
    ) -> Result<()> {
        let first = match partition.id().as_str() {
            "0" => 0,
            "1" => source.rows,
            other => return Err(ConnectorError::data(format!("no range {other}"))),
        };
        let split = first > 0 || !source.first_unsplit;
        let mut next = cursor;
        while next < source.rows {
            let rows = source.batch_rows.min(source.rows - next);
            out.batch(rows_from(first + next, rows, source.text_bytes))
                .await?;
            if next == cursor {
                tokio::time::sleep(source.delay).await;
            }
            next += rows;
            if next < source.rows && split {
                out.checkpoint(&next).await?;
            }
        }
        Ok(())
    }
}

/// `rows` rows of the table from the row `first`, each its key and a text of `text_bytes` that
/// begins with it, where it holds any.
fn rows_from(first: u64, rows: u64, text_bytes: usize) -> RecordBatch {
    let ids = first..first + rows;
    let count = usize::try_from(rows).expect("a batch's rows fit");
    let mut texts = StringBuilder::with_capacity(count, count * text_bytes);
    let mut text = String::with_capacity(text_bytes);
    for id in ids.clone() {
        text.clear();
        if text_bytes > 0 {
            write!(text, "{id:020}").expect("a string takes what is written to it");
            text.extend(std::iter::repeat_n('x', text_bytes - text.len()));
        }
        texts.append_value(&text);
    }
    let keys = Int64Array::from_iter_values(ids.map(|id| i64::try_from(id).expect("a key")));
    RecordBatch::try_from_iter([
        ("id", Arc::new(keys) as ArrayRef),
        ("text", Arc::new(texts.finish()) as ArrayRef),
    ])
    .expect("the columns are of one length")
}

#[tokio::test]
async fn a_table_just_over_64_mib_read_in_two_ranges_is_certified_within_what_a_clause_holds() {
    // A table of 64 MiB and a page, two ranges of 81,940 rows, each held in 28.4 MiB: a clause
    // holds one range's whole read and a read resumed from it, or one range and the rows it
    // renders of the table to compare.
    let report = certify_source::<Ranges>(json!({ "range_bytes": 64 << 20 })).await;
    report.assert_passed();
    let passed = report.ids(|outcome| *outcome == Outcome::Passed);
    let read = [
        "S-CHECK",
        "S-DISCOVER",
        "S-PLAN",
        "S-RESUME",
        "S-PARTITION",
        "S-STOP",
    ];
    assert_eq!(passed, read, "{report}");
}

#[tokio::test]
async fn a_range_read_before_any_checkpoints_is_read_whole_again_where_a_later_one_does() {
    // Two ranges of 1,300 rows, the first unsplit: it is read whole twice, as part of the
    // stream's whole read and as planned again from where the second stood.
    let config = json!({ "range_bytes": 1 << 20, "first_unsplit": true });
    let report = certify_source::<Ranges>(config).await;
    report.assert_passed();
    let partition = report.outcome("S-PARTITION");
    assert_eq!(partition, Some(&Outcome::Passed), "{report}");
}

#[tokio::test]
async fn a_table_just_over_256_mib_is_certified_once_each_clause_holds_four_times_as_much() {
    // Two ranges of 327,700 rows, each held in 113.8 MiB: more than a clause holds by default,
    // and a clause that holds 256 MiB holds a range's read and one resumed from it, or a range
    // and the 230 MiB of text the table renders as.
    let config = json!({ "range_bytes": 256 << 20 });
    let report = certify_source::<Ranges>(config.clone()).await;
    // Its plan names no phase, so `S-STOP` reads none of it: there is nothing to follow.
    assert_eq!(report.outcome("S-STOP"), Some(&Outcome::Passed), "{report}");
    assert!(report.note("S-STOP").is_some(), "{report}");
    for clause in ["S-RESUME", "S-PARTITION"] {
        let Some(Outcome::Unobserved(reason)) = report.outcome(clause) else {
            panic!("{clause}: {report}");
        };
        // The skip says what a clause holds, and how to let it hold more.
        assert!(reason.contains("64 MiB"), "{reason}");
        assert!(
            reason.contains("SourceOptions::with_clause_memory"),
            "{reason}"
        );
    }
    let options = SourceOptions::default().with_clause_memory(4 * HELD_BYTES);
    let report = certify_source_with::<Ranges>(config, options).await;
    report.assert_passed();
    assert_eq!(report.ids(|outcome| *outcome == Outcome::Passed).len(), 6);
}

#[tokio::test]
async fn a_plan_from_where_ranges_stood_that_fails_fails_s_partition_whatever_does_not_render() {
    // Ranges of 0.94 MiB each, and 1.8 MiB of text: more than a comparison of 1.5 MiB holds.
    let options = SourceOptions::default().with_clause_memory(3 << 19);
    let config = json!({ "range_bytes": 2 << 20, "replanned": "fails" });
    let report = certify_source_with::<Ranges>(config, options).await;
    let partition = report.outcome("S-PARTITION");
    assert!(matches!(partition, Some(Outcome::Failed(_))), "{report}");
    // Planned again as it should be, its rows are more text than the comparison holds.
    let report = certify_source_with::<Ranges>(json!({ "range_bytes": 2 << 20 }), options).await;
    let Some(Outcome::Unobserved(reason)) = report.outcome("S-PARTITION") else {
        panic!("{report}");
    };
    assert!(reason.contains("render as more than"), "{reason}");
}

#[tokio::test]
async fn a_comparison_holds_no_more_rows_apart_than_a_clause_holds_whatever_their_text() {
    // Two ranges of 1,000 rows of no text, read 100 at a time: 64 KiB holds each range's read,
    // and the 23 KB their 1,800 rows apart render as, but not 1,800 rows, beyond its 1,024.
    let options = SourceOptions::default().with_clause_memory(64 << 10);
    let config = json!({ "rows": 1000, "narrow": true, "batch_rows": 100 });
    let report = certify_source_with::<Ranges>(config, options).await;
    let Some(Outcome::Unobserved(reason)) = report.outcome("S-PARTITION") else {
        panic!("{report}");
    };
    assert!(reason.contains("1024 rows"), "{reason}");
    // A clause that holds the rows compares them.
    let options = options.with_clause_memory(128 << 10);
    let config = json!({ "rows": 1000, "narrow": true, "batch_rows": 100 });
    let report = certify_source_with::<Ranges>(config, options).await;
    assert_eq!(
        report.outcome("S-PARTITION"),
        Some(&Outcome::Passed),
        "{report}"
    );
}

#[tokio::test]
async fn a_plan_from_where_ranges_stood_that_forgets_a_range_read_unsplit_fails_s_partition() {
    let config = json!({ "range_bytes": 1 << 20, "first_unsplit": true, "replanned": "forgets" });
    let report = certify_source::<Ranges>(config).await;
    let Some(Outcome::Failed(reason)) = report.outcome("S-PARTITION") else {
        panic!("{report}");
    };
    assert!(reason.contains("1300 rows fewer"), "{reason}");
}

#[tokio::test(start_paused = true)]
async fn a_read_may_take_as_many_times_as_long_as_its_clause_memory_is_the_default() {
    // Each read waits 45 s once it has pushed: longer than a read may take by default, and
    // within what it may where each clause holds twice as much.
    let config = json!({ "rows": 100, "batch_rows": 10, "narrow": true, "delay_secs": 45 });
    let report = certify_source::<Ranges>(config.clone()).await;
    let Some(Outcome::Failed(reason)) = report.outcome("S-RESUME") else {
        panic!("{report}");
    };
    assert!(reason.contains("took longer than 30s"), "{reason}");
    let options = SourceOptions::default().with_clause_memory(2 * HELD_BYTES);
    let report = certify_source_with::<Ranges>(config, options).await;
    assert_eq!(
        report.outcome("S-RESUME"),
        Some(&Outcome::Passed),
        "{report}"
    );
}
