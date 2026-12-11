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

/// Rows a read pushes at a time, with a checkpoint after each push but a range's last.
const BATCH_ROWS: u64 = 1000;

#[derive(Deserialize, JsonSchema)]
struct RangesConfig {
    /// The bytes of a table's pages the source reads a range of, at most: the table is one page
    /// larger, so it is read in two ranges of half its pages each.
    range_bytes: u64,
    /// Whether the first range's read sends no checkpoint, as a read of a range too small to
    /// does.
    #[serde(default)]
    first_unsplit: bool,
}

/// A source of one table, `events`, split by its size into two ranges.
struct Ranges {
    /// The rows each range reads.
    rows: u64,
    first_unsplit: bool,
}

impl SourceConnector for Ranges {
    const ID: &'static str = "io.test.ranges";
    const VERSION: &'static str = "0.0.1";
    type Config = RangesConfig;

    async fn connect(config: RangesConfig, _context: &ConnectContext) -> Result<Self> {
        let pages = config.range_bytes / PAGE_BYTES + 1;
        Ok(Self {
            rows: pages.div_ceil(2) * PAGE_ROWS,
            first_unsplit: config.first_unsplit,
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

    async fn partitions(&self, _source: &Ranges, _state: &StreamState) -> Result<Vec<Partition>> {
        let range = |id: &str| Partition::new(PartitionId::parse(id).expect("a valid id"));
        Ok(vec![range("0"), range("1")])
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
            let rows = BATCH_ROWS.min(source.rows - next);
            out.batch(rows_from(first + next, rows)).await?;
            next += rows;
            if next < source.rows && split {
                out.checkpoint(&next).await?;
            }
        }
        Ok(())
    }
}

/// `rows` rows of the table from the row `first`, each its key and a text that begins with it.
fn rows_from(first: u64, rows: u64) -> RecordBatch {
    let ids = first..first + rows;
    let count = usize::try_from(rows).expect("a batch's rows fit");
    let mut texts = StringBuilder::with_capacity(count, count * TEXT_BYTES);
    let mut text = String::with_capacity(TEXT_BYTES);
    for id in ids.clone() {
        text.clear();
        write!(text, "{id:020}").expect("a string takes what is written to it");
        text.extend(std::iter::repeat_n('x', TEXT_BYTES - text.len()));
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
    for clause in ["S-RESUME", "S-PARTITION", "S-STOP"] {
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
