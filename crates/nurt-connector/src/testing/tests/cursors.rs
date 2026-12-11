//! A source whose partitions each send a row and a large cursor: a clause that keeps where each
//! partition stood holds those cursors after it has dropped their reads, and is charged for them.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::super::{Outcome, SourceOptions, certify_source_with};
use crate::catalog::{Checkpointing, StreamSpec};
use crate::emitter::Emitter;
use crate::error::Result;
use crate::id::{PartitionId, StreamName};
use crate::source::{Partition, PartitionPlan, ReadStream, SourceConnector, Streams};
use crate::spec::ConnectContext;
use crate::state::StreamState;

#[derive(Deserialize, JsonSchema)]
struct MarksConfig {
    /// How many partitions the stream plans.
    partitions: u32,
    /// The bytes of the cursor each partition's read checkpoints at.
    cursor_bytes: usize,
    /// Whether a plan from where the partitions ended begins a phase of no partitions, as a
    /// stream read in phases does once its first ends.
    #[serde(default)]
    phased: bool,
}

struct Marks(MarksConfig);

impl SourceConnector for Marks {
    const ID: &'static str = "io.test.marks";
    const VERSION: &'static str = "0.0.1";
    type Config = MarksConfig;

    async fn connect(config: MarksConfig, _context: &ConnectContext) -> Result<Self> {
        Ok(Self(config))
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(Marked)
    }
}

struct Marked;

impl ReadStream<Marks> for Marked {
    type Cursor = String;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(StreamName::new("marks").expect("a valid stream name"))
            .with_checkpointing(Checkpointing::Natural)
    }

    async fn partitions(&self, source: &Marks, _state: &StreamState) -> Result<Vec<Partition>> {
        let named = |index: u32| {
            Partition::new(PartitionId::parse(format!("p{index}")).expect("a valid id"))
        };
        Ok((0..source.0.partitions).map(named).collect())
    }

    async fn plan(&self, source: &Marks, state: &StreamState) -> Result<PartitionPlan> {
        if source.0.phased && (state.phase.is_some() || !state.partitions.is_empty()) {
            return Ok(PartitionPlan::new(Vec::new()).phase(1));
        }
        Ok(PartitionPlan::new(self.partitions(source, state).await?))
    }

    async fn read(
        &self,
        source: &Marks,
        _partition: &Partition,
        cursor: String,
        out: &mut Emitter<String>,
    ) -> Result<()> {
        // A read from its cursor has nothing left to send.
        if cursor.is_empty() {
            let ids: ArrayRef = Arc::new(Int64Array::from(vec![1]));
            let row = RecordBatch::try_from_iter([("id", ids)]).expect("a batch");
            out.batch(row).await?;
            out.checkpoint(&"x".repeat(source.0.cursor_bytes)).await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn the_cursors_a_clause_keeps_of_where_partitions_stood_are_charged_to_it() {
    // A clause of 64 KiB: each partition's read, a row and a cursor of 4 KiB, is within it, and
    // the cursors of where 32 stood are twice it. A phase follows the first, so `S-STOP` reads
    // it to its end to reach the next.
    let held = 64 << 10;
    for (partitions, kept) in [(8, true), (32, false)] {
        let config = json!({ "partitions": partitions, "cursor_bytes": 4 << 10, "phased": true });
        let options = SourceOptions::default().with_clause_memory(held);
        let report = certify_source_with::<Marks>(config, options).await;
        assert_eq!(report.failures().count(), 0, "{report}");
        let resumed = report.outcome("S-RESUME");
        assert_eq!(resumed, Some(&Outcome::Passed), "{partitions}: {report}");
        for clause in ["S-PARTITION", "S-STOP"] {
            let outcome = report.outcome(clause);
            let Some(Outcome::Unobserved(reason)) = outcome else {
                assert!(kept, "{clause} of {partitions}: {report}");
                assert_eq!(outcome, Some(&Outcome::Passed), "{clause}: {report}");
                continue;
            };
            assert!(!kept, "{clause} of {partitions}: {report}");
            assert!(reason.contains("65536 bytes"), "{reason}");
        }
    }
}
