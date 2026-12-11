//! A source whose partitions each send a row and a large cursor: a clause that keeps where each
//! partition stood holds those cursors after it has dropped their reads, and is charged for them.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

use super::super::{Outcome, SourceOptions, certify_source_with};
use crate::catalog::{Checkpointing, ReadMode, StreamSpec};
use crate::cursor::Cursor;
use crate::emitter::Emitter;
use crate::error::Result;
use crate::id::{PartitionId, StreamName};
use crate::source::{Partition, PartitionPlan, ReadStream, SourceConnector, Streams};
use crate::spec::ConnectContext;
use crate::state::{PartitionState, StreamState};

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
    /// Whether the first plan names a phase, and starts each partition at a cursor of
    /// `cursor_bytes`, as a phase of a change stream starts its partitions.
    #[serde(default)]
    starts: bool,
    /// Whether it is a change stream that, planned from where its partitions ended at their
    /// cursors, begins a phase of a partition that never ends, and planned from them done plans
    /// its first phase again, as a snapshot whose ends carry where its changes start does.
    #[serde(default)]
    follows: bool,
    /// How, planned from where its partitions ended, it begins a phase of the same partitions,
    /// each started where it ended: `anew`, at cursors of the same bytes it encodes again, or
    /// `cloned`, at the very cursors the state records.
    #[serde(default)]
    restarts: Option<String>,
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
        Streams::new().with(Marked {
            changes: self.0.follows,
        })
    }
}

struct Marked {
    /// Whether it is read as a change stream.
    changes: bool,
}

impl ReadStream<Marks> for Marked {
    type Cursor = String;

    fn spec(&self) -> StreamSpec {
        let spec = StreamSpec::new(StreamName::new("marks").expect("a valid stream name"))
            .with_checkpointing(Checkpointing::Natural);
        if self.changes {
            spec.with_read_modes([ReadMode::Cdc])
        } else {
            spec
        }
    }

    async fn partitions(&self, source: &Marks, _state: &StreamState) -> Result<Vec<Partition>> {
        let named = |index: u32| {
            Partition::new(PartitionId::parse(format!("p{index}")).expect("a valid id"))
        };
        Ok((0..source.0.partitions).map(named).collect())
    }

    async fn plan(&self, source: &Marks, state: &StreamState) -> Result<PartitionPlan> {
        if let Some(restarts) = &source.0.restarts
            && !state.partitions.is_empty()
        {
            let mut plan = PartitionPlan::new(self.partitions(source, state).await?).phase(1);
            for (id, end) in &state.partitions {
                let PartitionState::Cursor(end) = end else {
                    continue;
                };
                let start = match restarts.as_str() {
                    "cloned" => end.clone(),
                    _ => Cursor::new(end.version(), end.bytes())?,
                };
                plan.starts.insert(id.clone(), start);
            }
            return Ok(plan);
        }
        let mut ends = state.partitions.values();
        let ended = !state.partitions.is_empty()
            && ends.all(|end| matches!(end, PartitionState::Cursor(_)));
        if source.0.follows && ended {
            let id = PartitionId::parse("changes").expect("a valid id");
            return Ok(PartitionPlan::new(vec![Partition::new(id).unbounded()]).phase(1));
        }
        if source.0.phased && (state.phase.is_some() || !state.partitions.is_empty()) {
            return Ok(PartitionPlan::new(Vec::new()).phase(1));
        }
        let mut plan = PartitionPlan::new(self.partitions(source, state).await?);
        if source.0.starts {
            let start = format!("s{}", "x".repeat(source.0.cursor_bytes));
            let start = Cursor::encode(Self::CURSOR_VERSION, &start)?;
            for partition in &plan.partitions {
                plan.starts.insert(partition.id().clone(), start.clone());
            }
            plan = plan.phase(1);
        }
        Ok(plan)
    }

    async fn read(
        &self,
        source: &Marks,
        partition: &Partition,
        cursor: String,
        out: &mut Emitter<String>,
    ) -> Result<()> {
        // A read from where it ended has nothing left to send, nor has a change partition.
        if (cursor.is_empty() || cursor.starts_with('s')) && !partition.is_unbounded() {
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
    let cases = [(8, true, false), (8, true, true), (32, false, true)];
    for (partitions, kept, phased) in cases {
        let config = json!({ "partitions": partitions, "cursor_bytes": 4 << 10, "phased": phased });
        let options = SourceOptions::default().with_clause_memory(held);
        let report = certify_source_with::<Marks>(config, options).await;
        assert_eq!(report.failures().count(), 0, "{report}");
        let resumed = report.outcome("S-RESUME");
        assert_eq!(resumed, Some(&Outcome::Passed), "{partitions}: {report}");
        // A phaseless stream's one phase is its last, so `S-STOP` reads none of it.
        let clauses: &[&str] = if phased {
            &["S-PARTITION", "S-STOP"]
        } else {
            &["S-PARTITION"]
        };
        for clause in clauses {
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

#[tokio::test]
async fn the_starts_a_clause_reads_partitions_from_are_charged_to_it() {
    // Where 32 partitions start, 4 KiB each, is twice a clause of 64 KiB.
    let held = 64 << 10;
    for (partitions, kept) in [(8, true), (32, false)] {
        let config = json!({ "partitions": partitions, "cursor_bytes": 4 << 10, "starts": true });
        let options = SourceOptions::default().with_clause_memory(held);
        let report = certify_source_with::<Marks>(config, options).await;
        assert_eq!(report.failures().count(), 0, "{report}");
        let resumed = report.outcome("S-RESUME");
        if kept {
            assert_eq!(resumed, Some(&Outcome::Passed), "{partitions}: {report}");
        } else {
            let Some(Outcome::Unobserved(reason)) = resumed else {
                panic!("{partitions}: {report}");
            };
            assert!(reason.contains("65536 bytes"), "{reason}");
        }
    }
}

/// A source of partitions that each stand at a large position outside the engine, and send
/// nothing past it.
struct Stands(MarksConfig);

impl SourceConnector for Stands {
    const ID: &'static str = "io.test.stands";
    const VERSION: &'static str = "0.0.1";
    const ACKNOWLEDGES: bool = true;
    type Config = MarksConfig;

    async fn connect(config: MarksConfig, _context: &ConnectContext) -> Result<Self> {
        Ok(Self(config))
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        Streams::new().with(Standing)
    }
}

struct Standing;

impl ReadStream<Stands> for Standing {
    type Cursor = String;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(StreamName::new("stands").expect("a valid stream name"))
            .with_read_modes([ReadMode::Incremental])
            .with_checkpointing(Checkpointing::Natural)
    }

    async fn partitions(&self, source: &Stands, _state: &StreamState) -> Result<Vec<Partition>> {
        let named = |index: u32| {
            Partition::new(PartitionId::parse(format!("p{index}")).expect("a valid id"))
        };
        Ok((0..source.0.partitions).map(named).collect())
    }

    async fn read(
        &self,
        _source: &Stands,
        _partition: &Partition,
        _cursor: String,
        _out: &mut Emitter<String>,
    ) -> Result<()> {
        Ok(())
    }

    async fn acknowledged(
        &self,
        source: &Stands,
        _partition: &PartitionId,
    ) -> Result<Option<String>> {
        Ok(Some("x".repeat(source.0.cursor_bytes)))
    }
}

#[tokio::test]
async fn where_partitions_stand_is_charged_to_the_clause_that_keeps_it() {
    // Where partitions stand, 4 KiB each, is kept twice over, once seen and once where each read
    // ended: 4 partitions' within a clause of 64 KiB, and 12 partitions' beyond it.
    let held = 64 << 10;
    for (partitions, kept) in [(4, true), (12, false)] {
        let config = json!({ "partitions": partitions, "cursor_bytes": 4 << 10 });
        let options = SourceOptions::default().with_clause_memory(held);
        let report = certify_source_with::<Stands>(config, options).await;
        assert_eq!(report.failures().count(), 0, "{report}");
        let Some(Outcome::Unobserved(reason)) = report.outcome("S-ACK") else {
            panic!("{partitions}: {report}");
        };
        assert_eq!(
            !reason.contains("65536 bytes"),
            kept,
            "{partitions}: {reason}"
        );
    }
}

#[tokio::test]
async fn each_cursor_kept_is_charged_once_so_a_plan_of_its_most_partitions_fits_the_default() {
    // 16,384 partitions, as many as a plan names, each a row and a cursor of 2 KiB: each cursor
    // kept, once, is 36 MiB of what a clause holds by default.
    let config = json!({ "partitions": 16_384, "cursor_bytes": 2 << 10 });
    let report = certify_source_with::<Marks>(config, SourceOptions::default()).await;
    assert_eq!(report.failures().count(), 0, "{report}");
    for clause in ["S-RESUME", "S-PARTITION", "S-STOP"] {
        assert_eq!(
            report.outcome(clause),
            Some(&Outcome::Passed),
            "{clause}: {report}"
        );
    }
}

#[tokio::test]
async fn s_stop_reads_each_phase_of_a_change_stream_to_follow_a_partition_that_never_ends() {
    // Planned from every partition done, the stream plans its first phase again; planned from
    // where they ended, at their cursors, it begins a phase of a partition that never ends.
    let config = json!({ "partitions": 2, "cursor_bytes": 16, "follows": true });
    let report = certify_source_with::<Marks>(config, SourceOptions::default()).await;
    assert_eq!(report.failures().count(), 0, "{report}");
    assert_eq!(report.outcome("S-STOP"), Some(&Outcome::Passed), "{report}");
    assert_eq!(report.note("S-STOP"), None, "{report}");
}

#[tokio::test]
async fn a_phase_s_starts_are_charged_unless_they_are_the_cursors_its_partitions_ended_at() {
    // Each of 8 partitions ends at a cursor of 4 KiB, which a clause of 64 KiB keeps, and the
    // phase planned from them starts each where it ended: at the very cursors kept, nothing more
    // is held; at cursors of the same bytes encoded again, as much again, which is beyond it.
    let held = 64 << 10;
    for (restarts, kept) in [("cloned", true), ("anew", false)] {
        let config = json!({ "partitions": 8, "cursor_bytes": 4 << 10, "restarts": restarts });
        let options = SourceOptions::default().with_clause_memory(held);
        let report = certify_source_with::<Marks>(config, options).await;
        assert_eq!(report.failures().count(), 0, "{report}");
        let outcome = report.outcome("S-PARTITION");
        if kept {
            assert_eq!(outcome, Some(&Outcome::Passed), "{restarts}: {report}");
        } else {
            let Some(Outcome::Unobserved(reason)) = outcome else {
                panic!("{restarts}: {report}");
            };
            assert!(reason.contains("65536 bytes"), "{reason}");
        }
    }
}
